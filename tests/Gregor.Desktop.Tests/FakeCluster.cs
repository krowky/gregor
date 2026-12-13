using Gregor.Core;

namespace Gregor.Desktop.Tests;

/// <summary>
/// A scriptable cluster holding one consumer group's committed offsets for one topic. Every reset call returns a
/// pending task that the test answers later, in any order, or fails, as a real network might. Answers are computed
/// from the cluster state at the moment they arrive. Apply follows ClusterService's contract: refuse while the group
/// has active members or when the committed offsets changed since the confirmed preview, otherwise commit exactly the
/// confirmed rows.
/// </summary>
internal sealed class FakeCluster(Dictionary<int, (long Low, long High)> partitions) : IClusterService
{
    public sealed class Pending<T>(ResetOffsetsRequest request, ResetPreview? confirmed = null)
    {
        public ResetOffsetsRequest Request { get; } = request;
        public ResetPreview? Confirmed { get; } = confirmed;
        public TaskCompletionSource<T> Answer { get; } = new();
    }

    public Dictionary<int, (long Low, long High)> Partitions { get; } = partitions;
    /// <summary>Committed offset per partition; a missing entry means the group has no commit there.</summary>
    public Dictionary<int, long> Committed { get; } = [];
    public int Members { get; set; }

    public List<Pending<ResetPreview>> PendingPreviews { get; } = [];
    public List<Pending<ResetResult>> PendingApplies { get; } = [];

    /// <summary>The request each preview was computed for (by reference), so tests can check what Apply confirms.</summary>
    public Dictionary<ResetPreview, ResetOffsetsRequest> PreviewSource { get; } = new(ReferenceEqualityComparer.Instance);

    /// <summary>Called when a preview is requested / an apply is sent, before anything else happens.</summary>
    public Action<ResetOffsetsRequest>? OnPreview { get; set; }
    public Action<ResetOffsetsRequest, ResetPreview>? OnApply { get; set; }

    /// <summary>The preview of the last reset that was really written (Undo excluded).</summary>
    public ResetPreview? Applied { get; private set; }
    public int Undos { get; private set; }
    /// <summary>What the last reset (Undo excluded) reported, also when it was only partly applied.</summary>
    public ResetResult? LastResult { get; private set; }
    /// <summary>The reason the last reset (Undo excluded) was refused or failed, until the next one is sent.</summary>
    public string? ApplyFailure { get; private set; }
    public void ForgetApplyFailure() => ApplyFailure = null;

    public Task<ResetPreview> PreviewResetAsync(ResetOffsetsRequest request, CancellationToken ct = default)
    {
        OnPreview?.Invoke(request);
        var call = new Pending<ResetPreview>(request);
        PendingPreviews.Add(call);
        return call.Answer.Task;
    }

    public Task<ResetResult> ApplyResetAsync(ResetOffsetsRequest request, ResetPreview confirmedPreview, CancellationToken ct = default)
    {
        OnApply?.Invoke(request, confirmedPreview);
        if (request.Strategy != ResetStrategy.Explicit) ApplyFailure = null;
        var call = new Pending<ResetResult>(request, confirmedPreview);
        PendingApplies.Add(call);
        return call.Answer.Task;
    }

    public void AnswerPreview(int index)
    {
        var call = Take(PendingPreviews, index);
        var preview = Compute(call.Request);
        PreviewSource[preview] = call.Request;
        call.Answer.SetResult(preview);
    }

    public void FailPreview(int index) => Take(PendingPreviews, index).Answer.SetException(new TimeoutException("Broker not available"));

    public void AnswerApply(int index)
    {
        var call = Take(PendingApplies, index);
        var answer = call.Answer;
        if (call.Request.Strategy != ResetStrategy.Explicit)
            answer = Watch(answer); // remember why a reset was refused
        var confirmed = call.Confirmed!;
        var fresh = Compute(call.Request);
        if (fresh.Blocker is not null) { answer.SetException(new InvalidOperationException(fresh.Blocker)); return; }
        if (confirmed.Rows.Any(r => fresh.Rows.FirstOrDefault(f => f.Partition == r.Partition)?.Current != r.Current))
        {
            answer.SetException(new InvalidOperationException("Committed offsets changed since the preview."));
            return;
        }

        var changed = confirmed.Rows.Where(r => r.Changes).ToList();
        foreach (var row in changed)
        {
            if (row.New < 0) Committed.Remove(row.Partition);
            else Committed[row.Partition] = row.New;
        }
        var result = new ResetResult(confirmed, changed.ToDictionary(r => r.Partition, r => r.Current), DateTimeOffset.UnixEpoch, "reset-audit.log");
        if (call.Request.Strategy == ResetStrategy.Explicit) Undos++;
        else (Applied, LastResult) = (confirmed, result);
        answer.SetResult(result);
    }

    /// <summary>A reset (Undo excluded) written but not answered: some partitions changed, then the request failed.</summary>
    public bool PartlyApplied { get; private set; }

    /// <summary>Writes the first partition's change, then fails as Core does when a request fails after it was sent.</summary>
    public void PartlyApply(int index)
    {
        var call = Take(PendingApplies, index);
        var answer = call.Request.Strategy == ResetStrategy.Explicit ? call.Answer : Watch(call.Answer);
        var changed = call.Confirmed!.Rows.Where(r => r.Changes).ToList();
        if (changed.FirstOrDefault() is { } first)
        {
            if (first.New < 0) Committed.Remove(first.Partition);
            else Committed[first.Partition] = first.New;
        }
        var result = new ResetResult(call.Confirmed, changed.ToDictionary(r => r.Partition, r => r.Current), DateTimeOffset.UnixEpoch, "reset-audit.log");
        if (call.Request.Strategy != ResetStrategy.Explicit) (PartlyApplied, LastResult) = (true, result);
        answer.SetException(new ResetPartlyAppliedException("The reset failed and may have been partly applied.", result, new TimeoutException("Request timed out")));
    }

    public void FailApply(int index)
    {
        var call = Take(PendingApplies, index);
        var answer = call.Request.Strategy == ResetStrategy.Explicit ? call.Answer : Watch(call.Answer);
        answer.SetException(new TimeoutException("Request timed out"));
    }

    /// <summary>Wraps an answer so a failure is recorded in <see cref="ApplyFailure"/> before the dialog sees it.</summary>
    private TaskCompletionSource<ResetResult> Watch(TaskCompletionSource<ResetResult> answer)
    {
        var watched = new TaskCompletionSource<ResetResult>();
        watched.Task.ContinueWith(t =>
        {
            if (t.IsFaulted) ApplyFailure = t.Exception!.InnerException!.Message;
            if (t.IsFaulted) answer.SetException(t.Exception!.InnerExceptions); else answer.SetResult(t.Result);
        }, TaskContinuationOptions.ExecuteSynchronously);
        return watched;
    }

    private static T Take<T>(List<T> list, int index)
    {
        var item = list[index % list.Count];
        list.Remove(item);
        return item;
    }

    private ResetPreview Compute(ResetOffsetsRequest r)
    {
        IEnumerable<int> ids = r.Strategy == ResetStrategy.Explicit ? r.Offsets!.Keys : r.Partitions ?? (IEnumerable<int>)Partitions.Keys;
        var rows = ids.Order().Select(p =>
        {
            var (low, high) = Partitions[p];
            var current = Committed.TryGetValue(p, out var c) ? c : -1;
            var target = r.Strategy switch
            {
                ResetStrategy.Earliest => low,
                ResetStrategy.Latest => high,
                ResetStrategy.ToOffset => Math.Clamp(r.Offset ?? 0, low, high),
                ResetStrategy.ToTimestamp => r.Timestamp is null ? current : low + (high - low) / 2,
                ResetStrategy.ShiftBy => Math.Clamp((current < 0 ? low : current) + (r.Shift ?? 0), low, high),
                ResetStrategy.Explicit => r.Offsets![p],
                _ => current,
            };
            return new ResetPreviewRow(p, current, target, low, high);
        }).ToList();
        var blocker = Members > 0 ? $"{r.GroupId} has {Members} active member(s): stop them first." : null;
        return new ResetPreview(r.GroupId, r.Topic, Members > 0 ? "Stable" : "Empty", Members, rows, blocker);
    }

    // Not used by the reset dialog.
    public Task<IReadOnlyList<TopicInfo>> GetTopicsAsync(Guid clusterId, bool includeInternal = false, CancellationToken ct = default) => throw new NotSupportedException();
    public Task<IReadOnlyList<PartitionInfo>> GetPartitionsAsync(Guid clusterId, string topic, CancellationToken ct = default) => throw new NotSupportedException();
    public Task<IReadOnlyList<ConsumerGroupInfo>> GetConsumerGroupsAsync(Guid clusterId, CancellationToken ct = default) => throw new NotSupportedException();
    public Task<IReadOnlyList<ConsumerGroupLag>> GetConsumerGroupLagAsync(Guid clusterId, string groupId, CancellationToken ct = default) => throw new NotSupportedException();
    public Task<ConsumerGroupDetails> GetConsumerGroupDetailsAsync(Guid clusterId, string groupId, CancellationToken ct = default) => throw new NotSupportedException();
    public Task<int> TestConnectionAsync(ClusterConnection connection, CancellationToken ct = default) => throw new NotSupportedException();
}
