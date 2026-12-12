using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Gregor.Core;

namespace Gregor.Desktop.Tests;

/// <summary>
/// Topics with a fixed set of messages on two clusters. Each browse is a stream the test drives: it hands over the
/// next messages, reports progress, finishes (with stats, as MessageBrowser does just before the stream ends) or
/// fails, in any order across streams. A stream stops with OperationCanceledException once its token is cancelled.
/// </summary>
internal sealed class FakeBrowser(IMessageFilterFactory filters) : IMessageBrowser
{
    public static readonly ClusterConnection ClusterA = new() { Name = "A", BootstrapServers = "a:9092" };
    public static readonly ClusterConnection ClusterB = new() { Name = "B", BootstrapServers = "b:9092" };
    public static readonly IReadOnlyDictionary<string, int> Topics = new Dictionary<string, int> { ["orders"] = 3, ["payments"] = 2 };
    private const int PerPartition = 12;
    private static readonly DateTimeOffset T0 = new(2026, 12, 12, 10, 0, 0, TimeSpan.Zero);

    public sealed class Stream(BrowseRequest request, List<KafkaMessage> result, BrowseStats stats, CancellationToken ct)
    {
        public BrowseRequest Request { get; } = request;
        /// <summary>Everything this browse returns, in the order it streams it.</summary>
        public List<KafkaMessage> Result { get; } = result;
        public BrowseStats Stats { get; } = stats;
        public CancellationToken Token { get; } = ct;
        public Channel<KafkaMessage> Channel { get; } = System.Threading.Channels.Channel.CreateUnbounded<KafkaMessage>();
        public int Sent { get; set; }
        public bool Ended { get; set; }
        public bool Finished { get; set; }
        public List<KafkaMessage> Delivered => Result.Take(Sent).ToList();
    }

    /// <summary>Every browse ever started, oldest first.</summary>
    public List<Stream> Streams { get; } = [];
    public List<Stream> Open => Streams.Where(s => !s.Ended).ToList();
    public Action<Stream>? OnBrowse { get; set; }

    /// <summary>The value of message (cluster, topic, partition, offset): <c>{"c":"A","n":7}</c>, so filters can select.</summary>
    public static KafkaMessage Message(string cluster, string topic, int partition, long offset)
    {
        var n = (int)(offset * 7 + partition * 3) % 10;
        var value = $$"""{"c":"{{cluster}}","n":{{n}}}""";
        return new KafkaMessage(topic, partition, offset, T0.AddSeconds(offset * 10 + partition), new DecodedPayload(PayloadFormat.Text, $"k{offset}"),
            new DecodedPayload(PayloadFormat.Json, value), new Dictionary<string, string>(), value.Length);
    }

    public async IAsyncEnumerable<KafkaMessage> BrowseAsync(BrowseRequest request, [EnumeratorCancellation] CancellationToken ct = default)
    {
        Stream stream;
        try { stream = Plan(request, ct); }
        catch (Exception)
        {
            // Refused before reading (e.g. a filter that doesn't compile), as MessageBrowser does: still a read attempt.
            var refused = new Stream(request, [], new BrowseStats(0, 0, new Dictionary<int, (long, long)>(), false), ct) { Ended = true };
            Streams.Add(refused);
            OnBrowse?.Invoke(refused);
            throw;
        }
        Streams.Add(stream);
        OnBrowse?.Invoke(stream);
        // Not ReadAllAsync: it resumes on the thread pool, so a delivery could reach the screen after the test looked.
        // Awaiting here resumes on the UI loop, which keeps every scenario deterministic.
        while (await stream.Channel.Reader.WaitToReadAsync(ct))
            while (stream.Channel.Reader.TryRead(out var m))
            {
                ct.ThrowIfCancellationRequested();
                yield return m;
            }
    }

    /// <summary>A simple, self-consistent browser: what a request returns, and the stats for paging.</summary>
    private Stream Plan(BrowseRequest r, CancellationToken ct)
    {
        var cluster = r.ClusterId == ClusterA.Id ? "A" : r.ClusterId == ClusterB.Id ? "B" : throw new InvalidOperationException("Unknown cluster.");
        if (!Topics.TryGetValue(r.Topic, out var partitionCount)) throw new InvalidOperationException($"Unknown topic {r.Topic}.");
        var filter = filters.Create(r.Filter);
        var partitions = r.Partition is int p ? [p]
            : r.StartFrom == StartFrom.Offset && r.StartOffsets is { Count: > 0 } starts ? starts.Keys.Order().ToList()
            : Enumerable.Range(0, partitionCount).ToList();

        IEnumerable<KafkaMessage> Below(int partition, long end) =>
            Enumerable.Range(0, (int)Math.Clamp(end, 0, PerPartition)).Select(o => Message(cluster, r.Topic, partition, o))
                .Where(m => filter is null || filter.Matches(m));

        var ranges = new Dictionary<int, (long Start, long End)>();
        List<KafkaMessage> result;
        if (r.StartFrom == StartFrom.Newest)
        {
            var candidates = partitions.SelectMany(x => Below(x, r.EndBefore?.GetValueOrDefault(x, PerPartition) ?? PerPartition)).ToList();
            result = candidates.OrderByDescending(m => m.Offset).ThenBy(m => m.Partition).Take(r.Limit).ToList();
            foreach (var x in partitions)
            {
                var end = r.EndBefore?.GetValueOrDefault(x, PerPartition) ?? PerPartition;
                var kept = result.Where(m => m.Partition == x).Select(m => (long?)m.Offset).Min();
                var left = candidates.Any(m => m.Partition == x && m.Offset < (kept ?? end) && !result.Contains(m));
                ranges[x] = (kept ?? (left ? end : 0), end);
            }
        }
        else
        {
            long StartOf(int x) => r.StartFrom switch
            {
                StartFrom.Offset => r.StartOffsets?.GetValueOrDefault(x) ?? r.Offset ?? 0,
                StartFrom.Timestamp => r.Timestamp is { } t ? Math.Max(0, (long)Math.Ceiling((t - T0).TotalSeconds / 10)) : PerPartition,
                _ => 0,
            };
            result = partitions.SelectMany(x => Below(x, PerPartition).Where(m => m.Offset >= StartOf(x)))
                .OrderBy(m => m.Timestamp).Take(r.Limit).ToList();
            foreach (var x in partitions) ranges[x] = (Math.Clamp(StartOf(x), 0, PerPartition), PerPartition);
        }
        var stats = new BrowseStats(result.Count * 2, result.Count, ranges, ranges.Values.Any(x => x.Start > 0));
        return new Stream(r, result, stats, ct);
    }

    // --- What the test does to a stream ---

    public void Send(Stream s, int count)
    {
        foreach (var m in s.Result.Skip(s.Sent).Take(count)) { s.Channel.Writer.TryWrite(m); s.Sent++; }
    }

    public void Progress(Stream s) => s.Request.OnProgress?.Invoke(s.Sent * 2 + 20_000, s.Sent);

    /// <summary>Sends the rest, reports the stats and ends the stream (MessageBrowser reports stats just before the end).</summary>
    public void Finish(Stream s)
    {
        Send(s, int.MaxValue);
        if (!s.Token.IsCancellationRequested) s.Request.OnCompleted?.Invoke(s.Stats);
        s.Finished = s.Ended = true;
        s.Channel.Writer.TryComplete();
    }

    public void Fail(Stream s)
    {
        s.Ended = true;
        s.Channel.Writer.TryComplete(new InvalidOperationException("Broker connection lost"));
    }
}

/// <summary>Partition lists for the topics in <see cref="FakeBrowser"/>, answered (or failed) when the test says.</summary>
internal sealed class FakeTopics : IClusterService
{
    public List<(string Topic, TaskCompletionSource<IReadOnlyList<PartitionInfo>> Answer)> Pending { get; } = [];

    public Task<IReadOnlyList<PartitionInfo>> GetPartitionsAsync(Guid clusterId, string topic, CancellationToken ct = default)
    {
        var answer = new TaskCompletionSource<IReadOnlyList<PartitionInfo>>();
        Pending.Add((topic, answer));
        return answer.Task;
    }

    public void Answer(int index)
    {
        var (topic, answer) = Take(index);
        answer.SetResult(Enumerable.Range(0, FakeBrowser.Topics[topic]).Select(p => new PartitionInfo(p, 1, 1, 1, 0, 12)).ToList());
    }

    public void Fail(int index) => Take(index).Answer.SetException(new TimeoutException("Metadata request timed out"));

    private (string Topic, TaskCompletionSource<IReadOnlyList<PartitionInfo>> Answer) Take(int index)
    {
        var call = Pending[index % Pending.Count];
        Pending.Remove(call);
        return call;
    }

    public Task<IReadOnlyList<TopicInfo>> GetTopicsAsync(Guid clusterId, bool includeInternal = false, CancellationToken ct = default) => throw new NotSupportedException();
    public Task<IReadOnlyList<ConsumerGroupInfo>> GetConsumerGroupsAsync(Guid clusterId, CancellationToken ct = default) => throw new NotSupportedException();
    public Task<IReadOnlyList<ConsumerGroupLag>> GetConsumerGroupLagAsync(Guid clusterId, string groupId, CancellationToken ct = default) => throw new NotSupportedException();
    public Task<ConsumerGroupDetails> GetConsumerGroupDetailsAsync(Guid clusterId, string groupId, CancellationToken ct = default) => throw new NotSupportedException();
    public Task<int> TestConnectionAsync(ClusterConnection connection, CancellationToken ct = default) => throw new NotSupportedException();
    public Task<ResetPreview> PreviewResetAsync(ResetOffsetsRequest request, CancellationToken ct = default) => throw new NotSupportedException();
    public Task<ResetResult> ApplyResetAsync(ResetOffsetsRequest request, ResetPreview confirmedPreview, CancellationToken ct = default) => throw new NotSupportedException();
}
