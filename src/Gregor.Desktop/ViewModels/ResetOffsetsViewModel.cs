using System.Collections.ObjectModel;
using System.Globalization;
using CommunityToolkit.Mvvm.ComponentModel;
using CommunityToolkit.Mvvm.Input;
using Gregor.Core;

namespace Gregor.Desktop.ViewModels;

/// <summary>
/// Reset a group's offsets for one topic. Safeguards: live preview of every partition (nothing changes until Apply),
/// blocked while the group has active members, type the group name to confirm, server-side re-check that nobody
/// committed since the preview, audit log entry, and Undo right after.
/// </summary>
public partial class ResetOffsetsViewModel : ObservableObject
{
    private const string AllPartitions = "All partitions";
    private readonly IClusterService _clusters;
    private readonly TimeProvider _time;
    private readonly ClusterConnection _connection;
    private readonly List<int> _partitionIds;
    private CancellationTokenSource? _previewCts;
    private ResetResult? _result;

    public ResetOffsetsViewModel(IClusterService clusters, TimeProvider time, ClusterConnection connection, string groupId, string topic,
        IEnumerable<int> partitionIds)
    {
        _clusters = clusters;
        _time = time;
#pragma warning disable MVVMTK0034 // set the backing field: the property's change handler would start a preview
        _timeText = time.GetUtcNow().AddHours(-1).ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture);
#pragma warning restore MVVMTK0034
        _connection = connection;
        GroupId = groupId;
        Topic = topic;
        _partitionIds = partitionIds.Order().ToList();
        PartitionOptions = [AllPartitions, .. _partitionIds.Select(p => $"Partition {p}")];
    }

    public event Action<bool>? CloseRequested;

    public string GroupId { get; }
    public string Topic { get; }
    public string ClusterName => _connection.Name;
    public IReadOnlyList<string> PartitionOptions { get; }
    public ObservableCollection<ResetPreviewRow> Rows { get; } = [];

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(IsOffset), nameof(IsTime), nameof(IsShift))]
    private ResetStrategy _strategy = ResetStrategy.Latest;
    public bool IsOffset => Strategy == ResetStrategy.ToOffset;
    public bool IsTime => Strategy == ResetStrategy.ToTimestamp;
    public bool IsShift => Strategy == ResetStrategy.ShiftBy;

    [ObservableProperty] private string _offsetText = "0";
    [ObservableProperty] private string _timeText;
    [ObservableProperty] private string _shiftText = "-100";
    [ObservableProperty] private int _selectedPartitionIndex;

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(HasBlocker), nameof(Blocker), nameof(SummaryText), nameof(StateText))]
    [NotifyCanExecuteChangedFor(nameof(ApplyCommand))]
    private ResetPreview? _preview;
    public bool HasBlocker => Preview?.Blocker is not null;
    public string? Blocker => Preview?.Blocker;
    public string StateText => Preview is null ? "" : $"{Preview.GroupState} · {Preview.MemberCount} active member{(Preview.MemberCount == 1 ? "" : "s")}";
    public string SummaryText => Preview switch
    {
        null => "",
        { Rows.Count: 0 } => "",
        var p when !p.Rows.Any(r => r.Changes) => "No change: the group is already there.",
        var p => $"{(p.Reprocessed > 0 ? $"{p.Reprocessed:N0} messages will be processed again" : "")}"
                 + $"{(p.Reprocessed > 0 && p.Skipped > 0 ? " · " : "")}"
                 + $"{(p.Skipped > 0 ? $"{p.Skipped:N0} messages will be skipped" : "")}"
                 + $" · {p.Rows.Count(r => r.Changes)} of {p.Rows.Count} partitions change",
    };

    [ObservableProperty][NotifyCanExecuteChangedFor(nameof(ApplyCommand))] private string _confirmText = "";

    /// <summary>
    /// True from the moment an input changes until the preview for it arrives (including the debounce). Apply is
    /// disabled meanwhile: it writes the preview on screen, which would no longer match what the inputs say.
    /// </summary>
    [ObservableProperty][NotifyCanExecuteChangedFor(nameof(ApplyCommand))] private bool _isPreviewOutdated = true;
    [ObservableProperty] private bool _isLoading;
    [ObservableProperty] private string? _error;

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(IsEditing), nameof(PreviewTitle))]
    [NotifyCanExecuteChangedFor(nameof(ApplyCommand))]
    private bool _isDone;
    public bool IsEditing => !IsDone;
    public string PreviewTitle => IsDone ? "APPLIED" : "PREVIEW";

    /// <summary>A reset or Undo is on its way to the broker: the dialog can't be closed until it answers.</summary>
    [ObservableProperty][NotifyCanExecuteChangedFor(nameof(ApplyCommand), nameof(UndoCommand), nameof(CloseCommand))] private bool _isApplying;
    [ObservableProperty] private string _doneText = "";
    [ObservableProperty][NotifyCanExecuteChangedFor(nameof(UndoCommand))] private bool _canUndo;

    public Task InitializeAsync() => RefreshPreviewAsync();

    partial void OnStrategyChanged(ResetStrategy value) => _ = RefreshPreviewAsync();
    partial void OnOffsetTextChanged(string value) => _ = RefreshPreviewAsync(debounce: true);
    partial void OnTimeTextChanged(string value) => _ = RefreshPreviewAsync(debounce: true);
    partial void OnShiftTextChanged(string value) => _ = RefreshPreviewAsync(debounce: true);
    partial void OnSelectedPartitionIndexChanged(int value) => _ = RefreshPreviewAsync();

    /// <summary>
    /// The reset the inputs ask for, or why they can't be read. Nothing is guessed: a typo such as <c>12345O</c> must not
    /// turn into offset 0, nor an unreadable time into "now".
    /// </summary>
    private (ResetOffsetsRequest? Request, string? Problem) BuildRequest()
    {
        var request = new ResetOffsetsRequest
        {
            ClusterId = _connection.Id,
            GroupId = GroupId,
            Topic = Topic,
            Strategy = Strategy,
            Partitions = SelectedPartitionIndex > 0 ? [_partitionIds[SelectedPartitionIndex - 1]] : null,
        };
        return Strategy switch
        {
            ResetStrategy.ToOffset => TryParseLong(OffsetText) is >= 0 and var o
                ? (request with { Offset = o }, null)
                : (null, "Enter the offset as a whole number, 0 or more."),
            ResetStrategy.ShiftBy => TryParseLong(ShiftText) is { } sh
                ? (request with { Shift = sh }, null)
                : (null, "Enter the shift as a whole number: negative re-processes, positive skips."),
            ResetStrategy.ToTimestamp => DateTimeOffset.TryParse(TimeText, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var t)
                ? (request with { Timestamp = t }, null)
                : (null, "Enter the time as yyyy-MM-dd HH:mm (UTC)."),
            _ => (request, null),
        };
    }

    private static long? TryParseLong(string text)
        => long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var v) ? v : null;

    /// <param name="debounce">Wait for typing to pause first.</param>
    /// <param name="keepError">Keep the message on screen (why Apply failed) instead of clearing it.</param>
    private async Task RefreshPreviewAsync(bool debounce = false, bool keepError = false)
    {
        // While a reset is being applied the screen keeps showing exactly the preview being applied; changed inputs are
        // picked up if the apply fails.
        if (IsDone || IsApplying) return;
        IsPreviewOutdated = true;
        _previewCts?.Cancel();
        var cts = _previewCts = new CancellationTokenSource();
        try
        {
            if (debounce) await Task.Delay(TimeSpan.FromMilliseconds(350), _time, cts.Token);
            if (IsDone || IsApplying) return; // applying started while the debounce was waiting
            var (request, problem) = BuildRequest();
            if (request is null)
            {
                // No preview, so Apply stays disabled (IsPreviewOutdated stays true) until the input can be read.
                Preview = null;
                Rows.Clear();
                Error = keepError && Error is { } previous ? $"{previous}\n{problem}" : problem;
                return;
            }
            IsLoading = true;
            if (!keepError) Error = null;
            var preview = await _clusters.PreviewResetAsync(request, cts.Token);
            // Drop answers that are out of date, or that arrive after the reset was applied: the APPLIED table must keep
            // showing exactly what was written.
            if (cts.IsCancellationRequested || IsDone) return;
            Preview = preview;
            Rows.Clear();
            foreach (var r in preview.Rows) Rows.Add(r);
            IsPreviewOutdated = false;
        }
        catch (OperationCanceledException) { }
        catch (Exception ex) when (cts == _previewCts) { Error = keepError && Error is { } kept ? $"{kept}\n{ex.Message}" : ex.Message; }
        catch (Exception) { }
        finally { if (cts == _previewCts) IsLoading = false; }
    }

    private bool CanApply() => Preview is { CanApply: true } && !IsPreviewOutdated && !IsApplying && !IsDone
        && string.Equals(ConfirmText.Trim(), GroupId, StringComparison.Ordinal);

    [RelayCommand(CanExecute = nameof(CanApply))]
    private async Task ApplyAsync()
    {
        _previewCts?.Cancel(); // a preview still on its way must not replace the one being confirmed
        IsApplying = true;
        Error = null;
        try
        {
            // Apply is only enabled for a preview of the current inputs, so they can be read.
            _result = await _clusters.ApplyResetAsync(BuildRequest().Request!, Preview!);
            IsDone = true;
            CanUndo = true;
            DoneText = $"Offsets of {GroupId} on {Topic} were reset at {_result.AppliedAt:HH:mm:ss} UTC. " + WherePreviousOffsetsAre(_result);
        }
        catch (ResetPartlyAppliedException ex)
        {
            // Some partitions may have changed: offer Undo as after a reset that went through.
            _result = ex.Result;
            Error = ex.Message;
            IsDone = true;
            CanUndo = true;
            DoneText = $"The reset of {GroupId} on {Topic} failed and may have been partly applied. " + WherePreviousOffsetsAre(_result);
        }
        catch (Exception ex)
        {
            Error = ex.Message;
            IsApplying = false;
            await RefreshPreviewAsync(keepError: true); // show what's there now, and keep saying why Apply failed
        }
        finally { IsApplying = false; }
    }

    private static string WherePreviousOffsetsAre(ResetResult r) => r.AuditLogError is null
        ? $"The previous offsets are in the audit log ({r.AuditLogPath})."
        : $"The audit log couldn't be written ({r.AuditLogError}). The previous offsets were {ListOffsets(r.PreviousOffsets)}.";

    private static string ListOffsets(IReadOnlyDictionary<int, long> offsets)
        => string.Join(", ", offsets.OrderBy(p => p.Key).Select(p => $"partition {p.Key}: {(p.Value < 0 ? "none" : p.Value)}"));

    private bool CanRunUndo() => CanUndo && !IsApplying;

    [RelayCommand(CanExecute = nameof(CanRunUndo))]
    private async Task UndoAsync()
    {
        if (_result is null) return;
        IsApplying = true;
        Error = null;
        try
        {
            var undo = new ResetOffsetsRequest
            {
                ClusterId = _connection.Id, GroupId = GroupId, Topic = Topic,
                Strategy = ResetStrategy.Explicit, Offsets = _result.PreviousOffsets,
            };
            var preview = await _clusters.PreviewResetAsync(undo);
            // Undo puts back the offsets from before the reset. If a consumer has committed since, that would silently
            // overwrite its progress, so each partition must still be where the reset left it (or, after a reset that
            // failed part way, where it was before). Core re-checks that nothing changes between this preview and Undo.
            var written = _result.Applied.Rows.ToDictionary(r => r.Partition, r => r.New);
            var moved = preview.Rows
                .Where(r => r.Current != written.GetValueOrDefault(r.Partition, r.Current) && r.Current != _result.PreviousOffsets[r.Partition])
                .ToList();
            if (moved.Count > 0)
            {
                Error = "Undo refused: the offsets moved after the reset ("
                        + string.Join(", ", moved.Select(r => $"partition {r.Partition} is now at {(r.Current < 0 ? "none" : r.Current)}, the reset wrote {written[r.Partition]}"))
                        + "), so a consumer has committed since, and Undo would overwrite its progress. To go back anyway, reset to "
                        + ListOffsets(_result.PreviousOffsets) + ".";
                return;
            }
            await _clusters.ApplyResetAsync(undo, preview);
            CanUndo = false;
            DoneText = "Undone: the previous offsets are back.";
        }
        catch (Exception ex) { Error = $"Undo failed: {ex.Message}"; }
        finally { IsApplying = false; }
    }

    /// <summary>Not while a write is on its way: its result, and Undo, would be lost with the dialog.</summary>
    public bool CanClose => !IsApplying;

    [RelayCommand(CanExecute = nameof(CanClose))]
    private void Close() => CloseRequested?.Invoke(IsDone);
}
