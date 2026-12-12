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
    private readonly ClusterConnection _connection;
    private readonly List<int> _partitionIds;
    private CancellationTokenSource? _previewCts;
    private ResetResult? _result;

    public ResetOffsetsViewModel(IClusterService clusters, ClusterConnection connection, string groupId, string topic, IEnumerable<int> partitionIds)
    {
        _clusters = clusters;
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
    [ObservableProperty] private string _timeText = DateTime.UtcNow.AddHours(-1).ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture);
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
    [ObservableProperty] private bool _isLoading;
    [ObservableProperty] private string? _error;

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(IsEditing), nameof(PreviewTitle))]
    [NotifyCanExecuteChangedFor(nameof(ApplyCommand))]
    private bool _isDone;
    public bool IsEditing => !IsDone;
    public string PreviewTitle => IsDone ? "APPLIED" : "PREVIEW";

    [ObservableProperty][NotifyCanExecuteChangedFor(nameof(ApplyCommand), nameof(UndoCommand))] private bool _isApplying;
    [ObservableProperty] private string _doneText = "";
    [ObservableProperty][NotifyCanExecuteChangedFor(nameof(UndoCommand))] private bool _canUndo;

    public Task InitializeAsync() => RefreshPreviewAsync();

    partial void OnStrategyChanged(ResetStrategy value) => _ = RefreshPreviewAsync();
    partial void OnOffsetTextChanged(string value) => _ = RefreshPreviewAsync(debounce: true);
    partial void OnTimeTextChanged(string value) => _ = RefreshPreviewAsync(debounce: true);
    partial void OnShiftTextChanged(string value) => _ = RefreshPreviewAsync(debounce: true);
    partial void OnSelectedPartitionIndexChanged(int value) => _ = RefreshPreviewAsync();

    private ResetOffsetsRequest BuildRequest() => new()
    {
        ClusterId = _connection.Id,
        GroupId = GroupId,
        Topic = Topic,
        Strategy = Strategy,
        Offset = long.TryParse(OffsetText, out var o) ? o : 0,
        Timestamp = DateTimeOffset.TryParse(TimeText, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var t) ? t : null,
        Shift = long.TryParse(ShiftText, out var sh) ? sh : 0,
        Partitions = SelectedPartitionIndex > 0 ? [_partitionIds[SelectedPartitionIndex - 1]] : null,
    };

    private async Task RefreshPreviewAsync(bool debounce = false)
    {
        if (IsDone) return;
        _previewCts?.Cancel();
        var cts = _previewCts = new CancellationTokenSource();
        try
        {
            if (debounce) await Task.Delay(350, cts.Token);
            IsLoading = true;
            Error = null;
            var preview = await _clusters.PreviewResetAsync(BuildRequest(), cts.Token);
            if (cts.IsCancellationRequested) return;
            Preview = preview;
            Rows.Clear();
            foreach (var r in preview.Rows) Rows.Add(r);
        }
        catch (OperationCanceledException) { }
        catch (Exception ex) { if (cts == _previewCts) Error = ex.Message; }
        finally { if (cts == _previewCts) IsLoading = false; }
    }

    private bool CanApply() => Preview is { CanApply: true } && !IsApplying && !IsDone
        && string.Equals(ConfirmText.Trim(), GroupId, StringComparison.Ordinal);

    [RelayCommand(CanExecute = nameof(CanApply))]
    private async Task ApplyAsync()
    {
        IsApplying = true;
        Error = null;
        try
        {
            _result = await _clusters.ApplyResetAsync(BuildRequest(), Preview!);
            IsDone = true;
            CanUndo = true;
            DoneText = $"Offsets of {GroupId} on {Topic} were reset at {_result.AppliedAt:HH:mm:ss} UTC. "
                     + $"The previous offsets are in the audit log ({_result.AuditLogPath}).";
        }
        catch (Exception ex)
        {
            Error = ex.Message;
            await RefreshPreviewAsync(); // show what's there now
        }
        finally { IsApplying = false; }
    }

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
            await _clusters.ApplyResetAsync(undo, await _clusters.PreviewResetAsync(undo));
            CanUndo = false;
            DoneText = "Undone: the previous offsets are back.";
        }
        catch (Exception ex) { Error = $"Undo failed: {ex.Message}"; }
        finally { IsApplying = false; }
    }

    [RelayCommand]
    private void Close() => CloseRequested?.Invoke(IsDone);
}
