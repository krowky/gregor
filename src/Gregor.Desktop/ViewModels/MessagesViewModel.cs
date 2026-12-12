using System.Collections.ObjectModel;
using System.Globalization;
using CommunityToolkit.Mvvm.ComponentModel;
using CommunityToolkit.Mvvm.Input;
using Gregor.Core;
using Gregor.Desktop.Services;

namespace Gregor.Desktop.ViewModels;

public partial class MessagesViewModel(
    IMessageBrowser browser,
    IClusterService clusters,
    IMessageFilterFactory filters,
    IMessageProducer producer,
    IDialogService dialogs,
    TimeProvider time) : ObservableObject
{
    private const string AllPartitions = "All partitions";
    /// <summary>How many messages one read may scan with a filter (Load older continues from there).</summary>
    public const int MaxScanned = 1_000_000;
    private CancellationTokenSource? _browseCts;
    private ClusterConnection? _connection;
    private IReadOnlyDictionary<int, long>? _unconsumedStarts;
    private BrowseStats? _lastStats;
    private List<int> _partitionIds = [];

    /// <summary>Replaced as a whole after each read (one notification instead of one per row — matters at 100k rows).</summary>
    [ObservableProperty] private ObservableCollection<KafkaMessage> _messages = [];
    public ObservableCollection<string> PartitionOptions { get; } = [AllPartitions];

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(HasTopic), nameof(TopicTitle), nameof(PartitionsChip), nameof(MessagesChip), nameof(ReplicationChip))]
    [NotifyCanExecuteChangedFor(nameof(BrowseCommand), nameof(ProduceCommand))]
    private TopicInfo? _topic;

    public bool HasTopic => Topic is not null;
    public string TopicTitle => Topic?.Name ?? "";
    public string PartitionsChip => Topic is null ? "" : $"{Topic.PartitionCount} partition{(Topic.PartitionCount == 1 ? "" : "s")}";
    public string MessagesChip => Topic is null ? "" : $"{Topic.MessageCount:N0} messages";
    public string ReplicationChip => Topic is null ? "" : $"RF {Topic.ReplicationFactor}";

    // Query bar
    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(IsOffsetMode), nameof(IsTimeMode))]
    private StartFrom _startFrom = StartFrom.Newest;
    public bool IsOffsetMode => StartFrom == StartFrom.Offset && _unconsumedStarts is null;
    public bool IsTimeMode => StartFrom == StartFrom.Timestamp;

    [ObservableProperty] private string _offsetText = "0";
    [ObservableProperty] private string _timeText = time.GetUtcNow().AddHours(-1).ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture);
    [ObservableProperty] private int _selectedPartitionIndex;
    [ObservableProperty] private decimal? _limit = 500;

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(HasFilterError))]
    [NotifyCanExecuteChangedFor(nameof(BrowseCommand))]
    private string? _filterError;
    public bool HasFilterError => FilterError is not null;

    [ObservableProperty] private string? _filter;
    partial void OnFilterChanged(string? value) => FilterError = filters.Validate(value);

    // Results
    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(HasSelection), nameof(SelectedHeadersCount), nameof(HeadersTabTitle), nameof(SelectedHeaderLines), nameof(SelectedMeta), nameof(SelectedFormatChip))]
    [NotifyCanExecuteChangedFor(nameof(CopyValueCommand), nameof(ResendCommand))]
    private KafkaMessage? _selectedMessage;
    public bool HasSelection => SelectedMessage is not null;
    public int SelectedHeadersCount => SelectedMessage?.Headers.Count ?? 0;
    public string HeadersTabTitle => SelectedHeadersCount == 0 ? "Headers" : $"Headers ({SelectedHeadersCount})";
    public IReadOnlyList<string> SelectedHeaderLines => SelectedMessage?.Headers.Select(h => $"{h.Key}: {h.Value}").ToList() ?? [];
    public string SelectedMeta => SelectedMessage is { } m ? $"partition {m.Partition} · offset {m.Offset} · {m.SizeBytes:N0} B" : "";
    public string SelectedFormatChip => SelectedMessage?.Value.Format switch
    {
        PayloadFormat.Avro => $"Avro · schema {SelectedMessage.Value.SchemaId}",
        PayloadFormat.JsonSchema => $"JSON Schema · {SelectedMessage.Value.SchemaId}",
        PayloadFormat.Protobuf => $"Protobuf · schema {SelectedMessage.Value.SchemaId}",
        PayloadFormat.SchemaRegistry => $"Schema {SelectedMessage.Value.SchemaId}",
        PayloadFormat.Json => "JSON",
        PayloadFormat.Text => "Text",
        PayloadFormat.Binary => "Binary",
        PayloadFormat.Empty => "Empty",
        _ => "",
    };

    [ObservableProperty] private string _summary = "";
    [ObservableProperty] private string? _error;
    [ObservableProperty] private string? _unconsumedBanner;

    [ObservableProperty]
    [NotifyCanExecuteChangedFor(nameof(BrowseCommand), nameof(StopCommand), nameof(LoadOlderCommand))]
    private bool _isBrowsing;

    [ObservableProperty]
    [NotifyCanExecuteChangedFor(nameof(LoadOlderCommand))]
    private bool _canLoadOlder;

    public void SetConnection(ClusterConnection? connection)
    {
        _browseCts?.Cancel();
        _connection = connection;
        Topic = null;
        Messages = [];
        Summary = "";
        Error = null;
        ClearUnconsumedState();
    }

    public async Task OpenTopicAsync(TopicInfo topic)
    {
        ClearUnconsumedState();
        await LoadTopicAsync(topic);
        if (StartFrom == StartFrom.Offset) StartFrom = StartFrom.Newest;
        await BrowseAsync();
    }

    /// <summary>"Browse unconsumed" from Consumer groups: start each partition at the group's next offset.</summary>
    public async Task OpenUnconsumedAsync(TopicInfo topic, string groupId, IReadOnlyDictionary<int, long> startOffsets)
    {
        await LoadTopicAsync(topic);
        _unconsumedStarts = startOffsets;
        UnconsumedBanner = $"Not yet consumed by {groupId} — each partition starts at the group's committed offset.";
        SelectedPartitionIndex = 0;
        StartFrom = StartFrom.Offset;
        OnPropertyChanged(nameof(IsOffsetMode));
        await BrowseAsync();
    }

    private async Task LoadTopicAsync(TopicInfo topic)
    {
        Topic = topic;
        SelectedMessage = null;
        PartitionOptions.Clear();
        PartitionOptions.Add(AllPartitions);
        _partitionIds = Enumerable.Range(0, topic.PartitionCount).ToList();
        if (_connection is not null)
        {
            try { _partitionIds = (await clusters.GetPartitionsAsync(_connection.Id, topic.Name)).Select(p => p.Partition).ToList(); }
            catch { /* fall back to 0..n-1 */ }
        }
        foreach (var p in _partitionIds) PartitionOptions.Add($"Partition {p}");
        SelectedPartitionIndex = 0;
    }

    [RelayCommand]
    private void ClearUnconsumed()
    {
        ClearUnconsumedState();
        StartFrom = StartFrom.Newest;
        _ = BrowseAsync();
    }

    private void ClearUnconsumedState()
    {
        _unconsumedStarts = null;
        UnconsumedBanner = null;
        OnPropertyChanged(nameof(IsOffsetMode));
    }

    partial void OnStartFromChanged(StartFrom value)
    {
        if (value != StartFrom.Offset && _unconsumedStarts is not null) ClearUnconsumedState();
    }

    private bool CanBrowse() => HasTopic && !IsBrowsing && !HasFilterError;

    [RelayCommand(CanExecute = nameof(CanBrowse))]
    private Task BrowseAsync() => RunBrowseAsync(olderPage: false);

    private bool CanRunLoadOlder() => CanLoadOlder && !IsBrowsing;

    [RelayCommand(CanExecute = nameof(CanRunLoadOlder))]
    private Task LoadOlderAsync() => RunBrowseAsync(olderPage: true);

    private bool CanStop() => IsBrowsing;

    [RelayCommand(CanExecute = nameof(CanStop))]
    private void Stop() => _browseCts?.Cancel();

    private async Task RunBrowseAsync(bool olderPage)
    {
        if (_connection is null || Topic is null) return;
        if (olderPage && _lastStats is null) return;

        _browseCts?.Cancel();
        var cts = _browseCts = new CancellationTokenSource();
        var ct = cts.Token;

        if (!olderPage)
        {
            Messages = [];
            SelectedMessage = null;
        }
        Error = null;
        IsBrowsing = true;
        CanLoadOlder = false;
        Summary = olderPage ? "Loading older messages…" : $"Reading {Topic.Name}…";

        BrowseStats? stats = null;
        var request = BuildRequest(olderPage) with
        {
            OnCompleted = s => stats = s,
            OnProgress = (scannedSoFar, matched) => Avalonia.Threading.Dispatcher.UIThread.Post(() =>
            {
                if (cts == _browseCts) Summary = $"Scanning… {scannedSoFar:N0} scanned · {matched:N0} {(string.IsNullOrWhiteSpace(Filter) ? "messages" : "matches")}";
            }),
        };
        var batch = new List<KafkaMessage>();

        try
        {
            await foreach (var msg in browser.BrowseAsync(request, ct))
            {
                if (ct.IsCancellationRequested) break;
                batch.Add(msg);
            }
            ct.ThrowIfCancellationRequested();

            // Cross-partition view: merge by timestamp. Newest pages show newest first; other modes read forward.
            var ordered = request.StartFrom == StartFrom.Newest
                ? batch.OrderByDescending(m => m.Timestamp).ThenByDescending(m => m.Offset)
                : batch.OrderBy(m => m.Timestamp).ThenBy(m => m.Offset);
            Messages = olderPage ? new(Messages.Concat(ordered)) : new(ordered);
            if (!olderPage) SelectedMessage = Messages.FirstOrDefault();

            _lastStats = stats;
            CanLoadOlder = request.StartFrom == StartFrom.Newest && stats is { HasOlder: true };
            Summary = BuildSummary(stats, olderPage, batch.Count);
        }
        catch (OperationCanceledException)
        {
            if (cts == _browseCts)
            {
                Messages = olderPage ? new(Messages.Concat(batch)) : new(batch);
                Summary = $"Stopped · {Messages.Count:N0} messages";
            }
        }
        catch (Exception ex)
        {
            if (cts == _browseCts) { Error = ex.Message; Summary = ""; }
        }
        finally
        {
            if (cts == _browseCts)
            {
                IsBrowsing = false;
                _browseCts = null;
            }
            cts.Dispose();
        }
    }

    private BrowseRequest BuildRequest(bool olderPage)
    {
        int? partition = SelectedPartitionIndex > 0 ? _partitionIds[SelectedPartitionIndex - 1] : null;
        var limit = (int)(Limit ?? 500);

        if (olderPage)
            return new BrowseRequest
            {
                ClusterId = _connection!.Id, Topic = Topic!.Name, StartFrom = StartFrom.Newest, Partition = partition, Limit = limit,
                Filter = Filter, MaxScanned = MaxScanned, EndBefore = _lastStats!.OlderPageBounds(_partitionIds),
            };

        var request = new BrowseRequest
        {
            ClusterId = _connection!.Id, Topic = Topic!.Name, StartFrom = StartFrom, Partition = partition, Limit = limit, Filter = Filter,
            MaxScanned = MaxScanned,
        };

        return StartFrom switch
        {
            StartFrom.Offset when _unconsumedStarts is not null => request with { StartOffsets = _unconsumedStarts, Partition = null },
            StartFrom.Offset => request with { Offset = long.TryParse(OffsetText, out var o) ? o : 0 },
            StartFrom.Timestamp => request with
            {
                Timestamp = DateTimeOffset.TryParse(TimeText, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var t) ? t : time.GetUtcNow().AddHours(-1),
            },
            _ => request,
        };
    }

    private string BuildSummary(BrowseStats? stats, bool olderPage, int added)
    {
        var order = StartFrom == StartFrom.Newest || olderPage ? "newest first" : "oldest first";
        var scanned = !string.IsNullOrWhiteSpace(Filter) && stats is not null ? $" · {stats.Scanned:N0} scanned" : "";
        var older = olderPage && added == 0 ? " · no older messages" : "";
        var capped = stats is not null && stats.Scanned >= MaxScanned ? $" · stopped at the {MaxScanned:N0}-message scan limit" : "";
        var noun = string.IsNullOrWhiteSpace(Filter)
            ? (Messages.Count == 1 ? "message" : "messages")
            : (Messages.Count == 1 ? "match" : "matches");
        return $"{Messages.Count:N0} {noun}{scanned} · {order}{older}{capped}";
    }

    [RelayCommand(CanExecute = nameof(HasSelection))]
    private Task CopyValueAsync() => dialogs.CopyTextAsync(SelectedMessage!.Value.Display);

    [RelayCommand(CanExecute = nameof(HasSelection))]
    private async Task ResendAsync()
    {
        if (_connection is null || SelectedMessage is not { } m) return;
        var vm = new ProduceViewModel(producer, filters, _connection, m.Topic);
        vm.LoadFrom(m);
        await dialogs.ProduceAsync(vm);
    }

    [RelayCommand(CanExecute = nameof(HasTopic))]
    private async Task ProduceAsync()
    {
        if (_connection is null || Topic is null) return;
        await dialogs.ProduceAsync(new ProduceViewModel(producer, filters, _connection, Topic.Name));
    }
}
