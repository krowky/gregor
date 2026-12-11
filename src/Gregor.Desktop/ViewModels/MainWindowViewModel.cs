using System.Collections.ObjectModel;
using CommunityToolkit.Mvvm.ComponentModel;
using CommunityToolkit.Mvvm.Input;
using Gregor.Core;

namespace Gregor.Desktop.ViewModels;

/// <summary>
/// Thin: only calls Core services and maps results to bindable state.
/// Anything a web client would also need belongs in Gregor.Core, not here.
/// </summary>
public partial class MainWindowViewModel(
    IClusterConnectionStore connections,
    IClusterService clusters,
    IMessageBrowser browser) : ObservableObject
{
    private CancellationTokenSource? _browseCts;

    public ObservableCollection<ClusterConnection> Connections { get; } = [];
    public ObservableCollection<TopicInfo> Topics { get; } = [];
    public ObservableCollection<KafkaMessage> Messages { get; } = [];
    public IReadOnlyList<StartFrom> StartModes { get; } = Enum.GetValues<StartFrom>();

    [ObservableProperty] private ClusterConnection? _selectedConnection;
    [ObservableProperty] private TopicInfo? _selectedTopic;
    [ObservableProperty] private KafkaMessage? _selectedMessage;
    [ObservableProperty] private string _topicSearch = "";
    [ObservableProperty] private StartFrom _startFrom = StartFrom.Newest;
    [ObservableProperty] private decimal? _limit = 500;
    [ObservableProperty] private string? _filter;
    [ObservableProperty] private string _status = "Ready";

    [ObservableProperty]
    [NotifyCanExecuteChangedFor(nameof(BrowseCommand))]
    [NotifyCanExecuteChangedFor(nameof(StopCommand))]
    private bool _isBrowsing;

    // New-connection form
    [ObservableProperty] private string _newName = "local";
    [ObservableProperty] private string _newBootstrap = "localhost:9092";

    private List<TopicInfo> _allTopics = [];
    private bool _suppressAutoBrowse;

    public async Task InitializeAsync()
    {
        foreach (var c in await connections.GetAllAsync()) Connections.Add(c);
        SelectedConnection = Connections.FirstOrDefault();
    }

    [RelayCommand]
    private async Task AddConnectionAsync()
    {
        if (string.IsNullOrWhiteSpace(NewName) || string.IsNullOrWhiteSpace(NewBootstrap)) return;
        var conn = new ClusterConnection { Name = NewName.Trim(), BootstrapServers = NewBootstrap.Trim() };
        await connections.SaveAsync(conn);
        Connections.Add(conn);
        SelectedConnection = conn;
    }

    partial void OnSelectedConnectionChanged(ClusterConnection? value) => _ = LoadTopicsAsync();

    partial void OnTopicSearchChanged(string value) => ApplyTopicSearch();

    partial void OnSelectedTopicChanged(TopicInfo? value)
    {
        BrowseCommand.NotifyCanExecuteChanged();
        if (value is not null && !_suppressAutoBrowse) _ = BrowseAsync();
    }

    [RelayCommand]
    private async Task LoadTopicsAsync()
    {
        Topics.Clear();
        _allTopics = [];
        if (SelectedConnection is null) return;

        try
        {
            Status = $"Loading topics from {SelectedConnection.Name}…";
            _allTopics = (await clusters.GetTopicsAsync(SelectedConnection.Id)).ToList();
            ApplyTopicSearch();
            Status = $"{_allTopics.Count} topics";
        }
        catch (Exception ex)
        {
            Status = $"Error: {ex.Message}";
        }
    }

    private void ApplyTopicSearch()
    {
        // Clearing the list makes the ListBox null the selection; restore it without re-browsing.
        var selected = SelectedTopic;
        _suppressAutoBrowse = true;
        try
        {
            Topics.Clear();
            foreach (var t in _allTopics.Where(t => t.Name.Contains(TopicSearch, StringComparison.OrdinalIgnoreCase)))
                Topics.Add(t);
            if (selected is not null && Topics.Contains(selected)) SelectedTopic = selected;
        }
        finally { _suppressAutoBrowse = false; }
    }

    private bool CanBrowse() => SelectedConnection is not null && SelectedTopic is not null && !IsBrowsing;

    [RelayCommand(CanExecute = nameof(CanBrowse))]
    private async Task BrowseAsync()
    {
        if (SelectedConnection is null || SelectedTopic is null) return;

        _browseCts?.Cancel();
        var cts = _browseCts = new CancellationTokenSource();
        var ct = cts.Token;

        Messages.Clear();
        IsBrowsing = true;
        Status = $"Reading {SelectedTopic.Name}…";

        var request = new BrowseRequest
        {
            ClusterId = SelectedConnection.Id,
            Topic = SelectedTopic.Name,
            StartFrom = StartFrom,
            Limit = (int)(Limit ?? 500),
            Filter = Filter,
        };

        try
        {
            // Continuations resume on the UI thread (Avalonia's SynchronizationContext), so adding is safe.
            // TODO: for very large reads, buffer and add in batches to reduce layout passes.
            await foreach (var msg in browser.BrowseAsync(request, ct))
            {
                if (ct.IsCancellationRequested) break;
                Messages.Add(msg);
            }
            ct.ThrowIfCancellationRequested();

            if (StartFrom == StartFrom.Newest)
                SortNewestFirst();

            Status = $"{Messages.Count} messages";
        }
        catch (OperationCanceledException)
        {
            if (cts == _browseCts) Status = $"Stopped — {Messages.Count} messages";
        }
        catch (Exception ex)
        {
            if (cts == _browseCts) Status = $"Error: {ex.Message}";
        }
        finally
        {
            // A newer browse may have started (e.g. user clicked another topic); only the latest owns the state.
            if (cts == _browseCts)
            {
                IsBrowsing = false;
                _browseCts = null;
            }
            cts.Dispose();
        }
    }

    private bool CanStop() => IsBrowsing;

    [RelayCommand(CanExecute = nameof(CanStop))]
    private void Stop() => _browseCts?.Cancel();

    private void SortNewestFirst()
    {
        // Kafka only orders within a partition; for a cross-partition view, merge by timestamp.
        var sorted = Messages.OrderByDescending(m => m.Timestamp).ThenByDescending(m => m.Offset).ToList();
        Messages.Clear();
        foreach (var m in sorted) Messages.Add(m);
    }
}
