using System.Collections.ObjectModel;
using CommunityToolkit.Mvvm.ComponentModel;
using CommunityToolkit.Mvvm.Input;
using Gregor.Core;
using Gregor.Desktop.Services;

namespace Gregor.Desktop.ViewModels;

/// <summary>
/// The shell: cluster switcher, navigation, topic list, status bar. Pages (Messages, Consumer groups)
/// are their own ViewModels. Thin by design — all Kafka logic lives in Gregor.Core.
/// </summary>
public sealed record ShortcutItem(string Keys, string Action);

public partial class MainWindowViewModel : ObservableObject
{
    private readonly IClusterConnectionStore _connections;
    private readonly IClusterService _clusters;
    private readonly IDialogService _dialogs;
    private List<TopicInfo> _allTopics = [];
    private bool _suppressTopicOpen;

    public MainWindowViewModel(
        IClusterConnectionStore connections, IClusterService clusters, IDialogService dialogs,
        MessagesViewModel messages, ConsumerGroupsViewModel groups)
    {
        _connections = connections;
        _clusters = clusters;
        _dialogs = dialogs;
        Messages = messages;
        Groups = groups;
        Groups.BrowseUnconsumedRequested += OnBrowseUnconsumedRequested;
        _currentPage = messages;
    }

    public MessagesViewModel Messages { get; }
    public ConsumerGroupsViewModel Groups { get; }

    public ObservableCollection<ClusterConnection> Connections { get; } = [];
    public ObservableCollection<TopicInfo> Topics { get; } = [];

    [ObservableProperty] private ClusterConnection? _selectedConnection;
    [ObservableProperty] private TopicInfo? _selectedTopic;
    [ObservableProperty] private string _topicSearch = "";
    [ObservableProperty] private int _topicCount;

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(IsMessagesPage), nameof(IsGroupsPage))]
    private ObservableObject _currentPage;

    public bool IsMessagesPage => CurrentPage == Messages;
    public bool IsGroupsPage => CurrentPage == Groups;
    public bool HasConnections => Connections.Count > 0;

    // Keyboard shortcuts cheat sheet (F1)
    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(Shortcuts))]
    private string _modifierLabel = "Ctrl";
    [ObservableProperty] private bool _isShortcutsOpen;

    public IReadOnlyList<ShortcutItem> Shortcuts =>
    [
        new($"{ModifierLabel} K", "Search topics"),
        new($"{ModifierLabel} F", "Edit the filter"),
        new($"{ModifierLabel} Enter", "Browse"),
        new("Esc", "Stop reading"),
        new($"{ModifierLabel} L", "Load older"),
        new($"{ModifierLabel} Shift C", "Copy the selected value"),
        new($"{ModifierLabel} R", "Re-send the selected message"),
        new($"{ModifierLabel} P", "Produce a new message"),
        new($"{ModifierLabel} 1 / 2", "Topics / Consumer groups"),
        new("F5", "Refresh"),
        new("F1", "Show or hide this list"),
    ];

    [RelayCommand]
    private void ToggleShortcuts() => IsShortcutsOpen = !IsShortcutsOpen;

    /// <summary>F5: reload whatever the current page shows.</summary>
    [RelayCommand]
    private async Task RefreshAsync()
    {
        if (IsGroupsPage) await Groups.LoadAsync();
        else
        {
            await LoadTopicsAsync();
            if (Messages.BrowseCommand.CanExecute(null)) await Messages.BrowseCommand.ExecuteAsync(null);
        }
    }

    // Status bar
    [ObservableProperty] private string _connectionStatus = "Not connected";
    [ObservableProperty] private bool _isConnected;
    [ObservableProperty] private bool _connectionFailed;

    public async Task InitializeAsync()
    {
        foreach (var c in await _connections.GetAllAsync()) Connections.Add(c);
        OnPropertyChanged(nameof(HasConnections));
        SelectedConnection = Connections.FirstOrDefault();
    }

    partial void OnSelectedConnectionChanged(ClusterConnection? value)
    {
        Messages.SetConnection(value);
        Groups.SetConnection(value);
        _ = ConnectAsync();
    }

    partial void OnTopicSearchChanged(string value) => ApplyTopicSearch();

    partial void OnSelectedTopicChanged(TopicInfo? value)
    {
        if (value is null || _suppressTopicOpen) return;
        CurrentPage = Messages;
        _ = Messages.OpenTopicAsync(value);
    }

    [RelayCommand]
    private void ShowMessages() => CurrentPage = Messages;

    [RelayCommand]
    private async Task ShowGroupsAsync()
    {
        CurrentPage = Groups;
        await Groups.LoadAsync();
    }

    [RelayCommand]
    private async Task AddConnectionAsync()
    {
        var created = await _dialogs.EditConnectionAsync(null);
        if (created is null) return;
        await _connections.SaveAsync(created);
        Connections.Add(created);
        OnPropertyChanged(nameof(HasConnections));
        SelectedConnection = created;
    }

    [RelayCommand]
    private async Task EditConnectionAsync()
    {
        if (SelectedConnection is not { } current) return;
        var edited = await _dialogs.EditConnectionAsync(current);
        if (edited is null) return;
        await _connections.SaveAsync(edited);
        var index = Connections.IndexOf(current);
        Connections[index] = edited;
        SelectedConnection = edited;
    }

    [RelayCommand]
    private async Task RefreshTopicsAsync() => await LoadTopicsAsync();

    private async Task ConnectAsync()
    {
        Topics.Clear();
        _allTopics = [];
        TopicCount = 0;
        if (SelectedConnection is not { } conn)
        {
            ConnectionStatus = "Not connected";
            IsConnected = false;
            return;
        }

        ConnectionStatus = $"Connecting to {conn.BootstrapServers}…";
        IsConnected = false;
        ConnectionFailed = false;
        try
        {
            var brokers = await _clusters.TestConnectionAsync(conn);
            ConnectionStatus = $"Connected · {brokers} broker{(brokers == 1 ? "" : "s")}";
            IsConnected = true;
            await LoadTopicsAsync();
        }
        catch (Exception ex)
        {
            ConnectionStatus = $"Can't reach {conn.BootstrapServers}: {ex.Message}";
            ConnectionFailed = true;
        }
    }

    private async Task LoadTopicsAsync()
    {
        if (SelectedConnection is not { } conn) return;
        _allTopics = (await _clusters.GetTopicsAsync(conn.Id)).ToList();
        TopicCount = _allTopics.Count;
        ApplyTopicSearch();
    }

    private void ApplyTopicSearch()
    {
        // Clearing the list makes the ListBox null the selection; restore it without reopening the topic.
        var selected = SelectedTopic?.Name;
        _suppressTopicOpen = true;
        try
        {
            Topics.Clear();
            foreach (var t in _allTopics.Where(t => t.Name.Contains(TopicSearch, StringComparison.OrdinalIgnoreCase)))
                Topics.Add(t);
            SelectedTopic = Topics.FirstOrDefault(t => t.Name == selected);
        }
        finally { _suppressTopicOpen = false; }
    }

    private async void OnBrowseUnconsumedRequested(string groupId, string topic, IReadOnlyDictionary<int, long> startOffsets)
    {
        TopicSearch = "";
        var info = _allTopics.FirstOrDefault(t => t.Name == topic);
        if (info is null) return;
        _suppressTopicOpen = true;
        try { SelectedTopic = Topics.FirstOrDefault(t => t.Name == topic); }
        finally { _suppressTopicOpen = false; }
        CurrentPage = Messages;
        await Messages.OpenUnconsumedAsync(info, groupId, startOffsets);
    }
}
