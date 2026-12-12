using System.Collections.ObjectModel;
using CommunityToolkit.Mvvm.ComponentModel;
using CommunityToolkit.Mvvm.Input;
using Gregor.Core;

namespace Gregor.Desktop.ViewModels;

public sealed record GroupListItem(ConsumerGroupDetails Details)
{
    public string GroupId => Details.GroupId;
    public string StateText => $"{Details.State} · {Details.MemberCount} member{(Details.MemberCount == 1 ? "" : "s")}";
    public string LagText => Details.TotalLag.ToString("N0");
    public bool IsLagging => Details.TotalLag > 0;
}

public sealed partial class TopicLagSection(string groupId, string topic, IReadOnlyList<ConsumerGroupLag> partitions, Action<TopicLagSection> browse, Func<TopicLagSection, Task> reset) : ObservableObject
{
    public string GroupId { get; } = groupId;
    public string Topic { get; } = topic;
    public IReadOnlyList<ConsumerGroupLag> Partitions { get; } = partitions;
    public long Lag => Partitions.Sum(p => p.Lag);
    public string LagText => $"{Lag:N0} behind";
    public bool IsLagging => Lag > 0;

    [RelayCommand]
    private void BrowseUnconsumed() => browse(this);

    [RelayCommand]
    private Task ResetOffsetsAsync() => reset(this);
}

public partial class ConsumerGroupsViewModel(IClusterService clusters, Services.IDialogService dialogs, TimeProvider time) : ObservableObject
{
    private ClusterConnection? _connection;
    private List<GroupListItem> _all = [];
    private CancellationTokenSource? _loadCts;

    public event Action<string, string, IReadOnlyDictionary<int, long>>? BrowseUnconsumedRequested;

    public ObservableCollection<GroupListItem> Groups { get; } = [];
    public ObservableCollection<TopicLagSection> Sections { get; } = [];

    [ObservableProperty] private string _search = "";
    [ObservableProperty] private string _status = "";
    [ObservableProperty] private bool _isLoading;

    [ObservableProperty]
    [NotifyPropertyChangedFor(nameof(HasSelection), nameof(TotalLagText), nameof(StateText), nameof(MembersText),
        nameof(PartitionsText), nameof(TopicsText), nameof(ConsumedText), nameof(ConsumedSubText), nameof(IsLagging), nameof(StatusChip))]
    private GroupListItem? _selectedGroup;

    public bool HasSelection => SelectedGroup is not null;
    private ConsumerGroupDetails? D => SelectedGroup?.Details;
    public bool IsLagging => D?.TotalLag > 0;
    public string StatusChip => IsLagging ? "Lagging" : "Up to date";
    public string TotalLagText => D?.TotalLag.ToString("N0") ?? "";
    public string StateText => D?.State ?? "";
    public string MembersText => D is null ? "" : D.MemberCount == 0 ? "no active members" : $"{D.MemberCount} active member{(D.MemberCount == 1 ? "" : "s")}";
    public string PartitionsText => D?.Partitions.Count.ToString() ?? "";
    public string TopicsText => D is null ? "" : $"{D.Topics.Count} topic{(D.Topics.Count == 1 ? "" : "s")}";
    public string ConsumedText => D is null ? "" : $"{Consumed(D):N0} / {Retained(D):N0}";
    // Rounded down, so 100% means everything was consumed.
    public string ConsumedSubText => D is null || Retained(D) == 0 ? "" : $"{Math.Floor(100.0 * Consumed(D) / Retained(D)):0}% of retained messages";

    private static long Retained(ConsumerGroupDetails d) => d.Partitions.Sum(p => p.HighOffset - p.LowOffset);
    // A commit past the end of the log (the topic was recreated or truncated) counts as everything consumed, not more.
    private static long Consumed(ConsumerGroupDetails d) => d.Partitions.Sum(p => Math.Min(p.NextOffset, p.HighOffset) - p.LowOffset);

    public void SetConnection(ClusterConnection? connection)
    {
        // A load still running is for the previous cluster.
        _loadCts?.Cancel();
        _loadCts = null;
        IsLoading = false;
        Status = "";
        _connection = connection;
        _all = [];
        Groups.Clear();
        Sections.Clear();
        SelectedGroup = null;
    }

    partial void OnSearchChanged(string value) => ApplySearch();

    partial void OnSelectedGroupChanged(GroupListItem? value)
    {
        Sections.Clear();
        if (value is null) return;
        foreach (var g in value.Details.Partitions.GroupBy(p => p.Topic).OrderBy(g => g.Key))
            Sections.Add(new TopicLagSection(value.GroupId, g.Key, g.OrderBy(p => p.Partition).ToList(), OnBrowse, OnResetAsync));
    }

    [RelayCommand]
    public async Task LoadAsync()
    {
        if (_connection is not { } connection) return;
        _loadCts?.Cancel();
        var cts = _loadCts = new CancellationTokenSource();
        IsLoading = true;
        Status = "Loading consumer groups…";
        try
        {
            var groups = await clusters.GetConsumerGroupsAsync(connection.Id, cts.Token);
            // Details per group in parallel (a few admin calls each); fine for typical clusters.
            using var gate = new SemaphoreSlim(8);
            var details = await Task.WhenAll(groups.Select(async g =>
            {
                await gate.WaitAsync(cts.Token);
                try { return await clusters.GetConsumerGroupDetailsAsync(connection.Id, g.GroupId, cts.Token); }
                finally { gate.Release(); }
            }));
            if (cts.IsCancellationRequested) return;

            // Keep the group selected now (it may have changed while loading), with its fresh numbers.
            var selected = SelectedGroup?.GroupId;
            _all = details.Select(d => new GroupListItem(d)).OrderByDescending(g => g.Details.TotalLag).ThenBy(g => g.GroupId, StringComparer.OrdinalIgnoreCase).ToList();
            ApplySearch();
            SelectedGroup = Groups.FirstOrDefault(g => g.GroupId == selected) ?? Groups.FirstOrDefault();
            Status = $"{_all.Count} group{(_all.Count == 1 ? "" : "s")}";
        }
        catch (Exception ex) when (!cts.IsCancellationRequested) { Status = $"Error: {ex.Message}"; }
        catch (Exception) { } // replaced by a newer load, or the cluster changed
        finally { if (cts == _loadCts) IsLoading = false; }
    }

    private void ApplySearch()
    {
        var selected = SelectedGroup;
        Groups.Clear();
        foreach (var g in _all.Where(g => g.GroupId.Contains(Search, StringComparison.OrdinalIgnoreCase))) Groups.Add(g);
        // The details only ever show a group in the list.
        SelectedGroup = selected is not null && Groups.Contains(selected) ? selected : null;
    }

    // The dialog is for the group and topic that were clicked, whatever is selected by the time the partitions arrive.
    private async Task OnResetAsync(TopicLagSection section)
    {
        if (_connection is not { } connection) return;
        IEnumerable<int> partitions;
        try { partitions = (await clusters.GetPartitionsAsync(connection.Id, section.Topic)).Select(p => p.Partition); }
        catch { partitions = section.Partitions.Select(p => p.Partition); }
        if (_connection?.Id != connection.Id) return; // another cluster was opened meanwhile
        var changed = await dialogs.ResetOffsetsAsync(new ResetOffsetsViewModel(clusters, time, connection, section.GroupId, section.Topic, partitions));
        if (changed) await LoadAsync();
    }

    private void OnBrowse(TopicLagSection section)
    {
        var starts = section.Partitions.ToDictionary(p => p.Partition, p => p.NextOffset);
        BrowseUnconsumedRequested?.Invoke(section.GroupId, section.Topic, starts);
    }
}
