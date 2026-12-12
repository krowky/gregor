using System.Globalization;
using Gregor.Core;
using Gregor.Desktop.Services;
using Gregor.Desktop.ViewModels;
using Microsoft.Extensions.Time.Testing;

namespace Gregor.Desktop.Tests;

/// <summary>
/// The consumer groups screen driven by random sequences of user actions (switch clusters, refresh, search, select,
/// Browse unconsumed, Reset offsets) while groups commit, appear and disappear, and the cluster answers in any order
/// or fails. After every step the screen may only show the open cluster's groups that match the search, in lag order,
/// with the details of a group in the list; the numbers agree with each other; a reset dialog opens for the group,
/// topic and cluster that were clicked; and once everything has answered, a refresh shows the cluster as it is.
/// </summary>
public class ConsumerGroupsScreenTests
{
    private static readonly ClusterConnection[] Clusters = [FakeBrowser.ClusterA, FakeBrowser.ClusterB];
    private static readonly string[] Searches = ["", "bil", "SHIP", "a-", "zzz"];
    private static readonly string[] GroupNames = ["billing", "Shipping", "audit"];
    /// <summary>Topic → partition → (low, high) watermarks: a truncated log, an empty one.</summary>
    private static readonly Dictionary<string, (long Low, long High)[]> Logs = new()
    {
        ["orders"] = [(0, 10), (5, 20)],
        ["payments"] = [(7, 7)],
    };
    private static readonly long?[] CommitKinds = [null, 2, 6, 10, 20, 25]; // none, below low, in range, at high, past high

    // --- A cluster that answers whenever the test says ---

    internal sealed class FakeGroups : IClusterService
    {
        public sealed record Group(int Members, Dictionary<(string Topic, int Partition), long> Committed);

        /// <summary>Cluster → group id → group. A group that isn't there is gone (deleted, or never existed).</summary>
        public Dictionary<Guid, Dictionary<string, Group>> State { get; } = Clusters.ToDictionary(c => c.Id, c =>
            GroupNames.Take(c == FakeBrowser.ClusterA ? 3 : 2).ToDictionary(n => $"{c.Name.ToLowerInvariant()}-{n}",
                _ => new Group(0, new Dictionary<(string, int), long> { [("orders", 0)] = 6 })));

        public sealed record Call(string What, Guid Cluster, CancellationToken Token, Func<object> Answer, TaskCompletionSource<object> Result);
        public List<Call> Pending { get; } = [];

        private Task<T> Ask<T>(string what, Guid cluster, CancellationToken ct, Func<T> answer)
        {
            // The answer is what the cluster looked like when asked: a slow answer arriving late is out of date.
            var snapshot = answer();
            var call = new Call(what, cluster, ct, () => snapshot!, new TaskCompletionSource<object>());
            Pending.Add(call);
            return call.Result.Task.ContinueWith(t => (T)t.GetAwaiter().GetResult(), CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        }

        public Call Answer(int index) { var c = Take(index); c.Result.SetResult(c.Answer()); return c; }
        public Call Fail(int index) { var c = Take(index); c.Result.SetException(new TimeoutException($"{c.What} timed out")); return c; }

        private Call Take(int index)
        {
            var call = Pending[index % Pending.Count];
            Pending.Remove(call);
            return call;
        }

        public Task<IReadOnlyList<ConsumerGroupInfo>> GetConsumerGroupsAsync(Guid clusterId, CancellationToken ct = default)
            => Ask<IReadOnlyList<ConsumerGroupInfo>>("list", clusterId, ct,
                () => State[clusterId].Keys.Order(StringComparer.OrdinalIgnoreCase).Select(g => new ConsumerGroupInfo(g, "Empty", false)).ToList());

        public Task<ConsumerGroupDetails> GetConsumerGroupDetailsAsync(Guid clusterId, string groupId, CancellationToken ct = default)
            => Ask("details " + groupId, clusterId, ct, () => Details(clusterId, groupId));

        public Task<IReadOnlyList<PartitionInfo>> GetPartitionsAsync(Guid clusterId, string topic, CancellationToken ct = default)
            => Ask<IReadOnlyList<PartitionInfo>>("partitions " + topic, clusterId, ct,
                () => Logs[topic].Select((w, p) => new PartitionInfo(p, 1, 1, 1, w.Low, w.High)).ToList());

        /// <summary>As Kafka describes it: a group that is gone is "Dead" with no members and no offsets.</summary>
        public ConsumerGroupDetails Details(Guid clusterId, string groupId)
            => State[clusterId].TryGetValue(groupId, out var g)
                ? new ConsumerGroupDetails(groupId, g.Members > 0 ? "Stable" : "Empty", g.Members, g.Committed
                    .OrderBy(x => x.Key.Topic, StringComparer.Ordinal).ThenBy(x => x.Key.Partition)
                    .Select(x => new ConsumerGroupLag(groupId, x.Key.Topic, x.Key.Partition, x.Value, Logs[x.Key.Topic][x.Key.Partition].Low,
                        Logs[x.Key.Topic][x.Key.Partition].High)).ToList())
                : new ConsumerGroupDetails(groupId, "Dead", 0, []);

        public Task<IReadOnlyList<TopicInfo>> GetTopicsAsync(Guid clusterId, bool includeInternal = false, CancellationToken ct = default) => throw new NotSupportedException();
        public Task<IReadOnlyList<ConsumerGroupLag>> GetConsumerGroupLagAsync(Guid clusterId, string groupId, CancellationToken ct = default) => throw new NotSupportedException();
        public Task<int> TestConnectionAsync(ClusterConnection connection, CancellationToken ct = default) => throw new NotSupportedException();
        public Task<ResetPreview> PreviewResetAsync(ResetOffsetsRequest request, CancellationToken ct = default) => throw new NotSupportedException();
        public Task<ResetResult> ApplyResetAsync(ResetOffsetsRequest request, ResetPreview confirmedPreview, CancellationToken ct = default) => throw new NotSupportedException();
    }

    /// <summary>Reset dialogs stay open until the test closes them.</summary>
    internal sealed class FakeDialogs(Scenario s) : IDialogService
    {
        public List<(ResetOffsetsViewModel Vm, TaskCompletionSource<bool> Closed)> Open { get; } = [];

        public Task<bool> ResetOffsetsAsync(ResetOffsetsViewModel vm)
        {
            var clicked = s.Clicked.FindIndex(c => c.Group == vm.GroupId && c.Topic == vm.Topic && c.Cluster == vm.ClusterName);
            if (clicked >= 0)
            {
                s.Clicked.RemoveAt(clicked);
                if (vm.ClusterName != s.Cluster?.Name)
                    s.Violations.Add($"A reset dialog for cluster {vm.ClusterName} opened while cluster {s.Cluster?.Name ?? "none"} is on screen.");
            }
            else s.Violations.Add($"A reset dialog opened for {vm.ClusterName}/{vm.GroupId}/{vm.Topic}, which wasn't clicked.");
            var closed = new TaskCompletionSource<bool>();
            Open.Add((vm, closed));
            return closed.Task;
        }

        public Task<ClusterConnection?> EditConnectionAsync(ClusterConnection? existing) => throw new NotSupportedException();
        public Task<ProduceResult?> ProduceAsync(ProduceViewModel vm) => throw new NotSupportedException();
        public Task CopyTextAsync(string text) => Task.CompletedTask;
    }

    // --- Steps ---

    internal abstract record Step { internal abstract void Run(Scenario s); }

    internal sealed record SwitchCluster(int Cluster) : Step
    {
        internal override void Run(Scenario s)
        {
            s.Cluster = Cluster < Clusters.Length ? Clusters[Cluster] : null;
            s.Vm.SetConnection(s.Cluster);
        }
    }

    /// <summary>F5, or opening the page: the main window calls LoadAsync directly, also while a load is running.</summary>
    internal sealed record Refresh : Step { internal override void Run(Scenario s) => s.Track(s.Vm.LoadAsync()); }
    internal sealed record Search(int Text) : Step { internal override void Run(Scenario s) => s.Vm.Search = Searches[Text]; }

    internal sealed record Select(int Index) : Step
    {
        internal override void Run(Scenario s) => s.Vm.SelectedGroup = s.Vm.Groups.Count == 0 ? null : s.Vm.Groups[Index % s.Vm.Groups.Count];
    }

    internal sealed record Answer(int Index) : Step { internal override void Run(Scenario s) { if (s.Kafka.Pending.Count > 0) s.Kafka.Answer(Index); } }

    /// <summary>A failure of a call nobody waits for any more (a replaced load) must not show up as an error.</summary>
    internal sealed record Fail(int Index) : Step
    {
        internal override void Run(Scenario s)
        {
            if (s.Kafka.Pending.Count == 0) return;
            var status = s.Vm.Status;
            var call = s.Kafka.Fail(Index);
            s.AfterDrain = () =>
            {
                if (call.Token.IsCancellationRequested && s.Vm.Status != status)
                    s.Violations.Add($"A call that was no longer needed failed, and the status changed to '{s.Vm.Status}'.");
            };
        }
    }

    /// <summary>A consumer commits, joins or leaves, or a group is created or deleted, on either cluster.</summary>
    internal sealed record Change(int Cluster, int Group, int Topic, int Partition, int Commit, int Members) : Step
    {
        internal override void Run(Scenario s)
        {
            var cluster = s.Kafka.State[Clusters[Cluster].Id];
            var id = $"{Clusters[Cluster].Name.ToLowerInvariant()}-{GroupNames[Group]}";
            if (Members < 0) { cluster.Remove(id); return; }
            if (!cluster.TryGetValue(id, out var group)) cluster[id] = group = new FakeGroups.Group(Members, []);
            cluster[id] = group = group with { Members = Members };
            var topic = Logs.Keys.ElementAt(Topic);
            var key = (topic, Partition % Logs[topic].Length);
            if (CommitKinds[Commit] is { } offset) group.Committed[key] = offset;
            else group.Committed.Remove(key);
        }
    }

    internal sealed record ClickBrowse(int Section) : Step
    {
        internal override void Run(Scenario s)
        {
            if (s.Vm.Sections.Count == 0) return;
            var section = s.Vm.Sections[Section % s.Vm.Sections.Count];
            s.Browsed.Clear();
            section.BrowseUnconsumedCommand.Execute(null);
            var expected = section.Partitions.ToDictionary(p => p.Partition, p => Math.Max(p.CommittedOffset, p.LowOffset));
            if (s.Browsed is not [var (group, topic, starts)] || group != s.Vm.SelectedGroup?.GroupId || topic != section.Topic
                || !starts.OrderBy(x => x.Key).SequenceEqual(expected.OrderBy(x => x.Key)))
                s.Violations.Add($"Browse unconsumed on {section.Topic} didn't open that topic for the selected group from its committed offsets.");
        }
    }

    internal sealed record ClickReset(int Section) : Step
    {
        internal override void Run(Scenario s)
        {
            if (s.Vm.Sections.Count == 0) return;
            var section = s.Vm.Sections[Section % s.Vm.Sections.Count];
            s.Clicked.Add((s.Vm.SelectedGroup!.GroupId, section.Topic, s.Cluster!.Name));
            s.Track(section.ResetOffsetsCommand.ExecuteAsync(null));
        }
    }

    internal sealed record CloseDialog(int Index, bool Changed) : Step
    {
        internal override void Run(Scenario s)
        {
            if (s.Dialogs.Open.Count == 0) return;
            var dialog = s.Dialogs.Open[Index % s.Dialogs.Open.Count];
            s.Dialogs.Open.Remove(dialog);
            dialog.Closed.SetResult(Changed);
        }
    }

    private static readonly Gen<Step> AnyStep = Gen.Frequency(
        (1, Gen.Int[0, 2].Select(x => (Step)new SwitchCluster(x))),
        (3, Gen.Const((Step)new Refresh())),
        (2, Gen.Int[0, Searches.Length - 1].Select(x => (Step)new Search(x))),
        (3, Gen.Int[0, 5].Select(x => (Step)new Select(x))),
        (8, Gen.Int[0, 9].Select(x => (Step)new Answer(x))),
        (2, Gen.Int[0, 9].Select(x => (Step)new Fail(x))),
        (3, Gen.Select(Gen.Int[0, 1], Gen.Int[0, 2], Gen.Int[0, 1], Gen.Int[0, 1], Gen.Int[0, CommitKinds.Length - 1], Gen.Int[-1, 2])
            .Select(x => (Step)new Change(x.Item1, x.Item2, x.Item3, x.Item4, x.Item5, x.Item6))),
        (2, Gen.Int[0, 3].Select(x => (Step)new ClickBrowse(x))),
        (2, Gen.Int[0, 3].Select(x => (Step)new ClickReset(x))),
        (2, Gen.Select(Gen.Int[0, 3], Gen.Bool, (i, c) => (Step)new CloseDialog(i, c))));

    // --- Scenario ---

    internal sealed class Scenario
    {
        public FakeGroups Kafka { get; } = new();
        public FakeDialogs Dialogs { get; }
        public ConsumerGroupsViewModel Vm { get; }
        public ClusterConnection? Cluster { get; set; } = FakeBrowser.ClusterA;
        public List<string> Violations { get; } = [];
        public List<(string Group, string Topic, IReadOnlyDictionary<int, long> Starts)> Browsed { get; } = [];
        /// <summary>Reset buttons clicked whose dialog hasn't opened yet.</summary>
        public List<(string Group, string Topic, string Cluster)> Clicked { get; } = [];
        public Action? AfterDrain { get; set; }
        private readonly List<Task> _running = [];

        public void Track(Task task) => _running.Add(task);

        public Scenario()
        {
            Dialogs = new FakeDialogs(this);
            Vm = new ConsumerGroupsViewModel(Kafka, Dialogs, new FakeTimeProvider(new DateTimeOffset(2026, 12, 12, 12, 0, 0, TimeSpan.Zero)));
            Vm.BrowseUnconsumedRequested += (group, topic, starts) => Browsed.Add((group, topic, starts));
            Vm.SetConnection(Cluster);
        }

        public void CheckInvariants(string after)
        {
            AfterDrain?.Invoke();
            AfterDrain = null;
            foreach (var t in _running.Where(t => t.IsFaulted))
                Violations.Add($"Crashed: {t.Exception!.InnerException!.GetType().Name}: {t.Exception.InnerException.Message}");
            _running.RemoveAll(t => t.IsCompleted);

            var groups = Vm.Groups.ToList();
            var prefix = $"{Cluster?.Name.ToLowerInvariant()}-";
            if (Cluster is null && groups.Count > 0) Violations.Add("Groups are listed with no cluster open.");
            if (groups.Any(g => !g.GroupId.StartsWith(prefix, StringComparison.Ordinal)))
                Violations.Add($"The list shows groups of another cluster than {Cluster?.Name ?? "none"}.");
            if (groups.Any(g => !g.GroupId.Contains(Vm.Search, StringComparison.OrdinalIgnoreCase)))
                Violations.Add($"The list shows groups that don't match '{Vm.Search}'.");
            if (groups.Select(g => g.GroupId).Distinct().Count() != groups.Count) Violations.Add("The list shows a group twice.");
            var ordered = groups.OrderByDescending(g => g.Details.TotalLag).ThenBy(g => g.GroupId, StringComparer.OrdinalIgnoreCase).ToList();
            if (!groups.SequenceEqual(ordered)) Violations.Add("The list isn't ordered by lag, most behind first.");

            if (Vm.SelectedGroup is { } selected)
            {
                if (!groups.Contains(selected)) Violations.Add($"The details show {selected.GroupId}, which isn't in the list.");
                var expected = selected.Details.Partitions.GroupBy(p => p.Topic).OrderBy(g => g.Key, StringComparer.Ordinal)
                    .Select(g => (g.Key, Partitions: g.OrderBy(p => p.Partition).ToList())).ToList();
                if (Vm.Sections.Count != expected.Count || Vm.Sections.Zip(expected).Any(x =>
                        x.First.GroupId != selected.GroupId || x.First.Topic != x.Second.Key || !x.First.Partitions.SequenceEqual(x.Second.Partitions)))
                    Violations.Add($"The topics shown aren't those of {selected.GroupId}.");
                CheckNumbers(selected.Details);
            }
            else if (Vm.Sections.Count > 0) Violations.Add("Topics are shown with no group selected.");

            if (Violations.Count > 0)
                throw new Xunit.Sdk.XunitException($"After {after}:\n  " + string.Join("\n  ", Violations.Distinct()));
        }

        /// <summary>The headline numbers agree with each other and with the partitions.</summary>
        private void CheckNumbers(ConsumerGroupDetails d)
        {
            var parts = Vm.ConsumedText.Split(" / ");
            var consumed = long.Parse(parts[0], NumberStyles.Number, CultureInfo.CurrentCulture);
            var retained = long.Parse(parts[1], NumberStyles.Number, CultureInfo.CurrentCulture);
            if (consumed < 0 || consumed > retained) Violations.Add($"Consumed shows '{Vm.ConsumedText}'.");
            if (retained > 0)
            {
                var percent = int.Parse(Vm.ConsumedSubText.Split('%')[0], CultureInfo.CurrentCulture);
                if (percent is < 0 or > 100) Violations.Add($"Consumed shows '{Vm.ConsumedSubText}'.");
                if ((percent == 100) != (consumed == retained)) Violations.Add($"'{Vm.ConsumedSubText}' for {consumed} of {retained} messages.");
            }
            if (Vm.IsLagging != d.Partitions.Any(p => p.Lag > 0)) Violations.Add($"The chip says '{Vm.StatusChip}' with a lag of {d.TotalLag}.");
            if (Vm.Sections.Any(sec => sec.Partitions.Any(p => p.Progress is < 0 or > 1))) Violations.Add("A partition's progress bar is out of range.");
        }

        /// <summary>Once every call has been answered, a refresh shows the cluster as it is now.</summary>
        public void CheckSettled()
        {
            if (Cluster is null) return;
            var expected = Kafka.State[Cluster.Id].Keys.Where(g => g.Contains(Vm.Search, StringComparison.OrdinalIgnoreCase))
                .Select(g => Kafka.Details(Cluster.Id, g)).OrderByDescending(g => g.TotalLag).ThenBy(g => g.GroupId, StringComparer.OrdinalIgnoreCase).ToList();
            var shown = Vm.Groups.Select(g => g.Details).ToList();
            if (shown.Count != expected.Count || shown.Zip(expected).Any(x => x.First.GroupId != x.Second.GroupId
                    || x.First.MemberCount != x.Second.MemberCount || !x.First.Partitions.SequenceEqual(x.Second.Partitions)))
                Violations.Add($"After a refresh, the list shows [{string.Join(", ", shown.Select(Show))}], but the cluster has [{string.Join(", ", expected.Select(Show))}].");
            if (Vm.IsLoading) Violations.Add("Still loading with nothing left to answer.");
            if (Vm.Status.StartsWith("Error", StringComparison.Ordinal)) Violations.Add($"The status says '{Vm.Status}' after a successful refresh.");
            if (Violations.Count > 0) throw new Xunit.Sdk.XunitException("After settling:\n  " + string.Join("\n  ", Violations.Distinct()));

            static string Show(ConsumerGroupDetails d) => $"{d.GroupId} (lag {d.TotalLag})";
        }
    }

    private static void Run(Step[] steps) => UiLoop.Run(loop =>
    {
        var s = new Scenario();
        loop.Drain();
        s.CheckInvariants("opening the screen");
        foreach (var (step, i) in steps.Select((x, i) => (x, i)))
        {
            step.Run(s);
            loop.Drain();
            s.CheckInvariants($"step {i + 1}: {step}");
        }

        // Settle: close dialogs without changes, refresh, then answer everything, newest call first, so that slow
        // answers of earlier loads arrive last.
        foreach (var (_, closed) in s.Dialogs.Open) closed.SetResult(false);
        s.Dialogs.Open.Clear();
        s.Track(s.Vm.LoadAsync());
        loop.Drain();
        for (var round = 0; round < 200 && s.Kafka.Pending.Count > 0; round++)
        {
            s.Kafka.Answer(s.Kafka.Pending.Count - 1);
            loop.Drain();
            s.CheckInvariants("settling");
            foreach (var (_, closed) in s.Dialogs.Open) closed.SetResult(false);
            s.Dialogs.Open.Clear();
            loop.Drain();
        }
        s.CheckSettled();
    });

    private static string Print(Step[] steps) => "\n" + string.Join("\n", steps.Select((x, i) => $"{i + 1}. {x}"));

    [Fact]
    public void The_screen_only_ever_shows_the_open_clusters_groups()
        => AnyStep.Array[1, 40].Sample(Run, iter: 3_000, print: Print);

    // --- Regressions ---

    private static readonly Step[] LoadA = [new Refresh(), new Answer(0), new Answer(0), new Answer(0), new Answer(0)];

    [Fact]
    public void A_load_finishing_after_switching_cluster_does_not_show_the_old_clusters_groups()
        => Run([new Refresh(), new SwitchCluster(1), new Answer(0), new Answer(0), new Answer(0), new Answer(0)]);

    [Fact]
    public void A_replaced_load_failing_does_not_show_an_error()
        => Run([new Refresh(), new Refresh(), new Answer(1), new Fail(0)]);

    [Fact]
    public void Selecting_a_group_while_loading_keeps_that_selection() => UiLoop.Run(loop =>
    {
        var s = new Scenario();
        foreach (var step in (Step[])[.. LoadA, new Select(1), new Refresh(), new Select(2)]) { step.Run(s); loop.Drain(); }
        var picked = s.Vm.SelectedGroup!.GroupId;
        while (s.Kafka.Pending.Count > 0) { s.Kafka.Answer(0); loop.Drain(); }
        Assert.Equal(picked, s.Vm.SelectedGroup?.GroupId);
    });

    [Fact]
    public void A_search_that_hides_the_selected_group_clears_the_details()
        => Run([.. LoadA, new Search(4)]);

    [Fact]
    public void A_reset_opens_for_the_group_clicked_even_if_another_is_selected_meanwhile()
        => Run([.. LoadA, new ClickReset(0), new Select(1), new Answer(0)]);

    [Fact]
    public void A_reset_does_not_open_after_switching_cluster()
        => Run([.. LoadA, new ClickReset(0), new SwitchCluster(1), new Answer(0)]);

    [Fact]
    public void A_commit_past_the_end_of_the_log_counts_as_fully_consumed()
        => Run([new Change(0, 0, 0, 0, 5, 0), .. LoadA, new Select(2)]); // a-billing, now the least behind

    [Fact]
    public void Almost_everything_consumed_is_not_shown_as_100_percent()
        => UiLoop.Run(loop =>
        {
            var s = new Scenario();
            // 999 of 1000: rounds to 100%, but the group is still behind.
            s.Vm.SelectedGroup = new GroupListItem(new ConsumerGroupDetails("a-billing", "Empty", 0,
                [new ConsumerGroupLag("a-billing", "orders", 0, 999, 0, 1000)]));
            Assert.Equal("99% of retained messages", s.Vm.ConsumedSubText);
            Assert.Equal("Lagging", s.Vm.StatusChip);
        });
}
