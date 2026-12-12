using Gregor.Core;
using Gregor.Core.Filtering;
using Gregor.Desktop.Services;
using Gregor.Desktop.ViewModels;
using Microsoft.Extensions.Time.Testing;

namespace Gregor.Desktop.Tests;

/// <summary>
/// The messages screen driven by random sequences of user actions (open topics, switch clusters, change the query,
/// Browse, Load older, Stop, select rows) and of browse streams delivering, finishing or failing in any order. After
/// every step the grid may only hold messages of the cluster, topic and query on screen, with no duplicates, and once
/// a read finishes it must show exactly what was read.
/// </summary>
public class MessagesScreenTests
{
    private static readonly string[] TopicNames = ["orders", "payments"];
    private static readonly string?[] FilterTexts =
    [
        null, "", "value.n < 5", "value.c === 'A'", "value.n ===", "value.n < 5 // small ones",
        "1)})(), (function(){ while (true) {} })(), (function(){return (1", // tries to run code while being checked
    ];

    // --- Steps ---

    public abstract record Step { internal abstract void Run(Scenario s); }

    // Opening a topic or another cluster starts over: nothing read before may show up afterwards.
    public sealed record OpenTopic(int Topic) : Step
    {
        internal override void Run(Scenario s) { s.Chain.Clear(); s.Track(s.Vm.OpenTopicAsync(Scenario.TopicInfo(TopicNames[Topic]))); }
    }

    /// <summary>"Browse unconsumed" from Consumer groups.</summary>
    public sealed record OpenUnconsumed(int Topic) : Step
    {
        internal override void Run(Scenario s)
        {
            s.Chain.Clear();
            s.Track(s.Vm.OpenUnconsumedAsync(Scenario.TopicInfo(TopicNames[Topic]), "billing", new Dictionary<int, long> { [0] = 5, [1] = 9 }));
        }
    }

    public sealed record SwitchCluster(int Cluster) : Step
    {
        internal override void Run(Scenario s)
        {
            s.Chain.Clear();
            s.Cluster = Cluster switch { 0 => FakeBrowser.ClusterA, 1 => FakeBrowser.ClusterB, _ => null };
            s.Vm.SetConnection(s.Cluster);
        }
    }

    public sealed record SetStartFrom(StartFrom StartFrom) : Step { internal override void Run(Scenario s) => s.Vm.StartFrom = StartFrom; }
    public sealed record SelectPartition(int Index) : Step
    {
        internal override void Run(Scenario s) { if (Index < s.Vm.PartitionOptions.Count) s.Vm.SelectedPartitionIndex = Index; }
    }
    public sealed record SetLimit(int? Limit) : Step { internal override void Run(Scenario s) => s.Vm.Limit = Limit; }
    public sealed record SetFilter(int Filter) : Step { internal override void Run(Scenario s) => s.Vm.Filter = FilterTexts[Filter]; }
    public sealed record TypeOffset(string Text) : Step { internal override void Run(Scenario s) => s.Vm.OffsetText = Text; }
    public sealed record TypeTime(string Text) : Step { internal override void Run(Scenario s) => s.Vm.TimeText = Text; }

    public sealed record ClickBrowse : Step { internal override void Run(Scenario s) => Click(s, s.Vm.BrowseCommand); }
    public sealed record ClickLoadOlder : Step { internal override void Run(Scenario s) => Click(s, s.Vm.LoadOlderCommand); }
    public sealed record ClickStop : Step { internal override void Run(Scenario s) => Click(s, s.Vm.StopCommand); }
    public sealed record ClickClearUnconsumed : Step
    {
        internal override void Run(Scenario s) { if (s.Vm.UnconsumedBanner is not null) Click(s, s.Vm.ClearUnconsumedCommand); }
    }

    public sealed record SelectRow(int Index) : Step
    {
        internal override void Run(Scenario s) { if (s.Vm.Messages.Count > 0) s.Vm.SelectedMessage = s.Vm.Messages[Index % s.Vm.Messages.Count]; }
    }

    public sealed record Deliver(int Stream, int Count) : Step
    {
        internal override void Run(Scenario s) { if (s.Browser.Open is { Count: > 0 } open) s.Browser.Send(open[Stream % open.Count], Count); }
    }
    public sealed record ReportProgress(int Stream) : Step
    {
        internal override void Run(Scenario s) { if (s.Browser.Open is { Count: > 0 } open) s.Browser.Progress(open[Stream % open.Count]); }
    }
    public sealed record FinishRead(int Stream) : Step
    {
        internal override void Run(Scenario s) { if (s.Browser.Open is { Count: > 0 } open) s.Browser.Finish(open[Stream % open.Count]); }
    }
    public sealed record FailRead(int Stream) : Step
    {
        internal override void Run(Scenario s) { if (s.Browser.Open is { Count: > 0 } open) s.Browser.Fail(open[Stream % open.Count]); }
    }
    public sealed record AnswerPartitions(int Index) : Step
    {
        internal override void Run(Scenario s) { if (s.Topics.Pending.Count > 0) s.Topics.Answer(Index); }
    }
    public sealed record FailPartitions(int Index) : Step
    {
        internal override void Run(Scenario s) { if (s.Topics.Pending.Count > 0) s.Topics.Fail(Index); }
    }

    /// <summary>Clicks only when the button is enabled, as in the UI, and keeps the task to see whether it crashed.</summary>
    private static void Click(Scenario s, System.Windows.Input.ICommand command)
    {
        if (!command.CanExecute(null)) return;
        if (command is CommunityToolkit.Mvvm.Input.IAsyncRelayCommand async) s.Track(async.ExecuteAsync(null));
        else command.Execute(null);
    }

    private static readonly Gen<Step> AnyStep = Gen.Frequency(
        (3, Gen.Int[0, 1].Select(x => (Step)new OpenTopic(x))),
        (1, Gen.Int[0, 1].Select(x => (Step)new OpenUnconsumed(x))),
        (1, Gen.Int[0, 2].Select(x => (Step)new SwitchCluster(x))),
        (2, Gen.OneOf(StartFrom.Newest, StartFrom.Oldest, StartFrom.Offset, StartFrom.Timestamp).Select(x => (Step)new SetStartFrom(x))),
        (2, Gen.Int[0, 3].Select(x => (Step)new SelectPartition(x))),
        (1, Gen.OneOf<int?>(1, 3, 5, 500, null).Select(x => (Step)new SetLimit(x))),
        (2, Gen.Int[0, FilterTexts.Length - 1].Select(x => (Step)new SetFilter(x))),
        (1, Gen.OneOf("0", "4", "100", "x").Select(x => (Step)new TypeOffset(x))),
        (1, Gen.OneOf("2026-12-12 10:00:30", "2026-12-12 10:01", "nope").Select(x => (Step)new TypeTime(x))),
        (4, Gen.Const((Step)new ClickBrowse())),
        (3, Gen.Const((Step)new ClickLoadOlder())),
        (2, Gen.Const((Step)new ClickStop())),
        (1, Gen.Const((Step)new ClickClearUnconsumed())),
        (2, Gen.Int[0, 50].Select(x => (Step)new SelectRow(x))),
        (5, Gen.Select(Gen.Int[0, 3], Gen.Int[1, 4], (i, n) => (Step)new Deliver(i, n))),
        (1, Gen.Int[0, 3].Select(x => (Step)new ReportProgress(x))),
        (5, Gen.Int[0, 3].Select(x => (Step)new FinishRead(x))),
        (1, Gen.Int[0, 3].Select(x => (Step)new FailRead(x))),
        (3, Gen.Int[0, 3].Select(x => (Step)new AnswerPartitions(x))),
        (1, Gen.Int[0, 3].Select(x => (Step)new FailPartitions(x))));

    // --- Scenario ---

    internal sealed class Scenario
    {
        public FakeBrowser Browser { get; } = new(new JsMessageFilterFactory(TimeProvider.System));
        public FakeTopics Topics { get; } = new();
        public MessagesViewModel Vm { get; }
        public ClusterConnection? Cluster { get; set; } = FakeBrowser.ClusterA;
        public List<string> Violations { get; } = [];
        private readonly List<Task> _running = [];

        /// <summary>An exception escaping a command or an Open call would crash the app.</summary>
        public void Track(Task task) => _running.Add(task);

        /// <summary>The reads behind what the grid shows: a Browse, then the Load older pages that continue it.</summary>
        public List<FakeBrowser.Stream> Chain { get; } = [];

        public static TopicInfo TopicInfo(string name) => new(name, FakeBrowser.Topics[name], 1, FakeBrowser.Topics[name] * 12, false);

        public Scenario()
        {
            var clock = new FakeTimeProvider(new DateTimeOffset(2026, 12, 12, 12, 0, 0, TimeSpan.Zero));
            Vm = new MessagesViewModel(Browser, Topics, new JsMessageFilterFactory(TimeProvider.System), new NoProducer(), new NoDialogs(), clock);
            Vm.SetConnection(Cluster);

            Browser.OnBrowse = stream =>
            {
                var r = stream.Request;
                if (r.ClusterId != Cluster?.Id) Violations.Add($"Read cluster {Name(r.ClusterId)} while cluster {Cluster?.Name ?? "none"} is open.");
                if (r.Topic != Vm.Topic?.Name) Violations.Add($"Read topic {r.Topic} while {Vm.Topic?.Name ?? "no topic"} is open.");
                if (r.EndBefore is null) { Chain.Clear(); Chain.Add(stream); return; }

                // Load older continues the read on screen: same cluster, topic and query, from where the last page ended.
                var first = Chain.FirstOrDefault();
                var last = Chain.LastOrDefault();
                if (first is null || last is null) { Violations.Add("Load older without a read to continue."); return; }
                if (first.Request.StartFrom != StartFrom.Newest) Violations.Add($"Load older after a {first.Request.StartFrom} read.");
                if (r.ClusterId != first.Request.ClusterId || r.Topic != first.Request.Topic || r.Filter != first.Request.Filter
                    || r.Partition != first.Request.Partition)
                    Violations.Add($"Load older with a different query ({Describe(r)}) than the rows on screen ({Describe(first.Request)}).");
                if (!last.Finished || last.Token.IsCancellationRequested)
                    Violations.Add("Load older after a read that didn't finish.");
                else if (!r.EndBefore.OrderBy(x => x.Key).SequenceEqual(last.Stats.OlderPageBounds(r.EndBefore.Keys).OrderBy(x => x.Key)))
                    Violations.Add("Load older doesn't continue from where the last page ended.");
                Chain.Add(stream);
            };
        }

        private static string Name(Guid id) => id == FakeBrowser.ClusterA.Id ? "A" : id == FakeBrowser.ClusterB.Id ? "B" : "unknown";
        private static string Describe(BrowseRequest r) => $"{Name(r.ClusterId)}/{r.Topic}, filter '{r.Filter}', partition {r.Partition?.ToString() ?? "all"}";

        public void CheckInvariants(string after)
        {
            foreach (var t in _running.Where(t => t.IsFaulted))
                Violations.Add($"Crashed: {t.Exception!.InnerException!.GetType().Name}: {t.Exception.InnerException.Message}");
            _running.RemoveAll(t => t.IsCompleted);

            var rows = Vm.Messages.ToList();
            var key = (KafkaMessage m) => (m.Topic, m.Partition, m.Offset);
            if (rows.Select(key).Distinct().Count() != rows.Count) Violations.Add("The grid shows a message twice.");
            if (Vm.Topic is null && rows.Count > 0) Violations.Add("The grid shows messages with no topic open.");
            if (rows.Any(m => m.Topic != Vm.Topic?.Name)) Violations.Add($"The grid shows messages of another topic than {Vm.Topic?.Name}.");
            if (rows.Any(m => !m.Value.Text.Contains($"\"c\":\"{Cluster?.Name}\"", StringComparison.Ordinal)))
                Violations.Add($"The grid shows messages of another cluster than {Cluster?.Name ?? "none"}.");

            var delivered = Chain.SelectMany(c => c.Delivered).Select(key).ToHashSet();
            if (rows.Any(m => !delivered.Contains(key(m)))) Violations.Add("The grid shows messages that aren't from the read on screen.");

            if (Vm.SelectedMessage is { } sel && !rows.Contains(sel)) Violations.Add("The selected message isn't in the grid.");
            // The filter box flags exactly the filters a read would refuse.
            var refused = false;
            try { new JsMessageFilterFactory(TimeProvider.System).Create(Vm.Filter); }
            catch (FilterSyntaxException) { refused = true; }
            if (refused != Vm.HasFilterError) Violations.Add($"The filter box {(refused ? "accepts" : "flags")} '{Vm.Filter}', which a read {(refused ? "refuses" : "accepts")}.");
            if (Vm.StopCommand.CanExecute(null) != Vm.IsBrowsing) Violations.Add("Stop is enabled when not reading, or the other way round.");
            if (Vm.IsBrowsing && Vm.BrowseCommand.CanExecute(null)) Violations.Add("Browse is enabled while reading.");
            if (!Vm.IsBrowsing && Vm.Summary.StartsWith("Scanning", StringComparison.Ordinal))
                Violations.Add($"Not reading, yet the summary says '{Vm.Summary}'.");

            // Once every read behind the grid has finished, the grid shows exactly what was read, in order.
            if (!Vm.IsBrowsing && Chain.Count > 0 && Chain.All(c => c.Finished && !c.Token.IsCancellationRequested))
            {
                var expected = Chain.SelectMany(c => c.Request.StartFrom == StartFrom.Newest
                    ? c.Result.OrderByDescending(m => m.Timestamp).ThenByDescending(m => m.Offset)
                    : c.Result.OrderBy(m => m.Timestamp).ThenBy(m => m.Offset)).Select(key).ToList();
                if (!rows.Select(key).SequenceEqual(expected)) Violations.Add("After the read finished, the grid doesn't show exactly what was read.");
                if (!Vm.Summary.StartsWith($"{rows.Count:N0} ", StringComparison.Ordinal))
                    Violations.Add($"The summary '{Vm.Summary}' doesn't match the {rows.Count} rows.");
            }
            if (Vm.CanLoadOlder && (Chain.LastOrDefault() is not { Finished: true } last || last.Request.StartFrom != StartFrom.Newest
                                    || !last.Stats.HasOlder || last.Token.IsCancellationRequested))
                Violations.Add("Load older is offered without a finished Newest read with older messages left.");

            if (Violations.Count > 0)
                throw new Xunit.Sdk.XunitException($"After {after}:\n  " + string.Join("\n  ", Violations.Distinct()));
        }
    }

    private sealed class NoProducer : IMessageProducer
    {
        public Task<ProduceResult> ProduceAsync(ProduceRequest request, CancellationToken ct = default) => throw new NotSupportedException();
    }

    private sealed class NoDialogs : IDialogService
    {
        public Task<ClusterConnection?> EditConnectionAsync(ClusterConnection? existing) => throw new NotSupportedException();
        public Task<ProduceResult?> ProduceAsync(ProduceViewModel vm) => throw new NotSupportedException();
        public Task<bool> ResetOffsetsAsync(ResetOffsetsViewModel vm) => throw new NotSupportedException();
        public Task CopyTextAsync(string text) => Task.CompletedTask;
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

        // Settle: partition lists arrive, then every read still open finishes, oldest first.
        for (var round = 0; round < 50; round++)
        {
            if (s.Topics.Pending.Count > 0) s.Topics.Answer(0);
            else if (s.Browser.Open.Count > 0) s.Browser.Finish(s.Browser.Open[0]);
            else break;
            loop.Drain();
            s.CheckInvariants("settling");
        }
    });

    // --- Regressions: short sequences for the bugs the property found ---

    [Fact]
    public void Browsing_while_a_topic_with_fewer_partitions_loads_does_not_crash()
        => Run([new OpenTopic(0), new AnswerPartitions(0), new FinishRead(0), new SelectPartition(3), new OpenTopic(1), new ClickBrowse()]);

    [Fact]
    public void A_read_finishing_after_another_topic_was_opened_does_not_show_up()
        => Run([new OpenTopic(0), new AnswerPartitions(0), new Deliver(0, 2), new OpenTopic(1), new FinishRead(0)]);

    [Fact]
    public void Switching_cluster_mid_read_does_not_leave_the_old_clusters_messages()
        => Run([new OpenTopic(0), new AnswerPartitions(0), new Deliver(0, 3), new SwitchCluster(1)]);

    [Fact]
    public void Load_older_continues_the_query_on_screen_not_the_one_being_typed()
        => Run([new SetLimit(5), new OpenTopic(0), new AnswerPartitions(0), new FinishRead(0), new SetFilter(2), new ClickLoadOlder()]);

    [Fact]
    public void A_filter_that_tries_to_run_code_while_typed_is_flagged_not_run()
        => Run([new SetFilter(6), new OpenTopic(0), new AnswerPartitions(0), new ClickBrowse()]);

    [Fact]
    public void A_filter_with_a_trailing_comment_works()
        => Run([new SetFilter(5), new OpenTopic(0), new AnswerPartitions(0), new FinishRead(0)]);

    [Fact]
    public void The_grid_only_ever_shows_the_read_on_screen()
        => AnyStep.Array[1, 40].Sample(Run, iter: 3_000, print: steps => "\n" + string.Join("\n", steps.Select((x, i) => $"{i + 1}. {x}")));
}
