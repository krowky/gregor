using Gregor.Core;
using Gregor.Core.Filtering;
using Gregor.Desktop.Services;
using Gregor.Desktop.ViewModels;
using Microsoft.Extensions.Time.Testing;

namespace Gregor.Desktop.Tests;

/// <summary>
/// The shell driven by random sequences of cluster switches, topic refreshes and F5 while the clusters answer
/// connection tests and topic lists in any order, or fail. Both clusters have a topic called <c>orders</c> (with a
/// different partition count), so a list that lands on the wrong cluster would open the wrong topic. After every step
/// the topic list and status bar may only show the selected cluster; once everything has answered, its topics are listed.
/// </summary>
public class MainWindowTests
{
    private static readonly ClusterConnection[] Clusters = [FakeBrowser.ClusterA, FakeBrowser.ClusterB];

    private static readonly Dictionary<Guid, TopicInfo[]> TopicsOf = new()
    {
        [FakeBrowser.ClusterA.Id] = [new("orders", 3, 1, 100, false), new("only-on-a", 1, 1, 5, false)],
        [FakeBrowser.ClusterB.Id] = [new("orders", 6, 1, 900, false), new("only-on-b", 1, 1, 7, false)],
    };

    public abstract record Step
    {
        internal abstract void Run(Scenario s);
    }

    /// <summary>Index 2 selects no cluster.</summary>
    public sealed record SelectCluster(int Index) : Step
    {
        internal override void Run(Scenario s) => s.Vm.SelectedConnection = Index < Clusters.Length ? Clusters[Index] : null;
    }

    public sealed record RefreshTopics : Step { internal override void Run(Scenario s) => s.Vm.RefreshTopicsCommand.Execute(null); }
    public sealed record PressF5 : Step { internal override void Run(Scenario s) => s.Vm.RefreshCommand.Execute(null); }

    public sealed record Answer(int Index) : Step
    {
        internal override void Run(Scenario s) { if (s.Cluster.Pending.Count > 0) s.Cluster.Answer(Index); }
    }

    public sealed record Fail(int Index) : Step
    {
        internal override void Run(Scenario s) { if (s.Cluster.Pending.Count > 0) s.Cluster.Fail(Index); }
    }

    private static readonly Gen<Step> AnyStep = Gen.Frequency(
        (3, Gen.Int[0, 2].Select(x => (Step)new SelectCluster(x))),
        (1, Gen.Const((Step)new RefreshTopics())),
        (1, Gen.Const((Step)new PressF5())),
        (5, Gen.Int[0, 3].Select(x => (Step)new Answer(x))),
        (1, Gen.Int[0, 3].Select(x => (Step)new Fail(x))));

    /// <summary>Connection tests and topic lists stay pending until the test answers or fails them.</summary>
    internal sealed class ShellCluster : IClusterService
    {
        public sealed record Call(Guid ClusterId, Action Answer, Action Fail);
        public List<Call> Pending { get; } = [];

        public Task<int> TestConnectionAsync(ClusterConnection connection, CancellationToken ct = default)
            => Add(connection.Id, connection.Id == FakeBrowser.ClusterA.Id ? 1 : 3);

        public Task<IReadOnlyList<TopicInfo>> GetTopicsAsync(Guid clusterId, bool includeInternal = false, CancellationToken ct = default)
            => Add<IReadOnlyList<TopicInfo>>(clusterId, TopicsOf[clusterId]);

        private Task<T> Add<T>(Guid clusterId, T answer)
        {
            // Like a real network call, it answers even after it was cancelled: the screen must ignore it.
            var tcs = new TaskCompletionSource<T>();
            Pending.Add(new Call(clusterId, () => tcs.SetResult(answer), () => tcs.SetException(new TimeoutException("Broker not available"))));
            return tcs.Task;
        }

        public void Answer(int index) => Take(index).Answer();
        public void Fail(int index) => Take(index).Fail();

        private Call Take(int index)
        {
            var call = Pending[index % Pending.Count];
            Pending.Remove(call);
            return call;
        }

        // Not used by the shell while no topic is open.
        public Task<IReadOnlyList<PartitionInfo>> GetPartitionsAsync(Guid clusterId, string topic, CancellationToken ct = default) => throw new NotSupportedException();
        public Task<IReadOnlyList<ConsumerGroupInfo>> GetConsumerGroupsAsync(Guid clusterId, CancellationToken ct = default) => throw new NotSupportedException();
        public Task<IReadOnlyList<ConsumerGroupLag>> GetConsumerGroupLagAsync(Guid clusterId, string groupId, CancellationToken ct = default) => throw new NotSupportedException();
        public Task<ConsumerGroupDetails> GetConsumerGroupDetailsAsync(Guid clusterId, string groupId, CancellationToken ct = default) => throw new NotSupportedException();
        public Task<ResetPreview> PreviewResetAsync(ResetOffsetsRequest request, CancellationToken ct = default) => throw new NotSupportedException();
        public Task<ResetResult> ApplyResetAsync(ResetOffsetsRequest request, ResetPreview confirmedPreview, CancellationToken ct = default) => throw new NotSupportedException();
    }

    private sealed class Store : IClusterConnectionStore
    {
        public Task<IReadOnlyList<ClusterConnection>> GetAllAsync(CancellationToken ct = default) => Task.FromResult<IReadOnlyList<ClusterConnection>>(Clusters);
        public Task<ClusterConnection?> GetAsync(Guid id, CancellationToken ct = default) => Task.FromResult(Clusters.FirstOrDefault(c => c.Id == id));
        public Task SaveAsync(ClusterConnection connection, CancellationToken ct = default) => throw new NotSupportedException();
        public Task DeleteAsync(Guid id, CancellationToken ct = default) => throw new NotSupportedException();
    }

    private sealed class NoDialogs : IDialogService
    {
        public Task<ClusterConnection?> EditConnectionAsync(ClusterConnection? existing) => throw new NotSupportedException();
        public Task<ProduceResult?> ProduceAsync(ProduceViewModel vm) => throw new NotSupportedException();
        public Task<bool> ResetOffsetsAsync(ResetOffsetsViewModel vm) => throw new NotSupportedException();
        public Task CopyTextAsync(string text) => Task.CompletedTask;
    }

    private sealed class NoProducer : IMessageProducer
    {
        public Task<ProduceResult> ProduceAsync(ProduceRequest request, CancellationToken ct = default) => throw new NotSupportedException();
    }

    internal sealed class Scenario
    {
        public ShellCluster Cluster { get; } = new();
        public MainWindowViewModel Vm { get; }
        public List<string> Violations { get; } = [];

        public Scenario()
        {
            var time = new FakeTimeProvider(new DateTimeOffset(2026, 12, 12, 12, 0, 0, TimeSpan.Zero));
            var filters = new JsMessageFilterFactory(TimeProvider.System);
            var dialogs = new NoDialogs();
            Vm = new MainWindowViewModel(new Store(), Cluster, dialogs,
                new MessagesViewModel(new FakeBrowser(filters), Cluster, filters, new NoProducer(), dialogs, time),
                new ConsumerGroupsViewModel(Cluster, dialogs, time));
        }

        public void CheckInvariants(string after)
        {
            var selected = Vm.SelectedConnection;
            var mine = selected is null ? [] : TopicsOf[selected.Id];
            foreach (var t in Vm.Topics.Where(t => !mine.Contains(t, ReferenceEqualityComparer.Instance)))
                Violations.Add($"{Name(selected)} is selected but the topic list shows {t.Name} ({t.PartitionCount} partitions) of another cluster.");
            if (Vm.TopicCount != 0 && Vm.TopicCount != mine.Length)
                Violations.Add($"The topic count {Vm.TopicCount} isn't {Name(selected)}'s.");
            foreach (var other in Clusters.Where(c => c != selected && Vm.ConnectionStatus.Contains(c.BootstrapServers)))
                Violations.Add($"{Name(selected)} is selected but the status bar talks about {other.Name}: {Vm.ConnectionStatus}");
            if (selected?.Id == FakeBrowser.ClusterA.Id && Vm.ConnectionStatus.Contains("3 brokers")
                || selected?.Id == FakeBrowser.ClusterB.Id && Vm.ConnectionStatus.Contains("1 broker"))
                Violations.Add($"The broker count is another cluster's: {Vm.ConnectionStatus}");
            if (Violations.Count > 0)
                throw new Xunit.Sdk.XunitException($"After {after}:\n  " + string.Join("\n  ", Violations.Distinct()));
        }

        private static string Name(ClusterConnection? c) => c?.Name ?? "No cluster";
    }

    private static void Run(Step[] steps) => UiLoop.Run(loop =>
    {
        var s = new Scenario();
        _ = s.Vm.InitializeAsync();
        loop.Drain();
        s.CheckInvariants("starting");

        foreach (var (step, i) in steps.Select((x, i) => (x, i)))
        {
            step.Run(s);
            loop.Drain();
            s.CheckInvariants($"step {i + 1}: {step}");
        }

        for (var round = 0; round < 50 && s.Cluster.Pending.Count > 0; round++)
        {
            s.Cluster.Answer(0);
            loop.Drain();
            s.CheckInvariants("settling");
        }

        // Once everything has answered, a cluster that connected fine lists its topics.
        if (s.Vm.SelectedConnection is { } c && s.Vm.IsConnected && !s.Vm.ConnectionFailed
            && !s.Vm.Topics.SequenceEqual(TopicsOf[c.Id], ReferenceEqualityComparer.Instance))
            s.Violations.Add($"After everything answered, {c.Name} is connected but its topics aren't listed.");
        s.CheckInvariants("everything answered");
    });

    [Fact]
    public void A_slow_topic_list_from_the_previous_cluster_is_ignored()
        => Run([new Answer(0), new SelectCluster(1), new Answer(1), new Answer(0)]);

    [Fact]
    public void A_slow_connection_failure_of_the_previous_cluster_is_ignored()
        => Run([new SelectCluster(1), new Fail(0)]);

    [Fact]
    public void A_failing_refresh_shows_why_instead_of_throwing()
        => Run([new Answer(0), new Answer(0), new PressF5(), new Fail(0)]);

    [Fact]
    public void Only_the_selected_cluster_is_shown_for_any_sequence_of_switches_and_answers()
        => AnyStep.Array[1, 30].Sample(Run, iter: 2_000, print: steps => "\n" + string.Join("\n", steps.Select((x, i) => $"{i + 1}. {x}")));
}
