using Gregor.Core;
using Gregor.Core.Tests;
using Gregor.Desktop.ViewModels;

namespace Gregor.Desktop.Tests;

/// <summary>
/// The connection dialog driven by random edits, Test connection clicks answered or failed in any order, and Save or
/// Cancel. Saving an unchanged connection gives it back exactly; a password the keychain couldn't give back is kept
/// unless a new one is typed; a test result on screen always describes the settings on screen; closing the dialog
/// stops a test still running.
/// </summary>
public class ConnectionEditorTests
{
    // --- A cluster whose connection tests answer whenever the test says ---

    internal sealed class FakeTester : IClusterService
    {
        public sealed record Call(int Number, ClusterConnection Connection, TaskCompletionSource<int> Result);
        public List<Call> Pending { get; } = [];
        public List<Call> All { get; } = [];

        public Task<int> TestConnectionAsync(ClusterConnection connection, CancellationToken ct = default)
        {
            var call = new Call(All.Count + 1, connection, new TaskCompletionSource<int>());
            All.Add(call);
            Pending.Add(call);
            // Like ClusterService: a cancelled test stops waiting at once.
            ct.Register(() => { Pending.Remove(call); call.Result.TrySetCanceled(ct); });
            return call.Result.Task;
        }

        /// <summary>Answers with the call's number as the broker count, so a result on screen names the test it came from.</summary>
        public void Answer(int index) { var c = Take(index); c.Result.TrySetResult(c.Number); }
        public void Fail(int index) { var c = Take(index); c.Result.TrySetException(new TimeoutException($"failure #{c.Number}")); }

        private Call Take(int index)
        {
            var call = Pending[index % Pending.Count];
            Pending.Remove(call);
            return call;
        }

        public Task<IReadOnlyList<TopicInfo>> GetTopicsAsync(Guid clusterId, bool includeInternal = false, CancellationToken ct = default) => throw new NotSupportedException();
        public Task<IReadOnlyList<PartitionInfo>> GetPartitionsAsync(Guid clusterId, string topic, CancellationToken ct = default) => throw new NotSupportedException();
        public Task<IReadOnlyList<ConsumerGroupInfo>> GetConsumerGroupsAsync(Guid clusterId, CancellationToken ct = default) => throw new NotSupportedException();
        public Task<IReadOnlyList<ConsumerGroupLag>> GetConsumerGroupLagAsync(Guid clusterId, string groupId, CancellationToken ct = default) => throw new NotSupportedException();
        public Task<ConsumerGroupDetails> GetConsumerGroupDetailsAsync(Guid clusterId, string groupId, CancellationToken ct = default) => throw new NotSupportedException();
        public Task<ResetPreview> PreviewResetAsync(ResetOffsetsRequest request, CancellationToken ct = default) => throw new NotSupportedException();
        public Task<ResetResult> ApplyResetAsync(ResetOffsetsRequest request, ResetPreview confirmedPreview, CancellationToken ct = default) => throw new NotSupportedException();
    }

    // --- Generators ---

    private static readonly Gen<string?> Text = Gen.OneOf(Gen.Const((string?)null), Gen.Const((string?)""), Gen.Const((string?)"  "),
        Gen.Const((string?)"secret"), Gen.Const((string?)" padded "), TestSupport.Unicode(1, 8, loneSurrogates: false).Select(t => (string?)t));
    private static readonly Gen<string> Required = Gen.OneOf(Gen.Const(""), Gen.Const(" "), Gen.Const("local"), Gen.Const(" prod "), Gen.Const("a:9092,b:9092"));
    private static readonly Gen<string> Filled = Gen.OneOf(Gen.Const("local"), Gen.Const("a:9092,b:9092"), TestSupport.Unicode(1, 8, loneSurrogates: false).Where(t => t.Trim() == t && t.Length > 0));

    /// <summary>A connection as the editor itself saves them, including passwords the keychain couldn't give back.</summary>
    private static readonly Gen<ClusterConnection> Saved = Gen.Select(Filled, Filled, Gen.Enum<SecurityProtocolKind>(), Gen.Enum<SaslMechanismKind>(),
        Gen.Select(Text, Text, Gen.Bool), Gen.Select(Gen.OneOf(Gen.Const((string?)null), Gen.Const((string?)"http://r:8081")), Gen.OneOf(Gen.Const((string?)null), Gen.Const((string?)"sr")),
            Gen.OneOf(Gen.Const((string?)null), Gen.Const((string?)"sr-secret")), Gen.Bool),
        (name, servers, protocol, mechanism, sasl, registry) =>
        {
            var usesSasl = protocol is SecurityProtocolKind.SaslPlaintext or SecurityProtocolKind.SaslSsl;
            var saslUnreadable = usesSasl && sasl.Item3;
            var registryUnreadable = registry.Item4;
            return new ClusterConnection
            {
                Name = name, BootstrapServers = servers, SecurityProtocol = protocol,
                SaslMechanism = usesSasl ? mechanism : null, SaslUsername = usesSasl ? sasl.Item1 : null,
                SaslPassword = usesSasl && !saslUnreadable ? sasl.Item2 : null, SaslPasswordUnreadable = saslUnreadable,
                SchemaRegistryUrl = registry.Item1, SchemaRegistryUsername = registry.Item2,
                SchemaRegistryPassword = registryUnreadable ? null : registry.Item3, SchemaRegistryPasswordUnreadable = registryUnreadable,
            };
        });

    /// <summary>Any connection, also ones hand-edited into shapes the editor wouldn't save.</summary>
    private static readonly Gen<ClusterConnection> Any = Gen.Select(Required, Required, Gen.Enum<SecurityProtocolKind>(),
        Gen.Select(Gen.Enum<SaslMechanismKind>(), Gen.Bool, (m, has) => has ? m : (SaslMechanismKind?)null),
        Gen.Select(Text, Text, Gen.Bool), Gen.Select(Text, Text, Text, Gen.Bool),
        (name, servers, protocol, mechanism, sasl, registry) => new ClusterConnection
        {
            Name = name, BootstrapServers = servers, SecurityProtocol = protocol, SaslMechanism = mechanism,
            SaslUsername = sasl.Item1, SaslPassword = sasl.Item2, SaslPasswordUnreadable = sasl.Item3,
            SchemaRegistryUrl = registry.Item1, SchemaRegistryUsername = registry.Item2, SchemaRegistryPassword = registry.Item3,
            SchemaRegistryPasswordUnreadable = registry.Item4,
        });

    // --- Steps ---

    internal abstract record Step { internal abstract void Run(Scenario s); }

    internal sealed record Edit(string Field, string? Value) : Step
    {
        internal override void Run(Scenario s)
        {
            var vm = s.Vm;
            switch (Field)
            {
                case nameof(vm.Name): vm.Name = Value ?? ""; break;
                case nameof(vm.BootstrapServers): vm.BootstrapServers = Value ?? ""; break;
                case nameof(vm.SaslUsername): vm.SaslUsername = Value; break;
                case nameof(vm.SaslPassword): vm.SaslPassword = Value; break;
                case nameof(vm.SchemaRegistryUrl): vm.SchemaRegistryUrl = Value; break;
                case nameof(vm.SchemaRegistryUsername): vm.SchemaRegistryUsername = Value; break;
                case nameof(vm.SchemaRegistryPassword): vm.SchemaRegistryPassword = Value; break;
            }
        }
    }

    internal sealed record SetProtocol(SecurityProtocolKind Protocol) : Step { internal override void Run(Scenario s) => s.Vm.SecurityProtocol = Protocol; }
    internal sealed record SetMechanism(SaslMechanismKind Mechanism) : Step { internal override void Run(Scenario s) => s.Vm.SaslMechanism = Mechanism; }
    internal sealed record ClickTest : Step { internal override void Run(Scenario s) { if (s.Vm.TestCommand.CanExecute(null)) s.Track(s.Vm.TestCommand.ExecuteAsync(null)); } }
    internal sealed record Answer(int Index) : Step { internal override void Run(Scenario s) { if (s.Tester.Pending.Count > 0) s.Tester.Answer(Index); } }
    internal sealed record Fail(int Index) : Step { internal override void Run(Scenario s) { if (s.Tester.Pending.Count > 0) s.Tester.Fail(Index); } }
    internal sealed record ClickSave : Step { internal override void Run(Scenario s) { if (s.Vm.SaveCommand.CanExecute(null)) s.Vm.SaveCommand.Execute(null); } }
    internal sealed record ClickCancel : Step { internal override void Run(Scenario s) => s.Vm.CancelCommand.Execute(null); }

    private static readonly string[] Fields =
        ["Name", "BootstrapServers", "SaslUsername", "SaslPassword", "SchemaRegistryUrl", "SchemaRegistryUsername", "SchemaRegistryPassword"];

    private static readonly Gen<Step> AnyStep = Gen.Frequency(
        (6, Gen.Select(Gen.Int[0, Fields.Length - 1], Text, (f, v) => (Step)new Edit(Fields[f], v))),
        (2, Gen.Enum<SecurityProtocolKind>().Select(p => (Step)new SetProtocol(p))),
        (1, Gen.Enum<SaslMechanismKind>().Select(m => (Step)new SetMechanism(m))),
        (4, Gen.Const((Step)new ClickTest())),
        (4, Gen.Int[0, 3].Select(i => (Step)new Answer(i))),
        (2, Gen.Int[0, 3].Select(i => (Step)new Fail(i))),
        (1, Gen.Const((Step)new ClickSave())),
        (1, Gen.Const((Step)new ClickCancel())));

    // --- Scenario ---

    internal sealed class Scenario
    {
        public FakeTester Tester { get; } = new();
        public ConnectionEditorViewModel Vm { get; }
        public ClusterConnection? Loaded { get; }
        public List<ClusterConnection?> Results { get; } = [];
        public List<string> Violations { get; } = [];
        private readonly List<Task> _running = [];

        public void Track(Task task) => _running.Add(task);

        public Scenario(ClusterConnection? loaded)
        {
            Loaded = loaded;
            Vm = new ConnectionEditorViewModel(Tester);
            Vm.Load(loaded);
            Vm.CloseRequested += Results.Add;
        }

        public bool Closed => Results.Count > 0;

        public void CheckInvariants(string after)
        {
            foreach (var t in _running.Where(t => t.IsFaulted))
                Violations.Add($"Crashed: {t.Exception!.InnerException!.GetType().Name}: {t.Exception.InnerException.Message}");
            _running.RemoveAll(t => t.IsCompleted);

            var valid = !string.IsNullOrWhiteSpace(Vm.Name) && !string.IsNullOrWhiteSpace(Vm.BootstrapServers);
            if (Vm.SaveCommand.CanExecute(null) != valid) Violations.Add($"Save is {(valid ? "disabled" : "enabled")} with name '{Vm.Name}' and servers '{Vm.BootstrapServers}'.");
            if (Vm.TestCommand.CanExecute(null) != (valid && !Vm.IsTesting)) Violations.Add("Test connection is enabled when it shouldn't be, or the other way round.");
            if (Results.Count > 1) Violations.Add($"The dialog was closed {Results.Count} times.");
            if (Closed && Tester.Pending.Count > 0) Violations.Add("A connection test is still running after the dialog closed.");

            // A test result on screen describes exactly the settings on screen (the name doesn't matter to a test).
            if (Vm.IsTesting != (Tester.Pending.Count > 0)) Violations.Add($"IsTesting is {Vm.IsTesting} with {Tester.Pending.Count} tests running.");
            if (Vm.IsTesting && Vm.TestResult != "Connecting…") Violations.Add($"Testing, yet the result says '{Vm.TestResult}'.");
            if (Vm.TestSucceeded != (Vm.TestResult?.StartsWith("Connected", StringComparison.Ordinal) ?? false))
                Violations.Add($"The success mark is {(Vm.TestSucceeded ? "on" : "off")} next to '{Vm.TestResult}'.");
            if (Vm.TestResult is { } result && result != "Connecting…")
            {
                var number = int.Parse(new string(result.Where(char.IsAsciiDigit).ToArray()));
                if (Tester.All.ElementAtOrDefault(number - 1) is not { } call)
                    Violations.Add($"The result '{result}' doesn't come from any test.");
                else if (call.Connection with { Name = "" } != Vm.Build() with { Name = "" })
                    Violations.Add($"The result '{result}' is from a test of other settings than those on screen.");
            }

            if (Violations.Count > 0)
                throw new Xunit.Sdk.XunitException($"After {after}:\n  " + string.Join("\n  ", Violations.Distinct()));
        }
    }

    private static void Run(ClusterConnection? loaded, Step[] steps, bool asSaved) => UiLoop.Run(loop =>
    {
        var s = new Scenario(loaded);
        loop.Drain();
        s.CheckInvariants("opening the dialog");
        var edited = false;
        foreach (var (step, i) in steps.Select((x, i) => (x, i)))
        {
            if (s.Closed) break; // the dialog is gone
            edited |= step is Edit or SetProtocol or SetMechanism;
            step.Run(s);
            loop.Drain();
            s.CheckInvariants($"step {i + 1}: {step}");
        }

        if (s.Results is not [{ } saved]) return;
        if (saved != s.Vm.Build()) s.Violations.Add("Saved something else than the settings on screen.");
        // Unchanged, a connection the editor could have saved comes back exactly, passwords it couldn't read included.
        if (!edited && asSaved && saved != loaded)
            s.Violations.Add($"Saving without changes gave\n    {saved}\n  for\n    {loaded}");
        // A password that couldn't be read is kept as long as no new one was typed.
        if (loaded is { SaslPasswordUnreadable: true } && saved.SaslMechanism is not null && string.IsNullOrEmpty(s.Vm.SaslPassword) && !saved.SaslPasswordUnreadable)
            s.Violations.Add("The SASL password that couldn't be read was dropped on save.");
        if (loaded is { SchemaRegistryPasswordUnreadable: true } && string.IsNullOrWhiteSpace(s.Vm.SchemaRegistryPassword) && !saved.SchemaRegistryPasswordUnreadable)
            s.Violations.Add("The Schema Registry password that couldn't be read was dropped on save.");
        if (s.Violations.Count > 0) throw new Xunit.Sdk.XunitException("After saving:\n  " + string.Join("\n  ", s.Violations));
    });

    private static string Show(ClusterConnection? c) => c is null ? "new connection"
        : $"{System.Text.Json.JsonSerializer.Serialize(c)} unreadable: sasl {c.SaslPasswordUnreadable}, registry {c.SchemaRegistryPasswordUnreadable}";

    private static string Print(Step[] steps) => "\n" + string.Join("\n", steps.Select((x, i) => $"{i + 1}. {x}"));

    [Fact]
    public void Editing_and_testing_a_saved_connection()
        => Gen.Select(Saved, AnyStep.Array[0, 25]).Sample((c, steps) => Run(c, steps, asSaved: true), iter: 2_000, print: x => $"{Show(x.Item1)}{Print(x.Item2)}");

    [Fact]
    public void Editing_and_testing_any_connection_or_a_new_one()
        => Gen.Select(Gen.Frequency((3, Any.Select(c => (ClusterConnection?)c)), (1, Gen.Const((ClusterConnection?)null))), AnyStep.Array[0, 25])
            .Sample((c, steps) => Run(c, steps, asSaved: false), iter: 2_000, print: x => $"{Show(x.Item1)}{Print(x.Item2)}");

    [Fact]
    public void Saving_what_was_loaded_settles_after_one_round()
        => Any.Sample(c =>
        {
            var once = Reload(c);
            Assert.Equal(once, Reload(once));
        }, iter: 1_000);

    private static ClusterConnection Reload(ClusterConnection c)
    {
        var vm = new ConnectionEditorViewModel(new FakeTester());
        vm.Load(c);
        return vm.Build();
    }

    // --- Regressions ---

    private static readonly ClusterConnection Locked = new()
    {
        Name = "prod", BootstrapServers = "p:9093", SecurityProtocol = SecurityProtocolKind.SaslSsl, SaslMechanism = SaslMechanismKind.ScramSha512,
        SaslUsername = "app", SaslPasswordUnreadable = true, SchemaRegistryUrl = "http://r:8081", SchemaRegistryUsername = "sr",
        SchemaRegistryPasswordUnreadable = true,
    };

    [Fact]
    public void Renaming_a_connection_whose_passwords_could_not_be_read_keeps_them()
        => Run(Locked, [new Edit("Name", "production"), new ClickSave()], asSaved: true);

    [Fact]
    public void An_unchanged_connection_saves_exactly_as_loaded()
        => Run(Locked, [new ClickSave()], asSaved: true);

    [Fact]
    public void A_test_result_is_dropped_when_the_settings_change()
        => Run(null, [new Edit("Name", "a"), new Edit("BootstrapServers", "a:1"), new ClickTest(), new Answer(0), new Edit("BootstrapServers", "b:1")], asSaved: false);

    [Fact]
    public void A_test_answering_after_the_settings_changed_is_not_shown()
        => Run(null, [new Edit("Name", "a"), new Edit("BootstrapServers", "a:1"), new ClickTest(), new Edit("BootstrapServers", "b:1"), new Answer(0)], asSaved: false);

    [Fact]
    public void The_success_mark_is_not_shown_while_testing_again()
        => Run(null, [new Edit("Name", "a"), new Edit("BootstrapServers", "a:1"), new ClickTest(), new Answer(0), new ClickTest()], asSaved: false);

    [Fact]
    public void Closing_the_dialog_stops_a_running_test()
        => Run(null, [new Edit("Name", "a"), new Edit("BootstrapServers", "a:1"), new ClickTest(), new ClickCancel()], asSaved: false);
}
