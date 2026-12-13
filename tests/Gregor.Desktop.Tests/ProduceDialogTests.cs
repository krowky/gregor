using System.Text;
using System.Text.Json;
using Gregor.Core;
using Gregor.Core.Filtering;
using Gregor.Desktop.ViewModels;

namespace Gregor.Desktop.Tests;

/// <summary>
/// The produce dialog (new message, or re-send of a text or Avro message) driven by random typing, clicks on whatever
/// button is visible and enabled, and the cluster answering sends late, with success or failure. Review must be enabled
/// exactly when the form can be sent, a send must carry what was on screen, and the dialog must close once: with the
/// result when the message was written, and never as "cancelled" while a send may still write it.
/// </summary>
public class ProduceDialogTests
{
    private static readonly string[] Topics = ["orders", " orders ", "", "  "];
    private static readonly string[] PartitionTexts = ["", "0", "2", " 3", "-1", "x", "1.5"];
    private static readonly int?[] Partitions = [null, 0, 2, 3, -1, -1, -1]; // -1: not a partition
    private static readonly string?[] Keys = [null, "", "order-1", "{\"k\":1}", "新しい"];
    private static readonly string?[] Values = [null, "", "hello", "[INFO] started", "{\"id\":2}", "{\"id\":", " {\"id\" : 3} ", "\"text\""];
    private static readonly string[] HeaderTexts = ["", "source: web", "a: 1\na: 2", "bad line", "x:y:z", " k :  v ", "source: shop"];

    // --- Messages to re-send ---

    private static readonly ClusterConnection Cluster = new() { Name = "local", BootstrapServers = "localhost:9092" };

    private static readonly byte[] AvroBytes = [0, 0, 0, 0, 1, 2];

    /// <summary>0: a new message; 1: re-send of a text message; 2: re-send of an Avro message with a JSON key.</summary>
    private static KafkaMessage? Opened(int start) => start switch
    {
        1 => new KafkaMessage("orders", 0, 7, DateTimeOffset.UnixEpoch, new DecodedPayload(PayloadFormat.Text, "order-1"),
            new DecodedPayload(PayloadFormat.Text, "hello"), new Dictionary<string, string> { ["source"] = "shop" }, 12),
        2 => new KafkaMessage("orders", 1, 9, DateTimeOffset.UnixEpoch, new DecodedPayload(PayloadFormat.Json, "{\"k\":1}"),
            new DecodedPayload(PayloadFormat.Avro, "{\"id\":1}", 1), new Dictionary<string, string>(), 13) { RawValue = AvroBytes },
        _ => null,
    };

    // --- Steps ---

    public abstract record Step { internal abstract void Run(Scenario s); }

    // Typing is only possible on the edit step: the boxes are hidden while reviewing.
    public sealed record TypeTopic(int Index) : Step { internal override void Run(Scenario s) { if (s.Vm.IsEditing) s.Vm.Topic = Topics[Index]; } }
    public sealed record TypePartition(int Index) : Step { internal override void Run(Scenario s) { if (s.Vm.IsEditing) s.Vm.PartitionText = PartitionTexts[Index]; } }
    public sealed record TypeKey(int Index) : Step { internal override void Run(Scenario s) { if (s.Vm.IsEditing) s.Vm.Key = Keys[Index]; } }
    public sealed record TypeValue(int Index) : Step
    {
        internal override void Run(Scenario s) { if (s.Vm.IsEditing && s.Vm.IsValueEditable) s.Vm.Value = Values[Index]; }
    }
    public sealed record TypeHeaders(int Index) : Step { internal override void Run(Scenario s) { if (s.Vm.IsEditing) s.Vm.HeadersText = HeaderTexts[Index]; } }

    public sealed record ClickReview : Step { internal override void Run(Scenario s) { if (s.Vm.IsEditing) s.Click(s.Vm.ReviewCommand); } }
    public sealed record ClickCancel : Step { internal override void Run(Scenario s) { if (s.Vm.IsEditing) s.Click(s.Vm.CancelCommand); } }
    public sealed record ClickBack : Step { internal override void Run(Scenario s) { if (s.Vm.IsReviewing) s.Click(s.Vm.BackCommand); } }
    public sealed record ClickSend : Step
    {
        internal override void Run(Scenario s)
        {
            // The Send button is also disabled through IsEnabled="{Binding !IsSending}".
            if (s.Vm.IsReviewing && !s.Vm.IsSending) s.Click(s.Vm.SendCommand, s.Expected);
        }
    }

    /// <summary>The cluster answers the oldest send: 0 written, 1 refused by the schema, 2 failed.</summary>
    public sealed record Answer(int Outcome) : Step
    {
        internal override void Run(Scenario s)
        {
            if (s.Producer.Pending.Count > 0 && Outcome > 0) s.ExpectFailure(Outcome == 1 ? "doesn't fit the schema: value.id must be long." : "Send failed: Broker: not leader");
            s.Producer.Answer(Outcome);
        }
    }

    private static readonly Gen<Step> AnyStep = Gen.Frequency(
        (1, Gen.Int[0, Topics.Length - 1].Select(x => (Step)new TypeTopic(x))),
        (2, Gen.Int[0, PartitionTexts.Length - 1].Select(x => (Step)new TypePartition(x))),
        (2, Gen.Int[0, Keys.Length - 1].Select(x => (Step)new TypeKey(x))),
        (3, Gen.Int[0, Values.Length - 1].Select(x => (Step)new TypeValue(x))),
        (2, Gen.Int[0, HeaderTexts.Length - 1].Select(x => (Step)new TypeHeaders(x))),
        (4, Gen.Const((Step)new ClickReview())),
        (1, Gen.Const((Step)new ClickCancel())),
        (2, Gen.Const((Step)new ClickBack())),
        (4, Gen.Const((Step)new ClickSend())),
        (3, Gen.Int[0, 2].Select(x => (Step)new Answer(x))));

    // --- The cluster ---

    internal sealed class FakeProducer : IMessageProducer
    {
        public List<ProduceRequest> Received { get; } = [];
        public List<(ProduceRequest Request, TaskCompletionSource<ProduceResult> Answer)> Pending { get; } = [];
        public List<ProduceResult> Written { get; } = [];

        public Task<ProduceResult> ProduceAsync(ProduceRequest request, CancellationToken ct = default)
        {
            var answer = new TaskCompletionSource<ProduceResult>();
            Received.Add(request);
            Pending.Add((request, answer));
            return answer.Task;
        }

        public void Answer(int outcome)
        {
            if (Pending.Count == 0) return;
            var (request, answer) = Pending[0];
            Pending.RemoveAt(0);
            switch (outcome)
            {
                case 0:
                    var result = new ProduceResult(request.Topic, request.Partition ?? 0, 100 + Written.Count, DateTimeOffset.UnixEpoch);
                    Written.Add(result);
                    answer.SetResult(result);
                    break;
                case 1: answer.SetException(new FormatException("value.id must be long.")); break;
                default: answer.SetException(new InvalidOperationException("Broker: not leader")); break;
            }
        }
    }

    // --- Scenario ---

    internal sealed class Scenario
    {
        public FakeProducer Producer { get; } = new();
        public ProduceViewModel Vm { get; }
        public List<(ProduceResult? Result, bool WhileSending)> Closes { get; } = [];
        public List<string> Violations { get; } = [];
        private readonly KafkaMessage? _original;
        private readonly (string? Key, string? Value, string Headers) _shown;
        private readonly List<Task> _running = [];
        private int _checkedSends;
        private string? _lastFailure;

        public void ExpectFailure(string message) => _lastFailure = message;
        private readonly List<ProduceRequest> _expected = [];

        public Scenario(int start)
        {
            _original = Opened(start);
            Vm = new ProduceViewModel(Producer, new JsMessageFilterFactory(TimeProvider.System), Cluster, "orders");
            if (_original is not null) Vm.LoadFrom(_original);
            _shown = (Vm.Key, Vm.Value, Vm.HeadersText);
            Vm.CloseRequested += r => Closes.Add((r, Producer.Pending.Count > 0));
        }

        private bool IsAvro => _original?.Value.Format == PayloadFormat.Avro;

        public void Click(System.Windows.Input.ICommand command, Action? before = null)
        {
            if (Closes.Count > 0 || !command.CanExecute(null)) return;
            before?.Invoke();
            if (command is CommunityToolkit.Mvvm.Input.IAsyncRelayCommand async) _running.Add(async.ExecuteAsync(null));
            else command.Execute(null);
        }

        /// <summary>What a send has to carry: what is on screen, with the parts left as they were sent as the original bytes.</summary>
        public void Expected()
        {
            var keyUnchanged = _original is not null && Vm.Key == _shown.Key;
            var valueUnchanged = _original is not null && Vm.Value == _shown.Value;
            var headersUnchanged = _original is not null && Vm.HeadersText == _shown.Headers;
            _expected.Add(new ProduceRequest(Cluster.Id, Vm.Topic.Trim(), string.IsNullOrEmpty(Vm.Key) ? null : Vm.Key, Vm.Value ?? "", null,
                PartitionOf(Vm.PartitionText))
            {
                RawKey = keyUnchanged ? Encoding.UTF8.GetBytes(_original!.Key.Text) : null,
                RawValue = valueUnchanged ? _original!.RawValue ?? Encoding.UTF8.GetBytes(_original.Value.Text) : null,
                ValueSchemaId = IsAvro && !valueUnchanged ? 1 : null,
                RawHeaders = headersUnchanged
                    ? [.. _original!.Headers.Select(h => new MessageHeader(h.Key, Encoding.UTF8.GetBytes(h.Value)))]
                    : [.. TypedHeaders(Vm.HeadersText)],
            });
        }

        private static int? PartitionOf(string text) => Partitions[Array.IndexOf(PartitionTexts, text)];

        /// <summary>One "key: value" per line, both trimmed; lines without a colon or a key are left out; keys may repeat.</summary>
        private static IEnumerable<MessageHeader> TypedHeaders(string text)
            => text.Split('\n').Select(l => l.Split(':', 2)).Where(p => p.Length == 2 && p[0].Trim().Length > 0)
                .Select(p => new MessageHeader(p[0].Trim(), Encoding.UTF8.GetBytes(p[1].Trim())));

        private bool ValueIsJson()
        {
            try { using var _ = JsonDocument.Parse(Vm.Value ?? ""); return true; }
            catch (JsonException) { return false; }
        }

        public void CheckInvariants(string after)
        {
            foreach (var t in _running.Where(t => t.IsFaulted))
                Violations.Add($"Crashed: {t.Exception!.InnerException!.GetType().Name}: {t.Exception.InnerException.Message}");
            _running.RemoveAll(t => t.IsCompleted);

            if (Closes.Count > 1) Violations.Add($"The dialog closed {Closes.Count} times.");
            if (Closes.Any(c => c.Result is null && c.WhileSending)) Violations.Add("Cancelled while a send was under way: the message may be written anyway.");
            if (Closes.FirstOrDefault().Result is { } closedWith && closedWith != Producer.Written.LastOrDefault())
                Violations.Add("Closed with another result than the message written.");
            if (Producer.Written.Count > 0 && Closes.Count == 0 && Producer.Pending.Count == 0 && _running.Count == 0)
                Violations.Add("A message was written, but the dialog didn't close with its result.");
            if (Producer.Pending.Count > 1) Violations.Add($"{Producer.Pending.Count} sends under way at once.");

            // Review is the gate: a topic, a partition number or none, and JSON when the value has a schema.
            var partition = PartitionOf(Vm.PartitionText);
            var canReview = !string.IsNullOrWhiteSpace(Vm.Topic) && partition is null or >= 0 && (!IsAvro || ValueIsJson());
            if (Vm.ReviewCommand.CanExecute(null) != canReview)
                Violations.Add($"Review is {(canReview ? "disabled" : "enabled")} with topic '{Vm.Topic}', partition '{Vm.PartitionText}', value '{Vm.Value}'.");
            if (!IsAvro && Vm.HasValueError) Violations.Add($"A plain value is refused: {Vm.ValueError}");
            if (Vm.IsSending != Producer.Pending.Count > 0) Violations.Add($"IsSending is {Vm.IsSending} with {Producer.Pending.Count} sends under way.");

            // Every send carries what was on screen when Send was clicked.
            if (Producer.Received.Count != _expected.Count) Violations.Add($"{_expected.Count} clicks on Send, {Producer.Received.Count} sends.");
            foreach (var (actual, expected) in Producer.Received.Zip(_expected).Skip(_checkedSends))
                if (Describe(actual) != Describe(expected)) Violations.Add($"Sent\n    {Describe(actual)}\n  but the screen showed\n    {Describe(expected)}");
            _checkedSends = Math.Min(Producer.Received.Count, _expected.Count);

            // A failed send says why and stays on the review, so it can be sent again or fixed.
            if (_lastFailure is { } failure && !Vm.IsSending && Closes.Count == 0)
            {
                if (Vm.Error is null || !Vm.Error.Contains(failure, StringComparison.Ordinal)) Violations.Add($"A failed send shows '{Vm.Error}'.");
                _lastFailure = null;
            }

            if (Violations.Count > 0)
                throw new Xunit.Sdk.XunitException($"After {after}:\n  " + string.Join("\n  ", Violations.Distinct()));
        }

        private static string Describe(ProduceRequest r)
            => $"topic '{r.Topic}', partition {r.Partition?.ToString() ?? "by key"}, key {(r.RawKey is { } k ? Convert.ToHexString(k) : $"'{r.Key}'")}, "
             + $"value {(r.RawValue is { } v ? Convert.ToHexString(v) : r.Value is null ? "none (a tombstone)" : $"'{r.Value}'")}{(r.ValueSchemaId is int id ? $" (schema {id})" : "")}, "
             + $"headers [{string.Join(", ", (r.RawHeaders ?? []).Select(h => $"{h.Key}={(h.Value is null ? "null" : Convert.ToHexString(h.Value))}"))}]"
             + (r.Headers is { Count: > 0 } d ? $" and {d.Count} more" : "");
    }

    private static void Run(int start, Step[] steps) => UiLoop.Run(loop =>
    {
        var s = new Scenario(start);
        loop.Drain();
        s.CheckInvariants("opening the dialog");

        foreach (var (step, i) in steps.Select((x, i) => (x, i)))
        {
            step.Run(s);
            loop.Drain();
            s.CheckInvariants($"step {i + 1}: {step}");
        }

        // Settle: the cluster answers whatever is still being sent.
        while (s.Producer.Pending.Count > 0)
        {
            s.Producer.Answer(0);
            loop.Drain();
            s.CheckInvariants("settling");
        }
    });

    // --- Regressions: short sequences for the bugs the property found ---

    [Fact]
    public void Cancel_is_not_possible_while_a_send_is_under_way()
        => Run(0, [new TypeValue(2), new ClickReview(), new ClickSend(), new ClickBack(), new ClickCancel(), new Answer(0)]);

    [Fact]
    public void A_new_message_with_no_value_typed_is_sent_empty_not_as_a_tombstone()
        => Run(0, [new ClickReview(), new ClickSend(), new Answer(0)]);

    [Fact]
    public void The_review_says_when_the_value_is_empty()
    {
        var vm = new ProduceViewModel(new FakeProducer(), new JsMessageFilterFactory(TimeProvider.System), Cluster, "orders");
        vm.ReviewCommand.Execute(null);
        Assert.Contains("Value: empty (0 bytes)", vm.ReviewText);
    }

    [Fact]
    public void Plain_text_that_looks_like_JSON_can_be_sent()
        => Run(0, [new TypeValue(3), new ClickReview(), new ClickSend(), new Answer(0)]);

    [Fact]
    public void The_dialog_sends_what_is_on_screen_and_closes_once()
        => Gen.Select(Gen.Int[0, 2], AnyStep.Array[1, 30]).Sample((start, steps) => Run(start, steps), iter: 5_000,
            print: x => $"start {x.Item1}\n" + string.Join("\n", x.Item2.Select((step, i) => $"{i + 1}. {step}")));
}
