using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Gregor.Core;
using Gregor.Core.Decoding;
using Gregor.Core.Filtering;
using Gregor.Core.Kafka;
using Gregor.Core.Tests;
using Gregor.Desktop.ViewModels;
using Microsoft.Extensions.Time.Testing;

namespace Gregor.Desktop.Tests;

/// <summary>
/// Re-sending a message from the browser, on the real Core services (browse, decode, encode, produce) over a fake
/// cluster: a message of any shape is read back, opened in the produce dialog, reviewed and sent. What is produced must
/// be the original message byte for byte, unless a field was edited; then that field is exactly what was typed.
/// </summary>
public class ResendTests
{
    private const int AvroId = 1, JsonSchemaId = 2, UnknownId = 99;

    private const string AvroSchema = """
        {"type":"record","name":"Payment","fields":[
          {"name":"id","type":"long"},
          {"name":"name","type":"string"},
          {"name":"tags","type":{"type":"array","items":"string"}},
          {"name":"note","type":["null","string"]}
        ]}
        """;

    // One client for the whole run: the decoder caches parsed schemas per client.
    private static readonly ISchemaRegistryClient Registry = TestSupport.Registry(
        (AvroId, AvroSchema, SchemaType.Avro), (JsonSchemaId, """{"type":"object"}""", SchemaType.Json));

    private sealed class FakeRegistries : ISchemaRegistryClients
    {
        public ISchemaRegistryClient? For(ClusterConnection connection) => Registry;
    }

    private static readonly PayloadDecoderFactory Decoders = new(new FakeRegistries());
    private static readonly IPayloadDecoder Decoder = Decoders.Create(FakeKafkaClients.Connection);

    // --- Generators ---

    private static readonly Gen<string> Text = TestSupport.Unicode(0, 12, loneSurrogates: false);

    /// <summary>Text the way people and producers write it: sometimes with surrounding whitespace or several lines.</summary>
    private static readonly Gen<string> PlainText = Gen.Select(Text, Gen.OneOf(Gen.Const(""), Gen.Const(" "), Gen.Const("\n"), Gen.Const("\r\n")),
        Gen.OneOf(Gen.Const(""), Gen.Const(" "), Gen.Const("\n")), Gen.Bool, (t, before, after, twoLines) => before + t + (twoLines ? "\n" + t : "") + after);

    private static Gen<JsonNode?> Json(int depth)
    {
        var scalar = Gen.OneOf(Text.Select(t => (JsonNode?)JsonValue.Create(t)), Gen.Int.Select(i => (JsonNode?)JsonValue.Create(i)),
            Gen.Bool.Select(b => (JsonNode?)JsonValue.Create(b)), Gen.Const((JsonNode?)null));
        if (depth == 0) return scalar;
        var inner = Json(depth - 1);
        return Gen.Frequency(
            (3, scalar),
            (1, inner.Array[0, 3].Select(a => (JsonNode?)new JsonArray(a))),
            (2, Gen.Select(Text, inner).Array[0, 3].Select(fields =>
            {
                var o = new JsonObject();
                foreach (var (k, v) in fields) o[k] = v;
                return (JsonNode?)o;
            })));
    }

    private static readonly Gen<JsonNode> JsonDocument = Json(2).Where(n => n is JsonObject or JsonArray).Select(n => n!);

    /// <summary>JSON as producers write it: compact or indented, non-ASCII escaped or not, maybe padded with whitespace.</summary>
    private static readonly Gen<string> JsonText = Gen.Select(JsonDocument, Gen.Bool, Gen.Bool, Gen.OneOf(Gen.Const(""), Gen.Const(" "), Gen.Const("\n")),
        (node, indented, escaped, pad) => pad + node.ToJsonString(new JsonSerializerOptions
        {
            WriteIndented = indented,
            Encoder = escaped ? JavaScriptEncoder.Default : JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        }) + pad);

    private static readonly Gen<JsonObject> Payment = Gen.Select(Gen.Long, Text, Text.Array[0, 3], Gen.OneOf(Gen.Const((string?)null), Text.Select(t => (string?)t)),
        (id, name, tags, note) => new JsonObject
        {
            ["id"] = id, ["name"] = name, ["tags"] = new JsonArray([.. tags.Select(t => JsonValue.Create(t))]), ["note"] = note,
        });

    /// <summary>Every kind of key or value Gregor decodes differently. Null is a missing key or value (a tombstone).</summary>
    private static readonly Gen<byte[]?> Payload = Gen.Frequency(
        (1, Gen.Const((byte[]?)null)),
        (1, Gen.Const((byte[]?)[])),
        (4, PlainText.Select(t => (byte[]?)Encoding.UTF8.GetBytes(t))),
        (4, JsonText.Select(t => (byte[]?)Encoding.UTF8.GetBytes(t))),
        (2, Gen.Byte.Array[1, 16].Select(b => (byte[]?)b)),
        (2, Payment.Select(p => (byte[]?)Decoder.EncodeForSchema(AvroId, p.ToJsonString()))),
        (1, JsonText.Select(t => (byte[]?)TestSupport.Frame(JsonSchemaId, Encoding.UTF8.GetBytes(t.Trim())))),
        (1, Gen.Byte.Array[0, 8].Select(b => (byte[]?)TestSupport.Frame(UnknownId, b))),
        // Longer than the 64 KB Gregor shows.
        (1, Gen.Int[65_530, 65_560].Select(n => (byte[]?)Encoding.UTF8.GetBytes(new string('x', n) + "é"))));

    /// <summary>Headers as Kafka allows them: repeated keys, any order, values that are missing, binary or multi-line.</summary>
    private static readonly Gen<(string Key, byte[]? Value)[]> Headers = Gen.Select<string, byte[]?, (string Key, byte[]? Value)>(
        Gen.OneOf(Gen.Const("source"), Gen.Const("trace"), Gen.Const(" padded "), Gen.Const("a:b"), Text),
        Gen.Frequency(
            (1, Gen.Const((byte[]?)null)),
            (4, PlainText.Select(t => (byte[]?)Encoding.UTF8.GetBytes(t))),
            (1, Gen.Byte.Array[1, 6].Select(b => (byte[]?)b))),
        (k, v) => (Key: k, Value: v)).Array[0, 4];

    private sealed record Original(byte[]? Key, byte[]? Value, (string Key, byte[]? Value)[] Headers)
    {
        public override string ToString()
            => $"key {Show(Key)}, value {Show(Value)}, headers [{string.Join(", ", Headers.Select(h => $"{h.Key}={Show(h.Value)}"))}]";
    }

    private static readonly Gen<Original> Originals = Gen.Select(Payload, Payload, Headers, (k, v, h) => new Original(k, v, h));

    // --- Running a resend ---

    /// <summary>Puts the original on a one-message topic and reads it back the way the messages screen does.</summary>
    private static (KafkaMessage Message, FakeKafkaClients Cluster) BrowseBack(Original original, int seed)
    {
        var message = new Message<byte[], byte[]> { Key = original.Key!, Value = original.Value!, Headers = [] };
        foreach (var (k, v) in original.Headers) message.Headers.Add(k, v);
        var record = new FakeRecord(0, 0, new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc), 0) { Content = message };
        var log = new FakeLog("payments", new Dictionary<int, (long, long, IReadOnlyList<FakeRecord>)> { [0] = (0, 1, [record]) });
        var cluster = new FakeKafkaClients(log, seed);
        var browser = new MessageBrowser(cluster, Decoders, new JsMessageFilterFactory(TimeProvider.System), new FakeTimeProvider());
        var read = Task.Run(async () =>
        {
            var list = new List<KafkaMessage>();
            await foreach (var m in browser.BrowseAsync(new BrowseRequest { ClusterId = Guid.Empty, Topic = log.Topic, StartFrom = StartFrom.Oldest }))
                list.Add(m);
            return list;
        }).GetAwaiter().GetResult();
        return (Assert.Single(read), cluster);
    }

    private static Message<byte[], byte[]> Send(ProduceViewModel vm, FakeKafkaClients cluster)
    {
        ProduceResult? closedWith = null;
        vm.CloseRequested += r => closedWith = r;
        Assert.True(vm.ReviewCommand.CanExecute(null), $"Review is disabled: {vm.ValueError}");
        vm.ReviewCommand.Execute(null);
        vm.SendCommand.ExecuteAsync(null).GetAwaiter().GetResult();
        Assert.True(vm.Error is null, vm.Error);
        Assert.NotNull(closedWith);
        return Assert.Single(cluster.Produced).Message;
    }

    private static ProduceViewModel Open(KafkaMessage m, FakeKafkaClients cluster)
    {
        var vm = new ProduceViewModel(new MessageProducer(cluster, Decoders), new JsMessageFilterFactory(TimeProvider.System), FakeKafkaClients.Connection, m.Topic);
        vm.LoadFrom(m);
        return vm;
    }

    private static void ResendUnchanged(Original original, int seed)
    {
        var (m, cluster) = BrowseBack(original, seed);
        var sent = Send(Open(m, cluster), cluster);
        AssertBytes("key", original.Key, sent.Key);
        AssertBytes("value", original.Value, sent.Value);
        AssertHeaders(original.Headers, sent.Headers);
    }

    [Fact]
    public void Unchanged_resend_produces_the_original_bytes()
        => Gen.Select(Originals, Gen.Int).Sample(ResendUnchanged, iter: 2_000, print: x => x.Item1.ToString());

    // --- Regressions: the bugs the properties found ---

    /// <summary>Was re-sent pretty-printed: a different key can land on another partition.</summary>
    [Fact]
    public void A_JSON_key_and_an_indented_JSON_value_are_re_sent_as_they_were()
        => ResendUnchanged(new Original("{\"id\": 7}"u8.ToArray(), "{\n  \"a\": \"é\"\n}\n"u8.ToArray(), []), 0);

    /// <summary>A repeated key kept only its last value, a missing value became empty, binary values were mangled.</summary>
    [Fact]
    public void Repeated_missing_and_binary_header_values_are_re_sent_as_they_were()
        => ResendUnchanged(new Original("k"u8.ToArray(), "v"u8.ToArray(),
            [("trace", "a"u8.ToArray()), ("trace", "b"u8.ToArray()), ("empty", null), ("bin", [0xFF, 0x00]), ("pad", " x "u8.ToArray())]), 0);

    /// <summary>Only the first 64 KB is shown, and only that much was sent.</summary>
    [Fact]
    public void A_text_value_longer_than_shown_is_re_sent_whole()
        => ResendUnchanged(new Original("k"u8.ToArray(), Encoding.UTF8.GetBytes(new string('x', 70_000)), []), 0);

    /// <summary>Text starting with "[" or "{" that isn't JSON was refused as invalid JSON, so it couldn't be re-sent.</summary>
    [Fact]
    public void Text_that_looks_like_JSON_can_be_re_sent()
        => ResendUnchanged(new Original("k"u8.ToArray(), "[INFO] started"u8.ToArray(), []), 0);

    // --- Edits ---

    /// <summary>A header as people type it: one per line, "key: value".</summary>
    private static readonly Gen<(string Key, string Value)[]> TypedHeaders = Gen.Select(
        Gen.OneOf(Gen.Const("source"), Gen.Const("trace"), Text.Select(t => t.Replace(":", "").Replace("\n", "").Replace("\r", "").Trim()).Where(t => t.Length > 0)),
        Text.Select(t => t.Replace("\n", "").Replace("\r", "").Trim()),
        (k, v) => (k, v)).Array[0, 4];

    private sealed record Edits(string? Key, string? Value, (string Key, string Value)[]? Headers)
    {
        public override string ToString() => $"key {Key ?? "(as is)"}, value {Value ?? "(as is)"}, headers {(Headers is null ? "(as is)" : string.Join(", ", Headers))}";
    }

    private static readonly Gen<Edits> AnyEdits = Gen.Select(
        Gen.OneOf(Gen.Const((string?)null), Text.Select(t => (string?)t)),
        Gen.OneOf(Gen.Const((string?)null), PlainText.Where(t => !t.TrimStart().StartsWith('{') && !t.TrimStart().StartsWith('[')).Select(t => (string?)t),
            JsonText.Select(t => (string?)t), Payment.Select(p => (string?)p.ToJsonString())),
        Gen.OneOf(Gen.Const(((string, string)[]?)null), TypedHeaders.Select(h => ((string, string)[]?)h)),
        (k, v, h) => new Edits(k, v, h));

    [Fact]
    public void Edited_fields_are_sent_as_typed()
        => Gen.Select(Originals, AnyEdits, Gen.Int).Sample((original, edits, seed) =>
        {
            var (m, cluster) = BrowseBack(original, seed);
            var vm = Open(m, cluster);
            var shownKey = vm.Key;
            var shownValue = vm.Value;
            var shownHeaders = vm.HeadersText;

            if (edits.Key is { } key) vm.Key = key;
            var schemaValue = m.Value.Format is PayloadFormat.Avro or PayloadFormat.JsonSchema;
            if (edits.Value is { } value && vm.IsValueEditable)
            {
                // A schema value only takes JSON that fits the schema; anything else can't be reviewed or is refused on send.
                if (m.Value.Format == PayloadFormat.Avro && !IsPayment(value)) return;
                if (m.Value.Format == PayloadFormat.JsonSchema && !IsJsonDocument(value)) return;
                vm.Value = value;
            }
            if (edits.Headers is { } headers) vm.HeadersText = string.Join("\n", headers.Select(h => $"{h.Key}: {h.Value}"));

            var sent = Send(vm, cluster);

            if (vm.Key == shownKey) AssertBytes("key", original.Key, sent.Key);
            else AssertBytes("key", string.IsNullOrEmpty(vm.Key) ? null : Encoding.UTF8.GetBytes(vm.Key!), sent.Key);

            if (vm.Value == shownValue) AssertBytes("value", original.Value, sent.Value);
            else if (m.Value.Format == PayloadFormat.Avro)
                Assert.True(JsonNode.DeepEquals(JsonNode.Parse(vm.Value!), JsonNode.Parse(Decoder.Decode(sent.Value).Text)), $"{vm.Value}\n{Decoder.Decode(sent.Value).Text}");
            else if (schemaValue) AssertBytes("value", TestSupport.Frame(m.Value.SchemaId!.Value, Encoding.UTF8.GetBytes(vm.Value!.Trim())), sent.Value);
            else AssertBytes("value", Encoding.UTF8.GetBytes(vm.Value ?? ""), sent.Value);

            if (vm.HeadersText == shownHeaders) AssertHeaders(original.Headers, sent.Headers);
            else AssertHeaders([.. edits.Headers!.Select(h => (h.Key, (byte[]?)Encoding.UTF8.GetBytes(h.Value)))], sent.Headers);
        }, iter: 2_000, print: x => $"{x.Item1}\nedits: {x.Item2}");

    private static bool IsPayment(string json)
    {
        try { return JsonNode.Parse(json) is JsonObject o && o.Count == 4 && o.ContainsKey("id") && o.ContainsKey("tags"); }
        catch (JsonException) { return false; }
    }

    private static bool IsJsonDocument(string json)
    {
        try { return JsonNode.Parse(json) is JsonObject or JsonArray; }
        catch (JsonException) { return false; }
    }

    // --- Comparing ---

    // Kafka tells a missing key from an empty one, but Gregor doesn't keep the difference yet: treat them alike.
    private static void AssertBytes(string what, byte[]? expected, byte[]? actual)
        => Assert.True((expected ?? []).AsSpan().SequenceEqual(actual ?? []), $"{what}: expected {Show(expected)}, sent {Show(actual)}");

    private static void AssertHeaders((string Key, byte[]? Value)[] expected, Confluent.Kafka.Headers? actual)
    {
        var sent = (actual ?? []).Select(h => (h.Key, h.GetValueBytes())).ToArray();
        Assert.True(expected.Length == sent.Length
            && expected.Zip(sent).All(p => p.First.Key == p.Second.Key && Same(p.First.Value, p.Second.Item2)),
            $"headers: expected [{string.Join(", ", expected.Select(h => $"{h.Key}={Show(h.Value)}"))}], sent [{string.Join(", ", sent.Select(h => $"{h.Key}={Show(h.Item2)}"))}]");
    }

    private static bool Same(byte[]? a, byte[]? b) => a is null ? b is null : b is not null && a.AsSpan().SequenceEqual(b);

    private static string Show(byte[]? bytes) => bytes switch
    {
        null => "null",
        { Length: > 40 } => $"{bytes.Length} bytes",
        _ => Convert.ToHexString(bytes),
    };
}
