using System.Text.Json.Nodes;
using Confluent.SchemaRegistry;
using Gregor.Core.Decoding;

namespace Gregor.Core.Tests;

/// <summary>Avro values: decoding hostile bytes, and editing (JSON → Avro → JSON) round-trips.</summary>
public class AvroTests
{
    private const string OrderSchema = """
        {"type":"record","name":"Order","fields":[
          {"name":"id","type":"long"},
          {"name":"qty","type":"int"},
          {"name":"price","type":"double"},
          {"name":"paid","type":"boolean"},
          {"name":"note","type":["null","string"]},
          {"name":"tags","type":{"type":"array","items":"string"}},
          {"name":"counts","type":{"type":"map","values":"long"}},
          {"name":"status","type":{"type":"enum","name":"Status","symbols":["NEW","PAID","SHIPPED"]}},
          {"name":"blob","type":"bytes"},
          {"name":"next","type":["null","Order"]}
        ]}
        """;

    private static PayloadDecoder NewDecoder() => new(TestSupport.Registry((1, OrderSchema, SchemaType.Avro)));

    // Valid Unicode only: Avro strings are UTF-8, so lone surrogates can't round-trip (and distinct map keys would collide).
    private static readonly Gen<string> Text = TestSupport.Unicode(0, 10, loneSurrogates: false);

    private static Gen<JsonObject> OrderGen(int depth) => Gen.Select(
        Gen.Select(Gen.Long, Gen.Int, Gen.Double[-1e12, 1e12], Gen.Bool),
        Gen.Select(Gen.OneOf(Gen.Const((string?)null), Text.Select(s => (string?)s)), Text.Array[0, 4], Gen.Select(Text, Gen.Long).Array[0, 4]),
        Gen.Select(Gen.Int[0, 2], Gen.Byte.Array[0, 8]),
        depth == 0 ? Gen.Const((JsonObject?)null) : Gen.OneOf(Gen.Const((JsonObject?)null), OrderGen(depth - 1).Select(o => (JsonObject?)o)),
        (nums, texts, rest, next) =>
        {
            var counts = new JsonObject();
            foreach (var (k, v) in texts.Item3) counts[k] = v;
            return new JsonObject
            {
                ["id"] = nums.Item1, ["qty"] = nums.Item2, ["price"] = nums.Item3, ["paid"] = nums.Item4,
                ["note"] = texts.Item1,
                ["tags"] = new JsonArray([.. texts.Item2.Select(t => JsonValue.Create(t))]),
                ["counts"] = counts,
                ["status"] = new[] { "NEW", "PAID", "SHIPPED" }[rest.Item1],
                ["blob"] = Convert.ToBase64String(rest.Item2),
                ["next"] = next,
            };
        });

    [Fact]
    public void Edited_values_round_trip()
        => OrderGen(2).Sample(order =>
        {
            var decoder = NewDecoder();
            var json = order.ToJsonString();
            var decoded = decoder.Decode(decoder.EncodeForSchema(1, json));
            Assert.Equal(PayloadFormat.Avro, decoded.Format);
            Assert.True(JsonNode.DeepEquals(JsonNode.Parse(json), JsonNode.Parse(decoded.Text)), $"{json}\n{decoded.Text}");
        }, iter: 3_000);

    /// <summary>Orders linked through "next", <paramref name="depth"/> deep, every field empty.</summary>
    private static byte[] Chain(int depth)
    {
        // id, qty, price (8 bytes), paid, note=null, tags=[], counts={}, status, blob="", then next's union branch.
        byte[] level = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        var body = new List<byte>();
        for (var i = 0; i < depth; i++) { body.AddRange(level); body.Add(2); } // branch 1: another Order
        body.AddRange(level);
        body.Add(0); // branch 0: null
        return [.. body];
    }

    [Fact]
    public void Ordinary_nesting_decodes()
    {
        var decoded = NewDecoder().Decode(TestSupport.Frame(1, Chain(20)));
        Assert.Equal(PayloadFormat.Avro, decoded.Format);
        Assert.Equal(20, decoded.Text.Split("\"next\":{").Length - 1);
    }

    [Fact]
    public void Deep_nesting_is_refused_instead_of_overflowing_the_stack()
    {
        // ~1 MB, the default Kafka message size limit: 60,000 levels.
        var decoded = NewDecoder().Decode(TestSupport.Frame(1, Chain(60_000)));
        Assert.Equal(PayloadFormat.SchemaRegistry, decoded.Format);
    }

    [Theory]
    [InlineData(100_000_000, 0)] // tags: 100 million strings claimed by a single varint
    [InlineData(0, 100_000_000)] // counts: 100 million map entries
    public void Huge_block_counts_do_not_allocate_hundreds_of_MB(long tags, long counts)
    {
        // id, qty, price (8 bytes), paid, note=null, then the tags and counts block counts. Before the bounds check,
        // Avro sized a map for its claimed count up front (830 MB for a 17-byte payload found by the fuzz test).
        // Arrays weren't affected, but are covered so they stay that way.
        var body = new ProtoWriter().Varint(0).Varint(0).Varint(0).Varint(0).Varint(0).Varint(0).Varint(0).Varint(0)
            .Varint(0).Varint(0).Varint(0).Varint(ProtoWriter.ZigZag(tags)).Varint(ProtoWriter.ZigZag(counts)).ToArray();
        AssertSafe(body);
    }

    [Fact]
    public void Huge_string_length_does_not_allocate()
        => AssertSafe(new ProtoWriter().Varint(0).Varint(0).Varint(0).Varint(0).Varint(0).Varint(0).Varint(0).Varint(0)
            .Varint(0).Varint(0).Varint(2).Varint(ProtoWriter.ZigZag(1_000_000_000)).ToArray()); // note = 1 GB string

    [Fact]
    public void Arbitrary_bytes_never_throw_and_allocate_little()
        => Gen.Byte.Array[1, 64].Sample(AssertSafe, iter: 20_000);

    /// <summary>A valid encoded order with bytes flipped, inserted or cut off, so the fuzz gets past the first fields.</summary>
    private static readonly Gen<byte[]> Mutated =
        Gen.Select(OrderGen(2), Gen.Int[0, 3], Gen.Int.NonNegative, Gen.Byte, (order, kind, at, b) =>
        {
            var bytes = NewDecoder().EncodeForSchema(1, order.ToJsonString())[5..].ToList();
            var i = at % (bytes.Count + 1);
            switch (kind)
            {
                case 0 when i < bytes.Count: bytes[i] ^= b; break;
                case 1: bytes.Insert(i, b); break;
                case 2: bytes.RemoveRange(i, bytes.Count - i); break;
                default: if (i < bytes.Count) bytes.RemoveAt(i); break;
            }
            return bytes.ToArray();
        });

    [Fact]
    public void Mutated_values_never_throw_and_allocate_little()
        => Mutated.Where(b => b.Length > 0).Sample(AssertSafe, iter: 20_000);

    private static void AssertSafe(byte[] body)
    {
        var decoder = NewDecoder();
        decoder.Decode(TestSupport.Frame(1, [0])); // load and cache the schema outside the measurement
        DecodedPayload decoded = null!;
        var allocated = TestSupport.Allocated(() => decoded = decoder.Decode(TestSupport.Frame(1, body)));
        Assert.True(allocated < 2_000_000 + 2_000L * body.Length, $"allocated {allocated:N0} bytes for {body.Length}");
        Assert.Contains(decoded.Format, new[] { PayloadFormat.Avro, PayloadFormat.SchemaRegistry });
    }
}
