using System.Text.Json.Nodes;
using Confluent.SchemaRegistry;
using Gregor.Core.Decoding;

namespace Gregor.Core.Tests;

/// <summary>Protobuf payloads decoded from .proto text (no generated classes), as read from a topic.</summary>
public class ProtobufDecodingTests
{
    private const string NodeProto = """
        syntax = "proto3";
        message Node { Node child = 1; int32 v = 2; }
        """;

    private const string ItemProto = """
        syntax = "proto3";
        message Item { int64 id = 1; string name = 2; repeated sint32 nums = 3; Item child = 4; }
        """;

    // Every field kind the decoder handles, for fuzzing.
    private const string RichProto = """
        syntax = "proto3";
        import "google/protobuf/timestamp.proto";
        enum Status { UNKNOWN = 0; OK = 1; FAILED = 2; }
        message Rich {
          int32 i32 = 1; int64 i64 = 2; sint64 s64 = 3; bool flag = 4; double d = 5; float f = 6;
          fixed32 fx32 = 7; sfixed64 sfx64 = 8; string name = 9; bytes blob = 10; Status status = 11;
          repeated int32 nums = 12; repeated string tags = 13; map<string, int64> qty = 14;
          Rich child = 15; google.protobuf.Timestamp at = 16; repeated Rich items = 17; uint64 u64 = 18;
        }
        """;

    private static byte[] Body(byte[] message) => [0, .. message]; // message-index array [0] is written as a single 0

    private static DecodedPayload Decode(string proto, byte[] body)
        => new PayloadDecoder(TestSupport.Registry((1, proto, SchemaType.Protobuf))).Decode(TestSupport.Frame(1, body));

    private static byte[] Nested(int depth)
    {
        var msg = new ProtoWriter().Int64(2, 7).ToArray();
        for (var i = 0; i < depth; i++) msg = new ProtoWriter().Bytes(1, msg).ToArray();
        return msg;
    }

    [Fact]
    public void Deep_nesting_is_refused_instead_of_overflowing_the_stack()
    {
        // ~15 KB; before the nesting limit this killed the process with an uncatchable StackOverflowException.
        var decoded = Decode(NodeProto, Body(Nested(5_000)));
        Assert.Equal(PayloadFormat.SchemaRegistry, decoded.Format);
        Assert.Contains($"nested deeper than {ProtobufSchema.MaxNesting}", decoded.Text);
    }

    [Fact]
    public void Ordinary_nesting_still_decodes()
    {
        var decoded = Decode(NodeProto, Body(Nested(20)));
        Assert.Equal(PayloadFormat.Protobuf, decoded.Format);
        Assert.Equal(20, decoded.Text.Split("\"child\"").Length - 1);
    }

    [Fact]
    public void Huge_message_index_count_does_not_allocate_gigabytes()
    {
        // 11 bytes whose index count reads as 2 billion: this used to allocate 4 GB before failing.
        var body = new ProtoWriter().Varint(ProtoWriter.ZigZag(2_000_000_000)).Varint(0).ToArray();
        DecodedPayload decoded = null!;
        var allocated = TestSupport.Allocated(() => decoded = Decode(NodeProto, body));
        Assert.Equal(PayloadFormat.SchemaRegistry, decoded.Format);
        Assert.True(allocated < 10_000_000, $"allocated {allocated:N0} bytes");
    }

    [Theory]
    [InlineData(new byte[] { 0, 0x0A, 0xFF, 0xFF, 0xFF, 0xFF, 0x0F })] // length far past the end
    [InlineData(new byte[] { 0, 0x0A, 0x80 })]                         // truncated varint
    [InlineData(new byte[] { 0, 0x29, 1, 2, 3 })]                      // fixed64 with 3 bytes left
    [InlineData(new byte[] { 2, 7 })]                                  // message index out of range
    public void Corrupt_payloads_report_an_error(byte[] body)
        => Assert.Equal(PayloadFormat.SchemaRegistry, Decode(NodeProto, body).Format);

    [Fact]
    public void Int64_extremes_decode()
    {
        // Math.Abs(long.MinValue) overflows, so the 2^53 check must not use it.
        foreach (var v in new[] { long.MinValue, long.MaxValue, -(1L << 53), (1L << 53) + 1 })
        {
            var decoded = Decode(ItemProto, Body(new ProtoWriter().Int64(1, v).ToArray()));
            Assert.Equal(PayloadFormat.Protobuf, decoded.Format);
            Assert.Equal(v.ToString(), JsonNode.Parse(decoded.Text)!["id"]!.ToString());
        }
    }

    // --- Properties ---

    private sealed record Item(long Id, string Name, int[] Nums, Item? Child);

    private static Gen<Item> ItemGen(int depth) => Gen.Select(
        Gen.Long, Gen.String[Gen.Char.AlphaNumeric, 0, 10], Gen.Int.Array[0, 5],
        depth == 0 ? Gen.Const((Item?)null) : Gen.OneOf(Gen.Const((Item?)null), ItemGen(depth - 1).Select(i => (Item?)i)),
        (id, name, nums, child) => new Item(id, name, nums, child));

    private static byte[] Encode(Item item)
    {
        var w = new ProtoWriter().Int64(1, item.Id).String(2, item.Name);
        if (item.Nums.Length > 0) w.PackedSInt32(3, item.Nums);
        if (item.Child is not null) w.Bytes(4, Encode(item.Child));
        return w.ToArray();
    }

    private static JsonObject Expected(Item item)
    {
        var o = new JsonObject
        {
            // 64-bit integers beyond 2^53 are strings, as in proto3 JSON.
            ["id"] = item.Id is >= -(1L << 53) and <= 1L << 53 ? JsonValue.Create(item.Id) : JsonValue.Create(item.Id.ToString()),
            ["name"] = item.Name,
        };
        if (item.Nums.Length > 0) o["nums"] = new JsonArray([.. item.Nums.Select(n => JsonValue.Create(n))]);
        if (item.Child is not null) o["child"] = Expected(item.Child);
        return o;
    }

    [Fact]
    public void Valid_messages_decode_to_their_values()
        => ItemGen(3).Sample(item =>
        {
            var decoded = Decode(ItemProto, Body(Encode(item)));
            Assert.Equal(PayloadFormat.Protobuf, decoded.Format);
            Assert.True(JsonNode.DeepEquals(Expected(item), JsonNode.Parse(decoded.Text)), decoded.Text);
        }, iter: 5_000);

    /// <summary>Field soup: plausible tags with random wire types and contents, so the fuzz reaches past the first byte.</summary>
    private static readonly Gen<byte[]> FieldSoup =
        Gen.Select(Gen.Int[1, 19], Gen.Int[0, 7], Gen.Byte.Array[0, 12], (field, wire, payload) =>
        {
            var w = new ProtoWriter().Tag(field, wire);
            if (wire == 2) w.Varint((ulong)payload.Length);
            return (byte[])[.. w.ToArray(), .. payload];
        }).Array[0, 12].Select(parts => (byte[])[0, .. parts.SelectMany(p => p)]);

    /// <summary>A valid message with bytes flipped, inserted or cut off.</summary>
    private static readonly Gen<byte[]> Mutated =
        Gen.Select(ItemGen(4), Gen.Int[0, 3], Gen.Int.NonNegative, Gen.Byte, (item, kind, at, b) =>
        {
            var bytes = Body(Encode(item)).ToList();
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
    public void Arbitrary_bytes_never_throw_and_allocate_little()
        => Gen.OneOf(Gen.Byte.Array[0, 64], FieldSoup).Sample(body => AssertSafe(RichProto, body), iter: 20_000);

    [Fact]
    public void Mutated_messages_never_throw_and_allocate_little()
        => Mutated.Sample(body => AssertSafe(ItemProto, body), iter: 20_000);

    [Fact]
    public void Self_referencing_schema_survives_arbitrary_bytes()
        => Gen.OneOf(Gen.Byte.Array[0, 64], Gen.Int[0, 300].Select(d => Body(Nested(d))))
              .Sample(body => AssertSafe(NodeProto, body), iter: 5_000);

    private static void AssertSafe(string proto, byte[] body)
    {
        if (body.Length == 0) return; // 5 bytes in total is too short for the wire format, so it isn't decoded as Protobuf
        var decoder = new PayloadDecoder(TestSupport.Registry((1, proto, SchemaType.Protobuf)));
        decoder.Decode(TestSupport.Frame(1, [0])); // load and cache the schema outside the measurement
        DecodedPayload decoded = null!;
        var allocated = TestSupport.Allocated(() => decoded = decoder.Decode(TestSupport.Frame(1, body)));
        Assert.True(allocated < 2_000_000 + 2_000L * body.Length, $"allocated {allocated:N0} bytes for {body.Length}");
        if (decoded.Format == PayloadFormat.Protobuf) JsonNode.Parse(decoded.Text); // output is always valid JSON
        else Assert.Equal(PayloadFormat.SchemaRegistry, decoded.Format);
    }
}
