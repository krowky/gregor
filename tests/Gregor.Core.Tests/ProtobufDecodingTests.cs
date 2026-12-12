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

    // --- Every field kind, decoded to what was encoded ---

    private sealed record Rich(
        int? I32, long? I64, long? S64, bool? Flag, double? D, float? F, uint? Fx32, long? Sfx64, string? Name, byte[]? Blob,
        int? Status, int[] Nums, bool PackNums, string[] Tags, (string Key, long Value)[] Qty, Rich? Child,
        (long Seconds, int Nanos)? At, Rich[] Items, ulong? U64);

    private static readonly Gen<double> AnyDouble = Gen.Frequency(
        (6, Gen.Double), (1, Gen.OneOf(Gen.Const(double.NaN), Gen.Const(double.PositiveInfinity), Gen.Const(double.NegativeInfinity),
            Gen.Const(-0.0), Gen.Const(double.Epsilon), Gen.Const(double.MaxValue))));
    private static readonly Gen<float> AnyFloat = Gen.Frequency(
        (6, Gen.Float), (1, Gen.OneOf(Gen.Const(float.NaN), Gen.Const(float.PositiveInfinity), Gen.Const(float.NegativeInfinity), Gen.Const(0.1f))));
    private static Gen<T?> Maybe<T>(Gen<T> gen) where T : struct => Gen.Frequency((1, Gen.Const((T?)null)), (3, gen.Select(v => (T?)v)));
    private static Gen<T?> MaybeRef<T>(Gen<T> gen) where T : class => Gen.Frequency((1, Gen.Const((T?)null)), (3, gen.Select(v => (T?)v)));

    private static Gen<Rich> RichGen(int depth) => Gen.Select(
        Gen.Select(Maybe(Gen.Int), Maybe(Gen.Long), Maybe(Gen.Long), Maybe(Gen.Bool), Maybe(AnyDouble), Maybe(AnyFloat), Maybe(Gen.UInt)),
        Gen.Select(Maybe(Gen.Long), MaybeRef(TestSupport.Unicode(0, 8, loneSurrogates: false)), MaybeRef(Gen.Byte.Array[0, 6]), Maybe(Gen.Int[-1, 3]),
            Gen.Int.Array[0, 4], Gen.Bool, Gen.String[Gen.Char.AlphaNumeric, 0, 4].Array[0, 3]),
        Gen.Select(Gen.Select(Gen.String[Gen.Char.AlphaNumeric, 0, 3], Gen.Long).Array[0, 3],
            depth == 0 ? Gen.Const((Rich?)null) : MaybeRef(RichGen(depth - 1)),
            // Timestamps from year 1 to 9999, as .NET can show them.
            Maybe(Gen.Select(Gen.Long[-62_135_596_800, 253_402_300_799], Gen.Int[0, 999_999_999])),
            depth == 0 ? Gen.Const(Array.Empty<Rich>()) : RichGen(depth - 1).Array[0, 2], Maybe(Gen.ULong)),
        (a, b, c) => new Rich(a.Item1, a.Item2, a.Item3, a.Item4, a.Item5, a.Item6, a.Item7, b.Item1, b.Item2, b.Item3, b.Item4, b.Item5, b.Item6, b.Item7,
            c.Item1, c.Item2, c.Item3, c.Item4, c.Item5));

    private static byte[] Encode(Rich r)
    {
        var w = new ProtoWriter();
        if (r.I32 is { } i32) w.Int64(1, i32); // negative int32 is sign-extended to 10 bytes on the wire
        if (r.I64 is { } i64) w.Int64(2, i64);
        if (r.S64 is { } s64) w.Tag(3, 0).Varint(ProtoWriter.ZigZag(s64));
        if (r.Flag is { } flag) w.Tag(4, 0).Varint(flag ? 1UL : 0UL);
        if (r.D is { } d) w.Fixed64(5, BitConverter.DoubleToUInt64Bits(d));
        if (r.F is { } f) w.Fixed32(6, BitConverter.SingleToUInt32Bits(f));
        if (r.Fx32 is { } fx32) w.Fixed32(7, fx32);
        if (r.Sfx64 is { } sfx64) w.Fixed64(8, (ulong)sfx64);
        if (r.Name is { } name) w.String(9, name);
        if (r.Blob is { } blob) w.Bytes(10, blob);
        if (r.Status is { } status) w.Int64(11, status);
        if (r.Nums.Length > 0)
        {
            if (r.PackNums) w.PackedVarints(12, r.Nums.Select(n => (ulong)(long)n));
            else foreach (var n in r.Nums) w.Int64(12, n);
        }
        foreach (var tag in r.Tags) w.String(13, tag);
        foreach (var (key, value) in r.Qty) w.Bytes(14, new ProtoWriter().String(1, key).Int64(2, value).ToArray());
        if (r.Child is { } child) w.Bytes(15, Encode(child));
        if (r.At is { } at) w.Bytes(16, new ProtoWriter().Int64(1, at.Seconds).Int64(2, at.Nanos).ToArray());
        foreach (var item in r.Items) w.Bytes(17, Encode(item));
        if (r.U64 is { } u64) w.Tag(18, 0).Varint(u64);
        return w.ToArray();
    }

    // What the decoder shows, as in proto3 JSON: 64-bit integers past 2^53 and non-finite numbers as strings.
    private static JsonNode Int(long v) => v is >= -(1L << 53) and <= 1L << 53 ? JsonValue.Create(v) : JsonValue.Create(v.ToString());
    private static JsonNode Num(double v) => double.IsFinite(v) ? JsonValue.Create(v)
        : JsonValue.Create(double.IsNaN(v) ? "NaN" : v > 0 ? "Infinity" : "-Infinity");

    private static JsonObject Expected(Rich r)
    {
        var o = new JsonObject();
        if (r.I32 is { } i32) o["i32"] = i32;
        if (r.I64 is { } i64) o["i64"] = Int(i64);
        if (r.S64 is { } s64) o["s64"] = Int(s64);
        if (r.Flag is { } flag) o["flag"] = flag;
        if (r.D is { } d) o["d"] = Num(d);
        if (r.F is { } f) o["f"] = Num(f);
        if (r.Fx32 is { } fx32) o["fx32"] = fx32;
        if (r.Sfx64 is { } sfx64) o["sfx64"] = Int(sfx64);
        if (r.Name is { } name) o["name"] = name;
        if (r.Blob is { } blob) o["blob"] = Convert.ToBase64String(blob);
        if (r.Status is { } status) o["status"] = status switch { 0 => "UNKNOWN", 1 => "OK", 2 => "FAILED", _ => JsonValue.Create(status) };
        if (r.Nums.Length > 0) o["nums"] = new JsonArray([.. r.Nums.Select(n => (JsonNode)n)]);
        if (r.Tags.Length > 0) o["tags"] = new JsonArray([.. r.Tags.Select(t => (JsonNode)t)]);
        if (r.Qty.Length > 0)
        {
            var map = new JsonObject();
            foreach (var (key, value) in r.Qty) map[key] = Int(value); // a repeated key: the last one wins
            o["qty"] = map;
        }
        if (r.Child is { } child) o["child"] = Expected(child);
        if (r.At is { } at)
            o["at"] = DateTimeOffset.FromUnixTimeSeconds(at.Seconds).AddTicks(at.Nanos / 100)
                .ToString("yyyy-MM-ddTHH:mm:ss.fffZ", System.Globalization.CultureInfo.InvariantCulture);
        if (r.Items.Length > 0) o["items"] = new JsonArray([.. r.Items.Select(i => (JsonNode)Expected(i))]);
        if (r.U64 is { } u64) o["u64"] = u64 <= 1UL << 53 ? JsonValue.Create(u64) : JsonValue.Create(u64.ToString());
        return o;
    }

    [Fact]
    public void Every_field_kind_decodes_to_its_value()
        => RichGen(2).Sample(r =>
        {
            var decoded = Decode(RichProto, Body(Encode(r)));
            Assert.Equal(PayloadFormat.Protobuf, decoded.Format);
            Assert.True(JsonNode.DeepEquals(Expected(r), JsonNode.Parse(decoded.Text)), "decoded as " + decoded.Text);
        }, iter: 3_000, print: r => Expected(r).ToJsonString());

    [Fact]
    public void A_map_value_left_off_the_wire_is_its_types_default()
    {
        const string proto = """
            syntax = "proto3";
            enum Color { RED = 0; GREEN = 1; }
            message M {
              map<string, int64> n = 1; map<string, string> s = 2; map<string, bool> b = 3;
              map<string, Color> c = 4; map<string, Child> m = 5; map<string, bytes> raw = 6;
            }
            message Child { int32 n = 1; }
            """;
        var w = new ProtoWriter();
        for (var field = 1; field <= 6; field++) w.Bytes(field, new ProtoWriter().String(1, "k").ToArray()); // a key, no value
        Assert.Equal("""{"n":{"k":0},"s":{"k":""},"b":{"k":false},"c":{"k":"RED"},"m":{"k":{}},"raw":{"k":""}}""",
            Decode(proto, Body(w.ToArray())).Text);
    }

    [Fact]
    public void Bool_and_number_map_keys_are_written_as_in_proto3_json()
    {
        const string proto = """
            syntax = "proto3";
            message M { map<bool, int32> flags = 1; map<int64, string> names = 2; }
            """;
        var body = new ProtoWriter()
            .Bytes(1, new ProtoWriter().Int64(1, 1).Int64(2, 7).ToArray())
            .Bytes(1, new ProtoWriter().Int64(2, 8).ToArray()) // a key left out is the default, false
            .Bytes(2, new ProtoWriter().Int64(1, -5).String(2, "minus five").ToArray())
            .Bytes(2, new ProtoWriter().String(2, "zero").ToArray())
            .ToArray();
        Assert.Equal("""{"flags":{"true":7,"false":8},"names":{"-5":"minus five","0":"zero"}}""", Decode(proto, Body(body)).Text);
    }

    [Fact]
    public void Timestamps_do_not_depend_on_the_culture()
    {
        var previous = System.Globalization.CultureInfo.CurrentCulture;
        // A culture whose time separator isn't ':'.
        System.Globalization.CultureInfo.CurrentCulture = new System.Globalization.CultureInfo("fi-FI") { DateTimeFormat = { TimeSeparator = "." } };
        try
        {
            var decoded = Decode(RichProto, Body(new ProtoWriter().Bytes(16, new ProtoWriter().Int64(1, 1_765_540_800).ToArray()).ToArray()));
            Assert.Equal("""{"at":"2025-12-12T12:00:00.000Z"}""", decoded.Text);
        }
        finally { System.Globalization.CultureInfo.CurrentCulture = previous; }
    }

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
