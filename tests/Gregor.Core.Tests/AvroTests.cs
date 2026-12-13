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

    /// <summary>Edits that don't fit the Order schema, and the field the error must name.</summary>
    private static readonly (string Field, Action<JsonObject> Break)[] Breaks =
    [
        ("id", o => o["id"] = "abc"),
        ("id", o => o["id"] = null),
        ("id", o => o.Remove("id")),
        ("qty", o => o["qty"] = 1.5),
        ("qty", o => o["qty"] = 3_000_000_000L),
        ("price", o => o["price"] = "cheap"),
        ("paid", o => o["paid"] = 1),
        ("note", o => o["note"] = 5),
        ("tags", o => o["tags"] = "a"),
        ("tags[0]", o => o["tags"] = new JsonArray(1)),
        ("counts", o => o["counts"] = new JsonArray()),
        ("counts.k", o => o["counts"] = new JsonObject { ["k"] = "x" }),
        ("status", o => o["status"] = "LOST"),
        ("status", o => o["status"] = 3),
        ("blob", o => o["blob"] = 5),
        ("blob", o => o["blob"] = "not base64!"),
        ("extra", o => o["extra"] = 1),
    ];

    [Fact]
    public void An_edit_that_does_not_fit_the_schema_is_refused_saying_where()
        => Gen.Select(OrderGen(2), Gen.Int[0, Breaks.Length - 1], Gen.Int[0, 2], (order, b, depth) => (order, b, depth)).Sample(t =>
        {
            var (order, b, depth) = t;
            // Break the order at the given depth along "next" (or the deepest there is).
            var target = order;
            var path = "value";
            for (var i = 0; i < depth && target["next"] is JsonObject next; i++) { target = next; path += ".next"; }
            Breaks[b].Break(target);
            var error = Assert.Throws<FormatException>(() => NewDecoder().EncodeForSchema(1, order.ToJsonString()));
            Assert.StartsWith($"{path}.{Breaks[b].Field} ", error.Message);
        }, iter: 2_000, print: t => $"{Breaks[t.b].Field} at depth {t.depth}: {t.order.ToJsonString()}");

    [Theory]
    [InlineData("5")]
    [InlineData("\"!!\"")]
    [InlineData("\"AAAA\"")] // 3 bytes
    [InlineData("null")]
    public void A_fixed_value_of_the_wrong_size_or_kind_is_refused_saying_where(string h)
    {
        const string schema = """{"type":"record","name":"F","fields":[{"name":"h","type":{"type":"fixed","name":"H","size":2}}]}""";
        var decoder = new PayloadDecoder(TestSupport.Registry((9, schema, SchemaType.Avro)));
        var error = Assert.Throws<FormatException>(() => decoder.EncodeForSchema(9, $$"""{"h":{{h}}}"""));
        Assert.Equal("value.h must be 2 bytes (base64).", error.Message);
        Assert.Equal(TestSupport.Frame(9, [0xAB, 0xCD]), decoder.EncodeForSchema(9, """{"h":"q80="}"""));
    }

    [Theory]
    [InlineData("\"2026-12-12T10:00:00.000Z\"", "\"2026-12-12\"", "\"12.30\"")]
    [InlineData("1797069600000", "\"2026-12-12T00:00:00Z\"", "12.3")]          // a timestamp as epoch millis, a decimal as a number
    [InlineData("\"2026-12-12T11:00:00+01:00\"", "\"2026-12-12\"", "\"12.3\"")] // another zone, the same instant
    [InlineData("\"2026-12-12T10:00:00\"", "\"2026-12-12\"", "\"12.30\"")]       // no zone: UTC, whatever the computer's zone
    public void Logical_values_are_accepted_in_every_form_the_decoder_or_a_person_writes(string ts, string date, string dec)
        => AssertLogicalForms(ts, date, dec, "12.30");

    [Theory]
    [InlineData("12345678.99")] // all 10 digits of the precision
    [InlineData("-12345678.99")]
    [InlineData("0.05")]
    [InlineData("-0")]
    public void A_decimal_that_fits_the_precision_is_kept(string dec)
        => AssertLogicalForms("\"2026-12-12T10:00:00.000Z\"", "\"2026-12-12\"", dec, dec == "-0" ? "0.00" : dec);

    [Theory]
    [InlineData("12.30")]
    [InlineData("-0.05")]
    [InlineData("12345678.99")]
    public void Decimals_are_shown_with_a_point_whatever_the_system_culture(string dec)
    {
        // Czech writes 12,30; what is shown has to encode back, so it is never the culture's own form.
        var culture = System.Globalization.CultureInfo.CurrentCulture;
        System.Globalization.CultureInfo.CurrentCulture = new System.Globalization.CultureInfo("cs-CZ");
        try { AssertLogicalForms("\"2026-12-12T10:00:00.000Z\"", "\"2026-12-12\"", $"\"{dec}\"", dec); }
        finally { System.Globalization.CultureInfo.CurrentCulture = culture; }
    }

    private static void AssertLogicalForms(string ts, string date, string dec, string canonicalDec)
    {
        const string schema = """
            {"type":"record","name":"L","fields":[
              {"name":"ts","type":{"type":"long","logicalType":"timestamp-millis"}},
              {"name":"d","type":{"type":"int","logicalType":"date"}},
              {"name":"u","type":{"type":"string","logicalType":"uuid"}},
              {"name":"dec","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}]}
            """;
        var decoder = new PayloadDecoder(TestSupport.Registry((10, schema, SchemaType.Avro)));
        const string uuid = "\"6f9619ff-8b86-d011-b42d-00c04fc964ff\"";
        var bytes = decoder.EncodeForSchema(10, $$"""{"ts":{{ts}},"d":{{date}},"u":{{uuid}},"dec":{{dec}}}""");
        var canonical = decoder.EncodeForSchema(10, $$"""{"ts":"2026-12-12T10:00:00.000Z","d":"2026-12-12","u":{{uuid}},"dec":"{{canonicalDec}}"}""");
        Assert.Equal(canonical, bytes);
        // And what is shown encodes back to the same bytes.
        Assert.Equal(canonical, decoder.EncodeForSchema(10, decoder.Decode(canonical).Text));
        Assert.Contains($"\"dec\":\"{canonicalDec}\"", decoder.Decode(canonical).Text);
    }

    [Fact]
    public void A_decimal_with_a_scale_beyond_28_is_refused_saying_why()
    {
        // Valid Avro, but .NET's decimal can't hold 30 decimal places.
        const string schema = """{"type":"record","name":"D","fields":[{"name":"x","type":{"type":"bytes","logicalType":"decimal","precision":40,"scale":30}}]}""";
        var decoder = new PayloadDecoder(TestSupport.Registry((13, schema, SchemaType.Avro)));
        var error = Assert.Throws<FormatException>(() => decoder.EncodeForSchema(13, """{"x":"1.5"}"""));
        Assert.Equal("value.x has a scale of 30; Gregor can edit decimals with a scale up to 28 only.", error.Message);
    }

    [Theory]
    [InlineData("ts", "\"yesterday\"", "timestamp-millis")]
    [InlineData("u", "\"not-a-uuid\"", "uuid")]
    [InlineData("dec", "\"twelve\"", "decimal")]
    [InlineData("d", "5", "date")]
    [InlineData("dec", "12.345", "decimal")]
    [InlineData("dec", "\"123456789.5\"", "decimal")]
    public void A_logical_value_that_does_not_parse_is_refused_saying_where(string field, string json, string type)
    {
        const string schema = """
            {"type":"record","name":"L","fields":[
              {"name":"ts","type":["null",{"type":"long","logicalType":"timestamp-millis"}]},
              {"name":"d","type":["null",{"type":"int","logicalType":"date"}]},
              {"name":"u","type":["null",{"type":"string","logicalType":"uuid"}]},
              {"name":"dec","type":["null",{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}]}]}
            """;
        var decoder = new PayloadDecoder(TestSupport.Registry((11, schema, SchemaType.Avro)));
        var error = Assert.Throws<FormatException>(() => decoder.EncodeForSchema(11, $$"""{"{{field}}":{{json}}}"""));
        Assert.Equal(json switch
        {
            "12.345" => "value.dec can have at most 2 decimal places.",
            "\"123456789.5\"" => "value.dec can have at most 8 digits before the decimal point.", // precision 10, scale 2
            _ => $"value.{field} must be a valid {type}.",
        }, error.Message);
    }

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

    // Each schema recurses through one kind of value only, so every kind's own depth check is needed.
    [Theory]
    [InlineData("""{"type":"record","name":"A","fields":[{"name":"c","type":{"type":"array","items":"A"}}]}""", "array")]
    [InlineData("""{"type":"record","name":"M","fields":[{"name":"c","type":{"type":"map","values":"M"}}]}""", "map")]
    [InlineData("""{"type":"record","name":"U","fields":[{"name":"c","type":["null","U"]}]}""", "union")]
    public void Deep_nesting_through_any_kind_of_value_is_refused(string schema, string kind)
    {
        const int depth = 60_000;
        var body = new List<byte>();
        for (var i = 0; i < depth; i++)
            body.AddRange(kind switch { "array" => [2], "map" => [2, 0], _ => [2] }); // one item (a map entry has key ""), or union branch 1
        body.Add(0); // the innermost: an empty array or map, or null
        if (kind != "union") body.AddRange(Enumerable.Repeat((byte)0, depth)); // each level's closing block count
        var decoded = new PayloadDecoder(TestSupport.Registry((1, schema, SchemaType.Avro))).Decode(TestSupport.Frame(1, [.. body]));
        Assert.Equal(PayloadFormat.SchemaRegistry, decoded.Format);
    }

    // A string or the closing block count of an array or map can end exactly at the end of the message; that is valid.
    [Theory]
    [InlineData("""{"type":"array","items":"int"}""", new byte[] { 6, 2, 4, 6, 0 }, "[1,2,3]")]
    [InlineData("""{"type":"array","items":"int"}""", new byte[] { 0 }, "[]")]
    [InlineData("""{"type":"map","values":"int"}""", new byte[] { 2, 2, (byte)'a', 2, 0 }, """{"a":1}""")]
    [InlineData("""{"type":"map","values":"string"}""", new byte[] { 2, 2, (byte)'a', 4, (byte)'h', (byte)'i', 0 }, """{"a":"hi"}""")]
    [InlineData("""{"type":"string"}""", new byte[] { 4, (byte)'h', (byte)'i' }, "\"hi\"")]
    [InlineData("""{"type":"record","name":"Nothing","fields":[]}""", new byte[0], "{}")] // a message of just the 5-byte header
    [InlineData("""{"type":"bytes"}""", new byte[] { 2, 0x41 }, "\"QQ==\"")]
    public void Values_that_end_exactly_at_the_end_of_the_message_decode(string schema, byte[] body, string expected)
    {
        var decoded = new PayloadDecoder(TestSupport.Registry((1, schema, SchemaType.Avro))).Decode(TestSupport.Frame(1, body));
        Assert.Equal(PayloadFormat.Avro, decoded.Format);
        Assert.Equal(expected, decoded.Text);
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
    public void Many_blocks_of_items_that_take_no_bytes_are_refused()
    {
        // Nulls take no bytes, so each block's count only has to fit the bytes left: 1,000 two-byte block headers of 64
        // nulls each, before a 100-byte field, describe 64,000 items in about 2 KB. On a 1 MB message the same trick
        // describes ~10^11 items, which hangs the app or runs it out of memory.
        const string schema = """{"type":"record","name":"R","fields":[{"name":"a","type":{"type":"array","items":"null"}},{"name":"pad","type":"bytes"}]}""";
        var body = new ProtoWriter();
        for (var i = 0; i < 1_000; i++) body.Varint(ProtoWriter.ZigZag(64));
        body.Varint(0).Varint(ProtoWriter.ZigZag(100));
        var bytes = body.ToArray().Concat(new byte[100]).ToArray();
        var decoded = new PayloadDecoder(TestSupport.Registry((1, schema, SchemaType.Avro))).Decode(TestSupport.Frame(1, bytes));
        Assert.Equal(PayloadFormat.SchemaRegistry, decoded.Format);

        // A few nulls, fewer than the message's bytes, still decode.
        var few = new ProtoWriter().Varint(ProtoWriter.ZigZag(2)).Varint(0).Varint(ProtoWriter.ZigZag(1)).ToArray().Concat(new byte[] { 0x41 }).ToArray();
        decoded = new PayloadDecoder(TestSupport.Registry((1, schema, SchemaType.Avro))).Decode(TestSupport.Frame(1, few));
        Assert.Equal(PayloadFormat.Avro, decoded.Format);
        Assert.Equal("""{"a":[null,null],"pad":"QQ=="}""", decoded.Text);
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

/// <summary>
/// Avro logical types (decimal, uuid, date, timestamps), floats (NaN and infinities included) and fixed: what Gregor shows
/// must encode back to the same bytes, so an edit changes only what was edited.
/// </summary>
public class AvroLogicalTypeTests
{
    private const string Schema = """
        {"type":"record","name":"Txn","fields":[
          {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":12,"scale":2}},
          {"name":"id","type":{"type":"string","logicalType":"uuid"}},
          {"name":"day","type":{"type":"int","logicalType":"date"}},
          {"name":"at","type":{"type":"long","logicalType":"timestamp-millis"}},
          {"name":"atMicros","type":{"type":"long","logicalType":"timestamp-micros"}},
          {"name":"ratio","type":"float"},
          {"name":"score","type":"double"},
          {"name":"hash","type":{"type":"fixed","name":"Hash","size":4}},
          {"name":"maybe","type":["null",{"type":"long","logicalType":"timestamp-millis"}]}
        ]}
        """;

    private static readonly Avro.RecordSchema Parsed = (Avro.RecordSchema)Avro.Schema.Parse(Schema);
    private static readonly PayloadDecoder Decoder = new(TestSupport.Registry((7, Schema, SchemaType.Avro)));
    private static readonly DateTime Epoch = DateTime.UnixEpoch;

    // JSON numbers can't hold NaN or the infinities, yet Avro floats can.
    private static Gen<float> Special(Gen<float> g) => Gen.Frequency((6, g), (1, Gen.OneOf(Gen.Const(float.NaN), Gen.Const(float.PositiveInfinity), Gen.Const(float.NegativeInfinity))));
    private static Gen<double> Special(Gen<double> g) => Gen.Frequency((6, g), (1, Gen.OneOf(Gen.Const(double.NaN), Gen.Const(double.PositiveInfinity), Gen.Const(double.NegativeInfinity))));

    private static readonly Gen<byte[]> Encoded = Gen.Select(
        Gen.Select(Gen.Long[-99_999_999_999, 99_999_999_999], Gen.Guid, Gen.Int[-30_000, 60_000], Gen.Long[-2_000_000_000_000, 4_000_000_000_000]),
        Gen.Select(Gen.Long[-2_000_000_000_000_000, 4_000_000_000_000_000], Special(Gen.Float), Gen.Byte.Array[4], Gen.Long[0, 4_000_000_000_000].Nullable(),
            Special(Gen.Double)),
        (a, b) =>
        {
            var r = new Avro.Generic.GenericRecord(Parsed);
            r.Add("amount", new Avro.AvroDecimal(new System.Numerics.BigInteger(a.Item1), 2));
            r.Add("id", a.Item2);
            r.Add("day", Epoch.AddDays(a.Item3));
            r.Add("at", Epoch.AddMilliseconds(a.Item4));
            r.Add("atMicros", Epoch.AddTicks(b.Item1 * 10));
            r.Add("ratio", b.Item2);
            r.Add("score", b.Item5);
            r.Add("hash", new Avro.Generic.GenericFixed((Avro.FixedSchema)Parsed["hash"].Schema, b.Item3));
            r.Add("maybe", b.Item4 is long ms ? Epoch.AddMilliseconds(ms) : null);
            using var ms2 = new MemoryStream();
            new Avro.Generic.GenericDatumWriter<object>(Parsed).Write(r, new Avro.IO.BinaryEncoder(ms2));
            return TestSupport.Frame(7, ms2.ToArray());
        });

    [Fact]
    public void Shown_values_encode_back_to_the_same_bytes()
        => Encoded.Sample(bytes =>
        {
            var shown = Decoder.Decode(bytes);
            Assert.Equal(PayloadFormat.Avro, shown.Format);
            var again = Decoder.EncodeForSchema(7, shown.Display);
            Assert.True(bytes.AsSpan().SequenceEqual(again), $"{shown.Text}\n{Convert.ToHexString(bytes)}\n{Convert.ToHexString(again)}");
        }, iter: 3_000, print: b => Decoder.Decode(b).Text);

    [Fact]
    public void NaN_and_infinity_are_shown_and_encode_back()
    {
        const string schema = """{"type":"record","name":"R","fields":[{"name":"x","type":"float"},{"name":"y","type":["null","double"]}]}""";
        var decoder = new PayloadDecoder(TestSupport.Registry((8, schema, SchemaType.Avro)));
        // x = NaN (float), y = branch 1, -Infinity (double). Before, the value couldn't be shown at all ("decode failed").
        var bytes = TestSupport.Frame(8, [0x00, 0x00, 0xC0, 0xFF, 0x02, 0, 0, 0, 0, 0, 0, 0xF0, 0xFF]);
        var shown = decoder.Decode(bytes);
        Assert.Equal(PayloadFormat.Avro, shown.Format);
        Assert.Equal("""{"x":"NaN","y":"-Infinity"}""", shown.Text);
        Assert.Equal(bytes, decoder.EncodeForSchema(8, shown.Text));
    }
}
