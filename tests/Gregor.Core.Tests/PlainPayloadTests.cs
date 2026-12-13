using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Gregor.Core.Decoding;

namespace Gregor.Core.Tests;

/// <summary>Payloads without a Schema Registry: UTF-8 text, JSON, binary.</summary>
public class PlainPayloadTests
{
    private const int MaxDisplayBytes = 64 * 1024;
    private static readonly PayloadDecoder Decoder = new();

    [Theory]
    [InlineData("""{"x":"\uD800"}""")]  // lone high surrogate, escaped: parses, but can't be written back
    [InlineData("""{"x":"\uDC00"}""")]  // lone low surrogate
    [InlineData("""["\uD800A"]""")]
    public void Json_the_parser_accepts_but_cannot_write_is_shown_as_is(string json)
    {
        // Selecting such a message (and Copy value, Re-send) reads Display: it must not throw.
        var decoded = Decoder.Decode(Encoding.UTF8.GetBytes(json));
        Assert.Equal(PayloadFormat.Json, decoded.Format);
        Assert.Equal(json, decoded.Display);
    }

    [Fact]
    public void Arbitrary_bytes_never_throw()
        => Gen.Byte.Array[0, 400].Sample(bytes => { Decoder.Decode(bytes); }, iter: 20_000);

    [Fact]
    public void Text_cut_mid_character_at_64_KiB_is_still_text()
    {
        // 65535 ASCII bytes, then a 2-byte character straddling the 64 KiB display limit.
        var text = new string('a', MaxDisplayBytes - 1) + "é and the rest";
        var decoded = Decoder.Decode(Encoding.UTF8.GetBytes(text));
        Assert.Equal(PayloadFormat.Text, decoded.Format);
        Assert.Equal(new string('a', MaxDisplayBytes - 1), decoded.Text);
    }

    [Fact]
    public void Valid_UTF8_is_never_shown_as_binary()
    {
        // Pad so the generated (any-Unicode) text straddles the 64 KiB cut at every possible offset.
        var gen = Gen.Select(Gen.Int[MaxDisplayBytes - 8, MaxDisplayBytes], TestSupport.Unicode(1, 12), (pad, tail) => (pad, tail));
        gen.Sample(t =>
        {
            var bytes = Encoding.UTF8.GetBytes(new string('a', t.pad) + t.tail);
            var decoded = Decoder.Decode(bytes);
            Assert.Equal(PayloadFormat.Text, decoded.Format);
            Assert.StartsWith(decoded.Text, Encoding.UTF8.GetString(bytes), StringComparison.Ordinal);
        }, iter: 2_000);
    }

    [Fact]
    public void Short_UTF8_text_is_kept_exactly()
        => TestSupport.Unicode(1, 200).Where(s => s[0] != '\0').Sample(s =>
        {
            var bytes = Encoding.UTF8.GetBytes(s);
            var decoded = Decoder.Decode(bytes);
            Assert.NotEqual(PayloadFormat.Binary, decoded.Format);
            if (decoded.Format == PayloadFormat.Text) Assert.Equal(Encoding.UTF8.GetString(bytes), decoded.Text);
        }, iter: 5_000);

    [Fact]
    public void Utf8Cut_never_splits_a_character()
        => Gen.Select(TestSupport.Unicode(0, 40), Gen.Int[0, 50], (s, max) => (Encoding.UTF8.GetBytes(s), max)).Sample(t =>
        {
            var (bytes, max) = t;
            var cut = PayloadDecoder.Utf8Cut(bytes, max);
            Assert.InRange(cut, Math.Min(bytes.Length, Math.Max(0, max - 3)), Math.Min(bytes.Length, max));
            new UTF8Encoding(false, throwOnInvalidBytes: true).GetString(bytes, 0, cut); // throws if a character was split
        }, iter: 20_000);

    [Fact]
    public void Multi_line_JSON_with_comments_is_compacted_not_thrown()
    {
        var decoded = Decoder.Decode("{\n  // the order\n  \"id\": 1, /* inline */ \"tags\": [\"a\"]\n}"u8);
        Assert.Equal(PayloadFormat.Json, decoded.Format);
        Assert.Equal("""{"id":1,"tags":["a"]}""", decoded.Text);
    }

    [Fact]
    public void Any_JSON_document_is_recognised_and_compacted()
        => JsonGen.Value(3).Sample(node =>
        {
            var indented = node?.ToJsonString(new JsonSerializerOptions { WriteIndented = true }) ?? "null";
            var decoded = Decoder.Decode(Encoding.UTF8.GetBytes(indented));
            if (node is JsonObject or JsonArray)
            {
                Assert.Equal(PayloadFormat.Json, decoded.Format);
                // Compare with the document as written (lone surrogates can't survive UTF-8 and become U+FFFD).
                Assert.True(JsonNode.DeepEquals(JsonNode.Parse(indented), JsonNode.Parse(decoded.Text)), decoded.Text);
            }
            else Assert.NotEqual(PayloadFormat.Binary, decoded.Format);
        }, iter: 2_000);

    [Fact]
    public void A_schema_registry_message_without_a_registry_says_so()
    {
        var decoded = Decoder.Decode([0, 0, 0, 0, 7, 0x01, 0xAB]);
        Assert.Equal(PayloadFormat.SchemaRegistry, decoded.Format);
        Assert.Equal(7, decoded.SchemaId);
        Assert.Equal("<schema 7, no Schema Registry configured> 01AB", decoded.Text);
    }

    [Fact]
    public void Long_binary_shows_the_first_KiB_and_how_much_more_there_is()
    {
        Assert.Equal(new string('F', 2048), Decoder.Decode(Enumerable.Repeat((byte)0xFF, 1024).ToArray()).Text);
        Assert.Equal(new string('F', 2048) + "… (+976 bytes)", Decoder.Decode(Enumerable.Repeat((byte)0xFF, 2000).ToArray()).Text);
    }

    [Theory]
    [InlineData("""{ "a" : 1 }""", """{ "a" : 1 }""")] // one line: shown as written
    [InlineData("  [1, 2]  ", "[1, 2]")]
    [InlineData("{\n  \"a\": 1\n}", """{"a":1}""")]     // several lines: compacted for the grid
    public void JSON_is_compacted_only_when_it_spans_several_lines(string json, string shown)
    {
        var decoded = Decoder.Decode(Encoding.UTF8.GetBytes(json));
        Assert.Equal(PayloadFormat.Json, decoded.Format);
        Assert.Equal(shown, decoded.Text);
    }
}

/// <summary>Random JSON documents.</summary>
internal static class JsonGen
{
    // Property names without lone surrogates: two of them would both become U+FFFD in UTF-8 and collide.
    private static readonly Gen<string> Name = TestSupport.Unicode(0, 8, loneSurrogates: false);

    public static Gen<JsonNode?> Value(int depth)
    {
        Gen<JsonNode?> scalar = Gen.OneOf<JsonNode?>(
            Gen.Const((JsonNode?)null),
            Gen.Bool.Select(b => (JsonNode?)JsonValue.Create(b)),
            Gen.Long.Select(l => (JsonNode?)JsonValue.Create(l)),
            Gen.Double[-1e15, 1e15].Select(d => (JsonNode?)JsonValue.Create(d)),
            TestSupport.Unicode(0, 12).Select(s => (JsonNode?)JsonValue.Create(s)));
        if (depth == 0) return scalar;

        var child = Value(depth - 1);
        var array = child.Array[0, 4].Select(items => (JsonNode?)new JsonArray([.. items]));
        var obj = Gen.Select(Name, child).Array[0, 4].Select(props =>
        {
            var o = new JsonObject();
            foreach (var (k, v) in props) o[k] = v;
            return (JsonNode?)o;
        });
        return Gen.OneOf(scalar, array, obj);
    }
}
