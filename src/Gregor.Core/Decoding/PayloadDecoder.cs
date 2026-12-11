using System.Buffers.Binary;
using System.Text;
using System.Text.Json;

namespace Gregor.Core.Decoding;

/// <summary>
/// Best-effort decoding: Confluent wire format (magic byte 0 + 4-byte schema id) → JSON → UTF-8 text → hex.
/// TODO: resolve schema ids against Schema Registry and decode Avro/Protobuf (Confluent.SchemaRegistry.Serdes.*).
/// </summary>
public sealed class PayloadDecoder : IPayloadDecoder
{
    private const int MaxDisplayBytes = 64 * 1024;
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);
    private static readonly JsonSerializerOptions Pretty = new() { WriteIndented = true };

    public DecodedPayload Decode(ReadOnlySpan<byte> bytes)
    {
        if (bytes.IsEmpty) return new DecodedPayload(PayloadFormat.Empty, "");

        if (bytes.Length > 5 && bytes[0] == 0)
        {
            var schemaId = BinaryPrimitives.ReadInt32BigEndian(bytes.Slice(1, 4));
            return new DecodedPayload(PayloadFormat.SchemaRegistry, $"<schema {schemaId}> {ToHex(bytes[5..])}", schemaId);
        }

        string text;
        try { text = StrictUtf8.GetString(bytes.Length > MaxDisplayBytes ? bytes[..MaxDisplayBytes] : bytes); }
        catch (DecoderFallbackException) { return new DecodedPayload(PayloadFormat.Binary, ToHex(bytes)); }

        var trimmed = text.AsSpan().TrimStart();
        if (trimmed.Length > 0 && (trimmed[0] == '{' || trimmed[0] == '['))
        {
            try
            {
                using var doc = JsonDocument.Parse(text);
                return new DecodedPayload(PayloadFormat.Json,
                    JsonSerializer.Serialize(doc.RootElement, Pretty),
                    Compact: JsonSerializer.Serialize(doc.RootElement));
            }
            catch (JsonException) { /* fall through to text */ }
        }

        return new DecodedPayload(PayloadFormat.Text, text);
    }

    private static string ToHex(ReadOnlySpan<byte> bytes)
    {
        var slice = bytes.Length > 1024 ? bytes[..1024] : bytes;
        var hex = Convert.ToHexString(slice);
        return bytes.Length > slice.Length ? hex + $"… (+{bytes.Length - slice.Length} bytes)" : hex;
    }
}
