using System.Buffers.Binary;
using System.Collections;
using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Avro.Generic;
using Confluent.SchemaRegistry;

namespace Gregor.Core.Decoding;

/// <summary>
/// Best-effort decoding, in order:
/// Confluent wire format (magic 0 + 4-byte schema id) → Avro / JSON Schema via Schema Registry when configured;
/// otherwise JSON → UTF-8 text → hex.
/// Protobuf is decoded from the .proto text stored in the registry (no generated classes needed).
/// </summary>
public sealed class PayloadDecoder(ISchemaRegistryClient? registry = null) : IPayloadDecoder
{
    private const int MaxDisplayBytes = 64 * 1024;
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    // Parsed schemas are immutable and shared across decoders/sessions.
    private static readonly ConcurrentDictionary<(ISchemaRegistryClient, int), Lazy<RegisteredSchema>> SchemaCache = new();

    private static readonly JsonReaderOptions JsonOptions = new() { CommentHandling = JsonCommentHandling.Skip };

    /// <summary>Never throws: payloads come from topics we don't control, so anything unexpected falls back to hex.</summary>
    public DecodedPayload Decode(ReadOnlySpan<byte> bytes)
    {
        try { return DecodeCore(bytes); }
        catch (Exception ex)
        {
            return new DecodedPayload(PayloadFormat.Binary, $"<decode failed: {ex.Message}> {ToHex(bytes)}");
        }
    }

    private DecodedPayload DecodeCore(ReadOnlySpan<byte> bytes)
    {
        if (bytes.IsEmpty) return new DecodedPayload(PayloadFormat.Empty, "");

        if (bytes.Length >= 5 && bytes[0] == 0) // magic byte and schema id; the body can be empty (e.g. an Avro record without fields)
        {
            var schemaId = BinaryPrimitives.ReadInt32BigEndian(bytes.Slice(1, 4));
            var body = bytes[5..];
            if (registry is not null)
            {
                var decoded = TryDecodeWithRegistry(schemaId, body);
                if (decoded is not null) return decoded;
            }
            return new DecodedPayload(PayloadFormat.SchemaRegistry,
                $"<schema {schemaId}{(registry is null ? ", no Schema Registry configured" : "")}> {ToHex(body)}", schemaId);
        }

        return DecodePlain(bytes);
    }

    private static DecodedPayload DecodePlain(ReadOnlySpan<byte> bytes, PayloadFormat jsonFormat = PayloadFormat.Json, int? schemaId = null)
    {
        string text;
        try { text = StrictUtf8.GetString(bytes[..Utf8Cut(bytes, MaxDisplayBytes)]); }
        catch (DecoderFallbackException) { return new DecodedPayload(PayloadFormat.Binary, ToHex(bytes), schemaId); }

        var trimmed = text.AsSpan().Trim();
        if (trimmed.Length > 0 && (trimmed[0] == '{' || trimmed[0] == '['))
        {
            // Validate cheaply; keep the original text unless it is multi-line (then compact it for the grid).
            if (IsValidJson(text))
            {
                var compact = text.Contains('\n') ? Compact(text) : trimmed.ToString();
                return new DecodedPayload(jsonFormat, compact, schemaId);
            }
        }

        return new DecodedPayload(PayloadFormat.Text, text, schemaId);
    }

    /// <summary>
    /// Length to cut at so that at most <paramref name="max"/> bytes are kept without splitting a UTF-8 character
    /// (a split character would make valid text look like binary).
    /// </summary>
    internal static int Utf8Cut(ReadOnlySpan<byte> bytes, int max)
    {
        if (bytes.Length <= max) return bytes.Length;
        var cut = max;
        // Back off over continuation bytes (10xxxxxx) to the start of the character, at most 3 bytes.
        while (cut > max - 3 && cut > 0 && (bytes[cut] & 0xC0) == 0x80) cut--;
        return cut;
    }

    private static bool IsValidJson(string text)
    {
        var reader = new Utf8JsonReader(Encoding.UTF8.GetBytes(text), JsonOptions);
        try { while (reader.Read()) { } return reader.BytesConsumed > 0; }
        catch (JsonException) { return false; }
    }

    private static string Compact(string json)
    {
        // Same options as IsValidJson, so anything it accepted (e.g. comments) parses here too.
        using var doc = JsonDocument.Parse(json, new JsonDocumentOptions { CommentHandling = JsonCommentHandling.Skip });
        return JsonSerializer.Serialize(doc.RootElement);
    }

    // Schema ids this decoder couldn't load, and why. A decoder lives for one browse: without this, every message with an
    // unknown id (or every message, with the registry down) would wait for its own registry request. The next browse
    // asks again, as the shared cache keeps no failures.
    private readonly ConcurrentDictionary<int, string> _failedSchemas = new();

    /// <summary>The schema for an id, loaded once and shared; a failure isn't kept in the shared cache.</summary>
    private RegisteredSchema GetSchema(ISchemaRegistryClient client, int schemaId)
    {
        var lazy = SchemaCache.GetOrAdd((client, schemaId), key => new Lazy<RegisteredSchema>(() => RegisteredSchema.Load(key.Item1, key.Item2)));
        try { return lazy.Value; }
        catch
        {
            // Remove only this failed entry, not one another thread has put in its place since.
            SchemaCache.TryRemove(new KeyValuePair<(ISchemaRegistryClient, int), Lazy<RegisteredSchema>>((client, schemaId), lazy));
            throw;
        }
    }

    private DecodedPayload? TryDecodeWithRegistry(int schemaId, ReadOnlySpan<byte> body)
    {
        if (_failedSchemas.TryGetValue(schemaId, out var reason))
            return new DecodedPayload(PayloadFormat.SchemaRegistry, $"<schema {schemaId}: {reason}> {ToHex(body)}", schemaId);

        RegisteredSchema schema;
        try { schema = GetSchema(registry!, schemaId); }
        catch (Exception ex)
        {
            _failedSchemas[schemaId] = ex.Message;
            return new DecodedPayload(PayloadFormat.SchemaRegistry, $"<schema {schemaId}: {ex.Message}> {ToHex(body)}", schemaId);
        }

        try
        {
            switch (schema.Type)
            {
                case SchemaType.Avro:
                    using (var ms = new MemoryStream(body.ToArray()))
                    {
                        var datum = schema.AvroReader!.Read(null!, new BoundedAvroDecoder(ms));
                        return new DecodedPayload(PayloadFormat.Avro, AvroJson.Write(datum, indented: false), schemaId);
                    }
                case SchemaType.Json:
                    return DecodePlain(body, PayloadFormat.JsonSchema, schemaId);
                case SchemaType.Protobuf:
                    return new DecodedPayload(PayloadFormat.Protobuf, schema.Protobuf!.ToJson(body), schemaId);
                default:
                    return null;
            }
        }
        catch (Exception ex)
        {
            return new DecodedPayload(PayloadFormat.SchemaRegistry, $"<schema {schemaId}: decode failed: {ex.Message}> {ToHex(body)}", schemaId);
        }
    }

    /// <summary>
    /// Encodes JSON for a registry schema in Confluent wire format (magic 0 + schema id + payload).
    /// Avro: JSON → Avro binary. JSON Schema: the JSON itself. Throws FormatException with a readable message.
    /// </summary>
    public byte[] EncodeForSchema(int schemaId, string json)
    {
        if (registry is null) throw new InvalidOperationException("No Schema Registry configured for this cluster.");
        var schema = GetSchema(registry, schemaId);
        byte[] payload = schema.Type switch
        {
            SchemaType.Avro => AvroEncoder.Encode(schema.AvroSchema!, json),
            SchemaType.Json => ValidJsonBytes(json),
            _ => throw new NotSupportedException($"Editing {schema.Type} values is not supported; re-send the original bytes instead."),
        };
        var framed = new byte[5 + payload.Length];
        BinaryPrimitives.WriteInt32BigEndian(framed.AsSpan(1, 4), schemaId);
        payload.CopyTo(framed, 5);
        return framed;
    }

    private static byte[] ValidJsonBytes(string json)
    {
        using var _ = JsonDocument.Parse(json); // throws JsonException with position on invalid JSON
        return Encoding.UTF8.GetBytes(json.Trim());
    }

    /// <summary>Avro schema for a registry id (cached), for re-encoding edited values.</summary>
    internal Avro.Schema? GetAvroSchema(int schemaId)
        => registry is null ? null : GetSchema(registry, schemaId).AvroSchema;

    internal static string ToHex(ReadOnlySpan<byte> bytes)
    {
        var slice = bytes.Length > 1024 ? bytes[..1024] : bytes;
        var hex = Convert.ToHexString(slice);
        return bytes.Length > slice.Length ? hex + $"… (+{bytes.Length - slice.Length} bytes)" : hex;
    }

    private sealed class RegisteredSchema
    {
        public SchemaType Type { get; private init; }
        public GenericDatumReader<object>? AvroReader { get; private init; }
        public Avro.Schema? AvroSchema { get; private init; }
        public ProtobufSchema? Protobuf { get; private init; }

        public static RegisteredSchema Load(ISchemaRegistryClient client, int id)
        {
            // Blocking is fine: called from the consume thread, once per schema id.
            var s = client.GetSchemaAsync(id).GetAwaiter().GetResult();
            switch (s.SchemaType)
            {
                case SchemaType.Avro:
                    var avro = Avro.Schema.Parse(s.SchemaString);
                    return new RegisteredSchema { Type = SchemaType.Avro, AvroSchema = avro, AvroReader = new GenericDatumReader<object>(avro, avro) };
                case SchemaType.Protobuf:
                    return new RegisteredSchema { Type = SchemaType.Protobuf, Protobuf = ProtobufSchema.Load(client, s) };
                default:
                    return new RegisteredSchema { Type = s.SchemaType };
            }
        }
    }
}

/// <summary>Writes Avro generic datums (GenericRecord, enums, fixed, arrays, maps, logical types) as JSON.</summary>
internal static class AvroJson
{
    public static string Write(object? datum, bool indented)
    {
        using var buffer = new MemoryStream();
        using (var w = new Utf8JsonWriter(buffer, new JsonWriterOptions { Indented = indented }))
            WriteValue(w, datum);
        return Encoding.UTF8.GetString(buffer.ToArray());
    }

    /// <summary>
    /// "12.30" with all of the scale's digits, whatever the system's culture: AvroDecimal's own ToString uses the current
    /// one, so a Czech system showed "12,30", which can't be edited and sent back.
    /// </summary>
    internal static string Decimal(Avro.AvroDecimal d)
    {
        var digits = System.Numerics.BigInteger.Abs(d.UnscaledValue).ToString(CultureInfo.InvariantCulture).PadLeft(d.Scale + 1, '0');
        var text = d.Scale > 0 ? digits.Insert(digits.Length - d.Scale, ".") : digits;
        return d.UnscaledValue.Sign < 0 ? "-" + text : text;
    }

    private static void WriteValue(Utf8JsonWriter w, object? v)
    {
        switch (v)
        {
            case null: w.WriteNullValue(); break;
            case GenericRecord r:
                w.WriteStartObject();
                foreach (var f in r.Schema.Fields)
                {
                    w.WritePropertyName(f.Name);
                    WriteValue(w, r.GetValue(f.Pos));
                }
                w.WriteEndObject();
                break;
            case GenericEnum e: w.WriteStringValue(e.Value); break;
            case GenericFixed fx: w.WriteStringValue(Convert.ToBase64String(fx.Value)); break;
            case string s: w.WriteStringValue(s); break;
            case bool b: w.WriteBooleanValue(b); break;
            case int i: w.WriteNumberValue(i); break;
            case long l: w.WriteNumberValue(l); break;
            // JSON has no NaN or infinity: write them as the strings System.Text.Json uses ("NaN", "Infinity", "-Infinity").
            case float fl when !float.IsFinite(fl): w.WriteStringValue(fl.ToString(CultureInfo.InvariantCulture)); break;
            case double d when !double.IsFinite(d): w.WriteStringValue(d.ToString(CultureInfo.InvariantCulture)); break;
            case float fl: w.WriteNumberValue(fl); break;
            case double d: w.WriteNumberValue(d); break;
            case byte[] bytes: w.WriteStringValue(Convert.ToBase64String(bytes)); break;
            case DateTime dt: w.WriteStringValue(dt.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture)); break;
            case Guid g: w.WriteStringValue(g); break;
            case Avro.AvroDecimal dec: w.WriteStringValue(Decimal(dec)); break;
            case IDictionary map:
                w.WriteStartObject();
                foreach (DictionaryEntry e in map)
                {
                    w.WritePropertyName(e.Key.ToString()!);
                    WriteValue(w, e.Value);
                }
                w.WriteEndObject();
                break;
            case IEnumerable list:
                w.WriteStartArray();
                foreach (var item in list) WriteValue(w, item);
                w.WriteEndArray();
                break;
            default: w.WriteStringValue(v.ToString()); break;
        }
    }
}

/// <summary>Creates decoders bound to a cluster's Schema Registry (if it has one).</summary>
public sealed class PayloadDecoderFactory(ISchemaRegistryClients registries) : IPayloadDecoderFactory
{
    private static readonly PayloadDecoder Plain = new();

    public IPayloadDecoder Create(ClusterConnection connection)
        => registries.For(connection) is { } registry ? new PayloadDecoder(registry) : Plain;
}
