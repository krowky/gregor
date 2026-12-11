using System.Buffers.Binary;
using System.Collections;
using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Avro.Generic;
using Avro.IO;
using Confluent.SchemaRegistry;

namespace Gregor.Core.Decoding;

/// <summary>
/// Best-effort decoding, in order:
/// Confluent wire format (magic 0 + 4-byte schema id) → Avro / JSON Schema via Schema Registry when configured;
/// otherwise JSON → UTF-8 text → hex.
/// Protobuf is recognised (schema id shown) but not decoded in v1: that needs the .proto descriptors.
/// </summary>
public sealed class PayloadDecoder(ISchemaRegistryClient? registry = null) : IPayloadDecoder
{
    private const int MaxDisplayBytes = 64 * 1024;
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);
    private static readonly JsonSerializerOptions Pretty = new() { WriteIndented = true };

    // Parsed schemas are immutable and shared across decoders/sessions.
    private static readonly ConcurrentDictionary<(ISchemaRegistryClient, int), Lazy<RegisteredSchema>> SchemaCache = new();

    public DecodedPayload Decode(ReadOnlySpan<byte> bytes)
    {
        if (bytes.IsEmpty) return new DecodedPayload(PayloadFormat.Empty, "");

        if (bytes.Length > 5 && bytes[0] == 0)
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
        try { text = StrictUtf8.GetString(bytes.Length > MaxDisplayBytes ? bytes[..MaxDisplayBytes] : bytes); }
        catch (DecoderFallbackException) { return new DecodedPayload(PayloadFormat.Binary, ToHex(bytes), schemaId); }

        var trimmed = text.AsSpan().TrimStart();
        if (trimmed.Length > 0 && (trimmed[0] == '{' || trimmed[0] == '['))
        {
            try
            {
                using var doc = JsonDocument.Parse(text);
                return new DecodedPayload(jsonFormat,
                    JsonSerializer.Serialize(doc.RootElement, Pretty), schemaId,
                    Compact: JsonSerializer.Serialize(doc.RootElement));
            }
            catch (JsonException) { /* fall through to text */ }
        }

        return new DecodedPayload(PayloadFormat.Text, text, schemaId);
    }

    private DecodedPayload? TryDecodeWithRegistry(int schemaId, ReadOnlySpan<byte> body)
    {
        RegisteredSchema schema;
        try
        {
            schema = SchemaCache.GetOrAdd((registry!, schemaId),
                key => new Lazy<RegisteredSchema>(() => RegisteredSchema.Load(key.Item1, key.Item2))).Value;
        }
        catch (Exception ex)
        {
            // Don't cache failures (registry may be temporarily unreachable).
            SchemaCache.TryRemove((registry!, schemaId), out _);
            return new DecodedPayload(PayloadFormat.SchemaRegistry, $"<schema {schemaId}: {ex.Message}> {ToHex(body)}", schemaId);
        }

        try
        {
            switch (schema.Type)
            {
                case SchemaType.Avro:
                    using (var ms = new MemoryStream(body.ToArray()))
                    {
                        var datum = schema.AvroReader!.Read(null!, new BinaryDecoder(ms));
                        var json = AvroJson.Write(datum, indented: true);
                        return new DecodedPayload(PayloadFormat.Avro, json, schemaId, Compact: AvroJson.Write(datum, indented: false));
                    }
                case SchemaType.Json:
                    return DecodePlain(body, PayloadFormat.JsonSchema, schemaId);
                case SchemaType.Protobuf:
                    return new DecodedPayload(PayloadFormat.Protobuf, $"<protobuf, schema {schemaId}> {ToHex(body)}", schemaId);
                default:
                    return null;
            }
        }
        catch (Exception ex)
        {
            return new DecodedPayload(PayloadFormat.SchemaRegistry, $"<schema {schemaId}: decode failed: {ex.Message}> {ToHex(body)}", schemaId);
        }
    }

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

        public static RegisteredSchema Load(ISchemaRegistryClient client, int id)
        {
            // Blocking is fine: called from the consume thread, once per schema id.
            var s = client.GetSchemaAsync(id).GetAwaiter().GetResult();
            if (s.SchemaType != SchemaType.Avro) return new RegisteredSchema { Type = s.SchemaType };

            var avro = Avro.Schema.Parse(s.SchemaString);
            return new RegisteredSchema { Type = SchemaType.Avro, AvroReader = new GenericDatumReader<object>(avro, avro) };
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
            case float fl: w.WriteNumberValue(fl); break;
            case double d: w.WriteNumberValue(d); break;
            case byte[] bytes: w.WriteStringValue(Convert.ToBase64String(bytes)); break;
            case DateTime dt: w.WriteStringValue(dt.ToUniversalTime().ToString("O")); break;
            case Guid g: w.WriteStringValue(g); break;
            case Avro.AvroDecimal dec: w.WriteStringValue(dec.ToString()); break;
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

/// <summary>One Schema Registry client per registry URL + credentials, shared across browse sessions.</summary>
public sealed class PayloadDecoderFactory : IPayloadDecoderFactory, IDisposable
{
    private readonly ConcurrentDictionary<(string Url, string? User), CachedSchemaRegistryClient> _clients = new();
    private static readonly PayloadDecoder Plain = new();

    public IPayloadDecoder Create(ClusterConnection connection)
    {
        if (string.IsNullOrWhiteSpace(connection.SchemaRegistryUrl)) return Plain;

        var client = _clients.GetOrAdd((connection.SchemaRegistryUrl!, connection.SchemaRegistryUsername), key =>
        {
            var config = new SchemaRegistryConfig { Url = key.Url, RequestTimeoutMs = 5000 };
            if (!string.IsNullOrEmpty(key.User))
            {
                config.BasicAuthCredentialsSource = AuthCredentialsSource.UserInfo;
                config.BasicAuthUserInfo = $"{key.User}:{connection.SchemaRegistryPassword}";
            }
            return new CachedSchemaRegistryClient(config);
        });
        return new PayloadDecoder(client);
    }

    public void Dispose()
    {
        foreach (var c in _clients.Values) c.Dispose();
    }
}
