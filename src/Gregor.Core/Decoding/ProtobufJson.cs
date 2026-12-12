using System.Buffers.Binary;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Confluent.SchemaRegistry;
using Google.Protobuf.Reflection;
using ProtoBuf.Reflection;

namespace Gregor.Core.Decoding;

/// <summary>
/// A parsed Protobuf schema from Schema Registry (the .proto text plus its references), able to turn
/// Confluent-framed Protobuf payloads into JSON without any generated classes.
/// Field names are the .proto names (not lowerCamel), so filters read like the schema: value.customer_id.
/// </summary>
internal sealed class ProtobufSchema
{
    private readonly FileDescriptorProto _root;
    private readonly Dictionary<string, DescriptorProto> _messages = new(StringComparer.Ordinal);
    private readonly Dictionary<string, EnumDescriptorProto> _enums = new(StringComparer.Ordinal);

    /// <summary>
    /// Deepest message nesting decoded. Without a limit, a small payload for a self-referencing message type
    /// (message Node { Node child = 1; }) recurses until the process dies with an uncatchable stack overflow.
    /// The JSON written for nested messages is itself limited to 64 levels, so legitimate data never gets near this.
    /// </summary>
    internal const int MaxNesting = 64;

    private ProtobufSchema(FileDescriptorProto root, IEnumerable<FileDescriptorProto> files)
    {
        _root = root;
        foreach (var f in files)
        {
            var prefix = string.IsNullOrEmpty(f.Package) ? "" : "." + f.Package;
            foreach (var m in f.MessageTypes) Register(prefix, m);
            foreach (var e in f.EnumTypes) _enums[$"{prefix}.{e.Name}"] = e;
        }
    }

    private void Register(string prefix, DescriptorProto m)
    {
        var name = $"{prefix}.{m.Name}";
        _messages[name] = m;
        foreach (var n in m.NestedTypes) Register(name, n);
        foreach (var e in m.EnumTypes) _enums[$"{name}.{e.Name}"] = e;
    }

    /// <summary>Loads the schema and, recursively, any schemas it references (imports registered as other subjects).</summary>
    public static ProtobufSchema Load(ISchemaRegistryClient client, Schema schema)
    {
        var sources = new Dictionary<string, string>(StringComparer.Ordinal);
        void AddReferences(Schema s)
        {
            foreach (var r in s.References ?? [])
            {
                if (sources.ContainsKey(r.Name)) continue;
                var referenced = client.GetRegisteredSchemaAsync(r.Subject, r.Version).GetAwaiter().GetResult();
                sources[r.Name] = Normalize(referenced.SchemaString);
                AddReferences(referenced);
            }
        }
        AddReferences(schema);
        return Parse(schema.SchemaString, sources);
    }

    /// <summary>Parses .proto text; <paramref name="imports"/> maps import paths to already-normalized .proto text.</summary>
    internal static ProtobufSchema Parse(string proto, Dictionary<string, string>? imports = null)
    {
        var sources = imports is null ? new Dictionary<string, string>(StringComparer.Ordinal) : new(imports, StringComparer.Ordinal);
        const string rootName = "__gregor_root.proto";
        sources[rootName] = Normalize(proto);

        var set = new FileDescriptorSet { FileSystem = new InMemoryFileSystem(sources) };
        set.AddImportPath("");
        set.Add(rootName, includeInOutput: true, new StringReader(sources[rootName]));
        set.Process();
        var errors = set.GetErrors().Where(e => e.IsError).ToList();
        if (errors.Count > 0) throw new InvalidOperationException($"Can't parse .proto: {errors[0].Message}");

        return new ProtobufSchema(set.Files.Single(f => f.Name == rootName), set.Files);
    }

    // Schema Registry renders map fields as an explicit nested *Entry message with `option map_entry = true;`,
    // which the parser rejects. Drop the option; map entries are recognised by shape instead (see IsMapEntry).
    private static string Normalize(string proto)
        => System.Text.RegularExpressions.Regex.Replace(proto, @"option\s+map_entry\s*=\s*true\s*;", "");

    private static bool IsMapEntry(DescriptorProto m)
        => m.Options?.MapEntry == true
        || (m.Name.EndsWith("Entry", StringComparison.Ordinal) && m.Fields.Count == 2
            && m.Fields.Any(f => f.Number == 1 && f.Name == "key") && m.Fields.Any(f => f.Number == 2 && f.Name == "value"));

    /// <summary>Body = everything after magic byte + schema id: message-index array, then the message bytes.</summary>
    public string ToJson(ReadOnlySpan<byte> body)
    {
        var pos = 0;
        var indexes = ReadMessageIndexes(body, ref pos);
        var type = ResolveIndexes(indexes);

        using var buffer = new MemoryStream();
        using (var w = new Utf8JsonWriter(buffer))
            WriteMessage(w, type, body[pos..], depth: 1);
        return Encoding.UTF8.GetString(buffer.ToArray());
    }

    // Confluent wire format: zigzag varint count, then that many zigzag varint indexes. A single 0 means [0].
    private static List<int> ReadMessageIndexes(ReadOnlySpan<byte> data, ref int pos)
    {
        var count = ZigZag(ReadVarint(data, ref pos));
        if (count == 0) return [0];
        // Every index takes at least one byte, so a count larger than what is left is corrupt
        // (trusting it would allocate gigabytes for an 11-byte payload).
        if (count < 0 || count > data.Length - pos) throw new InvalidDataException($"Invalid message index count {count}");
        var list = new List<int>((int)count);
        for (var i = 0; i < count; i++) list.Add((int)ZigZag(ReadVarint(data, ref pos)));
        return list;
    }

    private DescriptorProto ResolveIndexes(List<int> indexes)
    {
        var current = _root.MessageTypes[indexes[0]];
        foreach (var i in indexes.Skip(1)) current = current.NestedTypes[i];
        return current;
    }

    private void WriteMessage(Utf8JsonWriter w, DescriptorProto type, ReadOnlySpan<byte> data, int depth)
    {
        if (depth > MaxNesting) throw new InvalidDataException($"Messages nested deeper than {MaxNesting} levels");
        // Collect values per field first: repeated fields may be spread out or packed.
        var values = new Dictionary<int, List<object?>>();
        var pos = 0;
        while (pos < data.Length)
        {
            var tag = ReadVarint(data, ref pos);
            var number = (int)(tag >> 3);
            var wireType = (int)(tag & 7);
            var field = type.Fields.FirstOrDefault(f => f.Number == number);
            if (!values.TryGetValue(number, out var list)) values[number] = list = [];

            switch (wireType)
            {
                case 0: list.Add(Scalar(field, ReadVarint(data, ref pos))); break;
                case 1: list.Add(Fixed64(field, BinaryPrimitives.ReadUInt64LittleEndian(data.Slice(pos, 8)))); pos += 8; break;
                case 5: list.Add(Fixed32(field, BinaryPrimitives.ReadUInt32LittleEndian(data.Slice(pos, 4)))); pos += 4; break;
                case 2:
                    var len = ReadVarint(data, ref pos);
                    if (len > (ulong)(data.Length - pos)) throw new InvalidDataException($"Field {number} length {len} runs past the end of the message");
                    var chunk = data.Slice(pos, (int)len).ToArray();
                    pos += (int)len;
                    list.AddRange(LengthDelimited(field, chunk, depth));
                    break;
                default: throw new InvalidDataException($"Unsupported wire type {wireType} (field {number})");
            }
        }

        w.WriteStartObject();
        foreach (var (number, list) in values.OrderBy(v => v.Key))
        {
            var field = type.Fields.FirstOrDefault(f => f.Number == number);
            w.WritePropertyName(field?.Name ?? $"#{number}");
            if (field is not null && IsMap(field))
            {
                w.WriteStartObject();
                // A key can repeat on the wire; as for any map, the last value wins (and JSON can't hold a key twice).
                var entries = new Dictionary<string, object?>();
                foreach (var entry in list.OfType<KeyValuePair<string, object?>>()) entries[entry.Key] = entry.Value;
                foreach (var entry in entries)
                {
                    w.WritePropertyName(entry.Key);
                    WriteValue(w, entry.Value);
                }
                w.WriteEndObject();
            }
            else if (field is null || field.label == FieldDescriptorProto.Label.LabelRepeated)
            {
                w.WriteStartArray();
                foreach (var v in list) WriteValue(w, v);
                w.WriteEndArray();
            }
            else WriteValue(w, list[^1]); // last one wins for singular fields
        }
        w.WriteEndObject();
    }

    private IEnumerable<object?> LengthDelimited(FieldDescriptorProto? field, byte[] chunk, int depth)
    {
        switch (field?.type)
        {
            case null: return [Convert.ToBase64String(chunk)];
            case FieldDescriptorProto.Type.TypeString: return [Encoding.UTF8.GetString(chunk)];
            case FieldDescriptorProto.Type.TypeBytes: return [Convert.ToBase64String(chunk)];
            case FieldDescriptorProto.Type.TypeMessage:
                var nested = _messages[field.TypeName];
                if (IsMapEntry(nested)) return [MapEntry(nested, chunk, depth + 1)];
                if (field.TypeName == ".google.protobuf.Timestamp") return [Timestamp(nested, chunk, depth + 1)];
                return [new RawJson(MessageJson(nested, chunk, depth + 1))];
            default:
                // Packed repeated scalars.
                var items = new List<object?>();
                var pos = 0;
                var span = chunk.AsSpan();
                while (pos < span.Length)
                {
                    switch (field.type)
                    {
                        case FieldDescriptorProto.Type.TypeDouble or FieldDescriptorProto.Type.TypeFixed64 or FieldDescriptorProto.Type.TypeSfixed64:
                            items.Add(Fixed64(field, BinaryPrimitives.ReadUInt64LittleEndian(span.Slice(pos, 8)))); pos += 8; break;
                        case FieldDescriptorProto.Type.TypeFloat or FieldDescriptorProto.Type.TypeFixed32 or FieldDescriptorProto.Type.TypeSfixed32:
                            items.Add(Fixed32(field, BinaryPrimitives.ReadUInt32LittleEndian(span.Slice(pos, 4)))); pos += 4; break;
                        default:
                            items.Add(Scalar(field, ReadVarint(span, ref pos))); break;
                    }
                }
                return items;
        }
    }

    private string MessageJson(DescriptorProto type, byte[] data, int depth)
    {
        using var buffer = new MemoryStream();
        using (var w = new Utf8JsonWriter(buffer)) WriteMessage(w, type, data, depth);
        return Encoding.UTF8.GetString(buffer.ToArray());
    }

    private KeyValuePair<string, object?> MapEntry(DescriptorProto entry, byte[] data, int depth)
    {
        using var doc = JsonDocument.Parse(MessageJson(entry, data, depth));
        // As in proto3 JSON: a bool key is "true"/"false" (JsonElement.ToString would give "True"), and a key left
        // off the wire is its type's default.
        var key = doc.RootElement.TryGetProperty("key", out var k)
            ? k.ValueKind switch { JsonValueKind.True => "true", JsonValueKind.False => "false", _ => k.ToString() }
            : entry.Fields.FirstOrDefault(f => f.Number == 1)?.type switch
            {
                FieldDescriptorProto.Type.TypeString => "",
                FieldDescriptorProto.Type.TypeBool => "false",
                _ => "0",
            };
        object? value = doc.RootElement.TryGetProperty("value", out var v) ? new RawJson(v.GetRawText())
            : DefaultValue(entry.Fields.FirstOrDefault(f => f.Number == 2));
        return new(key, value);
    }

    /// <summary>What proto3 JSON shows for a value left off the wire: its type's default.</summary>
    private object? DefaultValue(FieldDescriptorProto? field) => field?.type switch
    {
        null => null,
        FieldDescriptorProto.Type.TypeString or FieldDescriptorProto.Type.TypeBytes => "",
        FieldDescriptorProto.Type.TypeBool => false,
        FieldDescriptorProto.Type.TypeEnum => EnumName(field.TypeName, 0),
        FieldDescriptorProto.Type.TypeMessage or FieldDescriptorProto.Type.TypeGroup => new RawJson("{}"),
        _ => 0L,
    };

    private string Timestamp(DescriptorProto type, byte[] data, int depth)
    {
        using var doc = JsonDocument.Parse(MessageJson(type, data, depth));
        var seconds = doc.RootElement.TryGetProperty("seconds", out var s) ? s.GetInt64() : 0;
        var nanos = doc.RootElement.TryGetProperty("nanos", out var n) ? n.GetInt32() : 0;
        return DateTimeOffset.FromUnixTimeSeconds(seconds).AddTicks(nanos / 100).ToString("yyyy-MM-ddTHH:mm:ss.fffZ", CultureInfo.InvariantCulture);
    }

    private object? Scalar(FieldDescriptorProto? field, ulong raw) => field?.type switch
    {
        FieldDescriptorProto.Type.TypeBool => raw != 0,
        FieldDescriptorProto.Type.TypeInt32 => (long)(int)raw,
        FieldDescriptorProto.Type.TypeInt64 => (long)raw,
        FieldDescriptorProto.Type.TypeUint32 => (long)(uint)raw,
        FieldDescriptorProto.Type.TypeUint64 => raw,
        FieldDescriptorProto.Type.TypeSint32 or FieldDescriptorProto.Type.TypeSint64 => ZigZag(raw),
        FieldDescriptorProto.Type.TypeEnum => EnumName(field.TypeName, (int)raw),
        _ => (long)raw,
    };

    // Each arm is boxed on its own: unboxed, the switch's type would be double and 64-bit integers would lose precision.
    private static object Fixed64(FieldDescriptorProto? field, ulong raw) => field?.type switch
    {
        FieldDescriptorProto.Type.TypeDouble => (object)BitConverter.UInt64BitsToDouble(raw),
        FieldDescriptorProto.Type.TypeSfixed64 => (object)(long)raw,
        _ => (object)raw,
    };

    private static object Fixed32(FieldDescriptorProto? field, uint raw) => field?.type switch
    {
        FieldDescriptorProto.Type.TypeFloat => (object)(double)BitConverter.UInt32BitsToSingle(raw),
        FieldDescriptorProto.Type.TypeSfixed32 => (object)(long)(int)raw,
        _ => (object)(long)raw,
    };

    private object EnumName(string typeName, int value)
        => _enums.TryGetValue(typeName, out var e) && e.Values.FirstOrDefault(v => v.Number == value) is { } named ? named.Name : value;

    private bool IsMap(FieldDescriptorProto f)
        => f.type == FieldDescriptorProto.Type.TypeMessage && f.label == FieldDescriptorProto.Label.LabelRepeated
           && _messages.TryGetValue(f.TypeName, out var m) && IsMapEntry(m);

    private static void WriteValue(Utf8JsonWriter w, object? v)
    {
        switch (v)
        {
            case null: w.WriteNullValue(); break;
            case RawJson raw: w.WriteRawValue(raw.Json); break;
            case string s: w.WriteStringValue(s); break;
            case bool b: w.WriteBooleanValue(b); break;
            case double d when double.IsFinite(d): w.WriteNumberValue(d); break;
            case double d: w.WriteStringValue(double.IsNaN(d) ? "NaN" : d > 0 ? "Infinity" : "-Infinity"); break; // as in proto3 JSON
            // JSON numbers lose precision above 2^53; write those as strings (as proto3 JSON does for 64-bit ints).
            // Range check, not Math.Abs: Math.Abs(long.MinValue) throws.
            case long l when l is >= -(1L << 53) and <= 1L << 53: w.WriteNumberValue(l); break;
            case long l: w.WriteStringValue(l.ToString(CultureInfo.InvariantCulture)); break;
            case ulong u when u <= (1UL << 53): w.WriteNumberValue(u); break;
            case ulong u: w.WriteStringValue(u.ToString(CultureInfo.InvariantCulture)); break;
            case int i: w.WriteNumberValue(i); break;
            default: w.WriteStringValue(v.ToString()); break;
        }
    }

    private static ulong ReadVarint(ReadOnlySpan<byte> data, ref int pos)
    {
        ulong result = 0;
        for (var shift = 0; shift < 64; shift += 7)
        {
            if (pos >= data.Length) throw new InvalidDataException("Truncated varint");
            var b = data[pos++];
            result |= (ulong)(b & 0x7F) << shift;
            if ((b & 0x80) == 0) return result;
        }
        throw new InvalidDataException("Malformed varint");
    }

    private static long ZigZag(ulong n) => (long)(n >> 1) ^ -(long)(n & 1);

    private sealed record RawJson(string Json);

    private sealed class InMemoryFileSystem(Dictionary<string, string> files) : IFileSystem
    {
        public bool Exists(string path) => files.ContainsKey(path);
        public TextReader? OpenText(string path) => files.TryGetValue(path, out var text) ? new StringReader(text) : null;
    }
}
