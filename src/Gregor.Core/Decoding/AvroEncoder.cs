using System.Globalization;
using System.Text.Json;
using Avro;
using Avro.Generic;
using Avro.IO;

namespace Gregor.Core.Decoding;

/// <summary>
/// Turns the JSON Gregor shows for an Avro value back into Avro binary for the same schema.
/// Accepts the same shape the decoder writes: plain JSON values, unions as their plain value (not {"type": value}),
/// bytes/fixed as base64, enums as their symbol, timestamps as ISO-8601, decimals as strings.
/// </summary>
internal static class AvroEncoder
{
    public static byte[] Encode(Schema schema, string json)
    {
        using var doc = JsonDocument.Parse(json);
        var datum = ToDatum(schema, doc.RootElement, "value");
        using var ms = new MemoryStream();
        new GenericDatumWriter<object?>(schema).Write(datum, new BinaryEncoder(ms));
        return ms.ToArray();
    }

    private static object? ToDatum(Schema schema, JsonElement e, string path)
    {
        switch (schema)
        {
            case UnionSchema u: return Union(u, e, path);
            case RecordSchema r:
                Expect(e, JsonValueKind.Object, schema, path);
                var rec = new GenericRecord(r);
                foreach (var f in r.Fields)
                {
                    if (e.TryGetProperty(f.Name, out var v)) rec.Add(f.Name, ToDatum(f.Schema, v, $"{path}.{f.Name}"));
                    else if (AcceptsNull(f.Schema)) rec.Add(f.Name, null);
                    else throw new FormatException($"{path}.{f.Name} is required by the schema.");
                }
                var unknown = e.EnumerateObject().Select(p => p.Name).FirstOrDefault(n => r.Fields.All(f => f.Name != n));
                if (unknown is not null) throw new FormatException($"{path}.{unknown} is not in the schema.");
                return rec;
            case EnumSchema en:
                var symbol = e.ValueKind == JsonValueKind.String ? e.GetString() : null;
                if (symbol is null || !en.Symbols.Contains(symbol))
                    throw new FormatException($"{path} must be one of: {string.Join(", ", en.Symbols)}.");
                return new GenericEnum(en, symbol);
            case ArraySchema a:
                Expect(e, JsonValueKind.Array, schema, path);
                return e.EnumerateArray().Select((x, i) => ToDatum(a.ItemSchema, x, $"{path}[{i}]")).ToArray();
            case MapSchema m:
                Expect(e, JsonValueKind.Object, schema, path);
                return e.EnumerateObject().ToDictionary(p => p.Name, p => ToDatum(m.ValueSchema, p.Value, $"{path}.{p.Name}"));
            case FixedSchema fx:
                byte[]? fixedBytes = null;
                if (e.ValueKind == JsonValueKind.String)
                    try { fixedBytes = Convert.FromBase64String(e.GetString()!); } catch (FormatException) { }
                if (fixedBytes is null || fixedBytes.Length != fx.Size) throw new FormatException($"{path} must be {fx.Size} bytes (base64).");
                return new GenericFixed(fx, fixedBytes);
            case LogicalSchema l: return Logical(l, e, path);
            case PrimitiveSchema p: return Primitive(p, e, path);
            default: throw new FormatException($"{path}: unsupported schema type {schema.Tag}.");
        }
    }

    private static object? Primitive(PrimitiveSchema p, JsonElement e, string path)
    {
        try
        {
            return p.Tag switch
            {
                Schema.Type.Null => e.ValueKind == JsonValueKind.Null ? null : throw new FormatException(),
                Schema.Type.Boolean => e.GetBoolean(),
                Schema.Type.Int => e.GetInt32(),
                Schema.Type.Long => e.ValueKind == JsonValueKind.String ? long.Parse(e.GetString()!, CultureInfo.InvariantCulture) : e.GetInt64(),
                Schema.Type.Float => e.ValueKind == JsonValueKind.String ? (float)NonFinite(e.GetString()) : e.GetSingle(),
                Schema.Type.Double => e.ValueKind == JsonValueKind.String ? NonFinite(e.GetString()) : e.GetDouble(),
                Schema.Type.String => e.ValueKind == JsonValueKind.String ? e.GetString() : throw new FormatException(),
                Schema.Type.Bytes => Convert.FromBase64String(e.GetString() ?? ""),
                _ => throw new FormatException(),
            };
        }
        catch (Exception ex) when (ex is FormatException or InvalidOperationException)
        {
            throw new FormatException($"{path} must be {Describe(p)}.");
        }
    }

    /// <summary>NaN and the infinities, which the decoder writes as strings because JSON numbers can't hold them.</summary>
    private static double NonFinite(string? s) => s switch
    {
        "NaN" => double.NaN,
        "Infinity" => double.PositiveInfinity,
        "-Infinity" => double.NegativeInfinity,
        _ => throw new FormatException(),
    };

    private static object? Logical(LogicalSchema l, JsonElement e, string path)
    {
        object? value;
        try
        {
            value = l.LogicalTypeName switch
            {
                "timestamp-millis" or "timestamp-micros" or "local-timestamp-millis" or "local-timestamp-micros"
                    => e.ValueKind == JsonValueKind.Number
                        ? DateTimeOffset.FromUnixTimeMilliseconds(e.GetInt64()).UtcDateTime
                        : DateTime.Parse(e.GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal),
                "date" => DateTime.Parse(e.GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal).Date,
                "uuid" => Guid.Parse(e.GetString()!),
                "decimal" => decimal.Parse(e.ValueKind == JsonValueKind.String ? e.GetString()! : e.GetRawText(), CultureInfo.InvariantCulture),
                _ => ToDatum(l.BaseSchema, e, path),
            };
        }
        catch (Exception ex) when (ex is FormatException or InvalidOperationException or ArgumentNullException)
        {
            throw new FormatException($"{path} must be a valid {l.LogicalTypeName}.");
        }
        return value is decimal d ? Decimal(l, d, path) : value;
    }

    /// <summary>
    /// The value at the schema's scale (12.3 is 12.30 for scale 2). More decimal places, or more digits than the precision
    /// leaves before the point, are refused (the Avro library would write them anyway, and a strict reader then fails).
    /// </summary>
    private static AvroDecimal Decimal(LogicalSchema l, decimal value, string path)
    {
        var scale = int.Parse(l.GetProperty("scale") ?? "0", CultureInfo.InvariantCulture);
        var precision = l.GetProperty("precision") is { } p ? int.Parse(p, CultureInfo.InvariantCulture) : int.MaxValue;
        // .NET's decimal holds at most 28 decimal places.
        if (scale > 28) throw new FormatException($"{path} has a scale of {scale}; Gregor can edit decimals with a scale up to 28 only.");
        var rounded = Math.Round(value, scale);
        if (rounded != value) throw new FormatException($"{path} can have at most {scale} decimal places.");
        var whole = Math.Truncate(Math.Abs(rounded));
        if ((whole == 0 ? 0 : whole.ToString(CultureInfo.InvariantCulture).Length) > (long)precision - scale)
            throw new FormatException($"{path} can have at most {precision - scale} digits before the decimal point.");
        return new AvroDecimal(rounded + new decimal(0, 0, 0, false, (byte)scale)); // adding a zero of that scale sets the scale
    }

    // Unions are written as their plain value by the decoder, so pick the branch that fits the JSON.
    private static object? Union(UnionSchema u, JsonElement e, string path)
    {
        if (e.ValueKind == JsonValueKind.Null)
            return AcceptsNull(u) ? null : throw new FormatException($"{path} can't be null.");

        var candidates = u.Schemas.Where(s => s.Tag != Schema.Type.Null && Fits(s, e)).ToList();
        // Only one branch can take it (e.g. ["null", "Order"] and an object): its own error says what is wrong inside.
        if (candidates.Count == 1) return ToDatum(candidates[0], e, path);
        foreach (var branch in candidates)
        {
            try { return ToDatum(branch, e, path); }
            catch (FormatException) { /* try the next branch */ }
        }
        throw new FormatException($"{path} doesn't match any of: {string.Join(", ", u.Schemas.Select(Describe))}.");
    }

    private static bool Fits(Schema s, JsonElement e) => (s, e.ValueKind) switch
    {
        (LogicalSchema, _) => true,
        (RecordSchema or MapSchema, JsonValueKind.Object) => true,
        (ArraySchema, JsonValueKind.Array) => true,
        (EnumSchema or FixedSchema, JsonValueKind.String) => true,
        (PrimitiveSchema { Tag: Schema.Type.String or Schema.Type.Bytes }, JsonValueKind.String) => true,
        (PrimitiveSchema { Tag: Schema.Type.Long }, JsonValueKind.String) => true,
        (PrimitiveSchema { Tag: Schema.Type.Int }, JsonValueKind.Number) => e.TryGetInt32(out _),
        (PrimitiveSchema { Tag: Schema.Type.Long or Schema.Type.Float or Schema.Type.Double }, JsonValueKind.Number) => true,
        (PrimitiveSchema { Tag: Schema.Type.Float or Schema.Type.Double }, JsonValueKind.String) => e.GetString() is "NaN" or "Infinity" or "-Infinity",
        (PrimitiveSchema { Tag: Schema.Type.Boolean }, JsonValueKind.True or JsonValueKind.False) => true,
        _ => false,
    };

    private static bool AcceptsNull(Schema s) => s.Tag == Schema.Type.Null || s is UnionSchema u && u.Schemas.Any(x => x.Tag == Schema.Type.Null);

    private static void Expect(JsonElement e, JsonValueKind kind, Schema s, string path)
    {
        if (e.ValueKind != kind) throw new FormatException($"{path} must be {Describe(s)}.");
    }

    private static string Describe(Schema s) => s switch
    {
        RecordSchema r => $"an object ({r.Name})",
        ArraySchema => "an array",
        MapSchema => "an object (map)",
        EnumSchema en => $"one of {string.Join("/", en.Symbols)}",
        LogicalSchema l => l.LogicalTypeName,
        _ => s.Tag.ToString().ToLowerInvariant(),
    };
}
