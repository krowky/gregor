using System.Buffers.Binary;
using Confluent.SchemaRegistry;
using NSubstitute;

namespace Gregor.Core.Tests;

internal static class TestSupport
{
    /// <summary>
    /// A Schema Registry that knows only the given schemas. PayloadDecoder caches parsed schemas per client instance,
    /// so every call returns a fresh client and tests never see each other's schemas.
    /// </summary>
    public static ISchemaRegistryClient Registry(params (int Id, string Text, SchemaType Type)[] schemas)
    {
        var client = Substitute.For<ISchemaRegistryClient>();
        foreach (var (id, text, type) in schemas)
            client.GetSchemaAsync(id, Arg.Any<string>()).Returns(new Schema(text, type));
        return client;
    }

    /// <summary>Confluent wire format: magic byte 0, big-endian schema id, then the body.</summary>
    public static byte[] Frame(int schemaId, ReadOnlySpan<byte> body)
    {
        var framed = new byte[5 + body.Length];
        BinaryPrimitives.WriteInt32BigEndian(framed.AsSpan(1, 4), schemaId);
        body.CopyTo(framed.AsSpan(5));
        return framed;
    }

    /// <summary>
    /// Strings across all of Unicode: 1-, 2-, 3- and 4-byte UTF-8 characters, and optionally the odd lone surrogate
    /// (which UTF-8 can't carry: encoding turns it into U+FFFD).
    /// (CsCheck's Gen.Char is ASCII only, which never exercises multi-byte handling.)
    /// </summary>
    public static Gen<string> Unicode(int min, int max, bool loneSurrogates = true) => Gen.Frequency(
            (4, Gen.Char['\u0020', '\u007E'].Select(c => c.ToString())),
            (1, Gen.Char['\u0000', '\u001F'].Select(c => c.ToString())),
            (2, Gen.Char['\u0080', '\u07FF'].Select(c => c.ToString())),
            (2, Gen.Char['\u0800', '\uD7FF'].Select(c => c.ToString())),
            (2, Gen.Int[0x10000, 0x10FFFF].Select(char.ConvertFromUtf32)),
            (loneSurrogates ? 1 : 0, Gen.Char['\uD800', '\uDFFF'].Select(c => c.ToString())))
        .Array[min, max].Select(string.Concat);

    /// <summary>Bytes allocated on this thread while running <paramref name="action"/>.</summary>
    public static long Allocated(Action action)
    {
        var before = GC.GetAllocatedBytesForCurrentThread();
        action();
        return GC.GetAllocatedBytesForCurrentThread() - before;
    }
}

/// <summary>Minimal Protobuf wire-format writer, so tests can build valid (and deliberately broken) payloads.</summary>
internal sealed class ProtoWriter
{
    private readonly List<byte> _bytes = [];

    public byte[] ToArray() => [.. _bytes];

    public ProtoWriter Varint(ulong v)
    {
        while (v >= 0x80) { _bytes.Add((byte)(v | 0x80)); v >>= 7; }
        _bytes.Add((byte)v);
        return this;
    }

    public ProtoWriter Tag(int field, int wireType) => Varint((ulong)((field << 3) | wireType));
    public ProtoWriter Int64(int field, long v) => Tag(field, 0).Varint((ulong)v);
    public ProtoWriter Bytes(int field, ReadOnlySpan<byte> v) { Tag(field, 2).Varint((ulong)v.Length); _bytes.AddRange(v); return this; }
    public ProtoWriter String(int field, string v) => Bytes(field, System.Text.Encoding.UTF8.GetBytes(v));

    public ProtoWriter PackedSInt32(int field, IEnumerable<int> values)
    {
        var inner = new ProtoWriter();
        foreach (var v in values) inner.Varint(ZigZag(v));
        return Bytes(field, inner.ToArray());
    }

    public ProtoWriter Fixed32(int field, uint v)
    {
        Tag(field, 5);
        Span<byte> b = stackalloc byte[4];
        System.Buffers.Binary.BinaryPrimitives.WriteUInt32LittleEndian(b, v);
        _bytes.AddRange(b);
        return this;
    }

    public ProtoWriter Fixed64(int field, ulong v)
    {
        Tag(field, 1);
        Span<byte> b = stackalloc byte[8];
        System.Buffers.Binary.BinaryPrimitives.WriteUInt64LittleEndian(b, v);
        _bytes.AddRange(b);
        return this;
    }

    public ProtoWriter PackedVarints(int field, IEnumerable<ulong> values)
    {
        var inner = new ProtoWriter();
        foreach (var v in values) inner.Varint(v);
        return Bytes(field, inner.ToArray());
    }

    public static ulong ZigZag(long v) => (ulong)((v << 1) ^ (v >> 63));
}
