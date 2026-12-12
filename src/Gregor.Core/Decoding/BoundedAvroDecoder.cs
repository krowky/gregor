using System.Runtime.CompilerServices;
using Avro.IO;

namespace Gregor.Core.Decoding;

/// <summary>
/// Avro's <see cref="BinaryDecoder"/> trusts the lengths and block counts in the payload and allocates for them up front,
/// so a 17-byte message claiming a 100-million-item array allocates hundreds of MB before failing. Payloads come from
/// topics we don't control, so this wrapper refuses any length or count larger than the bytes left in the message.
/// <para>
/// It also stops deep nesting: a recursive schema (a record holding a union, array or map of itself) lets a ~1 MB
/// payload nest tens of thousands of levels, and the Avro reader recurses once per level until the process dies with
/// an uncatchable stack overflow. Every level reads through a union, array or map, so those check the stack first.
/// </para>
/// </summary>
/// <remarks>
/// Every item takes at least one byte except null-typed ones (and empty records), so an array or map of those with
/// more items than bytes left is refused too, as is a message whose arrays and maps hold more items in all than it has
/// bytes: a corner case, and it is shown as hex instead of being decoded.
/// </remarks>
internal sealed class BoundedAvroDecoder(MemoryStream stream) : Decoder
{
    private readonly BinaryDecoder _inner = new(stream);

    private long Remaining => stream.Length - stream.Position;

    // Items of every array and map block together. Checking each block alone isn't enough: items that take no bytes let
    // every 2-byte block header claim as many items again, so a 1 MB message could describe ~10^11 of them.
    private long _itemsLeft = stream.Length;

    private long Checked(long count, string what)
    {
        // Block counts may be negative (followed by the block size in bytes); the magnitude is the item count.
        if (count == long.MinValue || Math.Abs(count) > Remaining)
            throw new InvalidDataException($"{what} {count} is larger than the {Remaining} bytes left in the message");
        if (Math.Abs(count) > _itemsLeft)
            throw new InvalidDataException($"{what} {count}: the message holds more array and map items than it has bytes");
        _itemsLeft -= Math.Abs(count);
        return count;
    }

    private static void CheckStack()
    {
        if (!RuntimeHelpers.TryEnsureSufficientExecutionStack())
            throw new InvalidDataException("Values nested too deeply to decode");
    }

    /// <summary>Reads the length prefix ahead, checks it, then rewinds so the inner decoder reads it again.</summary>
    private void CheckLengthPrefix(string what)
    {
        var start = stream.Position;
        var length = _inner.ReadLong();
        if (length < 0 || length > Remaining)
            throw new InvalidDataException($"{what} length {length} is larger than the {Remaining} bytes left in the message");
        stream.Position = start;
    }

    public byte[] ReadBytes() { CheckLengthPrefix("Bytes"); return _inner.ReadBytes(); }
    public string ReadString() { CheckLengthPrefix("String"); return _inner.ReadString(); }
    public long ReadArrayStart() { CheckStack(); return Checked(_inner.ReadArrayStart(), "Array block count"); }
    public long ReadArrayNext() => Checked(_inner.ReadArrayNext(), "Array block count");
    public long ReadMapStart() { CheckStack(); return Checked(_inner.ReadMapStart(), "Map block count"); }
    public long ReadMapNext() => Checked(_inner.ReadMapNext(), "Map block count");

    public void ReadNull() => _inner.ReadNull();
    public bool ReadBoolean() => _inner.ReadBoolean();
    public int ReadInt() => _inner.ReadInt();
    public long ReadLong() => _inner.ReadLong();
    public float ReadFloat() => _inner.ReadFloat();
    public double ReadDouble() => _inner.ReadDouble();
    public int ReadEnum() => _inner.ReadEnum();
    public int ReadUnionIndex() { CheckStack(); return _inner.ReadUnionIndex(); }
    public void ReadFixed(byte[] buffer) => _inner.ReadFixed(buffer);
    public void ReadFixed(byte[] buffer, int start, int length) => _inner.ReadFixed(buffer, start, length);

    public void SkipNull() => _inner.SkipNull();
    public void SkipBoolean() => _inner.SkipBoolean();
    public void SkipInt() => _inner.SkipInt();
    public void SkipLong() => _inner.SkipLong();
    public void SkipFloat() => _inner.SkipFloat();
    public void SkipDouble() => _inner.SkipDouble();
    public void SkipBytes() { CheckLengthPrefix("Bytes"); _inner.SkipBytes(); }
    public void SkipString() { CheckLengthPrefix("String"); _inner.SkipString(); }
    public void SkipEnum() => _inner.SkipEnum();
    public void SkipUnionIndex() => _inner.SkipUnionIndex();
    public void SkipFixed(int length) => _inner.SkipFixed(length);
}
