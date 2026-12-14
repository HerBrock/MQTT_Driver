namespace MqttDriver.Internal.Sparkplug;

/// <summary>
/// A minimal reader of the Protocol Buffers wire format, enough for Sparkplug B payloads.
/// Every length is checked against the buffer, so a malformed or hostile payload ends in
/// <see cref="FormatException"/>, never in reading outside the message.
/// </summary>
internal ref struct ProtobufReader(ReadOnlySpan<byte> data)
{
    public const int WireVarint = 0;
    public const int WireFixed64 = 1;
    public const int WireLengthDelimited = 2;
    public const int WireFixed32 = 5;

    private readonly ReadOnlySpan<byte> _data = data;
    private int _position;

    public bool End => _position >= _data.Length;

    /// <summary>Reads the next field key. Returns false at the end of the message.</summary>
    public bool TryReadTag(out int field, out int wireType)
    {
        field = 0;
        wireType = 0;
        if (End)
            return false;
        var key = ReadVarint();
        field = (int)(key >> 3);
        wireType = (int)(key & 7);
        if (field <= 0 || key >> 3 > int.MaxValue)
            throw new FormatException("Invalid field number.");
        return true;
    }

    public ulong ReadVarint()
    {
        ulong result = 0;
        for (var shift = 0; shift < 64; shift += 7)
        {
            if (_position >= _data.Length)
                throw new FormatException("Truncated varint.");
            var b = _data[_position++];
            result |= (ulong)(b & 0x7F) << shift;
            if ((b & 0x80) == 0)
                return result;
        }
        throw new FormatException("Varint longer than 10 bytes.");
    }

    public uint ReadFixed32()
    {
        var bytes = Take(4);
        return System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(bytes);
    }

    public ulong ReadFixed64()
    {
        var bytes = Take(8);
        return System.Buffers.Binary.BinaryPrimitives.ReadUInt64LittleEndian(bytes);
    }

    public ReadOnlySpan<byte> ReadBytes()
    {
        var length = ReadVarint();
        if (length > (ulong)(_data.Length - _position))
            throw new FormatException("Length goes beyond the end of the message.");
        return Take((int)length);
    }

    public string ReadString() => System.Text.Encoding.UTF8.GetString(ReadBytes());

    public float ReadFloat() => BitConverter.Int32BitsToSingle((int)ReadFixed32());

    public double ReadDouble() => BitConverter.Int64BitsToDouble((long)ReadFixed64());

    /// <summary>Skips a field this reader does not use (unknown fields and extensions are allowed by protobuf).</summary>
    public void Skip(int wireType)
    {
        switch (wireType)
        {
            case WireVarint: ReadVarint(); break;
            case WireFixed64: Take(8); break;
            case WireLengthDelimited: ReadBytes(); break;
            case WireFixed32: Take(4); break;
            default: throw new FormatException($"Unsupported wire type {wireType}.");
        }
    }

    /// <summary>Throws if the wire type is not the one the schema says.</summary>
    public static void Expect(int wireType, int expected)
    {
        if (wireType != expected)
            throw new FormatException($"Unexpected wire type {wireType} (expected {expected}).");
    }

    private ReadOnlySpan<byte> Take(int count)
    {
        if (count > _data.Length - _position)
            throw new FormatException("Truncated message.");
        var slice = _data.Slice(_position, count);
        _position += count;
        return slice;
    }
}
