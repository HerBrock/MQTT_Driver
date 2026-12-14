using System.Buffers.Binary;
using System.Text;

namespace MqttDriver.Internal.Sparkplug;

/// <summary>Sparkplug B data types (the <c>datatype</c> field of a metric), as numbered by the specification.</summary>
internal enum SparkplugDataType : uint
{
    Unknown = 0,
    Int8 = 1, Int16 = 2, Int32 = 3, Int64 = 4,
    UInt8 = 5, UInt16 = 6, UInt32 = 7, UInt64 = 8,
    Float = 9, Double = 10, Boolean = 11, String = 12, DateTime = 13, Text = 14, UUID = 15,
    DataSet = 16, Bytes = 17, File = 18, Template = 19, PropertySet = 20, PropertySetList = 21,
    Int8Array = 22, Int16Array = 23, Int32Array = 24, Int64Array = 25,
    UInt8Array = 26, UInt16Array = 27, UInt32Array = 28, UInt64Array = 29,
    FloatArray = 30, DoubleArray = 31, BooleanArray = 32, StringArray = 33, DateTimeArray = 34
}

/// <summary>A decoded Sparkplug B payload: the message's timestamp and sequence number, and its metrics.</summary>
internal sealed record SparkplugPayload(ulong? Timestamp, ulong? Seq, IReadOnlyList<SparkplugMetric> Metrics);

/// <summary>
/// One metric. <see cref="Value"/> is already a .NET value for its data type: long (signed and unsigned integers up to
/// 32 bits and Int64), ulong (UInt64), float, double, bool, string, DateTime (UTC), byte[], an array
/// (long[], ulong[], float[], double[], bool[], string[], DateTime[]), <see cref="SparkplugDataSet"/> or
/// <see cref="SparkplugTemplate"/>. Null when the metric is null or carries no value.
/// </summary>
internal sealed record SparkplugMetric(
    string? Name, ulong? Alias, ulong? Timestamp, SparkplugDataType DataType,
    bool IsHistorical, bool IsTransient, bool IsNull, object? Value);

internal sealed record SparkplugDataSet(IReadOnlyList<string> Columns, IReadOnlyList<SparkplugDataType> Types, IReadOnlyList<IReadOnlyList<object?>> Rows);

internal sealed record SparkplugTemplate(string? TemplateRef, bool IsDefinition, IReadOnlyList<SparkplugMetric> Metrics);

/// <summary>
/// Decodes Sparkplug B payloads (Protocol Buffers) written from the field numbers of the Sparkplug 3.0
/// specification. Unknown fields and extensions are skipped. Property sets and metadata are not needed
/// to read values and are skipped too.
/// </summary>
internal static class SparkplugDecoder
{
    /// <summary>Templates may contain templates: deeper nesting than this is refused.</summary>
    private const int MaxDepth = 8;

    /// <exception cref="FormatException">The payload is not a valid Sparkplug B payload.</exception>
    public static SparkplugPayload Decode(ReadOnlySpan<byte> data)
    {
        ulong? timestamp = null, seq = null;
        var metrics = new List<SparkplugMetric>();
        var reader = new ProtobufReader(data);
        while (reader.TryReadTag(out var field, out var wire))
        {
            switch (field)
            {
                case 1: ProtobufReader.Expect(wire, ProtobufReader.WireVarint); timestamp = reader.ReadVarint(); break;
                case 2: ProtobufReader.Expect(wire, ProtobufReader.WireLengthDelimited); metrics.Add(ReadMetric(reader.ReadBytes(), 0)); break;
                case 3: ProtobufReader.Expect(wire, ProtobufReader.WireVarint); seq = reader.ReadVarint(); break;
                default: reader.Skip(wire); break; // uuid, body, extensions
            }
        }
        return new SparkplugPayload(timestamp, seq, metrics);
    }

    private static SparkplugMetric ReadMetric(ReadOnlySpan<byte> data, int depth)
    {
        string? name = null;
        ulong? alias = null, timestamp = null;
        uint datatype = 0;
        bool historical = false, transient = false, isNull = false;
        object? raw = null;

        var reader = new ProtobufReader(data);
        while (reader.TryReadTag(out var field, out var wire))
        {
            switch (field)
            {
                case 1: ProtobufReader.Expect(wire, ProtobufReader.WireLengthDelimited); name = reader.ReadString(); break;
                case 2: ProtobufReader.Expect(wire, ProtobufReader.WireVarint); alias = reader.ReadVarint(); break;
                case 3: ProtobufReader.Expect(wire, ProtobufReader.WireVarint); timestamp = reader.ReadVarint(); break;
                case 4: ProtobufReader.Expect(wire, ProtobufReader.WireVarint); datatype = (uint)reader.ReadVarint(); break;
                case 5: ProtobufReader.Expect(wire, ProtobufReader.WireVarint); historical = reader.ReadVarint() != 0; break;
                case 6: ProtobufReader.Expect(wire, ProtobufReader.WireVarint); transient = reader.ReadVarint() != 0; break;
                case 7: ProtobufReader.Expect(wire, ProtobufReader.WireVarint); isNull = reader.ReadVarint() != 0; break;
                case 10: ProtobufReader.Expect(wire, ProtobufReader.WireVarint); raw = (uint)reader.ReadVarint(); break;
                case 11: ProtobufReader.Expect(wire, ProtobufReader.WireVarint); raw = reader.ReadVarint(); break;
                case 12: ProtobufReader.Expect(wire, ProtobufReader.WireFixed32); raw = reader.ReadFloat(); break;
                case 13: ProtobufReader.Expect(wire, ProtobufReader.WireFixed64); raw = reader.ReadDouble(); break;
                case 14: ProtobufReader.Expect(wire, ProtobufReader.WireVarint); raw = reader.ReadVarint() != 0; break;
                case 15: ProtobufReader.Expect(wire, ProtobufReader.WireLengthDelimited); raw = reader.ReadString(); break;
                case 16: ProtobufReader.Expect(wire, ProtobufReader.WireLengthDelimited); raw = reader.ReadBytes().ToArray(); break;
                case 17: ProtobufReader.Expect(wire, ProtobufReader.WireLengthDelimited); raw = ReadDataSet(reader.ReadBytes()); break;
                case 18:
                    ProtobufReader.Expect(wire, ProtobufReader.WireLengthDelimited);
                    if (depth >= MaxDepth)
                        throw new FormatException($"Templates nested more than {MaxDepth} levels.");
                    raw = ReadTemplate(reader.ReadBytes(), depth + 1);
                    break;
                default: reader.Skip(wire); break; // metadata, properties, extensions
            }
        }

        var type = (SparkplugDataType)datatype;
        var value = isNull || raw is null ? null : Natural(type, raw);
        return new SparkplugMetric(name, alias, timestamp, type, historical, transient, isNull, value);
    }

    /// <summary>Turns the raw protobuf value into the .NET value of the metric's data type.</summary>
    internal static object? Natural(SparkplugDataType type, object raw) => (type, raw) switch
    {
        // Signed values travel as two's complement in the unsigned field: the low bits give the number back.
        (SparkplugDataType.Int8, uint u) => (long)(sbyte)u,
        (SparkplugDataType.Int16, uint u) => (long)(short)u,
        (SparkplugDataType.Int32, uint u) => (long)(int)u,
        (SparkplugDataType.Int8 or SparkplugDataType.Int16 or SparkplugDataType.Int32, ulong l) => (long)(int)l,
        (SparkplugDataType.Int64, ulong l) => (long)l,
        (SparkplugDataType.Int64, uint u) => (long)(int)u,
        (SparkplugDataType.UInt8 or SparkplugDataType.UInt16 or SparkplugDataType.UInt32, uint u) => (long)u,
        (SparkplugDataType.UInt8 or SparkplugDataType.UInt16 or SparkplugDataType.UInt32, ulong l) => (long)(uint)l,
        (SparkplugDataType.UInt64, ulong l) => l,
        (SparkplugDataType.UInt64, uint u) => (ulong)u,
        (SparkplugDataType.DateTime, ulong ms) => FromUnixMs((long)ms),
        (SparkplugDataType.Int8Array, byte[] b) => Fixed(b, 1, s => (long)(sbyte)s[0]),
        (SparkplugDataType.Int16Array, byte[] b) => Fixed(b, 2, s => (long)BinaryPrimitives.ReadInt16LittleEndian(s)),
        (SparkplugDataType.Int32Array, byte[] b) => Fixed(b, 4, s => (long)BinaryPrimitives.ReadInt32LittleEndian(s)),
        (SparkplugDataType.Int64Array, byte[] b) => Fixed(b, 8, s => BinaryPrimitives.ReadInt64LittleEndian(s)),
        (SparkplugDataType.UInt8Array, byte[] b) => Fixed(b, 1, s => (long)s[0]),
        (SparkplugDataType.UInt16Array, byte[] b) => Fixed(b, 2, s => (long)BinaryPrimitives.ReadUInt16LittleEndian(s)),
        (SparkplugDataType.UInt32Array, byte[] b) => Fixed(b, 4, s => (long)BinaryPrimitives.ReadUInt32LittleEndian(s)),
        (SparkplugDataType.UInt64Array, byte[] b) => Fixed(b, 8, s => BinaryPrimitives.ReadUInt64LittleEndian(s)),
        (SparkplugDataType.FloatArray, byte[] b) => Fixed(b, 4, s => BinaryPrimitives.ReadSingleLittleEndian(s)),
        (SparkplugDataType.DoubleArray, byte[] b) => Fixed(b, 8, s => BinaryPrimitives.ReadDoubleLittleEndian(s)),
        (SparkplugDataType.DateTimeArray, byte[] b) => Fixed(b, 8, s => FromUnixMs(BinaryPrimitives.ReadInt64LittleEndian(s))),
        (SparkplugDataType.BooleanArray, byte[] b) => Booleans(b),
        (SparkplugDataType.StringArray, byte[] b) => Strings(b),
        // Integers in a metric whose type is missing or unknown: keep the number.
        (_, uint u) => (long)u,
        _ => raw
    };

    private static DateTime FromUnixMs(long ms)
    {
        if (ms is < -62_135_596_800_000 or > 253_402_300_799_999)
            throw new FormatException($"Date {ms} ms is out of range.");
        return DateTime.UnixEpoch.AddMilliseconds(ms);
    }

    private delegate T ElementReader<out T>(ReadOnlySpan<byte> bytes);

    private static T[] Fixed<T>(byte[] bytes, int size, ElementReader<T> read)
    {
        if (bytes.Length % size != 0)
            throw new FormatException($"Array of {bytes.Length} bytes is not a whole number of {size}-byte elements.");
        var result = new T[bytes.Length / size];
        for (var i = 0; i < result.Length; i++)
            result[i] = read(bytes.AsSpan(i * size, size));
        return result;
    }

    /// <summary>A 4-byte little-endian count, then the bits, first element in the high bit of the first byte.</summary>
    private static bool[] Booleans(byte[] bytes)
    {
        if (bytes.Length < 4)
            throw new FormatException("Boolean array without its count.");
        var count = BinaryPrimitives.ReadUInt32LittleEndian(bytes);
        if (count > (ulong)(bytes.Length - 4) * 8)
            throw new FormatException("Boolean array shorter than its count.");
        var result = new bool[count];
        for (var i = 0; i < result.Length; i++)
            result[i] = (bytes[4 + i / 8] & (0x80 >> (i % 8))) != 0;
        return result;
    }

    /// <summary>UTF-8 strings, each followed by a zero byte.</summary>
    private static string[] Strings(byte[] bytes)
    {
        if (bytes.Length == 0)
            return [];
        var parts = Encoding.UTF8.GetString(bytes).Split('\0');
        return parts[^1].Length == 0 ? parts[..^1] : parts;
    }

    private static SparkplugDataSet ReadDataSet(ReadOnlySpan<byte> data)
    {
        var columns = new List<string>();
        var types = new List<SparkplugDataType>();
        var rows = new List<IReadOnlyList<object?>>();
        var rowData = new List<byte[]>();
        var reader = new ProtobufReader(data);
        while (reader.TryReadTag(out var field, out var wire))
        {
            switch (field)
            {
                case 2: ProtobufReader.Expect(wire, ProtobufReader.WireLengthDelimited); columns.Add(reader.ReadString()); break;
                case 3:
                    if (wire == ProtobufReader.WireLengthDelimited)
                    {
                        // Packed encoding of the repeated types.
                        var packed = new ProtobufReader(reader.ReadBytes());
                        while (!packed.End)
                            types.Add((SparkplugDataType)(uint)packed.ReadVarint());
                    }
                    else
                    {
                        ProtobufReader.Expect(wire, ProtobufReader.WireVarint);
                        types.Add((SparkplugDataType)(uint)reader.ReadVarint());
                    }
                    break;
                case 4: ProtobufReader.Expect(wire, ProtobufReader.WireLengthDelimited); rowData.Add(reader.ReadBytes().ToArray()); break;
                default: reader.Skip(wire); break; // num_of_columns, extensions
            }
        }
        foreach (var row in rowData)
            rows.Add(ReadRow(row, types));
        return new SparkplugDataSet(columns, types, rows);
    }

    private static List<object?> ReadRow(ReadOnlySpan<byte> data, List<SparkplugDataType> types)
    {
        var values = new List<object?>();
        var reader = new ProtobufReader(data);
        while (reader.TryReadTag(out var field, out var wire))
        {
            if (field != 1)
            {
                reader.Skip(wire);
                continue;
            }
            ProtobufReader.Expect(wire, ProtobufReader.WireLengthDelimited);
            var element = new ProtobufReader(reader.ReadBytes());
            object? raw = null;
            while (element.TryReadTag(out var f, out var w))
            {
                switch (f)
                {
                    case 1: ProtobufReader.Expect(w, ProtobufReader.WireVarint); raw = (uint)element.ReadVarint(); break;
                    case 2: ProtobufReader.Expect(w, ProtobufReader.WireVarint); raw = element.ReadVarint(); break;
                    case 3: ProtobufReader.Expect(w, ProtobufReader.WireFixed32); raw = element.ReadFloat(); break;
                    case 4: ProtobufReader.Expect(w, ProtobufReader.WireFixed64); raw = element.ReadDouble(); break;
                    case 5: ProtobufReader.Expect(w, ProtobufReader.WireVarint); raw = element.ReadVarint() != 0; break;
                    case 6: ProtobufReader.Expect(w, ProtobufReader.WireLengthDelimited); raw = element.ReadString(); break;
                    default: element.Skip(w); break;
                }
            }
            var type = values.Count < types.Count ? types[values.Count] : SparkplugDataType.Unknown;
            values.Add(raw is null ? null : Natural(type, raw));
        }
        return values;
    }

    private static SparkplugTemplate ReadTemplate(ReadOnlySpan<byte> data, int depth)
    {
        string? templateRef = null;
        var isDefinition = false;
        var metrics = new List<SparkplugMetric>();
        var reader = new ProtobufReader(data);
        while (reader.TryReadTag(out var field, out var wire))
        {
            switch (field)
            {
                case 2: ProtobufReader.Expect(wire, ProtobufReader.WireLengthDelimited); metrics.Add(ReadMetric(reader.ReadBytes(), depth)); break;
                case 4: ProtobufReader.Expect(wire, ProtobufReader.WireLengthDelimited); templateRef = reader.ReadString(); break;
                case 5: ProtobufReader.Expect(wire, ProtobufReader.WireVarint); isDefinition = reader.ReadVarint() != 0; break;
                default: reader.Skip(wire); break; // version, parameters, extensions
            }
        }
        return new SparkplugTemplate(templateRef, isDefinition, metrics);
    }
}
