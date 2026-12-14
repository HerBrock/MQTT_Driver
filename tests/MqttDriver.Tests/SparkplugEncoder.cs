using System.Buffers.Binary;
using System.Text;
using MqttDriver.Internal.Sparkplug;

namespace MqttDriver.Tests;

/// <summary>
/// Writes Sparkplug B payloads for the tests, like an edge node would. Independent of the driver's decoder:
/// it writes the protobuf wire format field by field.
/// </summary>
internal sealed class SparkplugEncoder
{
    private readonly MemoryStream _out = new();

    public static byte[] Payload(ulong? seq, params byte[][] metrics) => Payload(seq, 1_700_000_000_000, metrics);

    public static byte[] Payload(ulong? seq, ulong? timestamp, params byte[][] metrics)
    {
        var e = new SparkplugEncoder();
        if (timestamp is { } ts) e.Varint(1, ts);
        foreach (var m in metrics) e.Bytes(2, m);
        if (seq is { } s) e.Varint(3, s);
        return e.ToArray();
    }

    /// <summary>A metric. <paramref name="value"/> is written in the field that matches its .NET type.</summary>
    public static byte[] Metric(string? name, ulong? alias, SparkplugDataType type, object? value,
        bool isNull = false, bool historical = false, ulong? timestamp = null)
    {
        var e = new SparkplugEncoder();
        if (name is not null) e.String(1, name);
        if (alias is { } a) e.Varint(2, a);
        if (timestamp is { } ts) e.Varint(3, ts);
        e.Varint(4, (ulong)type);
        if (historical) e.Varint(5, 1);
        if (isNull) e.Varint(7, 1);
        switch (value)
        {
            case null: break;
            case uint u: e.Varint(10, u); break;
            case int i: e.Varint(10, (uint)i); break;
            case ulong l: e.Varint(11, l); break;
            case long l: e.Varint(11, (ulong)l); break;
            case float f: e.Fixed32(12, BitConverter.SingleToUInt32Bits(f)); break;
            case double d: e.Fixed64(13, BitConverter.DoubleToUInt64Bits(d)); break;
            case bool b: e.Varint(14, b ? 1UL : 0); break;
            case string s: e.String(15, s); break;
            case byte[] bytes: e.Bytes(16, bytes); break;
            case DataSetValue ds: e.Bytes(17, ds.Bytes); break;
            case TemplateValue t: e.Bytes(18, t.Bytes); break;
            default: throw new ArgumentException($"Unsupported {value.GetType()}");
        }
        return e.ToArray();
    }

    public sealed record DataSetValue(byte[] Bytes);
    public sealed record TemplateValue(byte[] Bytes);

    /// <summary>A data set with int and string columns.</summary>
    public static DataSetValue DataSet(string[] columns, SparkplugDataType[] types, params object[][] rows)
    {
        var e = new SparkplugEncoder();
        e.Varint(1, (ulong)columns.Length);
        foreach (var c in columns) e.String(2, c);
        foreach (var t in types) e.Varint(3, (ulong)t);
        foreach (var row in rows)
        {
            var r = new SparkplugEncoder();
            foreach (var v in row)
            {
                var element = new SparkplugEncoder();
                switch (v)
                {
                    case int i: element.Varint(1, (uint)i); break;
                    case string s: element.String(6, s); break;
                    case double d: element.Fixed64(4, BitConverter.DoubleToUInt64Bits(d)); break;
                }
                r.Bytes(1, element.ToArray());
            }
            e.Bytes(4, r.ToArray());
        }
        return new DataSetValue(e.ToArray());
    }

    public static TemplateValue Template(string? templateRef, params byte[][] metrics)
    {
        var e = new SparkplugEncoder();
        e.String(1, "v1");
        foreach (var m in metrics) e.Bytes(2, m);
        if (templateRef is not null) e.String(4, templateRef);
        return new TemplateValue(e.ToArray());
    }

    public static byte[] LittleEndian(params short[] values)
    {
        var bytes = new byte[values.Length * 2];
        for (var i = 0; i < values.Length; i++)
            BinaryPrimitives.WriteInt16LittleEndian(bytes.AsSpan(i * 2), values[i]);
        return bytes;
    }

    public static byte[] Doubles(params double[] values)
    {
        var bytes = new byte[values.Length * 8];
        for (var i = 0; i < values.Length; i++)
            BinaryPrimitives.WriteDoubleLittleEndian(bytes.AsSpan(i * 8), values[i]);
        return bytes;
    }

    public static byte[] Booleans(params bool[] values)
    {
        var bytes = new byte[4 + (values.Length + 7) / 8];
        BinaryPrimitives.WriteUInt32LittleEndian(bytes, (uint)values.Length);
        for (var i = 0; i < values.Length; i++)
            if (values[i]) bytes[4 + i / 8] |= (byte)(0x80 >> (i % 8));
        return bytes;
    }

    public static byte[] Strings(params string[] values) =>
        Encoding.UTF8.GetBytes(string.Concat(values.Select(v => v + "\0")));

    public void Varint(int field, ulong value)
    {
        Raw((ulong)field << 3);
        Raw(value);
    }

    public void Fixed32(int field, uint value)
    {
        Raw((ulong)field << 3 | 5);
        Span<byte> b = stackalloc byte[4];
        BinaryPrimitives.WriteUInt32LittleEndian(b, value);
        _out.Write(b);
    }

    public void Fixed64(int field, ulong value)
    {
        Raw((ulong)field << 3 | 1);
        Span<byte> b = stackalloc byte[8];
        BinaryPrimitives.WriteUInt64LittleEndian(b, value);
        _out.Write(b);
    }

    public void String(int field, string value) => Bytes(field, Encoding.UTF8.GetBytes(value));

    public void Bytes(int field, byte[] value)
    {
        Raw((ulong)field << 3 | 2);
        Raw((ulong)value.Length);
        _out.Write(value);
    }

    public byte[] ToArray() => _out.ToArray();

    private void Raw(ulong value)
    {
        while (value >= 0x80)
        {
            _out.WriteByte((byte)(value | 0x80));
            value >>= 7;
        }
        _out.WriteByte((byte)value);
    }
}
