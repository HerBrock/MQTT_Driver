using System.Text.Json;
using MqttDriver.Configuration;
using MqttDriver.Internal;
using MqttDriver.Internal.Sparkplug;
using static MqttDriver.Tests.SparkplugEncoder;

namespace MqttDriver.Tests;

// Sparkplug B payload decoding and value conversion, without a broker.
public class SparkplugDecoderTests
{
    private static SparkplugMetric One(byte[] metric) => SparkplugDecoder.Decode(Payload(0, metric)).Metrics.Single();

    [Fact]
    public void Decodes_bytes_written_by_hand_from_the_specification()
    {
        // timestamp 1, one metric (name "a", alias 1, Int32, int_value -5 as two's complement), seq 0.
        byte[] bytes = [0x08, 0x01, 0x12, 0x0D, 0x0A, 0x01, 0x61, 0x10, 0x01, 0x20, 0x03, 0x50, 0xFB, 0xFF, 0xFF, 0xFF, 0x0F, 0x18, 0x00];
        var payload = SparkplugDecoder.Decode(bytes);
        Assert.Equal(1UL, payload.Timestamp);
        Assert.Equal(0UL, payload.Seq);
        var metric = payload.Metrics.Single();
        Assert.Equal("a", metric.Name);
        Assert.Equal(1UL, metric.Alias);
        Assert.Equal(SparkplugDataType.Int32, metric.DataType);
        Assert.Equal(-5L, metric.Value);
    }

    [Theory]
    [InlineData(1, 0xFFu, -1L)]               // Int8
    [InlineData(1, 0xFFFFFF80u, -128L)]       // Int8
    [InlineData(2, 0xFFFF8000u, -32768L)]     // Int16
    [InlineData(6, 65535u, 65535L)]           // UInt16
    [InlineData(7, 4294967295u, 4294967295L)] // UInt32
    public void Small_integers_keep_their_sign(int type, uint raw, long expected) =>
        Assert.Equal(expected, One(Metric("m", null, (SparkplugDataType)type, raw)).Value);

    [Fact]
    public void Wide_integers()
    {
        Assert.Equal(-2L, One(Metric("m", null, SparkplugDataType.Int64, unchecked((ulong)-2L))).Value);
        Assert.Equal(ulong.MaxValue, One(Metric("m", null, SparkplugDataType.UInt64, ulong.MaxValue)).Value);
    }

    [Fact]
    public void Scalars_of_every_kind()
    {
        Assert.Equal(1.5f, One(Metric("m", null, SparkplugDataType.Float, 1.5f)).Value);
        Assert.Equal(2.25, One(Metric("m", null, SparkplugDataType.Double, 2.25)).Value);
        Assert.Equal(true, One(Metric("m", null, SparkplugDataType.Boolean, true)).Value);
        Assert.Equal("Hola, señal", One(Metric("m", null, SparkplugDataType.String, "Hola, señal")).Value);
        Assert.Equal(new DateTime(2023, 11, 14, 22, 13, 20, DateTimeKind.Utc),
            One(Metric("m", null, SparkplugDataType.DateTime, 1_700_000_000_000UL)).Value);
        Assert.Equal(new byte[] { 1, 2 }, One(Metric("m", null, SparkplugDataType.Bytes, new byte[] { 1, 2 })).Value);
    }

    [Fact]
    public void Arrays()
    {
        Assert.Equal(new long[] { -1, 300 }, One(Metric("m", null, SparkplugDataType.Int16Array, LittleEndian(-1, 300))).Value);
        Assert.Equal(new[] { 1.5, -2.0 }, One(Metric("m", null, SparkplugDataType.DoubleArray, Doubles(1.5, -2.0))).Value);
        Assert.Equal(new[] { true, false, true, true, false, false, false, false, true },
            One(Metric("m", null, SparkplugDataType.BooleanArray, Booleans(true, false, true, true, false, false, false, false, true))).Value);
        Assert.Equal(new[] { "a", "", "ñ" }, One(Metric("m", null, SparkplugDataType.StringArray, Strings("a", "", "ñ"))).Value);
    }

    [Fact]
    public void Null_metrics_have_no_value()
    {
        var metric = One(Metric("m", null, SparkplugDataType.Double, null, isNull: true));
        Assert.True(metric.IsNull);
        Assert.Null(metric.Value);
        Assert.Equal(VariableStatus.BadNullValue, SparkplugValueConverter.Convert(metric, VariableDataType.Double, null).Status);
    }

    [Fact]
    public void Data_sets_and_templates_become_json()
    {
        var set = One(Metric("m", null, SparkplugDataType.DataSet,
            DataSet(["Id", "Name"], [SparkplugDataType.Int32, SparkplugDataType.String], [1, "a"], [-2, "b"])));
        Assert.Equal("""[{"Id":1,"Name":"a"},{"Id":-2,"Name":"b"}]""",
            SparkplugValueConverter.Convert(set, VariableDataType.Json, null).Value);

        var udt = One(Metric("m", null, SparkplugDataType.Template, Template("Motor",
            Metric("Speed", null, SparkplugDataType.Double, 12.5),
            Metric("On", null, SparkplugDataType.Boolean, true))));
        var json = (string)SparkplugValueConverter.Convert(udt, VariableDataType.Json, null).Value!;
        using var doc = JsonDocument.Parse(json);
        Assert.Equal(12.5, doc.RootElement.GetProperty("Speed").GetDouble());
        Assert.True(doc.RootElement.GetProperty("On").GetBoolean());
    }

    [Fact]
    public void Unknown_fields_are_skipped()
    {
        var e = new SparkplugEncoder();
        e.Varint(1, 5);
        e.String(4, "uuid");          // uuid
        e.Bytes(5, [9, 9]);           // body
        e.Fixed64(200, 1);            // an extension
        e.Bytes(2, Metric("m", null, SparkplugDataType.Int32, 7));
        Assert.Equal(7L, SparkplugDecoder.Decode(e.ToArray()).Metrics.Single().Value);
    }

    [Theory]
    [InlineData(new byte[] { 0x12, 0x05, 0x0A })]       // metric longer than the message
    [InlineData(new byte[] { 0x08, 0xFF })]             // truncated varint
    [InlineData(new byte[] { 0x0B })]                   // group wire type
    [InlineData(new byte[] { 0x08, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01 })] // 11-byte varint
    public void Malformed_payloads_are_refused(byte[] bytes) =>
        Assert.Throws<FormatException>(() => SparkplugDecoder.Decode(bytes));

    [Fact]
    public void Arrays_with_a_wrong_length_are_refused()
    {
        Assert.Throws<FormatException>(() => One(Metric("m", null, SparkplugDataType.Int32Array, new byte[] { 1, 2, 3 })));
        Assert.Throws<FormatException>(() => One(Metric("m", null, SparkplugDataType.BooleanArray, new byte[] { 9, 0, 0, 0, 0xFF })));
    }

    [Fact]
    public void Templates_nested_too_deep_are_refused()
    {
        var metric = Metric("leaf", null, SparkplugDataType.Int32, 1);
        for (var i = 0; i < 12; i++)
            metric = Metric($"level{i}", null, SparkplugDataType.Template, Template(null, metric));
        Assert.Throws<FormatException>(() => One(metric));
    }

    // ---------- Conversion ----------

    private static DecodedValue Convert(object value, SparkplugDataType from, VariableDataType to) =>
        SparkplugValueConverter.Convert(new SparkplugMetric("m", null, null, from, false, false, false, value), to, null);

    [Fact]
    public void Conversions()
    {
        Assert.Equal(5, Convert(5L, SparkplugDataType.Int32, VariableDataType.Int32).Value);
        Assert.Equal(5.0, Convert(5L, SparkplugDataType.Int32, VariableDataType.Double).Value);
        Assert.Equal(true, Convert(1L, SparkplugDataType.UInt8, VariableDataType.Boolean).Value);
        Assert.Equal(3, Convert(3.0, SparkplugDataType.Double, VariableDataType.Int32).Value);
        Assert.Equal("2.5", Convert(2.5f, SparkplugDataType.Float, VariableDataType.String).Value);
        Assert.Equal(12.5, Convert("12.5", SparkplugDataType.String, VariableDataType.Double).Value);
        Assert.Equal("[1,2]", Convert(new long[] { 1, 2 }, SparkplugDataType.Int32Array, VariableDataType.Json).Value);
        Assert.Equal("2023-11-14T22:13:20.000Z",
            Convert(new DateTime(2023, 11, 14, 22, 13, 20, DateTimeKind.Utc), SparkplugDataType.DateTime, VariableDataType.String).Value);
    }

    [Fact]
    public void Impossible_conversions_are_type_mismatches()
    {
        Assert.Equal(VariableStatus.BadTypeMismatch, Convert(5_000_000_000L, SparkplugDataType.Int64, VariableDataType.Int32).Status);
        Assert.Equal(VariableStatus.BadTypeMismatch, Convert(2.5, SparkplugDataType.Double, VariableDataType.Int64).Status);
        Assert.Equal(VariableStatus.BadTypeMismatch, Convert(true, SparkplugDataType.Boolean, VariableDataType.Double).Status);
        Assert.Equal(VariableStatus.BadTypeMismatch, Convert(new long[] { 1 }, SparkplugDataType.Int32Array, VariableDataType.Int32).Status);
    }

    [Fact]
    public void The_metric_timestamp_is_the_source_timestamp()
    {
        var at = new DateTime(2024, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var decoded = SparkplugValueConverter.Convert(new SparkplugMetric("m", null, null, SparkplugDataType.Double, false, false, false, 1.0),
            VariableDataType.Double, at);
        Assert.Equal(at, decoded.SourceTimestamp);
    }

    [Fact]
    public void Topics()
    {
        Assert.True(SparkplugTopic.TryParse("spBv1.0/plant/DDATA/line1/st01", out var t));
        Assert.Equal(new SparkplugTopic("plant", "DDATA", "line1", "st01"), t);
        Assert.True(SparkplugTopic.TryParse("spBv1.0/plant/NBIRTH/line1", out t));
        Assert.Null(t.DeviceId);
        Assert.False(SparkplugTopic.TryParse("spBv1.0/STATE/scada", out _));
        Assert.False(SparkplugTopic.TryParse("plant/st01/temperature", out _));
        Assert.False(SparkplugTopic.TryParse("spBv1.0/plant//line1", out _));
    }
}
