using MqttDriver.Configuration;
using MqttDriver.Internal;

namespace MqttDriver.Tests;

public class PayloadDecoderTests
{
    private static DecodedValue Decode(string payload, VariableDataType type, string? path = null, string? tsPath = null)
    {
        using var p = new PayloadDecoder.Payload(payload);
        return PayloadDecoder.Decode(p, type,
            path is null ? null : JsonPath.Parse(path),
            tsPath is null ? null : JsonPath.Parse(tsPath));
    }

    [Theory]
    [InlineData("23.5", VariableDataType.Double, 23.5)]
    [InlineData(" 23.5\n", VariableDataType.Double, 23.5)]
    [InlineData("-1e3", VariableDataType.Double, -1000.0)]
    [InlineData("42", VariableDataType.Int32, 42)]
    [InlineData("9000000000", VariableDataType.Int64, 9_000_000_000L)]
    [InlineData("true", VariableDataType.Boolean, true)]
    [InlineData("False", VariableDataType.Boolean, false)]
    [InlineData("1", VariableDataType.Boolean, true)]
    [InlineData("AUTO", VariableDataType.String, "AUTO")]
    public void Plain_text_is_converted(string payload, VariableDataType type, object expected)
    {
        var r = Decode(payload, type);
        Assert.True(r.IsGood, r.Error);
        Assert.Equal(expected, r.Value);
    }

    [Theory]
    [InlineData("23,5", VariableDataType.Double)]   // comma is not a decimal separator, whatever the PC's region
    [InlineData("4.5", VariableDataType.Int32)]
    [InlineData("9000000000", VariableDataType.Int32)]
    [InlineData("yes", VariableDataType.Boolean)]
    [InlineData("", VariableDataType.Double)]
    public void Text_that_does_not_fit_is_a_type_mismatch(string payload, VariableDataType type)
    {
        var r = Decode(payload, type);
        Assert.Equal(VariableStatus.BadTypeMismatch, r.Status);
        Assert.Null(r.Value);
    }

    [Theory]
    [InlineData("""{"v": 1.5}""", VariableDataType.Double, 1.5)]
    [InlineData("""{"v": "1.5"}""", VariableDataType.Double, 1.5)]
    [InlineData("""{"v": 7}""", VariableDataType.Int32, 7)]
    [InlineData("""{"v": true}""", VariableDataType.Boolean, true)]
    [InlineData("""{"v": 0}""", VariableDataType.Boolean, false)]
    [InlineData("""{"v": 12.75}""", VariableDataType.String, "12.75")]
    [InlineData("""{"v": "MANUAL"}""", VariableDataType.String, "MANUAL")]
    [InlineData("""{"v": {"a": 1}}""", VariableDataType.Json, """{"a": 1}""")]
    public void Json_values_are_converted(string payload, VariableDataType type, object expected)
    {
        var r = Decode(payload, type, "$.v");
        Assert.True(r.IsGood, r.Error);
        Assert.Equal(expected, r.Value);
    }

    [Theory]
    [InlineData("""{"v": 7.5}""", VariableDataType.Int32, VariableStatus.BadTypeMismatch)]
    [InlineData("""{"v": true}""", VariableDataType.Double, VariableStatus.BadTypeMismatch)]
    [InlineData("""{"v": [1, 2]}""", VariableDataType.Double, VariableStatus.BadTypeMismatch)]
    [InlineData("""{"v": null}""", VariableDataType.Double, VariableStatus.BadNullValue)]
    [InlineData("""{"x": 1}""", VariableDataType.Double, VariableStatus.BadPathNotFound)]
    [InlineData("""not json""", VariableDataType.Double, VariableStatus.BadInvalidJson)]
    public void Json_problems_have_their_own_status(string payload, VariableDataType type, string status) =>
        Assert.Equal(status, Decode(payload, type, "$.v").Status);

    [Fact]
    public void Whole_payload_as_json()
    {
        Assert.Equal("[1,2,3]", Decode("[1,2,3]", VariableDataType.Json).Value);
        Assert.Equal(VariableStatus.BadInvalidJson, Decode("{oops", VariableDataType.Json).Status);
    }

    [Theory]
    [InlineData("\"2026-12-14T10:00:00Z\"")]
    [InlineData("\"2026-12-14T11:00:00+01:00\"")]
    [InlineData("1797242400")]       // Unix seconds
    [InlineData("1797242400000")]    // Unix milliseconds
    public void Timestamps_in_several_formats(string ts)
    {
        var r = Decode($$"""{"v": 1, "ts": {{ts}} }""", VariableDataType.Double, "$.v", "$.ts");
        Assert.True(r.IsGood, r.Error);
        Assert.Equal(new DateTime(2026, 12, 14, 10, 0, 0, DateTimeKind.Utc), r.SourceTimestamp);
        Assert.Equal(DateTimeKind.Utc, r.SourceTimestamp!.Value.Kind);
    }

    [Fact]
    public void Bad_timestamp_does_not_spoil_the_value()
    {
        var r = Decode("""{"v": 1, "ts": "yesterday"}""", VariableDataType.Double, "$.v", "$.ts");
        Assert.True(r.IsGood);
        Assert.Null(r.SourceTimestamp);
    }

    [Fact]
    public void Long_bad_text_is_cut_in_the_error()
    {
        var r = Decode(new string('x', 500), VariableDataType.Double);
        Assert.True(r.Error!.Length < 150);
    }
}
