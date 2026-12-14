using System.Text.Json;
using MqttDriver.Internal;

namespace MqttDriver.Tests;

public class JsonPathTests
{
    private const string Payload = """
        {
          "value": 23.5,
          "motor": { "rpm": 1450, "on": true },
          "values": [10, 20, 30],
          "flow rate": 4.2,
          "items": [ { "id": "a" }, { "id": "b" } ]
        }
        """;

    private static string? Eval(string path)
    {
        using var doc = JsonDocument.Parse(Payload);
        return JsonPath.Parse(path).TryEvaluate(doc.RootElement, out var value) ? value.GetRawText() : null;
    }

    [Theory]
    [InlineData("$.value", "23.5")]
    [InlineData("$.motor.rpm", "1450")]
    [InlineData("$.motor.on", "true")]
    [InlineData("$.values[2]", "30")]
    [InlineData("$['flow rate']", "4.2")]
    [InlineData("$[\"flow rate\"]", "4.2")]
    [InlineData("$.items[1].id", "\"b\"")]
    public void Finds_the_value(string path, string expected) =>
        Assert.Equal(expected, Eval(path));

    [Fact]
    public void Dollar_alone_is_the_whole_document() =>
        Assert.StartsWith("{", Eval("$"));

    [Theory]
    [InlineData("$.missing")]
    [InlineData("$.values[3]")]
    [InlineData("$.value.inner")]
    [InlineData("$.motor[0]")]
    public void Missing_step_returns_false(string path) =>
        Assert.Null(Eval(path));

    [Theory]
    [InlineData("value")]
    [InlineData("$.")]
    [InlineData("$..value")]
    [InlineData("$[*]")]
    [InlineData("$['open")]
    [InlineData("$[1")]
    [InlineData("$.a b")]
    public void Invalid_syntax_is_rejected(string path)
    {
        Assert.False(JsonPath.TryParse(path, out _, out var error));
        Assert.False(string.IsNullOrEmpty(error));
    }
}
