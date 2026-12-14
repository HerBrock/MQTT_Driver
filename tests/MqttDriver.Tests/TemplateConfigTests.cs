using MqttDriver.Configuration;
using MqttDriver.Internal;

namespace MqttDriver.Tests;

public class TemplateConfigTests
{
    private const string Valid = """
        {
          // A pump station: the same variables on every station.
          "schemaVersion": 1,
          "templateId": "Pump",
          "stationIdFormat": "PUMP-{station}",
          "staleAfterMs": 30000,
          "variables": [
            { "name": "Pressure", "topic": "plant/{station}/data", "dataType": "Double", "jsonPath": "$.p" },
            { "name": "Running",  "topic": "plant/{station}/run",  "dataType": "Boolean" }
          ],
          "stations": [ "st01", "st02" ],
          "discovery": { "enabled": true, "include": [ "st*" ], "exclude": [ "st9?" ], "maxStations": 10 }
        }
        """;

    private static string Errors(string json) =>
        string.Join('\n', Assert.Throws<DriverConfigException>(() => ConfigLoader.ParseTemplate(json)).Errors);

    [Fact]
    public void Valid_template_is_parsed()
    {
        var t = ConfigLoader.ParseTemplate(Valid);
        Assert.Equal("Pump", t.TemplateId);
        Assert.Equal(["st01", "st02"], t.Stations);
        Assert.True(t.Discovery.Enabled);
        Assert.Equal(10, t.Discovery.MaxStations);
    }

    [Fact]
    public void Expand_replaces_the_placeholder_in_topics_and_id()
    {
        var s = ConfigLoader.ParseTemplate(Valid).Expand("st07");
        Assert.Equal("PUMP-st07", s.StationId);
        Assert.Equal(30000, s.StaleAfterMs);
        Assert.Equal(["plant/st07/data", "plant/st07/run"], s.Variables.Select(v => v.Topic));
        Assert.Equal("$.p", s.Variables[0].JsonPath);
        ConfigLoader.Validate(s);
    }

    [Theory]
    [InlineData("a/b")]
    [InlineData("+")]
    [InlineData("x#")]
    [InlineData("")]
    public void Expand_refuses_values_that_are_not_one_level(string value) =>
        Assert.ThrowsAny<ArgumentException>(() => ConfigLoader.ParseTemplate(Valid).Expand(value));

    [Fact]
    public void Defaults_are_one_to_one_ids_and_no_discovery()
    {
        var t = ConfigLoader.ParseTemplate("""
            { "templateId": "T", "variables": [ { "name": "V", "topic": "a/{station}" } ], "stations": [ "x" ] }
            """);
        Assert.Equal("x", t.Expand("x").StationId);
        Assert.False(t.Discovery.Enabled);
        Assert.Equal(1000, t.Discovery.MaxStations);
    }

    [Theory]
    [InlineData("plant/temperature", "exactly once")]
    [InlineData("plant/{station}/{station}", "exactly once")]
    [InlineData("plant/st{station}/temp", "exactly once")]
    [InlineData("plant/{station}/{statoin}", "braces")]
    [InlineData("plant/+/{station}", "wildcards")]
    public void Topics_must_have_the_placeholder_once_as_a_level(string topic, string expected)
    {
        var errors = Errors($$"""
            { "templateId": "T", "variables": [ { "name": "V", "topic": "{{topic}}" } ], "stations": [ "x" ] }
            """);
        Assert.Contains(expected, errors);
    }

    [Fact]
    public void Every_error_is_reported()
    {
        var errors = Errors("""
            {
              "schemaVersion": 2,
              "templateId": "",
              "stationIdFormat": "FIXED",
              "staleAfterMs": 0,
              "variables": [
                { "name": "V", "topic": "a/{station}", "jsonPath": "nope" },
                { "name": "V", "topic": "a/{station}/b" }
              ],
              "stations": [ "ok", "a/b", "ok" ],
              "discovery": { "include": [ "" ], "maxStations": 0 }
            }
            """);
        foreach (var part in new[] { "schemaVersion", "templateId", "stationIdFormat", "staleAfterMs", "jsonPath", "duplicated",
                     "stations[1]", "stations[2]", "include[0]", "maxStations" })
            Assert.Contains(part, errors);
    }

    [Fact]
    public void A_template_that_creates_nothing_is_refused() =>
        Assert.Contains("creates no station", Errors("""
            { "templateId": "T", "variables": [ { "name": "V", "topic": "a/{station}" } ] }
            """));

    [Fact]
    public void Unknown_fields_are_refused() =>
        Assert.Contains("Malformed", Errors("""
            { "templateId": "T", "variables": [ { "name": "V", "topic": "a/{station}" } ], "stations": [ "x" ], "discovery": { "enable": true } }
            """));

    [Theory]
    [InlineData("a/+/c", "a/b/c", true)]
    [InlineData("a/+/c", "a/b/d", false)]
    [InlineData("a/+/c", "a/b/c/d", false)]
    [InlineData("a/#", "a", true)]
    [InlineData("a/#", "a/b/c", true)]
    [InlineData("#", "x/y", true)]
    [InlineData("a/b", "a/b", true)]
    [InlineData("A/b", "a/b", false)]
    public void Filters_match_like_a_broker(string filter, string topic, bool expected) =>
        Assert.Equal(expected, TopicPattern.FilterMatches(filter, topic));

    [Theory]
    [InlineData("st*", "st01", true)]
    [InlineData("st*", "ST01", false)]
    [InlineData("st??", "st01", true)]
    [InlineData("st??", "st001", false)]
    [InlineData("*0*1", "st001", true)]
    [InlineData("*", "", true)]
    [InlineData("a*b*c", "aXbYbZc", true)]
    [InlineData("a*b*c", "aXbYbZ", false)]
    public void Glob_patterns(string pattern, string text, bool expected) =>
        Assert.Equal(expected, TopicPattern.GlobMatches(pattern, text));
}
