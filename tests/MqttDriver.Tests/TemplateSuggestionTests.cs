using System.Buffers;
using System.Text;
using MqttDriver.Configuration;
using MqttDriver.Internal;

namespace MqttDriver.Tests;

// The explorer proposes templates from the browsed tree.
public class TemplateSuggestionTests
{
    private static TopicNode Tree(string root, params (string Topic, string Payload)[] messages)
    {
        var explorer = new TopicExplorer(root, new ExplorerOptions());
        foreach (var (topic, payload) in messages)
            explorer.OnMessage(topic, new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes(payload)), retained: true);
        return explorer.BuildTree();
    }

    private static IReadOnlyList<TemplateSuggestion> Suggest(TopicNode tree, int min = 2) =>
        TemplateSuggester.Suggest(tree, min, 20);

    [Fact]
    public void Stations_with_the_same_topics_give_a_template()
    {
        var tree = Tree("plant",
            ("plant/st01/temp", "21.5"), ("plant/st01/count", "12"), ("plant/st01/run", "true"), ("plant/st01/mode", "AUTO"),
            ("plant/st02/temp", "20.0"), ("plant/st02/count", "7"), ("plant/st02/run", "false"), ("plant/st02/mode", "MANUAL"),
            ("plant/simulator/status", "online"));

        var s = Assert.Single(Suggest(tree));
        var t = s.Template;
        Assert.Equal("plant", t.TemplateId);
        Assert.Equal(["st01", "st02"], s.StationValues);
        Assert.Equal(["st01", "st02"], t.Stations);
        Assert.False(t.Discovery.Enabled);
        Assert.Equal(8, s.TopicsCovered);
        Assert.Empty(s.IncompleteStations);

        var byName = t.Variables.ToDictionary(v => v.Name);
        Assert.Equal("plant/{station}/temp", byName["temp"].Topic);
        Assert.Equal(VariableDataType.Double, byName["temp"].DataType);
        Assert.Equal(VariableDataType.Int64, byName["count"].DataType);
        Assert.Equal(VariableDataType.Boolean, byName["run"].DataType);
        Assert.Equal(VariableDataType.String, byName["mode"].DataType);
        ConfigLoader.Validate(t);
    }

    [Fact]
    public void Json_payloads_give_one_variable_per_value_with_the_timestamp_as_time()
    {
        const string data = """{ "ts": "2026-12-14T10:00:00Z", "pressure": 1.2, "alarm": false, "motor": { "rpm": 1450 }, "flow rate": 3, "unit": "bar" }""";
        var tree = Tree("plant", ("plant/st01/data", data), ("plant/st02/data", data));

        var t = Assert.Single(Suggest(tree)).Template;
        var byName = t.Variables.ToDictionary(v => v.Name);
        Assert.DoesNotContain("data.ts", byName.Keys);
        Assert.Equal("$.pressure", byName["data.pressure"].JsonPath);
        Assert.Equal(VariableDataType.Double, byName["data.pressure"].DataType);
        Assert.Equal(VariableDataType.Boolean, byName["data.alarm"].DataType);
        Assert.Equal(VariableDataType.Double, byName["data.motor.rpm"].DataType);
        Assert.Equal("$['flow rate']", byName["data.flow rate"].JsonPath);
        Assert.Equal(VariableDataType.String, byName["data.unit"].DataType);
        Assert.All(t.Variables, v => Assert.Equal("$.ts", v.TimestampPath));
    }

    [Fact]
    public void A_variable_missing_in_some_stations_is_kept_and_reported()
    {
        var tree = Tree("plant",
            ("plant/st01/temp", "1"), ("plant/st01/run", "true"),
            ("plant/st02/temp", "1"), ("plant/st02/run", "true"),
            ("plant/st03/temp", "1"),
            ("plant/st01/rare", "x"));

        var s = Assert.Single(Suggest(tree));
        Assert.Equal(["run", "temp"], s.Template.Variables.Select(v => v.Name));
        Assert.Equal(["st03"], s.IncompleteStations);
        Assert.Equal(["st01", "st02", "st03"], s.StationValues);
    }

    [Fact]
    public void Different_stations_give_no_template()
    {
        // Like the test server: stations with their own topics, and one with several plain-text topics.
        var tree = Tree("plant",
            ("plant/st01/temperature", "21.5"), ("plant/st01/counter", "7"), ("plant/st01/running", "true"), ("plant/st01/mode", "AUTO"),
            ("plant/st02/data", "{\"p\":1}"), ("plant/st03/level", "{\"value\":1}"), ("plant/simulator/status", "online"));
        Assert.Empty(Suggest(tree));
    }

    [Fact]
    public void The_station_level_can_be_deep_and_have_a_suffix_of_several_levels()
    {
        var tree = Tree("site",
            ("site/area1/pumps/P1/motor/rpm", "1450"), ("site/area1/pumps/P1/motor/amps", "3.2"),
            ("site/area1/pumps/P2/motor/rpm", "1400"), ("site/area1/pumps/P2/motor/amps", "3.0"),
            ("site/area1/pumps/P3/motor/rpm", "0"), ("site/area1/pumps/P3/motor/amps", "0"));

        var s = Assert.Single(Suggest(tree));
        Assert.Equal("site_area1_pumps", s.Template.TemplateId);
        Assert.Equal(["P1", "P2", "P3"], s.StationValues);
        Assert.Contains(s.Template.Variables, v => v.Name == "motor.rpm" && v.Topic == "site/area1/pumps/{station}/motor/rpm");
    }

    [Fact]
    public void One_value_per_station_gives_a_template_with_one_variable()
    {
        var tree = Tree("sensors", ("sensors/T1", "20.5"), ("sensors/T2", "21"), ("sensors/T3", "19.9"));
        var t = Assert.Single(Suggest(tree)).Template;
        var v = Assert.Single(t.Variables);
        Assert.Equal(("value", "sensors/{station}", VariableDataType.Double), (v.Name, v.Topic, v.DataType));
        Assert.Equal(["T1", "T2", "T3"], t.Stations);
    }

    [Fact]
    public void A_plant_of_150_stations_with_200_tags_gives_one_template()
    {
        var explorer = new TopicExplorer("plant", new ExplorerOptions { MaxTopics = 100_000 });
        for (var s = 0; s < 150; s++)
        for (var v = 0; v < 200; v++)
            explorer.OnMessage($"plant/st{s:000}/tag{v}", new ReadOnlySequence<byte>("1.5"u8.ToArray()), retained: true);

        var watch = System.Diagnostics.Stopwatch.StartNew();
        var suggestion = Assert.Single(Suggest(explorer.BuildTree()));
        Console.WriteLine($"Suggestions for 30,000 topics in {watch.ElapsedMilliseconds} ms");
        Assert.Equal(150, suggestion.StationValues.Count);
        Assert.Equal(200, suggestion.Template.Variables.Count);
        Assert.Equal(30_000, suggestion.TopicsCovered);
    }

    [Fact]
    public void Minimum_stations_is_respected()
    {
        var tree = Tree("plant", ("plant/st01/temp", "1"), ("plant/st02/temp", "1"));
        Assert.Single(Suggest(tree, min: 2));
        Assert.Empty(Suggest(tree, min: 3));
    }

    [Fact]
    public void Binary_payloads_are_not_proposed()
    {
        var explorer = new TopicExplorer("spb", new ExplorerOptions());
        foreach (var topic in new[] { "spb/n1/data", "spb/n2/data" })
            explorer.OnMessage(topic, new ReadOnlySequence<byte>([0xFF, 0xFE, 0x00, 0x81]), retained: false);
        Assert.Empty(Suggest(explorer.BuildTree()));
    }

    [Fact]
    public void Proposed_template_round_trips_through_json()
    {
        var tree = Tree("plant", ("plant/st01/data", """{ "p": 1.5, "ts": 1765706400000 }"""), ("plant/st02/data", """{ "p": 2 }"""));
        var t = Assert.Single(Suggest(tree)).Template;

        var json = ConfigLoader.ToJson(t);
        Assert.Contains("\"templateId\": \"plant\"", json);
        Assert.Contains("\"dataType\": \"Double\"", json);

        var back = ConfigLoader.ParseTemplate(json);
        Assert.Equal(t.Variables.Select(v => (v.Name, v.Topic, v.JsonPath, v.TimestampPath)),
            back.Variables.Select(v => (v.Name, v.Topic, v.JsonPath, v.TimestampPath)));
        Assert.Equal(["st01", "st02"], back.Stations);
    }

    [Fact]
    public void Suggestion_options_are_validated()
    {
        Assert.True(new ExplorerOptions().SuggestTemplates);
        var errors = Assert.Throws<DriverConfigException>(() =>
            ConfigLoader.Validate(new DriverConfig { Broker = { Host = "h" }, Explorer = { MinTemplateStations = 1, MaxSuggestedTemplates = 0 } })).Errors;
        Assert.Contains(errors, e => e.Contains("minTemplateStations"));
        Assert.Contains(errors, e => e.Contains("maxSuggestedTemplates"));
    }
}

public class TemplateSuggestionDriverTests : IAsyncLifetime
{
    private TestBroker _broker = null!;

    public async Task InitializeAsync() => _broker = await TestBroker.StartAsync();

    public async Task DisposeAsync() => await _broker.DisposeAsync();

    [Fact]
    public async Task Browse_proposes_a_template_that_reads_the_stations()
    {
        foreach (var st in new[] { "st01", "st02", "st03" })
        {
            await _broker.PublishAsync($"plant/{st}/temp", "21.5", retain: true);
            await _broker.PublishAsync($"plant/{st}/data", """{ "p": 1.2, "ts": "2026-12-14T10:00:00Z" }""", retain: true);
        }

        await using var driver = MqttDriverFactory.Create(_broker.Config(c => c.Explorer.ListenMs = 500));
        await driver.ConnectAsync();
        var browse = await driver.BrowseAsync("plant");

        var suggestion = Assert.Single(browse.SuggestedTemplates);
        Assert.Equal(["st01", "st02", "st03"], suggestion.StationValues);

        await driver.AddTemplateAsync(suggestion.Template);
        StationReadResult result = null!;
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            result = await driver.ReadStationAsync("st02");
            if (result.Values.All(v => v.Quality == Quality.Good))
                break;
            await Task.Delay(20);
        }
        Assert.All(result.Values, v => Assert.Equal(Quality.Good, v.Quality));
        Assert.Equal(1.2, result.Values.Single(v => v.Name == "data.p").Value);
    }

    [Fact]
    public async Task Suggestions_can_be_turned_off()
    {
        await _broker.PublishAsync("plant/st01/temp", "1", retain: true);
        await _broker.PublishAsync("plant/st02/temp", "1", retain: true);
        await using var driver = MqttDriverFactory.Create(_broker.Config(c =>
        {
            c.Explorer.ListenMs = 300;
            c.Explorer.SuggestTemplates = false;
        }));
        await driver.ConnectAsync();
        Assert.Empty((await driver.BrowseAsync("plant")).SuggestedTemplates);
    }
}
