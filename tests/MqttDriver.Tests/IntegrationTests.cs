using MqttDriver.Configuration;

namespace MqttDriver.Tests;

/// <summary>
/// A test that runs only when the environment variable <c>MQTT_DRIVER_INTEGRATION_BROKER</c> names a broker
/// (<c>host</c> or <c>host:port</c>) where the MQTT test server's simulator is publishing. Otherwise it is skipped,
/// as in GitHub Actions, where the test server is not available.
/// </summary>
public sealed class IntegrationFactAttribute : FactAttribute
{
    public const string Variable = "MQTT_DRIVER_INTEGRATION_BROKER";

    public IntegrationFactAttribute()
    {
        if (string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(Variable)))
            Skip = $"Set {Variable}=host[:port] with the MQTT test server running to run integration tests.";
    }
}

// Against the real test server (broker + simulator), with the example files of the repository.
// Run:  MQTT_DRIVER_INTEGRATION_BROKER=localhost:1883 dotnet test --filter Category=Integration
[Trait("Category", "Integration")]
public class IntegrationTests
{
    private static string ExamplesPath(params string[] parts)
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !Directory.Exists(Path.Combine(dir.FullName, "examples")))
            dir = dir.Parent;
        Assert.NotNull(dir);
        return Path.Combine([dir.FullName, "examples", .. parts]);
    }

    private static DriverConfig Config()
    {
        var target = Environment.GetEnvironmentVariable(IntegrationFactAttribute.Variable)!.Trim();
        var colon = target.LastIndexOf(':');
        var config = ConfigLoader.LoadDriverConfig(ExamplesPath("config.json"));
        config.Broker.Host = colon > 0 ? target[..colon] : target;
        config.Broker.Port = colon > 0 ? int.Parse(target[(colon + 1)..]) : 1883;
        config.ClientId = $"mqtt-driver-it-{Guid.NewGuid():N}"[..30];
        config.Explorer.ListenMs = 3_000;
        return config;
    }

    // The simulator publishes every second by default; ST02 is not retained, so give it a few intervals.
    private static async Task<StationReadResult> ReadUntil(IMqttDriver driver, string stationId, Func<VariableValue, bool> done, int timeoutMs = 10_000)
    {
        var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
        StationReadResult result;
        do
        {
            await Task.Delay(100);
            result = await driver.ReadStationAsync(stationId);
        } while (!result.Values.All(done) && DateTime.UtcNow < deadline);
        return result;
    }

    [IntegrationFact]
    public async Task Example_stations_read_good_values()
    {
        await using var driver = MqttDriverFactory.Create(Config());
        foreach (var file in new[] { "EST01.json", "EST02.json", "EST03.json" })
            await driver.AddStationAsync(ConfigLoader.LoadStation(ExamplesPath("stations", file)));
        await driver.ConnectAsync();

        var st01 = await ReadUntil(driver, "EST01", v => v.Quality == Quality.Good);
        Assert.All(st01.Values, v => Assert.Equal(Quality.Good, v.Quality));
        Assert.IsType<double>(st01.Values.Single(v => v.Name == "Temperature").Value);
        Assert.IsType<long>(st01.Values.Single(v => v.Name == "Counter").Value);

        var st02 = await ReadUntil(driver, "EST02", v => v.Quality == Quality.Good);
        Assert.All(st02.Values, v => Assert.Equal(Quality.Good, v.Quality));
        Assert.All(st02.Values, v => Assert.NotNull(v.SourceTimestamp));

        var st03 = await ReadUntil(driver, "EST03", v => v.Name == "DoesNotExist" || v.Quality == Quality.Good);
        Assert.Equal("m", st03.Values.Single(v => v.Name == "LevelUnit").Value);
        Assert.Equal(VariableStatus.BadNoData, st03.Values.Single(v => v.Name == "DoesNotExist").Status);
    }

    [IntegrationFact]
    public async Task Browse_finds_the_simulator_topics()
    {
        await using var driver = MqttDriverFactory.Create(Config());
        await driver.ConnectAsync();
        var result = await driver.BrowseAsync("plant");

        Assert.True(result.TopicCount >= 7, $"Only {result.TopicCount} topics found");
        var all = Flatten(result.Root).Where(n => n.HasMessages).ToDictionary(n => n.Topic);
        Assert.Equal(PayloadKind.Number, all["plant/st01/temperature"].Kind);
        Assert.Contains("$.pressure", all["plant/st02/data"].JsonPaths);
        Assert.Equal("online", all["plant/simulator/status"].SamplePayload);
        // Every station of the simulator has different topics: no template to propose.
        Assert.Empty(result.SuggestedTemplates);

        static IEnumerable<TopicNode> Flatten(TopicNode node) => node.Children.SelectMany(Flatten).Prepend(node);
    }

    [IntegrationFact]
    public async Task Example_template_discovers_st01()
    {
        var template = ConfigLoader.LoadTemplate(ExamplesPath("templates", "TextStation.json"));
        template.Stations = []; // discovery only

        await using var driver = MqttDriverFactory.Create(Config());
        var discovered = new TaskCompletionSource<string>();
        driver.StationDiscovered += (_, e) => discovered.TrySetResult(e.Station.StationId);
        await driver.AddTemplateAsync(template);
        await driver.ConnectAsync();

        Assert.Equal("TXT-st01", await discovered.Task.WaitAsync(TimeSpan.FromSeconds(10)));
        var st01 = await ReadUntil(driver, "TXT-st01", v => v.Quality == Quality.Good);
        Assert.All(st01.Values, v => Assert.Equal(Quality.Good, v.Quality));
    }
}
