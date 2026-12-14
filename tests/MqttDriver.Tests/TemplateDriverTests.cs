using System.Collections.Concurrent;
using MqttDriver.Configuration;

namespace MqttDriver.Tests;

// Templates against the in-process broker: explicit lists, discovery, filters and limits.
public class TemplateDriverTests : IAsyncLifetime
{
    private TestBroker _broker = null!;

    public async Task InitializeAsync() => _broker = await TestBroker.StartAsync();

    public async Task DisposeAsync() => await _broker.DisposeAsync();

    private static TemplateDefinition Template(Action<TemplateDefinition>? change = null)
    {
        var t = ConfigLoader.ParseTemplate("""
            {
              "templateId": "Pump",
              "variables": [
                { "name": "Temperature", "topic": "plant/{station}/temp", "dataType": "Double" },
                { "name": "Pressure",    "topic": "plant/{station}/data", "dataType": "Double", "jsonPath": "$.p" },
                { "name": "Alarm",       "topic": "plant/{station}/data", "dataType": "Boolean", "jsonPath": "$.alarm" }
              ],
              "stations": [ "st01" ]
            }
            """);
        change?.Invoke(t);
        ConfigLoader.Validate(t);
        return t;
    }

    private static void Discover(TemplateDefinition t, int max = 1000, string[]? include = null, string[]? exclude = null)
    {
        t.Stations = [];
        t.Discovery = new DiscoveryOptions { Enabled = true, MaxStations = max, Include = [.. include ?? []], Exclude = [.. exclude ?? []] };
    }

    private static async Task WaitUntil(Func<Task<bool>> condition, int timeoutMs = 5_000)
    {
        var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
        while (!await condition())
        {
            if (DateTime.UtcNow > deadline)
                Assert.Fail("The condition was not met in time.");
            await Task.Delay(20);
        }
    }

    private HashSet<string> BrokerSubscriptions()
    {
        lock (_broker.Subscriptions)
            return [.. _broker.Subscriptions];
    }

    [Fact]
    public async Task Listed_stations_are_created_and_read_by_id()
    {
        await _broker.PublishAsync("plant/st01/temp", "21.5", retain: true);
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        await driver.AddTemplateAsync(Template(t => t.Stations = ["st01", "st02"]));
        await driver.ConnectAsync();

        Assert.Equal(["Pump"], driver.Templates);
        Assert.Equal(["st01", "st02"], driver.Stations.Order());
        Assert.Equal("plant/st02/temp", driver.GetStation("st02")!.Variables[0].Topic);

        await WaitUntil(async () => (await driver.ReadStationAsync("st01")).Values[0].Quality == Quality.Good);
        var st02 = await driver.ReadStationAsync("st02");
        Assert.All(st02.Values, v => Assert.Equal(VariableStatus.BadNoData, v.Status));

        // Without discovery, the subscriptions are the exact topics.
        await WaitUntil(() => Task.FromResult(BrokerSubscriptions().SetEquals(
            ["plant/st01/temp", "plant/st01/data", "plant/st02/temp", "plant/st02/data"])));
    }

    [Fact]
    public async Task Reading_an_unknown_id_throws()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        await driver.ConnectAsync();
        await Assert.ThrowsAsync<KeyNotFoundException>(() => driver.ReadStationAsync("nope"));
    }

    [Fact]
    public async Task Discovery_creates_stations_from_messages_with_wildcard_subscriptions()
    {
        await _broker.PublishAsync("plant/st01/temp", "20.0", retain: true);
        await _broker.PublishAsync("plant/st02/data", """{ "p": 1.5, "alarm": true }""", retain: true);

        await using var driver = MqttDriverFactory.Create(_broker.Config());
        var discovered = new ConcurrentQueue<StationDiscoveredEventArgs>();
        var order = new ConcurrentQueue<string>();
        driver.StationDiscovered += (_, e) => { discovered.Enqueue(e); order.Enqueue("discovered " + e.Station.StationId); };
        driver.ValueChanged += (_, e) => order.Enqueue("value " + e.StationId);

        var template = Template(t => Discover(t));
        await driver.AddTemplateAsync(template);
        await driver.ConnectAsync();

        await WaitUntil(() => Task.FromResult(discovered.Count == 2));
        Assert.Equal(["st01", "st02"], driver.Stations.Order());
        Assert.All(discovered, e => Assert.Equal("Pump", e.TemplateId));
        Assert.Equal("discovered st01", order.First(o => o.EndsWith("st01")));

        // Two wildcard subscriptions, whatever the number of stations; never the exact topics.
        Assert.True(BrokerSubscriptions().SetEquals(["plant/+/temp", "plant/+/data"]));

        // StationDiscovered comes before the value is stored: wait for it.
        StationReadResult st02 = null!;
        await WaitUntil(async () => (st02 = await driver.ReadStationAsync("st02")).Values.All(v => v.Quality == Quality.Good || v.Name == "Temperature"));
        Assert.Equal(1.5, st02.Values.Single(v => v.Name == "Pressure").Value);
        Assert.Equal(true, st02.Values.Single(v => v.Name == "Alarm").Value);

        // A station that appears later is discovered live.
        await _broker.PublishAsync("plant/st03/temp", "19.0");
        await WaitUntil(async () => driver.Stations.Contains("st03")
                                    && (await driver.ReadStationAsync("st03")).Values[0].Quality == Quality.Good);
    }

    [Fact]
    public async Task Discovery_applies_include_exclude_and_the_station_limit()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        var template = Template(t => Discover(t, max: 2, include: ["st*"], exclude: ["st9*"]));
        await driver.AddTemplateAsync(template);
        await driver.ConnectAsync();

        foreach (var station in new[] { "other", "st90", "st01", "st02", "st03" })
            await _broker.PublishAsync($"plant/{station}/temp", "1");
        await _broker.PublishAsync("plant/st01/unknown/deeper", "1"); // not a template topic
        // Wait for the messages on slow machines, then a little more to see that no further station appears.
        await WaitUntil(() => Task.FromResult(driver.Stations.Count >= 2));
        await Task.Delay(300);

        Assert.Equal(["st01", "st02"], driver.Stations.Order());
    }

    [Fact]
    public async Task Listed_stations_and_discovery_work_together_without_duplicate_subscriptions()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        var template = Template(t => t.Discovery = new DiscoveryOptions { Enabled = true });
        await driver.AddTemplateAsync(template);
        // A station added directly whose topic the discovery filter already covers.
        await driver.AddStationAsync(new StationDefinition
        {
            StationId = "Manual",
            Variables = [new VariableDefinition { Name = "T", Topic = "plant/manual/temp", DataType = VariableDataType.Double }]
        });
        await driver.ConnectAsync();

        Assert.True(BrokerSubscriptions().SetEquals(["plant/+/temp", "plant/+/data"]));

        var changes = new ConcurrentQueue<ValueChangedEventArgs>();
        driver.ValueChanged += (_, e) => changes.Enqueue(e);
        await _broker.PublishAsync("plant/st01/temp", "5");
        await _broker.PublishAsync("plant/manual/temp", "6");
        await WaitUntil(() => Task.FromResult(changes.Count >= 2));
        await Task.Delay(200);

        // The manual station keeps its id and is fed by the filter; each message arrives once.
        Assert.Equal(["Manual", "st01"], driver.Stations.Order(StringComparer.Ordinal));
        Assert.Equal(1, changes.Count(c => c.StationId == "st01"));
        Assert.Equal(1, changes.Count(c => c.StationId == "Manual"));
    }

    [Fact]
    public async Task Removing_a_template_removes_its_stations_and_subscriptions()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        await driver.AddTemplateAsync(Template(t => t.Discovery = new DiscoveryOptions { Enabled = true }));
        await driver.ConnectAsync();
        await _broker.PublishAsync("plant/st05/temp", "1");
        await WaitUntil(() => Task.FromResult(driver.Stations.Count == 2));

        await driver.RemoveTemplateAsync("Pump");

        Assert.Empty(driver.Stations);
        Assert.Empty(driver.Templates);
        await WaitUntil(() => Task.FromResult(BrokerSubscriptions().Count == 0));
    }

    [Fact]
    public async Task A_removed_discovered_station_is_not_discovered_again()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        await driver.AddTemplateAsync(Template(t => Discover(t)));
        await driver.ConnectAsync();
        await _broker.PublishAsync("plant/st07/temp", "1");
        await WaitUntil(() => Task.FromResult(driver.Stations.Contains("st07")));

        await driver.RemoveStationAsync("st07");
        await _broker.PublishAsync("plant/st07/temp", "2");
        await Task.Delay(300);
        Assert.Empty(driver.Stations);

        // The wildcard subscriptions stay: they belong to the template.
        Assert.True(BrokerSubscriptions().SetEquals(["plant/+/temp", "plant/+/data"]));
    }

    [Fact]
    public async Task Replacing_a_template_replaces_its_stations()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        await driver.AddTemplateAsync(Template(t => t.Stations = ["st01", "st02"]));
        await driver.ConnectAsync();

        await driver.AddTemplateAsync(Template(t => t.Stations = ["st03"]));

        Assert.Equal(["st03"], driver.Stations);
        await WaitUntil(() => Task.FromResult(BrokerSubscriptions().SetEquals(["plant/st03/temp", "plant/st03/data"])));
    }

    [Fact]
    public async Task Discovered_stations_survive_a_reconnection()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        await driver.AddTemplateAsync(Template(t => Discover(t)));
        await driver.ConnectAsync();
        await _broker.PublishAsync("plant/st01/temp", "1");
        await WaitUntil(() => Task.FromResult(driver.Stations.Contains("st01")));

        // Wait until the driver has seen the loss; otherwise "Connected" could still be the old state.
        await _broker.StopAsync();
        await WaitUntil(() => Task.FromResult(driver.State == DriverState.Reconnecting));
        await _broker.RestartAsync();
        await WaitUntil(() => Task.FromResult(driver.State == DriverState.Connected), 10_000);

        await _broker.PublishAsync("plant/st01/temp", "42");
        await WaitUntil(async () => (await driver.ReadStationAsync("st01")).Values[0].Value is 42.0);
        await _broker.PublishAsync("plant/st02/temp", "1");
        await WaitUntil(() => Task.FromResult(driver.Stations.Contains("st02")));
    }

    [Fact]
    public async Task Invalid_template_is_refused()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        await Assert.ThrowsAsync<DriverConfigException>(() => driver.AddTemplateAsync(new TemplateDefinition { TemplateId = "T" }));
        Assert.Empty(driver.Templates);
    }
}
