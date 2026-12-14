using System.Collections.Concurrent;
using MqttDriver.Configuration;
using MqttDriver.Internal.Sparkplug;
using static MqttDriver.Tests.SparkplugEncoder;

namespace MqttDriver.Tests;

// Sparkplug B stations end to end: BIRTH, DATA by alias, DEATH, sequence and bdSeq, templates and validation.
public class SparkplugDriverTests : IAsyncLifetime
{
    private TestBroker _broker = null!;
    private IMqttDriver _driver = null!;

    private const string Node = "spBv1.0/plant/{0}/line1";
    private const string Device = "spBv1.0/plant/{0}/line1/st01";

    public async Task InitializeAsync()
    {
        _broker = await TestBroker.StartAsync();
        _driver = MqttDriverFactory.Create(_broker.Config());
    }

    public async Task DisposeAsync()
    {
        await _driver.DisposeAsync();
        await _broker.DisposeAsync();
    }

    private static StationDefinition Station(string? deviceId = "st01") => new()
    {
        StationId = "ST01",
        Sparkplug = new SparkplugSource { GroupId = "plant", EdgeNodeId = "line1", DeviceId = deviceId },
        Variables =
        [
            new VariableDefinition { Name = "Temperature", Metric = "Sensors/Temperature", DataType = VariableDataType.Double },
            new VariableDefinition { Name = "Running", Metric = "Motor/Running", DataType = VariableDataType.Boolean },
            new VariableDefinition { Name = "Count", Metric = "Counter", DataType = VariableDataType.Int64 }
        ]
    };

    private Task Publish(string format, string type, byte[] payload) => _broker.PublishAsync(string.Format(format, type), payload);

    private static byte[] NBirth(ulong bdSeq, ulong seq = 0) =>
        Payload(seq, Metric("bdSeq", null, SparkplugDataType.Int64, bdSeq), Metric("Node Control/Rebirth", 0, SparkplugDataType.Boolean, false));

    private static byte[] DBirth(ulong seq, double temperature = 21.5) => Payload(seq,
        Metric("Sensors/Temperature", 10, SparkplugDataType.Double, temperature),
        Metric("Motor/Running", 11, SparkplugDataType.Boolean, true),
        Metric("Counter", 12, SparkplugDataType.UInt32, 7u));

    private async Task<VariableValue> WaitFor(StationDefinition station, string name, Func<VariableValue, bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (true)
        {
            var value = (await _driver.ReadStationAsync(station)).Values.Single(v => v.Name == name);
            if (condition(value) || DateTime.UtcNow > deadline)
                return value;
            await Task.Delay(20);
        }
    }

    private async Task<StationDefinition> ConnectedWithStation(StationDefinition? station = null)
    {
        station ??= Station();
        await _driver.AddStationAsync(station);
        await _driver.ConnectAsync();
        return station;
    }

    [Fact]
    public async Task Subscribes_to_the_edge_node_and_the_device()
    {
        await ConnectedWithStation();
        lock (_broker.Subscriptions)
        {
            Assert.Contains("spBv1.0/plant/+/line1", _broker.Subscriptions);
            Assert.Contains("spBv1.0/plant/+/line1/st01", _broker.Subscriptions);
        }
    }

    [Fact]
    public async Task Birth_gives_values_and_data_by_alias_updates_them()
    {
        var station = await ConnectedWithStation();
        await Publish(Node, "NBIRTH", NBirth(1));
        await Publish(Device, "DBIRTH", DBirth(1));

        var temp = await WaitFor(station, "Temperature", v => v.Quality == Quality.Good);
        Assert.Equal(21.5, temp.Value);
        Assert.Equal("spBv1.0/plant/+/line1/st01", temp.Topic);
        Assert.Equal(true, (await WaitFor(station, "Running", v => v.Quality == Quality.Good)).Value);
        Assert.Equal(7L, (await WaitFor(station, "Count", v => v.Quality == Quality.Good)).Value);

        // DATA with the alias only, as edge nodes usually send it, and the metric's own timestamp.
        await Publish(Device, "DDATA", Payload(2, Metric(null, 10, SparkplugDataType.Double, 23.0, timestamp: 1_700_000_001_000)));
        temp = await WaitFor(station, "Temperature", v => Equals(v.Value, 23.0));
        Assert.Equal(23.0, temp.Value);
        Assert.Equal(DateTime.UnixEpoch.AddMilliseconds(1_700_000_001_000), temp.SourceTimestamp);
    }

    [Fact]
    public async Task Value_changes_are_raised()
    {
        var station = await ConnectedWithStation();
        var changes = new ConcurrentQueue<ValueChangedEventArgs>();
        _driver.ValueChanged += (_, e) => changes.Enqueue(e);
        await Publish(Node, "NBIRTH", NBirth(1));
        await Publish(Device, "DBIRTH", DBirth(1));
        await WaitFor(station, "Count", v => v.Quality == Quality.Good);
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (changes.Count < 3 && DateTime.UtcNow < deadline)
            await Task.Delay(20);
        Assert.Equal(["Count", "Running", "Temperature"], changes.Select(c => c.Value.Name).Order());
        Assert.All(changes, c => Assert.Equal("ST01", c.StationId));
    }

    [Fact]
    public async Task Data_without_a_birth_waits_for_the_next_birth()
    {
        var station = await ConnectedWithStation();
        // The driver connected after the BIRTH: aliases are unknown.
        await Publish(Device, "DDATA", Payload(5, Metric(null, 10, SparkplugDataType.Double, 30.0)));
        var temp = await WaitFor(station, "Temperature", v => v.Status == VariableStatus.BadWaitingForBirth);
        Assert.Equal(VariableStatus.BadWaitingForBirth, temp.Status);
        Assert.Equal(Quality.Bad, temp.Quality);

        // A metric sent with its name is read even without a BIRTH.
        await Publish(Device, "DDATA", Payload(6, Metric("Counter", 12, SparkplugDataType.UInt32, 9u)));
        Assert.Equal(9L, (await WaitFor(station, "Count", v => v.Quality == Quality.Good)).Value);

        // The next BIRTH names the aliases.
        await Publish(Node, "NBIRTH", NBirth(2));
        await Publish(Device, "DBIRTH", DBirth(1, temperature: 31.0));
        await Publish(Device, "DDATA", Payload(2, Metric(null, 10, SparkplugDataType.Double, 32.0)));
        Assert.Equal(32.0, (await WaitFor(station, "Temperature", v => Equals(v.Value, 32.0))).Value);
    }

    [Fact]
    public async Task Device_death_makes_its_variables_bad_and_a_new_birth_brings_them_back()
    {
        var station = await ConnectedWithStation();
        await Publish(Node, "NBIRTH", NBirth(1));
        await Publish(Device, "DBIRTH", DBirth(1));
        await WaitFor(station, "Temperature", v => v.Quality == Quality.Good);

        await Publish(Device, "DDEATH", Payload(2));
        var temp = await WaitFor(station, "Temperature", v => v.Status == VariableStatus.BadDeviceOffline);
        Assert.Equal(VariableStatus.BadDeviceOffline, temp.Status);
        Assert.Null(temp.Value);

        await Publish(Device, "DBIRTH", DBirth(3, temperature: 19.0));
        Assert.Equal(19.0, (await WaitFor(station, "Temperature", v => v.Quality == Quality.Good)).Value);
    }

    [Fact]
    public async Task Node_death_takes_its_devices_offline_but_an_old_will_is_ignored()
    {
        var station = await ConnectedWithStation();
        await Publish(Node, "NBIRTH", NBirth(bdSeq: 4));
        await Publish(Device, "DBIRTH", DBirth(1));
        await WaitFor(station, "Temperature", v => v.Quality == Quality.Good);

        // The will message of an earlier session (bdSeq 3): the node is still online.
        await Publish(Node, "NDEATH", Payload(null, Metric("bdSeq", null, SparkplugDataType.Int64, 3UL)));
        await Publish(Device, "DDATA", Payload(2, Metric(null, 10, SparkplugDataType.Double, 22.0)));
        Assert.Equal(22.0, (await WaitFor(station, "Temperature", v => Equals(v.Value, 22.0))).Value);

        await Publish(Node, "NDEATH", Payload(null, Metric("bdSeq", null, SparkplugDataType.Int64, 4UL)));
        var temp = await WaitFor(station, "Temperature", v => v.Status == VariableStatus.BadNodeOffline);
        Assert.Equal(VariableStatus.BadNodeOffline, temp.Status);
        Assert.Equal(VariableStatus.BadNodeOffline, (await WaitFor(station, "Count", v => v.Quality == Quality.Bad)).Status);
    }

    [Fact]
    public async Task Edge_node_metrics_are_read_without_a_device()
    {
        var station = new StationDefinition
        {
            StationId = "LINE1",
            Sparkplug = new SparkplugSource { GroupId = "plant", EdgeNodeId = "line1" },
            Variables = [new VariableDefinition { Name = "Uptime", Metric = "Properties/Uptime", DataType = VariableDataType.Int64 }]
        };
        await ConnectedWithStation(station);
        await Publish(Node, "NBIRTH", Payload(0, Metric("bdSeq", null, SparkplugDataType.Int64, 1UL),
            Metric("Properties/Uptime", 5, SparkplugDataType.Int64, 100L)));
        await Publish(Node, "NDATA", Payload(1, Metric(null, 5, SparkplugDataType.Int64, 160L)));
        Assert.Equal(160L, (await WaitFor(station, "Uptime", v => Equals(v.Value, 160L))).Value);
    }

    [Fact]
    public async Task Historical_and_invalid_messages_do_not_change_values()
    {
        var station = await ConnectedWithStation();
        await Publish(Node, "NBIRTH", NBirth(1));
        await Publish(Device, "DBIRTH", DBirth(1));
        await WaitFor(station, "Temperature", v => v.Quality == Quality.Good);

        await Publish(Device, "DDATA", Payload(2, Metric(null, 10, SparkplugDataType.Double, 99.0, historical: true)));
        await _broker.PublishAsync("spBv1.0/plant/DDATA/line1/st01", [0x12, 0x40, 0x01]); // broken
        await Publish(Device, "DDATA", Payload(3, Metric(null, 11, SparkplugDataType.Boolean, false)));
        await WaitFor(station, "Running", v => Equals(v.Value, false));
        Assert.Equal(21.5, (await _driver.ReadStationAsync(station)).Values.Single(v => v.Name == "Temperature").Value);
        Assert.Equal(DriverState.Connected, _driver.State);
    }

    [Fact]
    public async Task A_template_creates_one_sparkplug_station_per_device()
    {
        var template = new TemplateDefinition
        {
            TemplateId = "Station",
            StationIdFormat = "ST-{station}",
            Sparkplug = new SparkplugSource { GroupId = "plant", EdgeNodeId = "line1", DeviceId = "{station}" },
            Variables = [new VariableDefinition { Name = "Temperature", Metric = "Sensors/Temperature", DataType = VariableDataType.Double }],
            Stations = ["st01", "st02"]
        };
        ConfigLoader.Validate(template);
        await _driver.AddTemplateAsync(template);
        await _driver.ConnectAsync();
        await Publish(Node, "NBIRTH", NBirth(1));
        await _broker.PublishAsync("spBv1.0/plant/DBIRTH/line1/st02", Payload(1, Metric("Sensors/Temperature", 20, SparkplugDataType.Double, 18.0)));

        var deadline = DateTime.UtcNow.AddSeconds(5);
        StationReadResult result;
        do
        {
            result = await _driver.ReadStationAsync("ST-st02");
            await Task.Delay(20);
        } while (result.Values[0].Quality != Quality.Good && DateTime.UtcNow < deadline);
        Assert.Equal(18.0, result.Values[0].Value);
        Assert.Equal(Quality.Bad, (await _driver.ReadStationAsync("ST-st01")).Values[0].Quality);
    }

    // ---------- Validation ----------

    private static string StationErrors(string json) =>
        string.Join('\n', Assert.Throws<DriverConfigException>(() => ConfigLoader.ParseStation(json)).Errors);

    [Fact]
    public void A_sparkplug_station_loads()
    {
        var station = ConfigLoader.ParseStation("""
            { "stationId": "ST01", "sparkplug": { "groupId": "plant", "edgeNodeId": "line1", "deviceId": "st01" },
              "variables": [ { "name": "T", "metric": "Sensors/Temperature", "dataType": "Double" } ] }
            """);
        Assert.Equal("line1", station.Sparkplug!.EdgeNodeId);
        Assert.Equal("Sensors/Temperature", station.Variables[0].Metric);
    }

    [Fact]
    public void Sparkplug_station_rules() =>
        Assert.All(new[] { "sparkplug.groupId", "sparkplug.deviceId", "variables[0].metric is required", "variables[1].topic must be empty", "variables[2]: jsonPath" },
            e => Assert.Contains(e, StationErrors("""
                { "stationId": "S", "sparkplug": { "groupId": "", "edgeNodeId": "n", "deviceId": "a/b" },
                  "variables": [ { "name": "A" },
                                 { "name": "B", "metric": "m", "topic": "x/y" },
                                 { "name": "C", "metric": "m2", "jsonPath": "$.a" } ] }
                """)));

    [Fact]
    public void Metric_needs_a_sparkplug_station() =>
        Assert.Contains("metric is only for Sparkplug stations", StationErrors("""
            { "stationId": "S", "variables": [ { "name": "A", "topic": "a/b", "metric": "m" } ] }
            """));

    [Fact]
    public void Sparkplug_template_rules()
    {
        var errors = string.Join('\n', Assert.Throws<DriverConfigException>(() => ConfigLoader.ParseTemplate("""
            { "templateId": "T", "sparkplug": { "groupId": "g", "edgeNodeId": "{station}", "deviceId": "{station}" },
              "variables": [ { "name": "A", "metric": "m" } ], "stations": ["a"], "discovery": { "enabled": true } }
            """)).Errors);
        Assert.Contains("exactly one of edgeNodeId and deviceId", errors);
    }

    // ---------- Discovery ----------

    private static TemplateDefinition DeviceTemplate(params string[] stations) => new()
    {
        TemplateId = "Pump",
        StationIdFormat = "PUMP-{station}",
        Sparkplug = new SparkplugSource { GroupId = "plant", EdgeNodeId = "line1", DeviceId = "{station}" },
        Variables = [new VariableDefinition { Name = "Temperature", Metric = "Sensors/Temperature", DataType = VariableDataType.Double }],
        Stations = [.. stations],
        Discovery = new DiscoveryOptions { Enabled = true, Exclude = ["test*"] }
    };

    private async Task<StationReadResult> WaitForStation(string id, Func<StationReadResult, bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (true)
        {
            try
            {
                var result = await _driver.ReadStationAsync(id);
                if (condition(result) || DateTime.UtcNow > deadline)
                    return result;
            }
            catch (KeyNotFoundException) when (DateTime.UtcNow < deadline)
            {
            }
            await Task.Delay(20);
        }
    }

    [Fact]
    public async Task Discovery_finds_devices_of_an_edge_node()
    {
        var found = new ConcurrentQueue<StationDiscoveredEventArgs>();
        _driver.StationDiscovered += (_, e) => found.Enqueue(e);
        var template = DeviceTemplate("st01");
        ConfigLoader.Validate(template);
        await _driver.AddTemplateAsync(template);
        await _driver.ConnectAsync();
        lock (_broker.Subscriptions)
        {
            Assert.Contains("spBv1.0/plant/+/line1/+", _broker.Subscriptions);
            Assert.Contains("spBv1.0/plant/+/line1", _broker.Subscriptions);
            Assert.DoesNotContain("spBv1.0/plant/+/line1/st01", _broker.Subscriptions); // covered by the wildcard: no duplicates
        }

        await Publish(Node, "NBIRTH", NBirth(1));
        await _broker.PublishAsync("spBv1.0/plant/DBIRTH/line1/st07", Payload(1, Metric("Sensors/Temperature", 3, SparkplugDataType.Float, 17.5f)));
        await _broker.PublishAsync("spBv1.0/plant/DBIRTH/line1/test01", Payload(2, Metric("Sensors/Temperature", 4, SparkplugDataType.Float, 1f)));
        await _broker.PublishAsync("spBv1.0/plant/DDATA/line1/st07", Payload(3, Metric(null, 3, SparkplugDataType.Float, 18.5f)));

        var result = await WaitForStation("PUMP-st07", r => Equals(r.Values[0].Value, 18.5));
        Assert.Equal(18.5, result.Values[0].Value);
        Assert.Equal("st07", Assert.Single(found).StationValue);
        await Assert.ThrowsAsync<KeyNotFoundException>(() => _driver.ReadStationAsync("PUMP-test01"));
    }

    [Fact]
    public async Task Discovery_by_edge_node()
    {
        var template = new TemplateDefinition
        {
            TemplateId = "Line",
            Sparkplug = new SparkplugSource { GroupId = "plant", EdgeNodeId = "{station}" },
            Variables = [new VariableDefinition { Name = "Uptime", Metric = "Uptime", DataType = VariableDataType.Int64 }],
            Discovery = new DiscoveryOptions { Enabled = true, MaxStations = 1 }
        };
        ConfigLoader.Validate(template);
        await _driver.AddTemplateAsync(template);
        await _driver.ConnectAsync();
        await _broker.PublishAsync("spBv1.0/plant/NBIRTH/line9", Payload(0, Metric("bdSeq", null, SparkplugDataType.Int64, 1UL), Metric("Uptime", 1, SparkplugDataType.Int64, 42L)));
        await _broker.PublishAsync("spBv1.0/plant/NBIRTH/line8", Payload(0, Metric("bdSeq", null, SparkplugDataType.Int64, 1UL), Metric("Uptime", 1, SparkplugDataType.Int64, 43L)));
        Assert.Equal(42L, (await WaitForStation("line9", r => r.Values[0].Quality == Quality.Good)).Values[0].Value);
        await Task.Delay(200);
        await Assert.ThrowsAsync<KeyNotFoundException>(() => _driver.ReadStationAsync("line8")); // maxStations
    }

    // ---------- Explorer ----------

    [Fact]
    public async Task Browsing_lists_sparkplug_devices_and_proposes_a_template()
    {
        var config = _broker.Config(c =>
        {
            c.Explorer.ListenMs = 1_500;
            c.Explorer.MinTemplateStations = 2;
        });
        await using var driver = MqttDriverFactory.Create(config);
        await driver.ConnectAsync();
        var browse = driver.BrowseAsync("spBv1.0");
        await Task.Delay(300);
        await Publish(Node, "NBIRTH", NBirth(1));
        foreach (var (device, seq) in new[] { ("st01", 1UL), ("st02", 2UL), ("st03", 3UL) })
            await _broker.PublishAsync($"spBv1.0/plant/DBIRTH/line1/{device}", DBirth(seq));
        await _broker.PublishAsync("spBv1.0/plant/DDATA/line1/st03", Payload(4, Metric(null, 10, SparkplugDataType.Double, 25.0), Metric(null, 99, SparkplugDataType.Int32, 1)));
        await _broker.PublishAsync("spBv1.0/plant/DDEATH/line1/st02", Payload(5));
        var result = await browse;

        var st03 = result.SparkplugDevices.Single(d => d.DeviceId == "st03");
        Assert.True(st03.Online);
        Assert.True(st03.BirthSeen);
        Assert.Equal(1, st03.UnnamedAliases);
        Assert.Equal(["Counter", "Motor/Running", "Sensors/Temperature"], st03.Metrics.Select(m => m.Name));
        var temperature = st03.Metrics.Single(m => m.Name == "Sensors/Temperature");
        Assert.Equal("Double", temperature.SparkplugType);
        Assert.Equal(VariableDataType.Double, temperature.SuggestedDataType);
        Assert.Equal("25", temperature.SampleValue);
        Assert.Equal(VariableDataType.Int64, st03.Metrics.Single(m => m.Name == "Counter").SuggestedDataType);
        Assert.False(result.SparkplugDevices.Single(d => d.DeviceId == "st02").Online);
        Assert.DoesNotContain(result.SparkplugDevices.Single(d => d.DeviceId is null).Metrics, m => m.Name == "bdSeq");

        var node = FindNode(result.Root, "spBv1.0/plant/DBIRTH/line1/st01");
        Assert.Equal(PayloadKind.Sparkplug, node.Kind);
        Assert.Null(node.SamplePayload);

        var suggestion = Assert.Single(result.SuggestedTemplates);
        Assert.Equal("{station}", suggestion.Template.Sparkplug!.DeviceId);
        Assert.Equal(["st01", "st02", "st03"], suggestion.StationValues);
        Assert.Equal(3, suggestion.Template.Variables.Count);
        ConfigLoader.Validate(suggestion.Template);

        var station = st03.ToStation("ST03");
        ConfigLoader.Validate(station);
        Assert.Equal("Sensors/Temperature", station.Variables[2].Metric);
    }

    private static TopicNode FindNode(TopicNode node, string topic) =>
        node.Topic == topic ? node : node.Children.Select(c => FindNode(c, topic)).FirstOrDefault(n => n is not null)!;

    // ---------- Rebirth requests ----------

    private List<(string Topic, byte[] Payload)> Published()
    {
        lock (_broker.PublishedByClients)
            return [.. _broker.PublishedByClients];
    }

    private async Task<IMqttDriver> DriverWithRebirth(bool allow, int intervalMs = 60_000)
    {
        var driver = MqttDriverFactory.Create(_broker.Config(c =>
        {
            c.Sparkplug.AllowRebirthRequests = allow;
            c.Sparkplug.RebirthMinIntervalMs = intervalMs;
        }));
        await driver.AddStationAsync(Station());
        await driver.ConnectAsync();
        return driver;
    }

    [Fact]
    public async Task By_default_the_driver_never_publishes()
    {
        await using var driver = await DriverWithRebirth(allow: false);
        await Publish(Device, "DDATA", Payload(5, Metric(null, 10, SparkplugDataType.Double, 30.0)));
        await Publish(Device, "DDATA", Payload(9, Metric(null, 10, SparkplugDataType.Double, 31.0))); // gap
        await Task.Delay(300);
        Assert.Empty(Published());
    }

    [Fact]
    public async Task Unknown_aliases_trigger_one_rebirth_request()
    {
        await using var driver = await DriverWithRebirth(allow: true);
        await Publish(Device, "DDATA", Payload(5, Metric(null, 10, SparkplugDataType.Double, 30.0)));
        await Publish(Device, "DDATA", Payload(6, Metric(null, 10, SparkplugDataType.Double, 31.0)));
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (Published().Count == 0 && DateTime.UtcNow < deadline)
            await Task.Delay(20);
        await Task.Delay(200);

        var (topic, payload) = Assert.Single(Published()); // the second DATA is within the minimum interval
        Assert.Equal("spBv1.0/plant/NCMD/line1", topic);
        var metric = SparkplugDecoder.Decode(payload).Metrics.Single();
        Assert.Equal("Node Control/Rebirth", metric.Name);
        Assert.Equal(SparkplugDataType.Boolean, metric.DataType);
        Assert.Equal(true, metric.Value);
    }

    [Fact]
    public async Task Lost_messages_trigger_a_rebirth_request_again_after_the_interval()
    {
        await using var driver = await DriverWithRebirth(allow: true, intervalMs: 1_000);
        await Publish(Node, "NBIRTH", NBirth(1));
        await Publish(Device, "DBIRTH", DBirth(1));
        await Publish(Device, "DDATA", Payload(5, Metric(null, 10, SparkplugDataType.Double, 22.0))); // 2..4 lost
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (Published().Count == 0 && DateTime.UtcNow < deadline)
            await Task.Delay(20);
        Assert.Single(Published());

        await Task.Delay(1_100);
        await Publish(Device, "DDATA", Payload(9, Metric(null, 10, SparkplugDataType.Double, 23.0))); // 6..8 lost
        deadline = DateTime.UtcNow.AddSeconds(5);
        while (Published().Count < 2 && DateTime.UtcNow < deadline)
            await Task.Delay(20);
        Assert.Equal(2, Published().Count);
    }

    [Fact]
    public void Rebirth_interval_is_checked() =>
        Assert.Contains("rebirthMinIntervalMs", string.Join('\n', Assert.Throws<DriverConfigException>(() =>
            ConfigLoader.ParseDriverConfig("""{ "broker": { "host": "h" }, "sparkplug": { "allowRebirthRequests": true, "rebirthMinIntervalMs": 10 } }""")).Errors));
}
