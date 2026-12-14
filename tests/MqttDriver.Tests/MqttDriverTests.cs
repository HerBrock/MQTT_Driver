using System.Collections.Concurrent;
using MqttDriver.Configuration;

namespace MqttDriver.Tests;

// These tests start a real MQTT broker inside the test process (TestBroker) and talk to it over TCP.
public class MqttDriverTests : IAsyncLifetime
{
    private TestBroker _broker = null!;

    public async Task InitializeAsync() => _broker = await TestBroker.StartAsync();

    public async Task DisposeAsync() => await _broker.DisposeAsync();

    private static StationDefinition Station(string id = "EST01") => ConfigLoader.ParseStation($$"""
        {
          "stationId": "{{id}}",
          "variables": [
            { "name": "Temperature", "topic": "plant/{{id}}/temp",  "dataType": "Double" },
            { "name": "Running",     "topic": "plant/{{id}}/run",   "dataType": "Boolean" },
            { "name": "Pressure",    "topic": "plant/{{id}}/data",  "dataType": "Double", "jsonPath": "$.p", "timestampPath": "$.ts" },
            { "name": "Alarm",       "topic": "plant/{{id}}/data",  "dataType": "Boolean", "jsonPath": "$.alarm" }
          ]
        }
        """);

    /// <summary>Repeats a check until it passes or the time is up. MQTT is asynchronous, so values arrive "soon".</summary>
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

    private static async Task<VariableValue> WaitForGood(IMqttDriver driver, StationDefinition station, string name)
    {
        VariableValue? value = null;
        await WaitUntil(async () =>
        {
            var result = await driver.ReadStationAsync(station);
            value = result.Values.Single(v => v.Name == name);
            return value.Quality == Quality.Good;
        });
        return value!;
    }

    [Fact]
    public async Task Connect_and_disconnect_change_the_state()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        var states = new List<DriverState>();
        driver.StateChanged += (_, s) => states.Add(s);

        await driver.ConnectAsync();
        Assert.Equal(DriverState.Connected, driver.State);

        await driver.DisconnectAsync();
        Assert.Equal(DriverState.Disconnected, driver.State);
        Assert.Equal([DriverState.Connecting, DriverState.Connected, DriverState.Disconnected], states);
    }

    [Fact]
    public async Task Retained_values_are_read_right_after_connecting()
    {
        await _broker.PublishAsync("plant/EST01/temp", "21.5", retain: true);
        await _broker.PublishAsync("plant/EST01/run", "true", retain: true);
        await _broker.PublishAsync("plant/EST01/data", """{ "p": 1.25, "alarm": false, "ts": "2026-12-14T10:00:00Z" }""", retain: true);

        await using var driver = MqttDriverFactory.Create(_broker.Config());
        var station = Station();
        await driver.AddStationAsync(station);
        await driver.ConnectAsync();

        var temp = await WaitForGood(driver, station, "Temperature");
        var pressure = await WaitForGood(driver, station, "Pressure");
        var running = await WaitForGood(driver, station, "Running");
        var alarm = await WaitForGood(driver, station, "Alarm");

        Assert.Equal(21.5, temp.Value);
        Assert.Equal(true, running.Value);
        Assert.Equal(1.25, pressure.Value);
        Assert.Equal(false, alarm.Value);
        Assert.Equal(new DateTime(2026, 12, 14, 10, 0, 0, DateTimeKind.Utc), pressure.SourceTimestamp);
        Assert.Null(temp.SourceTimestamp); // no timestampPath: only the arrival time
        Assert.NotNull(temp.ReceivedTimestamp);
    }

    [Fact]
    public async Task AddStationsAsync_registers_many_stations_before_connecting()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        await driver.AddStationsAsync([Station("EST01"), Station("EST02"), Station("EST03")]);
        Assert.Equal(["EST01", "EST02", "EST03"], driver.Stations.Order());

        await driver.ConnectAsync();
        await _broker.PublishAsync("plant/EST03/temp", "7.5");
        Assert.Equal(7.5, (await WaitForGood(driver, Station("EST03"), "Temperature")).Value);
    }

    [Fact]
    public async Task AddStationsAsync_subscribes_when_already_connected()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        await driver.ConnectAsync();
        await driver.AddStationsAsync([Station("EST01"), Station("EST02")]);

        await _broker.PublishAsync("plant/EST01/temp", "1");
        await _broker.PublishAsync("plant/EST02/temp", "2");
        Assert.Equal(1.0, (await WaitForGood(driver, Station("EST01"), "Temperature")).Value);
        Assert.Equal(2.0, (await WaitForGood(driver, Station("EST02"), "Temperature")).Value);
    }

    [Fact]
    public async Task AddStationsAsync_registers_nothing_if_one_station_is_not_valid()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        var bad = new StationDefinition { StationId = "BAD", Variables = [new VariableDefinition { Name = "X", Topic = "" }] };

        var ex = await Assert.ThrowsAsync<DriverConfigException>(() => driver.AddStationsAsync([Station("EST01"), bad]));
        Assert.Contains("BAD", ex.Message);
        Assert.Empty(driver.Stations);
    }

    [Fact]
    public async Task AddStationsAsync_keeps_the_values_of_stations_that_did_not_change()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        await driver.AddStationsAsync([Station("EST01")]);
        await driver.ConnectAsync();
        await _broker.PublishAsync("plant/EST01/temp", "3");
        await WaitForGood(driver, Station("EST01"), "Temperature");

        await driver.AddStationsAsync([Station("EST01"), Station("EST02")]);

        var temp = (await driver.ReadStationAsync("EST01")).Values.Single(v => v.Name == "Temperature");
        Assert.Equal(3.0, temp.Value);
    }

    [Fact]
    public async Task Unregistered_station_is_registered_by_the_first_read()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        await driver.ConnectAsync();
        var station = Station();

        var first = await driver.ReadStationAsync(station);
        Assert.All(first.Values, v => Assert.Equal(VariableStatus.BadNoData, v.Status));
        Assert.Contains("EST01", driver.Stations);

        await _broker.PublishAsync("plant/EST01/temp", "19");
        var temp = await WaitForGood(driver, station, "Temperature");
        Assert.Equal(19.0, temp.Value);
    }

    [Fact]
    public async Task A_bad_variable_does_not_spoil_the_others()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        var station = Station();
        await driver.AddStationAsync(station);
        await driver.ConnectAsync();

        await _broker.PublishAsync("plant/EST01/temp", "hot");          // not a number
        await _broker.PublishAsync("plant/EST01/data", """{ "p": 2 }"""); // no "alarm"

        // The variables of one message are updated one after the other: wait until both of its variables have
        // been decoded, not only the first one, or a read in between sees Alarm still without data.
        await WaitForGood(driver, station, "Pressure");
        await WaitUntil(async () => (await driver.ReadStationAsync(station)).Values.Single(v => v.Name == "Alarm").Status != VariableStatus.BadNoData);
        var values = (await driver.ReadStationAsync(station)).Values.ToDictionary(v => v.Name);

        Assert.Equal(VariableStatus.BadTypeMismatch, values["Temperature"].Status);
        Assert.Contains("hot", values["Temperature"].Error);
        Assert.Equal(VariableStatus.BadPathNotFound, values["Alarm"].Status);
        Assert.Equal(VariableStatus.BadNoData, values["Running"].Status);
        Assert.Equal(Quality.Good, values["Pressure"].Quality);
    }

    [Fact]
    public async Task ValueChanged_is_raised_for_each_variable_of_a_message()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        await driver.AddStationAsync(Station());
        await driver.ConnectAsync();

        var received = new ConcurrentQueue<ValueChangedEventArgs>();
        driver.ValueChanged += (_, e) => received.Enqueue(e);
        // A handler that throws must not stop the driver.
        driver.ValueChanged += (_, _) => throw new InvalidOperationException("boom");

        await _broker.PublishAsync("plant/EST01/data", """{ "p": 3.5, "alarm": true }""");

        await WaitUntil(() => Task.FromResult(received.Count >= 2));
        var byName = received.ToDictionary(e => e.Value.Name);
        Assert.Equal(3.5, byName["Pressure"].Value.Value);
        Assert.Equal(true, byName["Alarm"].Value.Value);
        Assert.All(received, e => Assert.Equal("EST01", e.StationId));
    }

    [Fact]
    public async Task Old_value_becomes_uncertain()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config(c => c.Subscription.StaleAfterMs = 300));
        var station = Station();
        await driver.AddStationAsync(station);
        await driver.ConnectAsync();
        await _broker.PublishAsync("plant/EST01/temp", "20");
        await WaitForGood(driver, station, "Temperature");

        await Task.Delay(500);
        var temp = (await driver.ReadStationAsync(station)).Values.Single(v => v.Name == "Temperature");

        Assert.Equal(Quality.Uncertain, temp.Quality);
        Assert.Equal(VariableStatus.UncertainStale, temp.Status);
        Assert.Equal(20.0, temp.Value); // the last value is still there
    }

    [Fact]
    public async Task Variable_stale_time_overrides_the_driver_one()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config(c => c.Subscription.StaleAfterMs = 300));
        var station = Station();
        station.Variables[0].StaleAfterMs = 60_000;
        await driver.AddStationAsync(station);
        await driver.ConnectAsync();
        await _broker.PublishAsync("plant/EST01/temp", "20");
        await _broker.PublishAsync("plant/EST01/run", "1");
        await WaitForGood(driver, station, "Temperature");
        await WaitForGood(driver, station, "Running");

        await Task.Delay(500);
        var values = (await driver.ReadStationAsync(station)).Values.ToDictionary(v => v.Name);
        Assert.Equal(Quality.Good, values["Temperature"].Quality);
        Assert.Equal(Quality.Uncertain, values["Running"].Quality);
    }

    [Fact]
    public async Task Read_before_connecting_throws()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        var ex = await Assert.ThrowsAsync<DriverNotConnectedException>(() => driver.ReadStationAsync(Station()));
        Assert.Equal(DriverState.Disconnected, ex.State);
    }

    [Fact]
    public async Task Connecting_to_nothing_throws_and_stays_disconnected()
    {
        await _broker.StopAsync();
        await using var driver = MqttDriverFactory.Create(_broker.Config());

        await Assert.ThrowsAnyAsync<Exception>(() => driver.ConnectAsync());
        Assert.Equal(DriverState.Disconnected, driver.State);
        await _broker.RestartAsync();
    }

    [Fact]
    public async Task Removing_a_station_unsubscribes_only_unused_topics()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        await driver.ConnectAsync();
        await driver.AddStationAsync(Station("A"));
        var b = Station("B");
        b.Variables.Add(new VariableDefinition { Name = "Shared", Topic = "plant/A/temp", DataType = VariableDataType.Double });
        await driver.AddStationAsync(b);
        await WaitUntil(() => Task.FromResult(_broker.Subscriptions.Contains("plant/B/temp")));

        await driver.RemoveStationAsync("A");

        await WaitUntil(() => Task.FromResult(!_broker.Subscriptions.Contains("plant/A/run")));
        Assert.Contains("plant/A/temp", _broker.Subscriptions); // still used by B
        Assert.DoesNotContain("A", driver.Stations);
    }

    [Fact]
    public async Task Refused_subscription_is_reported_per_variable()
    {
        _broker.Forbid("plant/EST01/run");
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        var station = Station();
        await driver.AddStationAsync(station);
        await driver.ConnectAsync();

        var running = (await driver.ReadStationAsync(station)).Values.Single(v => v.Name == "Running");
        Assert.Equal(VariableStatus.BadSubscriptionRejected, running.Status);
        Assert.Contains("NotAuthorized", running.Error);
    }

    [Fact]
    public async Task Invalid_station_is_refused()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        var station = new StationDefinition { StationId = "X", Variables = [new VariableDefinition { Name = "A", Topic = "plant/#" }] };
        await Assert.ThrowsAsync<DriverConfigException>(() => driver.AddStationAsync(station));
    }

    [Fact]
    public async Task Reconnects_after_the_broker_restarts_and_subscribes_again()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        var station = Station();
        await driver.AddStationAsync(station);
        await driver.ConnectAsync();
        var states = new ConcurrentQueue<DriverState>();
        driver.StateChanged += (_, s) => states.Enqueue(s);

        await _broker.StopAsync();
        await WaitUntil(() => Task.FromResult(driver.State == DriverState.Reconnecting));

        // While reconnecting, reads still answer from the cache.
        await driver.ReadStationAsync(station);

        await _broker.RestartAsync();
        await WaitUntil(() => Task.FromResult(driver.State == DriverState.Connected), 10_000);
        Assert.Equal([DriverState.Reconnecting, DriverState.Connected], states);

        await _broker.PublishAsync("plant/EST01/temp", "22");
        var temp = await WaitForGood(driver, station, "Temperature");
        Assert.Equal(22.0, temp.Value);
    }

    [Fact]
    public async Task Without_reconnect_a_lost_connection_ends_disconnected()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config(c => c.Reconnect.Enabled = false));
        await driver.ConnectAsync();

        await _broker.StopAsync();
        await WaitUntil(() => Task.FromResult(driver.State == DriverState.Disconnected));
        await _broker.RestartAsync();
    }

    [Fact]
    public async Task Disconnect_during_reconnection_stops_it()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config());
        await driver.ConnectAsync();
        await _broker.StopAsync();
        await WaitUntil(() => Task.FromResult(driver.State == DriverState.Reconnecting));

        await driver.DisconnectAsync();
        Assert.Equal(DriverState.Disconnected, driver.State);

        await _broker.RestartAsync();
        await Task.Delay(1_500);
        Assert.Equal(DriverState.Disconnected, driver.State); // it did not come back by itself
    }

    [Fact]
    public async Task Works_with_mqtt_3_1_1()
    {
        await _broker.PublishAsync("plant/EST01/temp", "18", retain: true);
        await using var driver = MqttDriverFactory.Create(_broker.Config(c => c.Broker.ProtocolVersion = MqttProtocolVersion.V311));
        var station = Station();
        await driver.ConnectAsync();
        await driver.AddStationAsync(station);

        var temp = await WaitForGood(driver, station, "Temperature");
        Assert.Equal(18.0, temp.Value);
    }

    [Fact]
    public async Task Password_comes_from_the_environment()
    {
        var name = $"MQTT_DRIVER_TEST_{Guid.NewGuid():N}";
        Environment.SetEnvironmentVariable(name, "pw");
        try
        {
            await using var driver = MqttDriverFactory.Create(_broker.Config(c =>
            {
                c.Authentication.Type = AuthenticationType.UserName;
                c.Authentication.UserName = "u";
                c.Authentication.Password = new SecretReference { Source = SecretSource.Environment, Name = name };
            }));
            await driver.ConnectAsync();
            Assert.Equal(DriverState.Connected, driver.State);
        }
        finally
        {
            Environment.SetEnvironmentVariable(name, null);
        }
    }

    [Fact]
    public async Task Missing_password_variable_fails_on_connect()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config(c =>
        {
            c.Authentication.Type = AuthenticationType.UserName;
            c.Authentication.UserName = "u";
            c.Authentication.Password = new SecretReference { Source = SecretSource.Environment, Name = "MQTT_DRIVER_TEST_NOT_SET" };
        }));
        await Assert.ThrowsAsync<DriverConfigException>(() => driver.ConnectAsync());
        Assert.Equal(DriverState.Disconnected, driver.State);
    }

    [Fact]
    public void Factory_validates_the_config()
    {
        Assert.Throws<DriverConfigException>(() => MqttDriverFactory.Create(new DriverConfig()));
    }
}
