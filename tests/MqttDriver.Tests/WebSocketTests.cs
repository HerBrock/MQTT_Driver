using MqttDriver.Configuration;

namespace MqttDriver.Tests;

// The driver over WebSocket: ws:// and wss:// (TLS), against a broker hosted by ASP.NET Core.
public class WebSocketTests(TestCertificates certs) : IClassFixture<TestCertificates>
{
    private static StationDefinition Station() => new()
    {
        StationId = "WS1",
        Variables =
        [
            new VariableDefinition { Name = "Temp", Topic = "ws/st01/temp", DataType = VariableDataType.Double },
            new VariableDefinition { Name = "Flow", Topic = "ws/st01/data", DataType = VariableDataType.Double, JsonPath = "$.flow" }
        ]
    };

    private static async Task<StationReadResult> ReadGood(IMqttDriver driver, StationDefinition station)
    {
        StationReadResult result = null!;
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            result = await driver.ReadStationAsync(station);
            if (result.Values.All(v => v.Quality == Quality.Good))
                break;
            await Task.Delay(20);
        }
        return result;
    }

    [Theory]
    [InlineData(MqttProtocolVersion.V500)]
    [InlineData(MqttProtocolVersion.V311)]
    public async Task Reads_over_plain_websocket(MqttProtocolVersion version)
    {
        await using var broker = await WebSocketBroker.StartAsync();
        await broker.PublishAsync("ws/st01/temp", "18.5", retain: true);
        await broker.PublishAsync("ws/st01/data", """{ "flow": 42.5 }""", retain: true);

        await using var driver = MqttDriverFactory.Create(broker.Config(c => c.Broker.ProtocolVersion = version));
        var station = Station();
        await driver.AddStationAsync(station);
        await driver.ConnectAsync();

        var result = await ReadGood(driver, station);
        Assert.Equal([18.5, 42.5], result.Values.Select(v => v.Value));

        // Live values arrive too, not only retained ones.
        var changed = new TaskCompletionSource<VariableValue>();
        driver.ValueChanged += (_, e) => changed.TrySetResult(e.Value);
        await broker.PublishAsync("ws/st01/temp", "19");
        Assert.Equal(19.0, (await changed.Task.WaitAsync(TimeSpan.FromSeconds(5))).Value);
    }

    [Fact]
    public async Task Reads_over_secure_websocket_with_a_private_ca()
    {
        await using var broker = await WebSocketBroker.StartAsync(certs);
        await broker.PublishAsync("ws/st01/temp", "18.5", retain: true);
        await broker.PublishAsync("ws/st01/data", """{ "flow": 1 }""", retain: true);

        await using var driver = MqttDriverFactory.Create(broker.Config(c =>
        {
            c.Tls.Enabled = true;
            c.Tls.CaCertificatePath = certs.CaPath;
        }));
        var station = Station();
        await driver.AddStationAsync(station);
        await driver.ConnectAsync();
        Assert.All((await ReadGood(driver, station)).Values, v => Assert.Equal(Quality.Good, v.Quality));
    }

    [Fact]
    public async Task Secure_websocket_refuses_an_untrusted_broker()
    {
        await using var broker = await WebSocketBroker.StartAsync(certs);
        await using var driver = MqttDriverFactory.Create(broker.Config(c => c.Tls.Enabled = true));
        await Assert.ThrowsAnyAsync<Exception>(() => driver.ConnectAsync());
        Assert.Equal(DriverState.Disconnected, driver.State);
    }

    [Fact]
    public async Task A_custom_path_is_used()
    {
        await using var broker = await WebSocketBroker.StartAsync(path: "/gateway/mqtt");
        await using var driver = MqttDriverFactory.Create(broker.Config());
        await driver.ConnectAsync();
        Assert.Equal(DriverState.Connected, driver.State);

        await using var wrong = MqttDriverFactory.Create(broker.Config(c => c.Broker.WebSocketPath = "/mqtt"));
        await Assert.ThrowsAnyAsync<Exception>(() => wrong.ConnectAsync());
    }

    [Fact]
    public async Task Browse_works_over_websocket()
    {
        await using var broker = await WebSocketBroker.StartAsync();
        await broker.PublishAsync("ws/st01/temp", "1", retain: true);
        await broker.PublishAsync("ws/st02/temp", "2", retain: true);
        await using var driver = MqttDriverFactory.Create(broker.Config(c => c.Explorer.ListenMs = 300));
        await driver.ConnectAsync();

        var result = await driver.BrowseAsync("ws");
        Assert.Equal(2, result.TopicCount);
        Assert.Single(result.SuggestedTemplates);
    }
}
