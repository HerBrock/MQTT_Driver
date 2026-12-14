using System.Net;
using System.Net.Sockets;
using MQTTnet;
using MQTTnet.Protocol;
using MQTTnet.Server;
using MqttDriver.Configuration;

namespace MqttDriver.Tests;

/// <summary>
/// An MQTT broker that lives inside the test process, on a free port, so the tests need no external server
/// and run the same on Windows, Linux and GitHub Actions.
/// </summary>
internal sealed class TestBroker : IAsyncDisposable
{
    private MqttServer _server;
    private readonly HashSet<string> _forbidden = new(StringComparer.Ordinal);

    public int Port { get; }

    private TestBroker(int port)
    {
        Port = port;
        _server = CreateServer();
    }

    public static async Task<TestBroker> StartAsync()
    {
        var broker = new TestBroker(FreePort());
        await broker._server.StartAsync();
        return broker;
    }

    /// <summary>Topics the broker refuses to let anyone subscribe to, like an access rule (ACL).</summary>
    public void Forbid(string topic) => _forbidden.Add(topic);

    /// <summary>Publishes a message as if a device had sent it.</summary>
    public Task PublishAsync(string topic, string payload, bool retain = false)
    {
        var message = new MqttApplicationMessageBuilder()
            .WithTopic(topic)
            .WithPayload(payload)
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .WithRetainFlag(retain)
            .Build();
        return _server.InjectApplicationMessage(new InjectedMqttApplicationMessage(message) { SenderClientId = "test-device" });
    }

    /// <summary>Topics some client is currently subscribed to (as seen through subscribe/unsubscribe events).</summary>
    public HashSet<string> Subscriptions { get; } = new(StringComparer.Ordinal);

    /// <summary>Stops the broker, which drops every connection. Retained messages are lost, like a real restart.</summary>
    public async Task StopAsync()
    {
        await _server.StopAsync();
        _server.Dispose();
    }

    /// <summary>Starts a new broker on the same port.</summary>
    public async Task RestartAsync()
    {
        _server = CreateServer();
        await _server.StartAsync();
    }

    public DriverConfig Config(Action<DriverConfig>? change = null)
    {
        var config = new DriverConfig
        {
            Broker = { Host = "127.0.0.1", Port = Port },
            ClientId = $"test-{Guid.NewGuid():N}",
            Reconnect = { InitialDelayMs = 200, MaxDelayMs = 1_000 },
            Timeouts = { ConnectTimeoutMs = 3_000 }
        };
        change?.Invoke(config);
        return config;
    }

    public async ValueTask DisposeAsync()
    {
        if (_server.IsStarted)
            await _server.StopAsync();
        _server.Dispose();
    }

    private MqttServer CreateServer()
    {
        var factory = new MqttServerFactory();
        var options = factory.CreateServerOptionsBuilder()
            .WithDefaultEndpoint()
            .WithDefaultEndpointBoundIPAddress(IPAddress.Loopback)
            .WithDefaultEndpointBoundIPV6Address(IPAddress.None) // IPv4 only: some CI machines have no IPv6
            .WithDefaultEndpointPort(Port)
            .Build();
        var server = factory.CreateMqttServer(options);

        server.InterceptingSubscriptionAsync += e =>
        {
            if (_forbidden.Contains(e.TopicFilter.Topic))
                e.Response.ReasonCode = MqttSubscribeReasonCode.NotAuthorized;
            return Task.CompletedTask;
        };
        server.ClientSubscribedTopicAsync += e =>
        {
            lock (Subscriptions) Subscriptions.Add(e.TopicFilter.Topic);
            return Task.CompletedTask;
        };
        server.ClientUnsubscribedTopicAsync += e =>
        {
            lock (Subscriptions) Subscriptions.Remove(e.TopicFilter);
            return Task.CompletedTask;
        };
        return server;
    }

    private static int FreePort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }
}
