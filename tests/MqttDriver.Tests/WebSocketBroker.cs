using System.Net;
using System.Net.Sockets;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MQTTnet;
using MQTTnet.AspNetCore;
using MQTTnet.Protocol;
using MQTTnet.Server;
using MqttDriver.Configuration;

namespace MqttDriver.Tests;

/// <summary>
/// An MQTT broker reachable over WebSocket (ws://, or wss:// with a certificate), hosted by ASP.NET Core
/// inside the test process, like brokers behind a web server or a cloud gateway.
/// </summary>
internal sealed class WebSocketBroker : IAsyncDisposable
{
    private readonly WebApplication _app;
    private readonly MqttServer _server;

    public int Port { get; }
    public string Path { get; }

    private WebSocketBroker(WebApplication app, int port, string path)
    {
        _app = app;
        Port = port;
        Path = path;
        _server = app.Services.GetRequiredService<MqttServer>();
    }

    public static async Task<WebSocketBroker> StartAsync(TestCertificates? tls = null, string path = "/mqtt")
    {
        var port = FreePort();
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, port, listen =>
        {
            if (tls is not null)
                listen.UseHttps(tls.Server);
        }));
        builder.Services.AddHostedMqttServer(o => o.WithoutDefaultEndpoint());
        builder.Services.AddMqttConnectionHandler();
        builder.Services.AddConnections();

        var app = builder.Build();
        app.MapMqtt(path);
        await app.StartAsync();
        return new WebSocketBroker(app, port, path);
    }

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

    public DriverConfig Config(Action<DriverConfig>? change = null)
    {
        var config = new DriverConfig
        {
            Broker = { Host = "127.0.0.1", Port = Port, Transport = MqttTransport.WebSocket, WebSocketPath = Path },
            ClientId = $"test-{Guid.NewGuid():N}",
            Reconnect = { Enabled = false },
            Timeouts = { ConnectTimeoutMs = 3_000 }
        };
        change?.Invoke(config);
        return config;
    }

    public async ValueTask DisposeAsync()
    {
        await _app.StopAsync();
        await _app.DisposeAsync();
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
