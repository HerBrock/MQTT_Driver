using System.Buffers;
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
    private readonly TestCertificates? _tls;
    private readonly bool _requireClientCertificate;

    public int Port { get; }

    /// <summary>User name and password of every CONNECT the broker received, in order.</summary>
    public List<(string? UserName, string? Password)> Connects { get; } = [];

    /// <summary>Optional rule for credentials: return false to refuse the connection (bad user name or password).</summary>
    public Func<string?, string?, bool>? AcceptCredentials { get; set; }

    /// <summary>MQTT 5 enhanced authentication of every CONNECT: method and data (as UTF-8), in order.</summary>
    public List<(string? Method, string? Data)> Authentications { get; } = [];

    /// <summary>Optional extra step while validating a CONNECT, for example a challenge (enhanced authentication).</summary>
    public Func<ValidatingConnectionEventArgs, Task>? OnValidating { get; set; }

    /// <summary>Client certificates the broker saw during TLS handshakes (subjects).</summary>
    public List<string> ClientCertificateSubjects { get; } = [];

    private TestBroker(int port, TestCertificates? tls = null, bool requireClientCertificate = false)
    {
        Port = port;
        _tls = tls;
        _requireClientCertificate = requireClientCertificate;
        _server = CreateServer();
    }

    public static async Task<TestBroker> StartAsync()
    {
        var broker = new TestBroker(FreePort());
        await broker._server.StartAsync();
        return broker;
    }

    /// <summary>
    /// A broker that only accepts TLS, with a certificate signed by the test CA. With
    /// <paramref name="requireClientCertificate"/>, it also requires a client certificate signed by that CA (mutual TLS).
    /// </summary>
    public static async Task<TestBroker> StartTlsAsync(TestCertificates certificates, bool requireClientCertificate = false)
    {
        var broker = new TestBroker(FreePort(), certificates, requireClientCertificate);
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

    /// <summary>Publishes a binary message (for example a Sparkplug B payload).</summary>
    public Task PublishAsync(string topic, byte[] payload)
    {
        var message = new MqttApplicationMessageBuilder()
            .WithTopic(topic)
            .WithPayload(payload)
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .Build();
        return _server.InjectApplicationMessage(new InjectedMqttApplicationMessage(message) { SenderClientId = "test-edge-node" });
    }

    /// <summary>Messages that clients (not the tests' simulated devices) published, in order.</summary>
    public List<(string Topic, byte[] Payload)> PublishedByClients { get; } = [];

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
        var builder = factory.CreateServerOptionsBuilder();
        if (_tls is null)
        {
            builder
                .WithDefaultEndpoint()
                .WithDefaultEndpointBoundIPAddress(IPAddress.Loopback)
                .WithDefaultEndpointBoundIPV6Address(IPAddress.None) // IPv4 only: some CI machines have no IPv6
                .WithDefaultEndpointPort(Port);
        }
        else
        {
            builder
                .WithoutDefaultEndpoint()
                .WithEncryptedEndpoint()
                .WithEncryptedEndpointBoundIPAddress(IPAddress.Loopback)
                .WithEncryptedEndpointBoundIPV6Address(IPAddress.None)
                .WithEncryptedEndpointPort(Port)
                .WithEncryptionCertificate(_tls.Server)
                .WithEncryptionSslProtocol(System.Security.Authentication.SslProtocols.Tls12 | System.Security.Authentication.SslProtocols.Tls13)
                .WithClientCertificate((_, certificate, _, _) =>
                {
                    if (certificate is not null)
                        lock (ClientCertificateSubjects) ClientCertificateSubjects.Add(certificate.Subject);
                    return certificate is null ? !_requireClientCertificate : _tls.IssuedByCa(certificate);
                }, _requireClientCertificate);
        }
        var options = builder.Build();
        var server = factory.CreateMqttServer(options);

        server.ValidatingConnectionAsync += async e =>
        {
            lock (Connects) Connects.Add((e.UserName, e.Password));
            lock (Authentications)
                Authentications.Add((e.AuthenticationMethod, e.AuthenticationData is null ? null : System.Text.Encoding.UTF8.GetString(e.AuthenticationData)));
            if (AcceptCredentials is { } accept && !accept(e.UserName, e.Password))
                e.ReasonCode = MqttConnectReasonCode.BadUserNameOrPassword;
            if (OnValidating is { } extra)
                await extra(e);
        };
        server.InterceptingPublishAsync += e =>
        {
            if (e.ClientId is not ("test-device" or "test-edge-node"))
                lock (PublishedByClients) PublishedByClients.Add((e.ApplicationMessage.Topic, e.ApplicationMessage.Payload.ToArray()));
            return Task.CompletedTask;
        };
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
