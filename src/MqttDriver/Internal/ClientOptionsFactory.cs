using System.Net.Security;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using MQTTnet;
using MqttDriver.Configuration;
using MqttnetProtocolVersion = MQTTnet.Formatter.MqttProtocolVersion;

namespace MqttDriver.Internal;

/// <summary>Turns our JSON configuration into MQTTnet client options.</summary>
internal static class ClientOptionsFactory
{
    public static string DefaultClientId() =>
        $"mqtt-driver-{Environment.MachineName.ToLowerInvariant()}-{Guid.NewGuid().ToString("N")[..6]}";

    /// <param name="credentials">Gives user name and password at each connection, or null for none.</param>
    /// <param name="caCertificate">The private CA to trust, already loaded, or null.</param>
    /// <param name="clientCertificate">The driver's own certificate with its key (mutual TLS), already loaded, or null.</param>
    public static MqttClientOptions Build(DriverConfig config, string clientId, IMqttClientCredentialsProvider? credentials, X509Certificate2? caCertificate,
        X509Certificate2? clientCertificate = null)
    {
        var broker = config.Broker;
        var tls = config.Tls;
        var port = broker.EffectivePort(tls.Enabled);

        var builder = new MqttClientOptionsBuilder()
            .WithClientId(clientId)
            // Clean session: each connection starts from scratch and the broker keeps nothing for us.
            // After a reconnection the driver subscribes again, and retained topics bring the last values back.
            .WithCleanSession(true)
            .WithKeepAlivePeriod(TimeSpan.FromSeconds(config.Timeouts.KeepAliveSeconds))
            .WithTimeout(TimeSpan.FromMilliseconds(config.Timeouts.ConnectTimeoutMs))
            .WithProtocolVersion(broker.ProtocolVersion == MqttProtocolVersion.V311
                ? MqttnetProtocolVersion.V311
                : MqttnetProtocolVersion.V500);

        if (broker.Transport == MqttTransport.WebSocket)
        {
            var scheme = tls.Enabled ? "wss" : "ws";
            builder.WithWebSocketServer(o => o.WithUri($"{scheme}://{broker.Host}:{port}{broker.WebSocketPath}"));
        }
        else
        {
            builder.WithTcpServer(broker.Host, port);
        }

        if (credentials is not null && config.Authentication.Type != AuthenticationType.Anonymous)
            builder.WithCredentials(credentials);

        // MQTT 5 enhanced authentication: the method is fixed; the data is set before each connection.
        if (config.Authentication is { Type: AuthenticationType.Enhanced, Enhanced: { } enhanced })
            builder.WithEnhancedAuthentication(enhanced.Method);

        if (tls.Enabled)
        {
            builder.WithTlsOptions(o =>
            {
                o.UseTls()
                .WithTargetHost(broker.Host)
                .WithSslProtocols(tls.MinimumVersion == TlsVersion.Tls13 ? SslProtocols.Tls13 : SslProtocols.Tls12 | SslProtocols.Tls13)
                .WithRevocationMode(tls.CheckCertificateRevocation ? X509RevocationMode.Online : X509RevocationMode.NoCheck)
                    .WithCertificateValidationHandler(e => ValidateBrokerCertificate(
                        e.Certificate, e.SslPolicyErrors, tls, caCertificate));
                if (clientCertificate is not null)
                    o.WithClientCertificates([clientCertificate]);
            });
        }

        var options = builder.Build();
        if (tls.Enabled && tls.AlpnProtocols is { Count: > 0 } alpn)
            options.ChannelOptions.TlsOptions.ApplicationProtocols = alpn.Select(p => new SslApplicationProtocol(p)).ToList();
        return options;
    }

    /// <summary>
    /// Decides whether to trust the broker's certificate:
    /// <list type="number">
    /// <item>With <c>allowUntrustedCertificates</c> (insecure), anything is accepted.</item>
    /// <item>A certificate the operating system trusts, for the right host name, is accepted.</item>
    /// <item>With a private CA, a certificate for the right host name that chains to that CA is accepted.</item>
    /// </list>
    /// </summary>
    internal static bool ValidateBrokerCertificate(X509Certificate? certificate, SslPolicyErrors errors, TlsOptions tls, X509Certificate2? caCertificate)
    {
        if (tls.AllowUntrustedCertificates)
            return true;
        if (errors == SslPolicyErrors.None)
            return true;
        if (caCertificate is null || certificate is null || errors != SslPolicyErrors.RemoteCertificateChainErrors)
            return false; // no certificate, wrong host name, or untrusted with no private CA

        using var chain = new X509Chain();
        chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
        chain.ChainPolicy.CustomTrustStore.Add(caCertificate);
        chain.ChainPolicy.RevocationMode = tls.CheckCertificateRevocation ? X509RevocationMode.Online : X509RevocationMode.NoCheck;
        if (certificate is X509Certificate2 leaf)
            return chain.Build(leaf);
        using var copy = X509CertificateLoader.LoadCertificate(certificate.GetRawCertData());
        return chain.Build(copy);
    }
}
