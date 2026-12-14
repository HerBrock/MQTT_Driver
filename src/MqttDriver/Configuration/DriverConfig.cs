namespace MqttDriver.Configuration;

/// <summary>
/// Settings for one MQTT broker. One driver instance talks to one broker.
/// The application writes them as JSON (a file or a string) and the driver reads them with <see cref="ConfigLoader"/>.
/// </summary>
public sealed class DriverConfig
{
    /// <summary>JSON format version. Lets the format change in the future without breaking older files.</summary>
    public int SchemaVersion { get; set; } = 1;

    /// <summary>Where the broker is and how to reach it.</summary>
    public BrokerOptions Broker { get; set; } = new();

    /// <summary>
    /// Name the driver uses to identify itself to the broker. Brokers with access rules (ACL) often need a fixed one.
    /// Two clients with the same id push each other out, so each driver instance needs its own.
    /// If empty, the driver uses <c>mqtt-driver-&lt;machine&gt;-&lt;random&gt;</c>.
    /// </summary>
    public string? ClientId { get; set; }

    public TlsOptions Tls { get; set; } = new();
    public AuthenticationOptions Authentication { get; set; } = new();
    public TimeoutOptions Timeouts { get; set; } = new();
    public ReconnectOptions Reconnect { get; set; } = new();
    public SubscriptionOptions Subscription { get; set; } = new();
    public ExplorerOptions Explorer { get; set; } = new();
    public SparkplugOptions Sparkplug { get; set; } = new();
}

public sealed class BrokerOptions
{
    /// <summary>Host name or IP address of the broker, for example <c>localhost</c> or <c>192.168.1.50</c>.</summary>
    public string Host { get; set; } = "";

    /// <summary>
    /// TCP port. If 0, the usual port for the transport is used:
    /// 1883 (Tcp), 8883 (Tcp + TLS), 80 (WebSocket), 443 (WebSocket + TLS).
    /// </summary>
    public int Port { get; set; }

    /// <summary>Plain TCP (the usual MQTT) or MQTT over WebSocket.</summary>
    public MqttTransport Transport { get; set; } = MqttTransport.Tcp;

    /// <summary>Path of the WebSocket endpoint, for example <c>/mqtt</c>. Only used with <see cref="MqttTransport.WebSocket"/>.</summary>
    public string WebSocketPath { get; set; } = "/mqtt";

    /// <summary>MQTT protocol version. 5.0 by default; 3.1.1 for older brokers.</summary>
    public MqttProtocolVersion ProtocolVersion { get; set; } = MqttProtocolVersion.V500;

    /// <summary>The port to use, after applying the defaults described in <see cref="Port"/>.</summary>
    public int EffectivePort(bool tls) => Port != 0
        ? Port
        : (Transport, tls) switch
        {
            (MqttTransport.Tcp, false) => 1883,
            (MqttTransport.Tcp, true) => 8883,
            (MqttTransport.WebSocket, false) => 80,
            _ => 443
        };
}

public enum MqttTransport
{
    Tcp,
    WebSocket
}

public enum MqttProtocolVersion
{
    V311,
    V500
}

/// <summary>Encryption of the connection. Strongly recommended outside a test bench.</summary>
public sealed class TlsOptions
{
    public bool Enabled { get; set; }

    /// <summary>Oldest TLS version accepted. Tls12 or Tls13; older versions are not allowed.</summary>
    public TlsVersion MinimumVersion { get; set; } = TlsVersion.Tls12;

    /// <summary>
    /// Optional CA certificate file (PEM or DER) to trust, for brokers whose certificate is signed by a private CA.
    /// If empty, the operating system's trusted CAs are used.
    /// </summary>
    public string? CaCertificatePath { get; set; }

    /// <summary>Check whether the broker certificate was revoked. Needs network access to the CA.</summary>
    public bool CheckCertificateRevocation { get; set; }

    /// <summary>
    /// INSECURE. Accept any broker certificate, even an invalid or self-signed one.
    /// Only for a test bench: anyone in the middle could read the traffic and the password.
    /// </summary>
    public bool AllowUntrustedCertificates { get; set; }

    /// <summary>
    /// Optional. A certificate the driver shows to the broker to prove who it is (mutual TLS), as AWS IoT Core
    /// and many company brokers require. Needs <see cref="Enabled"/>.
    /// </summary>
    public ClientCertificateOptions? ClientCertificate { get; set; }

    /// <summary>
    /// Optional. Protocol names announced in the TLS handshake (ALPN). Only needed by brokers that ask for it,
    /// such as AWS IoT Core on port 443 with a client certificate: <c>["x-amzn-mqtt-ca"]</c>.
    /// </summary>
    public List<string> AlpnProtocols { get; set; } = [];
}

/// <summary>Where the client certificate and its private key come from.</summary>
public sealed class ClientCertificateOptions
{
    public ClientCertificateSource Source { get; set; } = ClientCertificateSource.File;

    /// <summary>
    /// File source: the certificate file. <c>.pfx</c>/<c>.p12</c> holds certificate and key together;
    /// <c>.pem</c>/<c>.crt</c> holds the certificate in PEM, with the key in <see cref="KeyPath"/> or in the same file.
    /// </summary>
    public string? Path { get; set; }

    /// <summary>File source, PEM only: the private key file, if it is not inside <see cref="Path"/>.</summary>
    public string? KeyPath { get; set; }

    /// <summary>
    /// File source, optional: the password of the <c>.pfx</c> file or of an encrypted PEM key.
    /// From an environment variable or DPAPI, like every secret; never as plain text.
    /// </summary>
    public SecretReference? Password { get; set; }

    /// <summary>Store source: the certificate's thumbprint (SHA-1, 40 hexadecimal characters; spaces and colons are ignored).</summary>
    public string? Thumbprint { get; set; }

    /// <summary>Store source: which "Personal" store to look in.</summary>
    public CertificateStoreLocation StoreLocation { get; set; } = CertificateStoreLocation.CurrentUser;
}

public enum ClientCertificateSource
{
    /// <summary>A .pfx/.p12 or PEM file.</summary>
    File,

    /// <summary>
    /// The operating system's certificate store ("Personal"/My), found by thumbprint. The safest choice on Windows:
    /// the private key can be marked non-exportable, or live in a TPM or smart card.
    /// </summary>
    Store
}

public enum CertificateStoreLocation
{
    CurrentUser,
    LocalMachine
}

public enum TlsVersion
{
    Tls12,
    Tls13
}

public sealed class AuthenticationOptions
{
    public AuthenticationType Type { get; set; } = AuthenticationType.Anonymous;

    public string? UserName { get; set; }

    /// <summary>Where to get the password. Never written as plain text in the JSON.</summary>
    public SecretReference? Password { get; set; }

    /// <summary>Type Jwt: where to get the token. Read again at every connection, so a renewed token is picked up.</summary>
    public SecretReference? Token { get; set; }

    /// <summary>Type Jwt: which CONNECT field carries the token. Most brokers expect it as the password.</summary>
    public TokenLocation TokenIn { get; set; } = TokenLocation.Password;

    /// <summary>Type AzureSas: how to build the Shared Access Signature token.</summary>
    public AzureSasOptions? Sas { get; set; }

    /// <summary>Type Enhanced: the MQTT 5 enhanced authentication method and its data.</summary>
    public EnhancedAuthenticationOptions? Enhanced { get; set; }

    /// <summary>
    /// Types Jwt, AzureSas and Enhanced: renew the token this many seconds before the current one expires
    /// (JWT: its <c>exp</c> claim; SAS: its validity), so the broker never closes the connection for an expired token.
    /// 0 turns it off.
    /// </summary>
    public int RenewBeforeExpirySeconds { get; set; } = 60;
}

/// <summary>
/// An Azure Shared Access Signature (SAS) token, which the driver signs itself with a shared key, as Azure IoT Hub
/// expects: <c>SharedAccessSignature sr=...&amp;sig=...&amp;se=...</c>, sent as the password.
/// </summary>
public sealed class AzureSasOptions
{
    /// <summary>The resource the token grants access to, for example <c>contoso.azure-devices.net/devices/plant-driver</c>.</summary>
    public string ResourceUri { get; set; } = "";

    /// <summary>The shared access key (Base64), from a secret source. Never written as plain text.</summary>
    public SecretReference? Key { get; set; }

    /// <summary>Optional. The name of the shared access policy the key belongs to (the token's <c>skn</c>). Empty for a device key.</summary>
    public string? KeyName { get; set; }

    /// <summary>How long each token is valid. A new one is made at every connection and before it expires.</summary>
    public int ValiditySeconds { get; set; } = 3600;
}

/// <summary>
/// MQTT 5 enhanced authentication: the CONNECT packet carries an authentication method and its data
/// (for example Azure Event Grid: method <c>OAUTH2-JWT</c>, data a JWT). Only methods that need a single step are
/// supported; if the broker answers with a challenge, the connection fails with a clear error.
/// </summary>
public sealed class EnhancedAuthenticationOptions
{
    /// <summary>The authentication method the broker expects, for example <c>OAUTH2-JWT</c>. Case-sensitive.</summary>
    public string Method { get; set; } = "";

    /// <summary>
    /// The authentication data (sent as UTF-8), from a secret source. Read again at every connection and renewal.
    /// If it is a JWT with an <c>exp</c> claim, it is renewed before it expires.
    /// </summary>
    public SecretReference? Data { get; set; }

    /// <summary>
    /// How to present a renewed token: true sends it over the open connection (an MQTT 5 AUTH packet with reason
    /// Re-authenticate, as Azure Event Grid expects), false reconnects. If the broker does not support
    /// re-authentication it closes the connection, and the driver reconnects with the new token anyway.
    /// </summary>
    public bool Reauthenticate { get; set; } = true;
}

public enum AuthenticationType
{
    /// <summary>No credentials.</summary>
    Anonymous,

    /// <summary>User name and, optionally, a password.</summary>
    UserName,

    /// <summary>A JSON Web Token (JWT) obtained elsewhere, sent as the password (or user name), renewed before it expires.</summary>
    Jwt,

    /// <summary>An Azure Shared Access Signature token, signed by the driver with a shared key (Azure IoT Hub).</summary>
    AzureSas,

    /// <summary>MQTT 5 enhanced authentication: a method and its data in the CONNECT packet (Azure Event Grid: OAUTH2-JWT).</summary>
    Enhanced
}

public enum TokenLocation
{
    /// <summary>The token goes in the password field; <c>userName</c> is sent as is (some brokers ignore it).</summary>
    Password,

    /// <summary>The token goes in the user name field, and no password is sent.</summary>
    UserName
}

/// <summary>
/// Points to a secret (a password) without writing it in the JSON.
/// <list type="bullet">
/// <item><c>{ "source": "Environment", "name": "MQTT_PASSWORD" }</c>: read from an environment variable.</item>
/// <item><c>{ "source": "Dpapi", "value": "AQAAANCM..." }</c>: encrypted with Windows DPAPI
/// (see <see cref="SecretProtector"/>); it can only be decrypted on the same machine (and user, by default).</item>
/// </list>
/// </summary>
public sealed class SecretReference
{
    public SecretSource Source { get; set; }

    /// <summary>
    /// Environment variable name with <see cref="SecretSource.Environment"/>; the key the application
    /// understands with <see cref="SecretSource.Application"/>.
    /// </summary>
    public string? Name { get; set; }

    /// <summary>Encrypted value in Base64. Used with <see cref="SecretSource.Dpapi"/>.</summary>
    public string? Value { get; set; }

    /// <summary>DPAPI scope: the current Windows user (default) or any user of this machine.</summary>
    public DpapiScope Scope { get; set; } = DpapiScope.CurrentUser;
}

public enum SecretSource
{
    /// <summary>An environment variable, named in <c>name</c>.</summary>
    Environment,

    /// <summary>A value encrypted with Windows DPAPI, in <c>value</c>.</summary>
    Dpapi,

    /// <summary>
    /// The application gives it when the driver needs it, through the <c>secretProvider</c> passed to
    /// <c>MqttDriverFactory.Create</c>; <c>name</c> tells the application which secret. Asked again at every connection.
    /// </summary>
    Application
}

public enum DpapiScope
{
    CurrentUser,
    LocalMachine
}

public sealed class TimeoutOptions
{
    /// <summary>How long to wait for the broker to accept the connection.</summary>
    public int ConnectTimeoutMs { get; set; } = 10_000;

    /// <summary>
    /// The client pings the broker this often when there is no traffic. The broker closes the
    /// connection after 1.5 times this period without news from the client.
    /// </summary>
    public int KeepAliveSeconds { get; set; } = 15;
}

public sealed class ReconnectOptions
{
    public bool Enabled { get; set; } = true;

    /// <summary>Wait before the first retry. Doubles after each failure.</summary>
    public int InitialDelayMs { get; set; } = 2_000;

    /// <summary>Maximum wait between retries.</summary>
    public int MaxDelayMs { get; set; } = 60_000;
}

/// <summary>Sparkplug B options for the whole driver.</summary>
public sealed class SparkplugOptions
{
    /// <summary>
    /// Off by default: the driver only listens. On: when the driver does not know an edge node's metric names
    /// (it connected after the BIRTH) or sees lost messages, it publishes a Rebirth command
    /// (<c>NCMD</c> with <c>Node Control/Rebirth = true</c>) so the node sends a new BIRTH. This is the only
    /// message the driver can ever publish, and the broker's access rules must allow it.
    /// </summary>
    public bool AllowRebirthRequests { get; set; }

    /// <summary>The least time between two Rebirth requests to the same edge node, so a node is never flooded.</summary>
    public int RebirthMinIntervalMs { get; set; } = 60_000;
}

/// <summary>How the driver listens. It never publishes: it only subscribes.</summary>
public sealed class SubscriptionOptions
{
    /// <summary>QoS of the subscriptions: 0 (may lose a message) or 1 (may repeat one). 2 is not needed to read.</summary>
    public int Qos { get; set; } = 1;

    /// <summary>
    /// A value with no update for this long goes from Good to Uncertain.
    /// A station or a variable can set its own value.
    /// </summary>
    public int StaleAfterMs { get; set; } = 60_000;
}

/// <summary>
/// Limits for <c>BrowseAsync</c>. On a large broker an unlimited exploration can run forever and load the broker,
/// so every browse stops at the first limit reached.
/// </summary>
public sealed class ExplorerOptions
{
    /// <summary>
    /// Topic prefix where exploration starts by default, for example <c>plant/</c>.
    /// If empty, a browse must give its own prefix, unless <see cref="AllowFullBrokerScan"/> is true.
    /// </summary>
    public string? DefaultRootTopic { get; set; }

    /// <summary>
    /// Allow exploring the whole broker (subscribing to <c>#</c>). Off by default: many brokers forbid it,
    /// and on a large one it means receiving every message.
    /// </summary>
    public bool AllowFullBrokerScan { get; set; }

    /// <summary>How long a browse listens before returning.</summary>
    public int ListenMs { get; set; } = 5_000;

    /// <summary>Stop after discovering this many different topics.</summary>
    public int MaxTopics { get; set; } = 5_000;

    /// <summary>Stop after receiving this many messages in total (protects against very busy brokers).</summary>
    public int MaxMessages { get; set; } = 100_000;

    /// <summary>Topics with more levels than this are cut at this depth in the tree.</summary>
    public int MaxDepth { get; set; } = 16;

    /// <summary>Bytes of each sample payload kept to show to people. Longer payloads are cut.</summary>
    public int MaxSamplePayloadBytes { get; set; } = 512;

    /// <summary>
    /// Look in the browsed tree for groups of stations with the same variables and propose a template for each
    /// (<see cref="BrowseResult.SuggestedTemplates"/>). It works on the tree already received: no extra traffic.
    /// </summary>
    public bool SuggestTemplates { get; set; } = true;

    /// <summary>A group needs at least this many stations with common variables to be proposed as a template.</summary>
    public int MinTemplateStations { get; set; } = 2;

    /// <summary>Most templates proposed by one browse, best first.</summary>
    public int MaxSuggestedTemplates { get; set; } = 20;
}
