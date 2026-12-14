using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using MqttDriver.Internal;

namespace MqttDriver.Configuration;

/// <summary>
/// Reads and validates the driver's two kinds of JSON: the configuration (one per broker) and one per station.
/// The JSON can come from a file or from a string the application built. Objects built in C# can be
/// checked with <see cref="Validate(DriverConfig)"/> and <see cref="Validate(StationDefinition)"/>.
/// If anything is wrong, it throws <see cref="DriverConfigException"/> with the list of every error found.
/// </summary>
public static class ConfigLoader
{
    /// <summary>Format version understood by this version of the driver.</summary>
    public const int SupportedSchemaVersion = 1;

    /// <summary>Longest topic MQTT allows, in UTF-8 bytes.</summary>
    public const int MaxTopicBytes = 65_535;

    // JSON reader options:
    // - camelCase in the file ("staleAfterMs"), PascalCase in C# (StaleAfterMs).
    // - Enums are written as text ("UserName"), not as numbers.
    // - Comments and trailing commas are allowed, which helps when editing by hand.
    // - An unknown field is an error, so typos such as "tpoic" are caught.
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        PropertyNameCaseInsensitive = true,
        ReadCommentHandling = JsonCommentHandling.Skip,
        AllowTrailingCommas = true,
        UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
        Converters = { new JsonStringEnumConverter(allowIntegerValues: false) }
    };

    public static DriverConfig LoadDriverConfig(string path) =>
        ParseDriverConfig(ReadFile(path), path);

    public static StationDefinition LoadStation(string path) =>
        ParseStation(ReadFile(path), path);

    public static DriverConfig ParseDriverConfig(string json, string source = "json")
    {
        var config = Deserialize<DriverConfig>(json, source);
        ThrowIfErrors(source, ValidateDriverConfig(config));
        return config;
    }

    public static StationDefinition ParseStation(string json, string source = "json")
    {
        var station = Deserialize<StationDefinition>(json, source);
        ThrowIfErrors(source, ValidateStation(station));
        return station;
    }

    /// <summary>Checks a configuration built in code. Throws <see cref="DriverConfigException"/> if it is not valid.</summary>
    public static void Validate(DriverConfig config)
    {
        ArgumentNullException.ThrowIfNull(config);
        ThrowIfErrors("DriverConfig", ValidateDriverConfig(config));
    }

    /// <summary>Checks a station built in code. Throws <see cref="DriverConfigException"/> if it is not valid.</summary>
    public static void Validate(StationDefinition station)
    {
        ArgumentNullException.ThrowIfNull(station);
        ThrowIfErrors($"station {station.StationId}", ValidateStation(station));
    }

    /// <summary>
    /// True if <paramref name="topic"/> is a valid topic to read from: not empty, no wildcards (+ #),
    /// no null character and at most <see cref="MaxTopicBytes"/> bytes.
    /// </summary>
    public static bool IsValidTopic(string? topic, out string? error)
    {
        error = null;
        if (string.IsNullOrEmpty(topic))
            error = "must not be empty";
        else if (topic.Contains('+') || topic.Contains('#'))
            error = "must not contain wildcards (+ or #); write the exact topic";
        else if (topic.Contains('\0'))
            error = "must not contain the null character";
        else if (Encoding.UTF8.GetByteCount(topic) > MaxTopicBytes)
            error = $"is longer than {MaxTopicBytes} bytes";
        return error is null;
    }

    private static void ThrowIfErrors(string source, List<string> errors)
    {
        if (errors.Count > 0)
            throw new DriverConfigException(source, errors);
    }

    private static string ReadFile(string path)
    {
        if (!File.Exists(path))
            throw new DriverConfigException(path, [$"File '{path}' does not exist."]);
        return File.ReadAllText(path);
    }

    private static T Deserialize<T>(string json, string source) where T : class
    {
        try
        {
            return JsonSerializer.Deserialize<T>(json, JsonOptions)
                   ?? throw new DriverConfigException(source, ["The JSON is empty (null)."]);
        }
        catch (JsonException ex)
        {
            throw new DriverConfigException(source, [$"Malformed JSON: {ex.Message}"], ex);
        }
    }

    private static List<string> ValidateDriverConfig(DriverConfig c)
    {
        var errors = new List<string>();

        if (c.SchemaVersion != SupportedSchemaVersion)
            errors.Add($"schemaVersion {c.SchemaVersion} is not supported; expected {SupportedSchemaVersion}.");

        // A section set to null in the JSON ("tls": null) is treated as an error.
        if (c.Broker is null) errors.Add("broker is required.");
        else ValidateBroker(c.Broker, errors);

        if (c.ClientId is not null && string.IsNullOrWhiteSpace(c.ClientId))
            errors.Add("clientId must not be blank; leave it out to get an automatic one.");
        else if (c.ClientId is not null && Encoding.UTF8.GetByteCount(c.ClientId) > MaxTopicBytes)
            errors.Add($"clientId is longer than {MaxTopicBytes} bytes.");

        if (c.Tls is null) errors.Add("tls is required.");
        else ValidateTls(c.Tls, errors);

        if (c.Authentication is null) errors.Add("authentication is required.");
        else ValidateAuthentication(c.Authentication, errors);

        if (c.Timeouts is null) errors.Add("timeouts is required.");
        else
        {
            RequirePositive(c.Timeouts.ConnectTimeoutMs, "timeouts.connectTimeoutMs", errors);
            if (c.Timeouts.KeepAliveSeconds is < 1 or > 65_535)
                errors.Add("timeouts.keepAliveSeconds must be between 1 and 65535.");
        }

        if (c.Reconnect is null) errors.Add("reconnect is required.");
        else
        {
            RequirePositive(c.Reconnect.InitialDelayMs, "reconnect.initialDelayMs", errors);
            RequirePositive(c.Reconnect.MaxDelayMs, "reconnect.maxDelayMs", errors);
            if (c.Reconnect.MaxDelayMs < c.Reconnect.InitialDelayMs)
                errors.Add("reconnect.maxDelayMs must be greater than or equal to reconnect.initialDelayMs.");
        }

        if (c.Subscription is null) errors.Add("subscription is required.");
        else
        {
            if (c.Subscription.Qos is not (0 or 1))
                errors.Add("subscription.qos must be 0 or 1.");
            RequirePositive(c.Subscription.StaleAfterMs, "subscription.staleAfterMs", errors);
        }

        if (c.Explorer is null) errors.Add("explorer is required.");
        else ValidateExplorer(c.Explorer, errors);

        return errors;
    }

    private static void ValidateBroker(BrokerOptions b, List<string> errors)
    {
        if (string.IsNullOrWhiteSpace(b.Host))
            errors.Add("broker.host is required.");
        else if (b.Host.Contains("://"))
            errors.Add($"broker.host '{b.Host}' must be a host name or IP only, without a scheme such as mqtt:// or ws://.");
        else if (Uri.CheckHostName(b.Host) == UriHostNameType.Unknown)
            errors.Add($"broker.host '{b.Host}' is not a valid host name or IP address.");

        if (b.Port is < 0 or > 65_535)
            errors.Add("broker.port must be between 1 and 65535, or 0 for the usual port.");

        if (b.Transport == MqttTransport.WebSocket && (string.IsNullOrWhiteSpace(b.WebSocketPath) || !b.WebSocketPath.StartsWith('/')))
            errors.Add("broker.webSocketPath must start with / (for example /mqtt).");
    }

    private static void ValidateTls(TlsOptions t, List<string> errors)
    {
        if (string.IsNullOrWhiteSpace(t.CaCertificatePath))
            return;
        if (!t.Enabled)
            errors.Add("tls.caCertificatePath is set but tls.enabled is false.");
        else if (!File.Exists(t.CaCertificatePath))
            errors.Add($"tls.caCertificatePath '{t.CaCertificatePath}' does not exist.");
    }

    private static void ValidateAuthentication(AuthenticationOptions a, List<string> errors)
    {
        if (a.Type != AuthenticationType.UserName)
            return;

        if (string.IsNullOrWhiteSpace(a.UserName))
            errors.Add("authentication.userName is required when type is UserName.");

        // A password is optional in MQTT, but when given it must point to a secret, never be plain text.
        if (a.Password is not null)
            ValidateSecret(a.Password, "authentication.password", errors);
    }

    private static void ValidateSecret(SecretReference s, string where, List<string> errors)
    {
        switch (s.Source)
        {
            case SecretSource.Environment when string.IsNullOrWhiteSpace(s.Name):
                errors.Add($"{where}.name (the environment variable) is required when source is Environment.");
                break;
            case SecretSource.Dpapi when string.IsNullOrWhiteSpace(s.Value):
                errors.Add($"{where}.value is required when source is Dpapi.");
                break;
            case SecretSource.Dpapi when !IsBase64(s.Value!):
                errors.Add($"{where}.value is not valid Base64; create it with SecretProtector.Protect.");
                break;
        }
    }

    private static void ValidateExplorer(ExplorerOptions e, List<string> errors)
    {
        if (!string.IsNullOrEmpty(e.DefaultRootTopic) && !IsValidTopic(e.DefaultRootTopic, out var error))
            errors.Add($"explorer.defaultRootTopic {error}.");

        RequirePositive(e.ListenMs, "explorer.listenMs", errors);
        RequirePositive(e.MaxTopics, "explorer.maxTopics", errors);
        RequirePositive(e.MaxMessages, "explorer.maxMessages", errors);
        RequirePositive(e.MaxDepth, "explorer.maxDepth", errors);
        if (e.MaxSamplePayloadBytes < 0)
            errors.Add("explorer.maxSamplePayloadBytes must be 0 or greater.");
    }

    private static List<string> ValidateStation(StationDefinition s)
    {
        var errors = new List<string>();

        if (s.SchemaVersion != SupportedSchemaVersion)
            errors.Add($"schemaVersion {s.SchemaVersion} is not supported; expected {SupportedSchemaVersion}.");

        if (string.IsNullOrWhiteSpace(s.StationId))
            errors.Add("stationId is required.");

        if (s.StaleAfterMs is <= 0)
            errors.Add("staleAfterMs must be greater than 0.");

        if (s.Variables is null || s.Variables.Count == 0)
        {
            errors.Add("variables must contain at least one variable.");
            return errors;
        }

        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        for (var i = 0; i < s.Variables.Count; i++)
        {
            var v = s.Variables[i];
            var where = $"variables[{i}]";
            if (v is null)
            {
                errors.Add($"{where} is empty (null).");
                continue;
            }

            if (string.IsNullOrWhiteSpace(v.Name))
                errors.Add($"{where}.name is required.");
            else if (!seen.Add(v.Name))
                errors.Add($"{where}.name '{v.Name}' is duplicated.");

            if (!IsValidTopic(v.Topic, out var topicError))
                errors.Add($"{where}.topic '{v.Topic}' {topicError}.");

            if (!Enum.IsDefined(v.DataType))
                errors.Add($"{where}.dataType is not valid.");

            if (!string.IsNullOrWhiteSpace(v.JsonPath) && !JsonPath.TryParse(v.JsonPath, out _, out var pathError))
                errors.Add($"{where}.jsonPath '{v.JsonPath}' is not valid: {pathError}.");

            if (!string.IsNullOrWhiteSpace(v.TimestampPath) && !JsonPath.TryParse(v.TimestampPath, out _, out var tsError))
                errors.Add($"{where}.timestampPath '{v.TimestampPath}' is not valid: {tsError}.");

            if (v.StaleAfterMs is <= 0)
                errors.Add($"{where}.staleAfterMs must be greater than 0.");
        }

        return errors;
    }

    private static void RequirePositive(int value, string name, List<string> errors)
    {
        if (value <= 0)
            errors.Add($"{name} must be greater than 0.");
    }

    private static bool IsBase64(string text)
    {
        var buffer = new byte[text.Length];
        return Convert.TryFromBase64String(text, buffer, out _);
    }
}
