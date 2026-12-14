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

    public static TemplateDefinition LoadTemplate(string path) =>
        ParseTemplate(ReadFile(path), path);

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

    public static TemplateDefinition ParseTemplate(string json, string source = "json")
    {
        var template = Deserialize<TemplateDefinition>(json, source);
        ThrowIfErrors(source, ValidateTemplate(template));
        return template;
    }

    /// <summary>
    /// Writes a template as JSON in the same format <see cref="ParseTemplate"/> reads, for example to save
    /// a template the explorer proposed. Indented, camelCase, enums as text.
    /// </summary>
    public static string ToJson(TemplateDefinition template) => JsonSerializer.Serialize(template, WriteOptions);

    /// <summary>Writes a station as JSON in the same format <see cref="ParseStation"/> reads.</summary>
    public static string ToJson(StationDefinition station) => JsonSerializer.Serialize(station, WriteOptions);

    private static readonly JsonSerializerOptions WriteOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = true,
        // Keeps accented letters readable (Presión), still escaping characters that are unsafe in HTML.
        Encoder = System.Text.Encodings.Web.JavaScriptEncoder.Create(System.Text.Unicode.UnicodeRanges.All),
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        Converters = { new JsonStringEnumConverter(allowIntegerValues: false) }
    };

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

    /// <summary>Checks a template built in code. Throws <see cref="DriverConfigException"/> if it is not valid.</summary>
    public static void Validate(TemplateDefinition template)
    {
        ArgumentNullException.ThrowIfNull(template);
        ThrowIfErrors($"template {template.TemplateId}", ValidateTemplate(template));
    }

    /// <summary>
    /// True if <paramref name="level"/> can be one level of a topic (the text between two <c>/</c>),
    /// as the value of <c>{station}</c> must be: not empty, without <c>/ + #</c> or the null character.
    /// </summary>
    public static bool IsValidTopicLevel(string? level, out string? error)
    {
        error = null;
        if (string.IsNullOrEmpty(level))
            error = "must not be empty";
        else if (level.IndexOfAny(['/', '+', '#', '\0']) >= 0)
            error = "must not contain '/', '+', '#' or the null character";
        else if (Encoding.UTF8.GetByteCount(level) > MaxTopicBytes)
            error = $"is longer than {MaxTopicBytes} bytes";
        return error is null;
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
        else
        {
            ValidateAuthentication(c.Authentication, errors);
            if (c.Authentication.Type == AuthenticationType.Enhanced && c.Broker?.ProtocolVersion == MqttProtocolVersion.V311)
                errors.Add("authentication type Enhanced needs MQTT 5: set broker.protocolVersion to V500.");
        }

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

        if (c.Sparkplug is null) errors.Add("sparkplug must not be null; leave it out for the defaults.");
        else if (c.Sparkplug.RebirthMinIntervalMs < 1_000)
            errors.Add("sparkplug.rebirthMinIntervalMs must be at least 1000 (one second).");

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
        if (!string.IsNullOrWhiteSpace(t.CaCertificatePath))
        {
            if (!t.Enabled)
                errors.Add("tls.caCertificatePath is set but tls.enabled is false.");
            else if (!File.Exists(t.CaCertificatePath))
                errors.Add($"tls.caCertificatePath '{t.CaCertificatePath}' does not exist.");
        }

        var alpn = t.AlpnProtocols ?? [];
        if (alpn.Count > 0 && !t.Enabled)
            errors.Add("tls.alpnProtocols is set but tls.enabled is false.");
        for (var i = 0; i < alpn.Count; i++)
        {
            if (string.IsNullOrEmpty(alpn[i]) || Encoding.UTF8.GetByteCount(alpn[i]) > 255)
                errors.Add($"tls.alpnProtocols[{i}] must have 1 to 255 bytes.");
        }

        if (t.ClientCertificate is { } c)
        {
            if (!t.Enabled)
                errors.Add("tls.clientCertificate is set but tls.enabled is false: a client certificate only works over TLS.");
            ValidateClientCertificate(c, errors);
        }
    }

    private static void ValidateClientCertificate(ClientCertificateOptions c, List<string> errors)
    {
        const string where = "tls.clientCertificate";
        if (!Enum.IsDefined(c.Source))
        {
            errors.Add($"{where}.source is not valid.");
            return;
        }

        if (c.Source == ClientCertificateSource.Store)
        {
            var thumbprint = NormalizeThumbprint(c.Thumbprint);
            if (thumbprint.Length == 0)
                errors.Add($"{where}.thumbprint is required when source is Store.");
            else if (thumbprint.Length != 40 || !thumbprint.All(char.IsAsciiHexDigit))
                errors.Add($"{where}.thumbprint must be 40 hexadecimal characters (the SHA-1 thumbprint shown by the certificate manager).");
            if (!string.IsNullOrWhiteSpace(c.Path) || !string.IsNullOrWhiteSpace(c.KeyPath) || c.Password is not null)
                errors.Add($"{where}: path, keyPath and password are for source File; the store keeps the key itself.");
            if (!Enum.IsDefined(c.StoreLocation))
                errors.Add($"{where}.storeLocation is not valid.");
            return;
        }

        if (string.IsNullOrWhiteSpace(c.Path))
        {
            errors.Add($"{where}.path is required when source is File.");
        }
        else
        {
            if (!File.Exists(c.Path))
                errors.Add($"{where}.path '{c.Path}' does not exist.");
            if (IsPkcs12(c.Path) && !string.IsNullOrWhiteSpace(c.KeyPath))
                errors.Add($"{where}.keyPath is only for PEM files: a .pfx/.p12 file already holds the key.");
        }

        if (!string.IsNullOrWhiteSpace(c.KeyPath) && !File.Exists(c.KeyPath))
            errors.Add($"{where}.keyPath '{c.KeyPath}' does not exist.");
        if (!string.IsNullOrWhiteSpace(c.Thumbprint))
            errors.Add($"{where}.thumbprint is for source Store.");
        if (c.Password is not null)
            ValidateSecret(c.Password, $"{where}.password", errors);
    }

    // Copying a thumbprint from the Windows certificate manager often brings spaces and an invisible
    // left-to-right mark (U+200E) at the start: both are removed.
    internal static string NormalizeThumbprint(string? thumbprint) =>
        new((thumbprint ?? "").Where(ch => !char.IsWhiteSpace(ch) && ch != ':' && ch != '\u200e').ToArray());

    internal static bool IsPkcs12(string path) =>
        System.IO.Path.GetExtension(path).ToLowerInvariant() is ".pfx" or ".p12";

    private static void ValidateAuthentication(AuthenticationOptions a, List<string> errors)
    {
        switch (a.Type)
        {
            case AuthenticationType.Anonymous:
                break;

            case AuthenticationType.UserName:
                if (string.IsNullOrWhiteSpace(a.UserName))
                    errors.Add("authentication.userName is required when type is UserName.");
                // A password is optional in MQTT, but when given it must point to a secret, never be plain text.
                if (a.Password is not null)
                    ValidateSecret(a.Password, "authentication.password", errors);
                if (a.Token is not null)
                    errors.Add("authentication.token is only for type Jwt.");
                if (a.Sas is not null)
                    errors.Add("authentication.sas is only for type AzureSas.");
                break;

            case AuthenticationType.Jwt:
                if (a.Token is null)
                    errors.Add("authentication.token is required when type is Jwt.");
                else
                    ValidateSecret(a.Token, "authentication.token", errors);
                if (a.Password is not null)
                    errors.Add("authentication.password is not used with type Jwt: the token takes its place.");
                if (!Enum.IsDefined(a.TokenIn))
                    errors.Add("authentication.tokenIn is not valid.");
                else if (a.TokenIn == TokenLocation.UserName && !string.IsNullOrWhiteSpace(a.UserName))
                    errors.Add("authentication.userName must be empty when tokenIn is UserName: the token is the user name.");
                if (a.RenewBeforeExpirySeconds < 0)
                    errors.Add("authentication.renewBeforeExpirySeconds must be 0 or greater.");
                if (a.Sas is not null)
                    errors.Add("authentication.sas is only for type AzureSas.");
                break;

            case AuthenticationType.AzureSas:
                if (string.IsNullOrWhiteSpace(a.UserName))
                    errors.Add("authentication.userName is required when type is AzureSas (for IoT Hub: {hub}.azure-devices.net/{deviceId}/?api-version=2021-04-12).");
                if (a.Password is not null || a.Token is not null)
                    errors.Add("authentication.password and authentication.token are not used with type AzureSas: the driver makes the token.");
                if (a.RenewBeforeExpirySeconds < 0)
                    errors.Add("authentication.renewBeforeExpirySeconds must be 0 or greater.");
                if (a.Sas is null)
                {
                    errors.Add("authentication.sas is required when type is AzureSas.");
                    break;
                }
                if (string.IsNullOrWhiteSpace(a.Sas.ResourceUri))
                    errors.Add("authentication.sas.resourceUri is required (for IoT Hub: {hub}.azure-devices.net/devices/{deviceId}).");
                if (a.Sas.Key is null)
                    errors.Add("authentication.sas.key is required.");
                else
                    ValidateSecret(a.Sas.Key, "authentication.sas.key", errors);
                if (a.Sas.ValiditySeconds is < 60 or > 31_536_000)
                    errors.Add("authentication.sas.validitySeconds must be between 60 (1 minute) and 31536000 (1 year).");
                break;

            case AuthenticationType.Enhanced:
                if (a.Password is not null || a.Token is not null || a.Sas is not null)
                    errors.Add("authentication.password, token and sas are not used with type Enhanced: put the data in authentication.enhanced.data.");
                if (a.RenewBeforeExpirySeconds < 0)
                    errors.Add("authentication.renewBeforeExpirySeconds must be 0 or greater.");
                if (a.Enhanced is null)
                {
                    errors.Add("authentication.enhanced is required when type is Enhanced.");
                    break;
                }
                if (string.IsNullOrWhiteSpace(a.Enhanced.Method))
                    errors.Add("authentication.enhanced.method is required (for Azure Event Grid: OAUTH2-JWT).");
                else if (a.Enhanced.Method.Trim() != a.Enhanced.Method || Encoding.UTF8.GetByteCount(a.Enhanced.Method) > MaxTopicBytes)
                    errors.Add("authentication.enhanced.method must have no spaces around it and at most 65535 bytes.");
                if (a.Enhanced.Data is not null)
                    ValidateSecret(a.Enhanced.Data, "authentication.enhanced.data", errors);
                break;

            default:
                errors.Add("authentication.type is not valid.");
                break;
        }

        if (a.Enhanced is not null && a.Type != AuthenticationType.Enhanced)
            errors.Add("authentication.enhanced is only for type Enhanced.");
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
            case SecretSource.Application when string.IsNullOrWhiteSpace(s.Name):
                errors.Add($"{where}.name (the key the application understands) is required when source is Application.");
                break;
        }
    }

    private static void ValidateSparkplugSource(SparkplugSource s, string where, List<string> errors)
    {
        if (!IsValidTopicLevel(s.GroupId, out var groupError))
            errors.Add($"{where}.groupId '{s.GroupId}' {groupError}.");
        if (!IsValidTopicLevel(s.EdgeNodeId, out var nodeError))
            errors.Add($"{where}.edgeNodeId '{s.EdgeNodeId}' {nodeError}.");
        if (s.DeviceId is not null && !IsValidTopicLevel(s.DeviceId, out var deviceError))
            errors.Add($"{where}.deviceId '{s.DeviceId}' {deviceError}.");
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
        if (e.MinTemplateStations < 2)
            errors.Add("explorer.minTemplateStations must be 2 or greater: a template is for several stations.");
        RequirePositive(e.MaxSuggestedTemplates, "explorer.maxSuggestedTemplates", errors);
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

        if (s.Sparkplug is not null)
            ValidateSparkplugSource(s.Sparkplug, "sparkplug", errors);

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

            if (s.Sparkplug is not null)
            {
                // Sparkplug: the metric's name instead of a topic; the payload is not JSON.
                if (string.IsNullOrWhiteSpace(v.Metric))
                    errors.Add($"{where}.metric is required in a Sparkplug station (the metric's name, as in the BIRTH).");
                if (!string.IsNullOrEmpty(v.Topic))
                    errors.Add($"{where}.topic must be empty in a Sparkplug station: the driver finds the metric by its name.");
                if (!string.IsNullOrWhiteSpace(v.JsonPath) || !string.IsNullOrWhiteSpace(v.TimestampPath))
                    errors.Add($"{where}: jsonPath and timestampPath do not apply to Sparkplug metrics.");
            }
            else
            {
                if (!IsValidTopic(v.Topic, out var topicError))
                    errors.Add($"{where}.topic '{v.Topic}' {topicError}.");
                if (v.Metric is not null)
                    errors.Add($"{where}.metric is only for Sparkplug stations: add the station's sparkplug section.");
            }

            if (!Enum.IsDefined(v.DataType))
                errors.Add($"{where}.dataType is not valid.");

            if (s.Sparkplug is null && !string.IsNullOrWhiteSpace(v.JsonPath) && !JsonPath.TryParse(v.JsonPath, out _, out var pathError))
                errors.Add($"{where}.jsonPath '{v.JsonPath}' is not valid: {pathError}.");

            if (s.Sparkplug is null && !string.IsNullOrWhiteSpace(v.TimestampPath) && !JsonPath.TryParse(v.TimestampPath, out _, out var tsError))
                errors.Add($"{where}.timestampPath '{v.TimestampPath}' is not valid: {tsError}.");

            if (v.StaleAfterMs is <= 0)
                errors.Add($"{where}.staleAfterMs must be greater than 0.");
        }

        return errors;
    }

    private static List<string> ValidateTemplate(TemplateDefinition t)
    {
        var errors = new List<string>();
        const string placeholder = TemplateDefinition.Placeholder;

        if (t.SchemaVersion != SupportedSchemaVersion)
            errors.Add($"schemaVersion {t.SchemaVersion} is not supported; expected {SupportedSchemaVersion}.");

        if (string.IsNullOrWhiteSpace(t.TemplateId))
            errors.Add("templateId is required.");

        if (string.IsNullOrWhiteSpace(t.StationIdFormat) || !t.StationIdFormat.Contains(placeholder, StringComparison.Ordinal))
            errors.Add($"stationIdFormat must contain {placeholder}, so that each station gets its own id.");

        if (t.StaleAfterMs is <= 0)
            errors.Add("staleAfterMs must be greater than 0.");

        if (t.Variables is null || t.Variables.Count == 0)
        {
            errors.Add("variables must contain at least one variable.");
        }
        else
        {
            // Check the variables as a station would see them, with a sample value in the placeholder,
            // then the rules that only templates have.
            var asStation = new StationDefinition
            {
                StationId = "x",
                Sparkplug = t.Sparkplug is null ? null : new SparkplugSource(),
                Variables = t.Variables.Select(v => v is null ? null! : new VariableDefinition
                {
                    Name = v.Name,
                    Topic = (v.Topic ?? "").Replace(placeholder, "x", StringComparison.Ordinal),
                    Metric = v.Metric,
                    DataType = v.DataType,
                    JsonPath = v.JsonPath,
                    TimestampPath = v.TimestampPath,
                    StaleAfterMs = v.StaleAfterMs
                }).ToList()
            };
            errors.AddRange(ValidateStation(asStation).Where(e => e.StartsWith("variables[", StringComparison.Ordinal)));

            for (var i = 0; t.Sparkplug is null && i < t.Variables.Count; i++)
            {
                var topic = t.Variables[i]?.Topic;
                if (string.IsNullOrEmpty(topic))
                    continue;
                var levels = topic.Split('/');
                var count = levels.Count(l => l == placeholder);
                if (count != 1)
                    errors.Add($"variables[{i}].topic '{topic}' must contain {placeholder} exactly once, as a whole level (for example plant/{placeholder}/temperature).");
                else if (topic.Replace(placeholder, "", StringComparison.Ordinal).IndexOfAny(['{', '}']) >= 0)
                    errors.Add($"variables[{i}].topic '{topic}' has braces other than {placeholder}; check the spelling of the placeholder.");
            }
        }

        if (t.Sparkplug is { } sp)
        {
            ValidateSparkplugSource(new SparkplugSource
            {
                GroupId = sp.GroupId,
                EdgeNodeId = sp.EdgeNodeId?.Replace(placeholder, "x", StringComparison.Ordinal) ?? "",
                DeviceId = sp.DeviceId?.Replace(placeholder, "x", StringComparison.Ordinal)
            }, "sparkplug", errors);
            var inNode = sp.EdgeNodeId == placeholder;
            var inDevice = sp.DeviceId == placeholder;
            if (sp.GroupId?.Contains(placeholder, StringComparison.Ordinal) == true)
                errors.Add($"sparkplug.groupId cannot contain {placeholder}: put it in edgeNodeId or deviceId.");
            if (inNode == inDevice)
                errors.Add($"sparkplug: exactly one of edgeNodeId and deviceId must be {placeholder} (the whole value).");
        }

        var stations = t.Stations ?? [];
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < stations.Count; i++)
        {
            if (!IsValidTopicLevel(stations[i], out var levelError))
                errors.Add($"stations[{i}] '{stations[i]}' {levelError}.");
            else if (!seen.Add(stations[i]))
                errors.Add($"stations[{i}] '{stations[i]}' is duplicated.");
        }

        var d = t.Discovery;
        if (d is null)
        {
            errors.Add("discovery must not be null; leave it out to turn discovery off.");
        }
        else
        {
            RequirePositive(d.MaxStations, "discovery.maxStations", errors);
            CheckPatterns(d.Include, "discovery.include", errors);
            CheckPatterns(d.Exclude, "discovery.exclude", errors);
            if (!d.Enabled && stations.Count == 0)
                errors.Add("The template creates no station: list some in stations, or set discovery.enabled.");
        }

        return errors;
    }

    private static void CheckPatterns(List<string>? patterns, string where, List<string> errors)
    {
        if (patterns is null)
            return;
        for (var i = 0; i < patterns.Count; i++)
            if (string.IsNullOrEmpty(patterns[i]))
                errors.Add($"{where}[{i}] must not be empty.");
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
