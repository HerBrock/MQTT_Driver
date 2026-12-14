using MqttDriver.Configuration;

namespace MqttDriver.Tests;

// Each [Fact] is a test. Read it as: "given this JSON, I expect this result".
public class ConfigLoaderTests
{
    // Finds the examples/ folder by walking up from the folder where the tests run.
    private static string ExamplesPath(params string[] parts)
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !Directory.Exists(Path.Combine(dir.FullName, "examples")))
            dir = dir.Parent;
        Assert.NotNull(dir);
        return Path.Combine([dir.FullName, "examples", .. parts]);
    }

    private const string MinimalConfig = """{ "broker": { "host": "localhost" } }""";

    private static DriverConfigException ConfigError(string json) =>
        Assert.Throws<DriverConfigException>(() => ConfigLoader.ParseDriverConfig(json));

    private static DriverConfigException StationError(string variablesJson, string extra = "") =>
        Assert.Throws<DriverConfigException>(() => ConfigLoader.ParseStation(
            $$"""{ "stationId": "S1", {{extra}} "variables": [ {{variablesJson}} ] }"""));

    // ---------- Configuration JSON ----------

    [Fact]
    public void Example_configs_are_valid()
    {
        var config = ConfigLoader.LoadDriverConfig(ExamplesPath("config.json"));
        Assert.Equal("localhost", config.Broker.Host);
        Assert.Equal("plant/", config.Explorer.DefaultRootTopic);

        var secure = ConfigLoader.LoadDriverConfig(ExamplesPath("config-secure.json"));
        Assert.True(secure.Tls.Enabled);
        Assert.Equal(SecretSource.Environment, secure.Authentication.Password!.Source);

        var websocket = ConfigLoader.LoadDriverConfig(ExamplesPath("config-websocket.json"));
        Assert.Equal(MqttTransport.WebSocket, websocket.Broker.Transport);

        var jwt = ConfigLoader.LoadDriverConfig(ExamplesPath("config-jwt.json"));
        Assert.Equal(AuthenticationType.Jwt, jwt.Authentication.Type);

        var sas = ConfigLoader.LoadDriverConfig(ExamplesPath("config-azure-iot-hub.json"));
        Assert.Equal(AuthenticationType.AzureSas, sas.Authentication.Type);

        var eventGrid = ConfigLoader.LoadDriverConfig(ExamplesPath("config-azure-event-grid.json"));
        Assert.Equal(AuthenticationType.Enhanced, eventGrid.Authentication.Type);
        Assert.Equal("OAUTH2-JWT", eventGrid.Authentication.Enhanced!.Method);
    }

    [Fact]
    public void Client_certificate_example_only_lacks_the_certificate_files()
    {
        // The example points at files each user creates; everything else in it must be valid.
        var errors = Assert.Throws<DriverConfigException>(() =>
            ConfigLoader.LoadDriverConfig(ExamplesPath("config-client-certificate.json"))).Errors;
        Assert.Equal(3, errors.Count);
        Assert.All(errors, e => Assert.Contains("does not exist", e));
    }

    [Fact]
    public void Minimal_config_uses_defaults()
    {
        var config = ConfigLoader.ParseDriverConfig(MinimalConfig);

        Assert.Equal(MqttTransport.Tcp, config.Broker.Transport);
        Assert.Equal(MqttProtocolVersion.V500, config.Broker.ProtocolVersion);
        Assert.Null(config.ClientId);
        Assert.False(config.Tls.Enabled);
        Assert.Equal(TlsVersion.Tls12, config.Tls.MinimumVersion);
        Assert.Equal(AuthenticationType.Anonymous, config.Authentication.Type);
        Assert.Equal(1, config.Subscription.Qos);
        Assert.Equal(60_000, config.Subscription.StaleAfterMs);
        Assert.False(config.Explorer.AllowFullBrokerScan);
        Assert.True(config.Reconnect.Enabled);
    }

    [Theory]
    [InlineData(MqttTransport.Tcp, false, 1883)]
    [InlineData(MqttTransport.Tcp, true, 8883)]
    [InlineData(MqttTransport.WebSocket, false, 80)]
    [InlineData(MqttTransport.WebSocket, true, 443)]
    public void Port_zero_means_the_usual_port(MqttTransport transport, bool tls, int expected)
    {
        var broker = new BrokerOptions { Host = "h", Transport = transport };
        Assert.Equal(expected, broker.EffectivePort(tls));
        broker.Port = 1234;
        Assert.Equal(1234, broker.EffectivePort(tls));
    }

    [Fact]
    public void Missing_host_is_an_error()
    {
        var ex = ConfigError("{}");
        Assert.Contains(ex.Errors, e => e.Contains("broker.host"));
    }

    [Theory]
    [InlineData("mqtt://localhost")]
    [InlineData("ws://broker:8080")]
    public void Host_with_a_scheme_is_an_error(string host)
    {
        var ex = ConfigError($$"""{ "broker": { "host": "{{host}}" } }""");
        Assert.Contains(ex.Errors, e => e.Contains("without a scheme"));
    }

    [Fact]
    public void Every_error_is_reported_at_once()
    {
        var ex = ConfigError("""
            {
              "broker": { "host": "", "port": 70000 },
              "timeouts": { "connectTimeoutMs": 0, "keepAliveSeconds": 0 },
              "subscription": { "qos": 2 },
              "explorer": { "maxTopics": 0 }
            }
            """);

        Assert.Contains(ex.Errors, e => e.Contains("broker.host"));
        Assert.Contains(ex.Errors, e => e.Contains("broker.port"));
        Assert.Contains(ex.Errors, e => e.Contains("timeouts.connectTimeoutMs"));
        Assert.Contains(ex.Errors, e => e.Contains("timeouts.keepAliveSeconds"));
        Assert.Contains(ex.Errors, e => e.Contains("subscription.qos"));
        Assert.Contains(ex.Errors, e => e.Contains("explorer.maxTopics"));
    }

    [Fact]
    public void Unknown_field_is_an_error()
    {
        var ex = ConfigError("""{ "broker": { "hots": "localhost" } }""");
        Assert.Contains("hots", ex.Message);
    }

    [Fact]
    public void Section_set_to_null_is_an_error()
    {
        var ex = ConfigError("""{ "broker": { "host": "h" }, "tls": null }""");
        Assert.Contains(ex.Errors, e => e == "tls is required.");
    }

    [Fact]
    public void Enum_as_number_is_an_error()
    {
        ConfigError("""{ "broker": { "host": "h", "transport": 1 } }""");
    }

    [Fact]
    public void WebSocket_path_must_start_with_slash()
    {
        var ex = ConfigError("""{ "broker": { "host": "h", "transport": "WebSocket", "webSocketPath": "mqtt" } }""");
        Assert.Contains(ex.Errors, e => e.Contains("webSocketPath"));
    }

    [Fact]
    public void Ca_certificate_that_does_not_exist_is_an_error()
    {
        var ex = ConfigError("""{ "broker": { "host": "h" }, "tls": { "enabled": true, "caCertificatePath": "nope/ca.pem" } }""");
        Assert.Contains(ex.Errors, e => e.Contains("does not exist"));
    }

    [Fact]
    public void Plain_text_password_is_not_accepted()
    {
        // A password must be a reference ({ "source": ..., ... }); a plain string does not even parse.
        var ex = ConfigError("""
            { "broker": { "host": "h" },
              "authentication": { "type": "UserName", "userName": "u", "password": "secret" } }
            """);
        Assert.Contains("Malformed JSON", ex.Message);
    }

    [Fact]
    public void UserName_authentication_needs_a_user_name()
    {
        var ex = ConfigError("""{ "broker": { "host": "h" }, "authentication": { "type": "UserName" } }""");
        Assert.Contains(ex.Errors, e => e.Contains("authentication.userName"));
    }

    [Theory]
    [InlineData("""{ "source": "Environment" }""", "name")]
    [InlineData("""{ "source": "Dpapi" }""", "value is required")]
    [InlineData("""{ "source": "Dpapi", "value": "not base64!" }""", "Base64")]
    public void Incomplete_secret_is_an_error(string secret, string expected)
    {
        var ex = ConfigError($$"""
            { "broker": { "host": "h" },
              "authentication": { "type": "UserName", "userName": "u", "password": {{secret}} } }
            """);
        Assert.Contains(ex.Errors, e => e.Contains(expected));
    }

    [Fact]
    public void Explorer_root_topic_cannot_have_wildcards()
    {
        var ex = ConfigError("""{ "broker": { "host": "h" }, "explorer": { "defaultRootTopic": "plant/#" } }""");
        Assert.Contains(ex.Errors, e => e.Contains("explorer.defaultRootTopic"));
    }

    [Fact]
    public void Config_built_in_code_can_be_validated()
    {
        var config = new DriverConfig { Broker = { Host = "localhost" } };
        ConfigLoader.Validate(config);

        config.Reconnect.MaxDelayMs = 1;
        var ex = Assert.Throws<DriverConfigException>(() => ConfigLoader.Validate(config));
        Assert.Contains(ex.Errors, e => e.Contains("reconnect.maxDelayMs"));
    }

    [Fact]
    public void Missing_file_is_an_error()
    {
        var ex = Assert.Throws<DriverConfigException>(() => ConfigLoader.LoadDriverConfig("does-not-exist.json"));
        Assert.Contains("does not exist", ex.Message);
    }

    // ---------- Station JSON ----------

    [Theory]
    [InlineData("EST01.json", 4)]
    [InlineData("EST02.json", 3)]
    [InlineData("EST03.json", 3)]
    [InlineData("SPARKPLUG-ST01.json", 3)]
    public void Example_stations_are_valid(string file, int variables)
    {
        var station = ConfigLoader.LoadStation(ExamplesPath("stations", file));
        Assert.Equal(variables, station.Variables.Count);
    }

    [Fact]
    public void Example_template_is_valid()
    {
        var template = ConfigLoader.LoadTemplate(ExamplesPath("templates", "TextStation.json"));
        Assert.Equal("TXT-st01", template.Expand("st01").StationId);
        Assert.True(template.Discovery.Enabled);
    }

    [Fact]
    public void Station_variable_defaults()
    {
        var station = ConfigLoader.ParseStation("""{ "stationId": "S1", "variables": [ { "name": "A", "topic": "t/a" } ] }""");
        var v = station.Variables[0];
        Assert.Equal(VariableDataType.String, v.DataType);
        Assert.Null(v.JsonPath);
        Assert.Null(v.StaleAfterMs);
    }

    [Fact]
    public void Station_without_variables_is_an_error()
    {
        var ex = Assert.Throws<DriverConfigException>(() => ConfigLoader.ParseStation("""{ "stationId": "S1", "variables": [] }"""));
        Assert.Contains(ex.Errors, e => e.Contains("at least one"));
    }

    [Theory]
    [InlineData("plant/+/temp")]
    [InlineData("plant/#")]
    [InlineData("")]
    public void Topic_must_be_exact(string topic)
    {
        var ex = StationError($$"""{ "name": "A", "topic": "{{topic}}" }""");
        Assert.Contains(ex.Errors, e => e.Contains("variables[0].topic"));
    }

    [Fact]
    public void Duplicated_name_is_an_error()
    {
        var ex = StationError("""{ "name": "A", "topic": "t/a" }, { "name": "a", "topic": "t/b" }""");
        Assert.Contains(ex.Errors, e => e.Contains("duplicated"));
    }

    [Fact]
    public void Unknown_data_type_is_an_error()
    {
        var ex = StationError("""{ "name": "A", "topic": "t/a", "dataType": "Float" }""");
        Assert.Contains("Malformed JSON", ex.Message);
    }

    [Fact]
    public void Invalid_json_paths_are_errors()
    {
        var ex = StationError("""{ "name": "A", "topic": "t/a", "jsonPath": "value", "timestampPath": "$..ts" }""");
        Assert.Contains(ex.Errors, e => e.Contains("variables[0].jsonPath"));
        Assert.Contains(ex.Errors, e => e.Contains("variables[0].timestampPath"));
    }

    [Fact]
    public void Stale_times_must_be_positive()
    {
        var ex = StationError("""{ "name": "A", "topic": "t/a", "staleAfterMs": 0 }""", """ "staleAfterMs": -1, """);
        Assert.Contains(ex.Errors, e => e == "staleAfterMs must be greater than 0.");
        Assert.Contains(ex.Errors, e => e.Contains("variables[0].staleAfterMs"));
    }
}
