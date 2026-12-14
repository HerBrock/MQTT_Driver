using MqttDriver.Configuration;

namespace MqttDriver.Tests;

// TLS against the in-process broker: a private CA, strict validation and client certificates (mutual TLS).
// The certificates are made once for the whole class (RSA keys are slow to create).
public class TlsTests(TestCertificates certs) : IClassFixture<TestCertificates>
{
    private readonly TestCertificates _certs = certs;

    private DriverConfig Config(TestBroker broker, Action<TlsOptions>? change = null) => broker.Config(c =>
    {
        c.Tls.Enabled = true;
        c.Tls.CaCertificatePath = _certs.CaPath;
        c.Reconnect.Enabled = false;
        change?.Invoke(c.Tls);
    });

    private static async Task<object?> ReadOne(IMqttDriver driver, TestBroker broker)
    {
        await broker.PublishAsync("secure/st01/temp", "21.5", retain: true);
        var station = new StationDefinition
        {
            StationId = "S1",
            Variables = [new VariableDefinition { Name = "T", Topic = "secure/st01/temp", DataType = VariableDataType.Double }]
        };
        await driver.AddStationAsync(station);
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            var value = (await driver.ReadStationAsync(station)).Values[0];
            if (value.Quality == Quality.Good)
                return value.Value;
            await Task.Delay(20);
        }
        return null;
    }

    [Fact]
    public async Task Connects_to_a_broker_signed_by_the_private_ca()
    {
        await using var broker = await TestBroker.StartTlsAsync(_certs);
        await using var driver = MqttDriverFactory.Create(Config(broker));
        await driver.ConnectAsync();
        Assert.Equal(21.5, await ReadOne(driver, broker));
    }

    [Fact]
    public async Task Refuses_a_broker_the_driver_does_not_trust()
    {
        await using var broker = await TestBroker.StartTlsAsync(_certs);
        await using var driver = MqttDriverFactory.Create(Config(broker, t => t.CaCertificatePath = null));
        await Assert.ThrowsAnyAsync<Exception>(() => driver.ConnectAsync());
        Assert.Equal(DriverState.Disconnected, driver.State);
    }

    [Fact]
    public async Task Refuses_a_broker_whose_name_does_not_match()
    {
        // The certificate is for localhost and 127.0.0.1; 127.0.0.2 is the same machine but another name.
        await using var broker = await TestBroker.StartTlsAsync(_certs);
        var config = Config(broker);
        config.Broker.Host = "127.0.0.2";
        await using var driver = MqttDriverFactory.Create(config);
        await Assert.ThrowsAnyAsync<Exception>(() => driver.ConnectAsync());
    }

    [Fact]
    public async Task Tls13_only_works()
    {
        await using var broker = await TestBroker.StartTlsAsync(_certs);
        await using var driver = MqttDriverFactory.Create(Config(broker, t => t.MinimumVersion = TlsVersion.Tls13));
        await driver.ConnectAsync();
        Assert.Equal(DriverState.Connected, driver.State);
    }

    [Fact]
    public async Task Mutual_tls_with_a_pfx_file()
    {
        Environment.SetEnvironmentVariable("MQTT_DRIVER_TEST_PFX", TestCertificates.PfxPassword);
        await using var broker = await TestBroker.StartTlsAsync(_certs, requireClientCertificate: true);
        await using var driver = MqttDriverFactory.Create(Config(broker, t => t.ClientCertificate = new ClientCertificateOptions
        {
            Path = _certs.ClientPfxPath,
            Password = new SecretReference { Source = SecretSource.Environment, Name = "MQTT_DRIVER_TEST_PFX" }
        }));
        await driver.ConnectAsync();
        Assert.Equal(21.5, await ReadOne(driver, broker));
        Assert.Contains("CN=mqtt-driver-test-client", broker.ClientCertificateSubjects);
    }

    [Fact]
    public async Task Mutual_tls_with_pem_certificate_and_key_files()
    {
        await using var broker = await TestBroker.StartTlsAsync(_certs, requireClientCertificate: true);
        await using var driver = MqttDriverFactory.Create(Config(broker, t => t.ClientCertificate = new ClientCertificateOptions
        {
            Path = _certs.ClientCertPemPath,
            KeyPath = _certs.ClientKeyPemPath
        }));
        await driver.ConnectAsync();
        Assert.Equal(21.5, await ReadOne(driver, broker));
    }

    [Fact]
    public async Task Mutual_tls_with_one_pem_file_holding_certificate_and_key()
    {
        await using var broker = await TestBroker.StartTlsAsync(_certs, requireClientCertificate: true);
        await using var driver = MqttDriverFactory.Create(Config(broker, t => t.ClientCertificate = new ClientCertificateOptions
        {
            Path = _certs.ClientCombinedPemPath
        }));
        await driver.ConnectAsync();
        Assert.Equal(DriverState.Connected, driver.State);
    }

    [Fact]
    public async Task Mutual_tls_with_an_encrypted_pem_key()
    {
        Environment.SetEnvironmentVariable("MQTT_DRIVER_TEST_KEY", TestCertificates.PfxPassword);
        await using var broker = await TestBroker.StartTlsAsync(_certs, requireClientCertificate: true);
        await using var driver = MqttDriverFactory.Create(Config(broker, t => t.ClientCertificate = new ClientCertificateOptions
        {
            Path = _certs.ClientCertPemPath,
            KeyPath = _certs.ClientEncryptedKeyPemPath,
            Password = new SecretReference { Source = SecretSource.Environment, Name = "MQTT_DRIVER_TEST_KEY" }
        }));
        await driver.ConnectAsync();
        Assert.Equal(DriverState.Connected, driver.State);
    }

    [Fact]
    public async Task Without_a_client_certificate_the_broker_refuses()
    {
        await using var broker = await TestBroker.StartTlsAsync(_certs, requireClientCertificate: true);
        await using var driver = MqttDriverFactory.Create(Config(broker));
        await Assert.ThrowsAnyAsync<Exception>(() => driver.ConnectAsync());
    }

    [Fact]
    public async Task A_client_certificate_from_another_ca_is_refused()
    {
        Environment.SetEnvironmentVariable("MQTT_DRIVER_TEST_PFX", TestCertificates.PfxPassword);
        await using var broker = await TestBroker.StartTlsAsync(_certs, requireClientCertificate: true);
        await using var driver = MqttDriverFactory.Create(Config(broker, t => t.ClientCertificate = new ClientCertificateOptions
        {
            Path = _certs.StrangerPfxPath,
            Password = new SecretReference { Source = SecretSource.Environment, Name = "MQTT_DRIVER_TEST_PFX" }
        }));
        await Assert.ThrowsAnyAsync<Exception>(() => driver.ConnectAsync());
    }

    [Fact]
    public async Task A_wrong_pfx_password_is_a_clear_config_error_without_the_password()
    {
        Environment.SetEnvironmentVariable("MQTT_DRIVER_TEST_WRONG", "not-the-password");
        await using var broker = await TestBroker.StartTlsAsync(_certs, requireClientCertificate: true);
        await using var driver = MqttDriverFactory.Create(Config(broker, t => t.ClientCertificate = new ClientCertificateOptions
        {
            Path = _certs.ClientPfxPath,
            Password = new SecretReference { Source = SecretSource.Environment, Name = "MQTT_DRIVER_TEST_WRONG" }
        }));
        var ex = await Assert.ThrowsAsync<DriverConfigException>(() => driver.ConnectAsync());
        Assert.Contains("tls.clientCertificate", ex.Message);
        Assert.DoesNotContain("not-the-password", ex.Message);
    }

    [Fact]
    public async Task A_certificate_without_its_key_is_a_clear_config_error()
    {
        await using var broker = await TestBroker.StartTlsAsync(_certs, requireClientCertificate: true);
        await using var driver = MqttDriverFactory.Create(Config(broker, t => t.ClientCertificate = new ClientCertificateOptions
        {
            Path = _certs.CaPath // a certificate, but no key anywhere
        }));
        var ex = await Assert.ThrowsAsync<DriverConfigException>(() => driver.ConnectAsync());
        Assert.Contains("tls.clientCertificate", ex.Message);
    }

    [Fact]
    public async Task A_thumbprint_not_in_the_store_is_a_clear_config_error()
    {
        await using var broker = await TestBroker.StartTlsAsync(_certs, requireClientCertificate: true);
        await using var driver = MqttDriverFactory.Create(Config(broker, t => t.ClientCertificate = new ClientCertificateOptions
        {
            Source = ClientCertificateSource.Store,
            Thumbprint = new string('A', 40)
        }));
        var ex = await Assert.ThrowsAsync<DriverConfigException>(() => driver.ConnectAsync());
        Assert.Contains("tls.clientCertificate", ex.Message);
    }

    [Fact]
    public async Task Alpn_protocols_are_announced_and_a_broker_without_alpn_still_accepts()
    {
        await using var broker = await TestBroker.StartTlsAsync(_certs);
        var config = Config(broker, t => t.AlpnProtocols = ["x-amzn-mqtt-ca"]);

        var options = MqttDriver.Internal.ClientOptionsFactory.Build(config, "id", null, null);
        Assert.Equal(["x-amzn-mqtt-ca"], options.ChannelOptions.TlsOptions.ApplicationProtocols.Select(p => p.ToString()));

        await using var driver = MqttDriverFactory.Create(config);
        await driver.ConnectAsync();
        Assert.Equal(DriverState.Connected, driver.State);
    }

    // ---------- Validation of the JSON ----------

    [Fact]
    public void Alpn_needs_tls_and_valid_names() =>
        Assert.All(new[] { "alpnProtocols is set but tls.enabled is false", "alpnProtocols[0] must have 1 to 255 bytes" },
            e => Assert.Contains(e, Errors("""{ "enabled": false, "alpnProtocols": [ "" ] }""")));

    private static string Errors(string tls) => string.Join('\n', Assert.Throws<DriverConfigException>(() =>
        ConfigLoader.ParseDriverConfig($$"""{ "broker": { "host": "h" }, "tls": {{tls}} }""")).Errors);

    [Fact]
    public void Client_certificate_needs_tls() =>
        Assert.Contains("only works over TLS", Errors($$"""{ "enabled": false, "clientCertificate": { "path": "{{Escape(_certs.ClientPfxPath)}}" } }"""));

    [Fact]
    public void File_source_checks_paths_and_store_fields() =>
        Assert.All(new[] { ".path 'nope.pfx' does not exist", "keyPath is only for PEM", "keyPath 'nope.key' does not exist", "thumbprint is for source Store" },
            e => Assert.Contains(e, Errors("""{ "enabled": true, "clientCertificate": { "path": "nope.pfx", "keyPath": "nope.key", "thumbprint": "AB" } }""")));

    [Fact]
    public void Store_source_checks_the_thumbprint() =>
        Assert.All(new[] { "40 hexadecimal", "path, keyPath and password are for source File" },
            e => Assert.Contains(e, Errors("""{ "enabled": true, "clientCertificate": { "source": "Store", "thumbprint": "XYZ", "path": "a.pfx" } }""")));

    [Fact]
    public void Thumbprint_copied_from_windows_is_accepted()
    {
        var config = ConfigLoader.ParseDriverConfig("""
            { "broker": { "host": "h" }, "tls": { "enabled": true,
              "clientCertificate": { "source": "Store", "storeLocation": "LocalMachine", "thumbprint": "‎a1 b2 c3 d4 e5 f6 a1 b2 c3 d4 e5 f6 a1 b2 c3 d4 e5 f6 a1 b2" } } }
            """);
        Assert.Equal(CertificateStoreLocation.LocalMachine, config.Tls.ClientCertificate!.StoreLocation);
    }

    [Fact]
    public void Client_certificate_password_is_a_secret_reference() =>
        Assert.Contains("password.name", Errors($$"""{ "enabled": true, "clientCertificate": { "path": "{{Escape(_certs.ClientPfxPath)}}", "password": { "source": "Environment" } } }"""));

    private static string Escape(string path) => path.Replace("\\", "\\\\");
}
