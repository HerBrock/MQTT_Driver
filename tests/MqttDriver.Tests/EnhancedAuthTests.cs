using System.Collections.Concurrent;
using MQTTnet.Protocol;
using MQTTnet.Server.EnhancedAuthentication;
using MqttDriver.Configuration;
using MqttDriver.Internal;

namespace MqttDriver.Tests;

// MQTT 5 enhanced authentication: method and data in the CONNECT, single step only, renewal of the data.
public class EnhancedAuthTests : IAsyncLifetime
{
    private TestBroker _broker = null!;

    public async Task InitializeAsync() => _broker = await TestBroker.StartAsync();

    public async Task DisposeAsync() => await _broker.DisposeAsync();

    private List<(string? Method, string? Data)> Authentications()
    {
        lock (_broker.Authentications)
            return [.. _broker.Authentications];
    }

    private DriverConfig Config(Action<EnhancedAuthenticationOptions>? enhanced = null, Action<AuthenticationOptions>? auth = null) => _broker.Config(c =>
    {
        c.Authentication.Type = AuthenticationType.Enhanced;
        c.Authentication.Enhanced = new EnhancedAuthenticationOptions
        {
            Method = "OAUTH2-JWT",
            Data = new SecretReference { Source = SecretSource.Application, Name = "event-grid-token" }
        };
        enhanced?.Invoke(c.Authentication.Enhanced);
        auth?.Invoke(c.Authentication);
    });

    private static SecretProvider Gives(string data) => (_, _) => ValueTask.FromResult(data);

    [Fact]
    public async Task Method_and_data_go_in_the_connect()
    {
        var token = JwtTests.Token(DateTime.UtcNow.AddHours(1));
        await using var driver = MqttDriverFactory.Create(Config(auth: a => a.UserName = "plant-driver"), secretProvider: Gives(token));
        await driver.ConnectAsync();

        Assert.Equal(("OAUTH2-JWT", token), Authentications().Single());
        Assert.Equal("plant-driver", _broker.Connects.Single().UserName);
    }

    [Fact]
    public async Task Data_is_optional()
    {
        await using var driver = MqttDriverFactory.Create(Config(e => { e.Method = "CUSTOM"; e.Data = null; }));
        await driver.ConnectAsync();
        var (method, data) = Authentications().Single();
        Assert.Equal("CUSTOM", method);
        Assert.True(string.IsNullOrEmpty(data));
    }

    [Fact]
    public async Task The_application_is_asked_with_field_and_name()
    {
        var requests = new ConcurrentQueue<SecretRequest>();
        await using var driver = MqttDriverFactory.Create(Config(), secretProvider: (request, _) =>
        {
            requests.Enqueue(request);
            return ValueTask.FromResult("opaque-data");
        });
        await driver.ConnectAsync();
        Assert.Equal(new SecretRequest("authentication.enhanced.data", "event-grid-token"), requests.Single());
    }

    [Fact]
    public async Task A_method_the_broker_does_not_know_fails_the_connection()
    {
        _broker.OnValidating = e =>
        {
            if (e.AuthenticationMethod != "OAUTH2-JWT")
                e.ReasonCode = MqttConnectReasonCode.BadAuthenticationMethod;
            return Task.CompletedTask;
        };
        await using var driver = MqttDriverFactory.Create(Config(e => e.Method = "SCRAM-SHA-256"), secretProvider: Gives("x"));
        var ex = await Assert.ThrowsAsync<MqttBrokerRefusedException>(() => driver.ConnectAsync());
        Assert.Equal("BadAuthenticationMethod", ex.Reason);
        Assert.Equal(DriverState.Disconnected, driver.State);
    }

    [Fact]
    public async Task A_challenge_from_the_broker_fails_clearly_instead_of_hanging()
    {
        _broker.OnValidating = async e =>
        {
            try
            {
                await e.ExchangeEnhancedAuthenticationAsync(
                    new ExchangeEnhancedAuthenticationOptionsFactory().WithAuthenticationData("server-nonce").Build(), CancellationToken.None);
            }
            catch (Exception)
            {
                // The driver gave up on the challenge.
            }
            e.ReasonCode = MqttConnectReasonCode.NotAuthorized;
        };
        await using var driver = MqttDriverFactory.Create(Config(), secretProvider: Gives("x"));
        var ex = await Assert.ThrowsAsync<MqttBrokerRefusedException>(() => driver.ConnectAsync().WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.Equal(EnhancedAuthenticationHandler.ChallengeNotSupported, ex.Reason);
        Assert.Equal(DriverState.Disconnected, driver.State);
    }

    [Fact]
    public async Task An_expired_token_is_refused_before_connecting()
    {
        var token = JwtTests.Token(DateTime.UtcNow.AddMinutes(-1));
        await using var driver = MqttDriverFactory.Create(Config(), secretProvider: Gives(token));
        var ex = await Assert.ThrowsAsync<DriverConfigException>(() => driver.ConnectAsync());
        Assert.Contains("expired", ex.Message);
        Assert.DoesNotContain(token, ex.Message);
        Assert.Empty(Authentications());
    }

    [Fact]
    public async Task Renewal_by_reconnecting_keeps_the_driver_connected()
    {
        var issued = 0;
        await using var driver = MqttDriverFactory.Create(Config(e => e.Reauthenticate = false, a => a.RenewBeforeExpirySeconds = 2),
            secretProvider: (_, _) =>
            {
                var n = Interlocked.Increment(ref issued);
                return ValueTask.FromResult(JwtTests.Token(DateTime.UtcNow.AddSeconds(4), $"call-{n}"));
            });
        var states = new ConcurrentQueue<DriverState>();
        await driver.ConnectAsync();
        driver.StateChanged += (_, s) => states.Enqueue(s);

        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (Authentications().Count < 3 && DateTime.UtcNow < deadline)
            await Task.Delay(50);

        var auths = Authentications();
        Assert.True(auths.Count >= 3, $"Only {auths.Count} connections");
        Assert.Equal(auths.Count, auths.Select(a => a.Data).Distinct().Count());
        Assert.Empty(states);
        Assert.Equal(DriverState.Connected, driver.State);
    }

    [Fact]
    public async Task Renewal_by_reauthentication_falls_back_to_a_new_connection_with_the_new_token()
    {
        // The test broker does not support re-authentication and closes the connection, as some brokers do:
        // the driver must come back with the newest token. (Azure Event Grid keeps the connection open.)
        var issued = 0;
        await using var driver = MqttDriverFactory.Create(Config(auth: a => a.RenewBeforeExpirySeconds = 2),
            secretProvider: (_, _) =>
            {
                var n = Interlocked.Increment(ref issued);
                return ValueTask.FromResult(JwtTests.Token(DateTime.UtcNow.AddSeconds(4), $"call-{n}"));
            });
        await driver.ConnectAsync();
        var first = Authentications().Single().Data;

        var deadline = DateTime.UtcNow.AddSeconds(10);
        while ((Authentications().Count < 2 || driver.State != DriverState.Connected) && DateTime.UtcNow < deadline)
            await Task.Delay(50);

        Assert.True(Authentications().Count >= 2);
        Assert.NotEqual(first, Authentications()[1].Data);
        Assert.True(issued >= 2);
        Assert.Equal(DriverState.Connected, driver.State);
    }

    // ---------- Validation ----------

    private static string Errors(string json) => string.Join('\n', Assert.Throws<DriverConfigException>(() =>
        ConfigLoader.ParseDriverConfig(json)).Errors);

    private static string AuthErrors(string auth) => Errors($$"""{ "broker": { "host": "h" }, "authentication": {{auth}} }""");

    [Fact]
    public void Enhanced_needs_its_options_and_a_method()
    {
        Assert.Contains("enhanced is required", AuthErrors("""{ "type": "Enhanced" }"""));
        Assert.Contains("enhanced.method is required", AuthErrors("""{ "type": "Enhanced", "enhanced": { "method": " " } }"""));
    }

    [Fact]
    public void Enhanced_checks_its_fields() =>
        Assert.All(new[] { "not used with type Enhanced", "enhanced.data.name", "renewBeforeExpirySeconds" },
            e => Assert.Contains(e, AuthErrors("""
                { "type": "Enhanced", "password": { "source": "Environment", "name": "P" }, "renewBeforeExpirySeconds": -1,
                  "enhanced": { "method": "OAUTH2-JWT", "data": { "source": "Application" } } }
                """)));

    [Fact]
    public void Enhanced_needs_mqtt_5() =>
        Assert.Contains("needs MQTT 5", Errors("""
            { "broker": { "host": "h", "protocolVersion": "V311" },
              "authentication": { "type": "Enhanced", "enhanced": { "method": "OAUTH2-JWT" } } }
            """));

    [Fact]
    public void Enhanced_options_are_only_for_type_Enhanced() =>
        Assert.Contains("only for type Enhanced", AuthErrors("""{ "type": "UserName", "userName": "u", "enhanced": { "method": "X" } }"""));

    [Fact]
    public void A_valid_enhanced_config_loads()
    {
        var config = ConfigLoader.ParseDriverConfig("""
            { "broker": { "host": "h" },
              "authentication": { "type": "Enhanced", "enhanced": { "method": "OAUTH2-JWT", "data": { "source": "Application", "name": "t" } } } }
            """);
        Assert.True(config.Authentication.Enhanced!.Reauthenticate);
    }
}
