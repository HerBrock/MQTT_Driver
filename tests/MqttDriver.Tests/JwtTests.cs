using System.Collections.Concurrent;
using System.Text;
using MqttDriver.Configuration;
using MqttDriver.Internal;

namespace MqttDriver.Tests;

// JWT authentication: where the token comes from, where it goes, expiry and renewal.
public class JwtTests : IAsyncLifetime
{
    private TestBroker _broker = null!;

    public async Task InitializeAsync() => _broker = await TestBroker.StartAsync();

    public async Task DisposeAsync() => await _broker.DisposeAsync();

    /// <summary>A JWT-shaped token. The signature is fake: the driver never checks it, the broker does.</summary>
    internal static string Token(DateTime? expiresUtc, string subject = "driver")
    {
        static string B64(string json) => Convert.ToBase64String(Encoding.UTF8.GetBytes(json)).TrimEnd('=').Replace('+', '-').Replace('/', '_');
        var exp = expiresUtc is { } e ? $",\"exp\":{new DateTimeOffset(e).ToUnixTimeSeconds()}" : "";
        return $"{B64("""{"alg":"HS256","typ":"JWT"}""")}.{B64($$"""{"sub":"{{subject}}"{{exp}}}""")}.c2lnbmF0dXJl";
    }

    private List<(string? UserName, string? Password)> Connects()
    {
        lock (_broker.Connects)
            return [.. _broker.Connects];
    }

    private DriverConfig Config(Action<AuthenticationOptions> auth) => _broker.Config(c =>
    {
        c.Authentication.Type = AuthenticationType.Jwt;
        auth(c.Authentication);
    });

    private static SecretReference FromApp(string name = "plant-token") => new() { Source = SecretSource.Application, Name = name };

    [Fact]
    public async Task Token_from_the_environment_goes_in_the_password()
    {
        var token = Token(DateTime.UtcNow.AddHours(1));
        Environment.SetEnvironmentVariable("MQTT_DRIVER_TEST_JWT", token);
        await using var driver = MqttDriverFactory.Create(Config(a =>
        {
            a.UserName = "driver";
            a.Token = new SecretReference { Source = SecretSource.Environment, Name = "MQTT_DRIVER_TEST_JWT" };
        }));
        await driver.ConnectAsync();
        Assert.Equal(("driver", token), Connects().Single());
    }

    [Fact]
    public async Task Token_can_go_in_the_user_name()
    {
        var token = Token(null);
        await using var driver = MqttDriverFactory.Create(Config(a =>
        {
            a.Token = FromApp();
            a.TokenIn = TokenLocation.UserName;
        }), secretProvider: (_, _) => ValueTask.FromResult(token));
        await driver.ConnectAsync();
        var (userName, password) = Connects().Single();
        Assert.Equal(token, userName);
        Assert.True(string.IsNullOrEmpty(password)); // the broker library shows "no password" as empty
    }

    [Fact]
    public async Task Without_a_user_name_an_empty_one_is_sent_with_the_token()
    {
        var token = Token(null);
        await using var driver = MqttDriverFactory.Create(Config(a => a.Token = FromApp()), secretProvider: (_, _) => ValueTask.FromResult(token));
        await driver.ConnectAsync();
        Assert.Equal(("", token), Connects().Single());
    }

    [Fact]
    public async Task The_application_gives_the_token_and_is_asked_with_field_and_name()
    {
        var requests = new ConcurrentQueue<SecretRequest>();
        await using var driver = MqttDriverFactory.Create(Config(a => a.Token = FromApp("broker-a")), secretProvider: (request, _) =>
        {
            requests.Enqueue(request);
            return ValueTask.FromResult(Token(DateTime.UtcNow.AddHours(1)));
        });
        await driver.ConnectAsync();
        Assert.Equal(new SecretRequest("authentication.token", "broker-a"), requests.Single());
    }

    [Fact]
    public async Task Without_a_secret_provider_the_error_says_so()
    {
        await using var driver = MqttDriverFactory.Create(Config(a => a.Token = FromApp()));
        var ex = await Assert.ThrowsAsync<DriverConfigException>(() => driver.ConnectAsync());
        Assert.Contains("secretProvider", ex.Message);
        Assert.Equal(DriverState.Disconnected, driver.State);
    }

    [Fact]
    public async Task A_failing_provider_is_a_config_error()
    {
        await using var driver = MqttDriverFactory.Create(Config(a => a.Token = FromApp()),
            secretProvider: (_, _) => throw new InvalidOperationException("identity server down"));
        var ex = await Assert.ThrowsAsync<DriverConfigException>(() => driver.ConnectAsync());
        Assert.Contains("identity server down", ex.Message);
    }

    [Fact]
    public async Task An_expired_token_is_refused_before_connecting_and_never_shown()
    {
        var token = Token(DateTime.UtcNow.AddMinutes(-5));
        await using var driver = MqttDriverFactory.Create(Config(a => a.Token = FromApp()), secretProvider: (_, _) => ValueTask.FromResult(token));
        var ex = await Assert.ThrowsAsync<DriverConfigException>(() => driver.ConnectAsync());
        Assert.Contains("expired", ex.Message);
        Assert.DoesNotContain(token, ex.Message);
        Assert.Empty(Connects());
    }

    [Fact]
    public async Task A_token_the_broker_refuses_fails_the_connection()
    {
        _broker.AcceptCredentials = (_, password) => password == "the-good-one";
        await using var driver = MqttDriverFactory.Create(Config(a => a.Token = FromApp()),
            secretProvider: (_, _) => ValueTask.FromResult(Token(DateTime.UtcNow.AddHours(1))));
        var ex = await Assert.ThrowsAsync<MqttBrokerRefusedException>(() => driver.ConnectAsync());
        Assert.Equal("BadUserNameOrPassword", ex.Reason);
        Assert.Equal(DriverState.Disconnected, driver.State);
    }

    [Fact]
    public async Task A_wrong_password_fails_the_connection_too()
    {
        // Before 0.4.0 a refused CONNECT was not reported: the driver believed it was connected.
        _broker.AcceptCredentials = (_, password) => password == "right";
        Environment.SetEnvironmentVariable("MQTT_DRIVER_TEST_WRONG_PW", "wrong");
        await using var driver = MqttDriverFactory.Create(_broker.Config(c =>
        {
            c.Authentication.Type = AuthenticationType.UserName;
            c.Authentication.UserName = "u";
            c.Authentication.Password = new SecretReference { Source = SecretSource.Environment, Name = "MQTT_DRIVER_TEST_WRONG_PW" };
        }));
        await Assert.ThrowsAsync<MqttBrokerRefusedException>(() => driver.ConnectAsync());
        Assert.Equal(DriverState.Disconnected, driver.State);
    }

    [Fact]
    public async Task The_token_is_renewed_before_it_expires_without_losing_the_connection()
    {
        var issued = 0;
        await using var driver = MqttDriverFactory.Create(Config(a =>
        {
            a.Token = FromApp();
            a.RenewBeforeExpirySeconds = 2;
        }), secretProvider: (_, _) =>
        {
            // Each token lives 4 seconds: the driver must reconnect with a new one about every 2 seconds.
            Interlocked.Increment(ref issued);
            return ValueTask.FromResult(Token(DateTime.UtcNow.AddSeconds(4), $"call-{issued}"));
        });
        var states = new ConcurrentQueue<DriverState>();
        var station = new StationDefinition
        {
            StationId = "S",
            Variables = [new VariableDefinition { Name = "T", Topic = "jwt/temp", DataType = VariableDataType.Double }]
        };
        await driver.AddStationAsync(station);
        await driver.ConnectAsync();
        driver.StateChanged += (_, s) => states.Enqueue(s);

        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (Connects().Count < 3 && DateTime.UtcNow < deadline)
            await Task.Delay(50);

        var connects = Connects();
        Assert.True(connects.Count >= 3, $"Only {connects.Count} connections");
        Assert.Equal(connects.Count, connects.Select(c => c.Password).Distinct().Count()); // a new token each time
        Assert.Empty(states); // never seen as disconnected or reconnecting
        Assert.Equal(DriverState.Connected, driver.State);

        // Still subscribed after the renewals.
        await _broker.PublishAsync("jwt/temp", "7.5");
        deadline = DateTime.UtcNow.AddSeconds(5);
        while ((await driver.ReadStationAsync(station)).Values[0].Quality != Quality.Good && DateTime.UtcNow < deadline)
            await Task.Delay(20);
        Assert.Equal(7.5, (await driver.ReadStationAsync(station)).Values[0].Value);
    }

    [Fact]
    public async Task Renewal_can_be_turned_off()
    {
        await using var driver = MqttDriverFactory.Create(Config(a =>
        {
            a.Token = FromApp();
            a.RenewBeforeExpirySeconds = 0;
        }), secretProvider: (_, _) => ValueTask.FromResult(Token(DateTime.UtcNow.AddSeconds(3))));
        await driver.ConnectAsync();
        await Task.Delay(2_500);
        Assert.Single(Connects());
    }

    [Fact]
    public async Task A_reconnection_asks_for_the_token_again()
    {
        var calls = 0;
        await using var driver = MqttDriverFactory.Create(Config(a => a.Token = FromApp()), secretProvider: (_, _) =>
        {
            Interlocked.Increment(ref calls);
            return ValueTask.FromResult(Token(DateTime.UtcNow.AddHours(1)));
        });
        await driver.ConnectAsync();
        await _broker.StopAsync();
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (driver.State != DriverState.Reconnecting && DateTime.UtcNow < deadline)
            await Task.Delay(20);
        await _broker.RestartAsync();
        deadline = DateTime.UtcNow.AddSeconds(10);
        while (driver.State != DriverState.Connected && DateTime.UtcNow < deadline)
            await Task.Delay(20);

        Assert.Equal(DriverState.Connected, driver.State);
        Assert.True(calls >= 2);
    }

    // ---------- Expiry reading ----------

    [Fact]
    public void Expiry_is_read_from_the_exp_claim()
    {
        var exp = new DateTime(2030, 1, 2, 3, 4, 5, DateTimeKind.Utc);
        Assert.Equal(exp, JwtToken.Expiry(Token(exp)));
        Assert.Null(JwtToken.Expiry(Token(null)));
    }

    [Theory]
    [InlineData("not-a-jwt")]
    [InlineData("a.b")]
    [InlineData("a.!!!.c")]
    [InlineData("a..c")]
    [InlineData("eyJhIjoxfQ.eyJleHAiOiJ0b21vcnJvdyJ9.c")] // exp is text
    public void Anything_else_has_no_expiry(string token) => Assert.Null(JwtToken.Expiry(token));

    // ---------- Validation ----------

    private static string Errors(string auth) => string.Join('\n', Assert.Throws<DriverConfigException>(() =>
        ConfigLoader.ParseDriverConfig($$"""{ "broker": { "host": "h" }, "authentication": {{auth}} }""")).Errors);

    [Fact]
    public void Jwt_needs_a_token() => Assert.Contains("token is required", Errors("""{ "type": "Jwt" }"""));

    [Fact]
    public void Jwt_checks_its_fields() =>
        Assert.All(new[] { "password is not used with type Jwt", "userName must be empty when tokenIn is UserName", "renewBeforeExpirySeconds", "token.name" },
            e => Assert.Contains(e, Errors("""
                { "type": "Jwt", "userName": "u", "tokenIn": "UserName", "renewBeforeExpirySeconds": -1,
                  "token": { "source": "Application" }, "password": { "source": "Environment", "name": "X" } }
                """)));

    [Fact]
    public void Token_is_only_for_jwt() =>
        Assert.Contains("only for type Jwt", Errors("""{ "type": "UserName", "userName": "u", "token": { "source": "Environment", "name": "T" } }"""));

    [Fact]
    public void A_valid_jwt_config_parses()
    {
        var config = ConfigLoader.ParseDriverConfig("""
            { "broker": { "host": "h" }, "authentication": { "type": "Jwt", "userName": "driver",
              "token": { "source": "Application", "name": "plant-token" }, "renewBeforeExpirySeconds": 120 } }
            """);
        Assert.Equal(TokenLocation.Password, config.Authentication.TokenIn);
        Assert.Equal(120, config.Authentication.RenewBeforeExpirySeconds);
    }
}
