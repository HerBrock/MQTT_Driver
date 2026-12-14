using System.Net;
using System.Security.Cryptography;
using System.Text;
using MqttDriver.Configuration;
using MqttDriver.Internal;

namespace MqttDriver.Tests;

// Azure SAS tokens: format, signature, connection and renewal.
public class AzureSasTests : IAsyncLifetime
{
    private const string Key = "c2hhcmVkLWFjY2Vzcy1rZXktZm9yLXRlc3RzLW9ubHk="; // Base64 of a test-only text
    private TestBroker _broker = null!;

    public async Task InitializeAsync() => _broker = await TestBroker.StartAsync();

    public async Task DisposeAsync() => await _broker.DisposeAsync();

    private static Dictionary<string, string> Fields(string token)
    {
        Assert.StartsWith("SharedAccessSignature ", token);
        return token["SharedAccessSignature ".Length..].Split('&')
            .Select(p => p.Split('=', 2))
            .ToDictionary(p => p[0], p => WebUtility.UrlDecode(p[1]));
    }

    [Fact]
    public void Token_has_the_documented_format_and_signature()
    {
        var expires = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var token = AzureSasToken.Create("contoso.azure-devices.net/devices/plant-driver", Key, null, expires);

        var f = Fields(token);
        Assert.Equal(["sr", "sig", "se"], f.Keys);
        Assert.Equal("contoso.azure-devices.net/devices/plant-driver", f["sr"]);
        Assert.Equal("1893456000", f["se"]);
        Assert.Contains("sr=contoso.azure-devices.net%2Fdevices%2Fplant-driver&", token);

        // Signature: HMAC-SHA256 of "{url-encoded resource}\n{expiry}" with the decoded key.
        var expected = Convert.ToBase64String(HMACSHA256.HashData(Convert.FromBase64String(Key),
            Encoding.UTF8.GetBytes("contoso.azure-devices.net%2Fdevices%2Fplant-driver\n1893456000")));
        Assert.Equal(expected, f["sig"]);
    }

    [Fact]
    public void Policy_name_is_added_as_skn()
    {
        var token = AzureSasToken.Create("contoso.azure-devices.net", Key, "iothubowner", DateTime.UtcNow.AddHours(1));
        Assert.Equal("iothubowner", Fields(token)["skn"]);
    }

    [Fact]
    public void A_key_that_is_not_base64_is_a_clear_error_without_the_key()
    {
        var ex = Assert.Throws<DriverConfigException>(() => AzureSasToken.Create("r", "not base64 !!", null, DateTime.UtcNow.AddHours(1)));
        Assert.Contains("not valid Base64", ex.Message);
        Assert.DoesNotContain("not base64 !!", ex.Message);
    }

    private DriverConfig Config(int validitySeconds = 3600, int renewBefore = 60) => _broker.Config(c =>
    {
        c.ClientId = "plant-driver";
        c.Authentication.Type = AuthenticationType.AzureSas;
        c.Authentication.UserName = "contoso.azure-devices.net/plant-driver/?api-version=2021-04-12";
        c.Authentication.RenewBeforeExpirySeconds = renewBefore;
        c.Authentication.Sas = new AzureSasOptions
        {
            ResourceUri = "contoso.azure-devices.net/devices/plant-driver",
            Key = new SecretReference { Source = SecretSource.Application, Name = "iothub-device-key" },
            ValiditySeconds = validitySeconds
        };
    });

    private List<(string? UserName, string? Password)> Connects()
    {
        lock (_broker.Connects)
            return [.. _broker.Connects];
    }

    [Fact]
    public async Task Connects_with_a_fresh_token_signed_with_the_key()
    {
        await using var driver = MqttDriverFactory.Create(Config(), secretProvider: (r, _) =>
            ValueTask.FromResult(r.Name == "iothub-device-key" ? Key : throw new InvalidOperationException()));
        var before = DateTimeOffset.UtcNow.ToUnixTimeSeconds();
        await driver.ConnectAsync();

        var (userName, password) = Connects().Single();
        Assert.Equal("contoso.azure-devices.net/plant-driver/?api-version=2021-04-12", userName);
        var expiry = long.Parse(Fields(password!)["se"]);
        Assert.InRange(expiry, before + 3599, before + 3601);
        Assert.Equal(password, AzureSasToken.Create("contoso.azure-devices.net/devices/plant-driver", Key, null,
            DateTime.UnixEpoch.AddSeconds(expiry)));
    }

    [Theory]
    [InlineData(3600, 60, 3540)] // renewed 60 s before the expiry
    [InlineData(60, 59, 30)]     // short token: halfway at the latest
    [InlineData(1, 60, 1)]       // never sooner than in one second
    [InlineData(-10, 60, 1)]     // already expired: renew right away (in one second)
    public void Renewal_time(int remainingSeconds, int beforeSeconds, int expectedDelaySeconds)
    {
        var now = new DateTime(2026, 12, 14, 12, 0, 0, DateTimeKind.Utc);
        var delay = MqttClientDriver.RenewalDelay(now.AddSeconds(remainingSeconds), now, beforeSeconds);
        Assert.Equal(TimeSpan.FromSeconds(expectedDelaySeconds), delay);
    }

    // ---------- Validation ----------

    private static string Errors(string auth) => string.Join('\n', Assert.Throws<DriverConfigException>(() =>
        ConfigLoader.ParseDriverConfig($$"""{ "broker": { "host": "h" }, "authentication": {{auth}} }""")).Errors);

    [Fact]
    public void AzureSas_needs_user_name_and_sas() =>
        Assert.All(new[] { "userName is required when type is AzureSas", "sas is required" },
            e => Assert.Contains(e, Errors("""{ "type": "AzureSas" }""")));

    [Fact]
    public void AzureSas_checks_its_fields() =>
        Assert.All(new[] { "resourceUri is required", "sas.key.name", "validitySeconds", "not used with type AzureSas" },
            e => Assert.Contains(e, Errors("""
                { "type": "AzureSas", "userName": "u", "password": { "source": "Environment", "name": "P" },
                  "sas": { "resourceUri": "", "key": { "source": "Environment" }, "validitySeconds": 10 } }
                """)));

    [Fact]
    public void Sas_is_only_for_AzureSas() =>
        Assert.Contains("only for type AzureSas", Errors("""{ "type": "Jwt", "token": { "source": "Environment", "name": "T" }, "sas": { } }"""));
}
