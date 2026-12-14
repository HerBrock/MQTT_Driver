using MqttDriver.Configuration;

namespace MqttDriver.Tests;

public class SecretProtectorTests
{
    [Fact]
    public void Environment_secret_is_read()
    {
        var name = $"MQTT_DRIVER_TEST_{Guid.NewGuid():N}";
        Environment.SetEnvironmentVariable(name, "s3cret");
        try
        {
            var value = SecretProtector.Resolve(new SecretReference { Source = SecretSource.Environment, Name = name }, "password");
            Assert.Equal("s3cret", value);
        }
        finally
        {
            Environment.SetEnvironmentVariable(name, null);
        }
    }

    [Fact]
    public void Missing_environment_variable_is_a_config_error()
    {
        var ex = Assert.Throws<DriverConfigException>(() => SecretProtector.Resolve(
            new SecretReference { Source = SecretSource.Environment, Name = "MQTT_DRIVER_TEST_NOT_SET" }, "password"));
        Assert.Contains("MQTT_DRIVER_TEST_NOT_SET", ex.Message);
    }

    [Fact]
    public void Dpapi_round_trip_on_windows()
    {
        if (!OperatingSystem.IsWindows())
        {
            Assert.Throws<PlatformNotSupportedException>(() => SecretProtector.Protect("x"));
            return;
        }

        var blob = SecretProtector.Protect("s3cret");
        Assert.DoesNotContain("s3cret", blob);
        var value = SecretProtector.Resolve(new SecretReference { Source = SecretSource.Dpapi, Value = blob }, "password");
        Assert.Equal("s3cret", value);
    }

    [Fact]
    public void Dpapi_blob_from_elsewhere_is_a_config_error()
    {
        var reference = new SecretReference { Source = SecretSource.Dpapi, Value = Convert.ToBase64String(new byte[32]) };
        Assert.Throws<DriverConfigException>(() => SecretProtector.Resolve(reference, "password"));
    }
}
