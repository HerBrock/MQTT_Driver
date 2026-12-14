using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MqttDriver.Configuration;
using MqttDriver.Internal;

namespace MqttDriver;

/// <summary>Creates drivers. This is the entry point of the library.</summary>
public static class MqttDriverFactory
{
    /// <param name="config">Configuration, usually from <see cref="ConfigLoader.LoadDriverConfig"/>. It is validated again here.</param>
    /// <param name="loggerFactory">
    /// Where log messages go. The application decides (console, file...).
    /// If null, nothing is logged.
    /// </param>
    /// <param name="secretProvider">
    /// Optional. Gives the secrets the configuration marks with <c>"source": "Application"</c>
    /// (for example a JWT the application gets from its identity provider). Needed only if there are any.
    /// </param>
    /// <exception cref="DriverConfigException">The configuration is not valid.</exception>
    public static IMqttDriver Create(DriverConfig config, ILoggerFactory? loggerFactory = null, SecretProvider? secretProvider = null)
    {
        ArgumentNullException.ThrowIfNull(config);
        ConfigLoader.Validate(config);
        return new MqttClientDriver(config, loggerFactory ?? NullLoggerFactory.Instance, secretProvider);
    }
}
