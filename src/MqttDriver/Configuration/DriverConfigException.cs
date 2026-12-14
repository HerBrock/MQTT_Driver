namespace MqttDriver.Configuration;

/// <summary>
/// Thrown when a configuration or station JSON file is not valid.
/// <see cref="Errors"/> holds every problem found, not just the first one,
/// so the application can fix them all at once.
/// </summary>
public sealed class DriverConfigException : Exception
{
    public IReadOnlyList<string> Errors { get; }

    public DriverConfigException(string source, IReadOnlyList<string> errors, Exception? inner = null)
        : base($"Invalid configuration ({source}):{Environment.NewLine}- {string.Join(Environment.NewLine + "- ", errors)}", inner)
    {
        Errors = errors;
    }
}
