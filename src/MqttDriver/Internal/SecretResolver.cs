using MqttDriver.Configuration;

namespace MqttDriver.Internal;

/// <summary>Reads a secret from any source, including the application's <see cref="SecretProvider"/>.</summary>
internal sealed class SecretResolver(SecretProvider? provider)
{
    public async ValueTask<string> ResolveAsync(SecretReference reference, string field, CancellationToken ct)
    {
        if (reference.Source != SecretSource.Application)
            return SecretProtector.Resolve(reference, field);

        if (provider is null)
            throw new DriverConfigException(field,
                [$"{field} comes from the application (source Application), but no secretProvider was passed to MqttDriverFactory.Create."]);

        string? value;
        try
        {
            value = await provider(new SecretRequest(field, reference.Name!), ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw new DriverConfigException(field, [$"The application could not give {field} ('{reference.Name}'): {ex.Message}"], ex);
        }

        if (string.IsNullOrEmpty(value))
            throw new DriverConfigException(field, [$"The application gave an empty {field} ('{reference.Name}')."]);
        return value;
    }
}
