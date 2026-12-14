namespace MqttDriver;

/// <summary>
/// Gives the driver a secret the application keeps, for every secret of the configuration with
/// <c>"source": "Application"</c>: for example a JWT the application gets from its identity provider.
/// Called at every connection and reconnection, so it can return a fresh value each time.
/// Return the secret, or throw if it is not available; the exception message is logged, so never put the secret in it.
/// </summary>
public delegate ValueTask<string> SecretProvider(SecretRequest request, CancellationToken cancellationToken);

/// <param name="Field">The configuration field that needs it, for example <c>authentication.token</c>.</param>
/// <param name="Name">The <c>name</c> written in the configuration, the key the application understands.</param>
public sealed record SecretRequest(string Field, string Name);
