using System.Security.Cryptography;
using System.Text;

namespace MqttDriver.Configuration;

/// <summary>
/// Reads the secrets that the JSON points to (<see cref="SecretReference"/>), and encrypts new ones with Windows DPAPI.
/// The driver never logs a secret and never keeps it on disk.
/// </summary>
public static class SecretProtector
{
    // Extra entropy so that a DPAPI blob made by another program cannot be passed off as ours by mistake.
    private static readonly byte[] Entropy = Encoding.UTF8.GetBytes("MqttDriver.SecretProtector.v1");

    /// <summary>
    /// Encrypts a secret with Windows DPAPI and returns the Base64 text to put in the JSON as
    /// <c>{ "source": "Dpapi", "value": "..." }</c>. Only works on Windows, and only that machine
    /// (and that user, with <see cref="DpapiScope.CurrentUser"/>) can decrypt it.
    /// </summary>
    /// <exception cref="PlatformNotSupportedException">Not running on Windows.</exception>
    public static string Protect(string secret, DpapiScope scope = DpapiScope.CurrentUser)
    {
        ArgumentNullException.ThrowIfNull(secret);
        if (!OperatingSystem.IsWindows())
            throw new PlatformNotSupportedException("DPAPI only exists on Windows. On Linux, use an environment variable.");

        var data = ProtectedData.Protect(Encoding.UTF8.GetBytes(secret), Entropy, ToDataProtectionScope(scope));
        return Convert.ToBase64String(data);
    }

    /// <summary>Returns the secret a reference points to.</summary>
    /// <exception cref="DriverConfigException">The secret cannot be read (missing variable, wrong machine...).</exception>
    public static string Resolve(SecretReference reference, string fieldName)
    {
        ArgumentNullException.ThrowIfNull(reference);
        switch (reference.Source)
        {
            case SecretSource.Environment:
                var value = Environment.GetEnvironmentVariable(reference.Name ?? "");
                if (string.IsNullOrEmpty(value))
                    throw new DriverConfigException(fieldName, [$"Environment variable '{reference.Name}' is not set or is empty."]);
                return value;

            case SecretSource.Dpapi:
                if (!OperatingSystem.IsWindows())
                    throw new DriverConfigException(fieldName, ["A Dpapi secret can only be read on Windows. On Linux, use an environment variable."]);
                try
                {
                    var data = ProtectedData.Unprotect(Convert.FromBase64String(reference.Value ?? ""), Entropy,
                        ToDataProtectionScope(reference.Scope));
                    return Encoding.UTF8.GetString(data);
                }
                catch (Exception ex) when (ex is CryptographicException or FormatException)
                {
                    throw new DriverConfigException(fieldName,
                        ["The Dpapi secret cannot be decrypted. It must be created with SecretProtector.Protect on this same machine (and user, for scope CurrentUser)."],
                        ex);
                }

            case SecretSource.Application:
                throw new DriverConfigException(fieldName, [$"{fieldName} comes from the application (source Application); the driver asks for it through its secretProvider."]);

            default:
                throw new DriverConfigException(fieldName, [$"Unknown secret source '{reference.Source}'."]);
        }
    }

    [System.Runtime.Versioning.SupportedOSPlatform("windows")]
    private static DataProtectionScope ToDataProtectionScope(DpapiScope scope) => scope == DpapiScope.LocalMachine
        ? DataProtectionScope.LocalMachine
        : DataProtectionScope.CurrentUser;
}
