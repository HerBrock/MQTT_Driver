using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using MqttDriver.Configuration;

namespace MqttDriver.Internal;

/// <summary>Loads the client certificate, with its private key, from a file or from the certificate store.</summary>
internal static class ClientCertificateLoader
{
    private const string Where = "tls.clientCertificate";

    /// <summary>Returns a certificate with its private key. Throws <see cref="DriverConfigException"/> with a clear reason otherwise.</summary>
    /// <param name="password">The password of the file or key, already read from its secret source, or null.</param>
    public static X509Certificate2 Load(ClientCertificateOptions options, string? password)
    {
        var certificate = options.Source == ClientCertificateSource.Store ? FromStore(options) : FromFile(options, password);
        if (!certificate.HasPrivateKey)
        {
            certificate.Dispose();
            throw Error("the certificate has no private key, so it cannot prove the driver's identity. " +
                        "Use a .pfx with its key, a PEM key file, or a store certificate that has its key.");
        }
        return certificate;
    }

    private static X509Certificate2 FromFile(ClientCertificateOptions options, string? password)
    {
        try
        {
            if (ConfigLoader.IsPkcs12(options.Path!))
            {
                // Linux and macOS: the key stays in memory only. Windows: SChannel cannot use a key that lives
                // only in memory, so Windows keeps it in a temporary key file until the driver is disposed.
                var flags = OperatingSystem.IsWindows() ? X509KeyStorageFlags.DefaultKeySet : X509KeyStorageFlags.EphemeralKeySet;
                return X509CertificateLoader.LoadPkcs12FromFile(options.Path!, password, flags);
            }

            var keyPath = string.IsNullOrWhiteSpace(options.KeyPath) ? null : options.KeyPath;
            var pem = password is null
                ? X509Certificate2.CreateFromPemFile(options.Path!, keyPath)
                : X509Certificate2.CreateFromEncryptedPemFile(options.Path!, password, keyPath);
            if (!OperatingSystem.IsWindows())
                return pem;

            // Same SChannel limitation as above: on Windows, move the PEM key into a regular key set.
            using (pem)
                return X509CertificateLoader.LoadPkcs12(pem.Export(X509ContentType.Pkcs12), null, X509KeyStorageFlags.DefaultKeySet);
        }
        catch (CryptographicException ex)
        {
            // The message of the exception never contains the password.
            throw Error($"could not read '{options.Path}'{(options.KeyPath is null ? "" : $" / '{options.KeyPath}'")}: {ex.Message} " +
                        "Check the file format, that the key matches the certificate, and the password.", ex);
        }
        catch (ArgumentException ex)
        {
            throw Error($"could not read '{options.Path}': {ex.Message}", ex);
        }
    }

    private static X509Certificate2 FromStore(ClientCertificateOptions options)
    {
        var thumbprint = ConfigLoader.NormalizeThumbprint(options.Thumbprint);
        var location = options.StoreLocation == CertificateStoreLocation.LocalMachine ? StoreLocation.LocalMachine : StoreLocation.CurrentUser;
        try
        {
            using var store = new X509Store(StoreName.My, location);
            store.Open(OpenFlags.ReadOnly | OpenFlags.OpenExistingOnly);
            var all = store.Certificates;
            var found = all.Find(X509FindType.FindByThumbprint, thumbprint, validOnly: false);
            foreach (var certificate in all)
                certificate.Dispose(); // Find returns its own copies
            if (found.Count == 0)
                throw Error($"no certificate with thumbprint {thumbprint} in the {options.StoreLocation} Personal (My) store.");
            for (var i = 1; i < found.Count; i++)
                found[i].Dispose();
            return found[0];
        }
        catch (CryptographicException ex)
        {
            throw Error($"could not open the {options.StoreLocation} Personal (My) store: {ex.Message}", ex);
        }
    }

    private static DriverConfigException Error(string message, Exception? inner = null) =>
        new(Where, [$"{Where}: {message}"], inner);
}
