using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace MqttDriver.Tests;

/// <summary>
/// A private CA, a broker certificate for 127.0.0.1/localhost and a client certificate, all made on the fly,
/// plus the same certificates written as PEM and PFX files in a temporary folder (deleted on dispose).
/// </summary>
public sealed class TestCertificates : IDisposable
{
    public const string PfxPassword = "test-pfx-password";

    public X509Certificate2 Ca { get; }
    public X509Certificate2 Server { get; }
    public X509Certificate2 Client { get; }

    /// <summary>A client certificate signed by another CA, which the broker must refuse.</summary>
    public X509Certificate2 StrangerClient { get; }

    public string Folder { get; }
    public string CaPath => Path.Combine(Folder, "ca.crt");
    public string ClientPfxPath => Path.Combine(Folder, "client.pfx");
    public string ClientCertPemPath => Path.Combine(Folder, "client.crt");
    public string ClientKeyPemPath => Path.Combine(Folder, "client.key");
    public string ClientCombinedPemPath => Path.Combine(Folder, "client-combined.pem");
    public string ClientEncryptedKeyPemPath => Path.Combine(Folder, "client-encrypted.key");
    public string StrangerPfxPath => Path.Combine(Folder, "stranger.pfx");

    public TestCertificates()
    {
        using var caKey = RSA.Create(2048);
        var caRequest = new CertificateRequest("CN=MqttDriver Test CA", caKey, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        caRequest.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        caRequest.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign, true));
        caRequest.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(caRequest.PublicKey, false));
        Ca = caRequest.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(30));

        Server = Issue(Ca, "CN=localhost", serverAuth: true);
        Client = Issue(Ca, "CN=mqtt-driver-test-client", serverAuth: false);

        using var otherCa = CreateOtherCa();
        StrangerClient = Issue(otherCa, "CN=stranger", serverAuth: false);

        Folder = Directory.CreateTempSubdirectory("mqttdriver-certs-").FullName;
        File.WriteAllText(CaPath, Ca.ExportCertificatePem());
        File.WriteAllBytes(ClientPfxPath, Client.Export(X509ContentType.Pkcs12, PfxPassword));
        File.WriteAllBytes(StrangerPfxPath, StrangerClient.Export(X509ContentType.Pkcs12, PfxPassword));
        File.WriteAllText(ClientCertPemPath, Client.ExportCertificatePem());
        using var key = Client.GetRSAPrivateKey()!;
        File.WriteAllText(ClientKeyPemPath, key.ExportPkcs8PrivateKeyPem());
        File.WriteAllText(ClientCombinedPemPath, Client.ExportCertificatePem() + "\n" + key.ExportPkcs8PrivateKeyPem());
        File.WriteAllText(ClientEncryptedKeyPemPath, key.ExportEncryptedPkcs8PrivateKeyPem(PfxPassword,
            new PbeParameters(PbeEncryptionAlgorithm.Aes256Cbc, HashAlgorithmName.SHA256, 100_000)));
    }

    private static X509Certificate2 CreateOtherCa()
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=Other CA", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        request.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign, true));
        return request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(30));
    }

    private static X509Certificate2 Issue(X509Certificate2 issuer, string subject, bool serverAuth)
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest(subject, key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, false));
        request.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment, true));
        request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(
            [serverAuth ? new Oid("1.3.6.1.5.5.7.3.1") : new Oid("1.3.6.1.5.5.7.3.2")], false));
        if (serverAuth)
        {
            var san = new SubjectAlternativeNameBuilder();
            san.AddDnsName("localhost");
            san.AddIpAddress(IPAddress.Loopback);
            request.CertificateExtensions.Add(san.Build());
        }

        var serial = RandomNumberGenerator.GetBytes(16);
        using var issued = request.Create(issuer, DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(10), serial);
        using var withKey = issued.CopyWithPrivateKey(key);
        // Through PKCS#12 so the key works with SslStream on every platform.
        return X509CertificateLoader.LoadPkcs12(withKey.Export(X509ContentType.Pkcs12), null, X509KeyStorageFlags.Exportable);
    }

    /// <summary>True if <paramref name="certificate"/> was signed by the test CA.</summary>
    public bool IssuedByCa(X509Certificate? certificate)
    {
        if (certificate is null)
            return false;
        using var leaf = X509CertificateLoader.LoadCertificate(certificate.GetRawCertData());
        using var chain = new X509Chain();
        chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
        chain.ChainPolicy.CustomTrustStore.Add(Ca);
        chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
        return chain.Build(leaf);
    }

    public void Dispose()
    {
        Ca.Dispose();
        Server.Dispose();
        Client.Dispose();
        StrangerClient.Dispose();
        try
        {
            Directory.Delete(Folder, recursive: true);
        }
        catch (IOException)
        {
        }
    }
}
