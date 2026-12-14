using System.Net.Security;
using MqttDriver.Configuration;
using MqttDriver.Internal;

namespace MqttDriver.Tests;

public class CertificateValidationTests
{
    [Fact]
    public void Trusted_certificate_is_accepted() =>
        Assert.True(ClientOptionsFactory.ValidateBrokerCertificate(null, SslPolicyErrors.None, new TlsOptions(), null));

    [Theory]
    [InlineData(SslPolicyErrors.RemoteCertificateChainErrors)]
    [InlineData(SslPolicyErrors.RemoteCertificateNameMismatch)]
    [InlineData(SslPolicyErrors.RemoteCertificateNotAvailable)]
    public void Untrusted_certificate_is_refused_by_default(SslPolicyErrors errors) =>
        Assert.False(ClientOptionsFactory.ValidateBrokerCertificate(null, errors, new TlsOptions { Enabled = true }, null));

    [Fact]
    public void Allow_untrusted_accepts_anything() =>
        Assert.True(ClientOptionsFactory.ValidateBrokerCertificate(null, SslPolicyErrors.RemoteCertificateChainErrors,
            new TlsOptions { Enabled = true, AllowUntrustedCertificates = true }, null));
}
