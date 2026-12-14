using System.Net;
using System.Security.Cryptography;
using System.Text;
using MqttDriver.Configuration;

namespace MqttDriver.Internal;

/// <summary>
/// Makes Azure Shared Access Signature tokens, as documented for Azure IoT Hub:
/// <c>SharedAccessSignature sr={url-encoded resource}&amp;sig={url-encoded signature}&amp;se={expiry}[&amp;skn={policy}]</c>,
/// where the signature is HMAC-SHA256, with the Base64-decoded key, of <c>{url-encoded resource}\n{expiry}</c>.
/// </summary>
internal static class AzureSasToken
{
    public static string Create(string resourceUri, string base64Key, string? keyName, DateTime expiresUtc)
    {
        byte[] key;
        try
        {
            key = Convert.FromBase64String(base64Key);
        }
        catch (FormatException ex)
        {
            // Never include the key in the message.
            throw new DriverConfigException("authentication.sas.key", ["The shared access key is not valid Base64. Copy the primary or secondary key as Azure shows it."], ex);
        }

        var expiry = new DateTimeOffset(expiresUtc).ToUnixTimeSeconds().ToString(System.Globalization.CultureInfo.InvariantCulture);
        var resource = WebUtility.UrlEncode(resourceUri);
        var signature = Convert.ToBase64String(HMACSHA256.HashData(key, Encoding.UTF8.GetBytes($"{resource}\n{expiry}")));
        CryptographicOperations.ZeroMemory(key);

        var token = $"SharedAccessSignature sr={resource}&sig={WebUtility.UrlEncode(signature)}&se={expiry}";
        return string.IsNullOrWhiteSpace(keyName) ? token : $"{token}&skn={WebUtility.UrlEncode(keyName)}";
    }
}
