using System.Text.Json;

namespace MqttDriver.Internal;

/// <summary>
/// Reads the expiry (<c>exp</c>) of a JSON Web Token, to know when to renew it. The signature is not checked:
/// that is the broker's job. The token itself is never logged.
/// </summary>
internal static class JwtToken
{
    /// <summary>The expiry time in UTC, or null if the text is not a JWT or has no <c>exp</c> claim.</summary>
    public static DateTime? Expiry(string token)
    {
        var parts = token.Split('.');
        if (parts.Length != 3 || parts[1].Length == 0)
            return null;
        try
        {
            using var payload = JsonDocument.Parse(Base64UrlDecode(parts[1]));
            if (payload.RootElement.ValueKind == JsonValueKind.Object
                && payload.RootElement.TryGetProperty("exp", out var exp)
                && exp.ValueKind == JsonValueKind.Number
                && exp.TryGetDouble(out var seconds)
                && seconds is > 0 and < 253_402_300_800) // before year 10000
                return DateTime.UnixEpoch.AddSeconds(Math.Floor(seconds));
        }
        catch (Exception ex) when (ex is FormatException or JsonException)
        {
        }
        return null;
    }

    private static byte[] Base64UrlDecode(string text)
    {
        var base64 = text.Replace('-', '+').Replace('_', '/');
        base64 = base64.PadRight(base64.Length + (4 - base64.Length % 4) % 4, '=');
        return Convert.FromBase64String(base64);
    }
}
