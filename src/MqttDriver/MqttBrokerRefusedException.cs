namespace MqttDriver;

/// <summary>
/// The broker answered the connection with a refusal: wrong user name, password or token, client not authorized,
/// client id not allowed, and so on. <see cref="Reason"/> is the broker's reason code.
/// </summary>
public sealed class MqttBrokerRefusedException(string reason, string? reasonText)
    : Exception($"The broker refused the connection: {reason}{(string.IsNullOrEmpty(reasonText) ? "" : $" ({reasonText})")}.")
{
    /// <summary>The broker's reason code, for example <c>BadUserNameOrPassword</c> or <c>NotAuthorized</c>.</summary>
    public string Reason { get; } = reason;
}
