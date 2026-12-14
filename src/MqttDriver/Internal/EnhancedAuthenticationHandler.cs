using Microsoft.Extensions.Logging;
using MQTTnet;
using MQTTnet.Protocol;

namespace MqttDriver.Internal;

/// <summary>
/// Answers the broker's AUTH packets during MQTT 5 enhanced authentication. The driver supports single-step
/// methods only (the data goes in the CONNECT packet, as with OAUTH2-JWT): if the broker asks for another step
/// (a challenge, as in SCRAM), the connection is refused with a clear reason instead of hanging.
/// </summary>
internal sealed class EnhancedAuthenticationHandler(string method, ILogger logger) : IMqttEnhancedAuthenticationHandler
{
    public const string ChallengeNotSupported = "ChallengeNotSupported";

    public Task HandleEnhancedAuthenticationAsync(MqttEnhancedAuthenticationEventArgs e)
    {
        // Only the method and reason are logged: the data may be a token.
        logger.LogDebug("AUTH from the broker: method {Method}, reason {Reason}", e.AuthenticationMethod, e.ReasonCode);
        if (e.ReasonCode == MqttAuthenticateReasonCode.ContinueAuthentication)
            throw new MqttBrokerRefusedException(ChallengeNotSupported,
                $"the broker asked for another authentication step with method {method}; the driver only supports single-step methods");
        return Task.CompletedTask;
    }
}
