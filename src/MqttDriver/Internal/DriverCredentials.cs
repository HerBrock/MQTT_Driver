using System.Text;
using MQTTnet;

namespace MqttDriver.Internal;

/// <summary>
/// The user name and password MQTTnet sends when connecting. The driver sets them just before each connection,
/// so a password or token changed at its source is used at the next connection.
/// </summary>
internal sealed class DriverCredentials : IMqttClientCredentialsProvider
{
    private (string? UserName, byte[]? Password) _current;
    private readonly Lock _lock = new();

    public void Set(string? userName, string? password)
    {
        lock (_lock)
            _current = (userName, password is null ? null : Encoding.UTF8.GetBytes(password));
    }

    public string? GetUserName(MqttClientOptions clientOptions)
    {
        lock (_lock)
            return _current.UserName;
    }

    public byte[]? GetPassword(MqttClientOptions clientOptions)
    {
        lock (_lock)
            return _current.Password;
    }
}
