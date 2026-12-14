namespace MqttDriver;

/// <summary>Thrown when a read is requested while the driver is not connected.</summary>
public sealed class DriverNotConnectedException : InvalidOperationException
{
    public DriverNotConnectedException(DriverState state)
        : base(MessageFor(state))
    {
        State = state;
    }

    /// <summary>Driver state when the call was refused. Reconnecting means: try again later, nothing to do.</summary>
    public DriverState State { get; }

    private static string MessageFor(DriverState state) => state switch
    {
        DriverState.Reconnecting => "The connection was lost and the driver is reconnecting automatically. Try again later.",
        DriverState.Connecting => "The driver is still connecting. Try again when ConnectAsync has finished.",
        _ => $"The driver is not connected (state: {state}). Call ConnectAsync first."
    };
}
