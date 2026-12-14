using MqttDriver.Configuration;

namespace MqttDriver;

/// <summary>Simplified quality, the same three levels as the OPC UA driver.</summary>
public enum Quality
{
    Good,
    Uncertain,
    Bad
}

/// <summary>Names used in <see cref="VariableValue.Status"/>: the reason behind each quality.</summary>
public static class VariableStatus
{
    /// <summary>A value arrived, was converted, and is recent.</summary>
    public const string Good = "Good";

    /// <summary>The last value is older than the stale time (Uncertain).</summary>
    public const string UncertainStale = "UncertainStale";

    /// <summary>No message has arrived on the topic yet.</summary>
    public const string BadNoData = "BadNoData";

    /// <summary>The variable has a JSON path but the payload is not valid JSON.</summary>
    public const string BadInvalidJson = "BadInvalidJson";

    /// <summary>The JSON path does not exist in the payload.</summary>
    public const string BadPathNotFound = "BadPathNotFound";

    /// <summary>The value is JSON null.</summary>
    public const string BadNullValue = "BadNullValue";

    /// <summary>The value cannot be converted to the variable's data type.</summary>
    public const string BadTypeMismatch = "BadTypeMismatch";

    /// <summary>The broker refused the subscription (usually access rules).</summary>
    public const string BadSubscriptionRejected = "BadSubscriptionRejected";

    /// <summary>Sparkplug B: the edge node went offline (NDEATH). Its devices' variables too.</summary>
    public const string BadNodeOffline = "BadNodeOffline";

    /// <summary>Sparkplug B: the device went offline (DDEATH).</summary>
    public const string BadDeviceOffline = "BadDeviceOffline";

    /// <summary>
    /// Sparkplug B: the edge node sends metrics by alias, and the driver has not seen the BIRTH that names them
    /// (it connected later). Values come after the next BIRTH.
    /// </summary>
    public const string BadWaitingForBirth = "BadWaitingForBirth";
}

/// <summary>One variable as known by the driver.</summary>
/// <param name="Name">Friendly name from the station JSON.</param>
/// <param name="Topic">Topic the value arrives on.</param>
/// <param name="Value">
/// The converted value (bool, int, long, double, string or DateTime in UTC; JSON text for the Json type),
/// or null when the quality is Bad.
/// </param>
/// <param name="DataType">Data type requested in the station JSON.</param>
/// <param name="SourceTimestamp">Time of the value taken from the payload (UTC), when the station JSON says where it is.</param>
/// <param name="ReceivedTimestamp">Time the message arrived at the driver (UTC). Null if nothing arrived yet.</param>
/// <param name="Quality">Good, Uncertain or Bad.</param>
/// <param name="Status">The reason, one of <see cref="VariableStatus"/>.</param>
/// <param name="Error">Readable detail when the status is Bad, for example the text that could not be converted.</param>
public sealed record VariableValue(
    string Name,
    string Topic,
    object? Value,
    VariableDataType DataType,
    DateTime? SourceTimestamp,
    DateTime? ReceivedTimestamp,
    Quality Quality,
    string Status,
    string? Error = null);

/// <summary>Result of reading one station.</summary>
public sealed record StationReadResult(
    string StationId,
    DateTime ReadAtUtc,
    IReadOnlyList<VariableValue> Values);

/// <summary>Data of the <see cref="IMqttDriver.ValueChanged"/> event.</summary>
public sealed class ValueChangedEventArgs(string stationId, VariableValue value) : EventArgs
{
    public string StationId { get; } = stationId;
    public VariableValue Value { get; } = value;
}

/// <summary>A template's discovery found a new station.</summary>
public sealed class StationDiscoveredEventArgs(string templateId, string stationValue, StationDefinition station) : EventArgs
{
    /// <summary>The template that found it.</summary>
    public string TemplateId { get; } = templateId;

    /// <summary>The value of <c>{station}</c> in the topic, for example <c>st01</c>.</summary>
    public string StationValue { get; } = stationValue;

    /// <summary>The station created, already registered: read it with its <see cref="StationDefinition.StationId"/>.</summary>
    public StationDefinition Station { get; } = station;
}
