namespace MqttDriver.Configuration;

/// <summary>
/// The variables of one station: for each one, the topic it arrives on, how to take its value
/// out of the payload and which data type to convert it to.
/// </summary>
public sealed class StationDefinition
{
    public int SchemaVersion { get; set; } = 1;

    /// <summary>Short station identifier, for example <c>EST01</c>.</summary>
    public string StationId { get; set; } = "";

    public string? Description { get; set; }

    /// <summary>
    /// Optional. A value of this station with no update for this long becomes Uncertain.
    /// Overrides <see cref="SubscriptionOptions.StaleAfterMs"/>; a variable can override it again.
    /// </summary>
    public int? StaleAfterMs { get; set; }

    public List<VariableDefinition> Variables { get; set; } = [];
}

/// <summary>A variable to read.</summary>
public sealed class VariableDefinition
{
    /// <summary>Name the application sees, for example <c>Pressure</c>.</summary>
    public string Name { get; set; } = "";

    /// <summary>Exact topic, without wildcards, for example <c>plant/est02/data</c>.</summary>
    public string Topic { get; set; } = "";

    /// <summary>Type the value is converted to.</summary>
    public VariableDataType DataType { get; set; } = VariableDataType.String;

    /// <summary>
    /// Optional. Where the value is inside a JSON payload, for example <c>$.pressure</c> or <c>$.motor.rpm</c>.
    /// If empty, the whole payload is the value.
    /// </summary>
    public string? JsonPath { get; set; }

    /// <summary>
    /// Optional. Where the time of the value is inside a JSON payload, for example <c>$.ts</c>
    /// (ISO 8601 text or Unix time). If empty, the time the message arrived is used.
    /// </summary>
    public string? TimestampPath { get; set; }

    /// <summary>Optional. Overrides the station's and the driver's <c>staleAfterMs</c> for this variable.</summary>
    public int? StaleAfterMs { get; set; }
}

public enum VariableDataType
{
    Boolean,
    Int32,
    Int64,
    Double,
    String,
    DateTime,

    /// <summary>The JSON text as received (an object, an array or a value), without conversion.</summary>
    Json
}
