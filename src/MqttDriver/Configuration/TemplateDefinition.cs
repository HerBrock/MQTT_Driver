namespace MqttDriver.Configuration;

/// <summary>
/// A station template: the variables that many stations share, written once, with the placeholder
/// <c>{station}</c> where the station's name goes in each topic, for example <c>plant/{station}/temperature</c>.
/// The driver turns it into normal stations in two ways, which can be combined:
/// an explicit list (<see cref="Stations"/>) and automatic discovery (<see cref="Discovery"/>).
/// </summary>
public sealed class TemplateDefinition
{
    /// <summary>The text that stands for the station's name in topics and in <see cref="StationIdFormat"/>.</summary>
    public const string Placeholder = "{station}";

    public int SchemaVersion { get; set; } = 1;

    /// <summary>Short template identifier, for example <c>PumpStation</c>.</summary>
    public string TemplateId { get; set; } = "";

    public string? Description { get; set; }

    /// <summary>
    /// How the id of each station is built from the value found in the topic. Default <c>{station}</c>:
    /// the id is the value itself (topic <c>plant/st01/...</c> gives station <c>st01</c>).
    /// <c>PUMP-{station}</c> would give <c>PUMP-st01</c>.
    /// </summary>
    public string StationIdFormat { get; set; } = Placeholder;

    /// <summary>Optional. Same as <see cref="StationDefinition.StaleAfterMs"/>, for every station of the template.</summary>
    public int? StaleAfterMs { get; set; }

    /// <summary>
    /// Optional. Sparkplug B template: <c>{station}</c> goes in <see cref="SparkplugSource.EdgeNodeId"/> or
    /// <see cref="SparkplugSource.DeviceId"/> (the whole value), and the variables name metrics instead of topics.
    /// </summary>
    public SparkplugSource? Sparkplug { get; set; }

    /// <summary>
    /// The variables of every station. Each topic must contain <c>{station}</c> exactly once,
    /// as a whole level: <c>plant/{station}/temperature</c> is valid, <c>plant/st{station}/temperature</c> is not.
    /// </summary>
    public List<VariableDefinition> Variables { get; set; } = [];

    /// <summary>
    /// Optional. Values of <c>{station}</c> to create stations for right away, for example <c>["st01", "st02"]</c>.
    /// </summary>
    public List<string> Stations { get; set; } = [];

    /// <summary>Optional. Finds stations by listening to the broker.</summary>
    public DiscoveryOptions Discovery { get; set; } = new();

    /// <summary>The station id for a value of <c>{station}</c>.</summary>
    public string StationIdFor(string stationValue) => StationIdFormat.Replace(Placeholder, stationValue, StringComparison.Ordinal);

    /// <summary>
    /// The station this template gives for one value of <c>{station}</c>, for example <c>st01</c>.
    /// The template must be valid (see <see cref="ConfigLoader.Validate(TemplateDefinition)"/>).
    /// </summary>
    public StationDefinition Expand(string stationValue)
    {
        ArgumentException.ThrowIfNullOrEmpty(stationValue);
        if (!ConfigLoader.IsValidTopicLevel(stationValue, out var error))
            throw new ArgumentException($"'{stationValue}' {error}.", nameof(stationValue));

        return new StationDefinition
        {
            SchemaVersion = SchemaVersion,
            StationId = StationIdFor(stationValue),
            Description = Description,
            StaleAfterMs = StaleAfterMs,
            Sparkplug = Sparkplug is null ? null : new SparkplugSource
            {
                GroupId = Sparkplug.GroupId,
                EdgeNodeId = Sparkplug.EdgeNodeId.Replace(Placeholder, stationValue, StringComparison.Ordinal),
                DeviceId = Sparkplug.DeviceId?.Replace(Placeholder, stationValue, StringComparison.Ordinal)
            },
            Variables = Variables.Select(v => new VariableDefinition
            {
                Name = v.Name,
                Topic = (v.Topic ?? "").Replace(Placeholder, stationValue, StringComparison.Ordinal),
                Metric = v.Metric,
                DataType = v.DataType,
                JsonPath = v.JsonPath,
                TimestampPath = v.TimestampPath,
                StaleAfterMs = v.StaleAfterMs
            }).ToList()
        };
    }
}

/// <summary>
/// Automatic discovery of the stations of a template. The driver subscribes once per variable topic, with
/// <c>+</c> in place of <c>{station}</c> (for example <c>plant/+/temperature</c>), and creates a station the
/// first time a message arrives for a new value. It is much lighter for the broker than one subscription per
/// topic: 200 variables are 200 subscriptions whether there are 10 stations or 1,000.
/// </summary>
public sealed class DiscoveryOptions
{
    /// <summary>Off by default: discovery listens to every station of the broker that matches the topics.</summary>
    public bool Enabled { get; set; }

    /// <summary>
    /// Optional. Only values of <c>{station}</c> that match one of these patterns create a station.
    /// <c>*</c> stands for any text and <c>?</c> for one character; case matters. Empty: every value.
    /// </summary>
    public List<string> Include { get; set; } = [];

    /// <summary>Optional. Values that match one of these patterns never create a station, even if included.</summary>
    public List<string> Exclude { get; set; } = [];

    /// <summary>
    /// Most stations discovery can create for this template (the explicit list does not count).
    /// Protects the application from a broker with many more stations than expected.
    /// </summary>
    public int MaxStations { get; set; } = 1000;
}
