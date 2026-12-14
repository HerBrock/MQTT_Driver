using MqttDriver.Configuration;

namespace MqttDriver;

/// <summary>Why a browse stopped. It always stops at the first limit reached.</summary>
public enum BrowseStopReason
{
    /// <summary>explorer.listenMs elapsed.</summary>
    TimeElapsed,

    /// <summary>explorer.maxTopics different topics were found.</summary>
    MaxTopicsReached,

    /// <summary>explorer.maxMessages messages were received.</summary>
    MaxMessagesReached
}

/// <summary>What the payload of a topic looks like, guessed from its last message.</summary>
public enum PayloadKind
{
    Empty,
    Number,
    Boolean,
    Text,
    JsonObject,
    JsonArray,

    /// <summary>Not valid UTF-8 text: raw bytes or another binary format.</summary>
    Binary,

    /// <summary>A Sparkplug B payload on a Sparkplug topic (see <see cref="BrowseResult.SparkplugDevices"/>).</summary>
    Sparkplug
}

/// <summary>Result of <see cref="IMqttDriver.BrowseAsync"/>.</summary>
/// <param name="RootTopic">Where the browse started, for example <c>plant</c>; empty for the whole broker.</param>
/// <param name="StartedAtUtc">When the browse started.</param>
/// <param name="Duration">How long it listened.</param>
/// <param name="StopReason">Which limit stopped it.</param>
/// <param name="MessagesReceived">Messages received while listening.</param>
/// <param name="TopicCount">Different topics found.</param>
/// <param name="Root">The tree of topics, one node per level.</param>
public sealed record BrowseResult(
    string RootTopic,
    DateTime StartedAtUtc,
    TimeSpan Duration,
    BrowseStopReason StopReason,
    int MessagesReceived,
    int TopicCount,
    TopicNode Root)
{
    /// <summary>
    /// Templates proposed from the tree: groups of stations under the same topic level with the same variables.
    /// Empty if none was found or explorer.suggestTemplates is off. Best first (most stations × variables).
    /// </summary>
    public IReadOnlyList<TemplateSuggestion> SuggestedTemplates { get; init; } = [];

    /// <summary>
    /// The Sparkplug B edge nodes and devices heard while browsing, with their metrics, sorted by group, node and
    /// device. Empty if no Sparkplug message arrived.
    /// </summary>
    public IReadOnlyList<SparkplugDeviceInfo> SparkplugDevices { get; init; } = [];
}

/// <summary>A Sparkplug B edge node (no <paramref name="DeviceId"/>) or device found while browsing.</summary>
/// <param name="GroupId">The Sparkplug group.</param>
/// <param name="EdgeNodeId">The edge node.</param>
/// <param name="DeviceId">The device, or null for the edge node's own metrics.</param>
/// <param name="Online">True after a BIRTH, false after a DEATH, null if neither was heard (only DATA).</param>
/// <param name="BirthSeen">True if a BIRTH arrived while browsing: the metric list is then complete.</param>
/// <param name="Metrics">The metrics with a known name, sorted by name.</param>
/// <param name="UnnamedAliases">
/// Metrics heard only by alias, without the BIRTH that names them. Browse again when the node or device restarts
/// to see their names.
/// </param>
public sealed record SparkplugDeviceInfo(
    string GroupId,
    string EdgeNodeId,
    string? DeviceId,
    bool? Online,
    bool BirthSeen,
    IReadOnlyList<SparkplugMetricInfo> Metrics,
    int UnnamedAliases)
{
    /// <summary>A station that reads every metric of this edge node or device, ready to adjust and use.</summary>
    public StationDefinition ToStation(string stationId) => new()
    {
        StationId = stationId,
        Sparkplug = new SparkplugSource { GroupId = GroupId, EdgeNodeId = EdgeNodeId, DeviceId = DeviceId },
        Variables = Metrics.Select(m => new VariableDefinition { Name = m.Name, Metric = m.Name, DataType = m.SuggestedDataType }).ToList()
    };
}

/// <summary>One metric of a Sparkplug B edge node or device.</summary>
/// <param name="Name">The metric's name, for a station's <c>metric</c>.</param>
/// <param name="Alias">Its alias, if it has one.</param>
/// <param name="SparkplugType">The Sparkplug data type, for example <c>Float</c> or <c>Int32Array</c>.</param>
/// <param name="SuggestedDataType">The variable data type that fits it.</param>
/// <param name="SampleValue">The last value as text (JSON for complex types), cut at explorer.maxSamplePayloadBytes. Null if it was null.</param>
public sealed record SparkplugMetricInfo(
    string Name,
    ulong? Alias,
    string SparkplugType,
    VariableDataType SuggestedDataType,
    string? SampleValue);

/// <summary>A template the explorer proposes. Review it, adjust names and types, then register it with AddTemplateAsync.</summary>
/// <param name="Template">The proposed template, valid as is. Its <c>stations</c> list holds the stations found; discovery is off.</param>
/// <param name="StationValues">The values of <c>{station}</c> found, for example <c>st01</c>, <c>st02</c>.</param>
/// <param name="TopicsCovered">How many browsed topics the template would read.</param>
/// <param name="IncompleteStations">Stations that lack some of the template's variables (those come back BadNoData).</param>
public sealed record TemplateSuggestion(
    TemplateDefinition Template,
    IReadOnlyList<string> StationValues,
    int TopicsCovered,
    IReadOnlyList<string> IncompleteStations);

/// <summary>One level of the topic tree.</summary>
/// <param name="Name">This level's name, for example <c>temperature</c>.</param>
/// <param name="Topic">The full topic up to this level, ready to copy into a station JSON.</param>
/// <param name="HasMessages">True if messages arrived on exactly this topic (not only below it).</param>
/// <param name="MessageCount">Messages received on exactly this topic while listening.</param>
/// <param name="Retained">True if the last message was retained (the broker keeps it as the last value).</param>
/// <param name="LastReceivedUtc">When the last message arrived.</param>
/// <param name="Kind">What the payload looks like.</param>
/// <param name="SamplePayload">The last payload as text, cut at explorer.maxSamplePayloadBytes. Null for binary payloads.</param>
/// <param name="SampleTruncated">True if the sample was cut.</param>
/// <param name="JsonPaths">For JSON payloads, the path of every simple value inside (for example <c>$.pressure</c>), ready for a station's jsonPath.</param>
/// <param name="HasDeeperTopics">True if there are topics below this one that were not added because of explorer.maxDepth.</param>
/// <param name="Children">The levels below, sorted by name.</param>
public sealed record TopicNode(
    string Name,
    string Topic,
    bool HasMessages,
    int MessageCount,
    bool Retained,
    DateTime? LastReceivedUtc,
    PayloadKind Kind,
    string? SamplePayload,
    bool SampleTruncated,
    IReadOnlyList<string> JsonPaths,
    bool HasDeeperTopics,
    IReadOnlyList<TopicNode> Children)
{
    /// <summary>
    /// For JSON payloads, the data type each path in <see cref="JsonPaths"/> looks like
    /// (Double, Boolean, String or DateTime), guessed from the last message.
    /// </summary>
    public IReadOnlyDictionary<string, VariableDataType> JsonPathTypes { get; init; } = new Dictionary<string, VariableDataType>();
}
