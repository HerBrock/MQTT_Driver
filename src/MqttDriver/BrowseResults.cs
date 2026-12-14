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

    /// <summary>Not valid UTF-8 text: raw bytes, Sparkplug B or another binary format.</summary>
    Binary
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
}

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
