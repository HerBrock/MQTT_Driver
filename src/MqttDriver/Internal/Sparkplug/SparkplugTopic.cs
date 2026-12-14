using MqttDriver.Configuration;

namespace MqttDriver.Internal.Sparkplug;

/// <summary>Sparkplug B topics: <c>spBv1.0/{group}/{messageType}/{edgeNode}[/{device}]</c>.</summary>
internal readonly record struct SparkplugTopic(string GroupId, string MessageType, string EdgeNodeId, string? DeviceId)
{
    public const string Namespace = "spBv1.0";

    public static bool TryParse(string topic, out SparkplugTopic result)
    {
        result = default;
        if (!topic.StartsWith(Namespace + "/", StringComparison.Ordinal))
            return false;
        var levels = topic.Split('/');
        if (levels.Length is not (4 or 5) || levels.Skip(1).Any(l => l.Length == 0))
            return false; // spBv1.0/STATE/{host} and anything else that is not an edge node or device message
        result = new SparkplugTopic(levels[1], levels[2], levels[3], levels.Length == 5 ? levels[4] : null);
        return true;
    }

    /// <summary>The subscription that brings every message of an edge node (no device) or of a device.</summary>
    public static string FilterFor(SparkplugSource source) =>
        string.IsNullOrEmpty(source.DeviceId)
            ? $"{Namespace}/{source.GroupId}/+/{source.EdgeNodeId}"
            : $"{Namespace}/{source.GroupId}/+/{source.EdgeNodeId}/{source.DeviceId}";

    /// <summary>Internal key of an edge node (device null) or device. Topic levels cannot contain '/', so it is unambiguous.</summary>
    public static string Key(string groupId, string edgeNodeId, string? deviceId) => $"{groupId}/{edgeNodeId}/{deviceId}";
}
