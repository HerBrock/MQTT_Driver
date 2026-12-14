using System.Buffers;
using Microsoft.Extensions.Logging;

namespace MqttDriver.Internal.Sparkplug;

/// <summary>
/// Follows the Sparkplug B state of the edge nodes the stations read from, and turns their messages into
/// variable values:
/// <list type="bullet">
/// <item>BIRTH (NBIRTH, DBIRTH): the full list of metrics, with names, aliases and data types. The driver learns the
/// aliases here, because later DATA messages usually carry only the alias.</item>
/// <item>DATA (NDATA, DDATA): the metrics that changed.</item>
/// <item>DEATH (NDEATH, DDEATH): the edge node or device went offline; its variables become Bad. An NDEATH also
/// takes every device of the node offline. An NDEATH whose bdSeq does not match the current BIRTH is an old
/// session's will message and is ignored.</item>
/// <item>Sequence numbers (seq, 0 to 255): a gap means messages were lost, and is logged.</item>
/// </list>
/// The driver only listens, unless the application turns on sparkplug.allowRebirthRequests: then, when it does not
/// know a node's aliases or sees lost messages, it asks the node for a new BIRTH (at most once per
/// rebirthMinIntervalMs per node) through <paramref name="requestRebirth"/>. It never publishes STATE.
/// Called only from the receive thread, one message at a time, so its state needs no locking.
/// </summary>
/// <param name="requestRebirth">Publishes a Rebirth request to (group, edge node); null when not allowed.</param>
internal sealed class SparkplugReceiver(StationRegistry registry, ILogger logger,
    Action<string, string>? requestRebirth = null, int rebirthMinIntervalMs = 60_000)
{
    private readonly Dictionary<string, NodeState> _nodes = new(StringComparer.Ordinal);

    private sealed class NodeState
    {
        public ulong? BdSeq;
        public ulong? LastSeq;
        public bool BirthSeen;
        public bool WaitingLogged;
        public DateTime? LastRebirthRequest;
        public readonly HashSet<string> DevicesBorn = new(StringComparer.Ordinal);
        // (device or "", alias) -> metric name. Aliases are unique within an edge node.
        public readonly Dictionary<(string Device, ulong Alias), string> Aliases = [];
    }

    /// <summary>
    /// Handles one message if its topic is a Sparkplug B topic the stations read. Returns false for any other topic.
    /// <paramref name="changed"/> is called for every variable whose value or quality changed.
    /// </summary>
    /// <param name="discover">Called when a BIRTH or DATA arrives for an edge node or device no station reads yet,
    /// so that template discovery can create its station.</param>
    public bool TryHandle(string topic, ReadOnlySequence<byte> payload, DateTime now, Action<VariableBinding> changed,
        Action<SparkplugTopic>? discover = null)
    {
        if (!SparkplugTopic.TryParse(topic, out var t))
            return false;

        if (t.MessageType is not ("NBIRTH" or "NDATA" or "NDEATH" or "DBIRTH" or "DDATA" or "DDEATH"))
            return true; // NCMD, DCMD: commands from others, not data

        var scopeRoute = registry.SparkplugRoute(t.GroupId, t.EdgeNodeId, t.DeviceId);
        if (scopeRoute is null && discover is not null && registry.DiscoveringSparkplug && !t.MessageType.EndsWith("DEATH", StringComparison.Ordinal))
            discover(t);

        var nodeRoute = registry.SparkplugRoute(t.GroupId, t.EdgeNodeId, null);
        var deviceRoute = t.DeviceId is null ? null : registry.SparkplugRoute(t.GroupId, t.EdgeNodeId, t.DeviceId);
        if (nodeRoute is null && deviceRoute is null && !registry.SparkplugNodeBindings(t.GroupId, t.EdgeNodeId).Any())
            return true; // a Sparkplug node no station reads (for example while browsing)

        SparkplugPayload message;
        try
        {
            message = SparkplugDecoder.Decode(payload.IsSingleSegment ? payload.FirstSpan : payload.ToArray());
        }
        catch (FormatException ex)
        {
            logger.LogWarning("Invalid Sparkplug B payload on {Topic}: {Error}", topic, ex.Message);
            return true;
        }

        var key = SparkplugTopic.Key(t.GroupId, t.EdgeNodeId, null);
        if (!_nodes.TryGetValue(key, out var node))
            _nodes[key] = node = new NodeState();

        var device = t.DeviceId ?? "";
        switch (t.MessageType)
        {
            case "NBIRTH":
                node.Aliases.Clear();
                node.DevicesBorn.Clear();
                node.BirthSeen = true;
                node.WaitingLogged = false;
                node.BdSeq = BdSeqOf(message);
                node.LastSeq = message.Seq;
                logger.LogInformation("Sparkplug edge node {Group}/{Node} is online (NBIRTH, {Count} metrics)", t.GroupId, t.EdgeNodeId, message.Metrics.Count);
                Apply(t, node, message, nodeRoute, birth: true, now, changed);
                break;

            case "NDEATH":
                var bdSeq = BdSeqOf(message);
                if (node.BdSeq is { } current && bdSeq is { } received && current != received)
                {
                    logger.LogDebug("Ignoring NDEATH of {Group}/{Node} with bdSeq {Received}: the current session is {Current}",
                        t.GroupId, t.EdgeNodeId, received, current);
                    break;
                }
                logger.LogWarning("Sparkplug edge node {Group}/{Node} is offline (NDEATH)", t.GroupId, t.EdgeNodeId);
                node.BirthSeen = false;
                node.LastSeq = null;
                node.DevicesBorn.Clear();
                MarkOffline(registry.SparkplugNodeBindings(t.GroupId, t.EdgeNodeId), VariableStatus.BadNodeOffline,
                    $"The edge node {t.GroupId}/{t.EdgeNodeId} went offline (NDEATH).", now, changed);
                break;

            case "DBIRTH":
                CheckSeq(t, node, message);
                foreach (var alias in node.Aliases.Keys.Where(k => k.Device == device).ToList())
                    node.Aliases.Remove(alias);
                node.DevicesBorn.Add(device);
                logger.LogInformation("Sparkplug device {Group}/{Node}/{Device} is online (DBIRTH, {Count} metrics)",
                    t.GroupId, t.EdgeNodeId, t.DeviceId, message.Metrics.Count);
                Apply(t, node, message, deviceRoute, birth: true, now, changed);
                break;

            case "DDEATH":
                CheckSeq(t, node, message);
                node.DevicesBorn.Remove(device);
                logger.LogWarning("Sparkplug device {Group}/{Node}/{Device} is offline (DDEATH)", t.GroupId, t.EdgeNodeId, t.DeviceId);
                if (deviceRoute is not null)
                    MarkOffline(deviceRoute.Values.SelectMany(b => b), VariableStatus.BadDeviceOffline,
                        $"The device {t.GroupId}/{t.EdgeNodeId}/{t.DeviceId} went offline (DDEATH).", now, changed);
                break;

            case "NDATA":
                CheckSeq(t, node, message);
                Apply(t, node, message, nodeRoute, birth: false, now, changed);
                break;

            case "DDATA":
                CheckSeq(t, node, message);
                Apply(t, node, message, deviceRoute, birth: false, now, changed);
                break;
        }
        return true;
    }

    private void Apply(SparkplugTopic t, NodeState node, SparkplugPayload message, IReadOnlyDictionary<string, VariableBinding[]>? route,
        bool birth, DateTime now, Action<VariableBinding> changed)
    {
        var device = t.DeviceId ?? "";
        var unknown = 0;
        foreach (var metric in message.Metrics)
        {
            var name = metric.Name;
            if (metric.Alias is { } alias)
            {
                if (birth && name is not null)
                    node.Aliases[(device, alias)] = name;
                else if (name is null && !node.Aliases.TryGetValue((device, alias), out name))
                {
                    unknown++;
                    continue;
                }
            }
            if (name is null || metric.IsHistorical || route is null || !route.TryGetValue(name, out var bindings))
                continue; // historical values are late copies, not the current value

            var timestamp = metric.Timestamp ?? message.Timestamp;
            var source = timestamp is { } ms && ms <= 253_402_300_799_999 ? DateTime.UnixEpoch.AddMilliseconds(ms) : (DateTime?)null;
            foreach (var binding in bindings)
            {
                var decoded = SparkplugValueConverter.Convert(metric, binding.Definition.DataType, source);
                binding.Entry = new CacheEntry(decoded.Value, decoded.SourceTimestamp, now, decoded.Status, decoded.Error);
                if (!decoded.IsGood)
                    logger.LogDebug("Station {Station}, metric {Metric}: {Status} {Error}", binding.StationId, name, decoded.Status, decoded.Error);
                changed(binding);
            }
        }

        if (unknown > 0 && route is not null)
        {
            WaitForBirth(t, node, route, unknown);
            RequestRebirth(t, node, "metrics arrived by alias without their BIRTH");
        }
    }

    /// <summary>Asks the edge node for a new BIRTH, if the application allows it and none was asked recently.</summary>
    private void RequestRebirth(SparkplugTopic t, NodeState node, string reason)
    {
        if (requestRebirth is null)
            return;
        var now = DateTime.UtcNow;
        if (node.LastRebirthRequest is { } last && (now - last).TotalMilliseconds < rebirthMinIntervalMs)
            return;
        node.LastRebirthRequest = now;
        logger.LogInformation("Asking Sparkplug edge node {Group}/{Node} for a new BIRTH: {Reason}", t.GroupId, t.EdgeNodeId, reason);
        requestRebirth(t.GroupId, t.EdgeNodeId);
    }

    /// <summary>
    /// DATA arrived with aliases the driver never saw in a BIRTH: the driver started after the edge node did.
    /// Its variables without a value say so until the next BIRTH.
    /// </summary>
    private void WaitForBirth(SparkplugTopic t, NodeState node, IReadOnlyDictionary<string, VariableBinding[]> route, int unknown)
    {
        foreach (var binding in route.Values.SelectMany(b => b))
        {
            if (binding.Entry.ReceivedTimestamp is null && binding.Entry.Status == VariableStatus.BadNoData)
                binding.Entry = new CacheEntry(null, null, null, VariableStatus.BadWaitingForBirth,
                    "The edge node sends this metric by alias, and its BIRTH arrived before the driver connected. Values come after its next BIRTH.");
        }
        if (node.WaitingLogged)
            return;
        node.WaitingLogged = true;
        logger.LogWarning("Sparkplug {Group}/{Node}{Device}: {Count} metrics arrived by alias without a BIRTH (the driver connected after it). " +
            "They are read after the next BIRTH, when the edge node or device restarts or is asked to rebirth.",
            t.GroupId, t.EdgeNodeId, t.DeviceId is null ? "" : "/" + t.DeviceId, unknown);
    }

    private void CheckSeq(SparkplugTopic t, NodeState node, SparkplugPayload message)
    {
        if (message.Seq is not { } seq)
            return;
        if (node.LastSeq is { } last && seq != (last + 1) % 256)
        {
            logger.LogWarning("Sparkplug {Group}/{Node}: sequence jumped from {Last} to {Seq}; messages were lost", t.GroupId, t.EdgeNodeId, last, seq);
            node.LastSeq = seq;
            RequestRebirth(t, node, "messages were lost");
            return;
        }
        node.LastSeq = seq;
    }

    private static ulong? BdSeqOf(SparkplugPayload message)
    {
        var metric = message.Metrics.FirstOrDefault(m => m.Name == "bdSeq");
        return metric?.Value switch
        {
            long l => (ulong)l,
            ulong u => u,
            _ => null
        };
    }

    private static void MarkOffline(IEnumerable<VariableBinding> bindings, string status, string error, DateTime now, Action<VariableBinding> changed)
    {
        foreach (var binding in bindings)
        {
            var entry = binding.Entry;
            if (entry.Status == status)
                continue;
            binding.Entry = new CacheEntry(null, entry.SourceTimestamp, now, status, error);
            changed(binding);
        }
    }
}
