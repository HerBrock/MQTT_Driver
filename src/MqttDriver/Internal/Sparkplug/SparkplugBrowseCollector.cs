using System.Buffers;
using MqttDriver.Configuration;

namespace MqttDriver.Internal.Sparkplug;

/// <summary>
/// Gathers, during a browse, the Sparkplug B edge nodes and devices heard and their metrics. BIRTH messages name
/// the metrics and their aliases; DATA messages update the samples. Called under the explorer's lock.
/// </summary>
internal sealed class SparkplugBrowseCollector(int maxSampleBytes)
{
    // A device with more metrics than this is cut, so a huge or hostile payload cannot fill the memory.
    private const int MaxMetricsPerDevice = 10_000;

    private readonly SortedDictionary<string, Device> _devices = new(StringComparer.Ordinal);

    private sealed class Device(string group, string node, string? device)
    {
        public readonly string Group = group, Node = node;
        public readonly string? DeviceId = device;
        public bool? Online;
        public bool BirthSeen;
        public readonly SortedDictionary<string, SparkplugMetricInfo> Metrics = new(StringComparer.Ordinal);
        public readonly Dictionary<ulong, string> Aliases = [];
        public readonly HashSet<ulong> Unnamed = [];
    }

    /// <summary>Returns true if the message was a valid Sparkplug B payload on a Sparkplug topic.</summary>
    public bool OnMessage(string topic, ReadOnlySequence<byte> payload)
    {
        if (!SparkplugTopic.TryParse(topic, out var t) || t.MessageType is not ("NBIRTH" or "NDATA" or "NDEATH" or "DBIRTH" or "DDATA" or "DDEATH"))
            return false;

        SparkplugPayload message;
        try
        {
            message = SparkplugDecoder.Decode(payload.IsSingleSegment ? payload.FirstSpan : payload.ToArray());
        }
        catch (FormatException)
        {
            return false;
        }

        var key = SparkplugTopic.Key(t.GroupId, t.EdgeNodeId, t.DeviceId);
        if (!_devices.TryGetValue(key, out var device))
            _devices[key] = device = new Device(t.GroupId, t.EdgeNodeId, t.DeviceId);

        var birth = t.MessageType.EndsWith("BIRTH", StringComparison.Ordinal);
        if (t.MessageType.EndsWith("DEATH", StringComparison.Ordinal))
        {
            device.Online = false;
            if (t.DeviceId is null) // an edge node's death takes its devices with it
                foreach (var other in _devices.Values.Where(d => d.Group == t.GroupId && d.Node == t.EdgeNodeId))
                    other.Online = false;
            return true;
        }
        if (birth)
        {
            device.Online = true;
            device.BirthSeen = true;
            device.Aliases.Clear();
            device.Unnamed.Clear();
        }

        foreach (var metric in message.Metrics)
        {
            var name = metric.Name;
            if (metric.Alias is { } alias)
            {
                if (name is not null)
                    device.Aliases[alias] = name;
                else if (!device.Aliases.TryGetValue(alias, out name))
                {
                    device.Unnamed.Add(alias);
                    continue;
                }
            }
            if (name is null || name == "bdSeq" && t.DeviceId is null)
                continue; // bdSeq is session bookkeeping, not data
            if (!device.Metrics.ContainsKey(name) && device.Metrics.Count >= MaxMetricsPerDevice)
                continue;

            var type = metric.DataType != SparkplugDataType.Unknown || !device.Metrics.TryGetValue(name, out var known)
                ? metric.DataType.ToString()
                : known.SparkplugType;
            device.Metrics[name] = new SparkplugMetricInfo(name, metric.Alias ?? device.Metrics.GetValueOrDefault(name)?.Alias,
                type, Suggest(Enum.Parse<SparkplugDataType>(type)), Sample(metric));
        }
        return true;
    }

    public IReadOnlyList<SparkplugDeviceInfo> Build() =>
        _devices.Values.Select(d => new SparkplugDeviceInfo(d.Group, d.Node, d.DeviceId, d.Online, d.BirthSeen,
            d.Metrics.Values.ToList(), d.Unnamed.Count)).ToList();

    /// <summary>The variable data type that fits a Sparkplug type.</summary>
    internal static VariableDataType Suggest(SparkplugDataType type) => type switch
    {
        SparkplugDataType.Int8 or SparkplugDataType.Int16 or SparkplugDataType.Int32
            or SparkplugDataType.UInt8 or SparkplugDataType.UInt16 => VariableDataType.Int32,
        SparkplugDataType.Int64 or SparkplugDataType.UInt32 or SparkplugDataType.UInt64 => VariableDataType.Int64,
        SparkplugDataType.Float or SparkplugDataType.Double => VariableDataType.Double,
        SparkplugDataType.Boolean => VariableDataType.Boolean,
        SparkplugDataType.DateTime => VariableDataType.DateTime,
        SparkplugDataType.String or SparkplugDataType.Text or SparkplugDataType.UUID
            or SparkplugDataType.Bytes or SparkplugDataType.File or SparkplugDataType.Unknown => VariableDataType.String,
        _ => VariableDataType.Json // arrays, data sets, templates, property sets
    };

    private string? Sample(SparkplugMetric metric)
    {
        if (metric.IsNull || metric.Value is null)
            return null;
        var text = SparkplugValueConverter.ToText(metric.Value);
        return text.Length > maxSampleBytes ? text[..Math.Max(0, maxSampleBytes)] : text;
    }
}
