using System.Buffers;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Unicode;
using MqttDriver.Configuration;
using MqttDriver.Internal.Sparkplug;

namespace MqttDriver.Internal;

/// <summary>
/// Collects the messages of one browse into a topic tree and decides when to stop.
/// It is fed by the driver's receive thread and read once at the end.
/// </summary>
internal sealed class TopicExplorer
{
    // A JSON payload can be large: list at most this many paths per topic.
    private const int MaxJsonPathsPerTopic = 200;

    private readonly ExplorerOptions _options;
    private readonly string[] _rootLevels;
    private readonly Lock _lock = new();
    private readonly MutableNode _root;
    private readonly SparkplugBrowseCollector _sparkplug;
    private readonly TaskCompletionSource<BrowseStopReason> _stopped = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _messages;
    private int _topics;

    /// <param name="rootTopic">Where the browse starts, without a trailing slash; empty for the whole broker.</param>
    public TopicExplorer(string rootTopic, ExplorerOptions options)
    {
        _options = options;
        RootTopic = rootTopic;
        _rootLevels = rootTopic.Length == 0 ? [] : rootTopic.Split('/');
        _root = new MutableNode(rootTopic.Length == 0 ? "" : _rootLevels[^1], rootTopic);
        _sparkplug = new SparkplugBrowseCollector(options.MaxSamplePayloadBytes);
    }

    public string RootTopic { get; }

    /// <summary>The topic filter to subscribe to: everything under the root (and the root itself).</summary>
    public string Filter => RootTopic.Length == 0 ? "#" : $"{RootTopic}/#";

    /// <summary>Completes when a topic or message limit is reached.</summary>
    public Task<BrowseStopReason> LimitReached => _stopped.Task;

    public int MessagesReceived => Volatile.Read(ref _messages);
    public int TopicCount => Volatile.Read(ref _topics);

    /// <summary>Normalizes a root topic: no trailing slash. Null or empty means the whole broker.</summary>
    public static string NormalizeRoot(string? root) => (root ?? "").Trim().TrimEnd('/');

    public void OnMessage(string topic, ReadOnlySequence<byte> payload, bool retained)
    {
        lock (_lock)
        {
            if (_stopped.Task.IsCompleted)
                return;

            var levels = topic.Split('/');
            if (levels.Length < _rootLevels.Length)
                return; // not under the root (cannot happen with our filter, but cheap to check)

            // Walk down from the root, creating the levels that do not exist yet, up to maxDepth.
            var node = _root;
            var depth = levels.Length - _rootLevels.Length;
            for (var i = _rootLevels.Length; i < levels.Length; i++)
            {
                if (i - _rootLevels.Length >= _options.MaxDepth)
                {
                    node.HasDeeperTopics = true;
                    break;
                }
                node = node.Child(levels[i], string.Join('/', levels, 0, i + 1));
            }

            var sparkplug = _sparkplug.OnMessage(topic, payload);
            if (depth <= _options.MaxDepth)
            {
                if (node.MessageCount == 0)
                    _topics++;
                node.Record(payload, retained, _options.MaxSamplePayloadBytes, sparkplug);
            }

            _messages++;
            if (_topics >= _options.MaxTopics)
                _stopped.TrySetResult(BrowseStopReason.MaxTopicsReached);
            else if (_messages >= _options.MaxMessages)
                _stopped.TrySetResult(BrowseStopReason.MaxMessagesReached);
        }
    }

    public TopicNode BuildTree()
    {
        lock (_lock)
            return _root.Freeze();
    }

    public IReadOnlyList<SparkplugDeviceInfo> BuildSparkplug()
    {
        lock (_lock)
            return _sparkplug.Build();
    }

    /// <summary>A tree node while the browse is running.</summary>
    private sealed class MutableNode(string name, string topic)
    {
        private readonly SortedDictionary<string, MutableNode> _children = new(StringComparer.Ordinal);
        private ReadOnlyMemory<byte> _sample;
        private bool _sampleTruncated;
        private bool _retained;
        private DateTime? _lastReceived;
        private bool _sparkplug;

        public int MessageCount { get; private set; }
        public bool HasDeeperTopics { get; set; }

        public MutableNode Child(string childName, string childTopic)
        {
            if (!_children.TryGetValue(childName, out var child))
                _children[childName] = child = new MutableNode(childName, childTopic);
            return child;
        }

        public void Record(ReadOnlySequence<byte> payload, bool retained, int maxSampleBytes, bool sparkplug)
        {
            MessageCount++;
            _sparkplug = sparkplug;
            _retained = retained;
            _lastReceived = DateTime.UtcNow;
            // Keep a copy, because MQTTnet reuses the payload buffer after the handler returns.
            // Up to maxSampleBytes to show, but the whole payload if it is small enough to analyse as JSON.
            var keep = (int)Math.Min(payload.Length, Math.Max(maxSampleBytes, 64 * 1024));
            _sample = payload.Slice(0, keep).ToArray();
            _sampleTruncated = payload.Length > maxSampleBytes;
            MaxSampleBytes = maxSampleBytes;
            WholePayloadKept = keep == payload.Length;
        }

        private int MaxSampleBytes { get; set; }
        private bool WholePayloadKept { get; set; }

        public TopicNode Freeze()
        {
            var analysis = MessageCount == 0 ? Analysis.None
                : _sparkplug ? new Analysis(PayloadKind.Sparkplug, [], new Dictionary<string, VariableDataType>())
                : Analyse(_sample.Span, WholePayloadKept);
            var (kind, paths) = (analysis.Kind, analysis.JsonPaths);
            string? sample = null;
            if (MessageCount > 0 && kind is not (PayloadKind.Binary or PayloadKind.Sparkplug))
                sample = CutUtf8(_sample.Span, MaxSampleBytes);

            return new TopicNode(
                name, topic, MessageCount > 0, MessageCount, _retained, _lastReceived,
                kind, sample, MessageCount > 0 && _sampleTruncated, paths, HasDeeperTopics,
                _children.Values.Select(c => c.Freeze()).ToList())
            {
                JsonPathTypes = analysis.Types
            };
        }
    }

    internal sealed record Analysis(PayloadKind Kind, IReadOnlyList<string> JsonPaths, IReadOnlyDictionary<string, VariableDataType> Types)
    {
        public static readonly Analysis None = new(PayloadKind.Empty, [], new Dictionary<string, VariableDataType>());

        public static implicit operator Analysis((PayloadKind Kind, IReadOnlyList<string> JsonPaths) t) =>
            new(t.Kind, t.JsonPaths, new Dictionary<string, VariableDataType>());

        public void Deconstruct(out PayloadKind kind, out IReadOnlyList<string> jsonPaths)
        {
            kind = Kind;
            jsonPaths = JsonPaths;
        }
    }

    /// <summary>Guesses what a payload is, and for JSON lists the paths of its simple values and their types.</summary>
    internal static Analysis Analyse(ReadOnlySpan<byte> bytes, bool complete)
    {
        if (bytes.IsEmpty)
            return (PayloadKind.Empty, []);
        if (!Utf8.IsValid(bytes))
            return (PayloadKind.Binary, []);

        var text = Encoding.UTF8.GetString(bytes).Trim();
        if (text.Length == 0)
            return (PayloadKind.Empty, []);

        if (text[0] is '{' or '[')
        {
            if (complete)
            {
                try
                {
                    using var doc = JsonDocument.Parse(text);
                    var paths = new List<string>();
                    var types = new Dictionary<string, VariableDataType>(StringComparer.Ordinal);
                    CollectPaths(doc.RootElement, "$", paths, types);
                    return new Analysis(doc.RootElement.ValueKind == JsonValueKind.Array ? PayloadKind.JsonArray : PayloadKind.JsonObject, paths, types);
                }
                catch (JsonException)
                {
                    return (PayloadKind.Text, []);
                }
            }
            return (text[0] == '{' ? PayloadKind.JsonObject : PayloadKind.JsonArray, []);
        }

        if (bool.TryParse(text, out _))
            return (PayloadKind.Boolean, []);
        if (double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out _))
            return (PayloadKind.Number, []);
        return (PayloadKind.Text, []);
    }

    private static void CollectPaths(JsonElement e, string path, List<string> paths, Dictionary<string, VariableDataType> types)
    {
        if (paths.Count >= MaxJsonPathsPerTopic)
            return;
        switch (e.ValueKind)
        {
            case JsonValueKind.Object:
                foreach (var p in e.EnumerateObject())
                    CollectPaths(p.Value, path + PropertySegment(p.Name), paths, types);
                break;
            case JsonValueKind.Array:
                var i = 0;
                foreach (var item in e.EnumerateArray())
                    CollectPaths(item, $"{path}[{i++}]", paths, types);
                break;
            default:
                paths.Add(path);
                types[path] = e.ValueKind switch
                {
                    JsonValueKind.Number => VariableDataType.Double,
                    JsonValueKind.True or JsonValueKind.False => VariableDataType.Boolean,
                    JsonValueKind.String when LooksLikeDate(e.GetString()) => VariableDataType.DateTime,
                    _ => VariableDataType.String
                };
                break;
        }
    }

    // ISO 8601 date and time, such as 2026-12-14T10:00:00Z. Plain numbers are never taken as dates here.
    private static bool LooksLikeDate(string? text) =>
        text is { Length: >= 16 } && char.IsAsciiDigit(text[0]) && text.Contains('T') &&
        DateTime.TryParse(text, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out _);

    // ".name" when the name is simple, ['name'] otherwise, so the path always parses back.
    private static string PropertySegment(string name) =>
        name.Length > 0 && name.All(c => char.IsLetterOrDigit(c) || c is '_' or '-')
            ? "." + name
            : name.Contains('\'') ? $"[\"{name}\"]" : $"['{name}']";

    private static string CutUtf8(ReadOnlySpan<byte> bytes, int maxBytes)
    {
        if (bytes.Length <= maxBytes)
            return Encoding.UTF8.GetString(bytes);
        // Do not cut a character in half: step back to the start of a UTF-8 character.
        var end = maxBytes;
        while (end > 0 && (bytes[end] & 0xC0) == 0x80)
            end--;
        return Encoding.UTF8.GetString(bytes[..end]);
    }
}
