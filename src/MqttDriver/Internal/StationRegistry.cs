using MqttDriver.Configuration;

namespace MqttDriver.Internal;

/// <summary>Last known state of one variable. Immutable: a new one replaces the old one on each message.</summary>
internal sealed record CacheEntry(object? Value, DateTime? SourceTimestamp, DateTime? ReceivedTimestamp, string Status, string? Error)
{
    public static readonly CacheEntry NoData = new(null, null, null, VariableStatus.BadNoData, "No message has arrived on this topic yet.");
}

/// <summary>One variable of one station, with its parsed paths and its last value.</summary>
internal sealed class VariableBinding
{
    private CacheEntry _entry = CacheEntry.NoData;

    public VariableBinding(string stationId, VariableDefinition definition, int staleAfterMs)
    {
        StationId = stationId;
        Definition = definition;
        StaleAfterMs = staleAfterMs;
        ValuePath = string.IsNullOrWhiteSpace(definition.JsonPath) ? null : JsonPath.Parse(definition.JsonPath);
        TimestampPath = string.IsNullOrWhiteSpace(definition.TimestampPath) ? null : JsonPath.Parse(definition.TimestampPath);
    }

    public string StationId { get; }
    public VariableDefinition Definition { get; }
    public int StaleAfterMs { get; }
    public JsonPath? ValuePath { get; }
    public JsonPath? TimestampPath { get; }

    // Written by the receive thread, read by the application's threads: always a whole record.
    public CacheEntry Entry
    {
        get => Volatile.Read(ref _entry);
        set => Volatile.Write(ref _entry, value);
    }

    /// <summary>The value as the application sees it at <paramref name="now"/>, with the stale check applied.</summary>
    public VariableValue ToValue(DateTime now)
    {
        var e = Entry;
        var (quality, status) = e.Status switch
        {
            VariableStatus.Good when e.ReceivedTimestamp is { } at && (now - at).TotalMilliseconds > StaleAfterMs
                => (Quality.Uncertain, VariableStatus.UncertainStale),
            VariableStatus.Good => (Quality.Good, VariableStatus.Good),
            _ => (Quality.Bad, e.Status)
        };
        return new VariableValue(Definition.Name, Definition.Topic, e.Value, Definition.DataType,
            e.SourceTimestamp, e.ReceivedTimestamp, quality, status, e.Error);
    }
}

internal sealed class RegisteredStation(StationDefinition definition, string signature, VariableBinding[] bindings)
{
    public StationDefinition Definition { get; } = definition;

    /// <summary>A text that changes when anything that matters in the definition changes.</summary>
    public string Signature { get; } = signature;

    public VariableBinding[] Bindings { get; } = bindings;
}

/// <summary>
/// The registered stations and the route from each topic to the variables it feeds.
/// Changes (add, remove) take a lock and publish a new route table; the receive thread reads
/// the current table without locking, which matters with thousands of messages per second.
/// </summary>
internal sealed class StationRegistry(int defaultStaleAfterMs)
{
    private readonly Lock _lock = new();
    private readonly Dictionary<string, RegisteredStation> _stations = new(StringComparer.Ordinal);
    private IReadOnlyDictionary<string, VariableBinding[]> _routes = new Dictionary<string, VariableBinding[]>();

    public IReadOnlyCollection<string> StationIds
    {
        get { lock (_lock) return _stations.Keys.ToArray(); }
    }

    /// <summary>Every topic some registered variable listens to.</summary>
    public IReadOnlyCollection<string> Topics => Volatile.Read(ref _routes).Keys.ToArray();

    public VariableBinding[] Route(string topic) =>
        Volatile.Read(ref _routes).TryGetValue(topic, out var bindings) ? bindings : [];

    public RegisteredStation? Find(string stationId)
    {
        lock (_lock)
            return _stations.GetValueOrDefault(stationId);
    }

    public static string SignatureOf(StationDefinition s) =>
        string.Join('\n', s.Variables.Select(v =>
            $"{v.Name}\t{v.Topic}\t{v.DataType}\t{v.JsonPath}\t{v.TimestampPath}\t{v.StaleAfterMs ?? s.StaleAfterMs}"));

    /// <summary>Adds or replaces a station. Returns the topics that start and stop being needed.</summary>
    public (IReadOnlyList<string> Added, IReadOnlyList<string> Removed) Add(StationDefinition station)
    {
        var signature = SignatureOf(station);
        lock (_lock)
        {
            // Same definition already registered: keep it, and keep its cached values.
            if (_stations.TryGetValue(station.StationId, out var existing) && existing.Signature == signature)
                return ([], []);

            var before = new HashSet<string>(Volatile.Read(ref _routes).Keys);
            var bindings = station.Variables
                .Select(v => new VariableBinding(station.StationId, v, v.StaleAfterMs ?? station.StaleAfterMs ?? defaultStaleAfterMs))
                .ToArray();
            _stations[station.StationId] = new RegisteredStation(station, signature, bindings);
            return Rebuild(before);
        }
    }

    /// <summary>Removes a station. Returns the topics no other station needs any more.</summary>
    public IReadOnlyList<string> Remove(string stationId)
    {
        lock (_lock)
        {
            var before = new HashSet<string>(Volatile.Read(ref _routes).Keys);
            return _stations.Remove(stationId) ? Rebuild(before).Removed : [];
        }
    }

    /// <summary>Marks the variables of a topic the broker refused to subscribe to.</summary>
    public void MarkRejected(string topic, string reason)
    {
        foreach (var binding in Route(topic))
        {
            if (binding.Entry.ReceivedTimestamp is null)
                binding.Entry = new CacheEntry(null, null, null, VariableStatus.BadSubscriptionRejected,
                    $"The broker refused the subscription to '{topic}': {reason}.");
        }
    }

    private (IReadOnlyList<string> Added, IReadOnlyList<string> Removed) Rebuild(HashSet<string> before)
    {
        var routes = _stations.Values
            .SelectMany(s => s.Bindings)
            .GroupBy(b => b.Definition.Topic, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => g.ToArray(), StringComparer.Ordinal);
        Volatile.Write(ref _routes, routes);

        var added = routes.Keys.Where(t => !before.Contains(t)).ToList();
        var removed = before.Where(t => !routes.ContainsKey(t)).ToList();
        return (added, removed);
    }
}
