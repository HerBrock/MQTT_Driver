using MqttDriver.Configuration;
using MqttDriver.Internal.Sparkplug;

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

    public VariableBinding(string stationId, VariableDefinition definition, int staleAfterMs, SparkplugSource? sparkplug = null)
    {
        StationId = stationId;
        Definition = definition;
        StaleAfterMs = staleAfterMs;
        Sparkplug = sparkplug;
        Topic = sparkplug is null ? definition.Topic : SparkplugTopic.FilterFor(sparkplug);
        ValuePath = string.IsNullOrWhiteSpace(definition.JsonPath) ? null : JsonPath.Parse(definition.JsonPath);
        TimestampPath = string.IsNullOrWhiteSpace(definition.TimestampPath) ? null : JsonPath.Parse(definition.TimestampPath);
    }

    public string StationId { get; }

    /// <summary>The station's Sparkplug source, or null for a normal topic.</summary>
    public SparkplugSource? Sparkplug { get; }

    /// <summary>The variable's topic, or for a Sparkplug metric the filter of its edge node or device messages.</summary>
    public string Topic { get; }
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
        return new VariableValue(Definition.Name, Topic, e.Value, Definition.DataType,
            e.SourceTimestamp, e.ReceivedTimestamp, quality, status, e.Error);
    }
}

internal sealed class RegisteredStation(StationDefinition definition, string signature, VariableBinding[] bindings,
    string? templateId = null, string? stationValue = null, bool discovered = false)
{
    public StationDefinition Definition { get; } = definition;

    /// <summary>A text that changes when anything that matters in the definition changes.</summary>
    public string Signature { get; } = signature;

    public VariableBinding[] Bindings { get; } = bindings;

    /// <summary>The template that created the station, or null if the application added it directly.</summary>
    public string? TemplateId { get; } = templateId;

    /// <summary>The value of {station} the template used, or null.</summary>
    public string? StationValue { get; } = stationValue;

    /// <summary>True if discovery created it, false if it came from a list.</summary>
    public bool Discovered { get; } = discovered;
}

/// <summary>A registered template, with what discovery needs to recognise its topics quickly.</summary>
internal sealed class RegisteredTemplate
{
    public RegisteredTemplate(TemplateDefinition definition)
    {
        Definition = definition;
        if (definition.Sparkplug is { } sp)
        {
            StationInDevice = sp.DeviceId == TemplateDefinition.Placeholder;
            var device = StationInDevice ? "+" : sp.DeviceId;
            var node = StationInDevice ? sp.EdgeNodeId : "+";
            Filters = !definition.Discovery.Enabled ? []
                : device is null ? [SparkplugTopic.FilterFor(new SparkplugSource { GroupId = sp.GroupId, EdgeNodeId = node })]
                // The edge nodes' own messages too: their DEATH takes the devices offline.
                : [SparkplugTopic.FilterFor(new SparkplugSource { GroupId = sp.GroupId, EdgeNodeId = node, DeviceId = device }),
                   SparkplugTopic.FilterFor(new SparkplugSource { GroupId = sp.GroupId, EdgeNodeId = node })];
            return;
        }
        Filters = definition.Discovery.Enabled
            ? definition.Variables
                .Select(v => v.Topic.Replace(TemplateDefinition.Placeholder, "+", StringComparison.Ordinal))
                .Distinct(StringComparer.Ordinal)
                .ToArray()
            : [];
    }

    /// <summary>Sparkplug templates: true if {station} is the device id, false if it is the edge node id.</summary>
    public bool StationInDevice { get; }

    /// <summary>
    /// Sparkplug templates: the value of {station} for a message's topic, or null if the template does not cover it.
    /// </summary>
    public string? SparkplugStationValue(SparkplugTopic t)
    {
        var sp = Definition.Sparkplug!;
        if (t.GroupId != sp.GroupId)
            return null;
        if (StationInDevice)
            return t.EdgeNodeId == sp.EdgeNodeId ? t.DeviceId : null;
        return t.DeviceId == sp.DeviceId ? t.EdgeNodeId : null;
    }

    public TemplateDefinition Definition { get; }
    public string Id => Definition.TemplateId;

    /// <summary>The wildcard subscriptions of discovery (empty when it is off), for example plant/+/temperature.</summary>
    public string[] Filters { get; }

    public int DiscoveredCount { get; set; }
    public bool LimitWarned { get; set; }

    /// <summary>Values the application removed: discovery does not bring them back until the template is added again.</summary>
    public HashSet<string> Ignored { get; } = new(StringComparer.Ordinal);

    public bool Accepts(string value)
    {
        var d = Definition.Discovery;
        if (d.Include.Count > 0 && !d.Include.Any(p => TopicPattern.GlobMatches(p, value)))
            return false;
        return !d.Exclude.Any(p => TopicPattern.GlobMatches(p, value));
    }
}

/// <summary>What discovery did with one message.</summary>
internal sealed record DiscoveryOutcome(IReadOnlyList<RegisteredStation> Created, IReadOnlyList<RegisteredTemplate> LimitReached)
{
    public static readonly DiscoveryOutcome None = new([], []);
}

/// <summary>
/// The registered stations and templates, the route from each topic to the variables it feeds,
/// and the list of subscriptions they need.
/// Changes take a lock and publish new immutable tables; the receive thread reads the current
/// tables without locking, which matters with thousands of messages per second.
/// </summary>
/// <remarks>
/// Subscriptions: one wildcard filter per variable topic of each template with discovery on
/// (plant/+/temperature), plus the exact topic of every other variable. An exact topic that a discovery
/// filter already covers is not subscribed again: the broker would send the message twice.
/// </remarks>
internal sealed class StationRegistry(int defaultStaleAfterMs)
{
    private readonly Lock _lock = new();
    private readonly Dictionary<string, RegisteredStation> _stations = new(StringComparer.Ordinal);
    private readonly Dictionary<string, RegisteredTemplate> _templates = new(StringComparer.Ordinal);

    private IReadOnlyDictionary<string, VariableBinding[]> _routes = new Dictionary<string, VariableBinding[]>();

    // Sparkplug: "group/edgeNode/device" ("group/edgeNode/" for the node's own metrics) -> metric name -> variables.
    private IReadOnlyDictionary<string, IReadOnlyDictionary<string, VariableBinding[]>> _sparkplug =
        new Dictionary<string, IReadOnlyDictionary<string, VariableBinding[]>>();
    private HashSet<string> _subscriptions = new(StringComparer.Ordinal);

    // Discovery filter -> (template, level of {station}). Read without locking by the receive thread.
    private IReadOnlyDictionary<string, (RegisteredTemplate Template, int Level)[]> _discovery =
        new Dictionary<string, (RegisteredTemplate, int)[]>();

    public IReadOnlyCollection<string> StationIds
    {
        get { lock (_lock) return _stations.Keys.ToArray(); }
    }

    public IReadOnlyCollection<string> TemplateIds
    {
        get { lock (_lock) return _templates.Keys.ToArray(); }
    }

    /// <summary>Every topic or filter the driver must be subscribed to.</summary>
    public IReadOnlyCollection<string> Subscriptions
    {
        get { lock (_lock) return _subscriptions.ToArray(); }
    }

    /// <summary>True if some template is discovering stations from normal topics.</summary>
    public bool Discovering => Volatile.Read(ref _discovery).Count > 0;

    // Sparkplug templates with discovery on. Read without locking by the receive thread.
    private RegisteredTemplate[] _sparkplugDiscovery = [];

    /// <summary>True if some Sparkplug template is discovering stations.</summary>
    public bool DiscoveringSparkplug => Volatile.Read(ref _sparkplugDiscovery).Length > 0;

    /// <summary>
    /// Called for a Sparkplug message of an edge node or device no station reads: if a Sparkplug template with
    /// discovery on covers it, creates the station. Needs no new subscription: the template's filters bring it.
    /// </summary>
    public DiscoveryOutcome TryDiscoverSparkplug(SparkplugTopic topic)
    {
        List<RegisteredStation>? created = null;
        List<RegisteredTemplate>? limit = null;
        foreach (var template in Volatile.Read(ref _sparkplugDiscovery))
        {
            var value = template.SparkplugStationValue(topic);
            if (string.IsNullOrEmpty(value) || !template.Accepts(value))
                continue;
            lock (_lock)
            {
                var station = CreateDiscovered(template, value, ref limit);
                if (station is null)
                    continue;
                AddSparkplugRoutes(station);
                (created ??= []).Add(station);
            }
        }
        return created is null && limit is null ? DiscoveryOutcome.None : new DiscoveryOutcome(created ?? [], limit ?? []);
    }

    /// <summary>
    /// Creates and registers a station found by a template's discovery, or returns null if the template was
    /// removed, the value is ignored or known, or the template's limit is reached. Called under the lock.
    /// </summary>
    private RegisteredStation? CreateDiscovered(RegisteredTemplate template, string value, ref List<RegisteredTemplate>? limit)
    {
        // The template may have been removed or replaced since the index was read.
        if (!_templates.TryGetValue(template.Id, out var current) || current != template || template.Ignored.Contains(value))
            return null;
        if (_stations.ContainsKey(template.Definition.StationIdFor(value)))
            return null; // already known (from the list, from the application or discovered by another template)

        if (template.DiscoveredCount >= template.Definition.Discovery.MaxStations)
        {
            if (!template.LimitWarned)
            {
                template.LimitWarned = true;
                (limit ??= []).Add(template);
            }
            return null;
        }

        var station = Create(template.Definition.Expand(value), template.Id, value, true);
        _stations[station.Definition.StationId] = station;
        template.DiscoveredCount++;
        return station;
    }

    /// <summary>Adds the Sparkplug routes of one discovered station without rebuilding the rest. Called under the lock.</summary>
    private void AddSparkplugRoutes(RegisteredStation station)
    {
        var sparkplug = new Dictionary<string, IReadOnlyDictionary<string, VariableBinding[]>>(Volatile.Read(ref _sparkplug), StringComparer.Ordinal);
        foreach (var binding in station.Bindings)
        {
            var key = SparkplugTopic.Key(binding.Sparkplug!.GroupId, binding.Sparkplug.EdgeNodeId, binding.Sparkplug.DeviceId);
            var metrics = sparkplug.TryGetValue(key, out var old)
                ? new Dictionary<string, VariableBinding[]>(old, StringComparer.Ordinal)
                : new Dictionary<string, VariableBinding[]>(StringComparer.Ordinal);
            metrics[binding.Definition.Metric!] = metrics.TryGetValue(binding.Definition.Metric!, out var existing) ? [.. existing, binding] : [binding];
            sparkplug[key] = metrics;
        }
        Volatile.Write(ref _sparkplug, sparkplug);
    }

    public VariableBinding[] Route(string topic) =>
        Volatile.Read(ref _routes).TryGetValue(topic, out var bindings) ? bindings : [];

    /// <summary>The variables of one Sparkplug edge node (device null) or device, by metric name. Null if none.</summary>
    public IReadOnlyDictionary<string, VariableBinding[]>? SparkplugRoute(string groupId, string edgeNodeId, string? deviceId) =>
        Volatile.Read(ref _sparkplug).GetValueOrDefault(SparkplugTopic.Key(groupId, edgeNodeId, deviceId));

    /// <summary>Every Sparkplug variable of an edge node, its devices' included.</summary>
    public IEnumerable<VariableBinding> SparkplugNodeBindings(string groupId, string edgeNodeId)
    {
        var prefix = SparkplugTopic.Key(groupId, edgeNodeId, null);
        foreach (var (key, metrics) in Volatile.Read(ref _sparkplug))
        {
            if (!key.StartsWith(prefix, StringComparison.Ordinal))
                continue;
            foreach (var bindings in metrics.Values)
            foreach (var binding in bindings)
                yield return binding;
        }
    }

    public RegisteredStation? Find(string stationId)
    {
        lock (_lock)
            return _stations.GetValueOrDefault(stationId);
    }

    public static string SignatureOf(StationDefinition s) =>
        string.Join('\n', s.Variables.Select(v =>
            $"{v.Name}\t{v.Topic}\t{v.Metric}\t{v.DataType}\t{v.JsonPath}\t{v.TimestampPath}\t{v.StaleAfterMs ?? s.StaleAfterMs}"))
        + (s.Sparkplug is { } sp ? $"\nsparkplug\t{sp.GroupId}\t{sp.EdgeNodeId}\t{sp.DeviceId}" : "");

    /// <summary>Adds or replaces a station. Returns the subscriptions that start and stop being needed.</summary>
    public (IReadOnlyList<string> Added, IReadOnlyList<string> Removed) Add(StationDefinition station)
    {
        lock (_lock)
        {
            // Same definition already registered: keep it, and keep its cached values.
            if (_stations.TryGetValue(station.StationId, out var existing) && existing.Signature == SignatureOf(station))
                return ([], []);

            _stations[station.StationId] = Create(station, null, null, false);
            return Rebuild();
        }
    }

    /// <summary>
    /// Adds or replaces several stations at once, with a single rebuild of the routes.
    /// Returns the subscriptions that start and stop being needed.
    /// </summary>
    public (IReadOnlyList<string> Added, IReadOnlyList<string> Removed) AddRange(IEnumerable<StationDefinition> stations)
    {
        lock (_lock)
        {
            var changed = false;
            foreach (var station in stations)
            {
                if (_stations.TryGetValue(station.StationId, out var existing) && existing.Signature == SignatureOf(station))
                    continue;
                _stations[station.StationId] = Create(station, null, null, false);
                changed = true;
            }
            return changed ? Rebuild() : ([], []);
        }
    }

    /// <summary>Removes a station. Returns the subscriptions no longer needed.</summary>
    public IReadOnlyList<string> Remove(string stationId)
    {
        lock (_lock)
        {
            if (!_stations.Remove(stationId, out var removed))
                return [];
            if (removed.Discovered && removed.TemplateId is { } t && _templates.TryGetValue(t, out var template))
            {
                template.DiscoveredCount--;
                template.Ignored.Add(removed.StationValue!);
            }
            return Rebuild().Removed;
        }
    }

    /// <summary>
    /// Adds or replaces a template and creates the stations of its list.
    /// Returns the subscriptions that start and stop being needed.
    /// </summary>
    public (IReadOnlyList<string> Added, IReadOnlyList<string> Removed) AddTemplate(TemplateDefinition template)
    {
        lock (_lock)
        {
            RemoveStationsOf(template.TemplateId);
            var registered = new RegisteredTemplate(template);
            _templates[template.TemplateId] = registered;
            foreach (var value in template.Stations)
            {
                var station = template.Expand(value);
                _stations[station.StationId] = Create(station, template.TemplateId, value, false);
            }
            return Rebuild();
        }
    }

    /// <summary>Removes a template and every station it created. Returns the subscriptions no longer needed.</summary>
    public IReadOnlyList<string> RemoveTemplate(string templateId)
    {
        lock (_lock)
        {
            if (!_templates.Remove(templateId))
                return [];
            RemoveStationsOf(templateId);
            return Rebuild().Removed;
        }
    }

    /// <summary>
    /// Called for a message no variable listens to: if it belongs to a template with discovery on, creates the station.
    /// Needs no new subscription, because the template's filters already bring the station's messages.
    /// </summary>
    public DiscoveryOutcome TryDiscover(string topic)
    {
        var index = Volatile.Read(ref _discovery);
        if (index.Count == 0)
            return DiscoveryOutcome.None;

        List<RegisteredStation>? created = null;
        List<RegisteredTemplate>? limit = null;
        var levels = topic.Split('/');
        for (var i = 0; i < levels.Length; i++)
        {
            var original = levels[i];
            levels[i] = "+";
            var filter = string.Join('/', levels);
            levels[i] = original;
            if (!index.TryGetValue(filter, out var candidates))
                continue;

            foreach (var (template, level) in candidates)
            {
                if (level != i || original.Length == 0 || !template.Accepts(original))
                    continue;

                lock (_lock)
                {
                    var station = CreateDiscovered(template, original, ref limit);
                    if (station is null)
                        continue;
                    AddRoutes(station);
                    (created ??= []).Add(station);
                }
            }
        }
        return created is null && limit is null ? DiscoveryOutcome.None : new DiscoveryOutcome(created ?? [], limit ?? []);
    }

    /// <summary>Marks the variables the broker refused to send (exact topic or filter).</summary>
    public void MarkRejected(string topicOrFilter, string reason)
    {
        var routes = Volatile.Read(ref _routes);
        var wildcard = topicOrFilter.Contains('+') || topicOrFilter.Contains('#');
        var topics = wildcard ? routes.Keys.Where(t => TopicPattern.FilterMatches(topicOrFilter, t)) : [topicOrFilter];
        var sparkplug = Volatile.Read(ref _sparkplug).Values.SelectMany(m => m.Values).SelectMany(b => b)
            .Where(b => b.Topic == topicOrFilter || SparkplugTopic.FilterFor(new SparkplugSource { GroupId = b.Sparkplug!.GroupId, EdgeNodeId = b.Sparkplug.EdgeNodeId }) == topicOrFilter);
        foreach (var binding in topics.SelectMany(Route).Concat(sparkplug))
        {
            if (binding.Entry.ReceivedTimestamp is null)
                binding.Entry = new CacheEntry(null, null, null, VariableStatus.BadSubscriptionRejected,
                    $"The broker refused the subscription to '{topicOrFilter}': {reason}.");
        }
    }

    private RegisteredStation Create(StationDefinition station, string? templateId, string? value, bool discovered)
    {
        var bindings = station.Variables
            .Select(v => new VariableBinding(station.StationId, v, v.StaleAfterMs ?? station.StaleAfterMs ?? defaultStaleAfterMs, station.Sparkplug))
            .ToArray();
        return new RegisteredStation(station, SignatureOf(station), bindings, templateId, value, discovered);
    }

    private void RemoveStationsOf(string templateId)
    {
        foreach (var id in _stations.Where(p => p.Value.TemplateId == templateId).Select(p => p.Key).ToList())
            _stations.Remove(id);
    }

    /// <summary>Adds the routes of one discovered station without rebuilding the rest. Called under the lock.</summary>
    private void AddRoutes(RegisteredStation station)
    {
        var routes = new Dictionary<string, VariableBinding[]>(Volatile.Read(ref _routes), StringComparer.Ordinal);
        foreach (var group in station.Bindings.Where(b => b.Sparkplug is null).GroupBy(b => b.Topic, StringComparer.Ordinal))
            routes[group.Key] = routes.TryGetValue(group.Key, out var old) ? [.. old, .. group] : group.ToArray();
        Volatile.Write(ref _routes, routes);
    }

    /// <summary>Rebuilds every table from the stations and templates. Called under the lock.</summary>
    private (IReadOnlyList<string> Added, IReadOnlyList<string> Removed) Rebuild()
    {
        var routes = _stations.Values
            .SelectMany(s => s.Bindings)
            .Where(b => b.Sparkplug is null)
            .GroupBy(b => b.Topic, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => g.ToArray(), StringComparer.Ordinal);

        var sparkplugBindings = _stations.Values.SelectMany(s => s.Bindings).Where(b => b.Sparkplug is not null).ToList();
        var sparkplug = sparkplugBindings
            .GroupBy(b => SparkplugTopic.Key(b.Sparkplug!.GroupId, b.Sparkplug.EdgeNodeId, b.Sparkplug.DeviceId), StringComparer.Ordinal)
            .ToDictionary(
                g => g.Key,
                g => (IReadOnlyDictionary<string, VariableBinding[]>)g
                    .GroupBy(b => b.Definition.Metric!, StringComparer.Ordinal)
                    .ToDictionary(m => m.Key, m => m.ToArray(), StringComparer.Ordinal),
                StringComparer.Ordinal);

        var discovery = new Dictionary<string, List<(RegisteredTemplate, int)>>(StringComparer.Ordinal);
        foreach (var template in _templates.Values.Where(t => t.Definition.Sparkplug is null))
        foreach (var filter in template.Filters)
        {
            var level = Array.IndexOf(filter.Split('/'), "+");
            if (!discovery.TryGetValue(filter, out var list))
                discovery[filter] = list = [];
            list.Add((template, level));
        }

        var subscriptions = new HashSet<string>(discovery.Keys, StringComparer.Ordinal);
        var sparkplugTemplates = _templates.Values.Where(t => t.Definition.Sparkplug is not null && t.Filters.Length > 0).ToArray();
        var sparkplugFilters = sparkplugTemplates.SelectMany(t => t.Filters).ToHashSet(StringComparer.Ordinal);
        subscriptions.UnionWith(sparkplugFilters);
        // One Sparkplug station needs the same two filters for all its variables: look at its first one only.
        foreach (var binding in _stations.Values.Select(s => Array.Find(s.Bindings, b => b.Sparkplug is not null)).OfType<VariableBinding>())
        {
            // The edge node's own messages are always needed: its BIRTH resets the sequence, its DEATH takes its devices offline.
            // A filter a discovering template already has is not subscribed again: the broker would send the message twice.
            var nodeFilter = SparkplugTopic.FilterFor(new SparkplugSource { GroupId = binding.Sparkplug!.GroupId, EdgeNodeId = binding.Sparkplug.EdgeNodeId });
            foreach (var filter in new[] { nodeFilter, binding.Topic })
            {
                if (!subscriptions.Contains(filter) && !sparkplugFilters.Any(f => TopicPattern.FilterCovers(f, filter)))
                    subscriptions.Add(filter);
            }
        }
        foreach (var topic in routes.Keys)
        {
            if (!IsCovered(topic, discovery))
                subscriptions.Add(topic);
        }

        Volatile.Write(ref _routes, routes);
        Volatile.Write(ref _sparkplug, sparkplug);
        Volatile.Write(ref _sparkplugDiscovery, sparkplugTemplates);
        Volatile.Write(ref _discovery, discovery.ToDictionary(p => p.Key, p => p.Value.ToArray(), StringComparer.Ordinal));

        var before = _subscriptions;
        _subscriptions = subscriptions;
        return (subscriptions.Where(s => !before.Contains(s)).ToList(), before.Where(s => !subscriptions.Contains(s)).ToList());
    }

    /// <summary>True if some discovery filter (which has a single + and no #) matches the exact topic.</summary>
    private static bool IsCovered(string topic, Dictionary<string, List<(RegisteredTemplate, int)>> discovery)
    {
        if (discovery.Count == 0)
            return false;
        var levels = topic.Split('/');
        for (var i = 0; i < levels.Length; i++)
        {
            var original = levels[i];
            levels[i] = "+";
            var covered = discovery.ContainsKey(string.Join('/', levels));
            levels[i] = original;
            if (covered)
                return true;
        }
        return false;
    }
}
