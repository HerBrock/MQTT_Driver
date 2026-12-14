using MqttDriver.Configuration;

namespace MqttDriver.Internal.Sparkplug;

/// <summary>
/// Proposes Sparkplug B templates from the edge nodes and devices heard while browsing. Three groupings are tried:
/// the devices of one edge node (<c>{station}</c> is the device), devices with the same id under different edge
/// nodes of a group (<c>{station}</c> is the edge node), and the edge nodes of a group (their own metrics).
/// Metrics that at least half of the group's stations have become the variables.
/// </summary>
internal static class SparkplugTemplateSuggester
{
    private const double MinVariableShare = 0.5;

    private sealed record Candidate(TemplateSuggestion Suggestion, HashSet<string> Keys);

    public static IReadOnlyList<TemplateSuggestion> Suggest(IReadOnlyList<SparkplugDeviceInfo> devices, int minStations, int maxSuggestions)
    {
        var candidates = new List<Candidate>();
        var placeholder = TemplateDefinition.Placeholder;

        foreach (var g in devices.Where(d => d.DeviceId is not null).GroupBy(d => (d.GroupId, d.EdgeNodeId)))
            Add(candidates, $"{g.Key.EdgeNodeId}-devices", new SparkplugSource { GroupId = g.Key.GroupId, EdgeNodeId = g.Key.EdgeNodeId, DeviceId = placeholder },
                g.ToDictionary(d => d.DeviceId!, StringComparer.Ordinal), minStations);

        foreach (var g in devices.Where(d => d.DeviceId is not null).GroupBy(d => (d.GroupId, d.DeviceId)))
            Add(candidates, $"{g.Key.DeviceId}-per-node", new SparkplugSource { GroupId = g.Key.GroupId, EdgeNodeId = placeholder, DeviceId = g.Key.DeviceId },
                g.ToDictionary(d => d.EdgeNodeId, StringComparer.Ordinal), minStations);

        foreach (var g in devices.Where(d => d.DeviceId is null).GroupBy(d => d.GroupId))
            Add(candidates, $"{g.Key}-nodes", new SparkplugSource { GroupId = g.Key, EdgeNodeId = placeholder },
                g.ToDictionary(d => d.EdgeNodeId, StringComparer.Ordinal), minStations);

        // Best first; a proposal must read at least minStations metrics that no better one reads.
        var accepted = new List<TemplateSuggestion>();
        var covered = new HashSet<string>(StringComparer.Ordinal);
        foreach (var c in candidates
                     .OrderByDescending(c => c.Suggestion.StationValues.Count * c.Suggestion.Template.Variables.Count)
                     .ThenBy(c => c.Suggestion.Template.TemplateId, StringComparer.Ordinal))
        {
            if (c.Keys.Count(k => !covered.Contains(k)) < minStations)
                continue;
            covered.UnionWith(c.Keys);
            accepted.Add(c.Suggestion);
            if (accepted.Count == maxSuggestions)
                break;
        }
        return accepted;
    }

    private static void Add(List<Candidate> candidates, string id, SparkplugSource source, Dictionary<string, SparkplugDeviceInfo> stations, int minStations)
    {
        if (stations.Count < minStations)
            return;
        var needed = Math.Max(minStations, (int)Math.Ceiling(stations.Count * MinVariableShare));
        var common = stations.Values
            .SelectMany(s => s.Metrics.Select(m => m.Name))
            .GroupBy(n => n, StringComparer.Ordinal)
            .Where(g => g.Count() >= needed)
            .Select(g => g.Key)
            .Order(StringComparer.Ordinal)
            .ToList();
        if (common.Count == 0)
            return;

        var members = stations.Where(s => s.Value.Metrics.Any(m => common.Contains(m.Name))).OrderBy(s => s.Key, StringComparer.Ordinal).ToList();
        if (members.Count < minStations)
            return;

        var variables = common.Select(name =>
        {
            var metric = members.Select(m => m.Value.Metrics.FirstOrDefault(x => x.Name == name)).First(x => x is not null)!;
            return new VariableDefinition { Name = name, Metric = name, DataType = metric.SuggestedDataType };
        }).ToList();

        var keys = new HashSet<string>(StringComparer.Ordinal);
        var incomplete = new List<string>();
        foreach (var (value, info) in members)
        {
            var names = info.Metrics.Select(m => m.Name).ToHashSet(StringComparer.Ordinal);
            foreach (var name in common.Where(names.Contains))
                keys.Add(SparkplugTopic.Key(info.GroupId, info.EdgeNodeId, info.DeviceId) + "#" + name);
            if (!common.All(names.Contains))
                incomplete.Add(value);
        }

        var template = new TemplateDefinition
        {
            TemplateId = Sanitize(id),
            Description = $"Proposed by the explorer from {members.Count} Sparkplug B {(source.DeviceId is null ? "edge nodes" : "devices")}",
            Sparkplug = source,
            Variables = variables,
            Stations = members.Select(m => m.Key).ToList()
        };
        candidates.Add(new Candidate(new TemplateSuggestion(template, template.Stations, keys.Count, incomplete), keys));
    }

    private static string Sanitize(string id) =>
        new(id.Select(c => char.IsLetterOrDigit(c) || c is '-' or '_' ? c : '_').ToArray());
}
