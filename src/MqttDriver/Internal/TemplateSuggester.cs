using System.Text;
using MqttDriver.Configuration;

namespace MqttDriver.Internal;

/// <summary>
/// Looks in a browsed topic tree for groups of stations with the same variables, and proposes a template for each.
/// </summary>
/// <remarks>
/// For every topic level, topics are grouped by what comes before that level (the prefix). The values found at
/// that level are candidate stations, and what comes after (the suffix) is a candidate variable. A group is
/// proposed when at least <c>minStations</c> stations share some suffix: those suffixes become the template's
/// variables, with <c>{station}</c> at that level. Example: plant/st01/temp, plant/st02/temp, plant/st01/run and
/// plant/st02/run give a template plant/{station}/temp + plant/{station}/run with stations st01 and st02.
/// It only reads the tree already received, so it costs no traffic.
/// </remarks>
internal static class TemplateSuggester
{
    // A suffix becomes a variable if at least this share of the group's stations has it.
    private const double MinVariableShare = 0.5;

    // JSON fields with these names, holding a date or a number, are taken as the time of the other values.
    private static readonly string[] TimestampNames = ["ts", "timestamp", "time", "datetime", "date"];

    private sealed record Leaf(string[] Levels, TopicNode Node);

    public static IReadOnlyList<TemplateSuggestion> Suggest(TopicNode root, int minStations, int maxSuggestions)
    {
        var leaves = new List<Leaf>();
        Collect(root, leaves);

        var suggestions = new List<(TemplateSuggestion Suggestion, int Level, HashSet<string> Topics)>();
        var maxLevels = leaves.Count == 0 ? 0 : leaves.Max(l => l.Levels.Length);
        for (var level = 0; level < maxLevels; level++)
        {
            var groups = leaves
                .Where(l => l.Levels.Length > level)
                .GroupBy(l => string.Join('/', l.Levels, 0, level), StringComparer.Ordinal);
            foreach (var group in groups)
            {
                var found = TryGroup(group.Key, level, group.ToList(), minStations);
                if (found is not null)
                    suggestions.Add((found.Value.Suggestion, level, found.Value.Topics));
            }
        }

        // Best first. A group must add at least minStations topics that no better group reads; otherwise it is
        // noise and is dropped. For example, under plant/st01 the "stations" temp and run, which are really
        // the variables of the plant/{station} template.
        var accepted = new List<TemplateSuggestion>();
        var covered = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (suggestion, _, topics) in suggestions
                     .OrderByDescending(s => s.Suggestion.StationValues.Count * s.Suggestion.Template.Variables.Count)
                     .ThenBy(s => s.Level)
                     .ThenBy(s => s.Suggestion.Template.TemplateId, StringComparer.Ordinal))
        {
            if (topics.Count(t => !covered.Contains(t)) < minStations)
                continue;
            covered.UnionWith(topics);
            accepted.Add(suggestion);
            if (accepted.Count == maxSuggestions)
                break;
        }
        return accepted;
    }

    private static void Collect(TopicNode node, List<Leaf> leaves)
    {
        // Binary payloads (Sparkplug B and others) cannot be read as variables yet.
        if (node.HasMessages && node.Kind is not (PayloadKind.Binary or PayloadKind.Sparkplug) && node.Topic.Length > 0)
            leaves.Add(new Leaf(node.Topic.Split('/'), node));
        foreach (var child in node.Children)
            Collect(child, leaves);
    }

    private static (TemplateSuggestion Suggestion, HashSet<string> Topics)? TryGroup(string prefix, int level, List<Leaf> leaves, int minStations)
    {
        // station value -> suffix -> node
        var stations = new SortedDictionary<string, Dictionary<string, TopicNode>>(StringComparer.Ordinal);
        foreach (var leaf in leaves)
        {
            var value = leaf.Levels[level];
            if (value.Length == 0)
                continue;
            var suffix = string.Join('/', leaf.Levels, level + 1, leaf.Levels.Length - level - 1);
            if (!stations.TryGetValue(value, out var suffixes))
                stations[value] = suffixes = new Dictionary<string, TopicNode>(StringComparer.Ordinal);
            suffixes[suffix] = leaf.Node;
        }
        if (stations.Count < minStations)
            return null;

        var needed = Math.Max(minStations, (int)Math.Ceiling(stations.Count * MinVariableShare));
        var common = stations.Values
            .SelectMany(s => s.Keys)
            .GroupBy(s => s, StringComparer.Ordinal)
            .Where(g => g.Count() >= needed)
            .Select(g => g.Key)
            .Order(StringComparer.Ordinal)
            .ToList();
        if (common.Count == 0)
            return null;

        // When the "station" is the last level (one value per station, such as sensors/T1, sensors/T2), all of
        // them must carry the same kind of value. Otherwise they are the different variables of one station
        // (plant/st01/temperature, plant/st01/running), not stations.
        if (common.Contains("") && stations.Values.Where(s => s.ContainsKey("")).Select(s => s[""].Kind).Distinct().Count() > 1)
            common.Remove("");
        if (common.Count == 0)
            return null;

        // Stations that have at least one of the common variables are the template's stations.
        var members = stations.Where(s => common.Any(s.Value.ContainsKey)).ToList();
        if (members.Count < minStations)
            return null;

        var variables = new List<VariableDefinition>();
        foreach (var suffix in common)
        {
            // Describe the variable from the first station that has it.
            var node = members.First(m => m.Value.ContainsKey(suffix)).Value[suffix];
            var topic = string.Join('/', new[] { prefix, TemplateDefinition.Placeholder, suffix }.Where(p => p.Length > 0));
            variables.AddRange(VariablesOf(topic, suffix, node));
        }
        if (variables.Count == 0)
            return null;
        MakeNamesUnique(variables);

        var template = new TemplateDefinition
        {
            TemplateId = TemplateIdFor(prefix),
            Description = $"Proposed by the explorer: {members.Count} stations under {(prefix.Length == 0 ? "the broker root" : prefix)}",
            Variables = variables,
            Stations = members.Select(m => m.Key).ToList()
        };

        // Only propose what the driver would accept as is.
        try
        {
            ConfigLoader.Validate(template);
        }
        catch (DriverConfigException)
        {
            return null;
        }

        var topics = members
            .SelectMany(m => m.Value.Where(v => common.Contains(v.Key)).Select(v => v.Value.Topic))
            .ToHashSet(StringComparer.Ordinal);
        var incomplete = members.Where(m => !common.All(m.Value.ContainsKey)).Select(m => m.Key).ToList();
        return (new TemplateSuggestion(template, template.Stations, topics.Count, incomplete), topics);
    }

    /// <summary>One variable for a plain payload; one per value for JSON, with the timestamp field as the time.</summary>
    private static IEnumerable<VariableDefinition> VariablesOf(string topic, string suffix, TopicNode node)
    {
        var baseName = suffix.Length == 0 ? "value" : suffix.Replace('/', '.');

        if (node.Kind is PayloadKind.JsonObject or PayloadKind.JsonArray && node.JsonPaths.Count > 0)
        {
            var timestamp = node.JsonPaths.FirstOrDefault(p =>
                TimestampNames.Contains(LastName(p), StringComparer.OrdinalIgnoreCase)
                && node.JsonPathTypes.GetValueOrDefault(p) is VariableDataType.DateTime or VariableDataType.Double);

            foreach (var path in node.JsonPaths)
            {
                if (path == timestamp)
                    continue;
                yield return new VariableDefinition
                {
                    Name = $"{baseName}.{PathName(path)}",
                    Topic = topic,
                    DataType = node.JsonPathTypes.GetValueOrDefault(path, VariableDataType.String),
                    JsonPath = path,
                    TimestampPath = timestamp
                };
            }
            yield break;
        }

        yield return new VariableDefinition
        {
            Name = baseName,
            Topic = topic,
            DataType = node.Kind switch
            {
                PayloadKind.Number => IsInteger(node.SamplePayload) ? VariableDataType.Int64 : VariableDataType.Double,
                PayloadKind.Boolean => VariableDataType.Boolean,
                PayloadKind.JsonObject or PayloadKind.JsonArray => VariableDataType.Json,
                _ => VariableDataType.String
            }
        };
    }

    private static bool IsInteger(string? text) =>
        long.TryParse(text?.Trim(), System.Globalization.NumberStyles.AllowLeadingSign, System.Globalization.CultureInfo.InvariantCulture, out _);

    // $.motor.rpm -> motor.rpm ; $['flow rate'] -> flow rate ; $.values[2] -> values[2]
    private static string PathName(string path)
    {
        var name = path.StartsWith("$.", StringComparison.Ordinal) ? path[2..] : path.TrimStart('$');
        return name.Replace("['", ".").Replace("']", "").Replace("[\"", ".").Replace("\"]", "").TrimStart('.');
    }

    private static string LastName(string path)
    {
        var name = PathName(path);
        var dot = name.LastIndexOf('.');
        return dot >= 0 ? name[(dot + 1)..] : name;
    }

    private static void MakeNamesUnique(List<VariableDefinition> variables)
    {
        // Names are compared ignoring case, as station validation does.
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var v in variables)
        {
            var name = v.Name;
            for (var n = 2; !seen.Add(name); n++)
                name = $"{v.Name}_{n}";
            v.Name = name;
        }
    }

    // plant/area1 -> "plant_area1"; the whole broker -> "station".
    private static string TemplateIdFor(string prefix)
    {
        if (prefix.Length == 0)
            return "station";
        var id = new StringBuilder();
        foreach (var c in prefix)
            id.Append(char.IsLetterOrDigit(c) || c is '-' or '_' ? c : '_');
        return id.ToString();
    }
}
