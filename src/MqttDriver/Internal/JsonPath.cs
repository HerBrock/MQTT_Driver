using System.Text;
using System.Text.Json;

namespace MqttDriver.Internal;

/// <summary>
/// A small subset of JSONPath, enough to point at one value inside a payload:
/// <c>$</c> (the whole document), <c>.name</c>, <c>['name with spaces']</c> and <c>[0]</c> (array index).
/// For example <c>$.motor.rpm</c>, <c>$.values[2]</c>, <c>$['flow rate']</c>.
/// Filters, wildcards and slices are not supported on purpose: a variable is always one value.
/// </summary>
internal sealed class JsonPath
{
    private readonly IReadOnlyList<Segment> _segments;

    private JsonPath(string text, IReadOnlyList<Segment> segments)
    {
        Text = text;
        _segments = segments;
    }

    public string Text { get; }

    /// <summary>One step of the path: a property name or an array index.</summary>
    private readonly record struct Segment(string? Property, int Index);

    /// <summary>Parses a path. Returns false with a readable error if the syntax is wrong.</summary>
    public static bool TryParse(string text, out JsonPath? path, out string? error)
    {
        path = null;
        error = null;
        var segments = new List<Segment>();
        var s = text.Trim();

        if (s.Length == 0 || s[0] != '$')
        {
            error = "must start with $ (for example $.value)";
            return false;
        }

        var i = 1;
        while (i < s.Length)
        {
            if (s[i] == '.')
            {
                var start = ++i;
                while (i < s.Length && (char.IsLetterOrDigit(s[i]) || s[i] is '_' or '-'))
                    i++;
                if (i == start)
                {
                    error = $"expected a property name after '.' at position {start}";
                    return false;
                }
                segments.Add(new Segment(s[start..i], -1));
            }
            else if (s[i] == '[')
            {
                i++;
                if (i < s.Length && s[i] is '\'' or '"')
                {
                    var quote = s[i++];
                    var name = new StringBuilder();
                    while (i < s.Length && s[i] != quote)
                        name.Append(s[i++]);
                    if (i >= s.Length)
                    {
                        error = "a quoted name is not closed";
                        return false;
                    }
                    i++; // closing quote
                    if (i >= s.Length || s[i] != ']')
                    {
                        error = $"expected ']' at position {i}";
                        return false;
                    }
                    i++;
                    segments.Add(new Segment(name.ToString(), -1));
                }
                else
                {
                    var start = i;
                    while (i < s.Length && char.IsAsciiDigit(s[i]))
                        i++;
                    if (i == start || i >= s.Length || s[i] != ']' || !int.TryParse(s[start..i], out var index))
                    {
                        error = $"expected an array index such as [0] at position {start - 1}";
                        return false;
                    }
                    i++;
                    segments.Add(new Segment(null, index));
                }
            }
            else
            {
                error = $"unexpected character '{s[i]}' at position {i}; use .name, ['name'] or [index]";
                return false;
            }
        }

        path = new JsonPath(s, segments);
        return true;
    }

    public static JsonPath Parse(string text) =>
        TryParse(text, out var path, out var error)
            ? path!
            : throw new FormatException($"Invalid JSON path '{text}': {error}.");

    /// <summary>Follows the path. Returns false if a step does not exist in this document.</summary>
    public bool TryEvaluate(JsonElement root, out JsonElement value)
    {
        value = root;
        foreach (var segment in _segments)
        {
            if (segment.Property is not null)
            {
                if (value.ValueKind != JsonValueKind.Object || !value.TryGetProperty(segment.Property, out var child))
                    return false;
                value = child;
            }
            else
            {
                if (value.ValueKind != JsonValueKind.Array || segment.Index >= value.GetArrayLength())
                    return false;
                value = value[segment.Index];
            }
        }
        return true;
    }

    public override string ToString() => Text;
}
