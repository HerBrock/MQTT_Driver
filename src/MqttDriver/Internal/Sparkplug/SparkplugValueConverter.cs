using System.Globalization;
using System.Text;
using System.Text.Json;
using MqttDriver.Configuration;

namespace MqttDriver.Internal.Sparkplug;

/// <summary>Converts the value of a Sparkplug metric to the data type the station asks for.</summary>
internal static class SparkplugValueConverter
{
    public static DecodedValue Convert(SparkplugMetric metric, VariableDataType type, DateTime? timestamp)
    {
        if (metric.IsNull || metric.Value is null)
            return DecodedValue.Bad(VariableStatus.BadNullValue, "The metric is null.");

        var value = metric.Value;
        var decoded = type switch
        {
            VariableDataType.Json => DecodedValue.Good(ToJson(value), null),
            VariableDataType.String => DecodedValue.Good(ToText(value), null),
            _ => value switch
            {
                long l => FromInteger(l, type),
                ulong u => u <= long.MaxValue ? FromInteger((long)u, type) : FromDouble(u, type, u.ToString(CultureInfo.InvariantCulture)),
                float f => FromDouble(f, type, f.ToString("R", CultureInfo.InvariantCulture)),
                double d => FromDouble(d, type, d.ToString("R", CultureInfo.InvariantCulture)),
                bool b => type == VariableDataType.Boolean ? DecodedValue.Good(b, null) : Mismatch(b ? "true" : "false", metric.DataType, type),
                DateTime dt => type == VariableDataType.DateTime ? DecodedValue.Good(dt, null) : Mismatch(dt.ToString("O"), metric.DataType, type),
                // Text metrics follow the same rules as a text payload (numbers with a dot, true/false/1/0, ISO dates).
                string s => PayloadDecoder.FromText(s.Trim(), type),
                _ => Mismatch(ToJson(value), metric.DataType, type)
            }
        };
        return decoded.IsGood ? decoded with { SourceTimestamp = timestamp } : decoded;
    }

    private static DecodedValue FromInteger(long value, VariableDataType type) => type switch
    {
        VariableDataType.Int64 => DecodedValue.Good(value, null),
        VariableDataType.Int32 when value is >= int.MinValue and <= int.MaxValue => DecodedValue.Good((int)value, null),
        VariableDataType.Double => DecodedValue.Good((double)value, null),
        VariableDataType.Boolean when value is 0 or 1 => DecodedValue.Good(value == 1, null),
        VariableDataType.DateTime => PayloadDecoder.FromText(value.ToString(CultureInfo.InvariantCulture), type),
        _ => DecodedValue.Bad(VariableStatus.BadTypeMismatch, $"'{value}' cannot be converted to {type}.")
    };

    private static DecodedValue FromDouble(double value, VariableDataType type, string text) => type switch
    {
        VariableDataType.Double => DecodedValue.Good(value, null),
        // Whole numbers only: 2.5 is not silently rounded into an integer.
        VariableDataType.Int32 when value == Math.Floor(value) && value is >= int.MinValue and <= int.MaxValue => DecodedValue.Good((int)value, null),
        VariableDataType.Int64 when value == Math.Floor(value) && value is >= long.MinValue and < 9.2233720368547758E+18 => DecodedValue.Good((long)value, null),
        _ => DecodedValue.Bad(VariableStatus.BadTypeMismatch, $"'{text}' cannot be converted to {type}.")
    };

    private static DecodedValue Mismatch(string text, SparkplugDataType from, VariableDataType type)
    {
        if (text.Length > 80)
            text = text[..80] + "...";
        return DecodedValue.Bad(VariableStatus.BadTypeMismatch, $"'{text}' ({from}) cannot be converted to {type}.");
    }

    /// <summary>The value as text: numbers with a dot, dates in ISO 8601, bytes in Base64, the rest as JSON.</summary>
    internal static string ToText(object value) => value switch
    {
        string s => s,
        bool b => b ? "true" : "false",
        DateTime dt => dt.ToString("yyyy-MM-ddTHH:mm:ss.fffZ", CultureInfo.InvariantCulture),
        byte[] bytes => System.Convert.ToBase64String(bytes),
        float f => f.ToString("R", CultureInfo.InvariantCulture),
        double d => d.ToString("R", CultureInfo.InvariantCulture),
        IFormattable n when value is long or ulong => n.ToString(null, CultureInfo.InvariantCulture),
        _ => ToJson(value)
    };

    /// <summary>The value as JSON text. Data sets become arrays of row objects; templates, objects of their metrics.</summary>
    internal static string ToJson(object? value)
    {
        using var stream = new MemoryStream();
        using (var writer = new Utf8JsonWriter(stream))
            Write(writer, value);
        return Encoding.UTF8.GetString(stream.ToArray());
    }

    private static void Write(Utf8JsonWriter w, object? value)
    {
        switch (value)
        {
            case null: w.WriteNullValue(); break;
            case string s: w.WriteStringValue(s); break;
            case bool b: w.WriteBooleanValue(b); break;
            case long l: w.WriteNumberValue(l); break;
            case ulong u: w.WriteNumberValue(u); break;
            case float f when float.IsFinite(f): w.WriteNumberValue(f); break;
            case double d when double.IsFinite(d): w.WriteNumberValue(d); break;
            case float or double: w.WriteStringValue(ToText(value)); break; // NaN and infinity have no JSON number
            case DateTime dt: w.WriteStringValue(ToText(dt)); break;
            case byte[] bytes: w.WriteBase64StringValue(bytes); break;
            case SparkplugDataSet set:
                w.WriteStartArray();
                foreach (var row in set.Rows)
                {
                    w.WriteStartObject();
                    for (var i = 0; i < row.Count; i++)
                    {
                        w.WritePropertyName(i < set.Columns.Count ? set.Columns[i] : $"column{i}");
                        Write(w, row[i]);
                    }
                    w.WriteEndObject();
                }
                w.WriteEndArray();
                break;
            case SparkplugTemplate template:
                w.WriteStartObject();
                foreach (var m in template.Metrics)
                {
                    w.WritePropertyName(m.Name ?? $"alias{m.Alias}");
                    Write(w, m.IsNull ? null : m.Value);
                }
                w.WriteEndObject();
                break;
            case System.Collections.IEnumerable items:
                w.WriteStartArray();
                foreach (var item in items)
                    Write(w, item);
                w.WriteEndArray();
                break;
            default: w.WriteStringValue(value.ToString()); break;
        }
    }
}
