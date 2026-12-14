using System.Buffers;
using System.Globalization;
using System.Text;
using System.Text.Json;
using MqttDriver.Configuration;

namespace MqttDriver.Internal;

/// <summary>The result of decoding one variable from one payload.</summary>
internal readonly record struct DecodedValue(object? Value, DateTime? SourceTimestamp, string Status, string? Error)
{
    public bool IsGood => Status == VariableStatus.Good;

    public static DecodedValue Good(object value, DateTime? sourceTimestamp) =>
        new(value, sourceTimestamp, VariableStatus.Good, null);

    public static DecodedValue Bad(string status, string error) =>
        new(null, null, status, error);
}

/// <summary>
/// Turns a payload into the value of a variable: takes the right part (whole text or a JSON path)
/// and converts it to the requested data type. Numbers always use invariant culture (dot as decimal separator).
/// </summary>
internal static class PayloadDecoder
{
    private const int MaxErrorTextLength = 80;

    /// <summary>The payload as text (UTF-8), parsed as JSON only if some variable needs it.</summary>
    internal sealed class Payload : IDisposable
    {
        private readonly string _text;
        private JsonDocument? _json;
        private bool _jsonTried;
        private string? _jsonError;

        public Payload(ReadOnlySequence<byte> bytes) => _text = Encoding.UTF8.GetString(bytes);

        public Payload(string text) => _text = text;

        public string Text => _text;

        public bool TryGetJson(out JsonElement root, out string? error)
        {
            if (!_jsonTried)
            {
                _jsonTried = true;
                try
                {
                    _json = JsonDocument.Parse(_text);
                }
                catch (JsonException ex)
                {
                    _jsonError = ex.Message;
                }
            }

            root = _json?.RootElement ?? default;
            error = _jsonError;
            return _json is not null;
        }

        public void Dispose() => _json?.Dispose();
    }

    public static DecodedValue Decode(Payload payload, VariableDataType type, JsonPath? valuePath, JsonPath? timestampPath)
    {
        DecodedValue result;
        if (valuePath is null)
        {
            result = type == VariableDataType.Json
                ? DecodeWholeJson(payload)
                : FromText(payload.Text.Trim(), type);
        }
        else
        {
            if (!payload.TryGetJson(out var root, out var jsonError))
                return DecodedValue.Bad(VariableStatus.BadInvalidJson, $"The payload is not valid JSON: {jsonError}");
            if (!valuePath.TryEvaluate(root, out var element))
                return DecodedValue.Bad(VariableStatus.BadPathNotFound, $"'{valuePath}' was not found in the payload.");
            result = FromJson(element, type);
        }

        if (!result.IsGood || timestampPath is null)
            return result;

        // A missing or unreadable timestamp does not spoil the value: it just has no source time.
        DateTime? sourceTime = null;
        if (payload.TryGetJson(out var tsRoot, out _) && timestampPath.TryEvaluate(tsRoot, out var tsElement))
        {
            var ts = FromJson(tsElement, VariableDataType.DateTime);
            if (ts.IsGood)
                sourceTime = (DateTime)ts.Value!;
        }
        return result with { SourceTimestamp = sourceTime };
    }

    private static DecodedValue DecodeWholeJson(Payload payload) =>
        payload.TryGetJson(out var root, out var error)
            ? DecodedValue.Good(root.GetRawText(), null)
            : DecodedValue.Bad(VariableStatus.BadInvalidJson, $"The payload is not valid JSON: {error}");

    /// <summary>Converts a JSON element to the requested type.</summary>
    internal static DecodedValue FromJson(JsonElement e, VariableDataType type)
    {
        if (type == VariableDataType.Json)
            return DecodedValue.Good(e.GetRawText(), null);

        switch (e.ValueKind)
        {
            case JsonValueKind.Null:
                return DecodedValue.Bad(VariableStatus.BadNullValue, "The value is null.");

            case JsonValueKind.String:
                return FromText(e.GetString()!.Trim(), type);

            case JsonValueKind.True or JsonValueKind.False:
                var b = e.GetBoolean();
                return type switch
                {
                    VariableDataType.Boolean => DecodedValue.Good(b, null),
                    VariableDataType.String => DecodedValue.Good(b ? "true" : "false", null),
                    _ => Mismatch(e.GetRawText(), type)
                };

            case JsonValueKind.Number:
                return type switch
                {
                    VariableDataType.Int32 when e.TryGetInt32(out var i) => DecodedValue.Good(i, null),
                    VariableDataType.Int64 when e.TryGetInt64(out var l) => DecodedValue.Good(l, null),
                    VariableDataType.Double when e.TryGetDouble(out var d) => DecodedValue.Good(d, null),
                    VariableDataType.String => DecodedValue.Good(e.GetRawText(), null),
                    VariableDataType.DateTime when e.TryGetDouble(out var unix) => FromUnixTime(unix),
                    // 0 and 1 are common for booleans in industrial payloads.
                    VariableDataType.Boolean when e.TryGetInt32(out var n) && n is 0 or 1 => DecodedValue.Good(n == 1, null),
                    _ => Mismatch(e.GetRawText(), type)
                };

            default: // object or array
                return Mismatch(e.GetRawText(), type);
        }
    }

    /// <summary>Converts text (a whole payload, or a JSON string) to the requested type.</summary>
    internal static DecodedValue FromText(string text, VariableDataType type)
    {
        var inv = CultureInfo.InvariantCulture;
        switch (type)
        {
            case VariableDataType.String:
                return DecodedValue.Good(text, null);

            case VariableDataType.Boolean:
                if (bool.TryParse(text, out var b)) return DecodedValue.Good(b, null);
                if (text == "1") return DecodedValue.Good(true, null);
                if (text == "0") return DecodedValue.Good(false, null);
                break;

            case VariableDataType.Int32:
                if (int.TryParse(text, NumberStyles.Integer, inv, out var i)) return DecodedValue.Good(i, null);
                break;

            case VariableDataType.Int64:
                if (long.TryParse(text, NumberStyles.Integer, inv, out var l)) return DecodedValue.Good(l, null);
                break;

            case VariableDataType.Double:
                if (double.TryParse(text, NumberStyles.Float, inv, out var d)) return DecodedValue.Good(d, null);
                break;

            case VariableDataType.DateTime:
                if (DateTime.TryParse(text, inv, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var dt))
                    return DecodedValue.Good(DateTime.SpecifyKind(dt, DateTimeKind.Utc), null);
                if (double.TryParse(text, NumberStyles.Float, inv, out var unix))
                    return FromUnixTime(unix);
                break;

            case VariableDataType.Json:
                try
                {
                    using var doc = JsonDocument.Parse(text);
                    return DecodedValue.Good(doc.RootElement.GetRawText(), null);
                }
                catch (JsonException ex)
                {
                    return DecodedValue.Bad(VariableStatus.BadInvalidJson, $"Not valid JSON: {ex.Message}");
                }
        }

        return Mismatch(text, type);
    }

    /// <summary>
    /// Unix time in seconds or milliseconds. Values above 10^11 are taken as milliseconds
    /// (10^11 seconds is the year 5138, while 10^11 milliseconds is March 1973).
    /// </summary>
    private static DecodedValue FromUnixTime(double value)
    {
        var ms = Math.Abs(value) > 1e11 ? value : value * 1000;
        if (double.IsNaN(ms) || ms < -62_135_596_800_000 || ms > 253_402_300_799_000)
            return Mismatch(value.ToString(CultureInfo.InvariantCulture), VariableDataType.DateTime);
        return DecodedValue.Good(DateTime.UnixEpoch.AddMilliseconds(ms), null);
    }

    private static DecodedValue Mismatch(string text, VariableDataType type)
    {
        var shown = text.Length > MaxErrorTextLength ? text[..MaxErrorTextLength] + "..." : text;
        return DecodedValue.Bad(VariableStatus.BadTypeMismatch, $"'{shown}' cannot be converted to {type}.");
    }
}
