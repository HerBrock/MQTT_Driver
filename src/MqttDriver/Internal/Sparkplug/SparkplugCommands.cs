namespace MqttDriver.Internal.Sparkplug;

/// <summary>The only Sparkplug B message the driver can publish: a Rebirth request to an edge node.</summary>
internal static class SparkplugCommands
{
    public const string RebirthMetric = "Node Control/Rebirth";

    public static string RebirthTopic(string groupId, string edgeNodeId) => $"{SparkplugTopic.Namespace}/{groupId}/NCMD/{edgeNodeId}";

    /// <summary>
    /// The NCMD payload: timestamp, and one metric <c>Node Control/Rebirth</c> of type Boolean with value true.
    /// Written field by field in the Protocol Buffers format, with the field numbers of the Sparkplug specification.
    /// </summary>
    public static byte[] RebirthPayload(DateTime nowUtc)
    {
        var timestamp = (ulong)(nowUtc - DateTime.UnixEpoch).TotalMilliseconds;
        var metric = new List<byte>();
        WriteBytes(metric, 1, System.Text.Encoding.UTF8.GetBytes(RebirthMetric)); // name
        WriteVarint(metric, 3, timestamp);                                          // timestamp
        WriteVarint(metric, 4, (ulong)SparkplugDataType.Boolean);                   // datatype
        WriteVarint(metric, 14, 1);                                                 // boolean_value = true

        var payload = new List<byte>();
        WriteVarint(payload, 1, timestamp);
        WriteBytes(payload, 2, [.. metric]);
        return [.. payload];
    }

    private static void WriteVarint(List<byte> to, int field, ulong value)
    {
        Raw(to, (ulong)field << 3);
        Raw(to, value);
    }

    private static void WriteBytes(List<byte> to, int field, byte[] value)
    {
        Raw(to, (ulong)field << 3 | 2);
        Raw(to, (ulong)value.Length);
        to.AddRange(value);
    }

    private static void Raw(List<byte> to, ulong value)
    {
        while (value >= 0x80)
        {
            to.Add((byte)(value | 0x80));
            value >>= 7;
        }
        to.Add((byte)value);
    }
}
