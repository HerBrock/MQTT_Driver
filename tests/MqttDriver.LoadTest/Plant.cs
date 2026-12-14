using System.Buffers.Binary;
using System.Text;
using MqttDriver.Configuration;

namespace MqttDriver.LoadTest;

/// <summary>A simulated plant: its stations for the driver, and the messages it publishes.</summary>
internal abstract class Plant(int stations, int variables)
{
    public int Stations { get; } = stations;
    public int Variables { get; } = variables;

    /// <summary>How many variables one message updates.</summary>
    public abstract int VariablesPerMessage { get; }

    /// <summary>Messages it takes to update every variable once.</summary>
    public int MessagesPerRound => Stations * Variables / VariablesPerMessage;

    public abstract IEnumerable<StationDefinition> Definitions();

    /// <summary>Messages to send once before measuring (Sparkplug BIRTHs).</summary>
    public virtual IEnumerable<(string Topic, byte[] Payload)> Startup(long ticks) => [];

    /// <summary>The n-th message of the plant's publishing cycle, with every value set to <paramref name="ticks"/>.</summary>
    public abstract (string Topic, byte[] Payload) Message(long n, long ticks);

    public static Plant Create(string scenario, int stations, int variables) => scenario switch
    {
        "topics" => new TopicPerVariablePlant(stations, variables),
        "json" => new JsonPlant(stations, variables),
        _ => new SparkplugPlant(stations, variables)
    };
}

/// <summary>One topic per variable, plain-text number: load/st001/v000.</summary>
internal sealed class TopicPerVariablePlant(int stations, int variables) : Plant(stations, variables)
{
    public override int VariablesPerMessage => 1;

    public override IEnumerable<StationDefinition> Definitions() =>
        Enumerable.Range(0, Stations).Select(s => new StationDefinition
        {
            StationId = $"ST{s:D3}",
            Variables = Enumerable.Range(0, Variables).Select(v => new VariableDefinition
            {
                Name = $"V{v:D3}", Topic = $"load/st{s:D3}/v{v:D3}", DataType = VariableDataType.Int64
            }).ToList()
        });

    public override (string, byte[]) Message(long n, long ticks)
    {
        var s = (int)(n / Variables % Stations);
        var v = (int)(n % Variables);
        return ($"load/st{s:D3}/v{v:D3}", Encoding.ASCII.GetBytes(ticks.ToString(System.Globalization.CultureInfo.InvariantCulture)));
    }
}

/// <summary>JSON objects with 20 fields per topic: load/st001/g00 = {"v000": ..., ..., "v019": ...}.</summary>
internal sealed class JsonPlant(int stations, int variables) : Plant(stations, variables)
{
    private const int FieldsPerTopic = 20;
    private int Groups => Variables / FieldsPerTopic;

    public override int VariablesPerMessage => FieldsPerTopic;

    public override IEnumerable<StationDefinition> Definitions() =>
        Enumerable.Range(0, Stations).Select(s => new StationDefinition
        {
            StationId = $"ST{s:D3}",
            Variables = Enumerable.Range(0, Variables).Select(v => new VariableDefinition
            {
                Name = $"V{v:D3}", Topic = $"load/st{s:D3}/g{v / FieldsPerTopic:D2}", JsonPath = $"$.v{v:D3}", DataType = VariableDataType.Int64
            }).ToList()
        });

    public override (string, byte[]) Message(long n, long ticks)
    {
        var s = (int)(n / Groups % Stations);
        var g = (int)(n % Groups);
        var json = new StringBuilder("{");
        for (var f = 0; f < FieldsPerTopic; f++)
            json.Append(f == 0 ? "" : ",").Append($"\"v{g * FieldsPerTopic + f:D3}\":{ticks}");
        return ($"load/st{s:D3}/g{g:D2}", Encoding.ASCII.GetBytes(json.Append('}').ToString()));
    }
}

/// <summary>
/// Sparkplug B: 50 devices per edge node, 200 metrics per device, each DDATA carrying 20 metrics by alias,
/// as real edge nodes send them after the BIRTH.
/// </summary>
internal sealed class SparkplugPlant(int stations, int variables) : Plant(stations, variables)
{
    private const int DevicesPerNode = 50;
    private const int MetricsPerMessage = 20;
    private int Groups => Variables / MetricsPerMessage;
    private readonly int[] _seq = new int[stations / DevicesPerNode + 1];

    public override int VariablesPerMessage => MetricsPerMessage;

    private static string Node(int s) => $"line{s / DevicesPerNode}";

    public override IEnumerable<StationDefinition> Definitions() =>
        Enumerable.Range(0, Stations).Select(s => new StationDefinition
        {
            StationId = $"ST{s:D3}",
            Sparkplug = new SparkplugSource { GroupId = "load", EdgeNodeId = Node(s), DeviceId = $"st{s:D3}" },
            Variables = Enumerable.Range(0, Variables).Select(v => new VariableDefinition
            {
                Name = $"V{v:D3}", Metric = $"Area/Metric{v:D3}", DataType = VariableDataType.Int64
            }).ToList()
        });

    public override IEnumerable<(string, byte[])> Startup(long ticks)
    {
        for (var node = 0; node * DevicesPerNode < Stations; node++)
            yield return ($"spBv1.0/load/NBIRTH/line{node}", Payload(NextSeq(node), [Metric("bdSeq", null, 4, (ulong)0)]));
        for (var s = 0; s < Stations; s++)
        {
            var metrics = Enumerable.Range(0, Variables).Select(v => Metric($"Area/Metric{v:D3}", (ulong)v, 4, (ulong)ticks)).ToArray();
            yield return ($"spBv1.0/load/DBIRTH/{Node(s)}/st{s:D3}", Payload(NextSeq(s / DevicesPerNode), metrics));
        }
    }

    public override (string, byte[]) Message(long n, long ticks)
    {
        var s = (int)(n / Groups % Stations);
        var g = (int)(n % Groups);
        var metrics = Enumerable.Range(g * MetricsPerMessage, MetricsPerMessage).Select(v => Metric(null, (ulong)v, 4, (ulong)ticks)).ToArray();
        return ($"spBv1.0/load/DDATA/{Node(s)}/st{s:D3}", Payload(NextSeq(s / DevicesPerNode), metrics));
    }

    // Only the publishing thread calls this.
    private ulong NextSeq(int node)
    {
        var seq = _seq[node];
        _seq[node] = (seq + 1) % 256;
        return (ulong)seq;
    }

    private static byte[] Payload(ulong seq, byte[][] metrics)
    {
        var w = new Writer();
        w.Varint(1, (ulong)DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        foreach (var m in metrics) w.Bytes(2, m);
        w.Varint(3, seq);
        return w.ToArray();
    }

    private static byte[] Metric(string? name, ulong? alias, ulong datatype, ulong value)
    {
        var w = new Writer();
        if (name is not null) w.Bytes(1, Encoding.UTF8.GetBytes(name));
        if (alias is { } a) w.Varint(2, a);
        w.Varint(4, datatype); // 4 = Int64
        w.Varint(11, value);   // long_value
        return w.ToArray();
    }

    /// <summary>Protocol Buffers writer for the fields used here.</summary>
    private sealed class Writer
    {
        private readonly MemoryStream _out = new();
        public void Varint(int field, ulong value) { Raw((ulong)field << 3); Raw(value); }
        public void Bytes(int field, byte[] value) { Raw((ulong)field << 3 | 2); Raw((ulong)value.Length); _out.Write(value); }
        public byte[] ToArray() => _out.ToArray();
        private void Raw(ulong v) { while (v >= 0x80) { _out.WriteByte((byte)(v | 0x80)); v >>= 7; } _out.WriteByte((byte)v); }
    }
}
