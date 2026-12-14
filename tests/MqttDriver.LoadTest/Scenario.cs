using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using MQTTnet;
using MQTTnet.Protocol;
using MQTTnet.Server;
using MqttDriver.Configuration;

namespace MqttDriver.LoadTest;

/// <summary>One run of the load test against one kind of plant.</summary>
internal static class Scenario
{
    private const int BatchMs = 10;
    private const int InFlight = 500;
    private static readonly TimeSpan WaitLimit = TimeSpan.FromSeconds(120);

    public static async Task<ScenarioResult> RunAsync(string scenario, LoadOptions options)
    {
        Console.WriteLine($"== {scenario} ==");
        var plant = Plant.Create(scenario, options.Stations, options.Variables);
        var result = new ScenarioResult { Scenario = scenario, Variables = plant.Stations * plant.Variables, VariablesPerMessage = plant.VariablesPerMessage };

        await using var broker = options.Broker is null ? await InProcessBroker.StartAsync() : null;
        var (host, port) = broker is not null ? ("127.0.0.1", broker.Port) : ParseBroker(options.Broker!);

        using var publisher = new MqttClientFactory().CreateMqttClient();
        await publisher.ConnectAsync(new MqttClientOptionsBuilder().WithTcpServer(host, port)
            .WithClientId("load-test-publisher").WithProtocolVersion(MQTTnet.Formatter.MqttProtocolVersion.V500).Build());

        var baseline = Memory();

        var config = new DriverConfig
        {
            ClientId = "load-test-driver",
            Broker = new BrokerOptions { Host = host, Port = port },
            Subscription = new SubscriptionOptions { StaleAfterMs = 3_600_000 }
        };
        await using var driver = MqttDriverFactory.Create(config);
        var meter = new LatencyMeter();
        driver.ValueChanged += (_, e) => meter.Record(e.Value);

        // Register and connect: this is where the driver subscribes to every topic.
        var stations = plant.Definitions().ToList();
        var sw = Stopwatch.StartNew();
        await using (var oneByOne = MqttDriverFactory.Create(config))
        {
            foreach (var station in stations)
                await oneByOne.AddStationAsync(station);
            result.RegisterOneByOneMs = sw.Elapsed.TotalMilliseconds;
        }
        sw.Restart();
        await driver.AddStationsAsync(stations);
        result.RegisterMs = sw.Elapsed.TotalMilliseconds;
        sw.Restart();
        await driver.ConnectAsync();
        result.ConnectMs = sw.Elapsed.TotalMilliseconds;
        Console.WriteLine($"  registered {stations.Count} stations in {result.RegisterMs:N0} ms (one by one: {result.RegisterOneByOneMs:N0} ms), " +
                          $"connected and subscribed in {result.ConnectMs:N0} ms");

        // Startup: BIRTHs (Sparkplug) or one full round of values, then wait until every variable is Good.
        sw.Restart();
        var ticks = Stopwatch.GetTimestamp();
        var startup = plant.Startup(ticks).ToList();
        if (startup.Count == 0)
            startup.AddRange(Enumerable.Range(0, plant.MessagesPerRound).Select(n => plant.Message(n, ticks)));
        await PublishAllAsync(publisher, startup);
        var allGood = await WaitAsync(async () => await CountGoodAsync(driver, stations) == result.Variables, WaitLimit);
        result.StartupMs = sw.Elapsed.TotalMilliseconds;
        Console.WriteLine($"  startup: {startup.Count:N0} messages, all variables Good: {allGood} after {result.StartupMs:N0} ms");
        if (!allGood)
        {
            result.Notes.Add($"only {await CountGoodAsync(driver, stations):N0} of {result.Variables:N0} variables Good after startup");
            return result;
        }

        var afterStartup = Memory();
        result.ManagedMb = (afterStartup.Managed - baseline.Managed) / 1048576.0;
        result.WorkingSetMb = afterStartup.WorkingSet / 1048576.0;

        // Steady phase: a fixed rate, in small batches, measuring the latency of every value.
        var steadyMessages = (long)options.Rate * options.Seconds;
        meter.Start(steadyMessages * plant.VariablesPerMessage);
        var n = (long)plant.MessagesPerRound; // continue the cycle after the startup round
        sw.Restart();
        var perBatch = Math.Max(1, options.Rate * BatchMs / 1000);
        for (long sent = 0; sent < steadyMessages;)
        {
            var batch = new List<(string, byte[])>(perBatch);
            var now = Stopwatch.GetTimestamp();
            for (var i = 0; i < perBatch && sent < steadyMessages; i++, sent++)
                batch.Add(plant.Message(n++, now));
            await PublishAllAsync(publisher, batch);
            var due = TimeSpan.FromSeconds((double)sent / options.Rate);
            if (due > sw.Elapsed)
                await Task.Delay(due - sw.Elapsed);
        }
        var publishTime = sw.Elapsed;
        var steadyComplete = await WaitAsync(() => Task.FromResult(meter.Count >= meter.Expected), TimeSpan.FromSeconds(30));
        result.SteadyMessagesPerSecond = steadyMessages / publishTime.TotalSeconds;
        result.SteadyExpected = meter.Expected;
        result.SteadyReceived = meter.Count;
        (result.P50Ms, result.P95Ms, result.P99Ms, result.MaxMs) = meter.Percentiles();
        Console.WriteLine($"  steady: {steadyMessages:N0} messages at {result.SteadyMessagesPerSecond:N0}/s, " +
                          $"{meter.Count:N0}/{meter.Expected:N0} updates, latency p50 {result.P50Ms:N1} p95 {result.P95Ms:N1} p99 {result.P99Ms:N1} max {result.MaxMs:N1} ms");
        if (!steadyComplete)
            result.Notes.Add($"steady phase lost {meter.Expected - meter.Count:N0} updates");

        // Burst: as fast as the publisher can, until the driver has every update.
        meter.Start((long)options.Burst * plant.VariablesPerMessage);
        sw.Restart();
        var burstTicks = Stopwatch.GetTimestamp();
        var burst = new List<(string, byte[])>(options.Burst);
        for (var i = 0; i < options.Burst; i++)
            burst.Add(plant.Message(n++, burstTicks));
        burstTicks = Stopwatch.GetTimestamp();
        sw.Restart();
        await PublishAllAsync(publisher, burst);
        var burstPublished = sw.Elapsed;
        var burstComplete = await WaitAsync(() => Task.FromResult(meter.Count >= meter.Expected), WaitLimit);
        var burstTime = sw.Elapsed;
        result.BurstMessagesPerSecond = options.Burst / burstTime.TotalSeconds;
        result.BurstUpdatesPerSecond = meter.Count / burstTime.TotalSeconds;
        Console.WriteLine($"  burst: {options.Burst:N0} messages published in {burstPublished.TotalMilliseconds:N0} ms, " +
                          $"{meter.Count:N0}/{meter.Expected:N0} updates in {burstTime.TotalMilliseconds:N0} ms " +
                          $"({result.BurstMessagesPerSecond:N0} messages/s, {result.BurstUpdatesPerSecond:N0} updates/s)");
        if (!burstComplete)
            result.Notes.Add($"burst lost {meter.Expected - meter.Count:N0} updates");

        // Reads: every station from the cache, ten times.
        sw.Restart();
        const int rounds = 10;
        for (var r = 0; r < rounds; r++)
            foreach (var station in stations)
                await driver.ReadStationAsync(station.StationId);
        result.ReadAllMs = sw.Elapsed.TotalMilliseconds / rounds;
        var good = await CountGoodAsync(driver, stations);
        result.FinalGood = good;
        Console.WriteLine($"  read of all {stations.Count} stations: {result.ReadAllMs:N1} ms; Good at the end: {good:N0}/{result.Variables:N0}");
        if (good != result.Variables)
            result.Notes.Add($"{result.Variables - good:N0} variables not Good at the end");
        if (result.P99Ms > 1000)
            result.Notes.Add("p99 latency over 1 s");

        var end = Memory();
        result.WorkingSetMb = Math.Max(result.WorkingSetMb, end.WorkingSet / 1048576.0);
        Console.WriteLine($"  memory: managed +{result.ManagedMb:N1} MB after startup (driver + cache), working set {result.WorkingSetMb:N0} MB (whole process)");

        result.Passed = result.Notes.Count == 0;
        await driver.DisconnectAsync();
        await publisher.DisconnectAsync();
        return result;
    }

    private static async Task PublishAllAsync(IMqttClient publisher, IReadOnlyList<(string Topic, byte[] Payload)> messages)
    {
        // QoS 1 like a real device; up to InFlight messages waiting for their PUBACK at a time.
        var pending = new List<Task>(InFlight);
        foreach (var (topic, payload) in messages)
        {
            pending.Add(publisher.PublishAsync(new MqttApplicationMessageBuilder()
                .WithTopic(topic).WithPayload(payload).WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce).Build()));
            if (pending.Count == InFlight)
            {
                await Task.WhenAll(pending);
                pending.Clear();
            }
        }
        await Task.WhenAll(pending);
    }

    private static async Task<int> CountGoodAsync(IMqttDriver driver, IEnumerable<StationDefinition> stations)
    {
        var good = 0;
        foreach (var station in stations)
            good += (await driver.ReadStationAsync(station.StationId)).Values.Count(v => v.Quality == Quality.Good);
        return good;
    }

    private static async Task<bool> WaitAsync(Func<Task<bool>> condition, TimeSpan limit)
    {
        var sw = Stopwatch.StartNew();
        while (sw.Elapsed < limit)
        {
            if (await condition())
                return true;
            await Task.Delay(50);
        }
        return await condition();
    }

    private static (long Managed, long WorkingSet) Memory()
    {
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        using var process = Process.GetCurrentProcess();
        return (GC.GetTotalMemory(true), process.WorkingSet64);
    }

    private static (string, int) ParseBroker(string value)
    {
        var colon = value.LastIndexOf(':');
        return colon < 0 ? (value, 1883) : (value[..colon], int.Parse(value[(colon + 1)..], CultureInfo.InvariantCulture));
    }
}

/// <summary>Records the latency of each value: the value is the Stopwatch timestamp of when it was published.</summary>
internal sealed class LatencyMeter
{
    private long[] _samples = [];
    private long _count;
    private volatile bool _recording;

    public long Expected { get; private set; }
    public long Count => Interlocked.Read(ref _count);

    public void Start(long expected)
    {
        _recording = false;
        Expected = expected;
        _samples = new long[expected];
        Interlocked.Exchange(ref _count, 0);
        _recording = true;
    }

    public void Record(VariableValue value)
    {
        if (!_recording || value.Value is not long published)
            return;
        var latency = Stopwatch.GetTimestamp() - published;
        var i = Interlocked.Increment(ref _count) - 1;
        if (i < _samples.Length)
            _samples[i] = latency;
    }

    public (double P50, double P95, double P99, double Max) Percentiles()
    {
        var n = (int)Math.Min(Count, _samples.Length);
        if (n == 0)
            return (double.NaN, double.NaN, double.NaN, double.NaN);
        var sorted = _samples[..n];
        Array.Sort(sorted);
        double Ms(long ticks) => ticks * 1000.0 / Stopwatch.Frequency;
        double At(double q) => Ms(sorted[Math.Min(n - 1, (int)(q * n))]);
        return (At(0.50), At(0.95), At(0.99), Ms(sorted[^1]));
    }
}

/// <summary>A broker inside the process, on a free port, with a queue big enough not to drop messages under load.</summary>
internal sealed class InProcessBroker : IAsyncDisposable
{
    private readonly MqttServer _server;
    public int Port { get; }

    private InProcessBroker(MqttServer server, int port) { _server = server; Port = port; }

    public static async Task<InProcessBroker> StartAsync()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();

        var options = new MqttServerFactory().CreateServerOptionsBuilder()
            .WithDefaultEndpoint()
            .WithDefaultEndpointBoundIPAddress(IPAddress.Loopback)
            .WithDefaultEndpointBoundIPV6Address(IPAddress.None)
            .WithDefaultEndpointPort(port)
            .WithMaxPendingMessagesPerClient(1_000_000)
            .Build();
        var server = new MqttServerFactory().CreateMqttServer(options);
        await server.StartAsync();
        return new InProcessBroker(server, port);
    }

    public async ValueTask DisposeAsync()
    {
        await _server.StopAsync();
        _server.Dispose();
    }
}

/// <summary>What one scenario measured.</summary>
internal sealed class ScenarioResult
{
    public string Scenario { get; init; } = "";
    public int Variables { get; init; }
    public int VariablesPerMessage { get; init; }
    public double RegisterOneByOneMs { get; set; }
    public double RegisterMs { get; set; }
    public double ConnectMs { get; set; }
    public double StartupMs { get; set; }
    public double SteadyMessagesPerSecond { get; set; }
    public long SteadyExpected { get; set; }
    public long SteadyReceived { get; set; }
    public double P50Ms { get; set; }
    public double P95Ms { get; set; }
    public double P99Ms { get; set; }
    public double MaxMs { get; set; }
    public double BurstMessagesPerSecond { get; set; }
    public double BurstUpdatesPerSecond { get; set; }
    public double ReadAllMs { get; set; }
    public int FinalGood { get; set; }
    public double ManagedMb { get; set; }
    public double WorkingSetMb { get; set; }
    public bool Passed { get; set; }
    public List<string> Notes { get; } = [];

    public static string MarkdownTable(IReadOnlyList<ScenarioResult> results)
    {
        string Row(string label, Func<ScenarioResult, string> value) =>
            $"| {label} | {string.Join(" | ", results.Select(value))} |";
        var c = CultureInfo.InvariantCulture;
        var lines = new List<string>
        {
            $"| | {string.Join(" | ", results.Select(r => r.Scenario))} |",
            $"|---|{string.Concat(results.Select(_ => "---:|"))}",
            Row("Variables", r => r.Variables.ToString("N0", c)),
            Row("Variables per message", r => r.VariablesPerMessage.ToString(c)),
            Row("Register all stations, AddStationsAsync (ms)", r => r.RegisterMs.ToString("N0", c)),
            Row("Register one by one, AddStationAsync (ms)", r => r.RegisterOneByOneMs.ToString("N0", c)),
            Row("Connect + subscribe (ms)", r => r.ConnectMs.ToString("N0", c)),
            Row("Startup until all Good (ms)", r => r.StartupMs.ToString("N0", c)),
            Row("Steady rate (messages/s)", r => r.SteadyMessagesPerSecond.ToString("N0", c)),
            Row("Steady updates received", r => $"{r.SteadyReceived.ToString("N0", c)} / {r.SteadyExpected.ToString("N0", c)}"),
            Row("Latency p50 (ms)", r => r.P50Ms.ToString("N1", c)),
            Row("Latency p95 (ms)", r => r.P95Ms.ToString("N1", c)),
            Row("Latency p99 (ms)", r => r.P99Ms.ToString("N1", c)),
            Row("Latency max (ms)", r => r.MaxMs.ToString("N1", c)),
            Row("Burst (messages/s)", r => r.BurstMessagesPerSecond.ToString("N0", c)),
            Row("Burst (values/s)", r => r.BurstUpdatesPerSecond.ToString("N0", c)),
            Row("Read all stations (ms)", r => r.ReadAllMs.ToString("N1", c)),
            Row("Managed memory, driver + cache (MB)", r => r.ManagedMb.ToString("N1", c)),
            Row("Working set, whole process (MB)", r => r.WorkingSetMb.ToString("N0", c)),
            Row("Result", r => r.Passed ? "pass" : "FAIL: " + string.Join("; ", r.Notes))
        };
        return string.Join(Environment.NewLine, lines);
    }
}
