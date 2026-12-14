// Load test of the MQTT driver: many stations and variables, messages at a fixed rate and as fast as possible.
// Measures connection and subscription time, end-to-end latency, throughput, read time and memory.
//
//   dotnet run -c Release --project tests/MqttDriver.LoadTest -- [options]
//
//   --scenario topics|json|sparkplug|all   what the plant publishes (default all)
//   --stations 150 --variables 200          size of the plant (default 150 x 200 = 30,000 variables)
//   --rate 3000                             messages per second in the steady phase (default 3000)
//   --seconds 20                            length of the steady phase (default 20)
//   --burst 50000                           messages in the burst phase (default 50000)
//   --broker host:port                      use an external broker instead of the in-process one
//
// The value of every variable is the time it was published (Stopwatch ticks), so the driver's ValueChanged
// event gives the latency of each value without any shared state.

using MqttDriver.LoadTest;

var options = LoadOptions.Parse(args);
var scenarios = options.Scenario == "all" ? new[] { "topics", "json", "sparkplug" } : [options.Scenario];

Console.WriteLine($"MQTT driver load test: {options.Stations} stations x {options.Variables} variables = {options.Stations * options.Variables:N0} variables");
Console.WriteLine($".NET {Environment.Version}, {Environment.ProcessorCount} CPUs, {Environment.OSVersion}");
Console.WriteLine();

var results = new List<ScenarioResult>();
foreach (var scenario in scenarios)
    results.Add(await Scenario.RunAsync(scenario, options));

Console.WriteLine();
Console.WriteLine(ScenarioResult.MarkdownTable(results));
return results.All(r => r.Passed) ? 0 : 1;
