# MQTT Driver

C# client library that reads live data from MQTT brokers for other applications. It connects to a broker, listens to the topics of the stations an application asks for, and returns each value with its timestamps and a `Good`, `Uncertain` or `Bad` quality. It only listens: it never publishes, except an optional Sparkplug B Rebirth request that the application must turn on.

- Stations and variables described in JSON: plain-text and JSON payloads (a JSON path per variable), converted to the requested type.
- Sparkplug B 3.0: edge nodes and devices, BIRTH/DATA/DEATH, aliases, sequence numbers and sessions, every data type.
- Station templates with an explicit list or discovery from the broker.
- Explorer (`BrowseAsync`) with limits for large brokers, which proposes station templates.
- TCP or WebSocket, TLS 1.2+ with strict checks, user/password, JWT, Azure SAS, MQTT 5 enhanced authentication and client certificates. Secrets from environment variables, Windows DPAPI or the application.
- MQTT 5.0 and 3.1.1, Windows and Linux (.NET 10). Tested with 150 stations × 200 variables.

```csharp
var config = ConfigLoader.LoadDriverConfig("config.json");
var stations = Directory.GetFiles("stations", "*.json").Select(ConfigLoader.LoadStation);

await using var driver = MqttDriverFactory.Create(config);
driver.ValueChanged += (_, e) => Console.WriteLine($"{e.StationId}.{e.Value.Name} = {e.Value.Value}");
await driver.AddStationsAsync(stations);
await driver.ConnectAsync();

var result = await driver.ReadStationAsync("EST01");
foreach (var v in result.Values)
    Console.WriteLine($"{v.Name} = {v.Value} ({v.Quality}, {v.Status})");
```

Documentation:

- [Usage guide](https://github.com/HerBrock/MQTT_Driver/blob/main/docs/USAGE.md): API, JSON formats, explorer limits, security, reconnection.
- [Design](https://github.com/HerBrock/MQTT_Driver/blob/main/docs/DESIGN.md) and [load test](https://github.com/HerBrock/MQTT_Driver/blob/main/docs/LOAD_TEST.md).
- [Examples](https://github.com/HerBrock/MQTT_Driver/tree/main/examples) of configuration and station files.

License: [GPL-3.0-only](https://github.com/HerBrock/MQTT_Driver/blob/main/LICENSE).
