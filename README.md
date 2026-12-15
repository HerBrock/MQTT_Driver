# MQTT Driver

**Version:** 1.0.0  
**Description:** C# client library that reads live data from MQTT brokers for other applications.

MQTT Driver connects to an MQTT broker, listens to the topics of the stations an application asks for, and returns each value with its timestamp and quality. It only listens: it never publishes, except an optional Sparkplug B Rebirth request that the application must turn on. It follows the shape of [OPCUA_Driver](https://github.com/HerBrock/OPCUA_Driver), so an application can use both drivers in the same way.

## Features

- Reads stations on demand from an in-memory cache (`ReadStationAsync`), and reports each new value as it arrives (`ValueChanged`).
- Plain-text and JSON payloads, with a JSON path per variable, converted to the requested type.
- Sparkplug B (3.0): stations that are edge nodes or devices, with variables named by metric. Follows BIRTH, DATA and DEATH messages, aliases, sequence numbers and sessions (bdSeq), and converts every Sparkplug data type, including arrays, data sets and templates (as JSON). Templates and discovery for Sparkplug devices, and the explorer lists Sparkplug nodes, devices and metrics. Its own Protocol Buffers decoder, with no extra dependency.
- Every value comes with source and arrival timestamps and a `Good`, `Uncertain` or `Bad` quality with its reason. A failing variable never fails the rest of the station.
- Station templates: the variables shared by many stations are written once with a `{station}` placeholder. Stations come from an explicit list or are discovered from the broker with include/exclude filters and a station limit, using one wildcard subscription per variable instead of one per topic.
- Explorer (`BrowseAsync`) that lists the topics under a root with sample payloads and JSON paths, with limits so it never runs forever on a large broker, and proposes station templates from what it found.
- Only listens: never publishes (Sparkplug B Rebirth requests are an opt-in exception). Automatic reconnection with growing waits.
- TCP or WebSocket (ws/wss). TLS 1.2+ with strict certificate checks. User/password with the password in an environment variable or encrypted with Windows DPAPI, JWT tokens renewed before they expire, Azure SAS tokens signed by the driver, MQTT 5 enhanced authentication (Azure Event Grid OAUTH2-JWT), and client certificates (mutual TLS, AWS IoT) from PFX/PEM files or the Windows certificate store. Secrets can come from environment variables, DPAPI or the application itself.
- MQTT 5.0 and 3.1.1. Windows and Linux (.NET 10), built and tested on both with GitHub Actions.

Version 1.0 completes the [roadmap](docs/DESIGN.md#roadmap-to-10): every connection type, Sparkplug B, a load test with 30,000 variables ([results](docs/LOAD_TEST.md)) and a NuGet package (`dotnet add package MqttDriver`).

## Usage

```csharp
var config  = ConfigLoader.LoadDriverConfig("config.json");
var station = ConfigLoader.LoadStation("stations/EST01.json");

await using var driver = MqttDriverFactory.Create(config);
driver.ValueChanged += (_, e) => Console.WriteLine($"{e.StationId}.{e.Value.Name} = {e.Value.Value}");
await driver.AddStationAsync(station);
await driver.ConnectAsync();

var result = await driver.ReadStationAsync(station);
foreach (var v in result.Values)
    Console.WriteLine($"{v.Name} = {v.Value} ({v.Quality}, {v.Status})");
```

## How it works

```mermaid
flowchart LR
    S["Stations<br/>sensors, PLCs"] --> B["MQTT broker"]
    B --> D["MQTT Driver<br/>last value of each variable"]
    D --> A["Application<br/>history, dashboards"]
```

## Requirements

- .NET 10 SDK.
- Windows or Linux.
- An MQTT broker. For testing, the separate MQTT test server (broker + station simulator) works out of the box.

## Installation

```bash
git clone https://github.com/HerBrock/MQTT_Driver.git
cd MQTT_Driver
dotnet build
```

To use it from an application, add a project reference to `src/MqttDriver/MqttDriver.csproj`.

To try it against the test server running on the same PC:

```bash
dotnet run --project samples/MqttDriver.Sample -- read examples/config.json examples/stations/EST01.json examples/stations/EST02.json
dotnet run --project samples/MqttDriver.Sample -- browse examples/config.json
```

## Project structure

```text
MQTT_Driver/
├── src/MqttDriver/            # The driver library
│   ├── Configuration/         # JSON loading, validation and secrets
│   └── Internal/              # Internals (JSON path, connection, cache...)
├── tests/MqttDriver.Tests/    # xUnit tests with an in-process MQTT broker
├── tests/MqttDriver.LoadTest/ # Load test: 30,000 variables, three kinds of plant
├── samples/MqttDriver.Sample/ # Console program that uses the driver
├── examples/                  # Example configuration and station JSON files
└── docs/                      # Design and usage guide
```

## Development

```bash
dotnet test
```

The tests start their own MQTT brokers (TCP, TLS and WebSocket), so no external server is needed. With the test server running, the integration tests can also run against it:

```bash
MQTT_DRIVER_INTEGRATION_BROKER=localhost:1883 dotnet test --filter Category=Integration
```

(On Windows PowerShell: `$env:MQTT_DRIVER_INTEGRATION_BROKER="localhost:1883"; dotnet test --filter Category=Integration`.)

 Work is done on `develop` through pull requests; `main` holds released versions. Each pull request raises the third digit of the version.

## Documentation

- [Usage guide](docs/USAGE.md): API, JSON formats, explorer limits, security, reconnection.
- [Design](docs/DESIGN.md): architecture, decisions and roadmap.
- [Load test](docs/LOAD_TEST.md): how the driver behaves with 150 stations × 200 variables, and how to run the test.

## License

GNU GPL v3. See [LICENSE](LICENSE).
