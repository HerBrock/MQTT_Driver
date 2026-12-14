# MQTT Driver

**Version:** 0.1.0 (in development)  
**Description:** C# client library that reads live data from MQTT brokers for other applications.

MQTT Driver connects to an MQTT broker, listens to the topics of the stations an application asks for, and returns each value with its timestamp and quality. It never publishes: it only listens. It follows the shape of [OPCUA_Driver](https://github.com/HerBrock/OPCUA_Driver), so an application can use both drivers in the same way.

> Work in progress. This version contains the configuration model and its validation; the connection, the cache and the explorer come next. See the [design](docs/DESIGN.md) for the plan.

## Requirements

- .NET 10 SDK.
- Windows or Linux.

## Build and test

```bash
git clone https://github.com/HerBrock/MQTT_Driver.git
cd MQTT_Driver
dotnet build
dotnet test
```

## Project structure

```text
MQTT_Driver/
├── src/MqttDriver/            # The driver library
│   ├── Configuration/         # JSON loading, validation and secrets
│   └── Internal/              # Internals (JSON path, connection, cache...)
├── tests/MqttDriver.Tests/    # xUnit tests
├── examples/                  # Example configuration and station JSON files
└── docs/                      # Design and usage guide
```

## Development

Work is done on `develop` through pull requests; `main` holds released versions. Each pull request raises the third digit of the version.

## License

GNU GPL v3. See [LICENSE](LICENSE).
