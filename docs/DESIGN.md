# MQTT Driver – Design

This document records how the driver is built and why. The usage guide (how to configure and call it) is [USAGE.md](USAGE.md).

## Summary

MQTT Driver is a C# (.NET 10) library that connects to one MQTT broker, receives the data of the stations the application asks for, and returns each value with its timestamp and quality. It follows the shape of [OPCUA_Driver](https://github.com/HerBrock/OPCUA_Driver) so an application can treat both drivers alike.

The driver **only listens**: it subscribes, it never publishes (not even a Last Will or a status message), so it interferes as little as possible with the broker. The one exception, decided on 2026-12-14 and off by default, is the Sparkplug B Rebirth request (`sparkplug.allowRebirthRequests`).

Out of scope for now: storing history, screens or alarms (the application's job), and writing values to devices (a later version).

## The main difference with OPC UA

OPC UA is request/response: the driver asks for a node and the server answers. MQTT is push: the broker forwards each message when someone publishes it, and nothing can be "read now". So the driver subscribes in the background and keeps the last value of every variable in a cache. `ReadStationAsync` answers from that cache, and a `ValueChanged` event tells the application about each new value as it arrives.

## Architecture

```mermaid
flowchart LR
    B["MQTT broker"] --> C["Connection<br/>MQTTnet, reconnect"]
    C --> R["Router<br/>topic → variables"]
    R --> D["Decoder<br/>payload → data type"]
    D --> K["Cache<br/>value, time, quality"]
    K --> I["IMqttDriver"]
    I --> A["Application"]
```

| Part | Responsibility |
| --- | --- |
| Connection | MQTTnet client. Connects, subscribes to the topics of the registered stations, reconnects with growing waits and subscribes again. Publishes `DriverState` changes. |
| Router | Knows which variables depend on each topic. One topic can feed several variables (a JSON payload with several values). |
| Decoder | Takes the value out of the payload (whole text, or a JSON path) and converts it to the requested type. If it cannot, the variable is `Bad` with the reason. |
| Cache | Per variable: value, source time (from the payload if present), arrival time and quality. |
| Templates | A template holds the variables shared by many stations, with `{station}` in each topic. It expands into normal stations from an explicit list, and with discovery on it subscribes once per variable topic with `+` in place of `{station}`, creating a station for each new name that passes the include/exclude filters and the `maxStations` limit. |
| Explorer | A temporary subscription under a topic prefix that builds the topic tree with a sample payload per topic, within configurable limits, and proposes templates by grouping topics that differ only in one level. It uses the same connection (one client per driver) and does not touch the cache. |

## Public API

| Member | Purpose |
| --- | --- |
| `MqttDriverFactory.Create(config, loggerFactory)` | Entry point. |
| `State`, `StateChanged` | Connection state: `Disconnected`, `Connecting`, `Connected`, `Reconnecting`. |
| `ConnectAsync`, `DisconnectAsync` | Open and close the connection. |
| `AddStationAsync`, `RemoveStationAsync`, `Stations` | Register a station: subscribe to its topics and start filling the cache. Registering the same id again replaces it; removing it unsubscribes from the topics no other station uses. |
| `ReadStationAsync` | Latest values of a station from the cache, never from the network. An unregistered station is registered on the spot. Throws `DriverNotConnectedException` when disconnected; while reconnecting it answers with the last known values. |
| `ReadStationAsync(stationId)`, `GetStation` | Read or inspect a registered station by id, for stations created by templates. |
| `AddTemplateAsync`, `RemoveTemplateAsync`, `Templates` | Register a station template; registering the same id replaces it with all its stations, removing it removes them. |
| `StationDiscovered` | Raised when discovery creates a station, before its first `ValueChanged`. |
| `ValueChanged` | Raised for each new value of a registered variable, on the receive thread. A handler that throws is logged and does not stop the driver. |
| `BrowseAsync` | Listens under a root topic for a while, on the same connection with QoS 0, and returns the topic tree with a sample payload, a guessed kind and the JSON paths of each topic. |

Every value carries name, topic, converted value, data type, source time, arrival time, quality (`Good`, `Uncertain`, `Bad`), a status name from `VariableStatus` and, when `Bad`, a readable error. A failing variable never fails the rest of the station.

The receive thread reads the route table (topic → variables) without locks; adding or removing a station builds a new table and swaps it. Each variable's last value is an immutable record replaced as a whole, so a read never sees half an update. Topics are subscribed in packets of 100, which keeps tens of thousands of subscriptions quick.

Subscriptions are the union of the discovery filters and the exact topics of the stations that no discovery filter covers, so a message is never delivered twice. A discovered station only adds routes (no new subscription), which keeps discovery cheap on the receive thread: 150 stations of 200 variables are discovered and routed in about 0.1 s.

## Quality

| Quality | When |
| --- | --- |
| `Good` | A value arrived and was converted, and it is younger than `staleAfterMs`. |
| `Uncertain` | The last value is older than `staleAfterMs` (60 s by default; set per driver, station or variable). |
| `Bad` | `BadNoData` (nothing arrived yet), `BadInvalidJson`, `BadPathNotFound`, `BadNullValue`, `BadTypeMismatch`, or `BadSubscriptionRejected` (the broker refused the topic). |

The stale check uses the arrival time, not the time inside the payload, so a device with a wrong clock does not make its values look old or new.

## Configuration

Two kinds of JSON, as in OPC UA: one per broker (connection, security, limits) and one per station (variables). They can come from files or from strings built by the application; objects built in C# are checked with `ConfigLoader.Validate`. Validation reports every error at once and unknown fields are errors, to catch typos.

Each variable says three things: the exact `topic` (no wildcards), where the value is (`jsonPath`, or the whole payload) and the `dataType` (`Boolean`, `Int32`, `Int64`, `Double`, `String`, `DateTime`, `Json`). Numbers in text payloads always use a dot as decimal separator, whatever the machine's regional settings.

The JSON path syntax is a small subset on purpose: `$`, `.name`, `['name']` and `[index]`. A variable is always one value.

## Security

Security is a priority, even though the first application runs inside a VPN: the driver is a reusable library.

- **Secrets are never written as plain text** in the JSON. A password is a reference: an environment variable, or a value encrypted with Windows DPAPI (`SecretProtector.Protect`). Secrets are never logged and never stored on disk.
- **TLS 1.2 or newer**, and the broker certificate is always validated. A private CA can be trusted with `tls.caCertificatePath`. Accepting an untrusted certificate needs an explicit option marked insecure.
- Nothing is written to disk. Payloads appear in logs only at Debug level.

## Explorer limits

The target broker is very large (about 150 stations with about 200 tags each, some 30,000 variables), so an unlimited exploration could run forever and load the broker. Every browse stops at the first limit reached: listening time, number of topics, number of messages, depth, and sample size. Exploring the whole broker (`#`) is off unless the configuration allows it. All limits live in the configuration JSON and must be explained in the usage guide.

## Roadmap to 1.0

| Version | Content |
| --- | --- |
| 0.1 | Core: TCP and TLS, anonymous and user/password, secrets, MQTT 5.0 and 3.1.1, explicit stations, text and JSON payloads, cache with quality, `ReadStationAsync` and `ValueChanged`, explorer with limits, reconnection, logging, tests with an in-memory broker, configuration manual. |
| 0.2 | Station templates: explicit list, discovery with include/exclude filters, and templates proposed by the explorer. |
| 0.3 | WebSocket and secure WebSocket, client certificates (AWS IoT). Integration tests against the test server. |
| 0.4 | Token authentication (JWT, SAS, MQTT 5 enhanced authentication; Azure Event Grid). |
| 0.5 | Sparkplug B. |
| 1.0 | Load test with 30,000 variables, complete manual, NuGet package on nuget.org. |

## Versions and branches

Work happens on `develop` through pull requests; `main` holds released versions. Each pull request to `develop` raises the third digit of `<Version>` in `src/MqttDriver/MqttDriver.csproj` (0.1.0, 0.1.1, …). Each release to `main` raises the second digit (0.1 → 0.2) and gets a GitHub Release. From 1.0 on, the version follows semantic versioning: a release with only fixes raises the third digit, new features the second, and a change that breaks applications the first. Each release to `main` is also published to nuget.org as `MqttDriver`.

## Tests

Unit tests run everywhere with no external server. Connection tests use in-memory MQTTnet brokers started by the tests themselves, so GitHub Actions runs them on Windows and Linux: plain TCP, TLS with a private CA made on the fly (strict validation, TLS 1.3, mutual TLS with PFX, PEM and encrypted PEM client certificates), and WebSocket (ws and wss, hosted by ASP.NET Core).

Integration tests (`Category=Integration`) run against the separate test server, or any broker where its simulator publishes, when `MQTT_DRIVER_INTEGRATION_BROKER=host[:port]` is set; otherwise they are skipped. They read the example stations and template of the repository and browse the simulator's topics.

## Windows and Linux

The driver targets .NET 10 and is built and tested on both systems by GitHub Actions. DPAPI secrets work only on Windows; on Linux, use environment variables.
