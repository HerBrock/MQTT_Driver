# MQTT Driver – Usage guide

How to add the driver to an application, configure it and use it. For the reasons behind the design, see [DESIGN.md](DESIGN.md).

## Contents

1. [How it works](#1-how-it-works)
2. [Adding the driver to an application](#2-adding-the-driver-to-an-application)
3. [Minimal example](#3-minimal-example)
4. [API reference](#4-api-reference)
5. [Configuration JSON](#5-configuration-json)
6. [Station JSON](#6-station-json)
7. [Reading data](#7-reading-data)
8. [Exploring the broker](#8-exploring-the-broker)
9. [Security](#9-security)
10. [Connection states and reconnection](#10-connection-states-and-reconnection)
11. [Quality and status](#11-quality-and-status)
12. [Logging](#12-logging)
13. [The sample program](#13-the-sample-program)
14. [Troubleshooting](#14-troubleshooting)

## 1. How it works

In MQTT nobody asks a device for a value. Devices publish messages on **topics** (for example `plant/est01/temperature`) to a **broker**, and the broker forwards each message to whoever **subscribed** to that topic.

The driver is one of those subscribers, and it **only listens**: it never publishes anything. For every station the application registers, it subscribes to the station's topics and keeps the **last value** of each variable in memory. The application then:

- **reads** a station whenever it wants (`ReadStationAsync`): the answer comes from memory at once, never from the network; or
- **is told** about each new value as it arrives (`ValueChanged` event).

Both can be used at the same time. One driver instance talks to one broker; to read from several brokers, create several instances.

## 2. Adding the driver to an application

Until the NuGet package exists (version 1.0), add a project reference to `src/MqttDriver/MqttDriver.csproj`:

```bash
dotnet add <YourApp>.csproj reference <path>/MQTT_Driver/src/MqttDriver/MqttDriver.csproj
```

The driver targets .NET 10 and runs on Windows and Linux.

## 3. Minimal example

```csharp
using MqttDriver;
using MqttDriver.Configuration;

var config  = ConfigLoader.LoadDriverConfig("config.json");
var station = ConfigLoader.LoadStation("stations/EST01.json");

await using var driver = MqttDriverFactory.Create(config);
driver.ValueChanged += (_, e) => Console.WriteLine($"{e.StationId}.{e.Value.Name} = {e.Value.Value}");

await driver.AddStationAsync(station);   // before connecting: retained values arrive right after connecting
await driver.ConnectAsync();

var result = await driver.ReadStationAsync(station);
foreach (var v in result.Values)
    Console.WriteLine($"{v.Name} = {v.Value} ({v.Quality}, {v.Status})");
```

## 4. API reference

### `MqttDriverFactory`

| Member | Description |
| --- | --- |
| `Create(DriverConfig config, ILoggerFactory? loggerFactory = null)` | Validates the configuration and creates a driver. Throws `DriverConfigException` if the configuration is not valid. |

### `ConfigLoader`

| Member | Description |
| --- | --- |
| `LoadDriverConfig(path)` / `ParseDriverConfig(json)` | Reads a configuration from a file or a string. |
| `LoadStation(path)` / `ParseStation(json)` | Reads a station from a file or a string. |
| `Validate(DriverConfig)` / `Validate(StationDefinition)` | Checks objects built in code. |
| `IsValidTopic(topic, out error)` | True if a topic can be used in a station (no wildcards, not empty). |

All of them throw `DriverConfigException`, whose `Errors` lists **every** problem found, not just the first.

### `IMqttDriver`

| Member | Description |
| --- | --- |
| `State`, `StateChanged` | Connection state and its changes (see [section 10](#10-connection-states-and-reconnection)). |
| `ConnectAsync()` | Connects and subscribes to the topics of every registered station. Throws if the first connection fails. |
| `DisconnectAsync()` | Closes the connection. The cached values are kept. |
| `AddStationAsync(station)` | Registers a station and subscribes to its topics. The same id again replaces the old definition. |
| `RemoveStationAsync(stationId)` | Forgets a station and unsubscribes from the topics no other station uses. |
| `Stations` | Ids of the registered stations. |
| `ReadStationAsync(station)` | Latest value of every variable of the station, from memory. Registers the station if needed. |
| `ValueChanged` | Raised for every new value of a registered variable. |
| `BrowseAsync(rootTopic)` | Explores the topics under a root (see [section 8](#8-exploring-the-broker)). |

`ValueChanged` runs on the driver's receive thread: keep the handler short (for example, put the value in a queue). If a handler throws, the error is logged and the driver goes on.

### Returned types

`VariableValue`: `Name`, `Topic`, `Value`, `DataType`, `SourceTimestamp`, `ReceivedTimestamp`, `Quality`, `Status`, `Error`.

| Field | Meaning |
| --- | --- |
| `Value` | `bool`, `int`, `long`, `double`, `string`, `DateTime` (UTC), or the JSON text for the `Json` type. Null when Bad. |
| `SourceTimestamp` | Time taken from the payload, if the station says where it is (`timestampPath`). |
| `ReceivedTimestamp` | Time the message arrived at the driver (UTC). |
| `Quality` | `Good`, `Uncertain` or `Bad`. |
| `Status` | The reason, from `VariableStatus` (see [section 11](#11-quality-and-status)). |
| `Error` | Readable detail when Bad, for example the text that could not be converted. |

`StationReadResult`: `StationId`, `ReadAtUtc`, `Values`.

### Exceptions

| Exception | When |
| --- | --- |
| `DriverConfigException` | A configuration or station is not valid, or a secret cannot be read. `Errors` lists every problem. |
| `DriverNotConnectedException` | `ReadStationAsync` or `BrowseAsync` while disconnected. `State` says why. |
| `ArgumentException` | `BrowseAsync` with no usable root topic. |
| `InvalidOperationException` | `BrowseAsync` when the broker refuses the subscription. |

## 5. Configuration JSON

One file per broker. Comments (`//`) and trailing commas are allowed. An unknown field is an error, so a typo is caught instead of ignored. Every section can be left out to use its defaults; writing a section as `null` is an error.

```json
{
  "schemaVersion": 1,
  "broker": { "host": "localhost", "port": 1883, "transport": "Tcp", "webSocketPath": "/mqtt", "protocolVersion": "V500" },
  "clientId": "mqtt-driver-plant-01",
  "tls": { "enabled": false, "minimumVersion": "Tls12", "caCertificatePath": null, "checkCertificateRevocation": false, "allowUntrustedCertificates": false },
  "authentication": { "type": "Anonymous" },
  "timeouts": { "connectTimeoutMs": 10000, "keepAliveSeconds": 15 },
  "reconnect": { "enabled": true, "initialDelayMs": 2000, "maxDelayMs": 60000 },
  "subscription": { "qos": 1, "staleAfterMs": 60000 },
  "explorer": { "defaultRootTopic": "plant/", "allowFullBrokerScan": false, "listenMs": 5000, "maxTopics": 5000, "maxMessages": 100000, "maxDepth": 16, "maxSamplePayloadBytes": 512 }
}
```

### `broker`

| Field | Default | Description |
| --- | --- | --- |
| `host` | required | Host name or IP address only. No scheme: `localhost`, not `mqtt://localhost`. |
| `port` | `0` | `0` means the usual port: 1883 (TCP), 8883 (TCP + TLS), 80 (WebSocket), 443 (WebSocket + TLS). |
| `transport` | `Tcp` | `Tcp` (normal MQTT) or `WebSocket` (MQTT over WebSocket, for brokers behind web proxies). |
| `webSocketPath` | `/mqtt` | Path of the WebSocket endpoint. Only with `WebSocket`. |
| `protocolVersion` | `V500` | `V500` (MQTT 5.0) or `V311` (MQTT 3.1.1, for older brokers). |

### `clientId`

The name the driver gives the broker. Brokers with access rules (ACL) often require a fixed one. **Two clients with the same id push each other out**: if two copies of the application run with the same `clientId`, they keep disconnecting each other. Leave it out to get `mqtt-driver-<machine>-<random>`.

### `tls`

See [section 9](#9-security).

### `authentication`

| Field | Description |
| --- | --- |
| `type` | `Anonymous` or `UserName`. |
| `userName` | Required with `UserName`. |
| `password` | Optional. Never a plain string: a reference to a secret (see [section 9](#9-security)). |

### `timeouts`

| Field | Default | Description |
| --- | --- | --- |
| `connectTimeoutMs` | `10000` | How long to wait for the broker to accept the connection. |
| `keepAliveSeconds` | `15` | The driver pings the broker this often when there is no traffic. The broker drops the driver after 1.5 times this period without news; the driver notices a dead connection within one or two of these periods. |

### `reconnect`

| Field | Default | Description |
| --- | --- | --- |
| `enabled` | `true` | Reconnect by itself when the connection is lost. |
| `initialDelayMs` | `2000` | Wait before the first retry. The wait doubles after each failure... |
| `maxDelayMs` | `60000` | ...up to this value. |

### `subscription`

| Field | Default | Description |
| --- | --- | --- |
| `qos` | `1` | `1`: each message arrives at least once (may repeat, never lost while connected). `0`: lighter, a message may be lost. |
| `staleAfterMs` | `60000` | A value with no update for this long becomes `Uncertain`. A station or a variable can set its own. |

### `explorer`

These limits protect the broker and the application when exploring. **Every browse stops at the first limit reached.** On a large broker, start small and raise the limits only when needed.

| Field | Default | Description |
| --- | --- | --- |
| `defaultRootTopic` | none | Where `BrowseAsync()` starts when no root is given, for example `plant/`. Without it, every browse must give a root. |
| `allowFullBrokerScan` | `false` | Allow `BrowseAsync("")`, which subscribes to **everything** (`#`). Many brokers forbid it, and on a large broker it means receiving every message of every device. Keep it off unless you know the broker is small. |
| `listenMs` | `5000` | How long a browse listens. Retained topics arrive at once; topics that are not retained appear only if a device publishes during this time. Raise it to find slow topics. |
| `maxTopics` | `5000` | Stop after finding this many different topics. With about 30,000 tags, a browse of the whole plant would stop here: browse one station or area at a time instead. |
| `maxMessages` | `100000` | Stop after this many messages in total, whatever the topics. Protects against very busy topics. |
| `maxDepth` | `16` | Levels below the root kept in the tree. Deeper topics are not added; their parent shows `HasDeeperTopics`. Browse again from that parent to see them. |
| `maxSamplePayloadBytes` | `512` | Bytes of each payload kept as a sample. Longer samples are cut (`SampleTruncated`). JSON paths are still listed from the whole payload (up to 64 KB). |

## 6. Station JSON

One file (or string) per station: the variables to read and where each one is.

```json
{
  "schemaVersion": 1,
  "stationId": "EST02",
  "description": "Pumping station",
  "staleAfterMs": 10000,
  "variables": [
    { "name": "Pressure", "topic": "plant/est02/data", "dataType": "Double",  "jsonPath": "$.pressure", "timestampPath": "$.ts" },
    { "name": "Alarm",    "topic": "plant/est02/data", "dataType": "Boolean", "jsonPath": "$.alarm" },
    { "name": "Mode",     "topic": "plant/est02/mode", "dataType": "String" }
  ]
}
```

| Field | Description |
| --- | --- |
| `stationId` | Required. Short identifier. |
| `staleAfterMs` | Optional. Overrides `subscription.staleAfterMs` for this station. |
| `variables[].name` | Required, unique in the station (ignoring case). |
| `variables[].topic` | Required. The exact topic, **without wildcards** (`+`, `#`). Several variables can share a topic. |
| `variables[].dataType` | `Boolean`, `Int32`, `Int64`, `Double`, `String` (default), `DateTime`, or `Json` (the JSON text as is). |
| `variables[].jsonPath` | Optional. Where the value is inside a JSON payload. Without it, the whole payload is the value. |
| `variables[].timestampPath` | Optional. Where the time of the value is inside a JSON payload. |
| `variables[].staleAfterMs` | Optional. Overrides the station's and the driver's value. |

### JSON paths

A small, safe subset of JSONPath, always pointing at one value:

| Path | Points at |
| --- | --- |
| `$` | The whole payload. |
| `$.pressure` | Property `pressure`. |
| `$.motor.rpm` | Property `rpm` inside `motor`. |
| `$.values[2]` | Third item of the array `values`. |
| `$['flow rate']` | A property whose name has spaces or other characters. |

The explorer lists the paths of every value in a JSON payload, ready to copy.

### Conversion rules

- Numbers always use a **dot** as decimal separator, whatever the PC's regional settings (`23.5`, never `23,5`).
- `Boolean` accepts `true`/`false` (any case) and `1`/`0`.
- `Int32`/`Int64` refuse decimals (`4.5` is `BadTypeMismatch`).
- `DateTime` accepts ISO 8601 text (`2026-12-14T10:00:00Z`, with or without offset) and Unix time in seconds or milliseconds. Results are UTC.
- A JSON number read as `String` gives its text (`"12.75"`).

## 7. Reading data

Register the stations **before** `ConnectAsync` when possible: retained topics then deliver their last value right after connecting. A station can also be registered later, or simply read: `ReadStationAsync` registers an unknown station on the spot and returns `BadNoData` for its variables until their first message arrives (milliseconds for retained topics).

A topic that is **not retained** has no value until a device publishes again. For a station that publishes every 10 minutes, the first values can take up to 10 minutes.

`ReadStationAsync` costs nothing on the network: call it as often as needed. To react to each change instead, use `ValueChanged`.

## 8. Exploring the broker

`BrowseAsync(rootTopic)` subscribes for a while to everything under the root, builds the tree of topics found and unsubscribes. It does not change the registered stations or their values. Only one browse runs at a time.

```csharp
var result = await driver.BrowseAsync("plant/est02");
Console.WriteLine($"{result.TopicCount} topics, stopped by {result.StopReason}");
```

Each `TopicNode` gives: `Name` (this level), `Topic` (full topic, ready for a station), `HasMessages`, `MessageCount`, `Retained`, `LastReceivedUtc`, `Kind` (`Number`, `Boolean`, `Text`, `JsonObject`, `JsonArray`, `Binary`, `Empty`), `SamplePayload`, `JsonPaths` and `Children`.

`StopReason` says which limit ended the browse: `TimeElapsed`, `MaxTopicsReached` or `MaxMessagesReached`. If it is not `TimeElapsed`, the tree is incomplete: browse a narrower root, or raise the limit.

Root rules: `"plant/"` and `"plant"` are the same; no wildcards; `null` uses `explorer.defaultRootTopic`; `""` is the whole broker and needs `explorer.allowFullBrokerScan`.

While a browse runs, a topic that is both browsed and registered in a station may be delivered twice by some brokers. The value is the same, but `ValueChanged` can fire twice for it.

## 9. Security

### TLS

| Field | Default | Description |
| --- | --- | --- |
| `enabled` | `false` | Encrypt the connection. Use it on any real network. |
| `minimumVersion` | `Tls12` | `Tls12` (TLS 1.2 or 1.3) or `Tls13` (only 1.3). Older versions are never used. |
| `caCertificatePath` | none | A CA certificate file (PEM or DER) to trust, for brokers with a certificate from a private CA. Without it, the operating system's trusted CAs are used. |
| `checkCertificateRevocation` | `false` | Ask the CA whether the broker certificate was revoked. Needs access to the CA from the network. |
| `allowUntrustedCertificates` | `false` | **Insecure.** Accept any certificate. Test bench only: anyone in the middle could read the traffic and the password. The driver logs a warning. |

The broker certificate must match `broker.host`: connect with the name written in the certificate, not with an IP address, unless the certificate includes that IP.

### Passwords and secrets

A password is never written as plain text in the JSON. It points to where the secret is:

```json
"password": { "source": "Environment", "name": "MQTT_DRIVER_PASSWORD" }
```

```json
"password": { "source": "Dpapi", "value": "AQAAANCMnd8BFdERjHoAwE/Cl+sBAAAA...", "scope": "CurrentUser" }
```

- **Environment**: the password is in an environment variable. Works on Windows and Linux.
- **Dpapi** (Windows only): the password is encrypted with Windows DPAPI. Create the value with `SecretProtector.Protect("password")` or with the sample program (`protect` mode). It can only be decrypted on the same PC, and with `scope: CurrentUser` (default) only by the same Windows user. Use `LocalMachine` for a Windows service that runs as another user.

The secret is read only when connecting, never logged and never written to disk. Without TLS, a password travels unencrypted, and the driver logs a warning.

### What the driver does not do

It never publishes, never stores anything on disk, and logs payloads only at `Debug` level.

## 10. Connection states and reconnection

```mermaid
stateDiagram-v2
    [*] --> Disconnected
    Disconnected --> Connecting: ConnectAsync
    Connecting --> Connected: ok
    Connecting --> Disconnected: fails (exception)
    Connected --> Reconnecting: connection lost
    Reconnecting --> Connected: back
    Connected --> Disconnected: DisconnectAsync, or lost with reconnect off
    Reconnecting --> Disconnected: DisconnectAsync
```

- Only the **first** connection throws. After that, a lost connection is retried in the background with growing waits, and the subscriptions are restored when it comes back.
- While `Reconnecting`, `ReadStationAsync` still answers with the last known values, which become `Uncertain` as they age.
- While `Disconnected`, `ReadStationAsync` and `BrowseAsync` throw `DriverNotConnectedException`.
- Each connection starts a clean session: the broker keeps nothing for the driver. Messages published while the driver was away are lost, except the retained ones, which arrive again.

## 11. Quality and status

| Status | Quality | Meaning |
| --- | --- | --- |
| `Good` | Good | A value arrived and was converted, and it is recent. |
| `UncertainStale` | Uncertain | The last value is older than `staleAfterMs`. The value is still returned. |
| `BadNoData` | Bad | Nothing has arrived on the topic yet. |
| `BadInvalidJson` | Bad | The variable has a `jsonPath` but the payload is not JSON. |
| `BadPathNotFound` | Bad | The `jsonPath` is not in the payload. |
| `BadNullValue` | Bad | The value is JSON `null`. |
| `BadTypeMismatch` | Bad | The value cannot be converted to the `dataType`. `Error` shows the text. |
| `BadSubscriptionRejected` | Bad | The broker refused the subscription, usually an access rule. |

"Recent" is measured from the time the message **arrived**, not from the time inside the payload, so a device with a wrong clock does not make its values look old.

## 12. Logging

Pass an `ILoggerFactory` to `MqttDriverFactory.Create`; the application decides where messages go. Without one, nothing is logged.

| Level | What |
| --- | --- |
| Information | Connecting, connected, disconnected, stations registered, browse start and end. |
| Warning | Connection lost, failed reconnection, refused subscription, insecure settings. |
| Debug | Every message with its payload, and every conversion problem. **Payloads may contain sensitive data: do not enable Debug in production unless needed.** |

## 13. The sample program

`samples/MqttDriver.Sample` uses the driver like an application would. With the test server running on the same PC:

```bash
# Read three stations twice; new values are shown as they arrive
dotnet run --project samples/MqttDriver.Sample -- read examples/config.json examples/stations/EST01.json examples/stations/EST02.json examples/stations/EST03.json --reads 2

# Print the topic tree under planta/
dotnet run --project samples/MqttDriver.Sample -- browse examples/config.json

# Encrypt a password with DPAPI (Windows)
dotnet run --project samples/MqttDriver.Sample -- protect
```

## 14. Troubleshooting

| Symptom | Likely cause |
| --- | --- |
| `ConnectAsync` fails with a timeout | Wrong host or port, firewall, or TLS on/off not matching the broker's port. |
| Connected, but every variable stays `BadNoData` | The topics are not retained and nothing was published yet, or the topic is spelled differently (topics are case-sensitive). Use `BrowseAsync` to see the real topics. |
| `BadSubscriptionRejected` | The broker's access rules do not let this user read that topic. |
| The driver keeps disconnecting and reconnecting | Another client uses the same `clientId`. |
| `BadTypeMismatch` on numbers | The payload uses a comma as decimal separator, or the value has decimals and the type is `Int32`/`Int64`. |
| TLS fails with a certificate error | The broker certificate is not trusted (set `caCertificatePath`) or its name does not match `broker.host`. |
| A Dpapi password cannot be decrypted | It was created on another PC or by another Windows user. Create it again where the driver runs, or use `LocalMachine`. |
| A browse stops with `MaxTopicsReached` | The root is too wide for the limit. Browse a narrower root. |
