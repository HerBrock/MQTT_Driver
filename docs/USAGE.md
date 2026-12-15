# MQTT Driver – Usage guide

How to add the driver to an application, configure it and use it. For the reasons behind the design, see [DESIGN.md](DESIGN.md).

## Contents

1. [How it works](#1-how-it-works)
2. [Adding the driver to an application](#2-adding-the-driver-to-an-application)
3. [Minimal example](#3-minimal-example)
4. [API reference](#4-api-reference)
5. [Configuration JSON](#5-configuration-json)
6. [Station JSON](#6-station-json)
7. [Station templates](#7-station-templates)
8. [Sparkplug B](#8-sparkplug-b)
9. [Reading data](#9-reading-data)
10. [Exploring the broker](#10-exploring-the-broker)
11. [Security](#11-security)
12. [Connection states and reconnection](#12-connection-states-and-reconnection)
13. [Quality and status](#13-quality-and-status)
14. [Logging](#14-logging)
15. [The sample program](#15-the-sample-program)
16. [Troubleshooting](#16-troubleshooting)

## 1. How it works

In MQTT nobody asks a device for a value. Devices publish messages on **topics** (for example `plant/est01/temperature`) to a **broker**, and the broker forwards each message to whoever **subscribed** to that topic.

The driver is one of those subscribers, and it **only listens**: it never publishes anything (the one exception, off by default, is a Sparkplug B Rebirth request, see [section 8](#8-sparkplug-b)). For every station the application registers, it subscribes to the station's topics and keeps the **last value** of each variable in memory. The application then:

- **reads** a station whenever it wants (`ReadStationAsync`): the answer comes from memory at once, never from the network; or
- **is told** about each new value as it arrives (`ValueChanged` event).

Both can be used at the same time. One driver instance talks to one broker; to read from several brokers, create several instances.

## 2. Adding the driver to an application

From version 1.0 the driver is on nuget.org as **`MqttDriver`**:

```bash
dotnet add <YourApp>.csproj package MqttDriver
```

The package id and the namespace are both `MqttDriver`. The package brings the XML comments (IntelliSense) and a symbols package with Source Link, so a debugger can step into the driver's code at the exact version used.

Before 1.0, or to use a version that is not published, either:

- add a project reference: `dotnet add <YourApp>.csproj reference <path>/MQTT_Driver/src/MqttDriver/MqttDriver.csproj`, or
- download the `nuget-package` artifact of a GitHub Actions run (every run on `develop` and `main` builds one), put the `.nupkg` in a local folder and add it as a source: `dotnet nuget add source <folder> --name local`, then `dotnet add package MqttDriver --version <version>`.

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

For a whole plant, register every station in one call, which is much faster than one call per station:

```csharp
var stations = Directory.GetFiles("stations", "*.json").Select(ConfigLoader.LoadStation);
await driver.AddStationsAsync(stations);
```

## 4. API reference

### `MqttDriverFactory`

| Member | Description |
| --- | --- |
| `Create(DriverConfig config, ILoggerFactory? loggerFactory = null, SecretProvider? secretProvider = null)` | Validates the configuration and creates a driver. Throws `DriverConfigException` if the configuration is not valid. `secretProvider` gives the secrets marked `"source": "Application"` (see [Passwords and secrets](#passwords-and-secrets)). |

### `ConfigLoader`

| Member | Description |
| --- | --- |
| `LoadDriverConfig(path)` / `ParseDriverConfig(json)` | Reads a configuration from a file or a string. |
| `LoadStation(path)` / `ParseStation(json)` | Reads a station from a file or a string. |
| `LoadTemplate(path)` / `ParseTemplate(json)` | Reads a station template from a file or a string (see [section 7](#7-station-templates)). |
| `ToJson(template)` / `ToJson(station)` | Writes a template or station as JSON in the same format, for example to save a template the explorer proposed. |
| `Validate(DriverConfig)` / `Validate(StationDefinition)` / `Validate(TemplateDefinition)` | Checks objects built in code. |
| `IsValidTopic(topic, out error)` | True if a topic can be used in a station (no wildcards, not empty). |

All of them throw `DriverConfigException`, whose `Errors` lists **every** problem found, not just the first.

### `IMqttDriver`

| Member | Description |
| --- | --- |
| `State`, `StateChanged` | Connection state and its changes (see [section 12](#12-connection-states-and-reconnection)). |
| `ConnectAsync()` | Connects and subscribes to the topics of every registered station. Throws if the first connection fails. |
| `DisconnectAsync()` | Closes the connection. The cached values are kept. |
| `AddStationAsync(station)` | Registers a station and subscribes to its topics. The same id again replaces the old definition. |
| `AddStationsAsync(stations)` | Registers many stations at once (all checked first: if one is not valid, none is registered). Use it for a whole plant: 150 stations of 200 variables take about 50 ms, against about 1.5 s one by one. |
| `RemoveStationAsync(stationId)` | Forgets a station and unsubscribes from the topics no other station uses. |
| `Stations` | Ids of the registered stations, including those created by templates. |
| `GetStation(stationId)` | Definition of a registered station (for example one a template created), or null. |
| `ReadStationAsync(station)` | Latest value of every variable of the station, from memory. Registers the station if needed. |
| `ReadStationAsync(stationId)` | The same for a station already registered, by its id. Throws `KeyNotFoundException` if there is none. |
| `AddTemplateAsync(template)` | Registers a template: creates its listed stations and, with discovery on, finds the rest (see [section 7](#7-station-templates)). The same id again replaces the template and all its stations. |
| `RemoveTemplateAsync(templateId)` | Forgets a template and every station it created. |
| `Templates` | Ids of the registered templates. |
| `StationDiscovered` | Raised when discovery creates a station, before that station's first `ValueChanged`. |
| `ValueChanged` | Raised for every new value of a registered variable. |
| `BrowseAsync(rootTopic)` | Explores the topics under a root and proposes templates (see [section 10](#10-exploring-the-broker)). |

`ValueChanged` and `StationDiscovered` run on the driver's receive thread: keep the handler short (for example, put the value in a queue). If a handler throws, the error is logged and the driver goes on.

### Returned types

`VariableValue`: `Name`, `Topic`, `Value`, `DataType`, `SourceTimestamp`, `ReceivedTimestamp`, `Quality`, `Status`, `Error`.

| Field | Meaning |
| --- | --- |
| `Value` | `bool`, `int`, `long`, `double`, `string`, `DateTime` (UTC), or the JSON text for the `Json` type. Null when Bad. |
| `SourceTimestamp` | Time taken from the payload, if the station says where it is (`timestampPath`). |
| `ReceivedTimestamp` | Time the message arrived at the driver (UTC). |
| `Quality` | `Good`, `Uncertain` or `Bad`. |
| `Status` | The reason, from `VariableStatus` (see [section 13](#13-quality-and-status)). |
| `Error` | Readable detail when Bad, for example the text that could not be converted. |

`StationReadResult`: `StationId`, `ReadAtUtc`, `Values`.

### Exceptions

| Exception | When |
| --- | --- |
| `DriverConfigException` | A configuration or station is not valid, or a secret cannot be read. `Errors` lists every problem. |
| `DriverNotConnectedException` | `ReadStationAsync` or `BrowseAsync` while disconnected. `State` says why. |
| `MqttBrokerRefusedException` | `ConnectAsync` when the broker refuses the credentials or the client. `Reason` is the broker's code, for example `BadUserNameOrPassword`, `NotAuthorized` or `BadAuthenticationMethod`, or `ChallengeNotSupported` (see [MQTT 5 enhanced authentication](#mqtt-5-enhanced-authentication)). |
| `KeyNotFoundException` | `ReadStationAsync(stationId)` with an id that is not registered. |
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
  "explorer": { "defaultRootTopic": "plant/", "allowFullBrokerScan": false, "listenMs": 5000, "maxTopics": 5000, "maxMessages": 100000, "maxDepth": 16, "maxSamplePayloadBytes": 512,
                "suggestTemplates": true, "minTemplateStations": 2, "maxSuggestedTemplates": 20 },
  "sparkplug": { "allowRebirthRequests": false, "rebirthMinIntervalMs": 60000 }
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

See [section 11](#11-security).

### `authentication`

The application chooses how the driver proves who it is with `type`. Every secret is a reference (see [Passwords and secrets](#passwords-and-secrets)), never plain text. Client certificates are set in `tls` and can be combined with any type.

| Field | Default | Description |
| --- | --- | --- |
| `type` | `Anonymous` | `Anonymous` (no credentials), `UserName` (user name and password), `Jwt` (a token, see [Tokens (JWT)](#tokens-jwt)) or `AzureSas` (a token the driver signs, see [Azure SAS tokens](#azure-sas-tokens)) or `Enhanced` (MQTT 5 enhanced authentication, see [MQTT 5 enhanced authentication](#mqtt-5-enhanced-authentication)). |
| `userName` | none | Required with `UserName` and `AzureSas`. With `Jwt`, optional: sent with the token when the broker wants a fixed user name (empty if not set). With `Enhanced`, optional. |
| `password` | none | `UserName` only, optional. |
| `token` | none | `Jwt` only, required. Where the token comes from. |
| `tokenIn` | `Password` | `Jwt` only. `Password` (most brokers) or `UserName` (the token is the user name and no password is sent). |
| `sas` | none | `AzureSas` only, required: `resourceUri`, `key`, `keyName`, `validitySeconds` (see [Azure SAS tokens](#azure-sas-tokens)). |
| `enhanced` | none | `Enhanced` only, required: `method`, `data`, `reauthenticate` (see [MQTT 5 enhanced authentication](#mqtt-5-enhanced-authentication)). |
| `renewBeforeExpirySeconds` | `60` | `Jwt`, `AzureSas` and `Enhanced`. Renew the token this many seconds before the current one expires (for a short token, halfway through its life at the latest). `0` turns renewal off. |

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
| `suggestTemplates` | `true` | Propose station templates from the browsed tree (see [Proposed templates](#proposed-templates)). It only reads what the browse received: no extra traffic. |
| `minTemplateStations` | `2` | Stations with common variables a group needs to be proposed. 2 or more. Raise it to ignore small coincidences. |
| `maxSuggestedTemplates` | `20` | Most templates proposed by one browse, best first. |

### `sparkplug`

| Field | Default | Description |
| --- | --- | --- |
| `allowRebirthRequests` | `false` | Let the driver ask Sparkplug B edge nodes for a new BIRTH. The only case where the driver publishes. See [Starting after the BIRTH](#starting-after-the-birth). |
| `rebirthMinIntervalMs` | `60000` | Least time between two Rebirth requests to the same edge node. |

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
| `sparkplug`, `variables[].metric` | For Sparkplug B stations, instead of topics: see [section 8](#8-sparkplug-b). |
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

## 7. Station templates

A real plant has many stations with the **same variables**: only the station's name in the topic changes (`plant/st01/temperature`, `plant/st02/temperature`, ...). A template describes those variables once, with the placeholder `{station}` where the name goes, and the driver creates the stations from it. A template can create stations in two ways, which can be combined:

- **Explicit list** (`stations`): the stations are created as soon as the template is registered.
- **Discovery** (`discovery`): the driver listens to the broker and creates a station the first time it sees a new name.

```json
{
  "schemaVersion": 1,
  "templateId": "TextStation",
  "description": "Station with plain-text topics",
  "stationIdFormat": "TXT-{station}",
  "staleAfterMs": 30000,
  "variables": [
    { "name": "Temperature", "topic": "plant/{station}/temperature", "dataType": "Double" },
    { "name": "Pressure",    "topic": "plant/{station}/data",        "dataType": "Double", "jsonPath": "$.pressure" }
  ],
  "stations": [ "st01", "st02" ],
  "discovery": { "enabled": true, "include": [ "st*" ], "exclude": [ "st9*" ], "maxStations": 200 }
}
```

```csharp
var template = ConfigLoader.LoadTemplate("templates/TextStation.json");
driver.StationDiscovered += (_, e) => Console.WriteLine($"New station {e.Station.StationId}");
await driver.AddTemplateAsync(template);   // before connecting, like stations
await driver.ConnectAsync();

foreach (var id in driver.Stations)
{
    var result = await driver.ReadStationAsync(id);
    // ...
}
```

| Field | Default | Description |
| --- | --- | --- |
| `templateId` | required | Short identifier of the template. |
| `description` | none | Copied to every station. |
| `stationIdFormat` | `{station}` | How each station's id is built from its name in the topic. With `TXT-{station}`, topic `plant/st01/...` gives station `TXT-st01`. Must contain `{station}`. |
| `staleAfterMs` | none | Same as in a station, for every station of the template. |
| `variables` | required | Same fields as in a station. Each `topic` must contain `{station}` **exactly once, as a whole level** between two `/` (`plant/{station}/temperature` is valid; `plant/st-{station}/temperature` is not). No wildcards, and no other braces. |
| `stations` | `[]` | Names to create stations for right away, for example `["st01", "st02"]`. Each one becomes one topic level, so it cannot contain `/`, `+` or `#`. |
| `discovery.enabled` | `false` | Turns discovery on. |
| `discovery.include` | `[]` (all) | Only names matching one of these patterns create a station. `*` is any text, `?` one character, and case matters (`st*` does not match `ST01`). |
| `discovery.exclude` | `[]` | Names matching one of these patterns never create a station, even if included. |
| `discovery.maxStations` | `1000` | Most stations discovery can create for this template (the explicit list does not count). When reached, a warning is logged once and new names are ignored. Protects the application from a broker with far more stations than expected. |

A template must create something: a list, discovery, or both.

### How discovery works

For each different variable topic, the driver subscribes **once**, with `+` in place of `{station}`: `plant/+/temperature`, `plant/+/data`. A template of 200 variables is 200 subscriptions whether the plant has 10 stations or 1,000, instead of one subscription per topic (30,000 for 150 stations of 200 variables). This is much lighter for the broker and for the connection.

When a message arrives on a topic no station uses yet, the driver takes the name from the `{station}` level, applies `include`, `exclude` and `maxStations`, and if it passes, creates the station, raises `StationDiscovered` and then stores the value. Retained topics are discovered right after connecting; stations that do not retain their topics are discovered the first time they publish.

Things to know:

- **The filters are applied by the driver, not by the broker.** The broker still sends the messages of excluded stations; the driver just ignores them. To reduce traffic, narrow the topics of the template, or use an explicit list without discovery.
- **Discovery only sees what the topic pattern matches.** A station that publishes its variables on other topics needs its own template or station.
- An exact topic that a discovery subscription already covers (for example a station registered directly on `plant/manual/temperature`) is not subscribed a second time, so each message arrives once.
- **Removing a discovered station** with `RemoveStationAsync` stops discovery from creating it again, until the template is registered again.
- If a station with the same id already exists (registered directly, from the list, or by another template), discovery leaves it as it is.
- The discovered stations are kept in memory only. After a reconnection the driver subscribes again and keeps them; after a restart of the application, discovery finds them again from the broker.

### Without discovery

With only an explicit list, the driver subscribes to the exact topics of every station, as if each station had been registered with `AddStationAsync`. Use it when the stations are known and few, or when the broker's access rules do not allow wildcard subscriptions.

## 8. Sparkplug B

[Sparkplug B](https://sparkplug.eclipse.org/) is a common way to publish industrial data over MQTT. Instead of one topic per value, an **edge node** (a gateway or PLC) and its **devices** publish binary messages (Protocol Buffers) with many **metrics** each, on topics `spBv1.0/{groupId}/{messageType}/{edgeNodeId}[/{deviceId}]`:

| Message | Meaning | What the driver does |
| --- | --- | --- |
| `NBIRTH`, `DBIRTH` | The edge node or device comes online and lists all its metrics: name, alias (a short number), data type and value. | Learns the aliases and stores the values. |
| `NDATA`, `DDATA` | Metrics that changed, usually by alias only. | Stores the values. |
| `NDEATH`, `DDEATH` | The edge node or device went offline. An `NDEATH` is the node's will message, sent by the broker if the node disconnects. | Its variables become Bad: `BadNodeOffline` (also every device of the node) or `BadDeviceOffline`. |
| `NCMD`, `DCMD`, `STATE` | Commands and host application state. | Ignored. |

### A Sparkplug station

A station is one edge node or one device. Add a `sparkplug` section, and name **metrics** instead of topics:

```json
{
  "schemaVersion": 1,
  "stationId": "ST01",
  "sparkplug": { "groupId": "plant", "edgeNodeId": "line1", "deviceId": "st01" },
  "variables": [
    { "name": "Temperature", "metric": "Sensors/Temperature", "dataType": "Double" },
    { "name": "Running",     "metric": "Motor/Running",       "dataType": "Boolean" },
    { "name": "Recipe",      "metric": "Recipe",              "dataType": "Json" }
  ]
}
```

| Field | Description |
| --- | --- |
| `sparkplug.groupId` | Required. The Sparkplug group. |
| `sparkplug.edgeNodeId` | Required. The edge node. |
| `sparkplug.deviceId` | Optional. The device. Leave it out to read the edge node's own metrics. |
| `variables[].metric` | Required in a Sparkplug station. The metric's name exactly as in the BIRTH (case-sensitive; `/` is part of the name, for example `Motor/Speed`). |
| `variables[].topic`, `jsonPath`, `timestampPath` | Not used in a Sparkplug station. |

The driver subscribes to `spBv1.0/{groupId}/+/{edgeNodeId}` (the node's messages) and `spBv1.0/{groupId}/+/{edgeNodeId}/{deviceId}` (the device's). The value's `Topic` is the second one. The metric's own timestamp (or the message's) is the value's `SourceTimestamp`.

Templates work the same way: put `{station}` as the whole `edgeNodeId` or `deviceId` of the template's `sparkplug` section. Stations come from the list, from discovery, or both.

```json
{
  "templateId": "PumpStation",
  "sparkplug": { "groupId": "plant", "edgeNodeId": "line1", "deviceId": "{station}" },
  "variables": [ { "name": "Temperature", "metric": "Sensors/Temperature", "dataType": "Double" } ],
  "stations": [ "st01", "st02" ]
}
```

With `discovery.enabled`, a new device (or edge node) becomes a station the first time one of its BIRTH or DATA messages arrives. `include`, `exclude` and `maxStations` work as for other templates. The subscriptions are one wildcard for the whole template:

| `{station}` in | Subscriptions |
| --- | --- |
| `deviceId` | `spBv1.0/{groupId}/+/{edgeNodeId}/+` and `spBv1.0/{groupId}/+/{edgeNodeId}` |
| `edgeNodeId`, with a `deviceId` | `spBv1.0/{groupId}/+/+/{deviceId}` and `spBv1.0/{groupId}/+/+` |
| `edgeNodeId`, no `deviceId` | `spBv1.0/{groupId}/+/+` |

The edge nodes' own messages are always included, because an `NDEATH` takes their devices offline. A station the template already covers gets no subscription of its own, so the broker never sends a message twice.

### Data types

Every Sparkplug data type is converted to the variable's `dataType` with the usual rules (a whole number fits `Int32` only if it is in range, `2.5` is never rounded into an integer, `1`/`0` are booleans). Use `Json` for the complex ones:

| Sparkplug type | Natural `dataType` | As `Json` |
| --- | --- | --- |
| Int8 to Int64, UInt8 to UInt64 | `Int32` or `Int64` | the number |
| Float, Double | `Double` | the number |
| Boolean | `Boolean` | `true` / `false` |
| String, Text, UUID | `String` (or any type, converted from the text) | the text |
| DateTime | `DateTime` (UTC) | ISO 8601 text |
| Bytes, File | `String` (Base64) | Base64 text |
| Arrays (Int8Array to DateTimeArray) | `Json` | a JSON array |
| DataSet | `Json` | an array of row objects: `[{"Id":1,"Name":"a"}]` |
| Template (UDT) | `Json` | an object of its metrics: `{"Speed":12.5,"On":true}` |

A metric marked null gives `BadNullValue`. Historical metrics (`is_historical`) are late copies of old values and do not change the current value.

### Starting after the BIRTH

BIRTH messages are not retained: the broker sends them only once, when the edge node or device comes online. If the driver connects later and the node sends its metrics **by alias only**, the driver cannot know which metric each alias is. Those variables show `BadWaitingForBirth` until the node or device sends a new BIRTH (when it restarts), and the driver logs a warning once. Metrics that carry their name are read right away.

A Sparkplug host application asks the node for a new BIRTH by publishing a *Rebirth* command. By default the driver only listens and does not. The application can allow it in the configuration:

```json
"sparkplug": { "allowRebirthRequests": true, "rebirthMinIntervalMs": 60000 }
```

| Field | Default | Description |
| --- | --- | --- |
| `allowRebirthRequests` | `false` | When metrics arrive by alias without their BIRTH, or messages were lost (a gap in the sequence), the driver publishes `NCMD` to `spBv1.0/{groupId}/NCMD/{edgeNodeId}` with the metric `Node Control/Rebirth = true` (QoS 0, not retained). The node answers with a new NBIRTH and DBIRTHs. |
| `rebirthMinIntervalMs` | `60000` | The least time between two requests to the same edge node (at least 1000), so a node is never flooded. |

It is the only message the driver can ever publish. The broker's access rules must let the driver's user publish on `spBv1.0/+/NCMD/+`; if they do not, the request is refused, a warning is logged, and nothing else changes. A rebirth makes the node resend all its metrics, which costs a little traffic: allow it on brokers where you are the host application, or with the plant owner's agreement.

### Sequence numbers and sessions

Every message of an edge node carries a sequence number from 0 to 255. A gap means messages were lost: the driver logs a warning and goes on. The `bdSeq` metric of the NBIRTH identifies the node's session: an `NDEATH` with another `bdSeq` is the will message of an earlier session, and is ignored, so a late will never marks a live node offline.

Invalid payloads are logged as warnings and change nothing. The decoder checks every length, so a malformed message cannot make it read beyond the message.

## 9. Reading data

Register the stations **before** `ConnectAsync` when possible: retained topics then deliver their last value right after connecting. A station can also be registered later, or simply read: `ReadStationAsync` registers an unknown station on the spot and returns `BadNoData` for its variables until their first message arrives (milliseconds for retained topics).

A topic that is **not retained** has no value until a device publishes again. For a station that publishes every 10 minutes, the first values can take up to 10 minutes.

`ReadStationAsync` costs nothing on the network: call it as often as needed. To react to each change instead, use `ValueChanged`.

### Performance

Measured with the load test ([LOAD_TEST.md](LOAD_TEST.md)) at the expected size of the plant, 150 stations × 200 variables (30,000 variables), on a 4-core machine:

- Register the whole plant with `AddStationsAsync`: about 50 ms. Connect and subscribe to 30,000 topics: about 0.2 s.
- 3,000 messages per second (up to 60,000 values per second): no value lost, latency from the broker to `ValueChanged` of about 1 ms (99% under 3 ms).
- Bursts: about 26,000–32,000 messages per second, or about 500,000 values per second when each message carries 20 values.
- Reading all 150 stations from memory: about 1.5 ms in total.
- Memory for the driver and its cache: about 20–25 MB.

A slow `ValueChanged` handler slows the whole driver down, because it runs on the receive thread: hand the value to a queue and process it elsewhere.

## 10. Exploring the broker

`BrowseAsync(rootTopic)` subscribes for a while to everything under the root, builds the tree of topics found and unsubscribes. It does not change the registered stations or their values. Only one browse runs at a time.

```csharp
var result = await driver.BrowseAsync("plant/est02");
Console.WriteLine($"{result.TopicCount} topics, stopped by {result.StopReason}");
```

Each `TopicNode` gives: `Name` (this level), `Topic` (full topic, ready for a station), `HasMessages`, `MessageCount`, `Retained`, `LastReceivedUtc`, `Kind` (`Number`, `Boolean`, `Text`, `JsonObject`, `JsonArray`, `Binary`, `Sparkplug`, `Empty`), `SamplePayload`, `JsonPaths` and `Children`.

### Sparkplug B

Browse `spBv1.0` (or `spBv1.0/{groupId}`) to see Sparkplug B edge nodes and devices. Their payloads are binary, so the topic tree shows them with `Kind` `Sparkplug` and no sample. The decoded content is in `result.SparkplugDevices`, one entry per edge node or device:

| Field | Description |
| --- | --- |
| `GroupId`, `EdgeNodeId`, `DeviceId` | Where it is. `DeviceId` is null for the edge node's own metrics. |
| `Online` | `true` after a BIRTH, `false` after a DEATH (an `NDEATH` also for its devices), null if only DATA was heard. |
| `BirthSeen` | `true` if a BIRTH arrived while browsing: the metric list is complete. |
| `Metrics` | Each metric's `Name`, `Alias`, `SparkplugType`, `SuggestedDataType` and `SampleValue` (as text; JSON for arrays, data sets and templates). |
| `UnnamedAliases` | Metrics heard only by alias. Their names are in the BIRTH, which the broker does not keep: browse while the node or device restarts to see them. |

`ToStation("ST01")` turns an entry into a station that reads all its metrics, ready to adjust.

```csharp
var result = await driver.BrowseAsync("spBv1.0/plant");
foreach (var device in result.SparkplugDevices)
    Console.WriteLine($"{device.EdgeNodeId}/{device.DeviceId}: {device.Metrics.Count} metrics, online {device.Online}");
var station = result.SparkplugDevices.First(d => d.DeviceId == "st01").ToStation("ST01");
```

Because BIRTH messages are sent only when a node or device starts, a short browse of a running plant may see only DATA by alias. Browse longer, or during a restart, to get the names.

`StopReason` says which limit ended the browse: `TimeElapsed`, `MaxTopicsReached` or `MaxMessagesReached`. If it is not `TimeElapsed`, the tree is incomplete: browse a narrower root, or raise the limit.

Root rules: `"plant/"` and `"plant"` are the same; no wildcards; `null` uses `explorer.defaultRootTopic`; `""` is the whole broker and needs `explorer.allowFullBrokerScan`.

### Proposed templates

After a browse, `SuggestedTemplates` lists templates the explorer proposes (see [section 7](#7-station-templates)). For every level of the tree, it groups the topics by what comes before that level; the values at that level are candidate stations, and what comes after is a candidate variable. A group of at least `minTemplateStations` stations that share variables becomes a proposal:

```
plant/st01/temp   plant/st01/data {"p":1.2,"ts":"..."}
plant/st02/temp   plant/st02/data {"p":1.1,"ts":"..."}
        ↓
template "plant": plant/{station}/temp (Double), plant/{station}/data $.p (Double, time from $.ts); stations st01, st02
```

Each `TemplateSuggestion` gives:

| Field | Meaning |
| --- | --- |
| `Template` | A valid template, ready for `AddTemplateAsync`. Its `stations` list holds the stations found; discovery is off, so turn it on (with filters) if new stations must be found later. |
| `StationValues` | The values of `{station}` found. |
| `TopicsCovered` | How many browsed topics the template reads. |
| `IncompleteStations` | Stations that lack some of the variables. A variable is included when at least half of the stations have it; the others return it as `BadNoData`. |

How the variables are built:

- One variable per topic for plain payloads, named after the rest of the topic (`temp`, `motor.rpm`). Type: `Int64` for whole numbers, `Double` for decimals, `Boolean` for `true`/`false`, `String` for text.
- One variable per value for JSON payloads, named `<topic>.<path>` (`data.pressure`), with its type guessed from the last message. A field named `ts`, `timestamp`, `time`, `datetime` or `date` holding a date or a number is used as `timestampPath` instead of becoming a variable.
- Other binary payloads are not proposed.

Sparkplug B devices are proposed too, from the decoded metrics: the devices of one edge node (`{station}` in `deviceId`), devices with the same id under several edge nodes (`{station}` in `edgeNodeId`), and the edge nodes of a group. Metrics that at least half of the stations have become the variables, with the data type that matches each metric's Sparkplug type.

**A proposal is a starting point, not a decision.** It is guessed from one browse: check the names, the types (a decimal value that happened to be `20` in the browse is proposed as `Int64`) and the variables of stations that did not publish during the browse. To keep it, write it as JSON with `ConfigLoader.ToJson(template)`, edit it, and load it later with `ConfigLoader.LoadTemplate`. The sample program prints every proposal as JSON.

A group is not proposed when a better proposal already reads almost all its topics, or when its "stations" are really different variables of one station (for example `plant/st01/temperature` and `plant/st01/running`: different kinds of value at the last level).

While a browse runs, a topic that is both browsed and registered in a station may be delivered twice by some brokers. The value is the same, but `ValueChanged` can fire twice for it.

## 11. Security

### TLS

| Field | Default | Description |
| --- | --- | --- |
| `enabled` | `false` | Encrypt the connection. Use it on any real network. |
| `minimumVersion` | `Tls12` | `Tls12` (TLS 1.2 or 1.3) or `Tls13` (only 1.3). Older versions are never used. |
| `caCertificatePath` | none | A CA certificate file (PEM or DER) to trust, for brokers with a certificate from a private CA. Without it, the operating system's trusted CAs are used. |
| `checkCertificateRevocation` | `false` | Ask the CA whether the broker certificate was revoked. Needs access to the CA from the network. |
| `allowUntrustedCertificates` | `false` | **Insecure.** Accept any certificate. Test bench only: anyone in the middle could read the traffic and the password. The driver logs a warning. |
| `clientCertificate` | none | The driver's own certificate, for brokers that require one (mutual TLS). See [Client certificates](#client-certificates). |
| `alpnProtocols` | `[]` | Protocol names announced in the TLS handshake (ALPN). Only for brokers that ask for it: AWS IoT Core on port 443 with a client certificate needs `["x-amzn-mqtt-ca"]`. |

The broker certificate must match `broker.host`: connect with the name written in the certificate, not with an IP address, unless the certificate includes that IP.

### Tokens (JWT)

Many brokers and IoT platforms accept a **JSON Web Token** instead of a password: a signed, time-limited text issued by an identity provider (Keycloak, Azure AD/Entra ID, Auth0, a company service...). The driver does not create or check tokens; it sends the token it is given and takes care of its expiry.

```json
"authentication": {
  "type": "Jwt",
  "userName": "plant-driver",
  "token": { "source": "Application", "name": "plant-broker-token" },
  "tokenIn": "Password",
  "renewBeforeExpirySeconds": 60
}
```

How it works:

1. At every connection, the driver reads the token from its source (environment variable, DPAPI or the application) and sends it in the password field (or the user name, with `tokenIn: UserName`).
2. If the token has an expiry (`exp` claim), the driver logs it, and refuses to connect with a token that has already expired (`DriverConfigException`, without showing the token).
3. MQTT checks credentials only when connecting. So, `renewBeforeExpirySeconds` before the expiry, the driver reads the token again and **reconnects with the new one**, keeping the cache and its subscriptions. The state stays `Connected`; values that are not retained may miss an update during the second this takes. With a short-lived token, it renews halfway through its life at the latest.
4. If the renewal fails (no new token yet, broker refuses it), the normal reconnection takes over and keeps asking for a token with growing waits.

The source must therefore give a **fresh** token when asked: `Application` is the natural choice, because the application can call its identity provider. With `Environment`, the application must update the variable before the expiry.

A token without `exp` is sent as is and never renewed. A token that is not a JWT at all (an opaque access key) also works: the driver just sends it.

### Azure SAS tokens

Azure IoT Hub accepts a **Shared Access Signature** (SAS) token as the password. Unlike a JWT, the driver makes it itself: it signs the resource and an expiry time with a shared access key (HMAC-SHA256), and makes a new token at every connection and before the current one expires.

```json
"clientId": "plant-driver",
"tls": { "enabled": true },
"authentication": {
  "type": "AzureSas",
  "userName": "contoso.azure-devices.net/plant-driver/?api-version=2021-04-12",
  "sas": {
    "resourceUri": "contoso.azure-devices.net/devices/plant-driver",
    "key": { "source": "Environment", "name": "IOTHUB_DEVICE_KEY" },
    "keyName": null,
    "validitySeconds": 3600
  }
}
```

| Field | Default | Description |
| --- | --- | --- |
| `sas.resourceUri` | required | What the token grants access to. IoT Hub device: `{hub}.azure-devices.net/devices/{deviceId}`. |
| `sas.key` | required | The shared access key, Base64 as Azure shows it, from a secret source (environment variable, DPAPI or the application). Never written in the JSON. |
| `sas.keyName` | none | The shared access policy the key belongs to (added as `skn`). Leave it empty for a device's own key. |
| `sas.validitySeconds` | `3600` | How long each token is valid, from 60 seconds to 1 year. Short tokens limit the damage if one leaks. |

For IoT Hub, `clientId` must be the device id, `userName` is `{hub}.azure-devices.net/{deviceId}/?api-version=2021-04-12`, the port is 8883 with TLS, and the protocol MQTT 3.1.1 or 5.0.

**Be aware:** IoT Hub is not a general publish/subscribe broker. A device can only subscribe to its own topics (cloud-to-device messages `devices/{deviceId}/messages/devicebound/#`, twin and method topics), so the driver cannot read other devices' data through it. To read plant data from Azure, a general MQTT broker such as **Azure Event Grid's MQTT broker** fits better; it uses client certificates or JWT tokens (see [MQTT 5 enhanced authentication](#mqtt-5-enhanced-authentication)).

### MQTT 5 enhanced authentication

MQTT 5 added a second way to authenticate: the CONNECT packet carries an **authentication method** (a name both sides agree on) and **authentication data** (bytes whose meaning depends on the method), instead of a user name and password. Azure Event Grid's MQTT broker uses it for Microsoft Entra ID tokens with the method `OAUTH2-JWT`.

```json
"broker": { "host": "contoso.westeurope-1.ts.eventgrid.azure.net", "port": 8883, "protocolVersion": "V500" },
"clientId": "plant-driver",
"tls": { "enabled": true },
"authentication": {
  "type": "Enhanced",
  "enhanced": {
    "method": "OAUTH2-JWT",
    "data": { "source": "Application", "name": "event-grid-token" },
    "reauthenticate": true
  },
  "renewBeforeExpirySeconds": 300
}
```

| Field | Default | Description |
| --- | --- | --- |
| `enhanced.method` | required | The method name the broker expects, case-sensitive. Azure Event Grid: `OAUTH2-JWT`. |
| `enhanced.data` | none | Where the data comes from (any secret source; sent as UTF-8 text). Read again at every connection and renewal. If it is a JWT with `exp`, it is renewed before it expires, like a [JWT](#tokens-jwt). |
| `enhanced.reauthenticate` | `true` | How a renewed token reaches the broker. `true`: over the open connection, with an MQTT 5 AUTH packet (reason *Re-authenticate*), so the connection is never interrupted; Azure Event Grid supports it. `false`: by reconnecting, as with `Jwt`. A broker that does not support re-authentication closes the connection; the driver then reconnects with the new token on its own, so `true` is safe, but `false` avoids that brief `Reconnecting` with such a broker. |

Rules and limits:

- Needs `broker.protocolVersion` `V500`; the configuration is refused with `V311`.
- `userName` is optional; `password`, `token` and `sas` are not used.
- Only **single-step** methods are supported: everything the broker needs goes in the CONNECT. If the broker answers with a challenge (multi-step methods such as SCRAM), `ConnectAsync` fails with `MqttBrokerRefusedException` and `Reason` `ChallengeNotSupported`, instead of waiting.
- A broker that does not know the method refuses with `BadAuthenticationMethod`.
- For Azure Event Grid, the token's audience must be `https://eventgrid.azure.net/` and the client's identity needs the *EventGrid TopicSpaces Subscriber* role on the namespace. The application gets the token from Entra ID (for example with `Azure.Identity`) and gives it through the `secretProvider`.
- The authentication data is never logged, at any level; only the method and the token's expiry are.

### Client certificates

Some brokers do not use passwords: each client proves who it is with a certificate and its private key (mutual TLS). AWS IoT Core works this way, and so do many company brokers. The certificate is used on top of `tls.enabled`; `authentication` can stay `Anonymous`, or add a user name if the broker asks for both.

There are three ways to give the certificate:

```json
"clientCertificate": { "source": "File", "path": "certs/driver.pfx",
                       "password": { "source": "Environment", "name": "MQTT_DRIVER_PFX_PASSWORD" } }
```

```json
"clientCertificate": { "source": "File", "path": "certs/driver.pem.crt", "keyPath": "certs/driver-private.pem.key" }
```

```json
"clientCertificate": { "source": "Store", "thumbprint": "3B 9F 1C ... 8A", "storeLocation": "CurrentUser" }
```

| Field | Default | Description |
| --- | --- | --- |
| `source` | `File` | `File` (a .pfx/.p12 or PEM file) or `Store` (the operating system's certificate store). |
| `path` | none | File: the certificate. `.pfx`/`.p12` holds certificate and key together. `.pem`/`.crt` holds the certificate in PEM (the format AWS IoT gives). |
| `keyPath` | none | File, PEM only: the private key file. Leave it out if the key is in the same PEM file as the certificate. |
| `password` | none | File: the password of the `.pfx`, or of an encrypted PEM key. A secret reference (environment variable or DPAPI), never plain text. |
| `thumbprint` | none | Store: the certificate's SHA-1 thumbprint, 40 hexadecimal characters. Spaces and colons are ignored, so it can be copied from the Windows certificate manager as is. |
| `storeLocation` | `CurrentUser` | Store: `CurrentUser` or `LocalMachine` (for a Windows service running as another user). The driver looks in the Personal (My) store. |

**Which one to use.** On Windows, prefer `Store`: import the certificate once in the Windows certificate manager (`certmgr.msc`, or `certlm.msc` for `LocalMachine`) and mark its key as **not exportable**. The key then never sits in a file, and it can live in a TPM or smart card. On Linux, use `File` and protect the key file so only the user that runs the application can read it (`chmod 600`). `LocalMachine` stores are Windows only.

Things to know:

- The certificate is read when connecting, and its subject and expiry date are logged (never the key). An expired certificate is logged as a warning; the broker will refuse it.
- A wrong password, a key that does not match the certificate, a file without a key or a thumbprint not in the store stop `ConnectAsync` with a `DriverConfigException` that says which one. The message never contains the password.
- On Windows, a key read from a file is kept in a temporary Windows key container while the driver runs, because Windows TLS cannot use a key that only lives in memory. It is removed when the driver is disposed. On Linux the key stays in memory.

**AWS IoT Core example** (port 8883; for port 443 add `"alpnProtocols": ["x-amzn-mqtt-ca"]`). AWS IoT policies usually require the `clientId` to be the "thing" name:

```json
{
  "broker": { "host": "abc123-ats.iot.eu-west-1.amazonaws.com", "port": 8883 },
  "clientId": "plant-driver-01",
  "tls": {
    "enabled": true,
    "caCertificatePath": "certs/AmazonRootCA1.pem",
    "clientCertificate": { "path": "certs/driver.pem.crt", "keyPath": "certs/driver-private.pem.key" }
  }
}
```

### WebSocket

With `"transport": "WebSocket"` the driver talks MQTT inside a WebSocket connection (`ws://host:port/path`, or `wss://` when `tls.enabled`). Use it when the broker is behind a web server or proxy, or when only ports 80/443 are open. Everything else works the same: TLS validation, client certificates, user and password, browse and templates. `webSocketPath` must match the broker's endpoint, often `/mqtt` (Mosquitto, HiveMQ, EMQX); the default ports are 80 and 443.

### Passwords and secrets

A password, token or key password is never written as plain text in the JSON. It points to where the secret is:

```json
"password": { "source": "Environment", "name": "MQTT_DRIVER_PASSWORD" }
```

```json
"password": { "source": "Dpapi", "value": "AQAAANCMnd8BFdERjHoAwE/Cl+sBAAAA...", "scope": "CurrentUser" }
```

- **Environment**: the password is in an environment variable. Works on Windows and Linux.
- **Application**: the application gives it when the driver asks, through the `secretProvider` passed to `MqttDriverFactory.Create`. `name` tells the application which secret. Use it when the application gets secrets from a vault or an identity provider:

```json
"token": { "source": "Application", "name": "plant-broker-token" }
```

```csharp
var driver = MqttDriverFactory.Create(config, loggerFactory, secretProvider: async (request, ct) =>
    request.Name switch
    {
        "plant-broker-token" => await myIdentityClient.GetAccessTokenAsync(ct),
        _ => throw new InvalidOperationException($"Unknown secret {request.Name}")
    });
```

  The driver asks at every connection and reconnection, so the application can return a fresh value each time. If it throws, `ConnectAsync` fails with a `DriverConfigException` that includes the exception's message, so never put the secret in that message.
- **Dpapi** (Windows only): the password is encrypted with Windows DPAPI. Create the value with `SecretProtector.Protect("password")` or with the sample program (`protect` mode). It can only be decrypted on the same PC, and with `scope: CurrentUser` (default) only by the same Windows user. Use `LocalMachine` for a Windows service that runs as another user.

The secret is read at every connection (so a changed environment variable or a new token is picked up at the next one), never logged and never written to disk. Without TLS, a password travels unencrypted, and the driver logs a warning.

### What the driver does not do

It never publishes (except Sparkplug B Rebirth requests, only if `sparkplug.allowRebirthRequests` is on), never writes anything to disk (except the temporary Windows key container described in [Client certificates](#client-certificates)), and logs payloads only at `Debug` level.

## 12. Connection states and reconnection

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

## 13. Quality and status

| Status | Quality | Meaning |
| --- | --- | --- |
| `Good` | Good | A value arrived and was converted, and it is recent. |
| `UncertainStale` | Uncertain | The last value is older than `staleAfterMs`. The value is still returned. |
| `BadNoData` | Bad | Nothing has arrived on the topic yet. |
| `BadInvalidJson` | Bad | The variable has a `jsonPath` but the payload is not JSON. |
| `BadPathNotFound` | Bad | The `jsonPath` is not in the payload. |
| `BadNullValue` | Bad | The value is JSON `null`, or the Sparkplug metric is null. |
| `BadTypeMismatch` | Bad | The value cannot be converted to the `dataType`. `Error` shows the text. |
| `BadSubscriptionRejected` | Bad | The broker refused the subscription, usually an access rule. |
| `BadNodeOffline` | Bad | Sparkplug B: the edge node went offline (`NDEATH`). Also for its devices' variables. |
| `BadDeviceOffline` | Bad | Sparkplug B: the device went offline (`DDEATH`). |
| `BadWaitingForBirth` | Bad | Sparkplug B: metrics arrive by alias, and the driver connected after the BIRTH that names them (see [Starting after the BIRTH](#starting-after-the-birth)). |

"Recent" is measured from the time the message **arrived**, not from the time inside the payload, so a device with a wrong clock does not make its values look old.

## 14. Logging

Pass an `ILoggerFactory` to `MqttDriverFactory.Create`; the application decides where messages go. Without one, nothing is logged.

| Level | What |
| --- | --- |
| Information | Connecting, connected, disconnected, stations registered, browse start and end. |
| Warning | Connection lost, failed reconnection, refused subscription, insecure settings (TLS off, untrusted certificates allowed), expired client certificate, failed token renewal, discovery reaching `maxStations`. Sparkplug B: node or device offline, metrics waiting for a BIRTH, sequence gaps, invalid payloads, refused Rebirth requests. |
| Debug | Every message with its payload, and every conversion problem. **Payloads may contain sensitive data: do not enable Debug in production unless needed.** |

## 15. The sample program

`samples/MqttDriver.Sample` uses the driver like an application would. With the test server running on the same PC:

```bash
# Read three stations twice; new values are shown as they arrive
dotnet run --project samples/MqttDriver.Sample -- read examples/config.json examples/stations/EST01.json examples/stations/EST02.json examples/stations/EST03.json --reads 2

# Read the stations of a template (the listed one plus those discovery finds)
dotnet run --project samples/MqttDriver.Sample -- read examples/config.json examples/templates/TextStation.json --reads 2

# Print the topic tree under plant/, and the proposed templates as JSON
dotnet run --project samples/MqttDriver.Sample -- browse examples/config.json

# Encrypt a password with DPAPI (Windows)
dotnet run --project samples/MqttDriver.Sample -- protect
```

## 16. Troubleshooting

| Symptom | Likely cause |
| --- | --- |
| `ConnectAsync` fails with a timeout | Wrong host or port, firewall, or TLS on/off not matching the broker's port. |
| Connected, but every variable stays `BadNoData` | The topics are not retained and nothing was published yet, or the topic is spelled differently (topics are case-sensitive). Use `BrowseAsync` to see the real topics. |
| `BadSubscriptionRejected` | The broker's access rules do not let this user read that topic. |
| Sparkplug variables stay `BadNoData` | `groupId`, `edgeNodeId`, `deviceId` or `metric` do not match what the node publishes (all case-sensitive), or the metric belongs to the node and not the device (or the other way round). Browse `spBv1.0/#` to see the topics. |
| Sparkplug variables show `BadWaitingForBirth` | The driver connected after the node's BIRTH and the node sends values by alias. They are read after the next BIRTH, when the node or device restarts. |
| "sequence jumped" warnings | Sparkplug messages were lost between the node and the driver: an overloaded broker or network, or QoS 0 messages dropped. |
| Some values are missing after a burst of messages | The broker dropped messages from the driver's queue (Mosquitto: `max_queued_messages`, 1000 by default; many brokers have a similar limit per client). Raise the limit on the broker, and keep `ValueChanged` handlers short. |
| The driver keeps disconnecting and reconnecting | Another client uses the same `clientId`. |
| `BadTypeMismatch` on numbers | The payload uses a comma as decimal separator, or the value has decimals and the type is `Int32`/`Int64`. |
| `MqttBrokerRefusedException: BadUserNameOrPassword` | Wrong user name, password or token. With a JWT: wrong audience or issuer for this broker, or the token's signature is not trusted by the broker. |
| `AzureSas` refused with `BadUserNameOrPassword` or `NotAuthorized` | `clientId` is not the device id, `userName` does not match the hub and device, `resourceUri` is for another device, or the key is not the device's (or policy's) current key. Check that the PC's clock is right: the token's expiry is computed from it. |
| `BadAuthenticationMethod` | The broker does not support `enhanced.method`, or the name is spelled differently (it is case-sensitive). |
| `ChallengeNotSupported` | The broker's method needs several steps (a challenge); the driver only supports single-step methods. |
| Event Grid refuses an `OAUTH2-JWT` token | Wrong audience (must be `https://eventgrid.azure.net/`), the identity lacks the subscriber role on the namespace, or the namespace does not have Entra ID authentication enabled. |
| "The token expired at ..." | The token source still has an old token. Renew it at the source, or check the clocks of the PC and the identity provider. |
| Mutual TLS: the connection closes during the handshake | The broker does not trust the client certificate (wrong CA, not registered or not active in AWS IoT), or its policy does not allow this `clientId`. |
| AWS IoT on port 443 fails right away | `tls.alpnProtocols` must be `["x-amzn-mqtt-ca"]` on port 443. |
| WebSocket connection refused with HTTP 404 | `broker.webSocketPath` does not match the broker's endpoint. |
| TLS fails with a certificate error | The broker certificate is not trusted (set `caCertificatePath`) or its name does not match `broker.host`. |
| A Dpapi password cannot be decrypted | It was created on another PC or by another Windows user. Create it again where the driver runs, or use `LocalMachine`. |
| A browse stops with `MaxTopicsReached` | The root is too wide for the limit. Browse a narrower root. |
| A browse proposes no template | The stations have different topics, fewer than `minTemplateStations` share variables, or the stations did not publish during the browse (raise `listenMs`). |
| Discovery creates no station | Discovery is off, the topic pattern does not match the real topics, `include`/`exclude` leave the names out, or the stations have not published yet (topics not retained). Browse the root to compare. |
| "reached discovery.maxStations" in the log | The broker has more stations than `maxStations`. Raise it, or narrow `include`. |
