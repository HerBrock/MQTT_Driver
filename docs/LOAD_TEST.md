# Load test

The load test checks that the driver keeps up with a plant of the expected size: **150 stations × 200 variables = 30,000 variables**. It lives in `tests/MqttDriver.LoadTest` and needs no external broker: it starts one inside the process.

## How to run it

```bash
dotnet run -c Release --project tests/MqttDriver.LoadTest
```

| Option | Default | Meaning |
| --- | --- | --- |
| `--scenario` | `all` | `topics`, `json`, `sparkplug` or `all` (the three, one after another). |
| `--stations` | 150 | Number of stations. |
| `--variables` | 200 | Variables per station (a multiple of 20). |
| `--rate` | 3000 | Messages per second in the steady phase. |
| `--seconds` | 20 | Length of the steady phase. |
| `--burst` | 50000 | Messages in the burst phase. |
| `--broker` | (in-process) | `host:port` of a real broker, without TLS or authentication, for example the test server's Mosquitto. |

The program prints the measures and ends with exit code 1 if a scenario fails. GitHub Actions runs a short version (30 × 100 variables) on every pull request, so it always builds and runs; the full run is done by hand before each release.

## What it does

Three kinds of plant, the usual ways devices publish:

| Scenario | Topics | Payload | Values per message |
| --- | --- | --- | --- |
| `topics` | one per variable: `load/st001/v000` | a number as text | 1 |
| `json` | ten per station: `load/st001/g00` | a JSON object with 20 fields, read with `jsonPath` | 20 |
| `sparkplug` | Sparkplug B, 3 edge nodes of 50 devices: `spBv1.0/load/DDATA/line0/st001` | protobuf, 20 metrics by alias (after the BIRTH) | 20 |

For each scenario:

1. **Register and connect.** All stations with `AddStationsAsync`, then `ConnectAsync`, which subscribes to all their topics. For comparison it also times registering them one by one with `AddStationAsync`.
2. **Startup.** One value for every variable (Sparkplug: the BIRTH messages), and waits until all 30,000 are Good.
3. **Steady phase.** `--rate` messages per second for `--seconds`. Each value is the time it was published, so `ValueChanged` gives the latency of every single value, from the publisher through the broker to the driver's event.
4. **Burst.** `--burst` messages as fast as the publisher can, until the driver has every value.
5. **Reads.** `ReadStationAsync` of every station, ten times.
6. **Memory.** Managed memory used by the driver and its cache (measured before and after creating the driver), and the working set of the whole process (which also holds the broker and the publisher).

A scenario passes if no value is lost, every variable is Good at the end, and the 99th percentile of latency is under 1 second. The publisher uses QoS 1, like the driver's subscriptions.

## Results

2026-12-14, version 0.5.3, cloud Linux machine with 4 CPUs and 16 GB, .NET 10.0, default options:

| | topics | json | sparkplug |
|---|---:|---:|---:|
| Variables | 30,000 | 30,000 | 30,000 |
| Variables per message | 1 | 20 | 20 |
| Register all stations, AddStationsAsync (ms) | 47 | 17 | 42 |
| Register one by one, AddStationAsync (ms) | 1,423 | 341 | 706 |
| Connect + subscribe (ms) | 177 | 4 | 2 |
| Startup until all Good (ms) | 1,679 | 114 | 134 |
| Steady rate (messages/s) | 3,000 | 3,000 | 3,000 |
| Steady updates received | 60,000 / 60,000 | 1,200,000 / 1,200,000 | 1,200,000 / 1,200,000 |
| Latency p50 (ms) | 0.7 | 0.9 | 1.0 |
| Latency p95 (ms) | 1.4 | 1.6 | 1.8 |
| Latency p99 (ms) | 2.0 | 2.2 | 2.5 |
| Latency max (ms) | 48.0 | 46.6 | 50.7 |
| Burst (messages/s) | 32,650 | 26,597 | 26,293 |
| Burst (values/s) | 32,650 | 531,938 | 525,868 |
| Read all stations (ms) | 1.3 | 1.4 | 1.2 |
| Managed memory, driver + cache (MB) | 24.6 | 19.8 | 21.1 |
| Working set, whole process (MB) | 238 | 260 | 243 |
| Result | pass | pass | pass |

### What they mean

- **The driver keeps up with far more than the plant needs.** 3,000 messages per second (60,000 values per second with 20 values per message) arrive without losses in about 1 ms. The highest values (around 50 ms) are single pauses of the garbage collector, not queues.
- **Bursts** are limited by the publisher and the in-process broker: the driver finished each burst about 50 ms after the last message was published.
- **Reading** a station only copies values from memory: all 150 stations take about 1.5 ms.
- **Memory**: about 20–25 MB for 30,000 variables.

### What the test found and changed

- Registering the stations one by one grew with the square of the plant: each new station rebuilt the routes of all the previous ones (1.4 s for 150 stations with one topic per variable). Added `AddStationsAsync`, which registers a whole plant with a single rebuild (about 50 ms), and made the Sparkplug part of the rebuild look at each station once instead of at every variable.
- Stations found by template discovery are still added one at a time, as they appear. With 150 stations this costs about 10 ms per station, once, when each one is found.

### Limits outside the driver

- **The broker's queue per client.** If the driver cannot read fast enough, the broker keeps the messages in a queue and, when it is full, drops them (Mosquitto: `max_queued_messages`, 1000 by default). The in-process broker of the test has a very large queue so that the driver is measured, not the broker. On the real broker, check this limit if values are missing after bursts.
- **`ValueChanged` handlers** run on the driver's receive thread. A slow handler slows everything; put the values in a queue and process them elsewhere.
- The real broker's message rate is not known yet. Once it is, run the test with `--broker` and `--rate` near the real values.
