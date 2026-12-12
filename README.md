# MQTT_Driver

Driver to connect to an MQTT broker. Work in progress.

## Test server

`tools/MqttTestServer` runs an MQTT broker and a station simulator in one .NET 10 console program, so no Docker is needed:

```powershell
dotnet run --project tools/MqttTestServer
```

See [docs/SERVIDOR_PRUEBAS.md](docs/SERVIDOR_PRUEBAS.md) (in Spanish) for the topics it publishes and how to explore them.
