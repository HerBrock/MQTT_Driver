using System.Collections.Concurrent;
using MQTTnet;
using MQTTnet.Protocol;

namespace MqttTestServer;

/// <summary>
/// Solo para --run-seconds: un cliente que se suscribe a planta/# y cuenta los mensajes por topic.
/// Sirve para comprobar en GitHub Actions que el broker y el simulador funcionan de punta a punta.
/// </summary>
internal sealed class SelfCheck(string host, int port) : IAsyncDisposable
{
    private static readonly string[] Expected =
    [
        "planta/simulador/estado",
        "planta/est01/temperatura",
        "planta/est01/contador",
        "planta/est01/marcha",
        "planta/est01/modo",
        "planta/est02/datos",
        "planta/est03/nivel",
    ];

    private readonly IMqttClient _client = new MqttClientFactory().CreateMqttClient();
    private readonly ConcurrentDictionary<string, int> _counts = new();

    public async Task StartAsync()
    {
        _client.ApplicationMessageReceivedAsync += e =>
        {
            _counts.AddOrUpdate(e.ApplicationMessage.Topic, 1, (_, n) => n + 1);
            return Task.CompletedTask;
        };

        var options = new MqttClientOptionsBuilder()
            .WithTcpServer(host, port)
            .WithClientId("autoprueba")
            .Build();

        await _client.ConnectAsync(options);
        await _client.SubscribeAsync("planta/#", MqttQualityOfServiceLevel.AtLeastOnce);
    }

    /// <summary>Imprime el resumen y devuelve 0 si llegaron todos los topics esperados.</summary>
    public int Report()
    {
        Program.Log("check", "mensajes recibidos por topic:");
        foreach (var (topic, n) in _counts.OrderBy(kv => kv.Key))
            Program.Log("check", $"  {topic}: {n}");

        var missing = Expected.Where(t => !_counts.ContainsKey(t)).ToList();
        if (missing.Count == 0)
        {
            Program.Log("check", "OK: llegaron todos los topics esperados.");
            return 0;
        }

        Program.Log("check", $"FALLO: faltan {string.Join(", ", missing)}");
        return 1;
    }

    public async ValueTask DisposeAsync()
    {
        if (_client.IsConnected)
            await _client.DisconnectAsync(new MqttClientDisconnectOptions());
        _client.Dispose();
    }
}
