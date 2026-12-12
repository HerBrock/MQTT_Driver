using System.Globalization;
using System.Text;
using System.Text.Json;
using MQTTnet;
using MQTTnet.Protocol;

namespace MqttTestServer;

/// <summary>
/// Cliente MQTT que publica datos de tres estaciones simuladas, cada una con un formato de payload distinto,
/// para que el driver aprenda a leer todos:
///   EST01: texto plano, un topic por variable, retenido.
///   EST02: un JSON con varias variables en un solo topic, sin retener.
///   EST03: un JSON con un solo valor, unidad y timestamp, retenido y lento (cada 5 intervalos).
/// Además deja un Last Will: si el simulador se cae, el broker publica "offline" en planta/simulador/estado.
/// </summary>
internal sealed class Simulator(string host, int port, int intervalMs)
{
    private const string StatusTopic = "planta/simulador/estado";

    // Los números siempre con punto decimal, sin importar la configuración regional de Windows.
    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    public async Task RunAsync(CancellationToken ct)
    {
        var factory = new MqttClientFactory();
        using var client = factory.CreateMqttClient();

        var options = factory.CreateClientOptionsBuilder()
            .WithTcpServer(host, port)
            .WithClientId("simulador")
            .WithCleanSession(true)
            .WithKeepAlivePeriod(TimeSpan.FromSeconds(10))
            .WithWillTopic(StatusTopic)
            .WithWillPayload(Encoding.UTF8.GetBytes("offline"))
            .WithWillRetain(true)
            .WithWillQualityOfServiceLevel(MqttQualityOfServiceLevel.AtLeastOnce)
            .Build();

        try
        {
            await client.ConnectAsync(options, ct);
            await client.PublishStringAsync(StatusTopic, "online", MqttQualityOfServiceLevel.AtLeastOnce, retain: true, ct);
            Program.Log("sim", "publicando EST01 (texto), EST02 (JSON multi) y EST03 (JSON simple)");

            var random = new Random(1);
            var start = DateTime.UtcNow;
            for (long tick = 0; !ct.IsCancellationRequested; tick++)
            {
                var t = (DateTime.UtcNow - start).TotalSeconds;
                var ts = DateTime.UtcNow.ToString("O", Inv);

                // EST01: texto plano, QoS 1, retenido. Un topic por variable.
                await Pub(client, "planta/est01/temperatura", (20 + 5 * Math.Sin(t / 30)).ToString("F2", Inv), retain: true, ct);
                await Pub(client, "planta/est01/contador", tick.ToString(Inv), retain: true, ct);
                await Pub(client, "planta/est01/marcha", (tick / 10 % 2 == 0) ? "true" : "false", retain: true, ct);
                await Pub(client, "planta/est01/modo", (tick / 15 % 2 == 0) ? "AUTO" : "MANUAL", retain: true, ct);

                // EST02: un JSON con varias variables, QoS 0, sin retener (quien se conecta espera al próximo).
                var est02 = JsonSerializer.Serialize(new
                {
                    ts,
                    presion = Math.Round(1.2 + random.NextDouble() * 0.3, 3),
                    caudal = Math.Round(45 + 10 * Math.Sin(t / 20), 1),
                    alarma = tick % 25 is >= 20,
                });
                await client.PublishStringAsync("planta/est02/datos", est02, MqttQualityOfServiceLevel.AtMostOnce, retain: false, ct);

                // EST03: un valor con unidad y timestamp, QoS 1, retenido, cada 5 intervalos.
                if (tick % 5 == 0)
                {
                    var est03 = JsonSerializer.Serialize(new { value = Math.Round(3 + Math.Sin(t / 60), 2), unit = "m", ts });
                    await Pub(client, "planta/est03/nivel", est03, retain: true, ct);
                }

                await Task.Delay(intervalMs, ct);
            }
        }
        catch (OperationCanceledException)
        {
            // fin normal
        }
        catch (Exception ex)
        {
            Program.Log("sim", $"error: {ex.Message}");
            return;
        }

        // Despedida limpia: publicamos "offline" nosotros mismos (el Last Will solo se usa si nos caemos).
        if (client.IsConnected)
        {
            await client.PublishStringAsync(StatusTopic, "offline", MqttQualityOfServiceLevel.AtLeastOnce, retain: true);
            await client.DisconnectAsync(new MqttClientDisconnectOptions());
        }
        Program.Log("sim", "detenido.");
    }

    private static Task Pub(IMqttClient client, string topic, string payload, bool retain, CancellationToken ct) =>
        client.PublishStringAsync(topic, payload, MqttQualityOfServiceLevel.AtLeastOnce, retain, ct);
}
