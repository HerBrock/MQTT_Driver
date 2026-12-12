// Servidor MQTT de pruebas: un broker y un simulador de estaciones en un solo programa.
// Reemplaza a Docker + Mosquitto para probar el driver en Windows o Linux sin instalar nada más que .NET 10.
//
// Uso:
//   dotnet run --project tools/MqttTestServer                    -> broker en el puerto 1883 + simulador
//   dotnet run --project tools/MqttTestServer -- --no-sim        -> solo el broker
//   dotnet run --project tools/MqttTestServer -- --verbose       -> muestra cada mensaje publicado
//   dotnet run --project tools/MqttTestServer -- --port 1884 --interval 1000
//   dotnet run --project tools/MqttTestServer -- --run-seconds 8 -> prueba automática y sale (la usa GitHub Actions)

using MQTTnet;
using MQTTnet.Server;

namespace MqttTestServer;

internal static class Program
{
    private static async Task<int> Main(string[] args)
    {
        var options = TestServerOptions.Parse(args);
        if (options is null)
        {
            TestServerOptions.PrintHelp();
            return 1;
        }

        using var cts = new CancellationTokenSource();
        Console.CancelKeyPress += (_, e) =>
        {
            e.Cancel = true;   // no matar el proceso: cerrar ordenadamente
            cts.Cancel();
        };
        if (options.RunSeconds > 0)
            cts.CancelAfter(TimeSpan.FromSeconds(options.RunSeconds));

        // 1. El broker: escucha en todas las interfaces, sin usuario ni contraseña.
        var serverFactory = new MqttServerFactory();
        var serverOptions = serverFactory.CreateServerOptionsBuilder()
            .WithDefaultEndpoint()
            .WithDefaultEndpointPort(options.Port)
            .Build();

        using var server = serverFactory.CreateMqttServer(serverOptions);

        server.ClientConnectedAsync += e =>
        {
            Log("broker", $"cliente conectado: {e.ClientId}");
            return Task.CompletedTask;
        };
        server.ClientDisconnectedAsync += e =>
        {
            Log("broker", $"cliente desconectado: {e.ClientId} ({e.DisconnectType})");
            return Task.CompletedTask;
        };
        server.ClientSubscribedTopicAsync += e =>
        {
            Log("broker", $"{e.ClientId} se suscribió a '{e.TopicFilter.Topic}' (QoS {(int)e.TopicFilter.QualityOfServiceLevel})");
            return Task.CompletedTask;
        };
        if (options.Verbose)
        {
            server.InterceptingPublishAsync += e =>
            {
                var m = e.ApplicationMessage;
                Log("msg", $"{m.Topic} = {m.ConvertPayloadToString()}{(m.Retain ? "  [retain]" : "")}");
                return Task.CompletedTask;
            };
        }

        await server.StartAsync();
        Log("broker", $"escuchando en el puerto {options.Port}. Ctrl+C para salir.");

        // 2. El simulador: un cliente MQTT normal que publica datos de tres estaciones.
        Task simulatorTask = Task.CompletedTask;
        if (options.Simulate)
        {
            simulatorTask = new Simulator("localhost", options.Port, options.IntervalMs).RunAsync(cts.Token);
        }

        // 3. En modo prueba, un cliente se suscribe a todo y cuenta lo que llega.
        SelfCheck? check = null;
        if (options.RunSeconds > 0 && options.Simulate)
        {
            check = new SelfCheck("localhost", options.Port);
            await check.StartAsync();
        }

        try
        {
            await Task.Delay(Timeout.Infinite, cts.Token);
        }
        catch (OperationCanceledException)
        {
            // Ctrl+C o fin de --run-seconds
        }

        await simulatorTask;
        var exitCode = 0;
        if (check is not null)
        {
            exitCode = check.Report();
            await check.DisposeAsync();
        }

        await server.StopAsync();
        Log("broker", "detenido.");
        return exitCode;
    }

    private static readonly object ConsoleLock = new();

    public static void Log(string source, string text)
    {
        lock (ConsoleLock)
        {
            Console.WriteLine($"{DateTime.Now:HH:mm:ss} [{source}] {text}");
        }
    }
}
