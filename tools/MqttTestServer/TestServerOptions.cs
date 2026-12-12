namespace MqttTestServer;

/// <summary>Opciones de línea de comandos del servidor de pruebas.</summary>
internal sealed class TestServerOptions
{
    public int Port { get; private set; } = 1883;
    public int IntervalMs { get; private set; } = 2000;
    public bool Simulate { get; private set; } = true;
    public bool Verbose { get; private set; }
    public int RunSeconds { get; private set; }

    public static TestServerOptions? Parse(string[] args)
    {
        var o = new TestServerOptions();
        for (var i = 0; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--port" when i + 1 < args.Length && int.TryParse(args[i + 1], out var p) && p is > 0 and < 65536:
                    o.Port = p; i++; break;
                case "--interval" when i + 1 < args.Length && int.TryParse(args[i + 1], out var ms) && ms >= 100:
                    o.IntervalMs = ms; i++; break;
                case "--run-seconds" when i + 1 < args.Length && int.TryParse(args[i + 1], out var s) && s > 0:
                    o.RunSeconds = s; i++; break;
                case "--no-sim":
                    o.Simulate = false; break;
                case "--verbose":
                    o.Verbose = true; break;
                default:
                    return null;
            }
        }
        return o;
    }

    public static void PrintHelp()
    {
        Console.WriteLine("""
            Servidor MQTT de pruebas (broker + simulador)

              --port <n>          Puerto del broker. Por defecto 1883.
              --interval <ms>     Cada cuánto publica el simulador. Por defecto 2000, mínimo 100.
              --no-sim            Solo el broker, sin simulador.
              --verbose           Muestra cada mensaje que pasa por el broker.
              --run-seconds <n>   Prueba automática: corre n segundos, verifica que lleguen datos y sale.
            """);
    }
}
