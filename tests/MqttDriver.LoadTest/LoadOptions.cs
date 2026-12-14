using System.Globalization;

namespace MqttDriver.LoadTest;

internal sealed record LoadOptions(string Scenario, int Stations, int Variables, int Rate, int Seconds, int Burst, string? Broker)
{
    public static LoadOptions Parse(string[] args)
    {
        string Get(string name, string fallback)
        {
            var i = Array.IndexOf(args, "--" + name);
            return i >= 0 && i + 1 < args.Length ? args[i + 1] : fallback;
        }
        int Int(string name, int fallback) => int.Parse(Get(name, fallback.ToString(CultureInfo.InvariantCulture)), CultureInfo.InvariantCulture);

        var options = new LoadOptions(Get("scenario", "all"), Int("stations", 150), Int("variables", 200),
            Int("rate", 3000), Int("seconds", 20), Int("burst", 50_000), args.Contains("--broker") ? Get("broker", "") : null);
        if (options.Scenario is not ("all" or "topics" or "json" or "sparkplug"))
            throw new ArgumentException("--scenario must be topics, json, sparkplug or all");
        return options;
    }
}
