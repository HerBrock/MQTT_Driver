// Small console program that uses the driver the same way a real application would.
//
// Read mode: registers stations and templates (any mix of files) and reads every station a few times.
// New values, and stations found by template discovery, are also shown as they arrive.
//   dotnet run --project samples/MqttDriver.Sample -- read <config.json> <station or template.json> [more...] [--reads 5] [--interval 2000]
//   dotnet run --project samples/MqttDriver.Sample -- read examples/config.json examples/stations/EST01.json examples/stations/EST02.json
//   dotnet run --project samples/MqttDriver.Sample -- read examples/config.json examples/templates/TextStation.json
//
// Browse mode: prints the topic tree under a root topic (or under explorer.defaultRootTopic),
// and the templates the explorer proposes, as JSON ready to save in a file.
//   dotnet run --project samples/MqttDriver.Sample -- browse <config.json> [rootTopic]
//   dotnet run --project samples/MqttDriver.Sample -- browse examples/config.json
//
// Protect mode (Windows): encrypts a password with DPAPI, to paste into the configuration JSON.
//   dotnet run --project samples/MqttDriver.Sample -- protect

using Microsoft.Extensions.Logging;
using MqttDriver;
using MqttDriver.Configuration;

if (args.Length < 1)
{
    Console.WriteLine("Usage:");
    Console.WriteLine("  read    <config.json> <station or template.json> [more...] [--reads 5] [--interval 2000]");
    Console.WriteLine("  browse  <config.json> [rootTopic]");
    Console.WriteLine("  protect                (Windows: encrypt a password with DPAPI)");
    return 1;
}

// The application decides where log messages go. Here: the console.
using var loggerFactory = LoggerFactory.Create(b => b
    .AddSimpleConsole(o => o.SingleLine = true)
    .SetMinimumLevel(LogLevel.Information));

try
{
    if (args[0] == "protect")
        return Protect();

    if (args.Length < 2)
        throw new ArgumentException("The configuration JSON file is required.");

    // 1. Load the configuration. If something is wrong, DriverConfigException lists every error.
    var config = ConfigLoader.LoadDriverConfig(args[1]);

    // 2. Create the driver.
    await using var driver = MqttDriverFactory.Create(config, loggerFactory);
    driver.StateChanged += (_, state) => Console.WriteLine($"  [state] {state}");

    // 3. Do the work for the chosen mode.
    switch (args[0])
    {
        case "read":
            await ReadAsync(driver, args[2..]);
            break;
        case "browse":
            await driver.ConnectAsync();
            await BrowseAsync(driver, args.Length > 2 ? args[2] : null);
            break;
        default:
            throw new ArgumentException($"Unknown mode '{args[0]}'. Use read, browse or protect.");
    }

    // 4. Disconnect (DisposeAsync would also do it at the end of the "await using" block).
    await driver.DisconnectAsync();
    return 0;
}
catch (DriverConfigException ex)
{
    Console.Error.WriteLine(ex.Message);
    return 2;
}
catch (Exception ex)
{
    Console.Error.WriteLine($"Error: {ex.Message}");
    return 3;
}

static async Task ReadAsync(IMqttDriver driver, string[] args)
{
    var files = args.TakeWhile(a => !a.StartsWith("--")).ToList();
    if (files.Count == 0)
        throw new ArgumentException("Read mode needs at least one station or template JSON file.");
    var reads = Option(args, "--reads", 5);
    var intervalMs = Option(args, "--interval", 2000);

    // Register stations and templates before connecting, so the retained values arrive right after connecting.
    // A file with "templateId" is a template; any other is a station.
    // All the stations go in one call: much faster than one call per station when there are many.
    foreach (var file in files.Where(IsTemplate))
        await driver.AddTemplateAsync(ConfigLoader.LoadTemplate(file));
    await driver.AddStationsAsync(files.Where(f => !IsTemplate(f)).Select(ConfigLoader.LoadStation));

    // Stations found by discovery, and values as they arrive (the push side of MQTT).
    driver.StationDiscovered += (_, e) =>
        Console.WriteLine($"  [discovered] {e.Station.StationId} (template {e.TemplateId}, {e.Station.Variables.Count} variables)");
    driver.ValueChanged += (_, e) =>
        Console.WriteLine($"  [new] {e.StationId}.{e.Value.Name} = {e.Value.Value} ({e.Value.Status})");

    await driver.ConnectAsync();

    // Reads from the cache (the "poll" side). In a real application, the application decides when to read.
    for (var i = 1; i <= reads; i++)
    {
        await Task.Delay(intervalMs);
        foreach (var stationId in driver.Stations.Order(StringComparer.Ordinal))
        {
            StationReadResult result;
            try
            {
                result = await driver.ReadStationAsync(stationId);
            }
            catch (DriverNotConnectedException ex)
            {
                Console.WriteLine($"Read {i}/{reads} skipped: {ex.Message}");
                break;
            }

            Console.WriteLine($"Read {i}/{reads} of {result.StationId} at {result.ReadAtUtc:HH:mm:ss.fff} UTC");
            foreach (var v in result.Values)
                Console.WriteLine($"  {v.Name,-14} = {Format(v.Value),-26} {v.Quality,-9} {v.Status,-24} {v.SourceTimestamp:HH:mm:ss}");
        }
    }
}

static bool IsTemplate(string file)
{
    var options = new System.Text.Json.JsonDocumentOptions { CommentHandling = System.Text.Json.JsonCommentHandling.Skip, AllowTrailingCommas = true };
    try
    {
        using var json = System.Text.Json.JsonDocument.Parse(File.ReadAllText(file), options);
        return json.RootElement.ValueKind == System.Text.Json.JsonValueKind.Object
               && json.RootElement.EnumerateObject().Any(p => p.Name.Equals("templateId", StringComparison.OrdinalIgnoreCase));
    }
    catch (Exception ex) when (ex is System.Text.Json.JsonException or IOException)
    {
        return false; // LoadStation reports the problem with the file
    }
}

static async Task BrowseAsync(IMqttDriver driver, string? root)
{
    var result = await driver.BrowseAsync(root);
    Console.WriteLine($"Browsed '{result.RootTopic}' for {result.Duration.TotalSeconds:0.0} s: " +
                      $"{result.TopicCount} topics, {result.MessagesReceived} messages, stopped by {result.StopReason}");
    Print(result.Root, 0);

    // Templates the explorer proposes: ready to save as a file and use in read mode, or to register with AddTemplateAsync.
    foreach (var suggestion in result.SuggestedTemplates)
    {
        Console.WriteLine();
        Console.WriteLine($"Proposed template '{suggestion.Template.TemplateId}': {suggestion.StationValues.Count} stations, " +
                          $"{suggestion.Template.Variables.Count} variables, {suggestion.TopicsCovered} topics" +
                          (suggestion.IncompleteStations.Count > 0 ? $"; incomplete: {string.Join(", ", suggestion.IncompleteStations)}" : ""));
        Console.WriteLine(ConfigLoader.ToJson(suggestion.Template));
    }

    // Levels are shown as [+]; topics with data as "-", with their kind, a sample and, for JSON, the paths inside.
    static void Print(TopicNode node, int indent)
    {
        var pad = new string(' ', indent * 2);
        var marker = node.HasMessages ? "-  " : "[+]";
        var details = node.HasMessages
            ? $" : {node.Kind}{(node.Retained ? ", retained" : "")}, {node.MessageCount} msg, sample {Format(node.SamplePayload)}{(node.SampleTruncated ? "..." : "")}"
            : "";
        Console.WriteLine($"{pad}{marker} {(node.Name.Length == 0 ? "(broker)" : node.Name)}{details}   ({node.Topic})");
        foreach (var path in node.JsonPaths)
            Console.WriteLine($"{pad}      {path}");
        if (node.HasDeeperTopics)
            Console.WriteLine($"{pad}    ... more levels below (explorer.maxDepth)");
        foreach (var child in node.Children)
            Print(child, indent + 1);
    }
}

static int Protect()
{
    Console.Write("Password to encrypt: ");
    var password = ReadHidden();
    var blob = SecretProtector.Protect(password);
    Console.WriteLine("Paste this into authentication.password (works only on this PC and for this Windows user):");
    Console.WriteLine($$"""{ "source": "Dpapi", "value": "{{blob}}" }""");
    return 0;
}

// Reads a line without showing it on screen.
static string ReadHidden()
{
    var text = new System.Text.StringBuilder();
    while (true)
    {
        var key = Console.ReadKey(intercept: true);
        if (key.Key == ConsoleKey.Enter)
            break;
        if (key.Key == ConsoleKey.Backspace && text.Length > 0)
            text.Length--;
        else if (!char.IsControl(key.KeyChar))
            text.Append(key.KeyChar);
    }
    Console.WriteLine();
    return text.ToString();
}

static string Format(object? value) => value switch
{
    null => "null",
    DateTime dt => dt.ToString("O"),
    string s when s.Length > 40 => s[..40],
    _ => Convert.ToString(value, System.Globalization.CultureInfo.InvariantCulture) ?? ""
};

static int Option(string[] args, string name, int fallback)
{
    var i = Array.IndexOf(args, name);
    return i >= 0 && i + 1 < args.Length ? int.Parse(args[i + 1]) : fallback;
}
