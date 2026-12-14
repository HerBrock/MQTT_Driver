using MqttDriver.Configuration;
using MqttDriver.Internal;

namespace MqttDriver.Tests;

// The registry alone, without a broker: sizes like the real plant.
public class TemplateRegistryTests
{
    [Fact]
    public void Discovery_handles_150_stations_of_200_variables()
    {
        var template = new TemplateDefinition
        {
            TemplateId = "Big",
            Variables = Enumerable.Range(0, 200)
                .Select(i => new VariableDefinition { Name = $"Tag{i}", Topic = $"plant/{{station}}/tag{i}", DataType = VariableDataType.Double })
                .ToList(),
            Discovery = { Enabled = true }
        };
        ConfigLoader.Validate(template);

        var registry = new StationRegistry(60_000);
        var (added, _) = registry.AddTemplate(template);
        Assert.Equal(200, added.Count);

        var watch = System.Diagnostics.Stopwatch.StartNew();
        for (var s = 0; s < 150; s++)
        for (var v = 0; v < 200; v++)
        {
            var topic = $"plant/st{s:000}/tag{v}";
            if (registry.Route(topic).Length == 0)
                registry.TryDiscover(topic);
        }
        watch.Stop();

        Assert.Equal(150, registry.StationIds.Count);
        Assert.Equal(200, registry.Subscriptions.Count);
        Assert.Single(registry.Route("plant/st149/tag199"));
        Console.WriteLine($"30,000 topics routed and 150 stations discovered in {watch.ElapsedMilliseconds} ms");
    }
}
