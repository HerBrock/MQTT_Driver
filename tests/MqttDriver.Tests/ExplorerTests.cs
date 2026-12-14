using System.Buffers;
using System.Text;
using MqttDriver.Configuration;
using MqttDriver.Internal;

namespace MqttDriver.Tests;

public class ExplorerTests : IAsyncLifetime
{
    private TestBroker _broker = null!;

    public async Task InitializeAsync()
    {
        _broker = await TestBroker.StartAsync();
        await _broker.PublishAsync("plant/est01/temp", "21.5", retain: true);
        await _broker.PublishAsync("plant/est01/run", "true", retain: true);
        await _broker.PublishAsync("plant/est02/data", """{ "pressure": 1.2, "motor": { "rpm": 1450 }, "flow rate": 3 }""", retain: true);
        await _broker.PublishAsync("other/x", "1", retain: true);
    }

    public async Task DisposeAsync() => await _broker.DisposeAsync();

    private async Task<IMqttDriver> Connected(Action<ExplorerOptions>? change = null)
    {
        var driver = MqttDriverFactory.Create(_broker.Config(c =>
        {
            c.Explorer.DefaultRootTopic = "plant/";
            c.Explorer.ListenMs = 500;
            change?.Invoke(c.Explorer);
        }));
        await driver.ConnectAsync();
        return driver;
    }

    private static TopicNode Find(TopicNode node, string topic) =>
        node.Topic == topic ? node : node.Children.Select(c => FindOrNull(c, topic)).First(n => n is not null)!;

    private static TopicNode? FindOrNull(TopicNode node, string topic) =>
        node.Topic == topic ? node : node.Children.Select(c => FindOrNull(c, topic)).FirstOrDefault(n => n is not null);

    [Fact]
    public async Task Builds_the_tree_under_the_default_root()
    {
        await using var driver = await Connected();
        var result = await driver.BrowseAsync();

        Assert.Equal("plant", result.RootTopic);
        Assert.Equal(BrowseStopReason.TimeElapsed, result.StopReason);
        Assert.Equal(3, result.TopicCount);
        Assert.Equal(["est01", "est02"], result.Root.Children.Select(c => c.Name));
        Assert.Null(FindOrNull(result.Root, "other/x"));

        var temp = Find(result.Root, "plant/est01/temp");
        Assert.True(temp.HasMessages);
        Assert.True(temp.Retained);
        Assert.Equal(PayloadKind.Number, temp.Kind);
        Assert.Equal("21.5", temp.SamplePayload);
        Assert.Equal(PayloadKind.Boolean, Find(result.Root, "plant/est01/run").Kind);

        var est01 = Find(result.Root, "plant/est01");
        Assert.False(est01.HasMessages); // only a level, nobody publishes on it
    }

    [Fact]
    public async Task Json_payload_lists_its_paths()
    {
        await using var driver = await Connected();
        var data = Find((await driver.BrowseAsync("plant/est02")).Root, "plant/est02/data");

        Assert.Equal(PayloadKind.JsonObject, data.Kind);
        Assert.Equal(["$.pressure", "$.motor.rpm", "$['flow rate']"], data.JsonPaths);
        // Every path can be used as is in a station.
        Assert.All(data.JsonPaths, p => Assert.True(JsonPath.TryParse(p, out _, out _)));
    }

    [Fact]
    public async Task Live_messages_are_counted()
    {
        await using var driver = await Connected(o => o.ListenMs = 1_500);
        var browse = driver.BrowseAsync();
        await Task.Delay(500);
        await _broker.PublishAsync("plant/est03/level", "2");
        await _broker.PublishAsync("plant/est03/level", "3");

        var result = await browse;
        var level = Find(result.Root, "plant/est03/level");
        Assert.Equal(2, level.MessageCount);
        Assert.False(level.Retained);
        Assert.Equal("3", level.SamplePayload);
    }

    [Fact]
    public async Task Stops_at_max_topics()
    {
        await using var driver = await Connected(o => { o.MaxTopics = 2; o.ListenMs = 10_000; });
        var result = await driver.BrowseAsync();
        Assert.Equal(BrowseStopReason.MaxTopicsReached, result.StopReason);
        Assert.Equal(2, result.TopicCount);
        Assert.True(result.Duration < TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task Stops_at_max_messages()
    {
        await using var driver = await Connected(o => { o.MaxMessages = 1; o.ListenMs = 10_000; });
        var result = await driver.BrowseAsync();
        Assert.Equal(BrowseStopReason.MaxMessagesReached, result.StopReason);
        Assert.Equal(1, result.MessagesReceived);
    }

    [Fact]
    public async Task Max_depth_cuts_the_tree()
    {
        await using var driver = await Connected(o => o.MaxDepth = 1);
        var result = await driver.BrowseAsync();
        var est01 = Find(result.Root, "plant/est01");
        Assert.Empty(est01.Children);
        Assert.True(est01.HasDeeperTopics);
        Assert.Equal(0, result.TopicCount);
    }

    [Fact]
    public async Task Sample_is_cut()
    {
        await using var driver = await Connected(o => o.MaxSamplePayloadBytes = 10);
        var data = Find((await driver.BrowseAsync()).Root, "plant/est02/data");
        Assert.Equal(10, data.SamplePayload!.Length);
        Assert.True(data.SampleTruncated);
        Assert.NotEmpty(data.JsonPaths); // the paths come from the whole payload, not the sample
    }

    [Fact]
    public async Task Full_scan_needs_permission()
    {
        await using var driver = await Connected();
        await Assert.ThrowsAsync<ArgumentException>(() => driver.BrowseAsync(""));

        await using var allowed = await Connected(o => o.AllowFullBrokerScan = true);
        var result = await allowed.BrowseAsync("");
        Assert.Equal(["other", "plant"], result.Root.Children.Select(c => c.Name));
    }

    [Fact]
    public async Task Without_default_root_a_root_is_required()
    {
        await using var driver = await Connected(o => o.DefaultRootTopic = null);
        await Assert.ThrowsAsync<ArgumentException>(() => driver.BrowseAsync());
        await Assert.ThrowsAsync<ArgumentException>(() => driver.BrowseAsync("plant/+"));
    }

    [Fact]
    public async Task Refused_browse_subscription_throws_and_leaves_the_driver_working()
    {
        _broker.Forbid("plant/#");
        await using var driver = await Connected();
        await Assert.ThrowsAsync<InvalidOperationException>(() => driver.BrowseAsync());
        Assert.Equal(DriverState.Connected, driver.State);
    }

    [Fact]
    public async Task Browse_unsubscribes_and_does_not_touch_the_cache()
    {
        await using var driver = await Connected();
        await driver.BrowseAsync();
        await Task.Delay(100);
        Assert.DoesNotContain("plant/#", _broker.Subscriptions);
        Assert.Empty(driver.Stations);
    }

    [Fact]
    public async Task Browse_needs_a_connection()
    {
        await using var driver = MqttDriverFactory.Create(_broker.Config(c => c.Explorer.DefaultRootTopic = "plant"));
        await Assert.ThrowsAsync<DriverNotConnectedException>(() => driver.BrowseAsync());
    }

    [Theory]
    [InlineData("", PayloadKind.Empty)]
    [InlineData("  ", PayloadKind.Empty)]
    [InlineData("12.5", PayloadKind.Number)]
    [InlineData("false", PayloadKind.Boolean)]
    [InlineData("AUTO", PayloadKind.Text)]
    [InlineData("{\"a\":1}", PayloadKind.JsonObject)]
    [InlineData("[1,2]", PayloadKind.JsonArray)]
    [InlineData("{not json", PayloadKind.Text)]
    public void Payload_kind_is_guessed(string payload, PayloadKind expected) =>
        Assert.Equal(expected, TopicExplorer.Analyse(Encoding.UTF8.GetBytes(payload), complete: true).Kind);

    [Fact]
    public void Invalid_utf8_is_binary() =>
        Assert.Equal(PayloadKind.Binary, TopicExplorer.Analyse(new byte[] { 0x08, 0xFF, 0xFE, 0x10 }, complete: true).Kind);

    [Fact]
    public void Sample_is_not_cut_in_the_middle_of_a_character()
    {
        var explorer = new TopicExplorer("a", new ExplorerOptions { MaxSamplePayloadBytes = 2 });
        explorer.OnMessage("a/b", new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes("añb")), false); // 'ñ' is 2 bytes
        var node = explorer.BuildTree().Children.Single();
        Assert.Equal("a", node.SamplePayload);
    }
}
