using System.Text;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.Logging;
using MQTTnet;
using MQTTnet.Protocol;
using MqttDriver.Configuration;
using MqttDriver.Internal.Sparkplug;

namespace MqttDriver.Internal;

/// <summary>
/// Implementation of <see cref="IMqttDriver"/> on top of MQTTnet.
/// The application never sees this class directly; it uses the interface.
/// </summary>
internal sealed class MqttClientDriver : IMqttDriver
{
    // How many topics go in one SUBSCRIBE or UNSUBSCRIBE packet. Brokers accept many,
    // but smaller packets keep each request quick with tens of thousands of topics.
    private const int TopicsPerPacket = 100;

    private readonly DriverConfig _config;
    private readonly ILogger _logger;
    private readonly IMqttClient _client;
    private readonly StationRegistry _registry;
    private readonly SparkplugReceiver _sparkplug;
    private readonly string _clientId;

    // Only one Connect or Disconnect at a time.
    private readonly SemaphoreSlim _connectionLock = new(1, 1);

    // Only one subscribe/unsubscribe batch at a time, so a reconnection and an AddStation do not interleave.
    private readonly SemaphoreSlim _subscriptionLock = new(1, 1);

    private DriverState _state = DriverState.Disconnected;
    private MqttClientOptions? _options;
    private X509Certificate2? _clientCertificate;
    private volatile bool _stopping;

    // Only one browse at a time; _explorer is set while it listens.
    private readonly SemaphoreSlim _browseLock = new(1, 1);
    private volatile TopicExplorer? _explorer;

    // Reconnection runs in the background; DisconnectAsync cancels it.
    private readonly Lock _reconnectLock = new();
    private CancellationTokenSource? _reconnectCts;
    private Task _reconnectTask = Task.CompletedTask;

    // Secrets are read at every connection; the credentials holder gives MQTTnet the latest ones.
    private readonly SecretResolver _secrets;
    private readonly DriverCredentials _credentials = new();

    // JWT renewal: a reconnection with a new token shortly before the current one expires.
    private readonly Lock _renewLock = new();
    private CancellationTokenSource? _renewCts;
    private volatile bool _renewing;

    public MqttClientDriver(DriverConfig config, ILoggerFactory loggerFactory, SecretProvider? secretProvider = null)
    {
        _config = config;
        _secrets = new SecretResolver(secretProvider);
        _logger = loggerFactory.CreateLogger<MqttClientDriver>();
        _registry = new StationRegistry(config.Subscription.StaleAfterMs);
        _sparkplug = new SparkplugReceiver(_registry, _logger,
            config.Sparkplug.AllowRebirthRequests ? RequestRebirth : null, config.Sparkplug.RebirthMinIntervalMs);
        _clientId = string.IsNullOrWhiteSpace(config.ClientId) ? ClientOptionsFactory.DefaultClientId() : config.ClientId;

        _client = new MqttClientFactory().CreateMqttClient();
        _client.ApplicationMessageReceivedAsync += OnMessageReceived;
        _client.DisconnectedAsync += OnDisconnected;
    }

    public DriverState State => _state;
    public event EventHandler<DriverState>? StateChanged;
    public event EventHandler<ValueChangedEventArgs>? ValueChanged;
    public event EventHandler<StationDiscoveredEventArgs>? StationDiscovered;
    public IReadOnlyCollection<string> Stations => _registry.StationIds;
    public IReadOnlyCollection<string> Templates => _registry.TemplateIds;

    public StationDefinition? GetStation(string stationId)
    {
        ArgumentNullException.ThrowIfNull(stationId);
        return _registry.Find(stationId)?.Definition;
    }

    public async Task ConnectAsync(CancellationToken ct = default)
    {
        await _connectionLock.WaitAsync(ct);
        try
        {
            // Already connected (or reconnecting by itself): nothing to do.
            if (_state is DriverState.Connected or DriverState.Reconnecting)
                return;

            _stopping = false;
            SetState(DriverState.Connecting);
            _options ??= await BuildOptionsAsync(ct);
            WarnAboutWeakSecurity();

            _logger.LogInformation("Connecting to {Host}:{Port} as {ClientId}",
                _config.Broker.Host, _config.Broker.EffectivePort(_config.Tls.Enabled), _clientId);
            await ConnectCoreAsync(ct);

            SetState(DriverState.Connected);
            _logger.LogInformation("Connected; {Count} subscriptions", _registry.Subscriptions.Count);
        }
        catch
        {
            await CloseClientQuietly();
            SetState(DriverState.Disconnected);
            throw;
        }
        finally
        {
            _connectionLock.Release();
        }
    }

    public async Task DisconnectAsync(CancellationToken ct = default)
    {
        await _connectionLock.WaitAsync(ct);
        try
        {
            _stopping = true;
            StopRenewal();
            await StopReconnectingAsync();
            await CloseClientQuietly();
            if (_state != DriverState.Disconnected)
                _logger.LogInformation("Disconnected");
            SetState(DriverState.Disconnected);
        }
        finally
        {
            _connectionLock.Release();
        }
    }

    public async Task AddStationAsync(StationDefinition station, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(station);
        ConfigLoader.Validate(station);

        var (added, removed) = _registry.Add(station);
        _logger.LogInformation("Station {Station} registered: {Variables} variables, {New} new subscriptions",
            station.StationId, station.Variables.Count, added.Count);
        await ApplySubscriptionChangesAsync(added, removed, ct);
    }

    public async Task AddStationsAsync(IEnumerable<StationDefinition> stations, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(stations);
        var list = stations.ToList();
        foreach (var station in list)
        {
            ArgumentNullException.ThrowIfNull(station, nameof(stations));
            ConfigLoader.Validate(station);
        }

        var (added, removed) = _registry.AddRange(list);
        _logger.LogInformation("{Stations} stations registered: {Variables} variables, {New} new subscriptions",
            list.Count, list.Sum(s => s.Variables.Count), added.Count);
        await ApplySubscriptionChangesAsync(added, removed, ct);
    }

    public async Task AddTemplateAsync(TemplateDefinition template, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(template);
        ConfigLoader.Validate(template);

        var (added, removed) = _registry.AddTemplate(template);
        _logger.LogInformation(
            "Template {Template} registered: {Variables} variables, {Listed} listed stations, discovery {Discovery}, {New} new subscriptions",
            template.TemplateId, template.Variables.Count, template.Stations.Count,
            template.Discovery.Enabled ? "on" : "off", added.Count);
        await ApplySubscriptionChangesAsync(added, removed, ct);
    }

    public async Task RemoveTemplateAsync(string templateId, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(templateId);
        var removed = _registry.RemoveTemplate(templateId);
        await ApplySubscriptionChangesAsync([], removed, ct);
    }

    private async Task ApplySubscriptionChangesAsync(IReadOnlyCollection<string> added, IReadOnlyCollection<string> removed, CancellationToken ct)
    {
        if (!_client.IsConnected)
            return; // ConnectAsync and the reconnection subscribe to everything needed
        // Subscribe first: when an exact topic is replaced by a filter that covers it, no message is lost in between.
        await SubscribeAsync(added, ct);
        await UnsubscribeAsync(removed, ct);
    }

    public async Task RemoveStationAsync(string stationId, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(stationId);
        var removed = _registry.Remove(stationId);
        await ApplySubscriptionChangesAsync([], removed, ct);
    }

    public async Task<StationReadResult> ReadStationAsync(StationDefinition station, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(station);
        if (_state is DriverState.Disconnected or DriverState.Connecting)
            throw new DriverNotConnectedException(_state);

        var registered = _registry.Find(station.StationId);
        if (registered is null || registered.Signature != StationRegistry.SignatureOf(station))
        {
            await AddStationAsync(station, ct);
            registered = _registry.Find(station.StationId)!;
        }

        return Snapshot(registered);
    }

    public Task<StationReadResult> ReadStationAsync(string stationId, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(stationId);
        if (_state is DriverState.Disconnected or DriverState.Connecting)
            throw new DriverNotConnectedException(_state);

        var registered = _registry.Find(stationId)
                         ?? throw new KeyNotFoundException($"Station '{stationId}' is not registered.");
        return Task.FromResult(Snapshot(registered));
    }

    private static StationReadResult Snapshot(RegisteredStation station)
    {
        var now = DateTime.UtcNow;
        var values = station.Bindings.Select(b => b.ToValue(now)).ToList();
        return new StationReadResult(station.Definition.StationId, now, values);
    }

    public async Task<BrowseResult> BrowseAsync(string? rootTopic = null, CancellationToken ct = default)
    {
        var options = _config.Explorer;
        var root = TopicExplorer.NormalizeRoot(rootTopic ?? options.DefaultRootTopic);
        if (rootTopic is null && string.IsNullOrEmpty(options.DefaultRootTopic))
            throw new ArgumentException("No root topic given and explorer.defaultRootTopic is not set.", nameof(rootTopic));
        if (root.Length == 0 && !options.AllowFullBrokerScan)
            throw new ArgumentException("Exploring the whole broker is not allowed. Give a root topic, or set explorer.allowFullBrokerScan.", nameof(rootTopic));
        if (root.Length > 0 && !ConfigLoader.IsValidTopic(root, out var error))
            throw new ArgumentException($"Root topic '{root}' {error}.", nameof(rootTopic));
        if (_state != DriverState.Connected)
            throw new DriverNotConnectedException(_state);

        await _browseLock.WaitAsync(ct);
        try
        {
            var explorer = new TopicExplorer(root, options);
            var started = DateTime.UtcNow;
            _logger.LogInformation("Browsing {Filter} for up to {Ms} ms, {Topics} topics, {Messages} messages",
                explorer.Filter, options.ListenMs, options.MaxTopics, options.MaxMessages);

            // Lightest subscription: QoS 0. Set the explorer first, so the retained messages that arrive
            // right after subscribing are not missed.
            _explorer = explorer;
            try
            {
                var subscribe = new MqttClientSubscribeOptionsBuilder()
                    .WithTopicFilter(explorer.Filter, MqttQualityOfServiceLevel.AtMostOnce)
                    .Build();
                var result = await _client.SubscribeAsync(subscribe, ct);
                var code = result.Items.FirstOrDefault()?.ResultCode;
                if (code is null || (int)code >= 0x80)
                    throw new InvalidOperationException($"The broker refused the subscription to '{explorer.Filter}': {code}.");

                var timer = Task.Delay(options.ListenMs, ct);
                var finished = await Task.WhenAny(timer, explorer.LimitReached);
                ct.ThrowIfCancellationRequested();
                var reason = finished == explorer.LimitReached ? await explorer.LimitReached : BrowseStopReason.TimeElapsed;

                var tree = explorer.BuildTree();
                var sparkplug = explorer.BuildSparkplug();
                var browse = new BrowseResult(root, started, DateTime.UtcNow - started, reason,
                    explorer.MessagesReceived, explorer.TopicCount, tree)
                {
                    SuggestedTemplates = options.SuggestTemplates
                        ? TemplateSuggester.Suggest(tree, options.MinTemplateStations, options.MaxSuggestedTemplates)
                            .Concat(SparkplugTemplateSuggester.Suggest(sparkplug, options.MinTemplateStations, options.MaxSuggestedTemplates))
                            .OrderByDescending(t => t.StationValues.Count * t.Template.Variables.Count)
                            .Take(options.MaxSuggestedTemplates)
                            .ToList()
                        : [],
                    SparkplugDevices = sparkplug
                };
                _logger.LogInformation("Browse finished ({Reason}): {Topics} topics, {Messages} messages, {Templates} templates proposed",
                    reason, browse.TopicCount, browse.MessagesReceived, browse.SuggestedTemplates.Count);
                return browse;
            }
            finally
            {
                _explorer = null;
                await UnsubscribeBrowseQuietly(explorer.Filter);
            }
        }
        finally
        {
            _browseLock.Release();
        }
    }

    private async Task UnsubscribeBrowseQuietly(string filter)
    {
        // Never remove a filter that a station also uses: only browse filters end in #, station topics never do.
        if (!_client.IsConnected)
            return;
        try
        {
            await _client.UnsubscribeAsync(new MqttClientUnsubscribeOptionsBuilder().WithTopicFilter(filter).Build());
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Could not unsubscribe from {Filter}", filter);
        }
    }

    public async ValueTask DisposeAsync()
    {
        await DisconnectAsync();
        StopRenewal();
        _client.ApplicationMessageReceivedAsync -= OnMessageReceived;
        _client.DisconnectedAsync -= OnDisconnected;
        _client.Dispose();
        _clientCertificate?.Dispose();
        _connectionLock.Dispose();
        _subscriptionLock.Dispose();
        _browseLock.Dispose();
    }

    // ---------- Receiving ----------

    /// <summary>Called by MQTTnet for every message. Decodes it once per variable and updates the cache.</summary>
    private Task OnMessageReceived(MqttApplicationMessageReceivedEventArgs e)
    {
        var message = e.ApplicationMessage;
        _explorer?.OnMessage(message.Topic, message.Payload, message.Retain);

        // Sparkplug B: binary payloads with many metrics, and edge node state to follow.
        if (_sparkplug.TryHandle(message.Topic, message.Payload, DateTime.UtcNow, b => RaiseValueChanged(b.StationId, b.ToValue(DateTime.UtcNow)),
                t => ReportDiscovery(_registry.TryDiscoverSparkplug(t))))
            return Task.CompletedTask;

        var bindings = _registry.Route(message.Topic);
        if (bindings.Length == 0 && _registry.Discovering)
        {
            Discover(message.Topic);
            bindings = _registry.Route(message.Topic);
        }
        if (bindings.Length == 0)
            return Task.CompletedTask; // a topic we no longer listen to, or a station discovery does not want

        var now = DateTime.UtcNow;
        using var payload = new PayloadDecoder.Payload(message.Payload);
        if (_logger.IsEnabled(LogLevel.Debug))
            _logger.LogDebug("Message on {Topic}{Retained}: {Payload}", message.Topic, message.Retain ? " (retained)" : "", payload.Text);

        foreach (var binding in bindings)
        {
            var decoded = PayloadDecoder.Decode(payload, binding.Definition.DataType, binding.ValuePath, binding.TimestampPath);
            binding.Entry = new CacheEntry(decoded.Value, decoded.SourceTimestamp, now, decoded.Status, decoded.Error);

            if (!decoded.IsGood)
                _logger.LogDebug("Station {Station}, variable {Variable}: {Status} {Error}",
                    binding.StationId, binding.Definition.Name, decoded.Status, decoded.Error);

            RaiseValueChanged(binding.StationId, binding.ToValue(now));
        }
        return Task.CompletedTask;
    }

    /// <summary>
    /// Publishes a Sparkplug Rebirth request (NCMD) to an edge node. Only with sparkplug.allowRebirthRequests: it is the
    /// only message the driver ever publishes. Not awaited, so the receive thread never waits for the broker.
    /// </summary>
    private void RequestRebirth(string groupId, string edgeNodeId)
    {
        var message = new MqttApplicationMessageBuilder()
            .WithTopic(SparkplugCommands.RebirthTopic(groupId, edgeNodeId))
            .WithPayload(SparkplugCommands.RebirthPayload(DateTime.UtcNow))
            .WithQualityOfServiceLevel(MqttQualityOfServiceLevel.AtMostOnce)
            .WithRetainFlag(false)
            .Build();
        _ = Task.Run(async () =>
        {
            try
            {
                var result = await _client.PublishAsync(message, CancellationToken.None);
                if (!result.IsSuccess)
                    _logger.LogWarning("The broker refused the Rebirth request to {Group}/{Node}: {Reason}", groupId, edgeNodeId, result.ReasonCode);
            }
            catch (Exception ex)
            {
                _logger.LogWarning("Could not send the Rebirth request to {Group}/{Node}: {Error}", groupId, edgeNodeId, ex.Message);
            }
        });
    }

    private void Discover(string topic) => ReportDiscovery(_registry.TryDiscover(topic));

    private void ReportDiscovery(DiscoveryOutcome outcome)
    {
        foreach (var template in outcome.LimitReached)
            _logger.LogWarning("Template {Template} reached discovery.maxStations ({Max}); new stations are ignored",
                template.Id, template.Definition.Discovery.MaxStations);

        foreach (var station in outcome.Created)
        {
            _logger.LogInformation("Template {Template} discovered station {Station}", station.TemplateId, station.Definition.StationId);
            var handler = StationDiscovered;
            if (handler is null)
                continue;
            try
            {
                handler(this, new StationDiscoveredEventArgs(station.TemplateId!, station.StationValue!, station.Definition));
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "A StationDiscovered handler threw an exception; the driver goes on");
            }
        }
    }

    private void RaiseValueChanged(string stationId, VariableValue value)
    {
        var handler = ValueChanged;
        if (handler is null)
            return;
        try
        {
            handler(this, new ValueChangedEventArgs(stationId, value));
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "A ValueChanged handler threw an exception; the driver goes on");
        }
    }

    // ---------- Subscriptions ----------

    private async Task SubscribeAsync(IReadOnlyCollection<string> topics, CancellationToken ct)
    {
        if (topics.Count == 0)
            return;

        var qos = _config.Subscription.Qos == 0 ? MqttQualityOfServiceLevel.AtMostOnce : MqttQualityOfServiceLevel.AtLeastOnce;
        await _subscriptionLock.WaitAsync(ct);
        try
        {
            foreach (var chunk in topics.Chunk(TopicsPerPacket))
            {
                var builder = new MqttClientSubscribeOptionsBuilder();
                foreach (var topic in chunk)
                    builder.WithTopicFilter(topic, qos);

                var result = await _client.SubscribeAsync(builder.Build(), ct);
                foreach (var item in result.Items)
                {
                    // Granted codes are 0, 1 and 2; anything from 0x80 up is a refusal.
                    if ((int)item.ResultCode < 0x80)
                        continue;
                    _logger.LogWarning("The broker refused the subscription to {Topic}: {Reason}", item.TopicFilter.Topic, item.ResultCode);
                    _registry.MarkRejected(item.TopicFilter.Topic, item.ResultCode.ToString());
                }
            }
        }
        finally
        {
            _subscriptionLock.Release();
        }
    }

    private async Task UnsubscribeAsync(IReadOnlyCollection<string> topics, CancellationToken ct)
    {
        if (topics.Count == 0)
            return;

        await _subscriptionLock.WaitAsync(ct);
        try
        {
            foreach (var chunk in topics.Chunk(TopicsPerPacket))
            {
                var builder = new MqttClientUnsubscribeOptionsBuilder();
                foreach (var topic in chunk)
                    builder.WithTopicFilter(topic);
                await _client.UnsubscribeAsync(builder.Build(), ct);
            }
        }
        finally
        {
            _subscriptionLock.Release();
        }
    }

    // ---------- Connection loss and reconnection ----------

    /// <summary>Called by MQTTnet when the connection closes, or when a connection attempt fails.</summary>
    private Task OnDisconnected(MqttClientDisconnectedEventArgs e)
    {
        // A failed attempt (initial or during reconnection) is handled by whoever made it,
        // and a loss in the middle of ConnectAsync makes ConnectAsync itself fail.
        if (!e.ClientWasConnected || _stopping || _renewing || _state == DriverState.Connecting)
            return Task.CompletedTask;
        // The close of an earlier connection can be reported late, after a token renewal has already
        // connected again: the connection is fine, so there is nothing to recover.
        if (_client.IsConnected)
            return Task.CompletedTask;
        StopRenewal();

        lock (_reconnectLock)
        {
            if (_reconnectCts is not null)
                return Task.CompletedTask; // already reconnecting

            if (!_config.Reconnect.Enabled)
            {
                _logger.LogWarning("Connection lost ({Reason}); reconnect is disabled", e.Reason);
                SetState(DriverState.Disconnected);
                return Task.CompletedTask;
            }

            _logger.LogWarning("Connection lost ({Reason}). Reconnecting...", e.Reason);
            StartReconnectingLocked();
        }
        return Task.CompletedTask;
    }

    /// <summary>Starts the reconnection loop. Call with _reconnectLock held.</summary>
    private void StartReconnectingLocked()
    {
        SetState(DriverState.Reconnecting);
        _reconnectCts = new CancellationTokenSource();
        var token = _reconnectCts.Token;
        _reconnectTask = Task.Run(() => ReconnectLoopAsync(token), CancellationToken.None);
    }

    /// <summary>Retries with growing waits (initialDelayMs, doubling up to maxDelayMs) until it works or is cancelled.</summary>
    private async Task ReconnectLoopAsync(CancellationToken ct)
    {
        var delay = _config.Reconnect.InitialDelayMs;
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(delay, ct);
                await ConnectCoreAsync(ct);

                lock (_reconnectLock)
                {
                    if (ct.IsCancellationRequested)
                        return;
                    _reconnectCts!.Dispose();
                    _reconnectCts = null;
                    SetState(DriverState.Connected);
                }
                _logger.LogInformation("Reconnected to {Host}", _config.Broker.Host);
                return;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                _logger.LogWarning("Reconnection failed: {Error}. Next try in {Delay} ms", ex.Message, Math.Min(delay * 2, _config.Reconnect.MaxDelayMs));
                await CloseClientQuietly();
                delay = Math.Min(delay * 2, _config.Reconnect.MaxDelayMs);
            }
        }
    }

    private async Task StopReconnectingAsync()
    {
        Task task;
        lock (_reconnectLock)
        {
            _reconnectCts?.Cancel();
            task = _reconnectTask;
        }

        try
        {
            await task;
        }
        catch (OperationCanceledException)
        {
        }

        lock (_reconnectLock)
        {
            _reconnectCts?.Dispose();
            _reconnectCts = null;
        }
    }

    private async Task CloseClientQuietly()
    {
        if (!_client.IsConnected)
            return;
        try
        {
            await _client.DisconnectAsync(new MqttClientDisconnectOptions());
        }
        catch (Exception ex)
        {
            // The broker may already be gone. We are closing anyway.
            _logger.LogDebug(ex, "Error while closing the connection");
        }
    }

    // ---------- Helpers ----------

    private async Task<MqttClientOptions> BuildOptionsAsync(CancellationToken ct)
    {
        X509Certificate2? ca = null;
        if (_config.Tls.Enabled && !string.IsNullOrWhiteSpace(_config.Tls.CaCertificatePath))
            ca = X509CertificateLoader.LoadCertificateFromFile(_config.Tls.CaCertificatePath);

        if (_config.Tls.Enabled && _config.Tls.ClientCertificate is { } clientCertificate)
        {
            var password = clientCertificate.Password is null
                ? null
                : await _secrets.ResolveAsync(clientCertificate.Password, "tls.clientCertificate.password", ct);
            _clientCertificate = ClientCertificateLoader.Load(clientCertificate, password);
            // Subject and expiry help when the broker refuses the certificate; never the key.
            _logger.LogInformation("Client certificate {Subject}, valid until {NotAfter:yyyy-MM-dd}",
                _clientCertificate.Subject, _clientCertificate.NotAfter);
            if (_clientCertificate.NotAfter < DateTime.Now)
                _logger.LogWarning("The client certificate expired on {NotAfter:yyyy-MM-dd}; the broker will refuse it", _clientCertificate.NotAfter);
        }

        var options = ClientOptionsFactory.Build(_config, _clientId, _credentials, ca, _clientCertificate);
        if (_config.Authentication.Type == AuthenticationType.Enhanced)
            options.EnhancedAuthenticationHandler = new EnhancedAuthenticationHandler(_config.Authentication.Enhanced!.Method, _logger);
        return options;
    }

    /// <summary>Reads the credentials again, connects, subscribes, and schedules the token renewal if needed.</summary>
    private async Task ConnectCoreAsync(CancellationToken ct)
    {
        var expiry = await ResolveCredentialsAsync(ct);
        MqttClientConnectResult result;
        try
        {
            result = await _client.ConnectAsync(_options!, ct);
        }
        catch (Exception ex) when (ex.InnerException is MqttBrokerRefusedException refused)
        {
            // Raised by our enhanced authentication handler; MQTTnet wraps it.
            await CloseClientQuietly();
            throw refused;
        }
        // MQTTnet returns, instead of throwing, when the broker answers the CONNECT with a refusal
        // (bad user name or password, not authorized, banned...): treat it as a failed connection.
        if (result.ResultCode != MqttClientConnectResultCode.Success)
        {
            await CloseClientQuietly();
            throw new MqttBrokerRefusedException(result.ResultCode.ToString(), result.ReasonString);
        }
        await SubscribeAsync(_registry.Subscriptions, ct);
        ScheduleRenewal(expiry);
    }

    /// <summary>Reads the password or token from its source. Returns the token's expiry, if it has one.</summary>
    private async Task<DateTime?> ResolveCredentialsAsync(CancellationToken ct)
    {
        var auth = _config.Authentication;
        switch (auth.Type)
        {
            case AuthenticationType.UserName:
                var password = auth.Password is null ? null : await _secrets.ResolveAsync(auth.Password, "authentication.password", ct);
                _credentials.Set(auth.UserName, password);
                return null;

            case AuthenticationType.Jwt:
                var token = await _secrets.ResolveAsync(auth.Token!, "authentication.token", ct);
                var expiry = JwtToken.Expiry(token);
                if (expiry is { } exp && exp <= DateTime.UtcNow)
                    throw new DriverConfigException("authentication.token",
                        [$"The token expired at {exp:yyyy-MM-dd HH:mm:ss} UTC. Give the driver a new one."]);
                if (auth.TokenIn == TokenLocation.UserName)
                    _credentials.Set(token, null);
                else
                    // MQTT does not allow a password without a user name: an empty one is sent if none is configured.
                    _credentials.Set(auth.UserName ?? "", token);
                if (expiry is null)
                    _logger.LogDebug("The token has no expiry (exp): it is not renewed automatically");
                else
                    _logger.LogInformation("Token valid until {Expiry:yyyy-MM-dd HH:mm:ss} UTC", expiry);
                return expiry;

            case AuthenticationType.AzureSas:
                var sas = auth.Sas!;
                var key = await _secrets.ResolveAsync(sas.Key!, "authentication.sas.key", ct);
                // Whole seconds: the token carries its expiry in Unix seconds.
                var expires = DateTime.UnixEpoch.AddSeconds(Math.Floor((DateTime.UtcNow.AddSeconds(sas.ValiditySeconds) - DateTime.UnixEpoch).TotalSeconds));
                _credentials.Set(auth.UserName, AzureSasToken.Create(sas.ResourceUri, key, sas.KeyName, expires));
                _logger.LogInformation("SAS token for {Resource} valid until {Expiry:yyyy-MM-dd HH:mm:ss} UTC", sas.ResourceUri, expires);
                return expires;

            case AuthenticationType.Enhanced:
                _credentials.Set(auth.UserName, null);
                var (data, dataExpiry) = await ResolveEnhancedDataAsync(ct);
                _options!.AuthenticationData = data;
                return dataExpiry;

            default:
                return null;
        }
    }

    /// <summary>Type Enhanced: reads the authentication data and, if it is a JWT, its expiry.</summary>
    private async Task<(byte[]? Data, DateTime? Expiry)> ResolveEnhancedDataAsync(CancellationToken ct)
    {
        var enhanced = _config.Authentication.Enhanced!;
        if (enhanced.Data is null)
            return (null, null);

        var text = await _secrets.ResolveAsync(enhanced.Data, "authentication.enhanced.data", ct);
        var expiry = JwtToken.Expiry(text);
        if (expiry is { } exp && exp <= DateTime.UtcNow)
            throw new DriverConfigException("authentication.enhanced.data",
                [$"The token expired at {exp:yyyy-MM-dd HH:mm:ss} UTC. Give the driver a new one."]);
        if (expiry is not null)
            _logger.LogInformation("Authentication data ({Method}) valid until {Expiry:yyyy-MM-dd HH:mm:ss} UTC", enhanced.Method, expiry);
        return (Encoding.UTF8.GetBytes(text), expiry);
    }

    /// <summary>
    /// Type Enhanced: sends the renewed authentication data over the open connection (MQTT 5 AUTH packet, reason
    /// Re-authenticate). Returns false if it could not be sent, so the caller reconnects instead.
    /// </summary>
    private async Task<bool> ReauthenticateAsync()
    {
        try
        {
            var (data, expiry) = await ResolveEnhancedDataAsync(CancellationToken.None);
            // Kept for the next connection too, in case the broker closes this one.
            _options!.AuthenticationData = data;
            await _client.SendEnhancedAuthenticationExchangeDataAsync(new MqttEnhancedAuthenticationExchangeData
            {
                ReasonCode = MqttAuthenticateReasonCode.ReAuthenticate,
                AuthenticationData = data,
            }, CancellationToken.None);
            _logger.LogInformation("Renewed token sent to the broker (re-authentication)");
            ScheduleRenewal(expiry);
            return true;
        }
        catch (Exception ex)
        {
            _logger.LogWarning("Could not re-authenticate: {Error}. Reconnecting with the new token instead", ex.Message);
            return false;
        }
    }

    // ---------- Token renewal ----------

    private void ScheduleRenewal(DateTime? expiry)
    {
        var before = _config.Authentication.RenewBeforeExpirySeconds;
        if (expiry is null || before <= 0)
            return;

        var delay = RenewalDelay(expiry.Value, DateTime.UtcNow, before);

        CancellationToken token;
        lock (_renewLock)
        {
            _renewCts?.Cancel();
            _renewCts?.Dispose();
            _renewCts = new CancellationTokenSource();
            token = _renewCts.Token;
        }
        _logger.LogDebug("Token renewal in {Seconds:0} s", delay.TotalSeconds);
        _ = Task.Run(() => RenewAfterAsync(delay, token), CancellationToken.None);
    }

    /// <summary>
    /// When to renew: <paramref name="beforeSeconds"/> ahead of the expiry, but for a short token at most halfway
    /// through its remaining life (so it is not renewed in a tight loop), and never sooner than in one second.
    /// </summary>
    internal static TimeSpan RenewalDelay(DateTime expiryUtc, DateTime nowUtc, int beforeSeconds)
    {
        var remaining = expiryUtc - nowUtc;
        var lead = TimeSpan.FromSeconds(Math.Min(beforeSeconds, remaining.TotalSeconds / 2));
        var delay = remaining - lead;
        return delay < TimeSpan.FromSeconds(1) ? TimeSpan.FromSeconds(1) : delay;
    }

    private void StopRenewal()
    {
        lock (_renewLock)
        {
            _renewCts?.Cancel();
            _renewCts?.Dispose();
            _renewCts = null;
        }
    }

    /// <summary>
    /// Reconnects with a new token before the current one expires. MQTT only checks credentials when connecting,
    /// so a new connection is the way to present a new token. Values in the cache are kept, and retained topics
    /// refresh them right away. If it fails, the normal reconnection takes over.
    /// </summary>
    private async Task RenewAfterAsync(TimeSpan delay, CancellationToken ct)
    {
        try
        {
            await Task.Delay(delay, ct);
            await _connectionLock.WaitAsync(ct);
        }
        catch (OperationCanceledException)
        {
            return;
        }

        try
        {
            if (ct.IsCancellationRequested || _state != DriverState.Connected || _stopping)
                return;

            if (_config.Authentication is { Type: AuthenticationType.Enhanced, Enhanced.Reauthenticate: true }
                && await ReauthenticateAsync())
                return;

            _logger.LogInformation("The token expires soon: reconnecting with a new one");
            _renewing = true;
            try
            {
                await CloseClientQuietly();
                await ConnectCoreAsync(CancellationToken.None);
                _logger.LogInformation("Reconnected with a renewed token");
            }
            catch (Exception ex)
            {
                _logger.LogWarning("Could not reconnect with a new token: {Error}. Reconnecting...", ex.Message);
                await CloseClientQuietly();
                lock (_reconnectLock)
                {
                    if (_reconnectCts is null && !_stopping)
                        StartReconnectingLocked();
                }
            }
            finally
            {
                _renewing = false;
            }
        }
        finally
        {
            _connectionLock.Release();
        }
    }

    private void WarnAboutWeakSecurity()
    {
        if (!_config.Tls.Enabled && _config.Authentication.Type != AuthenticationType.Anonymous)
            _logger.LogWarning("TLS is off: the credentials travel unencrypted. Enable tls outside a test bench.");
        if (_config.Tls.Enabled && _config.Tls.AllowUntrustedCertificates)
            _logger.LogWarning("tls.allowUntrustedCertificates is on: any broker certificate is accepted. Test bench only.");
    }

    private void SetState(DriverState state)
    {
        if (_state == state)
            return;
        _state = state;
        try
        {
            StateChanged?.Invoke(this, state);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "A StateChanged handler threw an exception; the driver goes on");
        }
    }
}
