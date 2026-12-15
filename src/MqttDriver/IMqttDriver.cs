using MqttDriver.Configuration;

namespace MqttDriver;

/// <summary>
/// The only interface the application uses. Create it with <see cref="MqttDriverFactory"/>.
/// One instance talks to one broker. The driver only listens: it subscribes and never publishes.
/// </summary>
public interface IMqttDriver : IAsyncDisposable
{
    /// <summary>Current connection state.</summary>
    DriverState State { get; }

    /// <summary>Raised every time <see cref="State"/> changes.</summary>
    event EventHandler<DriverState>? StateChanged;

    /// <summary>
    /// Raised for every new value of a registered variable, as soon as its message arrives.
    /// It runs on the driver's receive thread: keep handlers short, or hand the work to another thread.
    /// An exception in a handler is logged and does not stop the driver.
    /// </summary>
    event EventHandler<ValueChangedEventArgs>? ValueChanged;

    /// <summary>
    /// Connects to the broker and subscribes to the topics of every registered station.
    /// Throws if the first connection fails; after that, if reconnect is enabled, the driver reconnects by itself.
    /// </summary>
    Task ConnectAsync(CancellationToken ct = default);

    /// <summary>Closes the connection. Safe to call when already disconnected. The cache is kept.</summary>
    Task DisconnectAsync(CancellationToken ct = default);

    /// <summary>
    /// Registers a station: the driver subscribes to its topics (now if connected, otherwise when it connects)
    /// and keeps the last value of each variable. Registering a station with an id already registered replaces it.
    /// </summary>
    /// <exception cref="DriverConfigException">The station is not valid.</exception>
    Task AddStationAsync(StationDefinition station, CancellationToken ct = default);

    /// <summary>
    /// Registers several stations at once, with the same rules as <see cref="AddStationAsync"/>.
    /// Much faster than one call per station when there are many (hundreds of stations, tens of thousands of variables),
    /// and, when connected, it subscribes to all their topics together.
    /// Every station is checked first: if one is not valid, none is registered.
    /// </summary>
    /// <exception cref="DriverConfigException">A station is not valid. The message names it.</exception>
    Task AddStationsAsync(IEnumerable<StationDefinition> stations, CancellationToken ct = default);

    /// <summary>
    /// Forgets a station and unsubscribes from the topics no other station uses. Unknown ids are ignored.
    /// A station found by discovery is not discovered again until its template is registered again.
    /// </summary>
    Task RemoveStationAsync(string stationId, CancellationToken ct = default);

    /// <summary>
    /// Raised when a template's discovery creates a station, before the first ValueChanged of that station.
    /// It runs on the driver's receive thread, like <see cref="ValueChanged"/>.
    /// </summary>
    event EventHandler<StationDiscoveredEventArgs>? StationDiscovered;

    /// <summary>
    /// Registers a template: creates a station for each value of its <c>stations</c> list and, if its discovery
    /// is on, subscribes with <c>+</c> in place of <c>{station}</c> and creates the stations it finds.
    /// Registering a template with an id already registered replaces it, together with every station it created.
    /// A station of the template with the same id as an existing station replaces that station.
    /// </summary>
    /// <exception cref="DriverConfigException">The template is not valid.</exception>
    Task AddTemplateAsync(TemplateDefinition template, CancellationToken ct = default);

    /// <summary>Forgets a template and every station it created (listed or discovered). Unknown ids are ignored.</summary>
    Task RemoveTemplateAsync(string templateId, CancellationToken ct = default);

    /// <summary>Ids of the registered templates.</summary>
    IReadOnlyCollection<string> Templates { get; }

    /// <summary>Ids of the registered stations, including those created by templates.</summary>
    IReadOnlyCollection<string> Stations { get; }

    /// <summary>The definition of a registered station (also one created by a template), or null if there is none.</summary>
    StationDefinition? GetStation(string stationId);

    /// <summary>
    /// Returns the latest value of every variable of a station, from memory: it never waits for the network.
    /// A station that is not registered is registered first; its variables come back as Bad (BadNoData)
    /// until their first message arrives, which for retained topics takes milliseconds.
    /// While reconnecting, the last known values are returned and turn Uncertain when they get old.
    /// </summary>
    /// <exception cref="DriverNotConnectedException">The driver was never connected, or was disconnected.</exception>
    Task<StationReadResult> ReadStationAsync(StationDefinition station, CancellationToken ct = default);

    /// <summary>
    /// Returns the latest value of every variable of a registered station, for example one created by a template.
    /// Same rules as <see cref="ReadStationAsync(StationDefinition, CancellationToken)"/>.
    /// </summary>
    /// <exception cref="KeyNotFoundException">No station with that id is registered.</exception>
    /// <exception cref="DriverNotConnectedException">The driver was never connected, or was disconnected.</exception>
    Task<StationReadResult> ReadStationAsync(string stationId, CancellationToken ct = default);

    /// <summary>
    /// Explores the broker: subscribes for a while to everything under <paramref name="rootTopic"/>, and returns
    /// the tree of topics found, with a sample of each payload and, for JSON, the paths of its values.
    /// It stops at the first limit of the <c>explorer</c> section of the configuration (time, topics, messages)
    /// and then unsubscribes. It does not touch the cache. Only one browse runs at a time.
    /// </summary>
    /// <param name="rootTopic">
    /// Where to start, for example <c>plant/</c> or <c>plant/est01</c>. Null uses explorer.defaultRootTopic.
    /// An empty root means the whole broker, allowed only with explorer.allowFullBrokerScan.
    /// </param>
    /// <param name="ct">Cancels the browse: it unsubscribes and throws <see cref="OperationCanceledException"/>.</param>
    /// <exception cref="DriverNotConnectedException">The driver is not connected.</exception>
    /// <exception cref="ArgumentException">No root was given and none is configured, the root has wildcards, or a full scan is not allowed.</exception>
    /// <exception cref="InvalidOperationException">The broker refused the subscription (for example, an access rule forbids it).</exception>
    Task<BrowseResult> BrowseAsync(string? rootTopic = null, CancellationToken ct = default);
}

public enum DriverState
{
    Disconnected,
    Connecting,
    Connected,
    Reconnecting
}
