use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    sync::Arc,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use futures_util::{future::LocalBoxFuture, stream::FuturesUnordered, FutureExt, StreamExt};
use parking_lot::Mutex;
use tokio::sync::{mpsc, oneshot, watch};

use crate::{
    config::Config,
    exchanges::traits::ExchangeError,
    market_stats::MarketStatsSourceSnapshot,
    models::FetchMarketStatsParams,
    realtime::{RealtimeChannel, RealtimeSubscription, RealtimeTopic, ALL_MARKETS},
};

use super::{
    catalog::Catalog,
    live::{CatalogWatch, LiveHub, LINGER},
    rest::{fetch_snapshot, SnapshotRequest, SnapshotResponse},
    statistics::{self, fetch_statistics},
    statistics_profile,
    stream::{live_scope, prepare_live, PreparedTopic},
    venue::{exchange_error, CatalogScope, MarketState, Provider, ProviderConfig, Venue},
};

const COMMAND_CAPACITY: usize = 32;
/// Oldest catalog that still answers snapshots and statistics. Listings, tick
/// sizes and contract multipliers rarely change within an hour, and an hour
/// outlasts ordinary metadata outages and maintenance; after it a wrong
/// multiplier is the larger risk, so requests wait for metadata again.
const MAX_CATALOG_AGE: Duration = Duration::from_secs(60 * 60);
/// Delay before retrying a failed background refresh; doubles up to the maximum.
const REFRESH_RETRY: Duration = Duration::from_secs(30);
const MAX_REFRESH_RETRY: Duration = Duration::from_secs(5 * 60);
/// A symbol missing from a catalog at least this old may be a new listing.
const NEW_LISTING_AGE: Duration = Duration::from_secs(30);

/// A successful source observation. Cache hits share this allocation and retain
/// its original receipt timestamp and generation.
pub struct CatalogSnapshot {
    pub venue: Venue,
    pub scope: CatalogScope,
    pub catalog: Catalog,
    pub timestamp: u64,
    pub generation: u64,
}

/// Send + Sync handles only. All stock cores, Values, and conversion work stay
/// inside dedicated current-thread runtimes, never on the Axum worker pool.
#[derive(Clone)]
pub struct CcxtService {
    inner: Arc<ServiceInner>,
}

struct ServiceInner {
    owners: HashMap<Venue, Owner>,
    live: LiveHub,
}

struct Owner {
    commands: mpsc::Sender<Command>,
    stop: watch::Sender<bool>,
    finished: watch::Receiver<bool>,
    thread: Mutex<Option<thread::JoinHandle<()>>>,
}

enum Command {
    Catalog {
        scope: CatalogScope,
        // Refresh only if this observation is still current. Concurrent refresh
        // requests based on the same generation share a single upstream load.
        observed_generation: Option<u64>,
        reply: oneshot::Sender<Result<Arc<CatalogSnapshot>, ExchangeError>>,
    },
    Snapshot {
        scope: CatalogScope,
        request: SnapshotRequest,
        reply: oneshot::Sender<Result<SnapshotResponse, ExchangeError>>,
    },
    PrepareLive {
        scope: CatalogScope,
        channel: RealtimeChannel,
        topic: RealtimeTopic,
        reply: oneshot::Sender<Result<PreparedTopic, ExchangeError>>,
    },
    Statistics {
        scope: CatalogScope,
        params: FetchMarketStatsParams,
        reply: oneshot::Sender<Result<MarketStatsSourceSnapshot, ExchangeError>>,
    },
    PrepareStatistics {
        scope: CatalogScope,
        reply: oneshot::Sender<Result<PreparedTopic, ExchangeError>>,
    },
}

impl Command {
    fn scope(&self) -> CatalogScope {
        match self {
            Self::Catalog { scope, .. }
            | Self::Snapshot { scope, .. }
            | Self::PrepareLive { scope, .. }
            | Self::Statistics { scope, .. }
            | Self::PrepareStatistics { scope, .. } => *scope,
        }
    }

    fn fail(self, error: ExchangeError) {
        match self {
            Self::Catalog { reply, .. } => drop(reply.send(Err(error))),
            Self::Snapshot { reply, .. } => drop(reply.send(Err(error))),
            Self::PrepareLive { reply, .. } | Self::PrepareStatistics { reply, .. } => {
                drop(reply.send(Err(error)))
            }
            Self::Statistics { reply, .. } => drop(reply.send(Err(error))),
        }
    }
}

/// One successful metadata load. `markets` seeds any core of the same scope.
struct LoadedCatalog {
    snapshot: Arc<CatalogSnapshot>,
    markets: MarketState,
    at: Instant,
}

/// Consecutive failed loads since the last good one, and the latest error.
struct RefreshFailure {
    count: u32,
    error: ExchangeError,
}

/// Metadata of one acquisition profile, independent of the cores that use it.
#[derive(Default)]
struct CatalogState {
    loaded: Option<LoadedCatalog>,
    watch: Option<Arc<CatalogWatch>>,
    /// A load is in flight; it answers every command in `waiting`.
    loading: bool,
    waiting: Vec<Command>,
    failure: Option<RefreshFailure>,
    /// When the next request starts a background refresh.
    refresh_at: Option<Instant>,
    /// When a missing symbol last caused a refresh before `refresh_at`.
    listing_checked_at: Option<Instant>,
}

impl CatalogState {
    /// The cell live feeds of this scope follow, created on first use.
    fn watch(&mut self, snapshot: &Arc<CatalogSnapshot>) -> Arc<CatalogWatch> {
        let watch = self
            .watch
            .get_or_insert_with(|| Arc::new(CatalogWatch::new(Arc::clone(snapshot))));
        Arc::clone(watch)
    }

    fn refresh_due(&self, now: Instant) -> bool {
        !self.loading && self.refresh_at.is_some_and(|at| now >= at)
    }

    /// Whether `command` cannot be answered from the loaded catalog.
    fn needs_load(&self, command: &Command, ttl: Duration, now: Instant) -> bool {
        let Some(loaded) = &self.loaded else {
            return true;
        };
        let age = now.saturating_duration_since(loaded.at);
        match command {
            Command::Catalog {
                observed_generation: Some(observed),
                ..
            } => *observed >= loaded.snapshot.generation,
            Command::Catalog { .. } => age >= ttl,
            Command::Snapshot { .. } | Command::Statistics { .. } => age >= MAX_CATALOG_AGE,
            // Live feeds follow the catalog cell, so the refresh this attach
            // starts still reaches a feed opened from older metadata.
            Command::PrepareLive { .. } | Command::PrepareStatistics { .. } => false,
        }
    }

    /// Whether `command` should wait for newer metadata because its symbol may
    /// be a new listing. At most one refresh per TTL is started for that alone,
    /// so unknown symbols can only double the metadata requests of a scope.
    fn awaits_listing(&mut self, command: &Command, ttl: Duration, now: Instant) -> bool {
        let (symbol, params) = match command {
            Command::Snapshot { request, .. } => (request.symbol(), request.params()),
            Command::PrepareLive { topic, .. } if topic.symbol != ALL_MARKETS => {
                (topic.symbol.as_str(), &topic.params)
            }
            _ => return false,
        };
        let Some(loaded) = &self.loaded else {
            return false;
        };
        if !loaded.snapshot.catalog.lacks(symbol, params) {
            return false;
        }
        if self.loading || self.refresh_due(now) {
            return true;
        }
        let check = self.failure.is_none()
            && now.saturating_duration_since(loaded.at) >= NEW_LISTING_AGE
            && self
                .listing_checked_at
                .is_none_or(|at| now.saturating_duration_since(at) >= ttl);
        if check {
            self.listing_checked_at = Some(now);
        }
        check
    }
}

struct FinishedLoad {
    scope: CatalogScope,
    result: Result<(LoadedCatalog, Provider), ExchangeError>,
}

type Loads<'a> = FuturesUnordered<LocalBoxFuture<'a, FinishedLoad>>;

impl CcxtService {
    pub fn start(config: &Config) -> Result<Self, ExchangeError> {
        Self::start_with_linger(config, LINGER)
    }

    /// Like [`Self::start`], with another grace period for order books
    /// whose last viewer left (zero releases them at once).
    pub fn start_with_linger(config: &Config, linger: Duration) -> Result<Self, ExchangeError> {
        // Validate every configuration before starting any threads.
        let configs = Venue::ALL
            .into_iter()
            .map(|venue| ProviderConfig::new(venue, config).map(|config| (venue, config)))
            .collect::<Result<Vec<_>, _>>()?;
        let mut owners = HashMap::with_capacity(Venue::ALL.len());
        for (venue, config) in configs {
            owners.insert(venue, Owner::start(venue, config)?);
        }
        Ok(Self {
            inner: Arc::new(ServiceInner {
                owners,
                live: LiveHub::new(linger),
            }),
        })
    }

    /// Loaded metadata younger than the venue's TTL, otherwise the result of a
    /// load. Requests for market data are served from older metadata instead.
    pub async fn catalog(
        &self,
        venue: Venue,
        scope: CatalogScope,
    ) -> Result<Arc<CatalogSnapshot>, ExchangeError> {
        self.request(venue, scope, None).await
    }

    /// Reload metadata, sharing refreshes based on the same prior observation.
    /// Failure returns an error and never overwrites the last valid snapshot.
    pub async fn refresh_catalog(
        &self,
        previous: &CatalogSnapshot,
    ) -> Result<Arc<CatalogSnapshot>, ExchangeError> {
        self.request(previous.venue, previous.scope, Some(previous.generation))
            .await
    }

    async fn request(
        &self,
        venue: Venue,
        scope: CatalogScope,
        observed_generation: Option<u64>,
    ) -> Result<Arc<CatalogSnapshot>, ExchangeError> {
        let scope = venue.scope(scope)?;
        let owner = &self.inner.owners[&venue];
        let (reply, response) = oneshot::channel();
        owner
            .commands
            .send(Command::Catalog {
                scope,
                observed_generation,
                reply,
            })
            .await
            .map_err(|_| owner_stopped(venue))?;
        response.await.map_err(|_| owner_stopped(venue))?
    }

    pub(super) async fn snapshot(
        &self,
        venue: Venue,
        request: SnapshotRequest,
    ) -> Result<SnapshotResponse, ExchangeError> {
        let scope = request.scope(venue)?;
        let (reply, response) = oneshot::channel();
        self.inner.owners[&venue]
            .commands
            .send(Command::Snapshot {
                scope,
                request,
                reply,
            })
            .await
            .map_err(|_| owner_stopped(venue))?;
        response.await.map_err(|_| owner_stopped(venue))?
    }

    pub(crate) async fn prepare_live(
        &self,
        channel: RealtimeChannel,
        topic: RealtimeTopic,
    ) -> Result<PreparedTopic, ExchangeError> {
        let topic = RealtimeTopic::from_client_request(
            Some(topic.exchange),
            Some(topic.symbol),
            topic.params,
        )
        .map_err(ExchangeError::BadSymbol)?;
        let venue = Venue::from_public_id(&topic.exchange).ok_or_else(|| {
            ExchangeError::UnsupportedFeature(format!("unsupported exchange `{}`", topic.exchange))
        })?;
        let scope = live_scope(venue, channel, &topic.params)?;
        let (reply, response) = oneshot::channel();
        self.inner.owners[&venue]
            .commands
            .send(Command::PrepareLive {
                scope,
                channel,
                topic,
                reply,
            })
            .await
            .map_err(|_| owner_stopped(venue))?;
        response.await.map_err(|_| owner_stopped(venue))?
    }

    pub(crate) async fn subscribe_live(
        &self,
        prepared: PreparedTopic,
    ) -> Result<RealtimeSubscription, ExchangeError> {
        self.inner.live.subscribe(prepared).await
    }

    pub(super) async fn statistics(
        &self,
        venue: Venue,
        mut params: FetchMarketStatsParams,
    ) -> Result<MarketStatsSourceSnapshot, ExchangeError> {
        params.params = statistics_profile::normalize_params(venue, &params.params)?;
        let scope = statistics_profile::scope(venue, &params.params)?;
        let (reply, response) = oneshot::channel();
        self.inner.owners[&venue]
            .commands
            .send(Command::Statistics {
                scope,
                params,
                reply,
            })
            .await
            .map_err(|_| owner_stopped(venue))?;
        response.await.map_err(|_| owner_stopped(venue))?
    }

    pub(super) async fn subscribe_statistics(
        &self,
        venue: Venue,
    ) -> Result<Option<RealtimeSubscription>, ExchangeError> {
        let Some(policy) = statistics_profile::live_statistics(venue) else {
            return Ok(None);
        };
        let (reply, response) = oneshot::channel();
        self.inner.owners[&venue]
            .commands
            .send(Command::PrepareStatistics {
                scope: policy.scope,
                reply,
            })
            .await
            .map_err(|_| owner_stopped(venue))?;
        let prepared = response.await.map_err(|_| owner_stopped(venue))??;
        self.inner.live.subscribe(prepared).await.map(Some)
    }

    pub(crate) async fn shutdown_live(&self) -> Result<(), ExchangeError> {
        self.inner.live.shutdown().await
    }

    /// Cancel pending acquisition, reject queued commands, and join every owner.
    /// A dropped requester does not cancel a shared load; service shutdown does.
    pub async fn shutdown(&self) -> Result<(), ExchangeError> {
        let live_result = self.shutdown_live().await;
        for owner in self.inner.owners.values() {
            owner.stop.send_replace(true);
        }
        for owner in self.inner.owners.values() {
            let mut finished = owner.finished.clone();
            // Sender closure also releases waiters if an owner panics.
            let _ = finished.wait_for(|finished| *finished).await;
        }
        let mut joins = Vec::with_capacity(self.inner.owners.len());
        for (venue, owner) in &self.inner.owners {
            if let Some(join) = owner.thread.lock().take() {
                joins.push((*venue, join));
            }
        }
        let owner_result = tokio::task::spawn_blocking(move || {
            let mut error = None;
            for (venue, join) in joins {
                if join.join().is_err() {
                    error = Some(ExchangeError::Internal(format!(
                        "{} CCXT owner panicked",
                        venue.public_id()
                    )));
                }
            }
            error.map_or(Ok(()), Err)
        })
        .await
        .map_err(|error| ExchangeError::Internal(format!("CCXT shutdown failed: {error}")))?;
        live_result.and(owner_result)
    }
}

impl Owner {
    fn start(venue: Venue, config: ProviderConfig) -> Result<Self, ExchangeError> {
        let (commands, receiver) = mpsc::channel(COMMAND_CAPACITY);
        let (stop, stopping) = watch::channel(false);
        let (finished_tx, finished) = watch::channel(false);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| ExchangeError::Internal(format!("CCXT runtime failed: {error}")))?;
        let thread = thread::Builder::new()
            .name(format!("ccxt-{}-catalog", venue.public_id()))
            .spawn(move || {
                runtime.block_on(run_owner(venue, config, receiver, stopping));
                drop(runtime);
                finished_tx.send_replace(true);
            })
            .map_err(|error| ExchangeError::Internal(format!("CCXT owner failed: {error}")))?;
        Ok(Self {
            commands,
            stop,
            finished,
            thread: Mutex::new(Some(thread)),
        })
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        self.stop.send_replace(true);
        if let Some(thread) = self.thread.get_mut().take() {
            // The owner select cancels network waits. Explicit shutdown joins
            // off the application executor; Drop still must not orphan a thread.
            let _ = thread.join();
        }
    }
}

async fn run_owner(
    venue: Venue,
    config: ProviderConfig,
    mut commands: mpsc::Receiver<Command>,
    mut stop: watch::Receiver<bool>,
) {
    // REST/catalog owners never call watch methods or touch the process-global
    // WS URL registry. Live owners must own an actual URL across ALL channels;
    // creating another instance/thread at that URL would not isolate transport.
    let mut owner = Acquisition {
        venue,
        config: &config,
        catalogs: HashMap::new(),
        cores: HashMap::new(),
        loads: FuturesUnordered::new(),
        ready: VecDeque::new(),
    };
    loop {
        let command = if let Some(command) = owner.ready.pop_front() {
            command
        } else {
            let command = tokio::select! {
                biased;
                _ = stop.changed() => break,
                Some(load) = owner.loads.next() => {
                    owner.finish_load(load);
                    continue;
                }
                command = commands.recv() => match command {
                    Some(command) => command,
                    None => break,
                },
            };
            match owner.admit(command) {
                Some(command) => command,
                None => continue,
            }
        };
        if owner.run(command, &mut stop).await.is_none() {
            break;
        }
    }
}

/// Everything one owner thread holds. Commands run one at a time; metadata
/// loads advance beside them, each on a core of its own.
struct Acquisition<'a> {
    venue: Venue,
    config: &'a ProviderConfig,
    catalogs: HashMap<CatalogScope, CatalogState>,
    cores: HashMap<CatalogScope, Provider>,
    loads: Loads<'a>,
    /// Commands whose load has finished.
    ready: VecDeque<Command>,
}

impl<'a> Acquisition<'a> {
    /// Return `command` if the loaded catalog can answer it, or park it until a
    /// load finishes. Either way at most one load per scope is in flight.
    fn admit(&mut self, mut command: Command) -> Option<Command> {
        let scope = command.scope();
        let ttl = self.config.catalog_ttl();
        let now = Instant::now();
        let state = self.catalogs.entry(scope).or_default();
        let wait = state.needs_load(&command, ttl, now) || state.awaits_listing(&command, ttl, now);
        if !wait {
            if state.refresh_due(now) {
                let core = Provider::new(self.venue, scope, self.config);
                self.start_load(scope, core);
            }
            return Some(command);
        }
        if !state.loading {
            let core = Provider::new(self.venue, scope, self.config);
            if let Command::Snapshot { request, .. } = &mut command {
                if let Err(error) = request.prepare(self.venue, scope, &core) {
                    command.fail(error);
                    return None;
                }
            }
            self.start_load(scope, core);
        }
        self.state(scope).waiting.push(command);
        None
    }

    fn state(&mut self, scope: CatalogScope) -> &mut CatalogState {
        self.catalogs.get_mut(&scope).expect("admitted scope")
    }

    fn start_load(&mut self, scope: CatalogScope, core: Provider) {
        let state = self.state(scope);
        state.loading = true;
        let generation = state
            .loaded
            .as_ref()
            .map_or(1, |loaded| loaded.snapshot.generation + 1);
        self.loads
            .push(load_catalog(self.venue, scope, core, generation).boxed_local());
    }

    /// Swap in a loaded catalog together with the core that loaded it, or keep
    /// the previous pair and retry later. Then release the waiting commands.
    fn finish_load(&mut self, FinishedLoad { scope, result }: FinishedLoad) {
        let venue = self.venue.public_id();
        let ttl = self.config.catalog_ttl();
        let state = self.state(scope);
        state.loading = false;
        let waiting = std::mem::take(&mut state.waiting);
        let (result, core) = match result {
            Ok((loaded, core)) => {
                if state.failure.take().is_some() && state.loaded.is_some() {
                    tracing::info!("{venue} {scope:?} catalog refresh recovered");
                }
                state.refresh_at = Some(loaded.at + ttl);
                let snapshot = Arc::clone(&loaded.snapshot);
                if let Some(watch) = &state.watch {
                    watch.publish(Arc::clone(&snapshot));
                }
                state.loaded = Some(loaded);
                (Ok(snapshot), Some(core))
            }
            Err(error) => {
                let count = state.failure.as_ref().map_or(0, |failure| failure.count);
                if count == 0 && state.loaded.is_some() {
                    tracing::warn!(
                        "{venue} {scope:?} catalog refresh failed, keeping the last one: {error}"
                    );
                }
                let retry = REFRESH_RETRY * (1 << count.min(4));
                state.failure = Some(RefreshFailure {
                    count: count + 1,
                    error: error.clone(),
                });
                state.refresh_at = Some(Instant::now() + retry.min(MAX_REFRESH_RETRY));
                (Err(error), None)
            }
        };
        let now = Instant::now();
        let mut ready = Vec::new();
        for command in waiting {
            match (command, &result) {
                (Command::Catalog { reply, .. }, _) => {
                    let _ = reply.send(result.clone());
                }
                (command, Err(error)) if state.needs_load(&command, ttl, now) => {
                    command.fail(error.clone())
                }
                (command, _) => ready.push(command),
            }
        }
        self.ready.extend(ready);
        if let Some(core) = core {
            self.cores.insert(scope, core);
        }
    }

    /// Execute an admitted command. `None` means the service is stopping.
    async fn run(&mut self, command: Command, stop: &mut watch::Receiver<bool>) -> Option<()> {
        let (venue, config) = (self.venue, self.config);
        let scope = command.scope();
        let state = self.catalogs.get_mut(&scope).expect("admitted scope");
        let loaded = state.loaded.as_ref().expect("admitted catalog");
        let snapshot = Arc::clone(&loaded.snapshot);
        let core = self
            .cores
            .entry(scope)
            .or_insert_with(|| Provider::seeded(venue, scope, config, &loaded.markets));
        let mut finished = Vec::new();
        let loads = &mut self.loads;
        match command {
            Command::Catalog { reply, .. } => {
                let _ = reply.send(Ok(snapshot));
            }
            Command::Snapshot {
                mut request, reply, ..
            } => {
                let work = async {
                    request.prepare(venue, scope, core)?;
                    fetch_snapshot(venue, core, &snapshot.catalog, snapshot.timestamp, request)
                        .await
                };
                let result = drive(stop, loads, &mut finished, work).await?;
                // Stock turns every failed call into an error and stays usable.
                // A panic that escapes it leaves a core in an unknown state.
                if result.is_err() {
                    self.cores.remove(&scope);
                }
                let _ = reply.send(result.unwrap_or_else(|panic| {
                    Err(ExchangeError::UpstreamRequest(format!(
                        "{} CCXT snapshot panicked: {panic}",
                        venue.public_id()
                    )))
                }));
            }
            Command::Statistics { params, reply, .. } => {
                let work = fetch_statistics(venue, core, &snapshot, &params);
                let mut result = drive(stop, loads, &mut finished, work).await?;
                if result.is_err() {
                    self.cores.remove(&scope);
                }
                if let (Ok(Ok(statistics)), Some(failure)) = (&mut result, &state.failure) {
                    // Values are current, but the market list may not be.
                    statistics.complete_catalogs.clear();
                    statistics.source_failures.push(statistics::failure(
                        statistics_profile::catalog_source(venue),
                        &failure.error,
                    ));
                }
                let _ = reply.send(result.unwrap_or_else(|panic| {
                    Err(ExchangeError::UpstreamRequest(format!(
                        "{} CCXT statistics panicked: {panic}",
                        venue.public_id()
                    )))
                }));
            }
            Command::PrepareLive {
                channel,
                topic,
                reply,
                ..
            } => {
                let watch = matches!(
                    channel,
                    RealtimeChannel::OrderBook | RealtimeChannel::Liquidations
                )
                .then(|| state.watch(&snapshot));
                let work = async {
                    let mut prepared =
                        prepare_live(venue, channel, topic, snapshot, core, config).await?;
                    if let Some(watch) = watch {
                        let spec = Arc::get_mut(&mut prepared.spec).expect("unpublished live plan");
                        if channel == RealtimeChannel::OrderBook {
                            spec.book_catalog = Some(watch);
                        } else if spec.symbol == ALL_MARKETS {
                            // The all-market stream resolves every row, and
                            // seeds its live core, from the shared catalog.
                            spec.catalog = Some(watch);
                        }
                    }
                    Ok(prepared)
                };
                let result = drive(stop, loads, &mut finished, work).await?;
                let _ = reply.send(
                    result.unwrap_or_else(|panic| Err(ExchangeError::UpstreamRequest(panic))),
                );
            }
            Command::PrepareStatistics { reply, .. } => {
                let policy =
                    statistics_profile::live_statistics(venue).expect("qualified statistics feed");
                let watch = state.watch(&snapshot);
                let work = policy.feed.prepare(snapshot, config, watch);
                let result = drive(stop, loads, &mut finished, work).await?;
                let _ = reply.send(
                    result.unwrap_or_else(|panic| Err(ExchangeError::UpstreamRequest(panic))),
                );
            }
        }
        for load in finished {
            self.finish_load(load);
        }
        Some(())
    }
}

/// Run one command while metadata loads advance beside it. A panic is returned
/// as its message; `None` means the service is stopping.
async fn drive<T>(
    stop: &mut watch::Receiver<bool>,
    loads: &mut Loads<'_>,
    finished: &mut Vec<FinishedLoad>,
    work: impl Future<Output = T>,
) -> Option<Result<T, String>> {
    let work = std::panic::AssertUnwindSafe(work).catch_unwind();
    tokio::pin!(work);
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => return None,
            result = &mut work => return Some(result.map_err(panic_message)),
            Some(load) = loads.next() => finished.push(load),
        }
    }
}

async fn load_catalog(
    venue: Venue,
    scope: CatalogScope,
    mut core: Provider,
    generation: u64,
) -> FinishedLoad {
    let load = async {
        let markets = core
            .load_markets()
            .await
            .map_err(|error| exchange_error(venue, error))?;
        if markets.is_empty() {
            return Err(ExchangeError::UpstreamData(format!(
                "{} returned an empty catalog for {scope:?}",
                venue.public_id()
            )));
        }
        let catalog = Catalog::from_markets(venue, markets, core.precision_mode()?)?;
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| ExchangeError::Internal(format!("invalid receipt clock: {error}")))?
            .as_millis() as u64;
        let loaded = LoadedCatalog {
            snapshot: Arc::new(CatalogSnapshot {
                venue,
                scope,
                catalog,
                timestamp,
                generation,
            }),
            markets: core.market_state(),
            at: Instant::now(),
        };
        Ok((loaded, core))
    };
    let result = std::panic::AssertUnwindSafe(load)
        .catch_unwind()
        .await
        .unwrap_or_else(|panic| {
            Err(ExchangeError::UpstreamRequest(format!(
                "{} CCXT provider panicked while loading {scope:?}: {}",
                venue.public_id(),
                panic_message(panic)
            )))
        });
    FinishedLoad { scope, result }
}

fn panic_message(panic: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = panic.downcast_ref::<&str>() {
        (*message).to_string()
    } else if let Some(message) = panic.downcast_ref::<String>() {
        message.clone()
    } else {
        "unknown panic payload".to_string()
    }
}

fn owner_stopped(venue: Venue) -> ExchangeError {
    ExchangeError::Internal(format!(
        "{} CCXT catalog owner is stopped",
        venue.public_id()
    ))
}

#[cfg(test)]
mod tests;
