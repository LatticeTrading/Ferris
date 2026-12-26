use std::{
    cell::Cell,
    collections::{HashMap, VecDeque},
    future::Future,
    rc::Rc,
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
    flights::{Flights, Reply},
    live::{CatalogWatch, LiveHub, LINGER},
    rest::{fetch_snapshot, Operation, SnapshotRequest, SnapshotResponse},
    statistics::{self, fetch_statistics},
    statistics_profile,
    stream::{live_scope, prepare_live, PreparedTopic},
    venue::{exchange_error, CatalogScope, MarketState, Provider, ProviderConfig, Venue},
    venues::rate_limit_pauses,
};

/// Commands one lane queues before its senders wait.
const COMMAND_CAPACITY: usize = 32;
/// A REST call the exchange has not answered for this long no longer holds back
/// the next one. It is also the least time between two such calls, so it must
/// exceed the limiter's spacing after any call that may be overtaken.
const SLOW_CALL: Duration = Duration::from_millis(1_200);
/// REST calls one venue may have in flight when all of them are slow.
const MAX_REST_CALLS: usize = 4;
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
    commands: Commands,
    snapshots: Flights,
    stop: watch::Sender<bool>,
    finished: watch::Receiver<bool>,
    thread: Mutex<Option<thread::JoinHandle<()>>>,
}

/// The queues of one owner's lanes. They are separate, so a slow or full lane
/// delays no command of another.
#[derive(Clone)]
struct Commands {
    /// Answered from memory: catalog reads and live subscriptions.
    catalog: mpsc::Sender<Command>,
    rest: mpsc::Sender<Command>,
    statistics: mpsc::Sender<Command>,
}

impl Commands {
    async fn send(&self, command: Command) -> Result<(), mpsc::error::SendError<Command>> {
        let lane = match command {
            Command::Snapshot { .. } => &self.rest,
            Command::Statistics { .. } => &self.statistics,
            Command::Catalog { .. }
            | Command::PrepareLive { .. }
            | Command::PrepareStatistics { .. } => &self.catalog,
        };
        lane.send(command).await
    }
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
        reply: Reply,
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

    /// What a REST command asks for.
    fn operation(&self) -> Option<Operation> {
        match self {
            Self::Snapshot { request, .. } => Some(request.operation()),
            _ => None,
        }
    }

    fn fail(self, error: ExchangeError) {
        match self {
            Self::Catalog { reply, .. } => drop(reply.send(Err(error))),
            Self::Snapshot { reply, .. } => reply.send(Err(error)),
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

    /// Equal requests pending at the same time share one command and its result.
    pub(super) async fn snapshot(
        &self,
        venue: Venue,
        request: SnapshotRequest,
    ) -> Result<SnapshotResponse, ExchangeError> {
        let scope = request.scope(venue)?;
        let owner = &self.inner.owners[&venue];
        owner
            .snapshots
            .join(scope, request, |request, reply, response| {
                let commands = owner.commands.clone();
                async move {
                    commands
                        .send(Command::Snapshot {
                            scope,
                            request,
                            reply,
                        })
                        .await
                        .map_err(|_| owner_stopped(venue))?;
                    response.await.map_err(|_| owner_stopped(venue))?
                }
            })
            .await
            .map(Arc::unwrap_or_clone)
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
        let (catalog, catalog_queue) = mpsc::channel(COMMAND_CAPACITY);
        let (rest, rest_queue) = mpsc::channel(COMMAND_CAPACITY);
        let (statistics, statistics_queue) = mpsc::channel(COMMAND_CAPACITY);
        let (stop, stopping) = watch::channel(false);
        let (finished_tx, finished) = watch::channel(false);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| ExchangeError::Internal(format!("CCXT runtime failed: {error}")))?;
        let thread = thread::Builder::new()
            .name(format!("ccxt-{}-catalog", venue.public_id()))
            .spawn(move || {
                let queues = [catalog_queue, rest_queue, statistics_queue];
                let owner = Acquisition::new(venue, &config, queues);
                runtime.block_on(run_owner(owner, stopping));
                drop(runtime);
                finished_tx.send_replace(true);
            })
            .map_err(|error| ExchangeError::Internal(format!("CCXT owner failed: {error}")))?;
        Ok(Self {
            commands: Commands {
                catalog,
                rest,
                statistics,
            },
            snapshots: Flights::default(),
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

async fn run_owner(mut owner: Acquisition<'_>, mut stop: watch::Receiver<bool>) {
    // REST/catalog owners never call watch methods or touch the process-global
    // WS URL registry. Live owners must own an actual URL across ALL channels;
    // creating another instance/thread at that URL would not isolate transport.
    loop {
        let command = tokio::select! {
            biased;
            _ = stop.changed() => break,
            Some(load) = owner.loads.next() => {
                owner.finish_load(load);
                continue;
            }
            command = owner.queue.next() => match command {
                Some(command) => command,
                None => break,
            },
            Some(command) = owner.rest.next() => command,
            Some(command) = owner.statistics.next() => command,
        };
        if let Some(command) = owner.admit(command) {
            owner.run(command).await;
        }
    }
}

struct Queue {
    commands: mpsc::Receiver<Command>,
    /// Commands whose load has finished, then those a lane may choose from.
    ready: VecDeque<Command>,
}

impl Queue {
    fn new(commands: mpsc::Receiver<Command>) -> Self {
        Self {
            commands,
            ready: VecDeque::new(),
        }
    }

    async fn next(&mut self) -> Option<Command> {
        match self.ready.pop_front() {
            Some(command) => Some(command),
            None => self.commands.recv().await,
        }
    }
}

/// A stock core with markets, and the catalog generation they come from.
struct Core {
    provider: Provider,
    generation: u64,
    /// The last call this core made, in the order its lane started them.
    call: u64,
}

/// A stock call owns its core and hands it back when it is done. A panic that
/// escapes stock leaves the core in an unknown state, so then there is none.
type Call<'a> = LocalBoxFuture<'a, FinishedCall>;

struct FinishedCall {
    call: u64,
    scope: CatalogScope,
    core: Option<Core>,
}

/// When a call last went to the exchange. Empty while it waits for the limiter
/// or, after a refusal, to be repeated, and for good if nothing may overtake it.
type Sent = Rc<Cell<Option<Instant>>>;

struct InFlight {
    call: u64,
    /// What a REST call asks for: one endpoint can hang while others work.
    operation: Option<Operation>,
    sent: Sent,
}

/// Upstream calls on cores no other lane uses. They run one at a time, except
/// that a slow call lets the next one start, up to `max_calls`.
struct Lane<'a> {
    queue: Queue,
    calls: FuturesUnordered<Call<'a>>,
    max_calls: usize,
    /// Number of calls started.
    started: u64,
    in_flight: Vec<InFlight>,
    /// One idle core per scope, with its connection and rate limiter.
    cores: HashMap<CatalogScope, Core>,
    /// The newest catalog of each scope. Cores with older markets are dropped as
    /// soon as they are idle, because those tables are large.
    generations: HashMap<CatalogScope, u64>,
}

impl<'a> Lane<'a> {
    fn new(commands: mpsc::Receiver<Command>, max_calls: usize) -> Self {
        Self {
            queue: Queue::new(commands),
            calls: FuturesUnordered::new(),
            max_calls,
            started: 0,
            in_flight: Vec::new(),
            cores: HashMap::new(),
            generations: HashMap::new(),
        }
    }

    /// Finish calls until another may start, then take the next command.
    /// Dropping this future loses neither.
    async fn next(&mut self) -> Option<Command> {
        loop {
            let now = Instant::now();
            let sent = self.in_flight.iter();
            let Some(last) = sent.map(|call| call.sent.get().unwrap_or(now)).max() else {
                return self.queue.next().await;
            };
            let free_at = last + SLOW_CALL;
            let room = self.in_flight.len() < self.max_calls;
            let free = room && free_at <= now;
            if free {
                while self.queue.ready.len() < COMMAND_CAPACITY {
                    let Ok(command) = self.queue.commands.try_recv() else {
                        break;
                    };
                    self.queue.ready.push_back(command);
                }
                if let Some(command) = self.choose() {
                    return Some(command);
                }
            }
            let space = self.queue.ready.len() < COMMAND_CAPACITY;
            tokio::select! {
                biased;
                Some(finished) = self.calls.next() => self.finish(finished),
                Some(command) = self.queue.commands.recv(), if free && space => {
                    self.queue.ready.push_back(command);
                }
                _ = tokio::time::sleep_until(free_at.into()), if room && !free => {}
            }
        }
    }

    /// The oldest command that asks for something the slow calls do not, or else
    /// the oldest. The last free call is kept for the former, so one hung
    /// endpoint cannot take them all.
    fn choose(&mut self) -> Option<Command> {
        let slow = &self.in_flight;
        let other = self.queue.ready.iter().position(|command| {
            let operation = command.operation();
            slow.iter().all(|call| call.operation != operation)
        });
        let next = other.or((slow.len() + 1 < self.max_calls).then_some(0))?;
        self.queue.ready.remove(next)
    }

    fn finish(&mut self, FinishedCall { call, scope, core }: FinishedCall) {
        self.in_flight.retain(|running| running.call != call);
        // Keep the core used last. An older one would not make the next call
        // wait for the cost of the last.
        let idle = self.cores.get(&scope).map_or(0, |idle| idle.call);
        if let Some(core) = core
            .filter(|core| core.generation == self.generations[&scope])
            .filter(|core| core.call > idle)
        {
            self.cores.insert(scope, core);
        }
    }

    /// Drop the idle core of a refreshed scope.
    fn refresh(&mut self, scope: CatalogScope, generation: u64) {
        self.generations.insert(scope, generation);
        self.cores.remove(&scope);
    }

    /// Register a new call and take a core of `scope` for it that knows the
    /// markets of `loaded`.
    fn start(
        &mut self,
        venue: Venue,
        scope: CatalogScope,
        config: &ProviderConfig,
        loaded: &LoadedCatalog,
        operation: Option<Operation>,
    ) -> (Core, Sent) {
        let generation = loaded.snapshot.generation;
        let mut core = self.cores.remove(&scope).unwrap_or_else(|| Core {
            provider: Provider::seeded(venue, scope, config, &loaded.markets),
            generation,
            call: 0,
        });
        self.started += 1;
        core.call = self.started;
        let sent = Sent::default();
        self.in_flight.push(InFlight {
            call: self.started,
            operation,
            sent: Rc::clone(&sent),
        });
        (core, sent)
    }
}

/// Everything one owner thread holds. Its lanes and metadata loads advance side
/// by side, each on cores of its own.
struct Acquisition<'a> {
    venue: Venue,
    config: &'a ProviderConfig,
    catalogs: HashMap<CatalogScope, CatalogState>,
    loads: Loads<'a>,
    /// A core that never loads or calls, for stock's static tables.
    tables: Option<Provider>,
    /// Catalog and prepare commands; nothing they do waits for the exchange.
    queue: Queue,
    rest: Lane<'a>,
    statistics: Lane<'a>,
}

impl<'a> Acquisition<'a> {
    fn new(
        venue: Venue,
        config: &'a ProviderConfig,
        [catalog, rest, statistics]: [mpsc::Receiver<Command>; 3],
    ) -> Self {
        Self {
            venue,
            config,
            catalogs: HashMap::new(),
            loads: FuturesUnordered::new(),
            tables: None,
            queue: Queue::new(catalog),
            rest: Lane::new(rest, MAX_REST_CALLS),
            statistics: Lane::new(statistics, 1),
        }
    }

    /// Return `command` if the loaded catalog can answer it, or park it until a
    /// load finishes. Either way at most one load per scope is in flight.
    fn admit(&mut self, mut command: Command) -> Option<Command> {
        let scope = command.scope();
        if let Command::Snapshot { request, reply, .. } = &mut command {
            // Every caller has left.
            if reply.is_abandoned() {
                return None;
            }
            let tables = static_tables(&mut self.tables, self.venue, self.config);
            if let Err(error) = request.prepare(self.venue, scope, tables) {
                command.fail(error);
                return None;
            }
        }
        let ttl = self.config.catalog_ttl();
        let now = Instant::now();
        let state = self.catalogs.entry(scope).or_default();
        let wait = state.needs_load(&command, ttl, now) || state.awaits_listing(&command, ttl, now);
        if !state.loading && (wait || state.refresh_due(now)) {
            self.start_load(scope);
        }
        if !wait {
            return Some(command);
        }
        self.state(scope).waiting.push(command);
        None
    }

    fn state(&mut self, scope: CatalogScope) -> &mut CatalogState {
        self.catalogs.get_mut(&scope).expect("admitted scope")
    }

    fn start_load(&mut self, scope: CatalogScope) {
        let core = Provider::new(self.venue, scope, self.config);
        let state = self.state(scope);
        state.loading = true;
        let generation = state
            .loaded
            .as_ref()
            .map_or(1, |loaded| loaded.snapshot.generation + 1);
        self.loads
            .push(load_catalog(self.venue, scope, core, generation).boxed_local());
    }

    /// Publish a loaded catalog, or keep the previous one and retry later. Then
    /// return the waiting commands to their lanes.
    fn finish_load(&mut self, FinishedLoad { scope, result }: FinishedLoad) {
        let venue = self.venue.public_id();
        let ttl = self.config.catalog_ttl();
        let state = self.catalogs.get_mut(&scope).expect("admitted scope");
        state.loading = false;
        let waiting = std::mem::take(&mut state.waiting);
        let result = match result {
            Ok((loaded, provider)) => {
                if state.failure.take().is_some() && state.loaded.is_some() {
                    tracing::info!("{venue} {scope:?} catalog refresh recovered");
                }
                state.refresh_at = Some(loaded.at + ttl);
                let snapshot = Arc::clone(&loaded.snapshot);
                if let Some(watch) = &state.watch {
                    watch.publish(Arc::clone(&snapshot));
                }
                state.loaded = Some(loaded);
                let generation = snapshot.generation;
                self.rest.refresh(scope, generation);
                self.statistics.refresh(scope, generation);
                // The next REST call reuses the connection of this load.
                self.rest.cores.insert(
                    scope,
                    Core {
                        provider,
                        generation,
                        call: 0,
                    },
                );
                Ok(snapshot)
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
                Err(error)
            }
        };
        let now = Instant::now();
        for command in waiting {
            match (command, &result) {
                (Command::Catalog { reply, .. }, _) => {
                    let _ = reply.send(result.clone());
                }
                (command, Err(error)) if state.needs_load(&command, ttl, now) => {
                    command.fail(error.clone())
                }
                (command, _) => {
                    let queue = match command {
                        Command::Snapshot { .. } => &mut self.rest.queue,
                        Command::Statistics { .. } => &mut self.statistics.queue,
                        _ => &mut self.queue,
                    };
                    queue.ready.push_back(command);
                }
            }
        }
    }

    /// Answer an admitted command, or start its upstream call on its lane.
    async fn run(&mut self, command: Command) {
        let (venue, config) = (self.venue, self.config);
        let scope = command.scope();
        let state = self.catalogs.get_mut(&scope).expect("admitted scope");
        let loaded = state.loaded.as_ref().expect("admitted catalog");
        let snapshot = Arc::clone(&loaded.snapshot);
        match command {
            Command::Catalog { reply, .. } => {
                let _ = reply.send(Ok(snapshot));
            }
            Command::Snapshot { request, reply, .. } => {
                let operation = Some(request.operation());
                let (mut core, sent) = self.rest.start(venue, scope, config, loaded, operation);
                let call = core.call;
                self.rest.calls.push(
                    async move {
                        // Not part of the exchange's response time.
                        core.provider.wait_for_limiter().await;
                        if !request.is_large() {
                            sent.set(Some(Instant::now()));
                        }
                        let pauses = rate_limit_pauses(venue);
                        let pause = async |length| {
                            // Nothing may overtake this call meanwhile.
                            let before = sent.take();
                            tokio::time::sleep(length).await;
                            sent.set(before.map(|_| Instant::now()));
                        };
                        let attempt = async || {
                            fetch_snapshot(
                                venue,
                                &mut core.provider,
                                &snapshot.catalog,
                                snapshot.timestamp,
                                &request,
                            )
                            .await
                        };
                        let run = reply.run(config.request_timeout(), pauses, pause, attempt);
                        let result = catch_panic(run).await;
                        let core = result.is_ok().then_some(core);
                        reply.send(result.unwrap_or_else(|panic| {
                            Err(ExchangeError::UpstreamRequest(format!(
                                "{} CCXT snapshot panicked: {panic}",
                                venue.public_id()
                            )))
                        }));
                        FinishedCall { call, scope, core }
                    }
                    .boxed_local(),
                );
            }
            Command::Statistics { params, reply, .. } => {
                let failure = state.failure.as_ref().map(|failure| failure.error.clone());
                let (mut core, _) = self.statistics.start(venue, scope, config, loaded, None);
                let call = core.call;
                self.statistics.calls.push(
                    async move {
                        let mut result = catch_panic(fetch_statistics(
                            venue,
                            &mut core.provider,
                            &snapshot,
                            &params,
                        ))
                        .await;
                        let core = result.is_ok().then_some(core);
                        if let (Ok(Ok(statistics)), Some(error)) = (&mut result, &failure) {
                            // Values are current, but the market list may not be.
                            statistics.complete_catalogs.clear();
                            statistics.source_failures.push(statistics::failure(
                                statistics_profile::catalog_source(venue),
                                error,
                            ));
                        }
                        let _ = reply.send(result.unwrap_or_else(|panic| {
                            Err(ExchangeError::UpstreamRequest(format!(
                                "{} CCXT statistics panicked: {panic}",
                                venue.public_id()
                            )))
                        }));
                        FinishedCall { call, scope, core }
                    }
                    .boxed_local(),
                );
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
                let tables = static_tables(&mut self.tables, venue, config);
                let result = catch_panic(async {
                    let mut prepared =
                        prepare_live(venue, channel, topic, snapshot, tables, config).await?;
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
                })
                .await;
                let _ = reply.send(
                    result.unwrap_or_else(|panic| Err(ExchangeError::UpstreamRequest(panic))),
                );
            }
            Command::PrepareStatistics { reply, .. } => {
                let policy =
                    statistics_profile::live_statistics(venue).expect("qualified statistics feed");
                let watch = state.watch(&snapshot);
                let result = catch_panic(policy.feed.prepare(snapshot, config, watch)).await;
                let _ = reply.send(
                    result.unwrap_or_else(|panic| Err(ExchangeError::UpstreamRequest(panic))),
                );
            }
        }
    }
}

fn static_tables<'t>(
    tables: &'t mut Option<Provider>,
    venue: Venue,
    config: &ProviderConfig,
) -> &'t Provider {
    tables.get_or_insert_with(|| Provider::new(venue, CatalogScope::Default, config))
}

/// The output of `work`, or the message of a panic that escaped it.
async fn catch_panic<T>(work: impl Future<Output = T>) -> Result<T, String> {
    std::panic::AssertUnwindSafe(work)
        .catch_unwind()
        .await
        .map_err(panic_message)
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
    let result = catch_panic(load).await.unwrap_or_else(|panic| {
        Err(ExchangeError::UpstreamRequest(format!(
            "{} CCXT provider panicked while loading {scope:?}: {panic}",
            venue.public_id()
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
