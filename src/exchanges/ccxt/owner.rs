use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    thread,
    time::Duration,
};

use futures_util::FutureExt;
use parking_lot::Mutex;
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::Instant,
};

use crate::{
    config::Config,
    exchanges::{open_interest::Sweep, traits::ExchangeError},
    hyperliquid::Contexts,
    market_stats::MarketStatsSourceSnapshot,
    models::FetchMarketStatsParams,
    realtime::{RealtimeChannel, RealtimeSubscription, RealtimeTopic, ALL_MARKETS},
};

use super::{
    catalog::Catalog,
    catalogs::{pause_after, Catalogs},
    live::{CatalogWatch, LiveHub, LINGER},
    pool::{SnapshotPool, SnapshotReply},
    rest::{SnapshotRequest, SnapshotResponse},
    statistics::{fetch_statistics, report_catalog_failure},
    statistics_profile,
    stream::{live_scope, prepare_live, statistics::StatisticsFeed, PreparedTopic},
    sweeps::Sweeps,
    venue::{CatalogScope, Provider, ProviderConfig, Venue},
    venues::hyperliquid,
};

const COMMAND_CAPACITY: usize = 32;

/// A successful source observation. Cache hits share this allocation and retain
/// its original receipt timestamp and generation.
pub struct CatalogSnapshot {
    pub venue: Venue,
    pub scope: CatalogScope,
    pub catalog: Catalog,
    /// When it was received from the venue, by the wall clock and monotonic.
    pub timestamp: u64,
    pub received_at: Instant,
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
    contexts: Contexts,
    sweeps: Sweeps,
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
        reply: SnapshotReply,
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
        feed: StatisticsFeed,
        scope: CatalogScope,
        reply: oneshot::Sender<Result<PreparedTopic, ExchangeError>>,
    },
    /// The cell that always holds the newest copy, once there is one.
    WatchCatalog {
        scope: CatalogScope,
        reply: oneshot::Sender<Result<Arc<CatalogWatch>, ExchangeError>>,
    },
}

impl Command {
    /// Answer with an error; the requester may be gone.
    fn refuse(self, error: ExchangeError) {
        match self {
            Self::Catalog { reply, .. } => drop(reply.send(Err(error))),
            Self::Snapshot { reply, .. } => drop(reply.send(Err(error))),
            Self::PrepareLive { reply, .. } => drop(reply.send(Err(error))),
            Self::Statistics { reply, .. } => drop(reply.send(Err(error))),
            Self::PrepareStatistics { reply, .. } => drop(reply.send(Err(error))),
            Self::WatchCatalog { reply, .. } => drop(reply.send(Err(error))),
        }
    }
}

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
        let contexts = Contexts::new(
            &config.hyperliquid_base_url,
            crate::hyperliquid::budget().clone(),
        )?;
        let sweeps = Sweeps::new(config)?;
        let mut owners = HashMap::with_capacity(Venue::ALL.len());
        for (venue, config) in configs {
            owners.insert(venue, Owner::start(venue, config, sweeps.clone())?);
        }
        Ok(Self {
            inner: Arc::new(ServiceInner {
                owners,
                live: LiveHub::new(linger),
                contexts,
                sweeps,
            }),
        })
    }

    /// Load the catalogs clients ask for first, without waiting for them. Venues
    /// load side by side and each one's profiles in turn, within its rate limit.
    /// One that fails is asked again after a growing pause and holds up nothing.
    pub fn prewarm(&self) {
        for venue in Venue::ALL {
            let service = self.clone();
            tokio::spawn(async move {
                let mut missing = venue.prewarm().to_vec();
                for failures in 1.. {
                    let mut failed = Vec::new();
                    for scope in missing {
                        if service.catalog(venue, scope).await.is_err() {
                            failed.push(scope);
                        }
                    }
                    if failed.is_empty() || service.inner.owners[&venue].commands.is_closed() {
                        return;
                    }
                    missing = failed;
                    tokio::time::sleep(pause_after(failures)).await;
                }
            });
        }
    }

    /// The current copy, possibly older than the venue's TTL while a reload is
    /// under way; `timestamp` says how old. See [`super::catalogs`].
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
        let shared = response.await.map_err(|_| owner_stopped(venue))??;
        Ok(Arc::unwrap_or_clone(shared))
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

    pub(super) fn open_interest_sweep(&self, venue: Venue, scope: CatalogScope) -> Option<&Sweep> {
        self.inner.sweeps.get(venue, scope)
    }

    pub(super) async fn subscribe_statistics(
        &self,
        venue: Venue,
    ) -> Result<Option<RealtimeSubscription>, ExchangeError> {
        let Some(policy) = statistics_profile::live_statistics(venue) else {
            return Ok(None);
        };
        let commands = &self.inner.owners[&venue].commands;
        let scope = policy.scope;
        let Some(feed) = policy.feed else {
            let (reply, response) = oneshot::channel();
            commands
                .send(Command::WatchCatalog { scope, reply })
                .await
                .map_err(|_| owner_stopped(venue))?;
            let catalog = response.await.map_err(|_| owner_stopped(venue))??;
            return hyperliquid::live::subscribe(&self.inner.contexts, catalog).map(Some);
        };
        let (reply, response) = oneshot::channel();
        commands
            .send(Command::PrepareStatistics { feed, scope, reply })
            .await
            .map_err(|_| owner_stopped(venue))?;
        let prepared = response.await.map_err(|_| owner_stopped(venue))??;
        self.inner.live.subscribe(prepared).await.map(Some)
    }

    /// The newest values of every Hyperliquid perpetual.
    pub fn hyperliquid_contexts(&self) -> Contexts {
        self.inner.contexts.clone()
    }

    pub(crate) async fn shutdown_live(&self) -> Result<(), ExchangeError> {
        self.inner.contexts.shutdown().await;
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
    fn start(venue: Venue, config: ProviderConfig, sweeps: Sweeps) -> Result<Self, ExchangeError> {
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
                runtime.block_on(run_owner(venue, config, sweeps, receiver, stopping));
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
    sweeps: Sweeps,
    mut commands: mpsc::Receiver<Command>,
    mut stop: watch::Receiver<bool>,
) {
    // REST/catalog owners never call watch methods or touch the process-global
    // WS URL registry. Live owners must own an actual URL across ALL channels;
    // creating another instance/thread at that URL would not isolate transport.
    let mut owner = OwnerLoop {
        venue,
        catalogs: Catalogs::new(venue, config.clone()),
        snapshots: SnapshotPool::new(venue, &config),
        config,
        sweeps,
    };
    // Commands whose catalog load just ended go before newer ones.
    let mut released = VecDeque::new();
    loop {
        let command = match released.pop_front() {
            Some(command) => command,
            None => tokio::select! {
                biased;
                _ = stop.changed() => break,
                outcome = owner.catalogs.finished() => {
                    let (waiting, error) = owner.catalogs.settle(outcome);
                    match error {
                        Some(error) => {
                            for command in waiting {
                                if owner.has_answer(&command) {
                                    released.push_back(command);
                                } else {
                                    command.refuse(error.clone());
                                }
                            }
                        }
                        None => released.extend(waiting),
                    }
                    continue;
                }
                command = commands.recv() => match command {
                    Some(command) => command,
                    None => break,
                },
            },
        };
        tokio::select! {
            biased;
            _ = stop.changed() => break,
            () = owner.serve(command) => {}
        }
    }
}

struct OwnerLoop {
    venue: Venue,
    config: ProviderConfig,
    /// A command that finds no usable copy parks here and is served again once
    /// the load has ended, so no arm waits for a load itself.
    catalogs: Catalogs<Command>,
    snapshots: SnapshotPool,
    sweeps: Sweeps,
}

impl OwnerLoop {
    /// Whether the kept copy answers a command that waited for a newer one in
    /// vain. It then says that the symbol is unknown, not that the load failed.
    fn has_answer(&self, command: &Command) -> bool {
        match command {
            Command::Snapshot { scope, .. } => self.catalogs.current(*scope),
            Command::PrepareLive { scope, .. } => self.catalogs.loaded(*scope).is_some(),
            _ => false,
        }
    }

    async fn serve(&mut self, command: Command) {
        match command {
            Command::Catalog {
                scope,
                observed_generation,
                reply,
            } => {
                let copy = match observed_generation {
                    None => self.catalogs.usable(scope),
                    Some(observed) => self
                        .catalogs
                        .loaded(scope)
                        .filter(|loaded| loaded.snapshot.generation > observed),
                };
                match copy {
                    Some(loaded) => drop(reply.send(Ok(Arc::clone(&loaded.snapshot)))),
                    None => self.catalogs.park(
                        scope,
                        Command::Catalog {
                            scope,
                            observed_generation,
                            reply,
                        },
                    ),
                }
            }
            Command::Snapshot {
                scope,
                mut request,
                reply,
            } => {
                if self.catalogs.usable(scope).is_some()
                    && self
                        .catalogs
                        .awaits_listing(scope, request.symbol(), request.params())
                {
                    self.catalogs.park(
                        scope,
                        Command::Snapshot {
                            scope,
                            request,
                            reply,
                        },
                    );
                    return;
                }
                let Some(loaded) = self.catalogs.usable(scope) else {
                    // What the source cannot do is refused before any request.
                    let provider = Provider::new(self.venue, scope, &self.config);
                    match request.prepare(self.venue, scope, &provider) {
                        Ok(()) => self.catalogs.park(
                            scope,
                            Command::Snapshot {
                                scope,
                                request,
                                reply,
                            },
                        ),
                        Err(error) => drop(reply.send(Err(error))),
                    }
                    return;
                };
                match isolated(async { request.prepare(self.venue, scope, &loaded.provider) }).await
                {
                    Ok(()) => {
                        self.snapshots
                            .submit(&loaded.snapshot, &loaded.provider, request, reply)
                    }
                    Err(error) => drop(reply.send(Err(error))),
                }
            }
            Command::PrepareLive {
                scope,
                channel,
                topic,
                reply,
            } => {
                // Attaching a viewer waits for no reload but for a symbol that
                // may be new. Live feeds follow the catalog cell, so the reload
                // it starts still reaches a feed opened from older metadata.
                self.catalogs.refresh(scope);
                if topic.symbol != ALL_MARKETS
                    && self
                        .catalogs
                        .awaits_listing(scope, &topic.symbol, &topic.params)
                {
                    self.catalogs.park(
                        scope,
                        Command::PrepareLive {
                            scope,
                            channel,
                            topic,
                            reply,
                        },
                    );
                    return;
                }
                let watch = matches!(
                    channel,
                    RealtimeChannel::OrderBook | RealtimeChannel::Liquidations
                )
                .then(|| self.catalogs.watch(scope))
                .flatten();
                let Some(loaded) = self.catalogs.loaded(scope) else {
                    self.catalogs.park(
                        scope,
                        Command::PrepareLive {
                            scope,
                            channel,
                            topic,
                            reply,
                        },
                    );
                    return;
                };
                let result = isolated(async {
                    let mut prepared = prepare_live(
                        self.venue,
                        channel,
                        topic,
                        Arc::clone(&loaded.snapshot),
                        &loaded.provider,
                        &self.config,
                    )
                    .await?;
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
                let _ = reply.send(result);
            }
            Command::Statistics {
                scope,
                params,
                reply,
            } => {
                if reply.is_closed() {
                    return;
                }
                let Some(loaded) = self.catalogs.usable(scope) else {
                    self.catalogs.park(
                        scope,
                        Command::Statistics {
                            scope,
                            params,
                            reply,
                        },
                    );
                    return;
                };
                let (venue, snapshot) = (self.venue, Arc::clone(&loaded.snapshot));
                let catalog_failure = loaded.failed.clone();
                // A failed call drops this fork, never the loaded catalog.
                let mut provider = loaded.provider.fork();
                let sweep = self.sweeps.get(venue, scope).cloned();
                tokio::spawn(async move {
                    let mut result = isolated(fetch_statistics(
                        venue,
                        &mut provider,
                        &snapshot,
                        &params,
                        sweep,
                    ))
                    .await;
                    if let (Ok(statistics), Some(error)) = (&mut result, &catalog_failure) {
                        report_catalog_failure(venue, statistics, error);
                    }
                    let _ = reply.send(result);
                });
            }
            Command::PrepareStatistics { feed, scope, reply } => {
                let (Some(watch), Some(loaded)) =
                    (self.catalogs.watch(scope), self.catalogs.loaded(scope))
                else {
                    self.catalogs
                        .park(scope, Command::PrepareStatistics { feed, scope, reply });
                    return;
                };
                let snapshot = Arc::clone(&loaded.snapshot);
                let result = isolated(feed.prepare(snapshot, &self.config, watch)).await;
                let _ = reply.send(result);
            }
            Command::WatchCatalog { scope, reply } => match self.catalogs.watch(scope) {
                Some(watch) => drop(reply.send(Ok(watch))),
                None => self
                    .catalogs
                    .park(scope, Command::WatchCatalog { scope, reply }),
            },
        }
    }
}

/// Stock reports many failures by panicking; one must not take the owner down.
async fn isolated<T>(
    work: impl std::future::Future<Output = Result<T, ExchangeError>>,
) -> Result<T, ExchangeError> {
    std::panic::AssertUnwindSafe(work)
        .catch_unwind()
        .await
        .unwrap_or_else(|panic| Err(ExchangeError::UpstreamRequest(panic_message(panic))))
}

pub(super) fn panic_message(panic: Box<dyn std::any::Any + Send>) -> String {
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
