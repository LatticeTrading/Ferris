//! The census: who holds which positions on a venue that lets one ask, how much
//! of the open interest that is, and what the holders changed in the last 24
//! hours.
//!
//! One task per venue ([`Venue`]) reads accounts with or without viewers and
//! feeds everything through its [`Handle`]. The routes answer from memory and
//! never ask a venue.
//!
//! - `CENSUS_STATE_PATH=<file>` runs it. The whole state is written there every
//!   five minutes and at shutdown, and served again after a restart.
//! - `CENSUS_READ=<file>` reads the file of another process whenever it changes,
//!   and asks nobody.
//! - With neither, nothing starts, and the routes answer `503 CENSUS_OFF`.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use parking_lot::{Mutex, RwLock};
use tokio::{sync::watch, task::JoinHandle, time::MissedTickBehavior};

use crate::{hyperliquid::budget::Budget, proxy_cache::now_ms, recorder::DAY, sources};

pub mod hyperliquid;
pub mod jupiter;
pub mod lighter;
mod routes;
mod state;
#[cfg(test)]
mod tests;
pub mod trades;
pub mod twaps;

pub use routes::router;
pub use state::{Account, ExactChange, Liquidation, MarginMode, Position};

use state::{Market, State, VenueState, Weight};

/// The job's name in Hyperliquid's ledger.
pub(crate) const JOB: &str = "census";
const TIDY_EVERY: Duration = Duration::from_secs(60);
const SAVE_EVERY: Duration = Duration::from_secs(300);
/// At another process's file, and at which positions the marks have passed.
const LOOK_EVERY: Duration = Duration::from_secs(10);
/// How long a venue may take to end by itself.
const PATIENCE: Duration = Duration::from_secs(5);

/// A venue whose accounts can be read.
#[async_trait]
pub trait Venue: Send + Sync + 'static {
    /// Ferris's id of the exchange.
    fn id(&self) -> &'static str;

    /// Name and address of the site the data is from.
    fn source(&self) -> (&'static str, &'static str);

    /// Changes come from trades ([`Handle::trade`]), not from comparing each
    /// reading with the last.
    fn exact_changes(&self) -> bool {
        false
    }

    /// Positions nobody confirmed for this long are dropped.
    fn max_age(&self) -> i64 {
        DAY
    }

    /// What it wants to find in [`Restored::memory`] after a restart. Asked
    /// whenever the state is written.
    fn memory(&self) -> Option<serde_json::Value> {
        None
    }

    /// Runs until `stop` says so; soon after that it is ended.
    async fn run(self: Arc<Self>, census: Handle, stop: Stop);
}

/// Says when the server ends.
#[derive(Clone)]
pub struct Stop(watch::Receiver<bool>);

impl Stop {
    pub async fn stopped(&mut self) {
        // An error means that the census is gone.
        let _ = self.0.wait_for(|stopped| *stopped).await;
    }
}

/// What the state file held of a venue.
#[derive(Debug, Default)]
pub struct Restored {
    pub accounts: Vec<RestoredAccount>,
    pub memory: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RestoredAccount {
    pub account: Account,
    pub read_at: i64,
    pub positions: Vec<Position>,
    /// Of all positions, in dollars at the last mark.
    pub value: f64,
}

/// What a venue feeds. Times are in milliseconds.
#[derive(Clone)]
pub struct Handle {
    inner: Arc<Inner>,
    venue: &'static str,
    exact: bool,
}

impl Handle {
    /// Replaces what was known of this account, except its positions.
    pub fn account(&self, account: Account) {
        self.with(|venue| venue.account(account, now()));
    }

    /// All positions of one account: they replace those of its last reading,
    /// with which they are compared unless the venue knows its changes exactly.
    /// An older reading than the last is ignored.
    pub fn positions(&self, key: &str, read_at: i64, positions: Vec<Position>) {
        self.with(|venue| venue.positions(key, read_at, positions, self.exact));
    }

    /// Every position given so far still stood at `at`.
    pub fn confirm(&self, at: i64) {
        self.with(|venue| venue.confirm(at));
    }

    /// The account is no longer followed.
    pub fn forget(&self, key: &str) {
        self.with(|venue| venue.forget(key));
    }

    /// A change known to the trade. It changes no position. Small ones that
    /// belong together are added up before any is left out.
    pub fn trade(&self, change: ExactChange) {
        self.with(|venue| venue.trade(change));
    }

    /// `open_interest_usd` is one side. All numbers handed over here have to be
    /// finite: the file cannot hold others.
    pub fn market(&self, id: &str, base: &str, mark: f64, open_interest_usd: f64) {
        self.set_market(
            id,
            Market {
                base: base.into(),
                mark,
                open_interest: open_interest_usd,
                sides: None,
            },
        );
    }

    /// The same where a pool takes the other side of everybody, so that longs
    /// and shorts are not equal: the open interest served is the larger one.
    pub fn market_sides(&self, id: &str, base: &str, mark: f64, long_usd: f64, short_usd: f64) {
        self.set_market(
            id,
            Market {
                base: base.into(),
                mark,
                open_interest: long_usd.max(short_usd),
                sides: Some((long_usd, short_usd)),
            },
        );
    }

    fn set_market(&self, id: &str, market: Market) {
        self.with(|venue| venue.market(id, market, now()));
    }

    /// The accounts with a position whose liquidation price a mark has passed
    /// since it was read: the ones to read next.
    pub fn passed(&self) -> Vec<String> {
        self.with(|venue| {
            venue.look_through();
            venue.passed().map(String::from).collect()
        })
    }

    pub fn first_pass_done(&self) {
        self.with(|venue| venue.ready = true);
    }

    pub fn restore(&self) -> Restored {
        self.with(|venue| {
            let memory = venue.memory.clone();
            let accounts = venue.accounts.values().filter_map(|entry| {
                let reading = entry.reading.as_ref()?;
                let values = reading.positions.iter().filter_map(|it| venue.value(it));
                Some(RestoredAccount {
                    account: entry.account.clone(),
                    read_at: venue.read_at(reading),
                    positions: reading.positions.clone(),
                    value: values.map(f64::abs).sum(),
                })
            });
            Restored {
                accounts: accounts.collect(),
                memory,
            }
        })
    }

    /// Writes a memory its venue cannot read to a file of its own beside the
    /// census's, which the next save replaces. Another version of the program
    /// may still read it.
    pub fn set_aside(&self, memory: &serde_json::Value) -> std::io::Result<PathBuf> {
        let path = self.inner.path.as_ref().expect("a running census");
        let path = state::beside(path, &format!(".{}", self.venue));
        std::fs::write(&path, serde_json::to_vec(memory)?)?;
        state::set_aside(&path, now())
    }

    fn with<T>(&self, change: impl FnOnce(&mut VenueState) -> T) -> T {
        let mut state = self.inner.state.write();
        let state = state.as_mut().expect("a running census has a state");
        change(state.venues.get_mut(self.venue).expect("a known venue"))
    }
}

#[derive(Debug, Clone, Default)]
pub struct CensusConfig {
    /// Where a census of this process keeps its state.
    pub path: Option<PathBuf>,
    /// The state file of another process.
    pub read: Option<PathBuf>,
}

impl CensusConfig {
    pub fn from_env() -> anyhow::Result<Self> {
        let setting = |name| {
            std::env::var_os(name)
                .filter(|value| !value.to_string_lossy().trim().is_empty())
                .map(PathBuf::from)
        };
        let config = Self {
            path: setting("CENSUS_STATE_PATH"),
            read: setting("CENSUS_READ"),
        };
        anyhow::ensure!(
            config.path.is_none() || config.read.is_none(),
            "CENSUS_STATE_PATH runs a census and CENSUS_READ follows another one: set one of them"
        );
        Ok(config)
    }
}

/// A cheap handle; clones share the census.
#[derive(Clone)]
pub struct Census {
    inner: Arc<Inner>,
}

struct Inner {
    /// `None` while there is nothing to serve: the census is off, or the file
    /// to follow could not be read yet.
    state: RwLock<Option<State>>,
    /// Where it is written, if it runs here.
    path: Option<PathBuf>,
    /// The file it follows.
    read: Option<PathBuf>,
    venues: Vec<Arc<dyn Venue>>,
    budget: Budget,
    stop: watch::Sender<bool>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    /// Held while the file is written. A save goes on when its task is ended,
    /// and the next one has to come after it.
    saving: Mutex<()>,
}

fn now() -> i64 {
    now_ms() as i64
}

impl Census {
    /// `venues` are asked only if the census runs here. Nothing here stops the
    /// server: a file that cannot be read is logged and set aside, one that
    /// cannot be written is logged.
    pub async fn start(config: CensusConfig, venues: Vec<Arc<dyn Venue>>, budget: Budget) -> Self {
        let venues = match config.path {
            Some(_) => venues,
            None => Vec::new(),
        };
        let venues: Vec<_> = (venues.into_iter())
            .filter(|venue| !sources::is_off(venue.id()))
            .collect();
        let state = match &config.path {
            Some(path) => {
                let (path, venues) = (path.clone(), venues.clone());
                let reading = tokio::task::spawn_blocking(move || restored(&path, &venues, now()));
                Some(reading.await.expect("reading a file does not panic"))
            }
            None => None,
        };
        let census = Self {
            inner: Arc::new(Inner {
                state: RwLock::new(state),
                path: config.path,
                read: config.read,
                venues,
                budget,
                stop: watch::channel(false).0,
                tasks: Mutex::default(),
                saving: Mutex::default(),
            }),
        };
        let mut tasks = Vec::new();
        for venue in &census.inner.venues {
            let handle = Handle {
                inner: census.inner.clone(),
                venue: venue.id(),
                exact: venue.exact_changes(),
            };
            let stop = Stop(census.inner.stop.subscribe());
            tasks.push(tokio::spawn(venue.clone().run(handle, stop)));
        }
        if census.inner.path.is_some() {
            tasks.push(tokio::spawn(census.inner.clone().keep()));
        }
        if let Some(path) = census.inner.read.clone() {
            tasks.push(tokio::spawn(census.inner.clone().follow(path)));
        }
        *census.inner.tasks.lock() = tasks;
        census
    }

    /// Ends the venues and writes the state.
    pub async fn stop(&self) {
        self.inner.stop.send_replace(true);
        let tasks = std::mem::take(&mut *self.inner.tasks.lock());
        let deadline = tokio::time::Instant::now() + PATIENCE;
        for mut task in tasks {
            if tokio::time::timeout_at(deadline, &mut task).await.is_err() {
                task.abort();
                let _ = task.await;
            }
        }
        if self.inner.path.is_some() {
            self.inner.clone().save().await;
        }
    }

    /// Something else that has to outlast a restart, by a name of its own. It
    /// is written with the state.
    pub fn set_part(&self, name: &str, part: serde_json::Value) {
        if self.inner.path.is_none() {
            return;
        }
        if let Some(state) = self.inner.state.write().as_mut() {
            state.parts.insert(name.into(), part);
        }
    }

    /// The last [`Self::set_part`], of an earlier or of the followed process too.
    pub fn part(&self, name: &str) -> Option<serde_json::Value> {
        let state = self.inner.state.read();
        state.as_ref()?.parts.get(name).cloned()
    }
}

/// The state of the file, with exactly the venues that run now.
fn restored(path: &Path, venues: &[Arc<dyn Venue>], now: i64) -> State {
    let mut state = match State::read(path) {
        Ok(state) => state,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => State::new(),
        Err(error) => {
            match state::set_aside(path, now) {
                Ok(kept) => tracing::error!(
                    path = %path.display(), %error, kept = %kept.display(),
                    "the census starts empty: its file cannot be read and is kept under another name"
                ),
                Err(refused) => tracing::error!(
                    path = %path.display(), %error, %refused,
                    "the census starts empty: its file cannot be read nor renamed"
                ),
            }
            State::new()
        }
    };
    let mut known = std::mem::take(&mut state.venues);
    for venue in venues {
        let (source, url) = venue.source();
        let mut found = known
            .remove(venue.id())
            .unwrap_or_else(|| VenueState::new(source, url, now));
        found.tidy(now, venue.max_age());
        // With nothing left it is a first pass again.
        found.ready &= found.accounts.values().any(|it| it.reading.is_some());
        state.venues.insert(venue.id().into(), found);
    }
    state
}

impl Inner {
    fn weight(&self) -> Weight {
        Weight {
            last_minute: self.budget.last_minute(),
            census: self.budget.last_minute_of(JOB),
            limit: self.budget.limits().weight,
        }
    }

    /// Tidies the state and writes it, until the census stops.
    async fn keep(self: Arc<Self>) {
        let mut stop = Stop(self.stop.subscribe());
        let mut tidy = tokio::time::interval(TIDY_EVERY);
        let start = tokio::time::Instant::now() + SAVE_EVERY;
        let mut save = tokio::time::interval_at(start, SAVE_EVERY);
        for timer in [&mut tidy, &mut save] {
            timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
        }
        let mut look = tokio::time::interval(LOOK_EVERY);
        look.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = stop.stopped() => return,
                _ = look.tick() => {
                    if let Some(state) = self.state.write().as_mut() {
                        state.venues.values_mut().for_each(VenueState::look_through);
                    }
                }
                _ = tidy.tick() => {
                    if let Some(state) = self.state.write().as_mut() {
                        for venue in &self.venues {
                            let of_venue = state.venues.get_mut(venue.id());
                            of_venue.expect("a known venue").tidy(now(), venue.max_age());
                        }
                    }
                }
                _ = save.tick() => self.clone().save().await,
            }
        }
    }

    async fn save(self: Arc<Self>) {
        let saving = tokio::task::spawn_blocking(move || {
            let _saving = self.saving.lock();
            let (Some(path), Some(mut state)) = (&self.path, self.state.read().clone()) else {
                return;
            };
            state.weight = Some(self.weight());
            for venue in &self.venues {
                if let Some(memory) = venue.memory() {
                    let state = state.venues.get_mut(venue.id()).expect("a known venue");
                    state.memory = Some(memory);
                }
            }
            let folder = path.parent().map_or(Ok(()), std::fs::create_dir_all);
            if let Err(error) = folder.and_then(|()| state.write(path)) {
                tracing::error!(path = %path.display(), %error, "the census was not written");
            }
        });
        if let Err(error) = saving.await {
            tracing::error!(%error, "writing the census failed");
        }
    }

    /// Reads the other process's file whenever it is another one.
    async fn follow(self: Arc<Self>, path: PathBuf) {
        let mut stop = Stop(self.stop.subscribe());
        let mut look = tokio::time::interval(LOOK_EVERY);
        look.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut seen = None;
        loop {
            tokio::select! {
                () = stop.stopped() => return,
                _ = look.tick() => {}
            }
            let (inner, path) = (self.clone(), path.clone());
            let looked = tokio::task::spawn_blocking(move || inner.look(&path, seen));
            match looked.await {
                Ok(now) => seen = now,
                Err(error) => tracing::error!(%error, "following the census failed"),
            }
        }
    }

    /// `seen` is when the file read last was written; returns the same of this
    /// one. What was read before stays until there is something better.
    fn look(&self, path: &Path, seen: Option<SystemTime>) -> Option<SystemTime> {
        let read = std::fs::metadata(path)
            .and_then(|file| file.modified())
            .and_then(|written| {
                if seen == Some(written) {
                    return Ok(seen);
                }
                let mut state = State::read(path)?;
                state.venues.retain(|venue, _| !sources::is_off(venue));
                // It is written every so often, and that takes some time.
                let venues = state.venues.values_mut();
                venues.for_each(|venue| venue.lag = (SAVE_EVERY + TIDY_EVERY).as_millis() as i64);
                *self.state.write() = Some(state);
                Ok(Some(written))
            });
        read.unwrap_or_else(|error| {
            tracing::warn!(path = %path.display(), %error, "the followed census cannot be read");
            seen
        })
    }
}
