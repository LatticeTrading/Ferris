//! The recorder: five values of every market, every minute, kept for ever in
//! one SQLite file.
//!
//! A round appends to the log of its UTC day and to that day in memory. Ten
//! minutes after midnight the day is packed into the database, copied into a
//! backup file of its own, and its log deleted. Everything is stored as the
//! exchange gave it, with its unit beside it, and converted when it is read.
//!
//! - `RECORDER_PATH=<folder>` records there. Only one process can.
//! - `RECORDER_READ=<folder>` follows what another process records, writes
//!   nothing and asks no exchange. With both, rounds, totals and markets come
//!   from there, and only the jobs named in `RECORDER_JOBS` write to
//!   `RECORDER_PATH`.
//! - With neither, there is no file and no job.
//!
//! The minute rounds that fill it are in [`rounds`], what the exchanges keep of
//! the time before is fetched in [`past`].
//!
//! Nothing here stops the server: a folder that cannot be used is logged, and
//! the recorder is off.

use std::{
    collections::{BTreeSet, HashMap},
    path::{Path, PathBuf},
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use parking_lot::{Mutex, RwLock};
use tokio::{sync::watch, task::JoinHandle};

use crate::{exchanges::budget::Ban, proxy_cache::now_ms};

mod backup;
mod block;
pub mod books;
mod compared;
mod day;
mod figures;
mod follower;
mod live;
mod log;
mod market;
mod oi_profile;
pub mod past;
pub mod read;
pub mod rounds;
mod routes;
pub mod store;
#[cfg(test)]
mod tests;
mod totals;
mod unusual;
mod writer;

pub(crate) use block::six_digits;
pub use books::Book;
pub use compared::{Compared, Depth};
pub use figures::{ExchangeState, Figures, MarketFigures, DEPTH_MIN_OI_USD, WINDOWS};
pub(crate) use market::is_dollar;
pub use market::{Amount, Identity, Market, Sides, Unit};
pub use oi_profile::{OiProfile, ProfileRow};
pub use routes::router;
pub(crate) use routes::RouteError;
pub use store::{Keep, Store, StoreError};
pub use totals::{Funding, Group, MarketTotals};
pub use unusual::{Deviation, Measure, Unusual};

use follower::Follower;
use live::Live;
use store::{Readers, Worker, DATABASE};
use writer::Writer;

pub const MINUTE: i64 = 60_000;
pub const HOUR: i64 = 60 * MINUTE;
pub const DAY: i64 = 24 * HOUR;
/// Minutes in a day.
const MINUTES: usize = 1_440;
/// The rounds of a minute are in by this time of it.
const TICK_AT: i64 = 50_000;

fn day_of(at: i64) -> i64 {
    at.div_euclid(DAY)
}

fn hour_of(at: i64) -> i64 {
    at.div_euclid(HOUR)
}

/// What is stored of a market. The numbers are part of the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Field {
    /// One side. [`Market::oi_unit`] says of what.
    OpenInterest = 0,
    /// Per unit of the base, in the quote, as is the index.
    Mark = 1,
    Index = 2,
    /// Percent a year.
    Funding = 3,
    /// Of the last 24 hours. [`Market::volume_unit`] says of what.
    Volume = 4,
}

const FIELDS: [Field; 5] = [
    Field::OpenInterest,
    Field::Mark,
    Field::Index,
    Field::Funding,
    Field::Volume,
];

/// What runs without a viewer to fill the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Job {
    /// The minute rounds.
    Rounds,
    /// The exchanges' own past.
    Past,
    /// Settled funding.
    Funding,
    /// Long/short ratios.
    Ratios,
    Books,
    /// Daily closes.
    Closes,
    Liquidations,
    /// Hyperliquid's files on the apps that trade through it.
    Apps,
    /// Hyperliquid's own figures.
    Network,
}

const JOBS: [(&str, Job); 9] = [
    ("rounds", Job::Rounds),
    ("past", Job::Past),
    ("funding", Job::Funding),
    ("ratios", Job::Ratios),
    ("books", Job::Books),
    ("closes", Job::Closes),
    ("liquidations", Job::Liquidations),
    ("apps", Job::Apps),
    ("network", Job::Network),
];

impl FromStr for Job {
    type Err = StoreError;

    fn from_str(name: &str) -> Result<Self, StoreError> {
        let job = JOBS.iter().find(|(known, _)| *known == name);
        job.map(|(_, job)| *job).ok_or_else(|| {
            let known: Vec<_> = JOBS.iter().map(|(known, _)| *known).collect();
            StoreError::Invalid(format!(
                "RECORDER_JOBS names `{name}`; it takes {}",
                known.join(", ")
            ))
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct RecorderConfig {
    pub path: Option<PathBuf>,
    pub read: Option<PathBuf>,
    /// `None`: all of them.
    pub jobs: Option<BTreeSet<Job>>,
}

impl RecorderConfig {
    pub fn from_env() -> Result<Self, StoreError> {
        let setting = |name| {
            std::env::var(name)
                .ok()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        let jobs = setting("RECORDER_JOBS")
            .map(|names| names.split(',').map(|name| name.trim().parse()).collect())
            .transpose()?;
        Ok(Self {
            path: setting("RECORDER_PATH").map(PathBuf::from),
            read: setting("RECORDER_READ").map(PathBuf::from),
            jobs,
        })
    }
}

/// A value and when the exchange's answer with it arrived, ms.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Reading {
    pub value: f64,
    pub received_at: i64,
}

/// What one exchange answered for one minute.
#[derive(Debug, Clone)]
pub struct Round {
    /// The minute it stands for, ms.
    pub slot: i64,
    pub exchange: String,
    pub rows: Vec<RoundRow>,
}

/// One market of a round. [`RoundRow::from_stats`] makes it of a statistics
/// row. A value whose receipt time was stored already is left out, so handing
/// over the same observation twice is harmless.
#[derive(Debug, Clone, PartialEq)]
pub struct RoundRow {
    pub identity: Identity,
    /// What `open_interest` counts, as far as it is known.
    pub oi_sides: Sides,
    pub open_interest: Option<Amount>,
    pub mark: Option<Reading>,
    pub index: Option<Reading>,
    /// Percent a year.
    pub funding: Option<Reading>,
    /// Of the last 24 hours.
    pub volume: Option<Amount>,
}

impl RoundRow {
    fn has_value(&self) -> bool {
        let amounts = [&self.open_interest, &self.volume];
        amounts
            .into_iter()
            .flatten()
            .any(|amount| amount.coins.or(amount.dollars).is_some())
            || self.mark.or(self.index).or(self.funding).is_some()
    }
}

/// A piece of an exchange's own past, for [`Recorder::fill`].
#[derive(Debug, Clone)]
pub struct Fill {
    pub market_id: String,
    pub field: Field,
    /// Of open interest and volume. It must be the one the market is stored
    /// in, [`Market::oi_unit`] or [`Market::volume_unit`].
    pub unit: Option<Unit>,
    /// Time in ms and value. Open interest counts one side.
    pub points: Vec<(i64, f64)>,
}

/// What a database's thread does once a minute.
trait Engine: Send + 'static {
    fn tick(&mut self, now: i64);
}

/// Where the rounds are read.
struct Recorded {
    live: Arc<RwLock<Live>>,
    readers: Arc<Readers>,
    figures: watch::Receiver<Option<Arc<Figures>>>,
}

enum Running {
    Writer(Arc<Worker<Writer>>),
    Follower(Arc<Worker<Follower>>),
}

struct Inner {
    recorded: Option<Recorded>,
    /// The database this process writes.
    own: Option<Store>,
    /// Whether the rounds come from another process.
    follows: bool,
    jobs: Option<BTreeSet<Job>>,
    running: Vec<Running>,
    timers: Vec<JoinHandle<()>>,
    /// By exchange.
    bans: Mutex<HashMap<String, Arc<Ban>>>,
}

#[derive(Clone)]
pub struct Recorder {
    inner: Arc<Inner>,
}

impl Recorder {
    /// Opens what the settings name, and brings back the running day. Never
    /// fails: what cannot be opened is logged and stays off.
    pub async fn start(config: RecorderConfig) -> Self {
        let now = now_ms() as i64;
        let RecorderConfig { path, read, jobs } = config;
        let mut inner = Inner {
            recorded: None,
            own: None,
            follows: read.is_some(),
            jobs,
            running: Vec::new(),
            timers: Vec::new(),
            bans: Mutex::default(),
        };
        let mut own_folder = None;
        if let Some(folder) = path {
            match open("recorder", &folder, now, {
                let folder = folder.clone();
                move |live, figures| Writer::open(&folder, live, figures, now)
            })
            .await
            {
                Ok((recorded, worker)) => {
                    tracing::info!(path = %folder.display(), "recording");
                    inner.own = Some(Store {
                        readers: recorded.readers.clone(),
                        writer: Some(worker.clone()),
                    });
                    inner.timers.push(tick_each_minute(worker.clone()));
                    inner.running.push(Running::Writer(worker));
                    inner.recorded = Some(recorded);
                    own_folder = Some(folder);
                }
                Err(error) => {
                    tracing::error!(%error, path = %folder.display(), "nothing is recorded")
                }
            }
        }
        if let Some(folder) = read {
            let books = own_folder.filter(|_| names(&inner.jobs, Job::Books));
            inner.recorded = match open("recorder-read", &folder, now, {
                let folder = folder.clone();
                move |live, figures| Follower::open(folder, books, live, figures, now)
            })
            .await
            {
                Ok((recorded, worker)) => {
                    tracing::info!(path = %folder.display(), "following a recorder");
                    inner.timers.push(tick_each_minute(worker.clone()));
                    inner.running.push(Running::Follower(worker));
                    Some(recorded)
                }
                Err(error) => {
                    tracing::error!(%error, path = %folder.display(), "no recorder to follow");
                    None
                }
            };
        }
        Self {
            inner: Arc::new(inner),
        }
    }

    /// Ends the recorder. What was recorded is on the disk by then.
    pub async fn stop(&self) {
        for timer in &self.inner.timers {
            timer.abort();
        }
        for running in &self.inner.running {
            match running {
                Running::Writer(worker) => worker.stop(Writer::close).await,
                Running::Follower(worker) => worker.stop(|_| ()).await,
            }
        }
        let own = self.inner.own.as_ref().map(|store| &store.readers);
        let recorded = self.inner.recorded.as_ref().map(|r| &r.readers);
        for readers in own.into_iter().chain(recorded) {
            readers.close();
        }
    }

    /// Whether there are rounds to read.
    pub fn is_on(&self) -> bool {
        self.inner.recorded.is_some()
    }

    /// Whether this process has to do `job`.
    pub fn runs(&self, job: Job) -> bool {
        self.inner.own.is_some()
            && names(&self.inner.jobs, job)
            && !(job == Job::Rounds && self.inner.follows)
    }

    /// The database for a module's own tables. `writes` says whether this
    /// process fills them, for a job `recorder.runs(job)`: then it is this
    /// process's file. Otherwise it is the one the rounds are read from.
    pub fn store(&self, writes: bool) -> Result<Store, StoreError> {
        match &self.inner.own {
            Some(own) if writes || !self.inner.follows => Ok(own.clone()),
            _ => Ok(Store {
                readers: self.recorded()?.readers.clone(),
                writer: None,
            }),
        }
    }

    /// What every job that asks `exchange` waits for, and reports to.
    pub(crate) fn ban(&self, exchange: &str) -> Arc<Ban> {
        let mut bans = self.inner.bans.lock();
        bans.entry(exchange.into()).or_default().clone()
    }

    fn recorded(&self) -> Result<&Recorded, StoreError> {
        self.inner.recorded.as_ref().ok_or(StoreError::Off)
    }

    fn writer(&self) -> Result<&Worker<Writer>, StoreError> {
        match &self.inner.own {
            Some(store) => store.writer.as_deref().ok_or(StoreError::ReadOnly),
            None if self.is_on() => Err(StoreError::ReadOnly),
            None => Err(StoreError::Off),
        }
    }

    /// Stores one exchange's round and returns how many of its markets had
    /// something new. An error is also what `GET /v1/recorder` then says of
    /// the exchange; its values stay in memory if only the disk refused them.
    pub async fn record(&self, round: Round) -> Result<usize, StoreError> {
        let writer = self.writer()?;
        if self.inner.follows {
            return Err(StoreError::ReadOnly);
        }
        let now = now_ms() as i64;
        writer.run(move |writer| writer.record(round, now)).await?
    }

    /// Says why an exchange has no round, until its next one.
    pub async fn round_failed(&self, exchange: &str, message: String) -> Result<(), StoreError> {
        let exchange = exchange.to_string();
        self.writer()?
            .run(move |writer| writer.failed(exchange, message))
            .await
    }

    /// Writes an exchange's own past into the minutes that have no value and
    /// returns how many there were. The market must have been recorded.
    pub async fn fill(&self, fill: Fill) -> Result<usize, StoreError> {
        let writer = self.writer()?;
        let market = self.known(&fill.market_id)?;
        let stored = match fill.field {
            Field::OpenInterest => Some(market.oi_unit),
            Field::Volume => Some(market.volume_unit),
            _ => None,
        };
        // A market no round had an amount of takes the unit of its past.
        let first_unit = match (stored, fill.unit) {
            (None, _) => None,
            (Some(None), Some(unit)) => Some(unit),
            (Some(stored), given) if stored == given => None,
            (Some(stored), given) => {
                return Err(StoreError::Invalid(format!(
                    "{} is stored in {stored:?}, not in {given:?}",
                    fill.market_id
                )));
            }
        };
        let now = now_ms() as i64;
        writer
            .run(move |writer| {
                if let Some(unit) = first_unit {
                    writer.set_unit(market.id, fill.field, unit)?;
                }
                writer.fill(market.id, fill.field, &fill.points, now)
            })
            .await?
    }

    /// Notes that everything back to `reached` has been asked for, and whether
    /// the exchange has nothing older. [`Recorder::backfills`] reads it.
    pub async fn note_backfill(
        &self,
        market_id: &str,
        field: Field,
        reached: i64,
        done: bool,
    ) -> Result<(), StoreError> {
        let market = self.known(market_id)?.id;
        self.store(true)?
            .write(move |db| {
                db.prepare_cached(
                    "INSERT INTO backfill (market, field, reached, done) VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT (market, field) DO UPDATE SET reached = ?3, done = ?4",
                )?
                .execute((market, field as u8, reached, done))?;
                Ok(())
            })
            .await
    }

    /// Stores what books showed. Markets never recorded are left out.
    pub async fn record_books(&self, books: Vec<Book>) -> Result<(), StoreError> {
        let books: Vec<_> = books
            .into_iter()
            .filter_map(|book| Some((self.market(&book.market_id)?.id, book)))
            .collect();
        self.store(true)?
            .write(move |db| {
                let mut insert = db.prepare_cached(
                    "INSERT OR REPLACE INTO book (market, minute, spread_bps, bids, asks, complete,
                                                  bids10, asks10, complete10)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                )?;
                for (market, book) in books {
                    let (wide, narrow) = (book.one_percent, book.ten_bps);
                    insert.execute((
                        market,
                        book.at.div_euclid(MINUTE),
                        book.spread_bps,
                        wide.bids,
                        wide.asks,
                        wide.complete,
                        narrow.bids,
                        narrow.asks,
                        narrow.complete,
                    ))?;
                }
                Ok(())
            })
            .await
    }

    /// Stores daily closes of one market, each with any time of its day in ms,
    /// and that the exchange was asked for the days from `asked.0` until
    /// `asked.1`. Days asked before and these must leave no gap between them.
    /// [`Recorder::closes`] reads both.
    pub async fn record_closes(
        &self,
        market_id: &str,
        asked: (i64, i64),
        closes: Vec<(i64, f64)>,
    ) -> Result<(), StoreError> {
        let market = self.known(market_id)?.id;
        self.store(true)?
            .write(move |db| {
                let mut insert = db.prepare_cached(
                    "INSERT OR REPLACE INTO daily_close (market, day, close) VALUES (?1, ?2, ?3)",
                )?;
                for (day, close) in closes {
                    insert.execute((market, day_of(day), close))?;
                }
                db.prepare_cached(
                    "INSERT INTO daily_close_asked (market, first, until) VALUES (?1, ?2, ?3)
                     ON CONFLICT (market) DO UPDATE
                     SET first = min(first, excluded.first), until = max(until, excluded.until)",
                )?
                .execute((market, day_of(asked.0), day_of(asked.1)))?;
                Ok(())
            })
            .await
    }

    /// The state after the last round: what `/v1/recorder…` answers from.
    /// Waits for the first one after a start.
    pub async fn figures(&self) -> Result<Arc<Figures>, StoreError> {
        let mut figures = self.recorded()?.figures.clone();
        let latest = figures
            .wait_for(Option::is_some)
            .await
            .map_err(|_| StoreError::Stopped)?;
        latest.clone().ok_or(StoreError::Stopped)
    }

    /// The same without waiting: `None` before the first round.
    pub fn latest_figures(&self) -> Option<Arc<Figures>> {
        self.recorded().ok()?.figures.borrow().clone()
    }

    fn known(&self, market_id: &str) -> Result<Arc<Market>, StoreError> {
        self.recorded()?;
        self.market(market_id)
            .ok_or_else(|| StoreError::Invalid(format!("{market_id} was never recorded")))
    }
}

/// Builds the database in `folder` from the day files in `backups`.
pub fn restore(folder: &Path, backups: &Path) -> Result<usize, StoreError> {
    backup::restore(folder, backups)
}

fn names(jobs: &Option<BTreeSet<Job>>, job: Job) -> bool {
    jobs.as_ref().is_none_or(|jobs| jobs.contains(&job))
}

type FiguresSender = watch::Sender<Option<Arc<Figures>>>;

/// Opens an engine off the async workers and gives it a thread of its own.
async fn open<E: Engine>(
    name: &'static str,
    folder: &Path,
    now: i64,
    open: impl FnOnce(Arc<RwLock<Live>>, FiguresSender) -> Result<E, StoreError> + Send + 'static,
) -> Result<(Recorded, Arc<Worker<E>>), StoreError> {
    let live = Arc::new(RwLock::new(Live::default()));
    let (sender, figures) = watch::channel(None);
    let opened = live.clone();
    let engine = tokio::task::spawn_blocking(move || open(opened, sender))
        .await
        .map_err(|error| StoreError::Io(error.to_string()))??;
    let worker = Worker::start(name, engine)?;
    // Packs what became due while nothing ran, before the first round.
    worker.post(move |engine: &mut E| engine.tick(now)).await?;
    let recorded = Recorded {
        live,
        readers: Readers::new(folder),
        figures,
    };
    Ok((recorded, Arc::new(worker)))
}

fn tick_each_minute<E: Engine>(worker: Arc<Worker<E>>) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let now = now_ms() as i64;
            let wait = (TICK_AT - now).rem_euclid(MINUTE).max(1);
            tokio::time::sleep(Duration::from_millis(wait as u64)).await;
            let tick = worker.run(|engine| engine.tick(now_ms() as i64)).await;
            if tick.is_err() && worker.is_stopped() {
                return;
            }
        }
    })
}

/// The database and what SQLite has not merged into it yet.
fn database_bytes(folder: &Path) -> u64 {
    [DATABASE.to_string(), format!("{DATABASE}-wal")]
        .iter()
        .filter_map(|name| std::fs::metadata(folder.join(name)).ok())
        .map(|file| file.len())
        .sum()
}
