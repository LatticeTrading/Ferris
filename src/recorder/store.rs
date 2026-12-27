//! The database: one SQLite file, one writer thread and three read-only
//! connections, for the recorder and for every module that keeps a past.
//!
//! A module makes its tables with [`Store::create`], fills them through
//! [`Store::write`] and reads them with [`Store::read`]. None opens the file
//! itself. What nobody can fetch again it names with [`Store::keep`], and the
//! daily backup takes it along. On a server that only follows production (`RECORDER_READ`) the
//! handle reads production's tables and refuses to write.

use std::{
    ops::ControlFlow,
    panic::{catch_unwind, AssertUnwindSafe},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use parking_lot::Mutex;
use rusqlite::{Connection, OpenFlags, Transaction};
use tokio::sync::{mpsc, oneshot, Semaphore};

use super::closes;

pub(super) const DATABASE: &str = "recorder.sqlite";
const READERS: usize = 3;
/// Tasks waiting for the writer before a caller waits with them.
const QUEUE: usize = 256;
const BUSY_TIMEOUT: Duration = Duration::from_secs(10);
/// A block of a minute's values takes about 1.5 KB. In 4 KB pages a table
/// without row ids moves such rows to pages of their own.
pub(super) const PAGE_SIZE: u32 = 16_384;

#[derive(Debug, Clone, thiserror::Error)]
pub enum StoreError {
    #[error("the recorder is switched off")]
    Off,
    #[error("this server only reads what another one records")]
    ReadOnly,
    #[error("another process writes to {0}")]
    Locked(String),
    #[error("the recorder has stopped")]
    Stopped,
    #[error("{0}")]
    Invalid(String),
    #[error("recorder database: {0}")]
    Database(String),
    #[error("recorder files: {0}")]
    Io(String),
}

impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Database(error.to_string())
    }
}

impl From<std::io::Error> for StoreError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error.to_string())
    }
}

/// `main.` before each name, so that a backup's copy can be made of it.
/// Days and hours are counted from 1970, `field` as in [`super::Field`].
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS main.market (
    id INTEGER PRIMARY KEY,
    market_id TEXT NOT NULL UNIQUE,
    exchange TEXT NOT NULL,
    native_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    type TEXT NOT NULL,
    base TEXT NOT NULL,
    quote TEXT NOT NULL,
    settle TEXT,
    coin TEXT NOT NULL,
    coin_units REAL NOT NULL,
    oi_unit TEXT,             -- coins or dollars
    volume_unit TEXT,
    oi_sides TEXT NOT NULL,   -- one, unknown, or both before oi_both_until (ms)
    oi_both_until INTEGER,
    first_seen INTEGER NOT NULL,
    last_seen INTEGER NOT NULL,
    volume_both_until INTEGER -- volumes before it (ms) count both sides
);
CREATE INDEX IF NOT EXISTS main.market_coin ON market (coin);
CREATE TABLE IF NOT EXISTS main.block (
    market INTEGER NOT NULL,
    field INTEGER NOT NULL,
    day INTEGER NOT NULL,
    filled INTEGER NOT NULL,  -- minutes from the exchange's own history
    data BLOB NOT NULL,       -- block.rs
    PRIMARY KEY (market, field, day)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS main.hourly (
    hour INTEGER NOT NULL,
    field INTEGER NOT NULL,
    data BLOB NOT NULL,       -- 32-bit floats at each market's id
    PRIMARY KEY (hour, field)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS main.total (
    kind INTEGER NOT NULL,    -- 0 all, 1 exchange, 2 coin
    key TEXT NOT NULL,
    hour INTEGER NOT NULL,
    oi_usd REAL,
    volume_usd REAL,
    funding REAL,
    markets INTEGER NOT NULL,
    PRIMARY KEY (kind, key, hour)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS main.book (
    market INTEGER NOT NULL,
    minute INTEGER NOT NULL,  -- since 1970
    spread_bps REAL NOT NULL,
    bids REAL NOT NULL,       -- dollars within 1% of mid
    asks REAL NOT NULL,
    complete INTEGER NOT NULL,
    bids10 REAL NOT NULL,     -- dollars within 10 basis points
    asks10 REAL NOT NULL,
    complete10 INTEGER NOT NULL,
    PRIMARY KEY (market, minute)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS main.backfill (
    market INTEGER NOT NULL,
    field INTEGER NOT NULL,
    oldest INTEGER,           -- the oldest value fetched, ms
    reached INTEGER,          -- how far back the fetch has asked, ms
    done INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (market, field)
) WITHOUT ROWID;
";

/// What a backup leaves out: it can be fetched or worked out again.
const OWN_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS volume_timing (
    exchange TEXT NOT NULL,
    hour INTEGER NOT NULL,
    against TEXT NOT NULL,
    value REAL,                    -- null: too few minutes to compare
    PRIMARY KEY (exchange, hour)
) WITHOUT ROWID;
DROP TABLE IF EXISTS depth;        -- of the first version, never filled
CREATE TABLE IF NOT EXISTS day (
    day INTEGER PRIMARY KEY,       -- packed, or filled later
    hours_due INTEGER NOT NULL,    -- its hourly values lack some of its blocks
    backup_due INTEGER NOT NULL,
    backed_up_at INTEGER
);
CREATE TABLE IF NOT EXISTS coin_due (
    coin TEXT PRIMARY KEY,
    hour INTEGER NOT NULL          -- the next one whose total is added up again
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS kept (  -- the modules' tables a backup takes along
    name TEXT PRIMARY KEY,
    time_column TEXT,              -- null: all of it, every day
    unit INTEGER NOT NULL          -- of that column, in ms
) WITHOUT ROWID;
";

pub(super) fn create_tables(conn: &Connection, schema: &str) -> rusqlite::Result<()> {
    conn.execute_batch(&SCHEMA.replace("main.", &format!("{schema}.")))
}

/// Exchanges whose volume was stored as they give it, which counts what was
/// bought and what was sold, until `market` had `volume_both_until`.
pub(super) const VOLUME_WAS_DOUBLED: &str = "exchange IN ('kucoin', 'extended')";

/// Whether `market` says which volumes are doubled.
pub(super) fn counts_volume_once(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM pragma_table_info('market', 'main')
                        WHERE name = 'volume_both_until')",
        [],
        |row| row.get(0),
    )
}

/// All that is there is doubled. Until when is known once the logs are read.
pub(super) fn mark_doubled_volumes(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute(
        &format!("UPDATE main.market SET volume_both_until = ?1 WHERE {VOLUME_WAS_DOUBLED}"),
        [i64::MAX],
    )?;
    Ok(())
}

pub(super) fn open_writable(folder: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open(folder.join(DATABASE))?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    conn.set_prepared_statement_cache_capacity(64);
    conn.pragma_update(None, "page_size", PAGE_SIZE)?;
    conn.pragma_update_and_check(None, "journal_mode", "WAL", |_| Ok(()))?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.pragma_update_and_check(None, "journal_size_limit", 64 << 20, |_| Ok(()))?;
    create_tables(&conn, "main")?;
    conn.execute_batch(OWN_SCHEMA)?;
    if !counts_volume_once(&conn)? {
        let change = conn.unchecked_transaction()?;
        change.execute_batch("ALTER TABLE market ADD COLUMN volume_both_until INTEGER")?;
        mark_doubled_volumes(&change)?;
        change.commit()?;
    }
    closes::create(&conn)?;
    Ok(conn)
}

pub(super) fn open_read_only(path: &Path) -> rusqlite::Result<Connection> {
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(path, flags)?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    conn.set_prepared_statement_cache_capacity(64);
    Ok(conn)
}

/// Runs `write` in a transaction that is on the disk when this returns, a
/// power cut included. The others may lose their last moments to one.
pub(super) fn durably<T>(
    conn: &mut Connection,
    write: impl FnOnce(&Transaction) -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    conn.pragma_update(None, "synchronous", "FULL")?;
    let result = transact(conn, write);
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    result
}

pub(crate) fn transact<T>(
    conn: &mut Connection,
    write: impl FnOnce(&Transaction) -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    let transaction = conn.transaction()?;
    let value = write(&transaction)?;
    transaction.commit()?;
    Ok(value)
}

/// A table that is not there reads as empty: its module has not run yet, or
/// production is older than this program.
pub(super) fn or_empty<T: Default>(result: rusqlite::Result<T>) -> rusqlite::Result<T> {
    match result {
        Err(error) if error.to_string().contains("no such table") => Ok(T::default()),
        other => other,
    }
}

/// The read-only connections, opened when first needed.
pub(super) struct Readers {
    path: PathBuf,
    idle: Mutex<Vec<Connection>>,
    permits: Arc<Semaphore>,
}

impl Readers {
    pub fn new(folder: &Path) -> Arc<Self> {
        Arc::new(Self {
            path: folder.join(DATABASE),
            idle: Mutex::default(),
            permits: Arc::new(Semaphore::new(READERS)),
        })
    }

    pub async fn read<T: Send + 'static>(
        self: &Arc<Self>,
        read: impl FnOnce(&Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T, StoreError> {
        let permit = self
            .permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| StoreError::Stopped)?;
        let readers = self.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let idle = readers.idle.lock().pop();
            let conn = match idle {
                Some(conn) => conn,
                None => open_read_only(&readers.path)?,
            };
            let value = read(&conn);
            readers.idle.lock().push(conn);
            Ok(value?)
        })
        .await
        .map_err(|error| StoreError::Database(error.to_string()))?
    }

    pub fn close(&self) {
        self.permits.close();
        self.idle.lock().clear();
    }
}

type Task<E> = Box<dyn FnOnce(&mut E) -> ControlFlow<()> + Send>;

/// The way to the thread that owns `E` and with it every write.
pub(super) struct Worker<E> {
    tasks: mpsc::Sender<Task<E>>,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl<E: Send + 'static> Worker<E> {
    pub fn start(name: &str, mut engine: E) -> std::io::Result<Self> {
        let (tasks, mut queue) = mpsc::channel::<Task<E>>(QUEUE);
        let thread = std::thread::Builder::new()
            .name(name.into())
            .spawn(move || {
                while let Some(task) = queue.blocking_recv() {
                    // One module's mistake must not end the recording. A
                    // transaction it had open is rolled back as it unwinds.
                    match catch_unwind(AssertUnwindSafe(|| task(&mut engine))) {
                        Ok(ControlFlow::Continue(())) => {}
                        Ok(ControlFlow::Break(())) => break,
                        Err(_) => tracing::error!("a task of the recorder panicked"),
                    }
                }
            })?;
        Ok(Self {
            tasks,
            thread: Mutex::new(Some(thread)),
        })
    }

    pub fn is_stopped(&self) -> bool {
        self.tasks.is_closed()
    }

    /// Hands over a task without waiting for it.
    pub async fn post(&self, task: impl FnOnce(&mut E) + Send + 'static) -> Result<(), StoreError> {
        self.tasks
            .send(Box::new(move |engine| {
                task(engine);
                ControlFlow::Continue(())
            }))
            .await
            .map_err(|_| StoreError::Stopped)
    }

    pub async fn run<T: Send + 'static>(
        &self,
        task: impl FnOnce(&mut E) -> T + Send + 'static,
    ) -> Result<T, StoreError> {
        let (reply, answer) = oneshot::channel();
        self.post(move |engine| {
            let _ = reply.send(task(engine));
        })
        .await?;
        answer.await.map_err(|_| StoreError::Stopped)
    }

    /// Lets the tasks before it finish, then ends the thread and drops `E`.
    pub async fn stop(&self, last: impl FnOnce(&mut E) + Send + 'static) {
        let _ = self
            .tasks
            .send(Box::new(move |engine| {
                last(engine);
                ControlFlow::Break(())
            }))
            .await;
        if let Some(thread) = self.thread.lock().take() {
            let _ = tokio::task::spawn_blocking(move || thread.join()).await;
        }
    }
}

/// What the backup file of a day takes of a module's table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keep {
    /// The whole table, every day: for small ones that change.
    Whole,
    /// The rows of that day.
    Daily {
        /// The column with the time. Best the first of the primary key, or the
        /// first after one with few values, such as the market.
        column: &'static str,
        /// What it counts, in ms: 1, [`super::HOUR`], [`super::DAY`].
        unit: i64,
    },
}

/// One module's way to its tables.
#[derive(Clone)]
pub struct Store {
    pub(super) readers: Arc<Readers>,
    pub(super) writer: Option<Arc<Worker<super::writer::Writer>>>,
}

impl Store {
    /// Whether this server fills the tables behind it.
    pub fn writes(&self) -> bool {
        self.writer.is_some()
    }

    /// Runs `CREATE TABLE IF NOT EXISTS …` statements. Prefer tables without
    /// row ids, and small integers as keys.
    pub async fn create(&self, schema: &'static str) -> Result<(), StoreError> {
        self.write(move |db| db.execute_batch(schema)).await
    }

    /// Puts a table made with [`Self::create`] into the daily backup, and with
    /// it into a restore. A day is copied once, soon after it ended: rows that
    /// come later are not in its file.
    pub async fn keep(&self, table: &'static str, what: Keep) -> Result<(), StoreError> {
        let writer = self.writer.as_ref().ok_or(StoreError::ReadOnly)?;
        let now = crate::proxy_cache::now_ms() as i64;
        writer
            .run(move |engine| super::backup::keep(engine.database(), table, what, now))
            .await?
    }

    /// One transaction on the writer thread. It holds up the rounds, so work
    /// out what to write before, and split anything longer than a second.
    pub async fn write<T: Send + 'static>(
        &self,
        write: impl FnOnce(&Transaction) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T, StoreError> {
        let writer = self.writer.as_ref().ok_or(StoreError::ReadOnly)?;
        writer
            .run(move |engine| transact(engine.database(), write))
            .await?
            .map_err(StoreError::from)
    }

    /// Runs on one of the read-only connections, off the async workers. A
    /// table nobody has made yet answers `T::default()`.
    pub async fn read<T: Default + Send + 'static>(
        &self,
        read: impl FnOnce(&Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T, StoreError> {
        self.readers.read(move |db| or_empty(read(db))).await
    }
}
