//! The tables, what writes them and what reads them.

use std::{
    collections::{BTreeMap, HashMap},
    time::Duration,
};

use rusqlite::{Connection, OptionalExtension, Transaction};
use tokio::{sync::mpsc, time::Instant};

use crate::{
    models::Liquidation,
    proxy_cache::now_ms,
    recorder::{Keep, Store, StoreError, HOUR},
};

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS liquidation_market (
    id INTEGER PRIMARY KEY,
    exchange TEXT NOT NULL,
    native_id TEXT NOT NULL,
    market_id TEXT,            -- null while the catalog does not know it
    symbol TEXT,
    amount_unit TEXT,
    amount_currency TEXT,
    notional_currency TEXT,
    since INTEGER,             -- ms; where each market is asked for by name
    UNIQUE (exchange, native_id)
);
CREATE TABLE IF NOT EXISTS liquidation (
    market INTEGER NOT NULL,
    time INTEGER NOT NULL,     -- ms
    key INTEGER NOT NULL,      -- the exchange's id, else made of the row
    side INTEGER,              -- of the forced order: 1 buys, -1 sells
    price REAL,
    amount REAL,
    notional REAL,
    PRIMARY KEY (market, time, key)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS liquidation_span (
    source TEXT NOT NULL,      -- read without a break
    since INTEGER NOT NULL,    -- ms
    until INTEGER NOT NULL,
    PRIMARY KEY (source, since)
) WITHOUT ROWID;
";

pub(super) async fn create(store: &Store) -> Result<(), StoreError> {
    store.create(SCHEMA).await?;
    let column = "time";
    let daily = Keep::Daily { column, unit: 1 };
    store.keep("liquidation", daily).await?;
    store.keep("liquidation_market", Keep::Whole).await?;
    store.keep("liquidation_span", Keep::Whole).await
}

/// What is stored of a market.
#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct Names {
    pub exchange: String,
    pub native_id: String,
    pub market_id: Option<String>,
    pub symbol: Option<String>,
    pub amount_unit: Option<String>,
    pub amount_currency: Option<String>,
    pub notional_currency: Option<String>,
    /// Since when it is asked for, where that is done market by market.
    pub since: Option<i64>,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct Row {
    pub market: Names,
    pub time: i64,
    pub key: i64,
    pub side: Option<i64>,
    pub price: Option<f64>,
    pub amount: Option<f64>,
    pub notional: Option<f64>,
}

impl Row {
    /// `None` for a row without a time.
    pub fn new(row: &Liquidation) -> Option<Self> {
        let side = match row.side.as_deref() {
            Some("buy") => Some(1),
            Some("sell") => Some(-1),
            _ => None,
        };
        let amount_unit = serde_json::to_value(row.amount_unit).ok();
        let id = row.id.as_deref().and_then(|id| id.parse().ok());
        Some(Self {
            time: i64::try_from(row.timestamp?).ok()?,
            key: id.unwrap_or_else(|| fingerprint(side, row.price, row.amount)),
            side,
            price: row.price,
            amount: Some(row.amount),
            notional: row.notional,
            market: Names {
                exchange: row.exchange.clone(),
                native_id: row.exchange_market_id.clone(),
                market_id: row.market_id.clone(),
                symbol: row.symbol.clone(),
                amount_unit: amount_unit.and_then(|unit| Some(unit.as_str()?.to_string())),
                amount_currency: row.amount_currency.clone(),
                notional_currency: row.notional_currency.clone(),
                since: None,
            },
        })
    }
}

/// FNV-1a: the same row gets the same key in every version of this program.
fn fingerprint(side: Option<i64>, price: Option<f64>, amount: f64) -> i64 {
    let parts = [
        side.unwrap_or(0) as u64,
        price.unwrap_or(0.0).to_bits(),
        amount.to_bits(),
    ];
    let bytes = parts.into_iter().flat_map(u64::to_le_bytes);
    bytes.fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    }) as i64
}

/// The rows of one message. Two that are equal in everything are two
/// liquidations; the same message again adds none.
pub(super) fn rows(message: &[Liquidation]) -> Vec<Row> {
    let mut seen: HashMap<(String, i64, i64), i64> = HashMap::new();
    let rows = message.iter().filter_map(Row::new);
    rows.map(|mut row| {
        let id = (row.market.native_id.clone(), row.time, row.key);
        let before = seen.entry(id).or_default();
        row.key = row.key.wrapping_add(*before);
        *before += 1;
        row
    })
    .collect()
}

/// The id of a market's rows. What is known of it replaces what was not.
pub(super) fn market(db: &Transaction, names: &Names) -> rusqlite::Result<i64> {
    db.prepare_cached(
        "INSERT INTO liquidation_market (exchange, native_id, market_id, symbol, amount_unit,
             amount_currency, notional_currency, since)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
         ON CONFLICT (exchange, native_id) DO UPDATE SET
             market_id = COALESCE(excluded.market_id, market_id),
             symbol = COALESCE(excluded.symbol, symbol),
             amount_unit = IIF(excluded.market_id IS NULL,
                 COALESCE(amount_unit, excluded.amount_unit),
                 COALESCE(excluded.amount_unit, amount_unit)),
             amount_currency = COALESCE(excluded.amount_currency, amount_currency),
             notional_currency = COALESCE(excluded.notional_currency, notional_currency),
             since = COALESCE(since, excluded.since)
         RETURNING id",
    )?
    .query_row(
        (
            &names.exchange,
            &names.native_id,
            &names.market_id,
            &names.symbol,
            &names.amount_unit,
            &names.amount_currency,
            &names.notional_currency,
            names.since,
        ),
        |row| row.get(0),
    )
}

/// Stores rows; one that is there already is replaced.
pub(super) fn save(db: &Transaction, rows: &[Row]) -> rusqlite::Result<()> {
    let mut ids: HashMap<(&str, &str), i64> = HashMap::new();
    let mut insert = db.prepare_cached(
        "INSERT OR REPLACE INTO liquidation (market, time, key, side, price, amount, notional)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
    )?;
    for row in rows {
        let key = (&*row.market.exchange, &*row.market.native_id);
        let id = match ids.get(&key) {
            Some(id) => *id,
            None => *ids.entry(key).or_insert(market(db, &row.market)?),
        };
        insert.execute((
            id,
            row.time,
            row.key,
            row.side,
            row.price,
            row.amount,
            row.notional,
        ))?;
    }
    Ok(())
}

/// A stretch of time a source was read without a break, ms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Covered {
    pub since: i64,
    pub until: i64,
}

pub(super) fn cover(db: &Transaction, source: &str, span: Covered) -> rusqlite::Result<()> {
    db.prepare_cached(
        "INSERT INTO liquidation_span (source, since, until) VALUES (?1, ?2, ?3)
         ON CONFLICT (source, since) DO UPDATE SET until = MAX(until, excluded.until)",
    )?
    .execute((source, span.since, span.until))?;
    Ok(())
}

/// The last stretch of a source.
pub(super) fn last_covered(db: &Connection, source: &str) -> rusqlite::Result<Option<Covered>> {
    db.prepare_cached(
        "SELECT since, until FROM liquidation_span WHERE source = ?1 ORDER BY since DESC LIMIT 1",
    )?
    .query_row([source], |row| {
        Ok(Covered {
            since: row.get(0)?,
            until: row.get(1)?,
        })
    })
    .optional()
}

/// What a socket tells the [`Sink`].
pub(super) enum Event {
    Rows(Vec<Row>),
    /// Markets that are asked for from now on.
    Markets(Vec<Names>),
    /// This source is being read, and has been since the last such event.
    Up(&'static str),
    /// Whatever comes next of this source, something before it may be missing.
    Down(&'static str),
}

/// The way of the sockets to the database.
#[derive(Clone)]
pub(super) struct Sink(mpsc::UnboundedSender<Event>);

/// Rows wait this long for others to be written with them.
const GATHER: Duration = Duration::from_secs(1);
/// How often an open stretch is written. A kill loses this much of it.
const MARK_EVERY: Duration = Duration::from_secs(30);

impl Sink {
    pub fn start(store: Store) -> Self {
        let (sender, events) = mpsc::unbounded_channel();
        tokio::spawn(write_events(store, events));
        Self(sender)
    }

    pub fn is_closed(&self) -> bool {
        self.0.is_closed()
    }

    /// False once the recorder has stopped.
    pub fn send(&self, event: Event) -> bool {
        self.0.send(event).is_ok()
    }
}

#[derive(Clone, Default)]
struct Pending {
    rows: Vec<Row>,
    markets: Vec<Names>,
    /// Finished and open stretches by source and start.
    spans: BTreeMap<(&'static str, i64), i64>,
    /// Whether a stretch began or ended.
    changed: bool,
}

impl Pending {
    fn is_empty(&self) -> bool {
        self.rows.is_empty() && self.markets.is_empty() && !self.changed
    }
}

async fn write_events(store: Store, mut events: mpsc::UnboundedReceiver<Event>) {
    let mut pending = Pending::default();
    // Start of the stretch each source is in.
    let mut open: HashMap<&'static str, i64> = HashMap::new();
    let mut tick = tokio::time::interval(GATHER);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut marked = Instant::now();
    loop {
        let ended = tokio::select! {
            event = events.recv() => match event {
                Some(Event::Rows(rows)) => { pending.rows.extend(rows); continue; }
                Some(Event::Markets(markets)) => { pending.markets.extend(markets); continue; }
                Some(Event::Up(source)) => {
                    let now = now_ms() as i64;
                    let since = *open.entry(source).or_insert_with(|| {
                        pending.changed = true;
                        now
                    });
                    pending.spans.insert((source, since), now);
                    continue;
                }
                Some(Event::Down(source)) => {
                    pending.changed |= open.remove(source).is_some();
                    continue;
                }
                None => true,
            },
            _ = tick.tick() => false,
        };
        let due = !pending.is_empty() || marked.elapsed() >= MARK_EVERY;
        if !(ended || due && !(pending.is_empty() && pending.spans.is_empty())) {
            continue;
        }
        let batch = pending.clone();
        let written = store
            .write(move |db| {
                for names in &batch.markets {
                    market(db, names)?;
                }
                save(db, &batch.rows)?;
                batch.spans.iter().try_for_each(|((source, since), until)| {
                    let (since, until) = (*since, *until);
                    cover(db, source, Covered { since, until })
                })
            })
            .await;
        match written {
            Ok(()) => {
                pending = Pending::default();
                marked = Instant::now();
            }
            Err(StoreError::Stopped) => return,
            // Tried again with what came meanwhile.
            Err(error) => tracing::error!(%error, "liquidations could not be stored"),
        }
        if ended {
            return;
        }
    }
}

/// A stored row with its market's names.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Found {
    pub names: std::sync::Arc<Names>,
    pub time: i64,
    pub key: i64,
    pub side: Option<i64>,
    pub price: Option<f64>,
    pub amount: Option<f64>,
    pub notional: Option<f64>,
}

/// Which rows [`newest`] looks for: all from `since` to before `until`.
#[derive(Debug, Clone)]
pub(super) struct Query {
    pub exchange: String,
    pub market_id: Option<String>,
    pub since: i64,
    pub until: i64,
    pub limit: usize,
}

/// The newest rows, oldest first, and whether there are more.
pub(super) fn newest(db: &Connection, query: &Query) -> rusqlite::Result<(Vec<Found>, bool)> {
    let markets: Vec<(i64, std::sync::Arc<Names>)> = db
        .prepare_cached(
            "SELECT id, exchange, native_id, market_id, symbol, amount_unit, amount_currency,
                    notional_currency, since
             FROM liquidation_market WHERE exchange = ?1 AND (?2 IS NULL OR market_id = ?2)",
        )?
        .query_map((&query.exchange, &query.market_id), |row| {
            let names = Names {
                exchange: row.get(1)?,
                native_id: row.get(2)?,
                market_id: row.get(3)?,
                symbol: row.get(4)?,
                amount_unit: row.get(5)?,
                amount_currency: row.get(6)?,
                notional_currency: row.get(7)?,
                since: row.get(8)?,
            };
            Ok((row.get(0)?, names.into()))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let mut read = db.prepare_cached(
        "SELECT time, key, side, price, amount, notional FROM liquidation
         WHERE market = ?1 AND time >= ?2 AND time < ?3",
    )?;
    // From the end in growing steps: a busy week has far more than a page.
    let mut found: Vec<Found> = Vec::new();
    let (mut until, mut step) = (query.until, HOUR);
    while until > query.since && found.len() <= query.limit {
        let since = query.since.max(until - step);
        for (id, names) in &markets {
            let rows = read.query_map((id, since, until), |row| {
                Ok(Found {
                    names: names.clone(),
                    time: row.get(0)?,
                    key: row.get(1)?,
                    side: row.get(2)?,
                    price: row.get(3)?,
                    amount: row.get(4)?,
                    notional: row.get(5)?,
                })
            })?;
            for row in rows {
                found.push(row?);
            }
        }
        (until, step) = (since, step * 4);
    }
    found.sort_by(|a, b| {
        let key = |row: &Found| (row.time, row.key);
        key(a)
            .cmp(&key(b))
            .then_with(|| a.names.native_id.cmp(&b.names.native_id))
    });
    let more = found.len() > query.limit;
    if more {
        found.drain(..found.len() - query.limit);
    }
    Ok((found, more))
}

/// When all of `sources` were read, oldest first.
pub(super) fn covered(db: &Connection, sources: &[&str]) -> rusqlite::Result<Vec<Covered>> {
    let mut read = db.prepare_cached(
        "SELECT since, until FROM liquidation_span WHERE source = ?1 ORDER BY since",
    )?;
    let mut common: Option<Vec<Covered>> = None;
    for source in sources {
        let spans: Vec<Covered> = read
            .query_map([source], |row| {
                Ok(Covered {
                    since: row.get(0)?,
                    until: row.get(1)?,
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
        common = Some(match common {
            None => spans,
            Some(before) => overlaps(&before, &spans),
        });
    }
    Ok(common.unwrap_or_default())
}

fn overlaps(a: &[Covered], b: &[Covered]) -> Vec<Covered> {
    let mut both = Vec::new();
    let (mut i, mut j) = (0, 0);
    while let (Some(x), Some(y)) = (a.get(i), b.get(j)) {
        let (since, until) = (x.since.max(y.since), x.until.min(y.until));
        if since < until {
            both.push(Covered { since, until });
        }
        if x.until <= y.until {
            i += 1;
        } else {
            j += 1;
        }
    }
    both
}
