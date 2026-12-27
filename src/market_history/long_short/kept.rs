//! `long_short`: Binance's ratios of every 5 minutes, which it drops after 30
//! days. A day of a series is one row, so that a year takes half a gigabyte.

use std::collections::BTreeMap;

use rusqlite::{Connection, OptionalExtension, Transaction};

use crate::{
    market_history::join::floor,
    models::HistoryMetric,
    recorder::{read::Span, Job, Keep, Recorder, Store, StoreError, DAY, MINUTE},
};

/// Between two values, ms.
pub(super) const STEP: i64 = 5 * MINUTE;
const A_DAY: usize = (DAY / STEP) as usize;
/// Shares are kept in hundredths of a percent.
const HUNDREDTHS: f64 = 100.0;
const MISSING: u16 = u16::MAX;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS long_short (
    market INTEGER NOT NULL,  -- market.id
    kind INTEGER NOT NULL,    -- 0 all accounts, 1 top accounts, 2 top positions
    day INTEGER NOT NULL,     -- since 1970
    -- For each 5 minutes of the day the share that was long at their end:
    -- hundredths of a percent, 16 bits, the low byte first; 65535 is unknown.
    data BLOB NOT NULL,
    -- The day of the last change, since 1970. A daily backup holds the rows of
    -- its day by this: most values of a day come only on the next one.
    written INTEGER NOT NULL,
    PRIMARY KEY (market, kind, day)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS long_short_written ON long_short (written);
CREATE TABLE IF NOT EXISTS long_short_fill (
    market INTEGER NOT NULL,
    kind INTEGER NOT NULL,
    until INTEGER NOT NULL,   -- everything before it was asked for, ms
    asked INTEGER NOT NULL,   -- when that was, ms
    checked INTEGER NOT NULL, -- what is missing before it was asked for twice
    PRIMARY KEY (market, kind)
) WITHOUT ROWID;
";

/// Makes the tables and puts the shares into the daily backup. What was asked
/// for is not in it: after a restore the job goes through the 30 days again.
pub(super) async fn create(store: &Store) -> Result<(), StoreError> {
    store.create(SCHEMA).await?;
    let written = Keep::Daily {
        column: "written",
        unit: DAY,
    };
    store.keep("long_short", written).await
}

/// The numbers are part of the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub(super) enum Kind {
    Accounts = 0,
    TopAccounts = 1,
    TopPositions = 2,
}

impl Kind {
    pub const ALL: [Self; 3] = [Self::Accounts, Self::TopAccounts, Self::TopPositions];

    pub fn of(metric: HistoryMetric) -> Option<Self> {
        match metric {
            HistoryMetric::LongShortAccounts => Some(Self::Accounts),
            HistoryMetric::LongShortTopAccounts => Some(Self::TopAccounts),
            HistoryMetric::LongShortTopPositions => Some(Self::TopPositions),
            _ => None,
        }
    }

    pub fn metric(self) -> HistoryMetric {
        match self {
            Self::Accounts => HistoryMetric::LongShortAccounts,
            Self::TopAccounts => HistoryMetric::LongShortTopAccounts,
            Self::TopPositions => HistoryMetric::LongShortTopPositions,
        }
    }
}

/// Start of a 5-minute bucket, ms, and the share that was long at its end, in
/// percent.
pub(super) type Share = (i64, f64);

/// How far a series is, all in ms.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Progress {
    /// Everything before it was asked for.
    pub until: i64,
    /// When that was.
    pub asked: i64,
    /// What is missing before it was missing twice, about a day apart.
    pub checked: i64,
}

/// The known values of a day, oldest first.
fn shares(day: i64, data: &[u8]) -> impl DoubleEndedIterator<Item = Share> + '_ {
    let values = data.chunks_exact(2).enumerate();
    values.filter_map(move |(slot, bytes)| {
        let value = u16::from_le_bytes([bytes[0], bytes[1]]);
        let time = day * DAY + slot as i64 * STEP;
        (value != MISSING).then(|| (time, f64::from(value) / HUNDREDTHS))
    })
}

/// Stores values beside those there are, and how far the series is with them.
/// `now` in ms.
pub(super) fn write(
    db: &Transaction,
    market: u32,
    kind: Kind,
    new: &[Share],
    progress: Progress,
    now: i64,
) -> rusqlite::Result<()> {
    let mut days: BTreeMap<i64, Vec<Share>> = BTreeMap::new();
    for share in new {
        days.entry(share.0.div_euclid(DAY))
            .or_default()
            .push(*share);
    }
    let mut select = db.prepare_cached(
        "SELECT data FROM long_short WHERE market = ?1 AND kind = ?2 AND day = ?3",
    )?;
    let mut insert = db.prepare_cached(
        "INSERT OR REPLACE INTO long_short (market, kind, day, data, written)
         VALUES (?1, ?2, ?3, ?4, ?5)",
    )?;
    for (day, new) in days {
        let key = (market, kind as u8, day);
        let data: Option<Vec<u8>> = select.query_row(key, |row| row.get(0)).optional()?;
        let known = data.unwrap_or_default();
        let mut data = known.clone();
        data.resize(A_DAY * 2, u8::MAX);
        for (time, share) in new {
            let at = (time.rem_euclid(DAY) / STEP) as usize * 2;
            let value = (share * HUNDREDTHS).round() as u16;
            data[at..at + 2].copy_from_slice(&value.to_le_bytes());
        }
        if data == known {
            continue;
        }
        insert.execute((market, kind as u8, day, data, now.div_euclid(DAY)))?;
    }
    db.prepare_cached(
        "INSERT OR REPLACE INTO long_short_fill (market, kind, until, asked, checked)
         VALUES (?1, ?2, ?3, ?4, ?5)",
    )?
    .execute((
        market,
        kind as u8,
        progress.until,
        progress.asked,
        progress.checked,
    ))?;
    Ok(())
}

/// How far each series is, by market and kind.
pub(super) fn filled(db: &Connection) -> rusqlite::Result<Vec<(u32, u8, Progress)>> {
    db.prepare("SELECT market, kind, until, asked, checked FROM long_short_fill")?
        .query_map([], |row| {
            let progress = Progress {
                until: row.get(2)?,
                asked: row.get(3)?,
                checked: row.get(4)?,
            };
            Ok((row.get(0)?, row.get(1)?, progress))
        })?
        .collect()
}

/// The first bucket without a value among those that start in `from..until`.
pub(super) fn hole(
    db: &Connection,
    market: u32,
    kind: Kind,
    from: i64,
    until: i64,
) -> rusqlite::Result<Option<i64>> {
    let mut query = db.prepare_cached(
        "SELECT day, data FROM long_short
         WHERE market = ?1 AND kind = ?2 AND day BETWEEN ?3 AND ?4 ORDER BY day",
    )?;
    let days = (from.div_euclid(DAY), until.div_euclid(DAY));
    let mut rows = query.query((market, kind as u8, days.0, days.1))?;
    let mut missing = from;
    while let Some(row) = rows.next()? {
        let data: Vec<u8> = row.get(1)?;
        for (time, _) in shares(row.get(0)?, &data) {
            if time > missing {
                return Ok((missing < until).then_some(missing));
            }
            if time == missing {
                missing += STEP;
            }
        }
    }
    Ok((missing < until).then_some(missing))
}

/// The last value of each bucket of `span`, by the bucket's start.
pub(super) async fn read(
    recorder: &Recorder,
    market_id: &str,
    kind: Kind,
    span: Span,
) -> Result<BTreeMap<i64, f64>, StoreError> {
    let Some(market) = recorder.market(market_id) else {
        return Ok(BTreeMap::new());
    };
    let store = recorder.store(recorder.runs(Job::Ratios))?;
    store
        .read(move |db| {
            let mut query = db.prepare_cached(
                "SELECT day, data FROM long_short
                 WHERE market = ?1 AND kind = ?2 AND day BETWEEN ?3 AND ?4 ORDER BY day",
            )?;
            let days = (span.from.div_euclid(DAY), (span.until - 1).div_euclid(DAY));
            let mut rows = query.query((market.id, kind as u8, days.0, days.1))?;
            let mut last = BTreeMap::new();
            while let Some(row) = rows.next()? {
                let data: Vec<u8> = row.get(1)?;
                for (time, share) in shares(row.get(0)?, &data) {
                    if (span.from..span.until).contains(&time) {
                        // In order: the last of a bucket stays.
                        last.insert(floor(time, span.step), share);
                    }
                }
            }
            Ok(last)
        })
        .await
}

/// The first bucket there is a value of, ms.
pub(super) async fn oldest(
    recorder: &Recorder,
    market_id: &str,
    kind: Kind,
) -> Result<Option<i64>, StoreError> {
    let Some(market) = recorder.market(market_id) else {
        return Ok(None);
    };
    let store = recorder.store(recorder.runs(Job::Ratios))?;
    store
        .read(move |db| {
            let first: Option<(i64, Vec<u8>)> = db
                .prepare_cached(
                    "SELECT day, data FROM long_short
                     WHERE market = ?1 AND kind = ?2 ORDER BY day LIMIT 1",
                )?
                .query_row((market.id, kind as u8), |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })
                .optional()?;
            Ok(first.and_then(|(day, data)| {
                let first = shares(day, &data).next();
                first.map(|(time, _)| time)
            }))
        })
        .await
}
