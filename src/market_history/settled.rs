//! `funding_settled`: what every perpetual paid, for the figures that need all
//! of an exchange at once. [`job`] fills the table, [`routes`] answer from it
//! and never ask an exchange.
//!
//! Most rows are the exchange's own. Where it publishes none, and on the two
//! that settle every hour until their daily pass, a row is the rate the
//! recorder saw just before the settlement; it is marked, and goes when the
//! exchange's own arrives.

use rusqlite::{params, Transaction};

use crate::recorder::{DAY, MINUTE};

mod figures;
mod job;
mod routes;

pub use job::Settlements;
pub(super) use routes::{get_grid, get_summary, Kept};

/// How far back the first fill goes, and the longest window of the figures.
const KEPT: i64 = 90 * DAY;
/// Two times this close are the same settlement: exchanges settle up to a
/// second after the hour.
const SAME: i64 = 30 * MINUTE;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS funding_settled (
    market INTEGER NOT NULL,   -- market.id
    time INTEGER NOT NULL,     -- the settlement, ms
    rate REAL NOT NULL,        -- percent of the position, positive when longs pay
    interval INTEGER,          -- ms since the settlement before, where it was known
    sampled INTEGER NOT NULL,  -- 1: the rate seen at that time, 0: the exchange's own
    PRIMARY KEY (market, time)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS funding_fill (
    market INTEGER PRIMARY KEY,
    reached INTEGER NOT NULL,  -- the exchange was asked for everything from here, ms
    until INTEGER NOT NULL,    -- to here
    done INTEGER NOT NULL      -- it has nothing older, or nothing older is wanted
);
CREATE TABLE IF NOT EXISTS funding_sampled (
    exchange TEXT PRIMARY KEY,
    until INTEGER NOT NULL     -- settlements up to this time were looked for, ms
) WITHOUT ROWID;
";

/// How much of a market's own past was asked for.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Fill {
    reached: i64,
    until: i64,
    done: bool,
}

/// What was settled at a time, in percent.
type Rate = (i64, f64);

/// Between two settlements, to the minute. Nobody settles less than daily:
/// longer is a hole.
fn interval_of(before: i64, time: i64) -> Option<i64> {
    let interval = super::join::floor(time - before + MINUTE / 2, MINUTE);
    (1..=DAY).contains(&interval).then_some(interval)
}

/// Stores the exchange's own settlements from `from` on, oldest first, in
/// place of those that were sampled.
fn write_own(
    db: &Transaction,
    market: u32,
    from: i64,
    rates: &[Rate],
    fill: Fill,
) -> rusqlite::Result<()> {
    if let Some((newest, _)) = rates.last() {
        // Later ones stay: the exchange may publish theirs a little late.
        db.prepare_cached(
            "DELETE FROM funding_settled
             WHERE market = ?1 AND time BETWEEN ?2 AND ?3 AND sampled = 1",
        )?
        .execute((market, from - SAME, newest + SAME))?;
    }
    let mut insert = db.prepare_cached(
        "INSERT OR REPLACE INTO funding_settled (market, time, rate, interval, sampled)
         VALUES (?1, ?2, ?3, ?4, 0)",
    )?;
    let mut before = None;
    for (time, rate) in rates {
        let interval = before.and_then(|before| interval_of(before, *time));
        insert.execute((market, time, rate, interval))?;
        before = Some(*time);
    }
    db.prepare_cached(
        "INSERT OR REPLACE INTO funding_fill (market, reached, until, done)
         VALUES (?1, ?2, ?3, ?4)",
    )?
    .execute((market, fill.reached, fill.until, fill.done))?;
    Ok(())
}

/// A rate seen just before a settlement.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Sample {
    market: u32,
    time: i64,
    rate: f64,
    interval: i64,
}

fn write_samples(
    db: &Transaction,
    exchange: &str,
    until: i64,
    samples: &[Sample],
) -> rusqlite::Result<()> {
    let mut insert = db.prepare_cached(
        "INSERT OR REPLACE INTO funding_settled (market, time, rate, interval, sampled)
         SELECT ?1, ?2, ?3, ?4, 1 WHERE NOT EXISTS (
             SELECT 1 FROM funding_settled
             WHERE market = ?1 AND time BETWEEN ?2 - ?5 AND ?2 + ?5 AND sampled = 0)",
    )?;
    for sample in samples {
        insert.execute(params![
            sample.market,
            sample.time,
            sample.rate,
            sample.interval,
            SAME
        ])?;
    }
    db.prepare_cached("INSERT OR REPLACE INTO funding_sampled (exchange, until) VALUES (?1, ?2)")?
        .execute((exchange, until))?;
    Ok(())
}

#[cfg(test)]
mod tests;
