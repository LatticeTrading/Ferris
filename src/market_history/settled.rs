//! `funding_settled`: what every perpetual paid, for the figures that need all
//! of an exchange at once. [`job`] fills the table, [`routes`] answer from it
//! and never ask an exchange.
//!
//! Most rows are the exchange's own. Where it publishes none, and on the two
//! that settle every hour until their daily pass, a row is the rate the
//! recorder saw just before the settlement; it is marked, and goes when the
//! exchange's own arrives.

use rusqlite::{params, Connection, OptionalExtension, Transaction};

use crate::recorder::{DAY, HOUR, MINUTE};

mod figures;
mod job;
mod routes;
mod stored;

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
CREATE TABLE IF NOT EXISTS funding_interval (
    market INTEGER NOT NULL,
    first INTEGER NOT NULL,    -- from this look at the exchange, ms
    last INTEGER NOT NULL,     -- to this one it said the same
    interval INTEGER NOT NULL, -- between two settlements, ms
    PRIMARY KEY (market, first)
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

/// A time in which an exchange always named the same interval.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Stretch {
    first: i64,
    last: i64,
    interval: i64,
}

/// The interval a settlement ended: what the exchange said within the hour
/// before it, or both before and after it. `None` if it can't be told, also
/// because it changed in between. `stretches` are one market's, oldest first.
fn interval_at(stretches: &[Stretch], settlement: i64) -> Option<i64> {
    let before = stretches
        .iter()
        .rev()
        .find(|stretch| stretch.first < settlement)?;
    (settlement <= before.last + HOUR).then_some(before.interval)
}

fn stretches(db: &Connection, market: u32) -> rusqlite::Result<Vec<Stretch>> {
    db.prepare_cached(
        "SELECT first, last, interval FROM funding_interval WHERE market = ?1 ORDER BY first",
    )?
    .query_map([market], |row| {
        Ok(Stretch {
            first: row.get(0)?,
            last: row.get(1)?,
            interval: row.get(2)?,
        })
    })?
    .collect()
}

/// Notes what an exchange said at `at`: markets and their intervals.
fn write_stretches(db: &Transaction, at: i64, said: &[(u32, i64)]) -> rusqlite::Result<()> {
    let mut newest = db.prepare_cached(
        "SELECT first, interval FROM funding_interval WHERE market = ?1
         ORDER BY first DESC LIMIT 1",
    )?;
    let mut extend = db.prepare_cached(
        "UPDATE funding_interval SET last = MAX(last, ?3) WHERE market = ?1 AND first = ?2",
    )?;
    let mut begin = db.prepare_cached(
        "INSERT OR REPLACE INTO funding_interval (market, first, last, interval)
         VALUES (?1, ?2, ?2, ?3)",
    )?;
    for (market, interval) in said {
        let known: Option<(i64, i64)> = newest
            .query_row([market], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()?;
        match known {
            Some((first, same)) if same == *interval => extend.execute((market, first, at))?,
            _ => begin.execute((market, at, interval))?,
        };
    }
    Ok(())
}

/// Once in a database: drops samples of `markets` whose interval nobody knew
/// before the settlement. The first version took the one it was told after it,
/// and stored payments of markets that pay by a calendar. What is stored now
/// always has such an interval beside it, also in a restored database.
fn drop_guesses(db: &Transaction, markets: &[u32]) -> rusqlite::Result<usize> {
    let news = db.execute(
        "INSERT OR IGNORE INTO meta (key, value) VALUES ('funding_guesses_dropped', 1)",
        [],
    )?;
    if news == 0 {
        return Ok(0);
    }
    let mut drop = db.prepare_cached(
        "DELETE FROM funding_settled WHERE market = ?1 AND sampled = 1 AND NOT EXISTS (
             SELECT 1 FROM funding_interval AS stretch WHERE stretch.market = ?1
             AND stretch.first < funding_settled.time AND funding_settled.time <= stretch.last + ?2)",
    )?;
    let mut dropped = 0;
    for market in markets {
        dropped += drop.execute((market, HOUR))?;
    }
    Ok(dropped)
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
