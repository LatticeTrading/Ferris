//! The daily closes of markets, and which days each exchange was asked for.
//!
//! Both are in the daily backup by the day they were written, because the
//! close of an old day may be fetched today. A restore therefore never claims
//! that a day was asked for whose close is in no file: it would be missing for
//! good.

use rusqlite::{Connection, Transaction};

use super::{day_of, store::Keep, DAY};

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS daily_close (
    market INTEGER NOT NULL,
    day INTEGER NOT NULL,
    close REAL NOT NULL,
    written INTEGER NOT NULL,      -- the day this row was
    PRIMARY KEY (market, day)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS daily_close_asked (
    market INTEGER NOT NULL,
    written INTEGER NOT NULL,
    first INTEGER NOT NULL,        -- until that day the exchange was asked
    until INTEGER NOT NULL,        -- for these, the last exclusive
    PRIMARY KEY (market, written)
) WITHOUT ROWID;
";

pub(super) const TABLES: [&str; 2] = ["daily_close", "daily_close_asked"];
pub(super) const KEEP: Keep = Keep::Daily {
    column: "written",
    unit: DAY,
};

/// Makes the tables. Those of before 2026-12-28 do not say when a row was
/// written; their few closes are fetched again.
pub(super) fn create(conn: &Connection) -> rusqlite::Result<()> {
    let old = "SELECT EXISTS (SELECT 1 FROM pragma_table_info('daily_close'))
               AND NOT EXISTS (SELECT 1 FROM pragma_table_info('daily_close')
                               WHERE name = 'written')";
    if conn.query_row(old, [], |row| row.get(0))? {
        conn.execute_batch(
            "DROP TABLE daily_close;
             DROP TABLE IF EXISTS daily_close_asked;",
        )?;
    }
    conn.execute_batch(SCHEMA)
}

/// See [`super::Recorder::record_closes`].
pub(super) fn record(
    db: &Transaction,
    market: u32,
    asked: (i64, i64),
    closes: &[(i64, f64)],
    now: i64,
) -> rusqlite::Result<()> {
    let today = day_of(now);
    let mut insert = db.prepare_cached(
        "INSERT OR REPLACE INTO daily_close (market, day, close, written)
         VALUES (?1, ?2, ?3, ?4)",
    )?;
    for (day, close) in closes {
        insert.execute((market, day_of(*day), close, today))?;
    }
    db.prepare_cached(
        "INSERT OR REPLACE INTO daily_close_asked (market, written, first, until)
         SELECT ?1, ?4, min(?2, ifnull(min(first), ?2)), max(?3, ifnull(max(until), ?3))
         FROM daily_close_asked WHERE market = ?1",
    )?
    .execute((market, day_of(asked.0), day_of(asked.1), today))?;
    // Yesterday's row waits for yesterday's backup.
    db.prepare_cached("DELETE FROM daily_close_asked WHERE market = ?1 AND written < ?2")?
        .execute((market, today - 1))?;
    Ok(())
}

/// The days `market` was asked for: from, and until (exclusive).
pub(super) fn asked(conn: &Connection, market: u32) -> rusqlite::Result<Option<(i64, i64)>> {
    conn.prepare_cached("SELECT min(first), max(until) FROM daily_close_asked WHERE market = ?1")?
        .query_row([market], |row| {
            let (first, until): (Option<i64>, Option<i64>) = (row.get(0)?, row.get(1)?);
            Ok(first.zip(until))
        })
}
