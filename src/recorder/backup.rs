//! A file per packed day, and the way back from those files.

use std::{fs::File, path::Path};

use rusqlite::{Connection, OptionalExtension};

use super::{
    log::{date, dated_files},
    store::{create_tables, open_writable, or_empty, transact, StoreError, PAGE_SIZE},
    FIELDS,
};

pub(super) const FOLDER: &str = "backup";
/// The tables of a file. The first two are whole in each, the others hold the
/// rows of its day.
const TABLES: [&str; 6] = ["market", "backfill", "block", "hourly", "total", "book"];

/// Copies what the database holds of `day` into `backup/<date>.sqlite`.
pub(super) fn write(conn: &mut Connection, folder: &Path, day: i64) -> Result<(), StoreError> {
    let folder = folder.join(FOLDER);
    std::fs::create_dir_all(&folder)?;
    let name = date(day);
    let unfinished = folder.join(format!("{name}.tmp"));
    if unfinished.exists() {
        std::fs::remove_file(&unfinished)?;
    }
    attached(conn, &unfinished, |conn| copy_day(conn, day))?;
    File::open(&unfinished)?.sync_all()?;
    std::fs::rename(&unfinished, folder.join(format!("{name}.sqlite")))?;
    File::open(&folder)?.sync_all()?;
    Ok(())
}

fn attached<T>(
    conn: &mut Connection,
    path: &Path,
    work: impl FnOnce(&mut Connection) -> Result<T, StoreError>,
) -> Result<T, StoreError> {
    let path = path
        .to_str()
        .ok_or_else(|| StoreError::Invalid(format!("{} is not UTF-8", path.display())))?;
    conn.execute("ATTACH ?1 AS backup", [path])?;
    let result = work(conn);
    conn.execute_batch("DETACH backup")?;
    result
}

fn copy_day(conn: &mut Connection, day: i64) -> Result<(), StoreError> {
    // The file counts only under its last name, once it is whole.
    conn.execute_batch(&format!(
        "PRAGMA backup.page_size = {PAGE_SIZE};
         PRAGMA backup.journal_mode = OFF;
         PRAGMA backup.synchronous = OFF;"
    ))?;
    create_tables(conn, "backup")?;
    transact(conn, |db| {
        db.execute_batch(
            "INSERT INTO backup.market SELECT * FROM main.market;
             INSERT INTO backup.backfill SELECT * FROM main.backfill;",
        )?;
        // `day` and `hour` come last in the keys: look each market up rather
        // than read all of the past. CROSS JOIN keeps that order.
        for field in FIELDS {
            db.execute(
                "INSERT INTO backup.block
                 SELECT block.* FROM main.market CROSS JOIN main.block AS block
                 ON block.market = market.id AND block.field = ?1 AND block.day = ?2",
                (field as u8, day),
            )?;
        }
        let hours = (day * 24, day * 24 + 23);
        db.execute(
            "INSERT INTO backup.book
             SELECT book.* FROM main.market CROSS JOIN main.book AS book
             ON book.market = market.id AND book.minute BETWEEN ?1 AND ?2",
            (day * 1_440, day * 1_440 + 1_439),
        )?;
        db.execute(
            "INSERT INTO backup.hourly SELECT * FROM main.hourly WHERE hour BETWEEN ?1 AND ?2",
            hours,
        )?;
        let mut next = db.prepare(
            "SELECT kind, key FROM main.total WHERE (kind, key) > (?1, ?2)
             ORDER BY kind, key LIMIT 1",
        )?;
        let mut copy = db.prepare(
            "INSERT INTO backup.total SELECT * FROM main.total
             WHERE kind = ?1 AND key = ?2 AND hour BETWEEN ?3 AND ?4",
        )?;
        let mut last = (-1, String::new());
        while let Some(found) = next
            .query_row((last.0, &last.1), |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()?
        {
            last = found;
            copy.execute((last.0, &last.1, hours.0, hours.1))?;
        }
        Ok(())
    })?;
    Ok(())
}

/// Builds the database of `folder`, which must not have one yet, from the day
/// files in `backups`. Returns how many days it took.
pub(super) fn restore(folder: &Path, backups: &Path) -> Result<usize, StoreError> {
    let files = dated_files(backups, "sqlite")?;
    if files.is_empty() {
        return Err(StoreError::Invalid(format!(
            "no day files such as 2026-12-28.sqlite in {}",
            backups.display()
        )));
    }
    std::fs::create_dir_all(folder)?;
    let _lock = super::writer::lock(folder)?;
    let mut conn = open_writable(folder)?;
    let used = "SELECT EXISTS (SELECT 1 FROM market) OR EXISTS (SELECT 1 FROM block)";
    if conn.query_row(used, [], |row| row.get(0))? {
        return Err(StoreError::Invalid(format!(
            "the database in {} is not empty",
            folder.display()
        )));
    }
    for (day, path) in &files {
        attached(&mut conn, path, |conn| take_day(conn, *day))
            .map_err(|error| StoreError::Invalid(format!("{}: {error}", path.display())))?;
        let day = date(*day);
        tracing::info!(day, "restored a day");
    }
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
    Ok(files.len())
}

fn take_day(conn: &mut Connection, day: i64) -> Result<(), StoreError> {
    let mixed: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM backup.market AS theirs JOIN main.market AS ours
                        ON ours.id = theirs.id AND ours.market_id <> theirs.market_id)
             OR EXISTS (SELECT 1 FROM backup.market AS theirs JOIN main.market AS ours
                        ON ours.market_id = theirs.market_id AND ours.id <> theirs.id)",
        [],
        |row| row.get(0),
    )?;
    if mixed {
        return Err(StoreError::Invalid(
            "the files come from two databases that number their markets differently".into(),
        ));
    }
    transact(conn, |db| {
        for table in TABLES {
            // Older files lack the tables that came later.
            or_empty(db.execute_batch(&format!(
                "INSERT OR REPLACE INTO main.{table} SELECT * FROM backup.{table}"
            )))?;
        }
        db.execute(
            "INSERT OR REPLACE INTO day (day, hours_due, backup_due) VALUES (?1, 0, 0)",
            [day],
        )?;
        Ok(())
    })?;
    Ok(())
}
