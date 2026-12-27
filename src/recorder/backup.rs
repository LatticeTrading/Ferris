//! A file per packed day, and the way back from those files.
//!
//! A file holds the recorder's own tables and those a module asked for with
//! [`Store::keep`](super::Store::keep). It brings the definitions of the latter
//! along, so a restore needs to know nothing about them.

use std::{fs::File, path::Path};

use rusqlite::{params_from_iter, types::Value, Connection, OptionalExtension, Transaction};

use super::{
    day_of,
    log::{date, dated_files},
    store::{
        create_tables, mark_doubled_volumes, open_writable, transact, Keep, StoreError, PAGE_SIZE,
    },
    DAY, FIELDS,
};

pub(super) const FOLDER: &str = "backup";
/// The tables of a file. The first two are whole in each, the others hold the
/// rows of its day.
const TABLES: [&str; 6] = ["market", "backfill", "block", "hourly", "total", "book"];

/// What the modules' tables are, itself copied whole.
const KEPT: &str = "kept";

/// The last day that was queued for a backup because of a module's table.
const MARKED: &str = "kept_day";

/// Remembers in the database what a backup takes of `table`. A backup that is
/// due at the next start may come before the module does.
pub(super) fn keep(
    conn: &mut Connection,
    table: &str,
    what: Keep,
    now: i64,
) -> Result<(), StoreError> {
    let columns = columns(conn, "main", table)?;
    let (column, unit) = match what {
        Keep::Whole => (None, 1),
        Keep::Daily { column, unit } => (Some(column), unit),
    };
    let known = column.is_none_or(|column| columns.iter().any(|known| known.name == column));
    if columns.is_empty() || !known || unit <= 0 {
        return Err(StoreError::Invalid(format!(
            "{table} cannot be kept by {column:?} in units of {unit} ms"
        )));
    }
    transact(conn, |db| {
        db.execute(
            "INSERT OR REPLACE INTO kept (name, time_column, unit) VALUES (?1, ?2, ?3)",
            (table, column, unit),
        )?;
        db.execute(
            "INSERT OR IGNORE INTO meta (key, value) VALUES (?1, ?2)",
            (MARKED, day_of(now) - 1),
        )
    })?;
    Ok(())
}

/// Queues every day that ended before `now` for a backup, up to the first that
/// `is_running` in memory. Days with rounds are queued when they are packed;
/// this is for a database without any. True if there were some.
pub(super) fn queue(
    conn: &mut Connection,
    ended_before: i64,
    is_running: impl Fn(i64) -> bool,
) -> Result<bool, StoreError> {
    let marked: Option<i64> = conn
        .prepare_cached("SELECT value FROM meta WHERE key = ?1")?
        .query_row([MARKED], |row| row.get(0))
        .optional()?;
    let Some(marked) = marked else {
        return Ok(false);
    };
    let days: Vec<_> = (marked + 1..ended_before)
        .take_while(|day| !is_running(*day))
        .collect();
    let Some(last) = days.last().copied() else {
        return Ok(false);
    };
    transact(conn, |db| {
        for day in &days {
            db.execute(
                "INSERT OR IGNORE INTO day (day, hours_due, backup_due) VALUES (?1, 0, 1)",
                [day],
            )?;
        }
        db.execute("UPDATE meta SET value = ?2 WHERE key = ?1", (MARKED, last))
    })?;
    Ok(true)
}

struct Column {
    name: String,
    /// Its place in the primary key, from 1; 0 if it is not in it.
    key: u32,
}

fn columns(conn: &Connection, schema: &str, table: &str) -> rusqlite::Result<Vec<Column>> {
    conn.prepare("SELECT name, pk FROM pragma_table_info(?1, ?2)")?
        .query_map([table, schema], |row| {
            Ok(Column {
                name: row.get(0)?,
                key: row.get(1)?,
            })
        })?
        .collect()
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn list(names: impl IntoIterator<Item = impl AsRef<str>>) -> String {
    let names: Vec<_> = names.into_iter().map(|n| quoted(n.as_ref())).collect();
    names.join(", ")
}

/// Makes `table` in `to` as it is in `from`, unless it is there.
fn copy_definition(
    db: &Connection,
    from: &str,
    to: &str,
    table: &str,
) -> Result<(), rusqlite::Error> {
    if !columns(db, to, table)?.is_empty() {
        return Ok(());
    }
    let sql: String = db.query_row(
        &format!("SELECT sql FROM {from}.sqlite_master WHERE type = 'table' AND name = ?1"),
        [table],
        |row| row.get(0),
    )?;
    // SQLite keeps the statement from its name on as it was written.
    let definition = &sql[sql.find('(').unwrap_or(sql.len())..];
    db.execute_batch(&format!("CREATE TABLE {to}.{} {definition}", quoted(table)))
}

/// Copies what a module keeps of `day`, and what `main.kept` says of it.
fn copy_kept(db: &Transaction, day: i64) -> rusqlite::Result<()> {
    copy_definition(db, "main", "backup", KEPT)?;
    db.execute("INSERT INTO backup.kept SELECT * FROM main.kept", [])?;
    let kept: Vec<(String, Option<String>, i64)> = db
        .prepare("SELECT name, time_column, unit FROM main.kept")?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (table, column, unit) in kept {
        copy_definition(db, "main", "backup", &table)?;
        let name = quoted(&table);
        let copy = format!("INSERT INTO backup.{name} SELECT * FROM main.{name}");
        let Some(column) = column else {
            db.execute(&copy, [])?;
            continue;
        };
        let (from, until) = (day * DAY / unit, (day + 1) * DAY / unit);
        let mut keys = columns(db, "main", &table)?;
        keys.retain(|column| column.key > 0);
        keys.sort_by_key(|column| column.key);
        let place = keys.iter().position(|key| key.name == column);
        let in_day = format!("{0} >= {from} AND {0} < {until}", quoted(&column));
        // What comes before the time in the key is looked up value by value:
        // to find one day otherwise takes a walk through all of the past.
        let before: Vec<_> = keys
            .iter()
            .take(place.unwrap_or(0))
            .map(|key| key.name.as_str())
            .collect();
        if before.is_empty() {
            db.execute(&format!("{copy} WHERE {in_day}"), [])?;
            continue;
        }
        let key = list(&before);
        let values: Vec<_> = (1..=before.len()).map(|n| format!("?{n}")).collect();
        let values = values.join(", ");
        let next = format!("SELECT {key} FROM main.{name}");
        let order = format!("ORDER BY {key} LIMIT 1");
        let read = |row: &rusqlite::Row| -> rusqlite::Result<Vec<Value>> {
            (0..before.len()).map(|index| row.get(index)).collect()
        };
        let mut following = db.prepare(&format!("{next} WHERE ({key}) > ({values}) {order}"))?;
        let mut copy = db.prepare(&format!("{copy} WHERE ({key}) = ({values}) AND {in_day}"))?;
        let mut found = db
            .query_row(&format!("{next} {order}"), [], read)
            .optional()?;
        while let Some(key) = found {
            copy.execute(params_from_iter(&key))?;
            found = following
                .query_row(params_from_iter(&key), read)
                .optional()?;
        }
    }
    Ok(())
}

/// Those of an attached backup that hold everything there was on its day. None
/// in a file from before backups said so.
fn whole_tables(db: &Connection) -> rusqlite::Result<Vec<String>> {
    if columns(db, "backup", KEPT)?.is_empty() {
        return Ok(Vec::new());
    }
    let mut whole: Vec<String> = db
        .prepare("SELECT name FROM backup.kept WHERE time_column IS NULL")?
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    whole.push(KEPT.into());
    Ok(whole)
}

/// The modules' tables in an attached backup.
fn kept_tables(db: &Connection) -> rusqlite::Result<Vec<String>> {
    let mut tables: Vec<String> = db
        .prepare(
            "SELECT name FROM backup.sqlite_master
             WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
        )?
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    tables.retain(|table| !TABLES.contains(&table.as_str()));
    Ok(tables)
}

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
        copy_kept(db, day)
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
    // The newest file knows the tables with all their columns.
    let (last, newest) = files.last().expect("not empty");
    // Older files still have the rows of a whole table that were deleted since.
    let whole = attached(&mut conn, newest, |conn| {
        for table in kept_tables(conn)? {
            copy_definition(conn, "backup", "main", &table)?;
        }
        Ok(whole_tables(conn)?)
    })
    .map_err(|error| StoreError::Invalid(format!("{}: {error}", newest.display())))?;
    for (day, path) in &files {
        let passed: &[String] = if day == last { &[] } else { &whole };
        attached(&mut conn, path, |conn| take_day(conn, *day, passed))
            .map_err(|error| StoreError::Invalid(format!("{}: {error}", path.display())))?;
        let day = date(*day);
        tracing::info!(day, "restored a day");
    }
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
    Ok(files.len())
}

/// `passed` are tables a newer file has whole.
fn take_day(conn: &mut Connection, day: i64, passed: &[String]) -> Result<(), StoreError> {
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
            // Older files lack the tables and columns that came later.
            let names = columns(db, "backup", table)?;
            if names.is_empty() {
                continue;
            }
            let has_sides = names
                .iter()
                .any(|column| column.name == "volume_both_until");
            let names = list(names.iter().map(|column| &column.name));
            db.execute_batch(&format!(
                "INSERT OR REPLACE INTO main.{table} ({names}) SELECT {names} FROM backup.{table}"
            ))?;
            if table == "market" && !has_sides {
                mark_doubled_volumes(db)?;
            }
        }
        for table in kept_tables(db)? {
            if passed.contains(&table) {
                continue;
            }
            copy_definition(db, "backup", "main", &table)?;
            let names = columns(db, "backup", &table)?;
            let names = list(names.iter().map(|column| &column.name));
            let table = quoted(&table);
            db.execute_batch(&format!(
                "INSERT OR REPLACE INTO main.{table} ({names}) SELECT {names} FROM backup.{table}"
            ))?;
        }
        db.execute(
            "INSERT OR REPLACE INTO day (day, hours_due, backup_due) VALUES (?1, 0, 0)",
            [day],
        )?;
        Ok(())
    })?;
    Ok(())
}
