//! Once, for a database of the program that halved the volumes of KuCoin and
//! Extended: what it stored since it began is doubled again, so that every
//! volume is the one the exchange published. It left `volume_both_until` in
//! `market`, the end of what it had found there; without that column there is
//! nothing to do. An older program that is put back makes the column anew, and
//! this then happens again.
//!
//! A stop at any point loses nothing and doubles nothing twice. The new logs
//! are written beside the old ones first. One transaction then converts the
//! database, drops the column and notes that the logs are to be replaced. Only
//! the totals wait until the logs are read, with a note of their own.

use std::{
    collections::HashMap,
    fs::File,
    io::{self, Seek, SeekFrom},
    path::{Path, PathBuf},
};

use rusqlite::{Connection, OptionalExtension};

use super::{
    block, day_of,
    live::unpack,
    log::{self, dated_files},
    read::MAX_AGE_MINUTES,
    store::{durably, StoreError},
    Field, DAY, HOUR, MINUTE,
};

const HALVED: &str = "exchange IN ('kucoin', 'extended')";
const LOGS_DUE: &str = "published_logs_due";
const TOTALS_DUE: &str = "published_totals_due";
const EXTENSION: &str = "published";
/// A volume of 24 hours does not fall by a third within a minute.
const FALLS: f32 = 1.5;

/// By market, since when its stored volumes are halved, ms.
pub(super) type Marks = HashMap<u32, i64>;

/// The volumes of the logs as published, by market and minute since 1970.
pub(super) type Logged = HashMap<u32, HashMap<i64, f32>>;

pub(super) fn convert(conn: &mut Connection, folder: &Path) -> Result<(), StoreError> {
    replace_logs(conn, folder)?;
    let Some(marks) = marks(conn)? else {
        return Ok(());
    };
    let logged = write_logs(folder, &marks)?;
    convert_database(conn, &marks, &logged)?;
    replace_logs(conn, folder)?;
    let markets = marks.len();
    tracing::info!(markets, "volumes are stored as published again");
    Ok(())
}

/// `None` in a database that holds no halved volume.
pub(super) fn marks(conn: &Connection) -> rusqlite::Result<Option<Marks>> {
    let is_marked: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM pragma_table_info('market', 'main')
                        WHERE name = 'volume_both_until')",
        [],
        |row| row.get(0),
    )?;
    if !is_marked {
        return Ok(None);
    }
    // A market first seen by the halving program has no mark.
    conn.prepare(&format!(
        "SELECT id, COALESCE(volume_both_until, 0) FROM market WHERE {HALVED}"
    ))?
    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
    .collect::<rusqlite::Result<_>>()
    .map(Some)
}

/// Whether a volume of `time` is halved. `before` is one that was stored
/// earlier, for the last minute before the mark: both programs can have had a
/// round in it.
fn is_halved(time: i64, since: i64, value: f32, before: Option<f32>) -> bool {
    time >= since || time >= since - MINUTE && before.is_some_and(|before| value * FALLS < before)
}

fn converted(path: &Path) -> PathBuf {
    path.with_extension(EXTENSION)
}

/// Writes each log anew beside the old one, with the same length.
pub(super) fn write_logs(folder: &Path, marks: &Marks) -> io::Result<Logged> {
    let mut logged = Logged::new();
    for (_, path) in dated_files(folder, "log")? {
        log::rewrite(&path, &converted(&path), |slot, id, values| {
            let Some(since) = marks.get(&id) else {
                return;
            };
            let volume = &mut values[Field::Volume as usize];
            if volume.is_nan() {
                return;
            }
            let minutes = logged.entry(id).or_default();
            let minute = slot.div_euclid(MINUTE);
            if is_halved(slot, *since, *volume, minutes.get(&minute).copied()) {
                *volume *= 2.0;
            }
            minutes.insert(minute, *volume);
        })?;
    }
    File::open(folder)?.sync_all()?;
    Ok(logged)
}

/// Everything but the logs and what is added up from them.
pub(super) fn convert_database(
    conn: &mut Connection,
    marks: &Marks,
    logged: &Logged,
) -> Result<(), StoreError> {
    let mut encoder = block::Encoder::new()?;
    let field = Field::Volume as u8;
    let first = marks.values().min().copied().unwrap_or(i64::MAX);
    durably(conn, |db| {
        for (id, since) in marks {
            let blocks: Vec<(i64, Vec<u8>)> = db
                .prepare_cached(
                    "SELECT day, data FROM block WHERE market = ?1 AND field = ?2 AND day >= ?3",
                )?
                .query_map((id, field, day_of(since - MINUTE)), |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })?
                .collect::<rusqlite::Result<_>>()?;
            for (day, data) in blocks {
                let mut values = unpack(&data)?;
                let mut before = None;
                for (minute, value) in values.iter_mut().enumerate() {
                    if value.is_nan() {
                        continue;
                    }
                    let time = day * DAY + minute as i64 * MINUTE;
                    if is_halved(time, *since, *value, before) {
                        *value *= 2.0;
                    }
                    before = Some(*value);
                }
                let data = encoder
                    .encode(&values)
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(error.into()))?;
                db.prepare_cached(
                    "UPDATE block SET data = ?4 WHERE market = ?1 AND field = ?2 AND day = ?3",
                )?
                .execute((id, field, day, data))?;
                db.prepare_cached("UPDATE day SET backup_due = 1 WHERE day = ?1")?
                    .execute([day])?;
            }
        }
        // An hour can have its value from some minutes before.
        let hours: Vec<(i64, Vec<u8>)> = db
            .prepare("SELECT hour, data FROM hourly WHERE field = ?1 AND hour >= ?2 ORDER BY hour")?
            .query_map((field, (first - MINUTE).div_euclid(HOUR)), |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        for (hour, mut data) in hours {
            let at = hour * HOUR;
            for (id, since) in marks {
                let place = *id as usize * 4;
                let Some(bytes) = data.get_mut(place..place + 4) else {
                    continue;
                };
                let stored = f32::from_le_bytes((&*bytes).try_into().expect("four bytes"));
                if stored.is_nan() {
                    continue;
                }
                let last = at / MINUTE;
                let in_log = logged.get(id).and_then(|minutes| {
                    let mut window = (last - MAX_AGE_MINUTES + 1..=last).rev();
                    window.find_map(|minute| minutes.get(&minute).copied())
                });
                let value = match in_log {
                    Some(published) => published,
                    None if at >= *since => stored * 2.0,
                    None => stored,
                };
                bytes.copy_from_slice(&value.to_le_bytes());
            }
            db.prepare_cached("UPDATE hourly SET data = ?3 WHERE hour = ?1 AND field = ?2")?
                .execute((hour, field, data))?;
        }
        for note in [LOGS_DUE, TOTALS_DUE] {
            db.execute(
                "INSERT OR REPLACE INTO meta (key, value) VALUES (?1, 1)",
                [note],
            )?;
        }
        db.execute_batch("ALTER TABLE market DROP COLUMN volume_both_until")
    })?;
    Ok(())
}

fn is_due(conn: &Connection, note: &str) -> rusqlite::Result<bool> {
    let found = conn
        .prepare("SELECT value FROM meta WHERE key = ?1")?
        .query_row([note], |row| row.get::<_, i64>(0))
        .optional()?;
    Ok(found.is_some())
}

/// Puts the new logs in the place of the old ones, once the database says so.
pub(super) fn replace_logs(conn: &mut Connection, folder: &Path) -> Result<(), StoreError> {
    if !is_due(conn, LOGS_DUE)? {
        return Ok(());
    }
    for (_, new) in dated_files(folder, EXTENSION)? {
        let path = new.with_extension("log");
        if !path.exists() {
            // Packed and deleted since by a program that was put back.
            std::fs::remove_file(&new)?;
            continue;
        }
        // Nothing, unless an older program was put back at this very point and
        // went on in the old one. What it added has marks of its own.
        let mut old = File::open(&path)?;
        let mut file = File::options().append(true).open(&new)?;
        old.seek(SeekFrom::Start(file.metadata()?.len()))?;
        io::copy(&mut old, &mut file)?;
        file.sync_all()?;
        std::fs::rename(&new, &path)?;
    }
    File::open(folder)?.sync_all()?;
    durably(conn, |db| {
        db.execute("DELETE FROM meta WHERE key = ?1", [LOGS_DUE])
    })?;
    Ok(())
}

/// The hours whose totals have to be added up again: all that have one of the
/// two exchanges. `None` if that is done.
pub(super) fn hours_due(conn: &Connection) -> rusqlite::Result<Option<Vec<i64>>> {
    if !is_due(conn, TOTALS_DUE)? {
        return Ok(None);
    }
    conn.prepare(
        "SELECT DISTINCT hour FROM total
         WHERE kind = 1 AND key IN ('kucoin', 'extended') ORDER BY hour",
    )?
    .query_map([], |row| row.get(0))?
    .collect::<rusqlite::Result<_>>()
    .map(Some)
}

pub(super) fn totals_are_done(db: &Connection) -> rusqlite::Result<()> {
    db.execute("DELETE FROM meta WHERE key = ?1", [TOTALS_DUE])?;
    Ok(())
}
