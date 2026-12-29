//! The tables, and everything that reads or writes them.
//!
//! The daily backup copies some tables whole and of others the rows of its
//! day, and a restore takes the first from the newest file and the others from
//! all. So `shared_layout`, small and changing, is kept whole, and what is
//! large and never changes by the day it was made. A layout that was removed
//! keeps its row there: its code and slug are never given out again, and what
//! older files still hold of it is thrown away once they are restored.
//!
//! `uses_day`, `uses_week` and `uses_month` are sums of `shared_layout_use`,
//! kept so that lists can go along an index. Whatever moves the clock,
//! [`turn`], takes out the hours that fell behind.

use rusqlite::{named_params, Connection, OptionalExtension, Row, Transaction};
use serde::Serialize;
use serde_json::value::RawValue;

use super::{
    asker::Asker,
    document::{unpack, Document},
    names::{free_slug, random_code, slug},
    secret::{self, Hash},
};
use crate::{
    proxy_cache::now_ms,
    recorder::{Keep, Store, StoreError, DAY, HOUR},
};

pub(super) const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS shared_layout (
    id INTEGER PRIMARY KEY,
    code TEXT NOT NULL UNIQUE,     -- in capitals
    slug TEXT NOT NULL UNIQUE,     -- in small letters
    created_at INTEGER NOT NULL,   -- ms
    listed INTEGER NOT NULL,       -- 1 in Community, until it is removed
    removed_at INTEGER,            -- ms
    uses INTEGER NOT NULL,
    uses_day INTEGER NOT NULL,
    uses_week INTEGER NOT NULL,
    uses_month INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS shared_layout_new
    ON shared_layout (created_at) WHERE listed = 1;
CREATE INDEX IF NOT EXISTS shared_layout_uses
    ON shared_layout (uses, created_at) WHERE listed = 1;
CREATE INDEX IF NOT EXISTS shared_layout_uses_day
    ON shared_layout (uses_day, created_at) WHERE listed = 1;
CREATE INDEX IF NOT EXISTS shared_layout_uses_week
    ON shared_layout (uses_week, created_at) WHERE listed = 1;
CREATE INDEX IF NOT EXISTS shared_layout_uses_month
    ON shared_layout (uses_month, created_at) WHERE listed = 1;
CREATE TABLE IF NOT EXISTS shared_layout_about (
    created_at INTEGER NOT NULL,
    layout INTEGER NOT NULL,
    name TEXT NOT NULL,
    description TEXT,
    signed_by TEXT,                -- an address, as in the answers
    pages INTEGER NOT NULL,
    widget_count INTEGER NOT NULL,
    widgets TEXT NOT NULL,         -- JSON, as in the answers
    preview TEXT NOT NULL,         -- JSON
    key_hash BLOB NOT NULL,        -- SHA-256 of the key that removes it
    search TEXT,                   -- in small letters; null if it isn't listed
    PRIMARY KEY (created_at, layout)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS shared_layout_search
    ON shared_layout_about (search) WHERE search IS NOT NULL;
CREATE TABLE IF NOT EXISTS shared_layout_body (
    created_at INTEGER NOT NULL,
    layout INTEGER NOT NULL,
    data BLOB NOT NULL,            -- the layout as it was sent, zstd
    PRIMARY KEY (created_at, layout)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS shared_layout_use (
    hour INTEGER NOT NULL,         -- since 1970
    layout INTEGER NOT NULL,
    uses INTEGER NOT NULL,
    PRIMARY KEY (hour, layout)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS shared_layout_seen (  -- who opened what today
    seen BLOB PRIMARY KEY          -- secret.rs
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS shared_layout_clock ( -- one row, never in a backup
    hour INTEGER NOT NULL,         -- up to which the periods are summed
    day INTEGER NOT NULL,          -- of the hashes and their secret
    secret BLOB NOT NULL
);
";

/// The columns with the uses of a period, and how many whole hours before the
/// running one count.
const PERIODS: [(&str, i64); 3] = [
    ("uses_day", 24),
    ("uses_week", 7 * 24),
    ("uses_month", LONGEST),
];
const LONGEST: i64 = 30 * 24;

pub(super) async fn create(store: &Store) -> Result<(), StoreError> {
    store.create(SCHEMA).await?;
    let made = Keep::Daily {
        column: "created_at",
        unit: 1,
    };
    let used = Keep::Daily {
        column: "hour",
        unit: HOUR,
    };
    store.keep("shared_layout", Keep::Whole).await?;
    store.keep("shared_layout_about", made).await?;
    store.keep("shared_layout_body", made).await?;
    store.keep("shared_layout_use", used).await?;
    store
        .write(|db| turn(db, now_ms() as i64).map(|_| ()))
        .await
}

/// The clock of this moment.
pub(super) struct Clock {
    hour: i64,
    secret: Vec<u8>,
}

/// Brings the periods and the day's hashes to `now`. Every write that counts
/// begins with it, and an hourly task sees to it when nobody asks.
pub(super) fn turn(db: &Transaction, now: i64) -> rusqlite::Result<Clock> {
    let (hour, day) = (now.div_euclid(HOUR), now.div_euclid(DAY));
    let known: Option<(i64, i64, Vec<u8>)> = db
        .prepare_cached("SELECT hour, day, secret FROM shared_layout_clock")?
        .query_row([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .optional()?;
    let Some((counted, seen_on, secret)) = known else {
        settle_restored(db, now)?;
        count_again(db, hour)?;
        let secret = secret::random::<32>().to_vec();
        db.execute(
            "INSERT INTO shared_layout_clock (hour, day, secret) VALUES (?1, ?2, ?3)",
            (hour, day, &secret),
        )?;
        return Ok(Clock { hour, secret });
    };
    if hour > counted {
        for (column, hours) in PERIODS {
            db.execute(
                &format!(
                    "UPDATE shared_layout SET {column} = {column} - past.uses
                     FROM (SELECT layout, SUM(uses) AS uses FROM shared_layout_use
                           WHERE hour >= ?1 AND hour < ?2 GROUP BY layout) AS past
                     WHERE shared_layout.id = past.layout"
                ),
                (counted - hours, hour - hours),
            )?;
        }
        forget_uses(db, hour)?;
    } else if hour < counted {
        // The system's clock was set back.
        count_again(db, hour)?;
    }
    if hour != counted {
        db.execute("UPDATE shared_layout_clock SET hour = ?1", [hour])?;
    }
    if day == seen_on {
        return Ok(Clock { hour, secret });
    }
    let secret = secret::random::<32>().to_vec();
    db.execute("DELETE FROM shared_layout_seen", [])?;
    db.execute(
        "UPDATE shared_layout_clock SET day = ?1, secret = ?2",
        (day, &secret),
    )?;
    Ok(Clock { hour, secret })
}

/// Those no period reaches any more.
fn forget_uses(db: &Transaction, hour: i64) -> rusqlite::Result<()> {
    db.execute(
        "DELETE FROM shared_layout_use WHERE hour < ?1",
        [hour - LONGEST],
    )?;
    Ok(())
}

fn count_again(db: &Transaction, hour: i64) -> rusqlite::Result<()> {
    forget_uses(db, hour)?;
    for (column, hours) in PERIODS {
        db.execute(
            &format!("UPDATE shared_layout SET {column} = 0 WHERE {column} <> 0"),
            [],
        )?;
        db.execute(
            &format!(
                "UPDATE shared_layout SET {column} = recent.uses
                 FROM (SELECT layout, SUM(uses) AS uses FROM shared_layout_use
                       WHERE hour >= ?1 GROUP BY layout) AS recent
                 WHERE shared_layout.id = recent.layout"
            ),
            [hour - hours],
        )?;
    }
    Ok(())
}

/// A database without a clock is new, or built from the day files. Of those
/// the older ones bring back the content of layouts that were removed since,
/// and the newest knows layouts made after its day, whose content is lost.
fn settle_restored(db: &Transaction, now: i64) -> rusqlite::Result<()> {
    for table in ["shared_layout_about", "shared_layout_body"] {
        db.execute(
            &format!(
                "DELETE FROM {table} WHERE layout IN
                     (SELECT id FROM shared_layout WHERE removed_at IS NOT NULL)"
            ),
            [],
        )?;
        db.execute(
            &format!(
                "UPDATE shared_layout SET listed = 0, removed_at = ?1
                 WHERE removed_at IS NULL AND NOT EXISTS
                     (SELECT 1 FROM {table} AS content
                      WHERE content.created_at = shared_layout.created_at
                        AND content.layout = shared_layout.id)"
            ),
            [now],
        )?;
    }
    Ok(())
}

/// Whether a code or a slug has this name, or had it.
fn is_taken(db: &Transaction, name: &str) -> rusqlite::Result<bool> {
    db.prepare_cached(
        "SELECT EXISTS (SELECT 1 FROM shared_layout WHERE code = ?1)
             OR EXISTS (SELECT 1 FROM shared_layout WHERE slug = ?2)",
    )?
    .query_row(
        (name.to_ascii_uppercase(), name.to_ascii_lowercase()),
        |row| row.get(0),
    )
}

/// The first of `codes` that is free, tried in the transaction that takes it.
pub(super) fn free_code(
    db: &Transaction,
    mut codes: impl FnMut() -> String,
) -> rusqlite::Result<String> {
    loop {
        let code = codes();
        if !is_taken(db, &code)? {
            return Ok(code);
        }
    }
}

pub(super) fn share(
    db: &Transaction,
    document: &Document,
    key_hash: &Hash,
    now: i64,
) -> rusqlite::Result<Summary> {
    let code = free_code(db, random_code)?;
    let lower = code.to_ascii_lowercase();
    let slug = match slug(&document.name) {
        Some(slug) if slug == lower => slug,
        Some(slug) => free_slug(slug, |name| {
            Ok::<_, rusqlite::Error>(name == lower || is_taken(db, name)?)
        })?,
        None => lower.clone(),
    };
    db.prepare_cached(
        "INSERT INTO shared_layout (code, slug, created_at, listed, uses, uses_day, uses_week,
                                    uses_month)
         VALUES (?1, ?2, ?3, ?4, 0, 0, 0, 0)",
    )?
    .execute((&code, &slug, now, document.public))?;
    let id = db.last_insert_rowid();
    let search = format!("{}\n{slug}\n{lower}", document.search);
    db.prepare_cached(
        "INSERT INTO shared_layout_about (created_at, layout, name, description, signed_by, pages,
                                          widget_count, widgets, preview, key_hash, search)
         VALUES (:created_at, :layout, :name, :description, :signed_by, :pages, :widget_count,
                 :widgets, :preview, :key_hash, :search)",
    )?
    .execute(named_params! {
        ":created_at": now,
        ":layout": id,
        ":name": document.name,
        ":description": document.description,
        ":signed_by": document.signed_by,
        ":pages": document.pages,
        ":widget_count": document.widget_count,
        ":widgets": document.widgets,
        ":preview": document.preview,
        ":key_hash": key_hash,
        ":search": document.public.then_some(search),
    })?;
    db.prepare_cached(
        "INSERT INTO shared_layout_body (created_at, layout, data) VALUES (?1, ?2, ?3)",
    )?
    .execute((now, id, &document.packed))?;
    summary(db, id, None)
}

/// What lists show of a layout.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Summary {
    pub code: String,
    pub slug: String,
    pub name: String,
    pub description: Option<String>,
    pub signed_by: Option<String>,
    pub public: bool,
    pub created_at: i64,
    pub uses: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uses_in_period: Option<i64>,
    pub pages: i64,
    pub widgets: Box<RawValue>,
    pub widget_count: i64,
    pub preview: Box<RawValue>,
}

const SUMMARY: &str = "shared.code, shared.slug, about.name, about.description, about.signed_by,
    shared.listed, shared.created_at, shared.uses, about.pages, about.widgets,
    about.widget_count, about.preview";
const WITH_ABOUT: &str = "shared_layout AS shared JOIN shared_layout_about AS about
    ON about.created_at = shared.created_at AND about.layout = shared.id";

fn unreadable(
    column: usize,
    error: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> rusqlite::Error {
    let kind = rusqlite::types::Type::Blob;
    rusqlite::Error::FromSqlConversionFailure(column, kind, error.into())
}

/// Reads the columns of [`SUMMARY`], and after them those of a period.
fn read_summary(row: &Row, has_period: bool) -> rusqlite::Result<Summary> {
    let json = |column: usize| {
        RawValue::from_string(row.get(column)?).map_err(|error| unreadable(column, error))
    };
    Ok(Summary {
        code: row.get(0)?,
        slug: row.get(1)?,
        name: row.get(2)?,
        description: row.get(3)?,
        signed_by: row.get(4)?,
        public: row.get(5)?,
        created_at: row.get(6)?,
        uses: row.get(7)?,
        uses_in_period: has_period.then(|| row.get(12)).transpose()?,
        pages: row.get(8)?,
        widgets: json(9)?,
        widget_count: row.get(10)?,
        preview: json(11)?,
    })
}

fn summary(db: &Connection, id: i64, period: Option<&str>) -> rusqlite::Result<Summary> {
    let uses = period.unwrap_or("NULL");
    db.prepare_cached(&format!(
        "SELECT {SUMMARY}, {uses} FROM {WITH_ABOUT} WHERE shared.id = ?1"
    ))?
    .query_row([id], |row| read_summary(row, period.is_some()))
}

/// A layout with its content.
pub(super) struct Opened {
    pub id: i64,
    pub summary: Summary,
    pub layout: Box<RawValue>,
}

/// `name` as [`super::names::wanted`] gives it.
pub(super) fn open(db: &Connection, name: &str) -> rusqlite::Result<Option<Opened>> {
    db.prepare_cached(&format!(
        "SELECT {SUMMARY}, shared.id, body.data
         FROM {WITH_ABOUT} JOIN shared_layout_body AS body
             ON body.created_at = shared.created_at AND body.layout = shared.id
         WHERE (shared.code = ?1 OR shared.slug = ?2) AND shared.removed_at IS NULL"
    ))?
    .query_row((name.to_ascii_uppercase(), name), |row| {
        let packed = row.get_ref(13)?.as_blob()?;
        Ok(Opened {
            id: row.get(12)?,
            summary: read_summary(row, false)?,
            layout: unpack(packed).map_err(|error| unreadable(13, error))?,
        })
    })
    .optional()
}

/// A layout that is there: its id, code and when it was made.
fn find(db: &Transaction, name: &str) -> rusqlite::Result<Option<(i64, String, i64)>> {
    db.prepare_cached(
        "SELECT id, code, created_at FROM shared_layout
         WHERE (code = ?1 OR slug = ?2) AND removed_at IS NULL",
    )?
    .query_row((name.to_ascii_uppercase(), name), |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?))
    })
    .optional()
}

/// How often a layout was opened.
pub(super) struct Used {
    pub id: i64,
    pub code: String,
    pub uses: i64,
}

/// Counts an opening, unless `who` opened the layout before today.
pub(super) fn count_use(
    db: &Transaction,
    name: &str,
    who: &Asker,
    now: i64,
) -> rusqlite::Result<Option<Used>> {
    let Some((id, code, _)) = find(db, name)? else {
        return Ok(None);
    };
    let clock = turn(db, now)?;
    let is_first = db
        .prepare_cached("INSERT OR IGNORE INTO shared_layout_seen (seen) VALUES (?1)")?
        .execute([secret::seen(&clock.secret, id, who)])?
        == 1;
    if is_first {
        db.prepare_cached(
            "UPDATE shared_layout SET uses = uses + 1, uses_day = uses_day + 1,
                 uses_week = uses_week + 1, uses_month = uses_month + 1
             WHERE id = ?1",
        )?
        .execute([id])?;
        db.prepare_cached(
            "INSERT INTO shared_layout_use (hour, layout, uses) VALUES (?1, ?2, 1)
             ON CONFLICT (hour, layout) DO UPDATE SET uses = uses + 1",
        )?
        .execute((clock.hour, id))?;
    }
    let uses = db
        .prepare_cached("SELECT uses FROM shared_layout WHERE id = ?1")?
        .query_row([id], |row| row.get(0))?;
    Ok(Some(Used { id, code, uses }))
}

pub(super) enum Removal {
    Done { id: i64, code: String },
    WrongKey,
    NotFound,
}

/// Removes a layout for good. `key` is the hash of the one that was sent.
pub(super) fn remove(
    db: &Transaction,
    name: &str,
    key: &Hash,
    admin_key: Option<&Hash>,
    now: i64,
) -> rusqlite::Result<Removal> {
    let Some((id, code, created_at)) = find(db, name)? else {
        return Ok(Removal::NotFound);
    };
    let place = (created_at, id);
    let own: Vec<u8> = db.query_row(
        "SELECT key_hash FROM shared_layout_about WHERE created_at = ?1 AND layout = ?2",
        place,
        |row| row.get(0),
    )?;
    let is_admin = admin_key.is_some_and(|admin| secret::is_same(key, admin));
    if !is_admin && !secret::is_same(key, &own) {
        return Ok(Removal::WrongKey);
    }
    db.execute(
        "UPDATE shared_layout SET listed = 0, removed_at = ?2 WHERE id = ?1",
        (id, now),
    )?;
    for table in ["shared_layout_about", "shared_layout_body"] {
        db.execute(
            &format!("DELETE FROM {table} WHERE created_at = ?1 AND layout = ?2"),
            place,
        )?;
    }
    Ok(Removal::Done { id, code })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Order {
    New,
    /// Of all time.
    Popular,
    PopularOfDay,
    PopularOfWeek,
    PopularOfMonth,
}

impl Order {
    /// The column with the uses of the period, if there is one.
    fn period(self) -> Option<&'static str> {
        match self {
            Self::New | Self::Popular => None,
            Self::PopularOfDay => Some("uses_day"),
            Self::PopularOfWeek => Some("uses_week"),
            Self::PopularOfMonth => Some("uses_month"),
        }
    }

    /// Each goes along an index of `shared_layout`.
    fn sql(self) -> String {
        let newest = "shared.created_at DESC, shared.id DESC";
        match self {
            Self::New => newest.into(),
            Self::Popular => format!("shared.uses DESC, {newest}"),
            _ => format!("shared.{} DESC, {newest}", self.period().unwrap_or("uses")),
        }
    }
}

/// What a list is asked for.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct Listing {
    pub order: Order,
    /// In small letters, sorted, each once. All have to be found.
    pub words: Vec<String>,
    pub offset: u32,
    pub limit: u32,
}

#[derive(Default)]
pub(super) struct Page {
    pub layouts: Vec<Summary>,
    pub total: i64,
}

pub(super) fn list(db: &Connection, listing: &Listing) -> rusqlite::Result<Page> {
    // One state of the database for all that follows: a layout must not be
    // removed between its place in the list and its row.
    let db = db.unchecked_transaction()?;
    let order = listing.order.sql();
    let id = |row: &Row| row.get(0);
    let (ids, total): (Vec<i64>, i64) = if listing.words.is_empty() {
        let ids = db
            .prepare_cached(&format!(
                "SELECT shared.id FROM shared_layout AS shared WHERE shared.listed = 1
                 ORDER BY {order} LIMIT ?1 OFFSET ?2"
            ))?
            .query_map((listing.limit, listing.offset), id)?
            .collect::<rusqlite::Result<_>>()?;
        let total = db
            .prepare_cached("SELECT COUNT(*) FROM shared_layout WHERE listed = 1")?
            .query_row([], |row| row.get(0))?;
        (ids, total)
    } else {
        // The index of what is searched holds only what is listed, and all
        // that is needed, so no other row is read of what does not fit.
        let words: String = (1..=listing.words.len())
            .map(|number| format!(" AND instr(about.search, ?{number})"))
            .collect();
        let found: Vec<i64> = db
            .prepare_cached(&format!(
                "SELECT shared.id
                 FROM shared_layout_about AS about INDEXED BY shared_layout_search
                 CROSS JOIN shared_layout AS shared ON shared.id = about.layout
                 WHERE about.search IS NOT NULL{words} ORDER BY {order}"
            ))?
            .query_map(rusqlite::params_from_iter(&listing.words), id)?
            .collect::<rusqlite::Result<_>>()?;
        let total = found.len() as i64;
        let page = found.into_iter().skip(listing.offset as usize);
        (page.take(listing.limit as usize).collect(), total)
    };
    let layouts = ids
        .into_iter()
        .map(|id| summary(&db, id, listing.order.period()))
        .collect::<rusqlite::Result<_>>()?;
    Ok(Page { layouts, total })
}
