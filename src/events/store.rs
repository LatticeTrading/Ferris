//! Every event known, and in the recorder's database for the next start.
//!
//! What a source says goes through [`Board::take`]. A read that failed changes
//! nothing but the source's state.

use std::collections::{HashMap, HashSet};

use rusqlite::Transaction;
use serde::{Deserialize, Serialize};

use super::{
    record::{Figure, Record},
    sources::{Reach, Source, SourceError},
};
use crate::recorder::{Keep, Store, StoreError};

const DAY: u64 = 86_400_000;
/// A figure read within this time after its release is what was published.
pub(super) const FRESH: u64 = 3 * DAY;
/// Fewer dates ahead than this are worth a warning.
const LEAST_AHEAD: u64 = 45 * DAY;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS event (
    id TEXT PRIMARY KEY,
    part TEXT NOT NULL,         -- who reads it: `federal-reserve/calendar`
    event TEXT NOT NULL         -- store.rs, `Event` as JSON
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS event_part (
    part TEXT PRIMARY KEY       -- read at least once
) WITHOUT ROWID;
";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Event {
    #[serde(flatten)]
    pub record: Record,
    /// When Ferris first had it. `None`: it was there at the first read.
    pub seen_at: Option<u64>,
    pub updated_at: Option<u64>,
    /// What was published, for a release whose figures are followed.
    #[serde(default)]
    pub values: Option<Vec<Figure>>,
    #[serde(skip)]
    part: String,
}

impl Event {
    #[cfg(test)]
    pub fn of(record: Record) -> Self {
        Self {
            record,
            seen_at: None,
            updated_at: None,
            values: None,
            part: String::new(),
        }
    }
}

/// How reading one part of a source goes.
struct Part {
    source: Source,
    fetched_at: Option<u64>,
    failed: bool,
}

/// A row of the reply's `sources`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SourceState {
    pub id: &'static str,
    name: &'static str,
    url: &'static str,
    /// Of the part that is oldest.
    pub fetched_at: Option<u64>,
    pub stale: bool,
    covers_from: Option<u64>,
    covers_until: Option<u64>,
}

/// What a read changed, for the database.
#[derive(Default)]
pub(super) struct Changes {
    put: Vec<Event>,
    removed: Vec<String>,
    /// The part, when this was its first read.
    first: Option<String>,
}

#[derive(Default)]
pub(super) struct Board {
    events: HashMap<String, Event>,
    /// Parts that were read before, in this run or an earlier one.
    known: HashSet<String>,
    parts: Vec<Part>,
}

impl Board {
    /// Makes a source show up before its first read ended.
    pub fn expect(&mut self, source: Source) {
        self.part(source);
    }

    fn part(&mut self, source: Source) -> &mut Part {
        let key = source.key();
        let at = self.parts.iter().position(|part| part.source.key() == key);
        let at = at.unwrap_or_else(|| {
            self.parts.push(Part {
                source,
                fetched_at: None,
                failed: false,
            });
            self.parts.len() - 1
        });
        &mut self.parts[at]
    }

    pub fn take(
        &mut self,
        source: Source,
        read: Result<Vec<Record>, SourceError>,
        now: u64,
    ) -> Changes {
        let part = self.part(source);
        let records = match read {
            Ok(records) => records,
            Err(_) => {
                part.failed = true;
                return Changes::default();
            }
        };
        part.failed = false;
        part.fetched_at = Some(now);
        let key = source.key();
        let first = self.known.insert(key.clone());
        let mut changes = Changes {
            first: first.then(|| key.clone()),
            ..Changes::default()
        };
        if source.reach != Reach::Past {
            let listed: HashSet<&str> = records.iter().map(|record| &*record.id).collect();
            let gone = self.events.iter().filter(|(id, event)| {
                event.part == key
                    && event.record.at.is_some_and(|at| at > now)
                    && !listed.contains(id.as_str())
            });
            changes.removed = gone.map(|(id, _)| id.clone()).collect();
            for id in &changes.removed {
                self.events.remove(id);
            }
        }
        // A change that is handed in happened just now, the first one too.
        let is_new = !first || source.reach == Reach::Changes;
        // A past date that a calendar did not have before is no news.
        let is_old = |record: &Record| {
            source.reach == Reach::Calendar && record.at.is_some_and(|at| at < now)
        };
        for record in records {
            let event = match self.events.get_mut(&record.id) {
                Some(event) if event.record == record => continue,
                Some(event) => {
                    event.record = record;
                    event.updated_at = Some(now);
                    event.clone()
                }
                None => {
                    let event = Event {
                        seen_at: (is_new && !is_old(&record)).then_some(now),
                        updated_at: None,
                        values: None,
                        part: key.clone(),
                        record,
                    };
                    self.events.insert(event.record.id.clone(), event.clone());
                    event
                }
            };
            changes.put.push(event);
        }
        if source.reach == Reach::Calendar {
            let until = self.covers(source.id).1.unwrap_or(0);
            if until < now + LEAST_AHEAD {
                tracing::warn!(source = source.id, until, "few dates ahead");
            }
        }
        changes
    }

    /// The figures of releases, by event. What was read when a release came
    /// out stays, and is marked once the source says something else.
    pub fn fill(&mut self, figures: Vec<(String, Vec<Figure>)>, now: u64) -> Changes {
        let mut changes = Changes::default();
        for (id, figures) in figures {
            let Some(event) = self.events.get_mut(&id) else {
                continue;
            };
            let at = event.record.at.unwrap_or(0);
            let is_fresh = now < at + FRESH;
            let kept = event.values.clone().unwrap_or_default();
            let merged = figures.into_iter().map(|new| {
                let old = kept.iter().find(|old| old.name == new.name);
                match old.filter(|old| old.actual.is_some()) {
                    Some(old) => Figure {
                        revised: old.revised
                            || new.actual.is_some_and(|actual| Some(actual) != old.actual),
                        ..old.clone()
                    },
                    None => Figure {
                        revised: new.actual.is_some() && !is_fresh,
                        ..new
                    },
                }
            });
            let merged = Some(merged.collect());
            if event.values != merged {
                event.values = merged;
                if is_fresh && at <= now {
                    event.updated_at = Some(now);
                }
                changes.put.push(event.clone());
            }
        }
        changes
    }

    pub fn events(&self) -> impl Iterator<Item = &Event> {
        self.events.values()
    }

    pub fn has_answered(&self) -> bool {
        self.parts.iter().any(|part| part.fetched_at.is_some())
    }

    /// The first and the last date of a source's calendar.
    fn covers(&self, id: &str) -> (Option<u64>, Option<u64>) {
        let calendars = self.parts.iter().map(|part| part.source);
        let calendars = calendars.filter(|s| s.id == id && s.reach == Reach::Calendar);
        let keys: Vec<_> = calendars.map(|source| source.key()).collect();
        let dates = self.events.values().filter(|e| keys.contains(&e.part));
        let dates = dates.filter_map(|event| event.record.at);
        dates.fold((None, None), |(from, until), at| {
            let from = from.map_or(at, |from: u64| from.min(at));
            (Some(from), until.max(Some(at)))
        })
    }

    /// One row for each source, its parts together.
    pub fn sources(&self) -> Vec<SourceState> {
        let mut rows: Vec<SourceState> = Vec::new();
        for part in &self.parts {
            let source = &part.source;
            let stale = part.failed || part.fetched_at.is_none();
            if let Some(row) = rows.iter_mut().find(|row| row.id == source.id) {
                // `None` is the least: a part that never answered.
                row.fetched_at = row.fetched_at.min(part.fetched_at);
                row.stale |= stale;
                continue;
            }
            let (covers_from, covers_until) = self.covers(source.id);
            rows.push(SourceState {
                id: source.id,
                name: source.name,
                url: source.url,
                fetched_at: part.fetched_at,
                stale,
                covers_from,
                covers_until,
            });
        }
        rows
    }

    /// Forgets the events of the sources that `is_off` names.
    pub fn leave_out(&mut self, is_off: impl Fn(&str) -> bool) {
        self.events.retain(|_, event| !is_off(&event.record.source));
    }

    /// What an earlier run left.
    pub async fn load(store: &Store) -> Result<Self, StoreError> {
        let (events, known) = store
            .read(|db| {
                let mut events = db.prepare("SELECT part, event FROM event")?;
                let events = events.query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?;
                let events: Vec<_> = events.collect::<rusqlite::Result<_>>()?;
                let mut parts = db.prepare("SELECT part FROM event_part")?;
                let parts = parts.query_map([], |row| row.get::<_, String>(0))?;
                Ok((events, parts.collect::<rusqlite::Result<HashSet<_>>>()?))
            })
            .await?;
        // A newer program may have written a kind this one does not know.
        let events = events.into_iter().filter_map(|(part, text)| {
            let event: Event = serde_json::from_str(&text).ok()?;
            Some((event.record.id.clone(), Event { part, ..event }))
        });
        Ok(Self {
            events: events.collect(),
            known,
            parts: Vec::new(),
        })
    }
}

pub(super) async fn create(store: &Store) -> Result<(), StoreError> {
    store.create(SCHEMA).await?;
    store.keep("event", Keep::Whole).await?;
    store.keep("event_part", Keep::Whole).await
}

impl Changes {
    pub fn is_empty(&self) -> bool {
        self.put.is_empty() && self.removed.is_empty() && self.first.is_none()
    }

    pub async fn write(self, store: &Store) -> Result<(), StoreError> {
        let rows: Vec<_> = self
            .put
            .iter()
            .filter_map(|event| {
                let text = serde_json::to_string(event).ok()?;
                Some((event.record.id.clone(), event.part.clone(), text))
            })
            .collect();
        let Self { removed, first, .. } = self;
        store
            .write(move |db: &Transaction| {
                let mut put = db.prepare_cached(
                    "INSERT OR REPLACE INTO event (id, part, event) VALUES (?1, ?2, ?3)",
                )?;
                for row in rows {
                    put.execute(row)?;
                }
                let mut remove = db.prepare_cached("DELETE FROM event WHERE id = ?1")?;
                for id in removed {
                    remove.execute([id])?;
                }
                if let Some(part) = first {
                    db.execute("INSERT OR IGNORE INTO event_part VALUES (?1)", [part])?;
                }
                Ok(())
            })
            .await
    }
}

#[cfg(test)]
mod tests;
