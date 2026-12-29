//! What is answered from memory: the finished lists for a few seconds, and the
//! layouts opened last until they are removed.
//!
//! Only this process writes the tables, so an opened layout stays right as
//! long as every use and removal is told here once it is on the disk.

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use axum::body::Bytes;
use parking_lot::Mutex;
use serde_json::value::RawValue;
use tokio::time::Instant;

use super::{
    error::LayoutError,
    store::{self, Listing, Summary},
};
use crate::proxy_cache::{Policy, Slot};

/// One refresh in this time, however many ask.
pub(super) const LIST_POLICY: Policy = Policy {
    source: "shared layouts",
    ttl: Duration::from_secs(5),
    failure_backoff: Duration::from_secs(1),
    max_stale: Duration::from_secs(60),
};
/// A page of 24 takes about 20 KB.
const MAX_LISTS: usize = 64;

pub(super) type ListSlot = Arc<Slot<Bytes, LayoutError>>;

/// The answers to `GET /v1/layouts` by what was asked.
#[derive(Default)]
pub(super) struct Lists {
    slots: Mutex<HashMap<Listing, (ListSlot, Instant)>>,
}

impl Lists {
    pub fn slot(&self, listing: &Listing) -> ListSlot {
        let mut slots = self.slots.lock();
        let now = Instant::now();
        if let Some((slot, last_used)) = slots.get_mut(listing) {
            *last_used = now;
            return slot.clone();
        }
        if slots.len() >= MAX_LISTS {
            // One that somebody waits for stays: others may still join them.
            let idle = slots
                .iter()
                .filter(|(_, (slot, _))| Arc::strong_count(slot) == 1)
                .min_by_key(|(_, (_, last_used))| *last_used)
                .map(|(listing, _)| listing.clone());
            if let Some(idle) = idle {
                slots.remove(&idle);
            }
        }
        let slot = ListSlot::default();
        slots.insert(listing.clone(), (slot.clone(), now));
        slot
    }

    /// Called when a layout was added or removed. A refresh that runs now may
    /// have read the state before; nobody finds its slot any more.
    pub fn clear(&self) {
        self.slots.lock().clear();
    }
}

/// The text of the layouts, which is nearly all of what is held.
const MAX_BYTES: usize = 32 << 20;
const MAX_LAYOUTS: usize = 2_000;

#[derive(Clone)]
pub(super) struct Opened {
    pub summary: Arc<Summary>,
    pub layout: Arc<RawValue>,
}

struct Entry {
    opened: Opened,
    last_used: Instant,
}

#[derive(Default)]
struct Entries {
    /// By code and by slug, both in small letters.
    ids: HashMap<String, i64>,
    layouts: HashMap<i64, Entry>,
    bytes: usize,
}

impl Entries {
    fn remove(&mut self, id: i64) {
        if let Some(Entry { opened, .. }) = self.layouts.remove(&id) {
            self.bytes -= opened.layout.get().len();
            self.ids.remove(&opened.summary.code.to_ascii_lowercase());
            self.ids.remove(&opened.summary.slug);
        }
    }
}

/// The layouts opened last.
#[derive(Default)]
pub(super) struct OpenedLayouts {
    entries: Mutex<Entries>,
    /// Goes up with every use and removal, inside the lock.
    changes: AtomicU64,
}

impl OpenedLayouts {
    pub fn get(&self, name: &str) -> Option<Opened> {
        let mut entries = self.entries.lock();
        let id = *entries.ids.get(name)?;
        let entry = entries.layouts.get_mut(&id)?;
        entry.last_used = Instant::now();
        Some(entry.opened.clone())
    }

    /// To be read before the database is, for [`Self::keep`].
    pub fn changes(&self) -> u64 {
        self.changes.load(Ordering::Acquire)
    }

    /// Holds what was read from the database after `changes`, unless something
    /// changed meanwhile: it could be what was removed just now.
    pub fn keep(&self, read: store::Opened, changes: u64) -> Opened {
        let id = read.id;
        let opened = Opened {
            summary: Arc::new(read.summary),
            layout: read.layout.into(),
        };
        let mut entries = self.entries.lock();
        if self.changes() != changes || entries.layouts.contains_key(&id) {
            return opened;
        }
        entries.bytes += opened.layout.get().len();
        while entries.bytes > MAX_BYTES || entries.layouts.len() >= MAX_LAYOUTS {
            let layouts = entries.layouts.iter();
            let Some((&oldest, _)) = layouts.min_by_key(|(_, entry)| entry.last_used) else {
                break;
            };
            entries.remove(oldest);
        }
        let code = opened.summary.code.to_ascii_lowercase();
        entries.ids.insert(code, id);
        entries.ids.insert(opened.summary.slug.clone(), id);
        let entry = Entry {
            opened: opened.clone(),
            last_used: Instant::now(),
        };
        entries.layouts.insert(id, entry);
        opened
    }

    pub fn used(&self, id: i64, uses: i64) {
        let mut entries = self.entries.lock();
        self.changes.fetch_add(1, Ordering::Release);
        if let Some(entry) = entries.layouts.get_mut(&id) {
            // Two uses at once can report here in the other order.
            if entry.opened.summary.uses < uses {
                Arc::make_mut(&mut entry.opened.summary).uses = uses;
            }
        }
    }

    pub fn removed(&self, id: i64) {
        let mut entries = self.entries.lock();
        self.changes.fetch_add(1, Ordering::Release);
        entries.remove(id);
    }
}
