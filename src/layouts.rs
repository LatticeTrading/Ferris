//! Layouts that Lattice's users share: `POST /v1/layouts`, `GET /v1/layouts`,
//! and `GET`, `DELETE` and `POST …/use` of one.
//!
//! There are no accounts. Who shares a layout gets a key that removes it, of
//! which only the hash is stored. The server's own key, `LAYOUTS_ADMIN_KEY`,
//! removes any.
//!
//! - [`document`] says what a layout has to be, and works out once what lists
//!   show of it. [`names`] makes codes and the names in links.
//! - [`signed`] finds the wallet that signed a layout, if one did.
//! - [`store`] keeps everything in the recorder's database, see there for what
//!   the daily backup takes along. Without a recorder of its own the server
//!   answers `503 RECORDER_OFF`.
//! - [`kept`] holds the finished lists and the layouts opened last in memory.
//! - [`asker`] tells addresses apart, to count an opening once a day and to
//!   limit sharing. None is ever stored or logged.

use std::{sync::Arc, time::Duration};

use anyhow::ensure;
use tokio::sync::OnceCell;

use crate::{
    proxy_cache::{now_ms, Downloads},
    recorder::{Recorder, Store, StoreError, HOUR},
};

mod asker;
mod cloudflare;
mod document;
mod error;
mod kept;
mod names;
mod routes;
mod secret;
mod signed;
mod store;
#[cfg(test)]
mod tests;

pub use routes::router;

/// A shorter key could be guessed.
const MIN_ADMIN_KEY: usize = 24;

#[derive(Clone, Default)]
pub struct LayoutsConfig {
    /// The hash of the key that removes any layout. `None`: there is none.
    admin_key: Option<secret::Hash>,
}

impl LayoutsConfig {
    pub fn from_env() -> anyhow::Result<Self> {
        Self::new(&std::env::var("LAYOUTS_ADMIN_KEY").unwrap_or_default())
    }

    pub fn new(admin_key: &str) -> anyhow::Result<Self> {
        let key = admin_key.trim();
        ensure!(
            key.is_empty() || key.chars().count() >= MIN_ADMIN_KEY,
            "LAYOUTS_ADMIN_KEY must have {MIN_ADMIN_KEY} characters or more"
        );
        Ok(Self {
            admin_key: (!key.is_empty()).then(|| secret::hash(key)),
        })
    }
}

struct Inner {
    /// `None`: this server records nothing itself.
    store: Option<Store>,
    /// Set once the tables are there and in order.
    ready: OnceCell<()>,
    admin_key: Option<secret::Hash>,
    opened: kept::OpenedLayouts,
    lists: kept::Lists,
    /// How many lists are read at once. The recorder's routes share the three
    /// connections, and a search looks through every layout.
    list_reads: Downloads,
    limits: asker::Limits,
}

#[derive(Clone)]
pub struct Layouts {
    inner: Arc<Inner>,
}

impl Layouts {
    pub fn start(recorder: &Recorder, config: LayoutsConfig) -> Self {
        let store = recorder.store(true).ok().filter(Store::writes);
        let is_on = store.is_some();
        let layouts = Self {
            inner: Arc::new(Inner {
                store,
                ready: OnceCell::new(),
                admin_key: config.admin_key,
                opened: kept::OpenedLayouts::default(),
                lists: kept::Lists::default(),
                list_reads: Downloads::new(2, Duration::from_secs(10)),
                limits: asker::Limits::default(),
            }),
        };
        if is_on {
            tokio::spawn(layouts.clone().turn_each_hour());
        }
        layouts
    }

    /// The tables, made and put in order by the first who asks. Until then a
    /// restored database could still show what was removed.
    async fn store(&self) -> Result<&Store, StoreError> {
        let store = self.inner.store.as_ref().ok_or(StoreError::Off)?;
        self.inner
            .ready
            .get_or_try_init(|| store::create(store))
            .await?;
        Ok(store)
    }

    /// Lets old uses leave the periods, and throws away the day's hashes soon
    /// after midnight, with or without anybody asking. Ends with the recorder.
    async fn turn_each_hour(self) {
        loop {
            let turned = async {
                let store = self.store().await?;
                store
                    .write(|db| store::turn(db, now_ms() as i64).map(|_| ()))
                    .await
            };
            match turned.await {
                Err(StoreError::Stopped) => return,
                Err(error) => {
                    tracing::error!(%error, "the uses of shared layouts are not up to date")
                }
                Ok(()) => {}
            }
            let into_hour = (now_ms() as i64).rem_euclid(HOUR);
            let wait = Duration::from_millis((HOUR - into_hour) as u64);
            tokio::time::sleep(wait + Duration::from_secs(1)).await;
        }
    }
}
