//! A venue's loaded catalogs and the policy for reloading them.
//!
//! One [`Catalogs`] belongs to a venue's owner loop. Loads run as tasks, each on
//! a provider of its own (a fork, so connections and rate limiter are shared), so the loop keeps serving while one is under way; a
//! finished load comes back through [`Catalogs::finished`] and
//! [`Catalogs::settle`].
//!
//! - A copy within the venue's TTL is served as it is.
//! - An expired copy is still served at once, and one reload starts behind it.
//! - A copy older than [`MAX_AGE`], or none at all, is not served: requests
//!   park until the load they share ends, and share its error if it fails.
//! - A failed reload keeps the copy and its receipt time. The next one waits
//!   out a growing pause, so a venue in trouble is not asked by every client.
//! - A symbol the copy lacks may be a new listing: its request waits for a
//!   reload instead of being refused, see [`Catalogs::awaits_listing`].
//!
//! Nothing reloads without a request: an idle venue costs no upstream calls.

use std::{collections::HashMap, sync::Arc, time::Duration};

use futures_util::FutureExt;
use serde_json::Value as JsonValue;
use tokio::{task::JoinSet, time::Instant};
use tracing::{info, warn};

use crate::exchanges::traits::ExchangeError;

use super::{
    catalog::Catalog,
    live::CatalogWatch,
    owner::{panic_message, CatalogSnapshot},
    statistics::now_millis,
    venue::{exchange_error, CatalogScope, Provider, ProviderConfig, Venue},
    venues::hyperliquid::categories::{self, Categories},
};

/// Oldest copy a request may still get while the venue does not answer.
/// Listings change rarely (none in 7,293 rows over seven minutes on
/// 2026-12-26), but a venue that has been down this long must not look healthy.
pub(super) const MAX_AGE: Duration = Duration::from_secs(3_600);
const FIRST_PAUSE: Duration = Duration::from_secs(5);
const LONGEST_PAUSE: Duration = Duration::from_secs(300);
/// A symbol missing from a copy at least this old may be a new listing.
const NEW_LISTING_AGE: Duration = Duration::from_secs(30);

/// Pause after `failures` consecutive failed loads.
pub(super) fn pause_after(failures: u32) -> Duration {
    FIRST_PAUSE
        .saturating_mul(1 << failures.saturating_sub(1).min(16))
        .min(LONGEST_PAUSE)
}

pub(super) struct Loaded {
    pub snapshot: Arc<CatalogSnapshot>,
    /// The stock core that loaded it. It sends no further requests itself:
    /// callers fork it, so a failed call cannot damage the loaded metadata.
    pub provider: Provider,
    /// The classes of Hyperliquid's builder markets, for the next load.
    categories: Option<Arc<Categories>>,
    /// Why the latest reload failed; `None` once one succeeds.
    pub failed: Option<ExchangeError>,
}

struct Slot<W> {
    loaded: Option<Loaded>,
    loading: bool,
    failures: u32,
    retry_at: Option<Instant>,
    /// When a missing symbol last caused a reload before the copy expired.
    listing_checked_at: Option<Instant>,
    parked: Vec<W>,
    watch: Option<Arc<CatalogWatch>>,
}

impl<W> Default for Slot<W> {
    fn default() -> Self {
        Self {
            loaded: None,
            loading: false,
            failures: 0,
            retry_at: None,
            listing_checked_at: None,
            parked: Vec::new(),
            watch: None,
        }
    }
}

/// What a load brought, stamped when it arrived: the owner may be busy and take
/// it in later, which must not make it look newer.
pub(super) struct Received {
    provider: Provider,
    catalog: Catalog,
    categories: Option<Arc<Categories>>,
    at: Instant,
    timestamp: u64,
}

type Outcome = (CatalogScope, Result<Received, ExchangeError>);

/// `W` is whatever waits for a load; the owner parks its commands.
pub(super) struct Catalogs<W> {
    venue: Venue,
    config: ProviderConfig,
    slots: HashMap<CatalogScope, Slot<W>>,
    loads: JoinSet<Outcome>,
}

impl<W> Catalogs<W> {
    pub fn new(venue: Venue, config: ProviderConfig) -> Self {
        Self {
            venue,
            config,
            slots: HashMap::new(),
            loads: JoinSet::new(),
        }
    }

    /// The copy a request may use now. An expired one starts its own reload.
    pub fn usable(&mut self, scope: CatalogScope) -> Option<&Loaded> {
        if !self.current(scope) {
            return None;
        }
        self.refresh(scope);
        self.loaded(scope)
    }

    /// Whether there is a copy young enough to answer requests from.
    pub fn current(&self, scope: CatalogScope) -> bool {
        self.loaded(scope).is_some_and(|loaded| {
            loaded.snapshot.received_at.elapsed() < MAX_AGE.max(self.config.catalog_ttl())
        })
    }

    /// Reload an expired copy, however old, behind whoever uses it.
    pub fn refresh(&mut self, scope: CatalogScope) {
        let now = Instant::now();
        let due = self.slots.get(&scope).is_some_and(|slot| {
            let expired = |loaded: &Loaded| {
                let age = now.saturating_duration_since(loaded.snapshot.received_at);
                age >= self.config.catalog_ttl()
            };
            slot.loaded.as_ref().is_some_and(expired) && slot.retry_at.is_none_or(|at| at <= now)
        });
        if due {
            self.load(scope);
        }
    }

    /// The copy at any age, without starting a reload.
    pub fn loaded(&self, scope: CatalogScope) -> Option<&Loaded> {
        self.slots.get(&scope)?.loaded.as_ref()
    }

    /// Whether a request for `symbol` should be parked because the copy does
    /// not list it and may be too old to. At most one reload per TTL is started
    /// for that alone, so unknown symbols can only double a venue's loads.
    pub fn awaits_listing(
        &mut self,
        scope: CatalogScope,
        symbol: &str,
        params: &JsonValue,
    ) -> bool {
        let (now, ttl) = (Instant::now(), self.config.catalog_ttl());
        let Some(slot) = self.slots.get_mut(&scope) else {
            return false;
        };
        let Some(snapshot) = slot.loaded.as_ref().map(|loaded| &loaded.snapshot) else {
            return false;
        };
        if !snapshot.catalog.lacks(symbol, params) {
            return false;
        }
        if slot.loading {
            return true;
        }
        if slot.retry_at.is_some_and(|at| now < at) {
            return false;
        }
        let since = |at| now.saturating_duration_since(at);
        let age = since(snapshot.received_at);
        if age >= ttl {
            return true;
        }
        let check =
            age >= NEW_LISTING_AGE && slot.listing_checked_at.is_none_or(|at| since(at) >= ttl);
        if check {
            slot.listing_checked_at = Some(now);
        }
        check
    }

    /// Hold `waiter` until the next load of `scope` ends, starting that load
    /// unless one is already under way. A waiter has nothing to fall back on,
    /// so it does not wait out the pause between background reloads.
    pub fn park(&mut self, scope: CatalogScope, waiter: W) {
        self.slots.entry(scope).or_default().parked.push(waiter);
        self.load(scope);
    }

    /// The cell live feeds read the current copy from.
    pub fn watch(&mut self, scope: CatalogScope) -> Option<Arc<CatalogWatch>> {
        let slot = self.slots.get_mut(&scope)?;
        let snapshot = &slot.loaded.as_ref()?.snapshot;
        let watch = slot
            .watch
            .get_or_insert_with(|| Arc::new(CatalogWatch::new(Arc::clone(snapshot))));
        Some(Arc::clone(watch))
    }

    fn load(&mut self, scope: CatalogScope) {
        let slot = self.slots.entry(scope).or_default();
        if slot.loading {
            return;
        }
        slot.loading = true;
        let current = slot
            .loaded
            .as_ref()
            .map(|loaded| (loaded.provider.fork(), loaded.categories.clone()));
        let (venue, config) = (self.venue, self.config.clone());
        self.loads
            .spawn(async move { (scope, load(venue, scope, &config, current).await) });
    }

    /// The next load to end; pending while none is under way. Cancel safe.
    pub async fn finished(&mut self) -> Outcome {
        match self.loads.join_next().await {
            Some(Ok(outcome)) => outcome,
            // Loads catch their own panics and nothing aborts them early.
            Some(Err(error)) => panic!("catalog load task failed: {error}"),
            None => std::future::pending().await,
        }
    }

    /// Record an ended load and return who waited for it, with its error if it
    /// failed. On success every waiter finds the new copy.
    pub fn settle(&mut self, (scope, result): Outcome) -> (Vec<W>, Option<ExchangeError>) {
        let slot = self.slots.entry(scope).or_default();
        slot.loading = false;
        let error = match result {
            Ok(received) => {
                let generation = slot
                    .loaded
                    .as_ref()
                    .map_or(1, |old| old.snapshot.generation + 1);
                let snapshot = Arc::new(CatalogSnapshot {
                    venue: self.venue,
                    scope,
                    catalog: received.catalog,
                    timestamp: received.timestamp,
                    received_at: received.at,
                    generation,
                });
                if let Some(watch) = &slot.watch {
                    watch.publish(Arc::clone(&snapshot));
                }
                slot.loaded = Some(Loaded {
                    snapshot,
                    provider: received.provider,
                    categories: received.categories,
                    failed: None,
                });
                if slot.failures > 0 {
                    let venue = self.venue.public_id();
                    info!(
                        venue,
                        ?scope,
                        failures = slot.failures,
                        "catalog load recovered"
                    );
                }
                slot.failures = 0;
                slot.retry_at = None;
                None
            }
            Err(error) => {
                slot.failures = slot.failures.saturating_add(1);
                let pause = pause_after(slot.failures);
                slot.retry_at = Some(Instant::now() + pause);
                warn!(
                    venue = self.venue.public_id(),
                    ?scope,
                    failures = slot.failures,
                    pause_seconds = pause.as_secs(),
                    kept_age_seconds = slot
                        .loaded
                        .as_ref()
                        .map(|loaded| loaded.snapshot.received_at.elapsed().as_secs()),
                    %error,
                    "catalog load failed"
                );
                if let Some(loaded) = &mut slot.loaded {
                    loaded.failed = Some(error.clone());
                }
                Some(error)
            }
        };
        (std::mem::take(&mut slot.parked), error)
    }
}

/// One load, on `current` (a fork of the served provider) or a new one. Stock
/// signals failure by error or by panic and can leave its core half changed;
/// both drop this provider, never the copy already being served.
async fn load(
    venue: Venue,
    scope: CatalogScope,
    config: &ProviderConfig,
    current: Option<(Provider, Option<Arc<Categories>>)>,
) -> Result<Received, ExchangeError> {
    std::panic::AssertUnwindSafe(async {
        let reload = current.is_some();
        let (mut provider, known) =
            current.unwrap_or_else(|| (Provider::new(venue, scope, config), None));
        let classify = (venue == Venue::Hyperliquid)
            .then(|| categories::refresh(provider.fork(), known, config.catalog_ttl()));
        let (markets, categories) = tokio::join!(
            provider.load_markets(reload),
            futures_util::future::OptionFuture::from(classify)
        );
        let markets = markets.map_err(|error| exchange_error(venue, error))?;
        let categories = categories.flatten();
        if markets.is_empty() {
            return Err(ExchangeError::UpstreamData(format!(
                "{} returned an empty catalog for {scope:?}",
                venue.public_id()
            )));
        }
        let (at, timestamp) = (Instant::now(), now_millis());
        let mut catalog = Catalog::from_markets(venue, markets, provider.precision_mode()?)?;
        if let Some(categories) = &categories {
            catalog.classify(&categories.classes);
        }
        Ok(Received {
            provider,
            catalog,
            categories,
            at,
            timestamp,
        })
    })
    .catch_unwind()
    .await
    .unwrap_or_else(|panic| {
        Err(ExchangeError::UpstreamRequest(format!(
            "{} CCXT provider panicked while loading {scope:?}: {}",
            venue.public_id(),
            panic_message(panic)
        )))
    })
}

#[cfg(test)]
mod tests;
