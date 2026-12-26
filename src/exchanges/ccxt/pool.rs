//! Side-by-side REST snapshots of one exchange.
//!
//! A stock provider makes one call at a time, so every running request borrows
//! a provider of its own, forked from the loaded markets of its scope without a
//! request. The exchange still sees one client: all providers draw from its one
//! rate limiter ([`ProviderConfig`](super::venue::ProviderConfig)), and [`WIDTH`]
//! bounds the calls in flight.
//!
//! Identical requests share one call from the moment the first is queued until
//! its reply arrives. A caller that leaves takes nobody with it; a request all
//! of whose callers left before its turn is never sent.
//!
//! A failed call can leave a stock core half changed, so its provider is dropped
//! and the next request gets a new fork. The loaded markets stay.
//!
//! Calls run as tasks of the owner's runtime: when that shuts down they are
//! cancelled and their callers see a closed channel.

use std::{
    collections::{hash_map::Entry, HashMap, VecDeque},
    panic::AssertUnwindSafe,
    sync::Arc,
};

use futures_util::FutureExt;
use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::exchanges::traits::ExchangeError;

use super::{
    owner::{panic_message, CatalogSnapshot},
    rest::{fetch_snapshot, SnapshotRequest, SnapshotResponse},
    venue::{rate_limited, CatalogScope, Provider, Venue},
};

/// Calls in flight per exchange. Enough to fill the quickest stock rate limits
/// at usual reply times; where the limiter allows less, calls wait there.
const WIDTH: usize = 16;

pub(super) type SnapshotReply = oneshot::Sender<Result<Arc<SnapshotResponse>, ExchangeError>>;

type Flight = Arc<(CatalogScope, SnapshotRequest)>;

#[derive(Clone)]
pub(super) struct SnapshotPool {
    venue: Venue,
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    loaded: HashMap<CatalogScope, Loaded>,
    /// Callers of every request that is queued or running.
    callers: HashMap<Flight, Vec<SnapshotReply>>,
    queue: VecDeque<Flight>,
    running: usize,
    /// The exchange refused the last answered call for its rate. Until it
    /// answers otherwise, calls go one at a time.
    refused: bool,
}

struct Loaded {
    catalog: Arc<CatalogSnapshot>,
    /// Never used for a call, only forked.
    source: Provider,
    idle: Vec<Provider>,
}

impl SnapshotPool {
    pub(super) fn new(venue: Venue) -> Self {
        Self {
            venue,
            state: Arc::default(),
        }
    }

    /// Queue a prepared request against a loaded catalog and the provider that
    /// loaded it. Requests still queued for the scope move to the same catalog.
    pub(super) fn submit(
        &self,
        catalog: &Arc<CatalogSnapshot>,
        provider: &Provider,
        request: SnapshotRequest,
        reply: SnapshotReply,
    ) {
        let mut state = self.state.lock();
        if !state
            .loaded
            .get(&catalog.scope)
            .is_some_and(|loaded| Arc::ptr_eq(&loaded.catalog, catalog))
        {
            let loaded = Loaded {
                catalog: Arc::clone(catalog),
                source: provider.fork(),
                idle: Vec::new(),
            };
            state.loaded.insert(catalog.scope, loaded);
        }
        let flight = Arc::new((catalog.scope, request));
        match state.callers.entry(Arc::clone(&flight)) {
            Entry::Occupied(mut callers) => callers.get_mut().push(reply),
            Entry::Vacant(callers) => {
                callers.insert(vec![reply]);
                state.queue.push_back(flight);
            }
        }
        self.dispatch(&mut state);
    }

    fn dispatch(&self, state: &mut State) {
        while let Some((flight, catalog, mut provider)) = state.start() {
            let pool = self.clone();
            tokio::spawn(async move {
                let result = AssertUnwindSafe(fetch_snapshot(
                    pool.venue,
                    &mut provider,
                    &catalog.catalog,
                    catalog.timestamp,
                    &flight.1,
                ))
                .catch_unwind()
                .await
                .unwrap_or_else(|panic| {
                    Err(ExchangeError::UpstreamRequest(format!(
                        "{} CCXT snapshot panicked: {}",
                        pool.venue.public_id(),
                        panic_message(panic)
                    )))
                });
                let mut state = pool.state.lock();
                state.finish(&flight, &catalog, provider, result);
                pool.dispatch(&mut state);
            });
        }
    }
}

impl State {
    /// The next request that somebody still waits for, if a call may start now.
    fn start(&mut self) -> Option<(Flight, Arc<CatalogSnapshot>, Provider)> {
        let width = if self.refused { 1 } else { WIDTH };
        while self.running < width {
            let flight = self.queue.pop_front()?;
            if self.callers[&flight].iter().all(SnapshotReply::is_closed) {
                self.callers.remove(&flight);
                continue;
            }
            let loaded = self.loaded.get_mut(&flight.0).expect("submitted scope");
            let provider = loaded.idle.pop().unwrap_or_else(|| loaded.source.fork());
            self.running += 1;
            return Some((flight, Arc::clone(&loaded.catalog), provider));
        }
        None
    }

    fn finish(
        &mut self,
        flight: &Flight,
        catalog: &Arc<CatalogSnapshot>,
        provider: Provider,
        result: Result<SnapshotResponse, ExchangeError>,
    ) {
        self.running -= 1;
        self.refused = result.as_ref().is_err_and(rate_limited);
        if result.is_ok() {
            // After a reload the provider's markets are old: let it go.
            if let Some(loaded) = self
                .loaded
                .get_mut(&flight.0)
                .filter(|loaded| Arc::ptr_eq(&loaded.catalog, catalog))
            {
                loaded.idle.push(provider);
            }
        }
        let result = result.map(Arc::new);
        for caller in self.callers.remove(flight).into_iter().flatten() {
            let _ = caller.send(result.clone());
        }
    }
}
