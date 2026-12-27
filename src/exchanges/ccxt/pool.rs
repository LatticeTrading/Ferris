//! Side-by-side REST snapshots of one exchange.
//!
//! A stock provider makes one call at a time, so every running request borrows
//! a provider of its own, forked from the loaded markets of its scope without a
//! request. The exchange still sees one client: all of them draw from one rate
//! limiter ([`ProviderConfig::snapshot_throttle`]). [`WIDTH`] bounds the calls of
//! each kind (candles, trades, books), so an endpoint that hangs holds up no
//! other.
//!
//! Identical requests share one call from the moment the first is queued until
//! its reply arrives. A caller that leaves takes nobody with it; a request all
//! of whose callers left before its turn is never sent.
//!
//! A failed call can leave a stock core half changed, so its provider is dropped
//! and the next request gets a new fork. The loaded markets stay. Two failures
//! are made good here while somebody still waits:
//!
//! - A lost connection would fail everyone who shares the call, so while several
//!   do, it is sent once more.
//! - After a refusal for the rate, calls go one at a time until the exchange
//!   answers one otherwise. Where refusals are known to be short
//!   ([`rate_limit_pauses`]), nothing is sent for a pause, and the refused
//!   request then goes first.
//!
//! Requests therefore take turns at the limiter: its own queue cannot be taken
//! back, so one that stood there would still be sent after a refusal.
//!
//! Calls run as tasks of the owner's runtime: when that shuts down they are
//! cancelled and their callers see a closed channel.

use std::{
    collections::{hash_map::Entry, HashMap, VecDeque},
    panic::AssertUnwindSafe,
    pin::pin,
    sync::Arc,
    task::Poll,
    time::Duration,
};

use ccxt::exchange::ThrottleHandle;
use futures_util::FutureExt;
use parking_lot::Mutex;
use tokio::{sync::oneshot, time::Instant};

use crate::exchanges::traits::ExchangeError;

use super::{
    owner::{panic_message, CatalogSnapshot},
    rest::{fetch_snapshot, SnapshotRequest, SnapshotResponse},
    venue::{rate_limited, CatalogScope, Provider, ProviderConfig, Venue},
    venues::rate_limit_pauses,
};

/// Calls of one kind in flight per exchange. Enough to fill the quickest stock
/// rate limits at usual reply times; where the limiter allows less, requests
/// wait for their turn at it.
const WIDTH: usize = 16;
/// A refused request older than this is not repeated. Requests wait for the
/// pauses of those before them too, so a refusal that lasts would otherwise let
/// the queue, and every caller's wait, grow without end.
const PATIENCE: Duration = Duration::from_secs(8);

pub(super) type SnapshotReply = oneshot::Sender<Result<Arc<SnapshotResponse>, ExchangeError>>;

type Flight = Arc<(CatalogScope, SnapshotRequest)>;

#[derive(Clone)]
pub(super) struct SnapshotPool {
    venue: Venue,
    /// The one limit stock applies to a whole call.
    timeout: Duration,
    throttle: ThrottleHandle,
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    loaded: HashMap<CatalogScope, Loaded>,
    /// Every request that is queued or running.
    pending: HashMap<Flight, Pending>,
    queue: VecDeque<Flight>,
    running: Vec<Running>,
    /// One of the running requests has its turn at the limiter.
    at_limiter: bool,
    /// The exchange refused a call for its rate and has answered none since.
    refused: bool,
    /// End of the pause after the last refusal.
    resume_at: Option<Instant>,
}

struct Loaded {
    catalog: Arc<CatalogSnapshot>,
    /// Never used for a call, only forked.
    source: Provider,
    idle: Vec<Provider>,
}

struct Pending {
    callers: Vec<SnapshotReply>,
    asked: Instant,
    /// Sent again after a lost connection.
    reconnected: bool,
    /// Times sent again after a refusal.
    repeats: usize,
}

impl Pending {
    fn waiting(&self) -> usize {
        self.callers.iter().filter(|call| !call.is_closed()).count()
    }
}

struct Running {
    flight: Flight,
    /// Sent while the exchange refuses calls: the only one that may be.
    probe: bool,
}

impl SnapshotPool {
    pub(super) fn new(venue: Venue, config: &ProviderConfig) -> Self {
        Self {
            venue,
            timeout: config.request_timeout(),
            throttle: config.snapshot_throttle().clone(),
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
                source: provider.fork_on(&self.throttle),
                idle: Vec::new(),
            };
            state.loaded.insert(catalog.scope, loaded);
        }
        let flight = Arc::new((catalog.scope, request));
        match state.pending.entry(Arc::clone(&flight)) {
            Entry::Occupied(mut pending) => pending.get_mut().callers.push(reply),
            Entry::Vacant(pending) => {
                pending.insert(Pending {
                    callers: vec![reply],
                    asked: Instant::now(),
                    reconnected: false,
                    repeats: 0,
                });
                state.queue.push_back(flight);
            }
        }
        self.dispatch(&mut state);
    }

    fn dispatch(&self, state: &mut State) {
        if let Some((flight, catalog, provider)) = state.start() {
            tokio::spawn(self.clone().run(flight, catalog, provider));
        }
    }

    async fn run(self, flight: Flight, catalog: Arc<CatalogSnapshot>, mut provider: Provider) {
        provider.wait_for_limiter().await;
        {
            let mut state = self.state.lock();
            if !state.depart(&flight) {
                state.keep(&catalog, provider);
                self.dispatch(&mut state);
                return;
            }
        }
        let started = Instant::now();
        let result = {
            let call = fetch_snapshot(
                self.venue,
                &mut provider,
                &catalog.catalog,
                catalog.timestamp,
                &flight.1,
            );
            let mut call = pin!(AssertUnwindSafe(call).catch_unwind());
            // Polled once, the call has charged the limiter, so the next request
            // waits there for what this one costs.
            let first = futures_util::poll!(&mut call);
            {
                let mut state = self.state.lock();
                state.at_limiter = false;
                self.dispatch(&mut state);
            }
            match first {
                Poll::Ready(result) => result,
                Poll::Pending => call.await,
            }
        }
        .unwrap_or_else(|panic| {
            Err(ExchangeError::UpstreamRequest(format!(
                "{} CCXT snapshot panicked: {}",
                self.venue.public_id(),
                panic_message(panic)
            )))
        });
        // Stock reports a timeout like a lost connection.
        let in_time = started.elapsed() < self.timeout;
        let mut state = self.state.lock();
        state.leave(&flight, &result, in_time);
        match result {
            // Asking a slow exchange twice makes nobody's answer come sooner.
            Err(ExchangeError::UpstreamConnection(_))
                if in_time && state.may_reconnect(&flight) =>
            {
                state.requeue(flight);
            }
            Err(ExchangeError::UpstreamRateLimited(_)) if self.pause(&mut state, &flight) => {
                state.requeue(flight);
            }
            result => {
                if result.is_ok() {
                    state.keep(&catalog, provider);
                }
                state.answer(&flight, result);
            }
        }
        self.dispatch(&mut state);
    }

    /// Start the pause that precedes the next repeat of `flight`; false if it is
    /// not to be repeated.
    fn pause(&self, state: &mut State, flight: &Flight) -> bool {
        let pending = state.pending.get_mut(flight).expect("running request");
        if pending.asked.elapsed() >= PATIENCE {
            return false;
        }
        let Some(pause) = rate_limit_pauses(self.venue).get(pending.repeats) else {
            return false;
        };
        pending.repeats += 1;
        let resume_at = Instant::now() + *pause;
        state.resume_at = state.resume_at.max(Some(resume_at));
        let pool = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep_until(resume_at).await;
            pool.dispatch(&mut pool.state.lock());
        });
        true
    }
}

impl State {
    /// Whether the exchange is not to be asked now: it gets a pause, or refuses
    /// calls and has yet to answer the one that tries.
    fn held(&self) -> bool {
        self.resume_at.is_some_and(|at| Instant::now() < at)
            || (self.refused && self.running.iter().any(|call| call.probe))
    }

    /// Give the turn at the limiter to the next request that somebody still
    /// waits for and whose kind has room.
    fn start(&mut self) -> Option<(Flight, Arc<CatalogSnapshot>, Provider)> {
        if self.at_limiter || self.held() {
            return None;
        }
        let mut next = 0;
        let flight = loop {
            let flight = self.queue.get(next)?;
            if self.pending[flight].waiting() == 0 {
                self.pending.remove(flight);
                self.queue.remove(next);
                continue;
            }
            let kind = flight.1.operation();
            let of_kind = |call: &&Running| call.flight.1.operation() == kind;
            if self.running.iter().filter(of_kind).count() < WIDTH {
                break self.queue.remove(next)?;
            }
            next += 1;
        };
        let loaded = self.loaded.get_mut(&flight.0).expect("submitted scope");
        let provider = loaded.idle.pop().unwrap_or_else(|| loaded.source.fork());
        self.at_limiter = true;
        self.running.push(Running {
            flight: Arc::clone(&flight),
            probe: false,
        });
        Some((flight, Arc::clone(&loaded.catalog), provider))
    }

    /// The limiter lets `flight` through. False if it is not to be sent after
    /// all: its callers left, or a refusal arrived and it goes back to the queue.
    fn depart(&mut self, flight: &Flight) -> bool {
        let abandoned = self.pending[flight].waiting() == 0;
        if !abandoned && !self.held() {
            let refused = self.refused;
            let mut running = self.running.iter_mut();
            let call = running.find(|call| Arc::ptr_eq(&call.flight, flight));
            call.expect("running request").probe = refused;
            return true;
        }
        self.at_limiter = false;
        self.running
            .retain(|call| !Arc::ptr_eq(&call.flight, flight));
        if abandoned {
            self.pending.remove(flight);
        } else {
            self.requeue(Arc::clone(flight));
        }
        false
    }

    /// Queue `flight` again: behind those that were sent before, which waited
    /// longest, and before all others.
    fn requeue(&mut self, flight: Flight) {
        let sent = |flight: &&Flight| {
            let pending = &self.pending[*flight];
            pending.reconnected || pending.repeats > 0
        };
        let place = self.queue.iter().take_while(sent).count();
        self.queue.insert(place, flight);
    }

    /// Take in how a call ended. Only the call that tried ends the exchange's
    /// refusal, not one that was under way before; and not if it never got there
    /// or Ferris turned it down itself. An exchange that leaves it unanswered is
    /// not refusing any more: the others need not wait out a timeout each.
    fn leave(
        &mut self,
        flight: &Flight,
        result: &Result<SnapshotResponse, ExchangeError>,
        in_time: bool,
    ) {
        let mut running = self.running.iter();
        let call = running.position(|call| Arc::ptr_eq(&call.flight, flight));
        let call = self.running.swap_remove(call.expect("running request"));
        let says_nothing = match result {
            Err(ExchangeError::BadSymbol(_) | ExchangeError::UnsupportedFeature(_)) => true,
            Err(ExchangeError::UpstreamConnection(_)) => in_time,
            _ => false,
        };
        if result.as_ref().is_err_and(rate_limited) {
            self.refused = true;
        } else if call.probe && !says_nothing {
            self.refused = false;
        }
    }

    fn may_reconnect(&mut self, flight: &Flight) -> bool {
        let pending = self.pending.get_mut(flight).expect("running request");
        !std::mem::replace(&mut pending.reconnected, true) && pending.waiting() > 1
    }

    /// Keep a provider for the next request, unless its markets are old.
    fn keep(&mut self, catalog: &Arc<CatalogSnapshot>, provider: Provider) {
        let loaded = self.loaded.get_mut(&catalog.scope);
        if let Some(loaded) = loaded.filter(|loaded| Arc::ptr_eq(&loaded.catalog, catalog)) {
            loaded.idle.push(provider);
        }
    }

    fn answer(&mut self, flight: &Flight, result: Result<SnapshotResponse, ExchangeError>) {
        let result = result.map(Arc::new);
        let pending = self.pending.remove(flight).expect("running request");
        for caller in pending.callers {
            let _ = caller.send(result.clone());
        }
    }
}

#[cfg(test)]
mod tests;
