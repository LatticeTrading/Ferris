//! One owner command for identical REST snapshots that are pending together.
//!
//! This is not a cache: a request leaves the table before its result is
//! published, so callers only join an acquisition that was pending when they asked.

use std::{
    collections::HashMap,
    future::Future,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::{
    future::{BoxFuture, Shared, WeakShared},
    FutureExt,
};
use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::exchanges::traits::ExchangeError;

use super::{
    rest::{SnapshotRequest, SnapshotResponse},
    venue::CatalogScope,
};

pub(super) type Outcome = Result<Arc<SnapshotResponse>, ExchangeError>;
type Pending = BoxFuture<'static, Outcome>;

#[derive(PartialEq, Eq, Hash)]
struct Key {
    scope: CatalogScope,
    request: SnapshotRequest,
}

/// Pending snapshots of one venue owner.
#[derive(Clone, Default)]
pub(super) struct Flights(Arc<Mutex<HashMap<Arc<Key>, WeakShared<Pending>>>>);

impl Flights {
    /// Join the pending acquisition of an equal request, or `start` one. Every
    /// waiter drives the same future, including its wait for a queue slot, so it
    /// outlives any one of them and is dropped with the last.
    pub(super) fn join<F>(
        &self,
        scope: CatalogScope,
        request: SnapshotRequest,
        start: impl FnOnce(SnapshotRequest, Reply, oneshot::Receiver<Outcome>) -> F,
    ) -> Shared<Pending>
    where
        F: Future<Output = Outcome> + Send + 'static,
    {
        let key = Key { scope, request };
        let mut flights = self.0.lock();
        if let Some(flight) = flights.get(&key).and_then(WeakShared::upgrade) {
            return flight;
        }
        // An abandoned command keeps its entry until the owner discards it.
        // Inserting over it would keep the old key, which identifies the flight.
        flights.remove(&key);
        let key = Arc::new(key);
        let (sender, response) = oneshot::channel();
        let reply = Reply {
            entry: Entry {
                flights: self.clone(),
                key: Arc::clone(&key),
            },
            sender,
        };
        let flight = start(key.request.clone(), reply, response).boxed().shared();
        flights.insert(key, flight.downgrade().expect("unpolled flight"));
        flight
    }
}

/// The owner's end of a flight. Dropping it unanswered releases every waiter.
pub(super) struct Reply {
    entry: Entry,
    sender: oneshot::Sender<Outcome>,
}

impl Reply {
    /// Every waiter has left. Nobody can join any more either.
    pub(super) fn is_abandoned(&self) -> bool {
        self.sender.is_closed()
    }

    /// Run the acquisition. A lost connection would fail a whole group for one
    /// call, so while several waiters remain it is tried once more. An attempt
    /// that took `timeout` may have timed out, and those are never repeated.
    pub(super) async fn run(
        &self,
        request: SnapshotRequest,
        timeout: Duration,
        mut attempt: impl AsyncFnMut(SnapshotRequest) -> Result<SnapshotResponse, ExchangeError>,
    ) -> Result<SnapshotResponse, ExchangeError> {
        let started = Instant::now();
        let result = attempt(request).await;
        if matches!(result, Err(ExchangeError::UpstreamConnection(_)))
            && started.elapsed() < timeout
            && self.waiters() > 1
        {
            return attempt(self.entry.key.request.clone()).await;
        }
        result
    }

    fn waiters(&self) -> usize {
        let flights = self.entry.flights.0.lock();
        let flight = flights
            .get_key_value(&self.entry.key)
            .filter(|(key, _)| Arc::ptr_eq(key, &self.entry.key))
            .and_then(|(_, flight)| flight.upgrade());
        // Unlock first: this handle may turn out to be the last one.
        drop(flights);
        flight
            .and_then(|flight| flight.strong_count())
            .map_or(0, |count| count - 1)
    }

    pub(super) fn send(self, result: Result<SnapshotResponse, ExchangeError>) {
        drop(self.entry);
        let _ = self.sender.send(result.map(Arc::new));
    }
}

struct Entry {
    flights: Flights,
    key: Arc<Key>,
}

impl Drop for Entry {
    fn drop(&mut self) {
        let mut flights = self.flights.0.lock();
        // An abandoned flight may already have a successor under an equal key.
        if flights
            .get_key_value(&self.key)
            .is_some_and(|(key, _)| Arc::ptr_eq(key, &self.key))
        {
            flights.remove(&self.key);
        }
    }
}

#[cfg(test)]
mod tests;
