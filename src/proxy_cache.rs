//! Cache slot behind the read-through proxies (DefiLlama, Ethos, Fear & Greed,
//! mempool.space, Hyperliquid's statistics files).
//!
//! A slot has at most one refresh at a time. It runs as its own task, so it
//! can fill the cache after the caller that started it disconnected. A caller
//! that finds an expired value waits `EARLY_GRACE` for the refresh and is then
//! answered with that value, flagged stale; a caller without a recent enough
//! value waits for the refresh.

use std::{
    fmt::Display,
    future::Future,
    pin::pin,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::http::HeaderValue;
use tokio::{
    sync::{oneshot, Mutex, OwnedSemaphorePermit, Semaphore},
    // Tests move this clock past a TTL instead of sleeping.
    time::{timeout, Instant},
};

/// How long a caller with an expired value waits for its refresh.
const EARLY_GRACE: Duration = Duration::from_millis(250);
/// An expired value is served before its refresh ends only up to this many
/// TTLs after it was read.
const EARLY_TTLS: u32 = 10;
const MAX_RETRY_AFTER: Duration = Duration::from_secs(600);

pub(crate) trait RefreshError: Clone + Display + Send + 'static {
    /// The wait upstream (or our own budget) asked for.
    fn retry_after(&self) -> Option<Duration>;
    /// Says the key itself is wrong, so its cached value is dropped.
    fn is_definitive(&self) -> bool;
    /// Our own budget had no room, so nobody was asked. Only who waited hears
    /// of it: the next caller asks the budget again.
    fn is_own_refusal(&self) -> bool {
        false
    }
    fn internal(message: String) -> Self;
}

#[derive(Clone, Copy)]
pub(crate) struct Policy {
    /// Upstream's name in log lines.
    pub source: &'static str,
    pub ttl: Duration,
    /// Wait after a failed refresh before the same key is tried again.
    pub failure_backoff: Duration,
    /// Oldest value served when a refresh fails.
    pub max_stale: Duration,
}

pub(crate) struct Snapshot<T> {
    pub data: Arc<T>,
    pub fetched_at: u64,
    pub stale: bool,
}

struct Fetched<T> {
    data: Arc<T>,
    at: Instant,
    wall_ms: u64,
}

struct State<T, E> {
    value: Option<Fetched<T>>,
    /// Outcome of the most recent refresh when it failed.
    error: Option<E>,
    refresh_at: Option<Instant>,
}

impl<T, E: RefreshError> State<T, E> {
    fn is_due(&self) -> bool {
        self.refresh_at.is_none_or(|at| Instant::now() >= at)
    }

    fn answer(&self, max_stale: Duration) -> Result<Snapshot<T>, E> {
        match (&self.value, &self.error) {
            (Some(value), error) if error.is_none() || value.at.elapsed() <= max_stale => {
                Ok(Snapshot {
                    data: value.data.clone(),
                    fetched_at: value.wall_ms,
                    stale: error.is_some(),
                })
            }
            (_, Some(error)) => Err(error.clone()),
            (_, None) => Err(E::internal("empty cache".into())),
        }
    }

    /// The expired value, if it is recent enough to serve before its refresh ends.
    fn early(&self, policy: Policy) -> Option<Snapshot<T>> {
        let limit = policy.ttl.saturating_mul(EARLY_TTLS).min(policy.max_stale);
        let value = self.value.as_ref()?;
        (value.at.elapsed() < limit).then(|| Snapshot {
            data: value.data.clone(),
            fetched_at: value.wall_ms,
            stale: true,
        })
    }
}

pub(crate) struct Slot<T, E> {
    state: parking_lot::Mutex<State<T, E>>,
    /// Held by the refresh in progress.
    refreshing: Arc<Mutex<()>>,
    /// Shortens the TTL of a value that says when it will be replaced.
    valid_for: Option<fn(&T) -> Duration>,
}

impl<T, E> Default for Slot<T, E> {
    fn default() -> Self {
        Self {
            state: parking_lot::Mutex::new(State {
                value: None,
                error: None,
                refresh_at: None,
            }),
            refreshing: Arc::default(),
            valid_for: None,
        }
    }
}

impl<T, E: RefreshError> Slot<T, E> {
    pub fn with_validity(valid_for: fn(&T) -> Duration) -> Self {
        Self {
            valid_for: Some(valid_for),
            ..Self::default()
        }
    }

    /// The value it holds, unless that is older than `max_age`. Asks for
    /// nothing, so it is for a caller that does not wait for the refresh.
    pub fn last(&self, max_age: Duration) -> Option<Snapshot<T>> {
        let state = self.state.lock();
        let value = state.value.as_ref()?;
        (value.at.elapsed() <= max_age).then(|| Snapshot {
            data: value.data.clone(),
            fetched_at: value.wall_ms,
            stale: state.error.is_some(),
        })
    }

    fn record(&self, policy: Policy, key: &str, outcome: Result<T, E>) {
        let mut state = self.state.lock();
        let now = Instant::now();
        match outcome {
            Ok(value) => {
                let valid_for = self.valid_for.map_or(policy.ttl, |f| f(&value));
                state.value = Some(Fetched {
                    data: Arc::new(value),
                    at: now,
                    wall_ms: now_ms(),
                });
                state.error = None;
                state.refresh_at = Some(now + policy.ttl.min(valid_for));
            }
            Err(error) => {
                let backoff = policy.failure_backoff;
                let wait = match error.retry_after() {
                    _ if error.is_own_refusal() => Duration::ZERO,
                    Some(wait) => wait.min(MAX_RETRY_AFTER).max(backoff),
                    None => backoff,
                };
                if error.is_definitive() {
                    state.value = None;
                } else {
                    tracing::warn!(%error, key, "{} refresh failed", policy.source);
                }
                state.refresh_at = Some(now + wait);
                state.error = Some(error);
            }
        }
    }
}

/// Limits the refreshes one proxy runs at a time.
#[derive(Clone)]
pub(crate) struct Downloads {
    permits: Arc<Semaphore>,
    /// Also held by a refresh no caller depends on. One fewer than `permits`,
    /// so a caller with nothing to show always finds one, however slow
    /// upstream is.
    background: Arc<Semaphore>,
    /// Longest a background refresh queues before it counts as failed.
    patience: Duration,
}

impl Downloads {
    pub fn new(concurrency: usize, patience: Duration) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(concurrency)),
            background: Arc::new(Semaphore::new((concurrency - 1).max(1))),
            patience,
        }
    }

    async fn acquire(semaphore: &Arc<Semaphore>) -> OwnedSemaphorePermit {
        semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("download semaphores are never closed")
    }
}

/// Returns the cached value of `slot`, refreshing it with `fetch` when due. A
/// failed refresh serves the previous value as stale for up to `max_stale`,
/// unless the error says the key itself is wrong.
pub(crate) async fn read<T, E, F>(
    slot: &Arc<Slot<T, E>>,
    downloads: &Downloads,
    policy: Policy,
    key: &str,
    fetch: impl FnOnce() -> F,
) -> Result<Snapshot<T>, E>
where
    T: Send + Sync + 'static,
    E: RefreshError,
    F: Future<Output = Result<T, E>> + Send + 'static,
{
    read_due(slot, downloads, policy, key, fetch, true).await
}

/// [`read`] for a value whose readers come back only when a new one is due: it
/// waits for the refresh, and serves the expired value only when that failed.
pub(crate) async fn read_refreshed<T, E, F>(
    slot: &Arc<Slot<T, E>>,
    downloads: &Downloads,
    policy: Policy,
    key: &str,
    fetch: impl FnOnce() -> F,
) -> Result<Snapshot<T>, E>
where
    T: Send + Sync + 'static,
    E: RefreshError,
    F: Future<Output = Result<T, E>> + Send + 'static,
{
    read_due(slot, downloads, policy, key, fetch, false).await
}

async fn read_due<T, E, F>(
    slot: &Arc<Slot<T, E>>,
    downloads: &Downloads,
    policy: Policy,
    key: &str,
    fetch: impl FnOnce() -> F,
    serves_early: bool,
) -> Result<Snapshot<T>, E>
where
    T: Send + Sync + 'static,
    E: RefreshError,
    F: Future<Output = Result<T, E>> + Send + 'static,
{
    let early = {
        let state = slot.state.lock();
        if !state.is_due() {
            return state.answer(policy.max_stale);
        }
        state.early(policy).filter(|_| serves_early)
    };

    let Some(early) = early else {
        // Queues in the caller, so a request nobody waits for any more never
        // reaches upstream.
        let turn = slot.refreshing.clone().lock_owned().await;
        if slot.state.lock().is_due() {
            let permit = Downloads::acquire(&downloads.permits).await;
            let (slot, key, fetch) = (slot.clone(), key.to_string(), fetch());
            let background = downloads.background.clone();
            let (_caller, caller_left) = oneshot::channel::<()>();
            tokio::spawn(async move {
                let _held = (turn, permit);
                let mut fetch = pin!(fetch);
                let outcome = tokio::select! {
                    outcome = &mut fetch => outcome,
                    _ = caller_left => {
                        let Ok(_background) = background.try_acquire_owned() else {
                            return;
                        };
                        fetch.await
                    }
                };
                slot.record(policy, &key, outcome);
            })
            .await
            .map_err(|error| E::internal(error.to_string()))?;
        }
        return slot.state.lock().answer(policy.max_stale);
    };

    if let Ok(turn) = slot.refreshing.clone().try_lock_owned() {
        if slot.state.lock().is_due() {
            let (slot, key, fetch) = (slot.clone(), key.to_string(), fetch());
            let downloads = downloads.clone();
            tokio::spawn(async move {
                let _turn = turn;
                let permits = timeout(downloads.patience, async {
                    let background = Downloads::acquire(&downloads.background).await;
                    (background, Downloads::acquire(&downloads.permits).await)
                });
                let outcome = match permits.await {
                    Ok(_permits) => fetch.await,
                    Err(_) => Err(E::internal("no free download slot".into())),
                };
                slot.record(policy, &key, outcome);
            });
        }
    }
    if timeout(EARLY_GRACE, slot.refreshing.lock()).await.is_err() {
        return Ok(early);
    }
    let mut answer = slot.state.lock().answer(policy.max_stale)?;
    // A refresh that panicked left the expired value and no error.
    answer.stale |= Arc::ptr_eq(&answer.data, &early.data);
    Ok(answer)
}

/// `Cache-Control` of a response: `fresh`, or for a stale value `no-cache`,
/// because its replacement is usually seconds away.
pub(crate) fn cache_control(fresh: &'static str, stale: bool) -> HeaderValue {
    HeaderValue::from_static(if stale { "no-cache" } else { fresh })
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Clone, Debug, thiserror::Error)]
    #[error("{0}")]
    struct Failure(String);

    impl RefreshError for Failure {
        fn retry_after(&self) -> Option<Duration> {
            None
        }
        fn is_definitive(&self) -> bool {
            false
        }
        fn internal(message: String) -> Self {
            Self(message)
        }
    }

    const POLICY: Policy = Policy {
        source: "test",
        ttl: Duration::from_secs(30),
        failure_backoff: Duration::from_secs(10),
        max_stale: Duration::from_secs(3600),
    };
    const PATIENCE: Duration = Duration::from_secs(20);
    const EXPIRED: Duration = Duration::from_secs(31);

    async fn hang() -> Result<u32, Failure> {
        std::future::pending().await
    }

    async fn filled(downloads: &Downloads) -> Arc<Slot<u32, Failure>> {
        let slot = Arc::default();
        let first = read(&slot, downloads, POLICY, "k", || async { Ok(1) }).await;
        assert!(!first.unwrap().stale);
        slot
    }

    #[tokio::test(start_paused = true)]
    async fn panicked_refresh_does_not_make_the_old_value_fresh() {
        let downloads = Downloads::new(2, PATIENCE);
        let slot = filled(&downloads).await;
        tokio::time::advance(EXPIRED).await;
        let answer = read(&slot, &downloads, POLICY, "k", || async {
            panic!("projection bug")
        })
        .await
        .unwrap();
        assert_eq!((*answer.data, answer.stale), (1, true));
    }

    #[tokio::test(start_paused = true)]
    async fn background_refresh_gives_up_queueing_and_backs_off() {
        let downloads = Downloads::new(2, PATIENCE);
        let (hung, queued) = (filled(&downloads).await, filled(&downloads).await);
        tokio::time::advance(EXPIRED).await;
        assert!(
            read(&hung, &downloads, POLICY, "a", hang)
                .await
                .unwrap()
                .stale
        );

        let calls = Arc::new(AtomicUsize::new(0));
        let count = || {
            let calls = calls.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(2)
            }
        };
        assert!(
            read(&queued, &downloads, POLICY, "b", count)
                .await
                .unwrap()
                .stale
        );
        // The queue wait ends as a failed refresh: the value stays stale and
        // is not retried during the backoff.
        tokio::time::sleep(PATIENCE).await;
        assert!(queued.refreshing.try_lock().is_ok());
        assert!(
            read(&queued, &downloads, POLICY, "b", count)
                .await
                .unwrap()
                .stale
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        // A caller with nothing to show is not behind the hung refresh.
        let cold = Arc::default();
        let answer = read(&cold, &downloads, POLICY, "c", count).await.unwrap();
        assert_eq!((*answer.data, answer.stale), (2, false));
    }

    #[tokio::test(start_paused = true)]
    async fn a_refusal_by_our_own_budget_is_not_kept() {
        #[derive(Clone, Debug, thiserror::Error)]
        #[error("no room")]
        struct NoRoom;

        impl RefreshError for NoRoom {
            fn retry_after(&self) -> Option<Duration> {
                Some(Duration::from_secs(60))
            }
            fn is_definitive(&self) -> bool {
                false
            }
            fn is_own_refusal(&self) -> bool {
                true
            }
            fn internal(_: String) -> Self {
                Self
            }
        }

        let downloads = Downloads::new(2, PATIENCE);
        let slot = Arc::<Slot<u32, NoRoom>>::default();
        let refused = read(&slot, &downloads, POLICY, "k", || async { Err(NoRoom) }).await;
        assert!(refused.is_err());
        let next = read(&slot, &downloads, POLICY, "k", || async { Ok(1) }).await;
        assert_eq!(*next.unwrap().data, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn abandoned_refreshes_leave_a_download_slot() {
        let downloads = Downloads::new(2, PATIENCE);
        let cold: [Arc<Slot<u32, Failure>>; 2] = Default::default();
        for slot in &cold {
            let caller = read(slot, &downloads, POLICY, "k", hang);
            assert!(timeout(Duration::from_secs(1), caller).await.is_err());
        }
        tokio::task::yield_now().await;
        // One goes on in the background, the other ended with its caller.
        assert_eq!(downloads.permits.available_permits(), 1);
        assert!(cold[0].refreshing.try_lock().is_err());
        assert!(cold[1].refreshing.try_lock().is_ok());
    }
}
