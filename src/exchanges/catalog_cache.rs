//! Market catalog cache shared by the native adapters: one refresh at a time,
//! detached from the caller that started it. Callers share its failure, and the
//! last good catalog covers a failed or slow refresh for a bounded time.
use super::traits::ExchangeError;
use parking_lot::Mutex;
use std::{
    future::Future,
    ops::Deref,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{sync::watch, time::Instant};

/// A failed refresh answers everyone for this long before upstream is asked again.
const FAILURE_COOLDOWN: Duration = Duration::from_secs(5);
/// With a last good catalog at hand, a refresh may delay callers this long.
const REFRESH_GRACE: Duration = Duration::from_secs(1);

pub(super) struct Fetched<T> {
    value: T,
    pub at: Instant,
}
impl<T> Fetched<T> {
    /// When it was received, in Unix milliseconds.
    pub fn timestamp(&self) -> u64 {
        (SystemTime::now() - self.at.elapsed())
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }
}
impl<T> Deref for Fetched<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.value
    }
}
type Shared<T> = Arc<Fetched<T>>;

pub(super) struct CatalogCache<T> {
    state: Arc<Mutex<State<T>>>,
    ttl: Duration,
    max_age: Duration,
}
struct State<T> {
    good: Option<Shared<T>>,
    failed: Option<(Instant, ExchangeError)>,
    refresh: Option<Refresh>,
}
#[derive(Clone)]
struct Refresh {
    started: Instant,
    /// Closes when the refresh has stored its outcome.
    done: watch::Receiver<()>,
}

impl<T: Send + Sync + 'static> CatalogCache<T> {
    /// `max_age` bounds how old a last good catalog may be when served.
    pub fn new(ttl: Duration, max_age: Duration) -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                good: None,
                failed: None,
                refresh: None,
            })),
            ttl,
            max_age,
        }
    }

    /// Current catalog, or the last good one while a refresh fails or is slow.
    pub async fn get<F, Fut>(&self, fetch: F) -> Result<Shared<T>, ExchangeError>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<T, ExchangeError>> + Send + 'static,
    {
        self.load(self.max_age, fetch).await
    }

    /// Current catalog only, for callers that publish its contents as an observation.
    pub async fn current<F, Fut>(&self, fetch: F) -> Result<Shared<T>, ExchangeError>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<T, ExchangeError>> + Send + 'static,
    {
        self.load(self.ttl, fetch).await
    }

    /// Whatever loaded last, however old.
    pub fn last_good(&self) -> Option<Shared<T>> {
        self.state.lock().good.clone()
    }

    async fn load<F, Fut>(&self, max_age: Duration, fetch: F) -> Result<Shared<T>, ExchangeError>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<T, ExchangeError>> + Send + 'static,
    {
        loop {
            let (good, mut refresh) = {
                let mut state = self.state.lock();
                let now = Instant::now();
                let good = state.good.clone().filter(|g| now < g.at + max_age);
                if let Some(good) = good.as_ref().filter(|g| now < g.at + self.ttl) {
                    return Ok(good.clone());
                }
                if let Some((at, error)) = &state.failed {
                    if now < *at + FAILURE_COOLDOWN {
                        return good.ok_or_else(|| error.clone());
                    }
                }
                let running = state
                    .refresh
                    .clone()
                    .filter(|r| r.done.has_changed().is_ok());
                let refresh = running.unwrap_or_else(|| self.start(now, fetch()));
                state.refresh = Some(refresh.clone());
                (good, refresh)
            };
            match good {
                Some(good) => {
                    let grace = refresh.started + REFRESH_GRACE;
                    if tokio::time::timeout_at(grace, refresh.done.changed())
                        .await
                        .is_err()
                    {
                        return Ok(good);
                    }
                }
                None => {
                    let _ = refresh.done.changed().await;
                }
            }
        }
    }

    fn start(
        &self,
        started: Instant,
        fetch: impl Future<Output = Result<T, ExchangeError>> + Send + 'static,
    ) -> Refresh {
        let (finished, done) = watch::channel(());
        let state = self.state.clone();
        tokio::spawn(async move {
            let result = fetch.await;
            let at = Instant::now();
            {
                let mut state = state.lock();
                match result {
                    Ok(value) => {
                        state.good = Some(Arc::new(Fetched { value, at }));
                        state.failed = None;
                    }
                    Err(error) => {
                        // An invalid answer, unlike a missing one, says the
                        // catalog changed in a way we cannot read: fail closed.
                        if !matches!(error, ExchangeError::UpstreamRequest(_)) {
                            state.good = None;
                        }
                        tracing::warn!(
                            %error,
                            last_good = state.good.is_some(),
                            "market catalog refresh failed"
                        );
                        state.failed = Some((at, error));
                    }
                }
            }
            drop(finished);
        });
        Refresh { started, done }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const TTL: Duration = Duration::from_secs(30);
    const MAX_AGE: Duration = Duration::from_secs(90);

    /// Upstream whose next answers are set by the test.
    struct Upstream {
        calls: Arc<AtomicUsize>,
        latency: Duration,
        answer: Result<u32, ExchangeError>,
    }
    impl Upstream {
        fn new(latency_ms: u64, answer: Result<u32, ExchangeError>) -> Self {
            Self {
                calls: Arc::default(),
                latency: Duration::from_millis(latency_ms),
                answer,
            }
        }
        fn fetch(&self) -> impl Future<Output = Result<u32, ExchangeError>> + Send + 'static {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let (latency, answer) = (self.latency, self.answer.clone());
            async move {
                tokio::time::sleep(latency).await;
                answer
            }
        }
        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }
    fn down() -> Result<u32, ExchangeError> {
        Err(ExchangeError::UpstreamRequest("down".into()))
    }
    async fn warm() -> CatalogCache<u32> {
        let cache = CatalogCache::new(TTL, MAX_AGE);
        let up = Upstream::new(0, Ok(1));
        assert_eq!(**cache.get(|| up.fetch()).await.unwrap(), 1);
        cache
    }

    #[tokio::test(start_paused = true)]
    async fn cold_callers_share_one_failure_for_the_cooldown() {
        let cache = CatalogCache::<u32>::new(TTL, MAX_AGE);
        let up = Upstream::new(1000, down());
        let started = Instant::now();
        let all = futures_util::future::join_all((0..20).map(|_| cache.get(|| up.fetch()))).await;
        assert!(all.iter().all(Result::is_err));
        assert_eq!(started.elapsed(), Duration::from_secs(1));
        assert!(cache.get(|| up.fetch()).await.is_err());
        assert_eq!(up.calls(), 1);

        tokio::time::advance(FAILURE_COOLDOWN).await;
        let up = Upstream::new(0, Ok(2));
        assert_eq!(**cache.get(|| up.fetch()).await.unwrap(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn last_good_covers_a_failure_until_its_age_bound() {
        let cache = warm().await;
        tokio::time::advance(TTL).await;
        let up = Upstream::new(0, down());
        assert_eq!(**cache.get(|| up.fetch()).await.unwrap(), 1);
        assert!(
            cache.current(|| up.fetch()).await.is_err(),
            "an observation is never replayed"
        );
        assert_eq!(up.calls(), 1);
        tokio::time::advance(MAX_AGE - TTL).await;
        assert!(cache.get(|| up.fetch()).await.is_err());
        assert_eq!(up.calls(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_refresh_delays_callers_once_then_finishes_behind_them() {
        let cache = warm().await;
        tokio::time::advance(TTL).await;
        let up = Upstream::new(5000, Ok(2));
        let started = Instant::now();
        assert_eq!(**cache.get(|| up.fetch()).await.unwrap(), 1);
        assert_eq!(started.elapsed(), REFRESH_GRACE);
        assert_eq!(**cache.get(|| up.fetch()).await.unwrap(), 1);
        assert_eq!(started.elapsed(), REFRESH_GRACE, "the grace is per refresh");
        assert_eq!(**cache.current(|| up.fetch()).await.unwrap(), 2);
        assert_eq!(started.elapsed(), Duration::from_secs(5));
        assert_eq!(up.calls(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn invalid_answer_drops_the_last_good_catalog() {
        let cache = warm().await;
        tokio::time::advance(TTL).await;
        let up = Upstream::new(0, Err(ExchangeError::UpstreamData("bad scale".into())));
        assert!(matches!(
            cache.get(|| up.fetch()).await.map(|v| **v),
            Err(ExchangeError::UpstreamData(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_survives_the_caller_that_started_it() {
        let cache = CatalogCache::new(TTL, MAX_AGE);
        let up = Upstream::new(1000, Ok(1));
        let gone = tokio::time::timeout(Duration::from_millis(100), cache.get(|| up.fetch()));
        assert!(gone.await.is_err());
        assert_eq!(**cache.get(|| up.fetch()).await.unwrap(), 1);
        assert_eq!(up.calls(), 1);
    }
}
