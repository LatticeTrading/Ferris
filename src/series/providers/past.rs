//! Daily closes that come in pages, for a figure that follows the market: the
//! newest page is read each time, the days before it once a day.

use std::{collections::HashMap, future::Future, sync::Arc, time::Duration};

use tokio::{sync::Mutex, time::Instant};

use crate::{proxy_cache::now_ms, recorder::DAY, series::Point};

const KEPT: Duration = Duration::from_secs(24 * 3600);
/// Days that both parts have, so that no hole opens between them while the
/// older one is kept.
const OVERLAP: i64 = 10;

/// Which days to read, ms, from the start of one to the end of another.
#[derive(Debug, Clone, Copy)]
pub(super) struct Span {
    pub since: i64,
    pub until: i64,
}

/// The days of the newest page, of `days` with the running one.
pub(super) fn newest(days: i64) -> Span {
    let now = now_ms() as i64;
    Span {
        since: (now.div_euclid(DAY) + 1 - days) * DAY,
        until: now,
    }
}

struct Kept {
    read: Instant,
    closes: Arc<Vec<Point>>,
}

/// The older days of a source's markets.
#[derive(Default)]
pub(super) struct Past {
    markets: Mutex<HashMap<&'static str, Kept>>,
}

impl Past {
    /// The days of `market` from `since` until those of `newest`, and some
    /// more. `load` reads them, oldest first. When it fails the copy there is
    /// still holds: these days do not change.
    pub async fn before<E, F>(
        &self,
        newest: Span,
        market: &'static str,
        since: i64,
        load: impl FnOnce(Span) -> F,
    ) -> Result<Arc<Vec<Point>>, E>
    where
        F: Future<Output = Result<Vec<Point>, E>>,
    {
        let mut markets = self.markets.lock().await;
        let kept = markets.get(market);
        if let Some(kept) = kept.filter(|kept| kept.read.elapsed() < KEPT) {
            return Ok(kept.closes.clone());
        }
        let until = newest.since + OVERLAP * DAY;
        match (load(Span { since, until }).await, kept) {
            (Ok(mut closes), _) => {
                closes.retain(|close| (since..until).contains(&close.0));
                let kept = Kept {
                    read: Instant::now(),
                    closes: Arc::new(closes),
                };
                let closes = kept.closes.clone();
                markets.insert(market, kept);
                Ok(closes)
            }
            (Err(_), Some(kept)) => Ok(kept.closes.clone()),
            (Err(error), None) => Err(error),
        }
    }
}

/// Both parts by day. The newest page wins where they overlap.
pub(super) fn by_day(past: &[Point], newest: &[Point]) -> HashMap<i64, f64> {
    past.iter().chain(newest).copied().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn the_past_is_read_once_a_day_and_outlives_a_failure() {
        let past = Past::default();
        let page = Span {
            since: 100 * DAY,
            until: 200 * DAY,
        };
        let read = |answer: Result<f64, ()>| {
            past.before(page, "A", 90 * DAY, move |span| async move {
                let days = (span.since / DAY - 1)..(span.until / DAY + 1);
                answer.map(|value| days.map(|day| (day * DAY, value)).collect())
            })
        };
        assert_eq!(read(Err(())).await, Err(()));
        let first = read(Ok(1.0)).await.unwrap();
        // From the 90th to the 109th, ten of them on the newest page too.
        assert_eq!(first.first(), Some(&(90 * DAY, 1.0)));
        assert_eq!(first.last(), Some(&(109 * DAY, 1.0)));
        assert_eq!(read(Ok(2.0)).await.unwrap()[0].1, 1.0);
        tokio::time::advance(KEPT).await;
        assert_eq!(read(Err(())).await.unwrap()[0].1, 1.0);
        assert_eq!(read(Ok(2.0)).await.unwrap()[0].1, 2.0);

        let joined = by_day(&first, &[(109 * DAY, 3.0), (110 * DAY, 4.0)]);
        assert_eq!(joined.len(), 21);
        assert_eq!(joined[&(109 * DAY)], 3.0);
    }
}
