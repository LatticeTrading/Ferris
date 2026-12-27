//! Keeps Binance's ratios before it drops them (job `ratios`): every series of
//! every contract once a day.
//!
//! The series that was asked for the longest time ago is always next. On the
//! first start that takes all of them through the 30 days side by side, the
//! oldest page of each first, before Binance drops it. Afterwards it spreads
//! the daily requests over the day.
//!
//! What an answer lacks is asked for once more a day later, and the daily
//! requests overlap by a few hours.

use std::{collections::BTreeMap, time::Duration};

use tokio::{sync::watch, task::JoinHandle};

use super::{
    feed,
    kept::{self, Kind, Progress, Share, STEP},
    BINANCE_KEEPS,
};
use crate::{
    market_history::{
        join::{floor, Window},
        upstream::{Pace, Upstream},
        HistoryError, MarketHistory,
    },
    proxy_cache::now_ms,
    recorder::{Job, DAY, HOUR, MINUTE},
};

const EXCHANGE: &str = "binance";
/// Rows of one answer.
const ROWS: i64 = 500;
/// A snapshot is out by this long after its mark.
const PUBLISHED: i64 = 5 * MINUTE;
/// A daily request begins this long before the end of the last one.
const OVERLAP: i64 = 3 * HOUR;
/// Between the two requests for a value that is missing, at least. The daily
/// ones are a few minutes less than a day apart.
const AGAIN: i64 = DAY - HOUR;
/// Until a series that failed is tried again, ms.
const RETRY: i64 = HOUR;
/// So many failures in a row are the exchange's: everything waits.
const FAILURES: u32 = 5;
const PAUSE: Duration = Duration::from_secs(600);
/// New markets are looked for this often while nothing is due, ms.
const LOOK: i64 = 10 * MINUTE;

/// The running job. [`Ratios::stop`] it before the recorder.
pub struct Ratios {
    task: Option<JoinHandle<()>>,
}

impl Ratios {
    /// Starts nothing unless this process has to do [`Job::Ratios`]. Works only
    /// while `past` says that Binance's past is fetched
    /// ([`crate::recorder::past::Past::idle`]): both have the same limit, and
    /// open interest goes first.
    pub fn start(history: &MarketHistory, past: Option<watch::Receiver<bool>>) -> Self {
        let inner = &history.inner;
        let runs = inner.recorder.runs(Job::Ratios) && !(inner.is_off)(EXCHANGE);
        let task = runs.then(|| tokio::spawn(run(history.clone(), past)));
        Self { task }
    }

    pub async fn stop(self) {
        if let Some(task) = self.task {
            task.abort();
            let _ = task.await;
        }
    }
}

/// How far one figure of one market is.
#[derive(Debug, Clone, Default)]
pub(super) struct Series {
    pub market_id: String,
    /// `None` before the first answer.
    pub progress: Option<Progress>,
    pub not_before: i64,
}

impl Series {
    fn due(&self) -> i64 {
        self.progress
            .map_or(0, |progress| progress.until + DAY)
            .max(self.not_before)
    }
}

type Key = (u32, Kind);

/// The series to ask for now, or when there will be one.
pub(super) fn next(series: &BTreeMap<Key, Series>, now: i64) -> Result<Key, i64> {
    let due = series.iter().filter(|(_, series)| series.due() <= now);
    let oldest =
        due.min_by_key(|(key, series)| (series.progress.map(|progress| progress.until), **key));
    oldest.map(|(key, _)| *key).ok_or_else(|| {
        let dues = series.values().map(Series::due);
        dues.min().unwrap_or(i64::MAX)
    })
}

/// The buckets to look through for values that are missing and can be asked for
/// once more, if it is time for that.
pub(super) fn unchecked(known: Progress, now: i64) -> Option<(i64, i64)> {
    let from = known.checked.max(floor(now - BINANCE_KEEPS, STEP));
    (now - known.asked >= AGAIN && from < known.until).then_some((from, known.until))
}

/// The buckets to ask for, and how far the series is with their answer: first
/// again from the `hole` in what is [`unchecked`], then from the first one on
/// that nobody asked for and Binance still has. Empty if there are none.
pub(super) fn plan(
    known: Option<Progress>,
    hole: Option<i64>,
    listed_at: Option<i64>,
    now: i64,
) -> (Window, Progress) {
    let window = |from, until| Window {
        from,
        until,
        step: STEP,
        now,
    };
    if let (Some(known), Some(hole)) = (known, hole) {
        let checked = known.until.min(hole + ROWS * STEP);
        return (window(hole, checked), Progress { checked, ..known });
    }
    let oldest = floor(listed_at.unwrap_or(0).max(now - BINANCE_KEEPS), STEP);
    let from = known.map_or(oldest, |known| known.until.max(oldest));
    let until = floor(now - PUBLISHED, STEP)
        .min(from + ROWS * STEP)
        .max(from);
    let progress = Progress {
        until,
        asked: now,
        checked: match known {
            None => from,
            Some(known) if now - known.asked >= AGAIN => known.until,
            Some(known) => known.checked,
        },
    };
    // Only as far as the answer has room.
    let overlap = (from - OVERLAP).max(until - ROWS * STEP).max(oldest);
    (window(overlap.min(from), until), progress)
}

async fn run(history: MarketHistory, mut past: Option<watch::Receiver<bool>>) {
    loop {
        if let Err(error) = work(&history, &mut past).await {
            tracing::error!(%error, "long/short ratios are not kept");
        }
        tokio::time::sleep(PAUSE).await;
    }
}

/// Ends only when the database fails.
async fn work(
    history: &MarketHistory,
    past: &mut Option<watch::Receiver<bool>>,
) -> Result<(), HistoryError> {
    let recorder = &history.inner.recorder;
    let upstream = history.inner.upstream.at(Pace::Background);
    let store = recorder.store(true)?;
    kept::create(&store).await?;
    let filled = store.read(kept::filled).await?;
    let mut series: BTreeMap<Key, Series> = BTreeMap::new();
    let mut in_a_row = 0;
    loop {
        if let Some(past) = past {
            // An error is the end of the other job.
            let _ = past.wait_for(|is_idle| *is_idle).await;
        }
        for market in recorder.markets() {
            if market.identity.exchange != EXCHANGE {
                continue;
            }
            for kind in Kind::ALL {
                series.entry((market.id, kind)).or_insert_with(|| {
                    let known = filled
                        .iter()
                        .find(|(id, of, _)| (*id, *of) == (market.id, kind as u8));
                    Series {
                        market_id: market.identity.market_id.clone(),
                        progress: known.map(|(_, _, progress)| *progress),
                        not_before: 0,
                    }
                });
            }
        }
        let now = now_ms() as i64;
        let key = match next(&series, now) {
            Ok(key) => key,
            Err(at) => {
                let wait = (at - now).clamp(1, LOOK);
                tokio::time::sleep(Duration::from_millis(wait as u64)).await;
                continue;
            }
        };
        let one = series.get_mut(&key).expect("it was just found");
        let (market, kind) = key;
        let hole = match one.progress.and_then(|known| unchecked(known, now)) {
            Some((from, until)) => {
                let hole = store.read(move |db| kept::hole(db, market, kind, from, until));
                hole.await?
            }
            None => None,
        };
        match page(history, &upstream, kind, one, hole).await {
            Ok((shares, progress)) => {
                in_a_row = 0;
                store
                    .write(move |db| kept::write(db, market, kind, &shares, progress, now))
                    .await?;
                one.progress = Some(progress);
            }
            // The budget holds back the next request for as long as it has to.
            Err(HistoryError::RateLimited { .. }) => {}
            // Delisted, and no longer in the catalog.
            Err(HistoryError::BadSymbol(_)) => one.not_before = now + DAY,
            Err(error) => {
                tracing::warn!(market = one.market_id, %error, "a long/short ratio has to wait");
                one.not_before = now + RETRY;
                in_a_row += 1;
                if in_a_row >= FAILURES {
                    in_a_row = 0;
                    tokio::time::sleep(PAUSE).await;
                }
            }
        }
    }
}

/// The next values of a series, and how far it is with them.
async fn page(
    history: &MarketHistory,
    upstream: &Upstream,
    kind: Kind,
    series: &Series,
    hole: Option<i64>,
) -> Result<(Vec<Share>, Progress), HistoryError> {
    let market = history.market(EXCHANGE, &series.market_id).await?;
    let (window, progress) = plan(series.progress, hole, market.listed_at, now_ms() as i64);
    if window.from == window.until {
        return Ok((Vec::new(), progress));
    }
    let feed = feed(kind.metric(), &market, STEP)
        .ok_or_else(|| HistoryError::Internal("Binance has no ratios".into()))?;
    let rows = (feed.fetch)(upstream, &market, window).await?;
    let shares = rows
        .iter()
        .filter(|row| (window.from..window.until).contains(&row.time))
        .filter_map(|row| Some((row.time, row.values[0]?)))
        .collect();
    Ok((shares, progress))
}
