//! `GET /v1/funding-summary/{exchange}` and `GET /v1/funding-grid/{exchange}`.

use std::{collections::HashMap, sync::Arc, time::Duration};

use axum::{
    body::Bytes,
    extract::{rejection::QueryRejection, Path, Query, State},
    http::{header, HeaderValue},
    response::{IntoResponse, Response},
};
use rusqlite::Connection;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::{sync::Mutex, time::Instant};

use super::{
    figures::{means, summary, Settled},
    job::OWN,
    KEPT,
};
use crate::{
    market_history::{funding::CALENDAR, join::floor, offer::about, HistoryError, MarketHistory},
    models::UnifiedMarketType,
    proxy_cache::{self, now_ms},
    recorder::{six_digits, Job, DAY, HOUR},
};

const TTL: Duration = Duration::from_secs(300);
const CLIENT_CACHE_CONTROL: &str = "public, max-age=300";
const COLUMNS: [&str; 9] = [
    "marketId",
    "firstTime",
    "lastTime",
    "lastRatePercent",
    "intervalMs",
    "paid7dPercent",
    "paid30dPercent",
    "paid90dPercent",
    "percentile90d",
];
const DEFAULT_COUNT: usize = 30;
const MAX_COUNT: usize = 90;

/// What was asked for: the summary, or a grid by width and number of buckets.
type Key = Option<(i64, usize)>;

#[derive(Clone)]
struct Answer {
    body: Bytes,
    stale: bool,
    at: Instant,
}

/// One exchange's answers. Whoever finds none holds the lock while it is made,
/// so the others wait for the same one.
#[derive(Default)]
pub(in crate::market_history) struct Kept(Mutex<HashMap<Key, Answer>>);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::market_history) struct NoQuery {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::market_history) struct GridQuery {
    bucket: Option<String>,
    count: Option<usize>,
}

pub(in crate::market_history) async fn get_summary(
    State(history): State<MarketHistory>,
    Path(exchange): Path<String>,
    query: Result<Query<NoQuery>, QueryRejection>,
) -> Result<Response, HistoryError> {
    query.map_err(|error| HistoryError::Validation(error.body_text()))?;
    history.settled(&exchange, None).await
}

pub(in crate::market_history) async fn get_grid(
    State(history): State<MarketHistory>,
    Path(exchange): Path<String>,
    query: Result<Query<GridQuery>, QueryRejection>,
) -> Result<Response, HistoryError> {
    let Query(query) = query.map_err(|error| HistoryError::Validation(error.body_text()))?;
    let width = match query.bucket.as_deref() {
        None | Some("1d") => DAY,
        Some("8h") => 8 * HOUR,
        Some(_) => {
            return Err(HistoryError::Validation("`bucket` must be 1d or 8h".into()));
        }
    };
    let count = query.count.unwrap_or(DEFAULT_COUNT);
    if !(1..=MAX_COUNT).contains(&count) {
        return Err(HistoryError::Validation(format!(
            "`count` must be 1 to {MAX_COUNT}"
        )));
    }
    history.settled(&exchange, Some((width, count))).await
}

/// Calls `each` with the settlements of every market since a time, in the
/// order of `ids`.
fn of_each<T>(
    db: &Connection,
    ids: &[u32],
    since: i64,
    mut each: impl FnMut(&[Settled]) -> T,
) -> rusqlite::Result<Vec<T>> {
    let mut query = db.prepare_cached(
        "SELECT time, rate, interval, sampled FROM funding_settled
         WHERE market = ?1 AND time >= ?2 ORDER BY time",
    )?;
    let mut settled = Vec::new();
    ids.iter()
        .map(|id| {
            settled.clear();
            let mut rows = query.query((id, since))?;
            while let Some(row) = rows.next()? {
                settled.push(Settled {
                    time: row.get(0)?,
                    rate: row.get(1)?,
                    interval: row.get(2)?,
                    is_sampled: row.get(3)?,
                });
            }
            Ok(each(&settled))
        })
        .collect()
}

/// How far the job got: whether every market has its 90 days, when an exchange
/// was last asked, and the oldest settlement there is.
#[derive(Default)]
struct Progress {
    filled: usize,
    asked_at: Option<i64>,
    since: Option<i64>,
}

fn progress(db: &Connection, exchange: &str, ids: &[u32]) -> rusqlite::Result<Progress> {
    let mut progress = Progress::default();
    let mut fill = db.prepare_cached("SELECT until, done FROM funding_fill WHERE market = ?1")?;
    let mut first = db.prepare_cached("SELECT MIN(time) FROM funding_settled WHERE market = ?1")?;
    for id in ids {
        let mut rows = fill.query([id])?;
        if let Some(row) = rows.next()? {
            progress.asked_at = progress.asked_at.max(row.get(0)?);
            progress.filled += usize::from(row.get::<_, bool>(1)?);
        }
        let first: Option<i64> = first.query_row([id], |row| row.get(0))?;
        progress.since = match (progress.since, first) {
            (Some(since), Some(first)) => Some(since.min(first)),
            (since, first) => since.or(first),
        };
    }
    let mut sampled = db.prepare_cached("SELECT until FROM funding_sampled WHERE exchange = ?1")?;
    let mut rows = sampled.query([exchange])?;
    if let Some(row) = rows.next()? {
        progress.asked_at = progress.asked_at.max(row.get(0)?);
    }
    Ok(progress)
}

impl MarketHistory {
    async fn settled(&self, exchange: &str, key: Key) -> Result<Response, HistoryError> {
        let exchange = exchange.trim().to_ascii_lowercase();
        let kept = self.inner.settled.get(&exchange);
        let kept = kept.ok_or_else(|| HistoryError::InvalidExchange(exchange.clone()))?;
        if (self.inner.is_off)(&exchange) {
            return Err(HistoryError::SourceOff(about(&exchange).0));
        }
        if !self.inner.recorder.is_on() {
            return Err(HistoryError::RecorderOff);
        }
        let mut answers = kept.0.lock().await;
        answers.retain(|_, answer| answer.at.elapsed() < TTL);
        let answer = match answers.get(&key) {
            Some(answer) => answer.clone(),
            None => {
                let answer = self.work_out(&exchange, key, now_ms() as i64).await?;
                answers.insert(key, answer.clone());
                answer
            }
        };
        drop(answers);
        let mut response = answer.body.into_response();
        let headers = response.headers_mut();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        headers.insert(
            header::CACHE_CONTROL,
            proxy_cache::cache_control(CLIENT_CACHE_CONTROL, answer.stale),
        );
        Ok(response)
    }

    async fn work_out(&self, exchange: &str, key: Key, now: i64) -> Result<Answer, HistoryError> {
        let recorder = &self.inner.recorder;
        let mut markets = recorder.markets_since(exchange, now - DAY);
        markets.retain(|market| market.identity.market_type == UnifiedMarketType::Perp);
        markets.sort_by(|a, b| a.identity.market_id.cmp(&b.identity.market_id));
        let markets = Arc::new(markets);
        let ids: Vec<u32> = markets.iter().map(|market| market.id).collect();
        let store = recorder.store(recorder.runs(Job::Funding))?;

        let (of, listed) = (exchange.to_string(), ids.clone());
        // Apart from the figures: a table nobody made yet answers nothing.
        let progress = store.read(move |db| {
            progress(db, &of, &listed)
                .map(|progress| (progress.filled, progress.asked_at, progress.since))
        });
        let (filled, asked_at, since) = progress.await?;
        let has_own = OWN.contains(&exchange);
        let mut body = json!({
            "source": exchange,
            "sourceUrl": about(exchange).1,
            "fetchedAt": asked_at,
            "by": if has_own { "venue" } else { "recorder" },
            "complete": asked_at.is_some() && (!has_own || filled == ids.len()),
            "since": since,
            // Their rows are all `null`.
            "note": (exchange == "variational").then_some(CALENDAR),
        });

        let shared = markets.clone();
        let stale = match key {
            None => {
                let rows: Vec<_> = store
                    .read(move |db| of_each(db, &ids, now - KEPT - 2 * DAY, |s| summary(s, now)))
                    .await?;
                let known = rows.iter().flatten();
                let stale = known.clone().all(|summary| summary.is_late);
                let mut rows = rows.into_iter();
                let rows: Vec<Value> = shared
                    .iter()
                    .map(|market| {
                        let id = &market.identity.market_id;
                        match rows.next().flatten() {
                            Some(s) => json!([
                                id,
                                s.first,
                                s.last,
                                s.last_rate,
                                s.interval,
                                s.paid[0],
                                s.paid[1],
                                s.paid[2],
                                s.percentile
                            ]),
                            None => json!([id, null, null, null, null, null, null, null, null]),
                        }
                    })
                    .collect();
                body["columns"] = json!(COLUMNS);
                body["rows"] = rows.into();
                stale
            }
            Some((width, count)) => {
                let first = floor(now, width) - (count as i64 - 1) * width;
                let rows: Vec<_> = store
                    .read(move |db| {
                        of_each(db, &ids, first - 2 * DAY, |settled| {
                            let is_late = summary(settled, now).is_none_or(|s| s.is_late);
                            (means(settled, first, width, count), is_late)
                        })
                    })
                    .await?;
                let stale = rows.iter().all(|(_, is_late)| *is_late);
                let mut rows = rows.into_iter();
                let markets: Vec<Value> = shared
                    .iter()
                    .map(|market| {
                        let (means, _) = rows.next().unwrap_or((vec![None; count], true));
                        json!({
                            "marketId": market.identity.market_id,
                            "annualizedPercent":
                                means.iter().map(|m| m.map(six_digits)).collect::<Vec<_>>(),
                        })
                    })
                    .collect();
                body["bucket"] = json!(if width == DAY { "1d" } else { "8h" });
                let times = (0..count as i64).map(|place| first + place * width);
                body["times"] = times.collect::<Vec<_>>().into();
                body["markets"] = markets.into();
                stale
            }
        };
        body["stale"] = stale.into();
        Ok(Answer {
            body: serde_json::to_vec(&body)
                .map_err(|error| HistoryError::Internal(error.to_string()))?
                .into(),
            stale,
            at: Instant::now(),
        })
    }
}
