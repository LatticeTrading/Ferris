//! `GET /v1/us-close`: what an exchange's markets cost when New York's stock
//! exchanges last closed, read from the recorder.
//!
//! The closed days and the days that end at 13:00 are the NYSE's own calendar.
//! A year that is not in the table has no answer: guessing its holidays would
//! give prices of a moment that was no close.

use std::{collections::BTreeMap, sync::Arc};

use axum::{
    extract::{rejection::QueryRejection, Query, State},
    http::{header, HeaderValue},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use chrono::{DateTime, Datelike, Days, NaiveDate, TimeZone, Weekday};
use chrono_tz::America::New_York;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::{
    proxy_cache::now_ms,
    recorder::{read::Span, six_digits, Field, Recorder, RouteError, StoreError, MINUTE},
};

/// A price this far from the close still counts as the price at it.
const REACH: i64 = 10 * MINUTE;
/// Rounds are stored within their minute, and a server that follows another's
/// recorder reads them a minute later.
const SETTLED_AFTER: i64 = REACH + 2 * MINUTE;
const CLIENT_CACHE_CONTROL: &str = "public, max-age=30";

/// Month and day.
type Day = (u32, u32);

struct Year {
    year: i32,
    /// Weekdays without trading.
    closed: &'static [Day],
    /// Days that end at 13:00.
    short: &'static [Day],
}

/// 2027 to 2029 from <https://www.nyse.com/markets/hours-calendars>, read on
/// 2026-12-27; 2026, which that page no longer lists, from the NYSE's release
/// "NYSE Group Announces 2024, 2025 and 2026 Holiday and Early Closings
/// Calendar". Add a year when the page does, before its January.
const YEARS: [Year; 4] = [
    Year {
        year: 2026,
        closed: &[
            (1, 1),
            (1, 19),
            (2, 16),
            (4, 3),
            (5, 25),
            (6, 19),
            (7, 3),
            (9, 7),
            (11, 26),
            (12, 25),
        ],
        short: &[(11, 27), (12, 24)],
    },
    Year {
        year: 2027,
        closed: &[
            (1, 1),
            (1, 18),
            (2, 15),
            (3, 26),
            (5, 31),
            (6, 18),
            (7, 5),
            (9, 6),
            (11, 25),
            (12, 24),
        ],
        short: &[(11, 26)],
    },
    // New Year's Day is a Saturday and is not observed.
    Year {
        year: 2028,
        closed: &[
            (1, 17),
            (2, 21),
            (4, 14),
            (5, 29),
            (6, 19),
            (7, 4),
            (9, 4),
            (11, 23),
            (12, 25),
        ],
        short: &[(7, 3), (11, 24)],
    },
    Year {
        year: 2029,
        closed: &[
            (1, 1),
            (1, 15),
            (2, 19),
            (3, 30),
            (5, 28),
            (6, 19),
            (7, 4),
            (9, 3),
            (11, 22),
            (12, 25),
        ],
        short: &[(7, 3), (11, 23), (12, 24)],
    },
];

/// The year is not in the table.
struct UnknownYear;

/// When `date` closed in New York, ms; `None` on a day without trading.
fn close_on(date: NaiveDate) -> Result<Option<i64>, UnknownYear> {
    let year = YEARS.iter().find(|year| year.year == date.year());
    let year = year.ok_or(UnknownYear)?;
    let day = (date.month(), date.day());
    if matches!(date.weekday(), Weekday::Sat | Weekday::Sun) || year.closed.contains(&day) {
        return Ok(None);
    }
    let hour = if year.short.contains(&day) { 13 } else { 16 };
    let close = date.and_hms_opt(hour, 0, 0).expect("a full hour");
    // Clocks change on Sundays at 2:00, so an afternoon happens once.
    let close = New_York.from_local_datetime(&close).single();
    Ok(close.map(|close| close.timestamp_millis()))
}

fn new_york_date(at: i64) -> Option<NaiveDate> {
    let at = DateTime::from_timestamp_millis(at)?;
    Some(at.with_timezone(&New_York).date_naive())
}

/// The first close that `wanted` takes, going from the day of `now` by `step`.
fn seek(
    now: i64,
    step: fn(NaiveDate) -> Option<NaiveDate>,
    wanted: impl Fn(i64) -> bool,
) -> Option<i64> {
    let mut date = new_york_date(now)?;
    loop {
        if let Some(close) = close_on(date).ok()?.filter(|close| wanted(*close)) {
            return Some(close);
        }
        date = step(date)?;
    }
}

/// The last close until `now`. `None` where the table does not reach.
fn last_close(now: i64) -> Option<i64> {
    seek(
        now,
        |date| date.checked_sub_days(Days::new(1)),
        |close| close <= now,
    )
}

fn next_close(now: i64) -> Option<i64> {
    seek(
        now,
        |date| date.checked_add_days(Days::new(1)),
        |close| close > now,
    )
}

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Closes {
    closed_at: Option<i64>,
    next_close_at: Option<i64>,
    columns: [&'static str; 2],
    /// Market id and mark price.
    prices: Vec<(String, f64)>,
}

/// The mark price of each market of `exchange` nearest to the last close.
async fn read(recorder: &Recorder, exchange: &str, now: i64) -> Result<Closes, StoreError> {
    let mut closes = Closes {
        closed_at: None,
        next_close_at: next_close(now),
        columns: ["marketId", "price"],
        prices: Vec::new(),
    };
    let Some(closed_at) = last_close(now) else {
        return Ok(closes);
    };
    let span = Span {
        from: closed_at - REACH,
        until: closed_at + REACH + MINUTE,
        step: MINUTE,
    };
    let histories = recorder
        .exchange_history(exchange, Field::Mark, span)
        .await?;
    closes.prices = histories
        .into_iter()
        .filter_map(|history| {
            // Of two as near, the first: the one before the close.
            let nearest = history
                .points
                .iter()
                .min_by_key(|point| (point.time - closed_at).abs())?;
            let market_id = history.market.identity.market_id.clone();
            Some((market_id, six_digits(nearest.value)))
        })
        .collect();
    // Without a single price nothing was recorded then.
    closes.closed_at = (!closes.prices.is_empty()).then_some(closed_at);
    Ok(closes)
}

/// How long an answer made at `now` stays true, ms. Until the rounds around
/// the close are all in, a nearer price may come; an empty answer may be from a
/// recorder that is only catching up.
fn valid_until(closes: &Closes, now: i64) -> i64 {
    match (closes.closed_at, closes.next_close_at) {
        (Some(closed_at), Some(next)) if now >= closed_at + SETTLED_AFTER => next,
        (_, next) => (now + MINUTE).min(next.unwrap_or(i64::MAX)),
    }
}

struct Kept {
    closes: Arc<Closes>,
    until: i64,
}

struct Routes {
    recorder: Recorder,
    /// The last answer for each exchange Ferris serves. Whoever finds none
    /// holds the lock while it is read, so the others wait for the same one.
    exchanges: BTreeMap<String, Mutex<Option<Kept>>>,
}

impl Routes {
    async fn closes(&self, exchange: &str, now: i64) -> Result<Arc<Closes>, RouteError> {
        let kept = self.exchanges.get(exchange);
        let kept = kept.ok_or_else(|| RouteError::InvalidExchange(exchange.to_string()))?;
        let mut kept = kept.lock().await;
        if let Some(kept) = kept.as_ref().filter(|kept| now < kept.until) {
            return Ok(kept.closes.clone());
        }
        let closes = Arc::new(read(&self.recorder, exchange, now).await?);
        *kept = Some(Kept {
            closes: closes.clone(),
            until: valid_until(&closes, now),
        });
        Ok(closes)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CloseQuery {
    exchange: String,
}

#[derive(Serialize)]
struct CloseResponse<'a> {
    timestamp: i64,
    exchange: &'a str,
    #[serde(flatten)]
    closes: &'a Closes,
}

async fn get_us_close(
    State(routes): State<Arc<Routes>>,
    query: Result<Query<CloseQuery>, QueryRejection>,
) -> Result<Response, RouteError> {
    if !routes.recorder.is_on() {
        return Err(StoreError::Off.into());
    }
    let Query(query) = query.map_err(|error| RouteError::Validation(error.body_text()))?;
    let exchange = query.exchange.trim().to_ascii_lowercase();
    let now = now_ms() as i64;
    let closes = routes.closes(&exchange, now).await?;
    let body = CloseResponse {
        timestamp: now,
        exchange: &exchange,
        closes: &closes,
    };
    let cache = HeaderValue::from_static(CLIENT_CACHE_CONTROL);
    Ok(([(header::CACHE_CONTROL, cache)], Json(body)).into_response())
}

/// `exchanges` are the ids Ferris serves.
pub fn router(recorder: Recorder, exchanges: impl IntoIterator<Item = String>) -> Router {
    let exchanges = exchanges
        .into_iter()
        .map(|exchange| (exchange, Mutex::default()))
        .collect();
    Router::new()
        .route("/v1/us-close", get(get_us_close))
        .with_state(Arc::new(Routes {
            recorder,
            exchanges,
        }))
}

#[cfg(test)]
mod tests;
