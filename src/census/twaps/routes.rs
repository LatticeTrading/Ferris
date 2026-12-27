//! `GET /v1/hyperliquid/twaps`, answered from memory.

use axum::{
    extract::{rejection::QueryRejection, Query, State},
    http::header,
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{Deserialize, Serialize};

use super::{
    book::{Saved, Twap},
    Twaps, PART,
};
use crate::{
    census::{
        now,
        routes::{limit_of, valid, RouteError},
        trades::{Address, Side},
    },
    hyperliquid::info::{SITE_URL, SOURCE},
    proxy_cache,
    recorder::MINUTE,
    sources,
};

const LIMIT: usize = 200;
const MAX_LIMIT: usize = 500;
/// The followed process writes its file every five minutes.
const STALE_AFTER: i64 = 11 * MINUTE;
const CLIENT_CACHE_CONTROL: &str = "public, max-age=10";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TwapsQuery {
    min_notional: Option<f64>,
    limit: Option<usize>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Row {
    id: u64,
    address: Address,
    coin: String,
    side: Side,
    size: f64,
    filled_size: Option<f64>,
    average_price: Option<f64>,
    notional: Option<f64>,
    reduce_only: bool,
    randomize: bool,
    started_at: i64,
    ends_at: i64,
    last_slice_at: Option<i64>,
}

impl From<Twap> for Row {
    fn from(twap: Twap) -> Self {
        let notional = twap.notional();
        let filled = twap.filled().map(|it| (it.size, it.notional));
        let order = twap.order;
        Self {
            id: order.id,
            address: twap.wallet,
            coin: order.coin,
            side: order.side,
            size: order.size,
            average_price: filled
                .filter(|(size, _)| *size > 0.0)
                .map(|(size, notional)| notional / size),
            // Sums of thousands of slices end in a 0000000001.
            filled_size: filled.map(|(size, _)| (size * 1e8).round() / 1e8),
            notional,
            reduce_only: order.reduce_only,
            randomize: order.randomize,
            started_at: order.started_at,
            ends_at: order.ends_at,
            last_slice_at: twap.last_slice_at,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TwapsResponse {
    source: &'static str,
    source_url: &'static str,
    fetched_at: i64,
    stale: bool,
    watching_since: Option<i64>,
    twaps: Vec<Row>,
}

impl Twaps {
    fn read(&self) -> Result<Saved, RouteError> {
        if sources::is_off(SOURCE) {
            return Err(RouteError::SourceOff(SOURCE.into()));
        }
        if let Some(book) = &self.book {
            return Ok(book.lock().saved(now()));
        }
        // Of the process that watches, by its file.
        let part = self
            .census
            .inner
            .serve(|state| Ok(state.parts.get(PART).cloned()))?;
        let part = part.and_then(|part| serde_json::from_value(part).ok());
        part.ok_or(RouteError::Off(
            "The census this server follows watches no TWAPs",
        ))
    }
}

async fn get_twaps(
    State(twaps): State<Twaps>,
    query: Result<Query<TwapsQuery>, QueryRejection>,
) -> Result<Response, RouteError> {
    let saved = twaps.read()?;
    let Query(query) = valid(query)?;
    let limit = limit_of(query.limit, LIMIT, MAX_LIMIT)?;
    let least = query.min_notional.unwrap_or(0.0);
    if !(least.is_finite() && least >= 0.0) {
        let message = "`minNotional` must be a number of dollars, 0 or more";
        return Err(RouteError::Validation(message.into()));
    }
    let now = now();
    let mut running = saved.twaps;
    running.retain(|twap| {
        now < twap.order.ends_at + super::book::OVERTIME
            && (least == 0.0 || twap.notional().is_some_and(|it| it >= least))
    });
    running.sort_by(|a, b| b.left().total_cmp(&a.left()));
    let stale = !saved.is_watching || now - saved.at > STALE_AFTER;
    let body = TwapsResponse {
        source: SOURCE,
        source_url: SITE_URL,
        fetched_at: saved.at,
        stale,
        watching_since: saved.watching_since,
        twaps: running.into_iter().take(limit).map(Row::from).collect(),
    };
    let cache = proxy_cache::cache_control(CLIENT_CACHE_CONTROL, stale);
    Ok(([(header::CACHE_CONTROL, cache)], Json(body)).into_response())
}

/// Routes carry their own state, so they merge into the main router as is.
pub fn router(twaps: Twaps) -> Router {
    Router::new()
        .route("/v1/hyperliquid/twaps", get(get_twaps))
        .with_state(twaps)
}
