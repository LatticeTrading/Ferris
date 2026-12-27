//! `GET /v1/liquidations`, read from the database for each request.

use std::sync::Arc;

use axum::{
    extract::{rejection::QueryRejection, Query, State},
    routing::get,
    Json, Router,
};
use serde::{Deserialize, Serialize};

use super::{
    binance, bitfinex, bybit, nado,
    store::{self, Covered, Found},
};
use crate::{
    proxy_cache::now_ms,
    recorder::{Job, Recorder, RouteError, DAY, MINUTE},
    sources::is_off,
};

const DEFAULT_LIMIT: usize = 1_000;
const MAX_LIMIT: usize = 5_000;
const REACH: i64 = 7 * DAY;
/// A client's clock, and the way here.
const TOLERANCE: i64 = 5 * MINUTE;

/// What is stored of an exchange.
pub(super) struct Source {
    pub id: &'static str,
    url: &'static str,
    /// All have to be read for the exchange to be.
    sources: &'static [&'static str],
    price_type: Option<&'static str>,
    /// Whether the rows have the exchange's own ids.
    has_ids: bool,
    /// Whether it leaves some out itself.
    pub undercounts: bool,
    /// Read without a break, it is never further behind than this.
    pub stale_after: i64,
}

impl Source {
    /// Those that matter to a market: one of Bybit's is on one socket.
    pub fn sources_of(&self, market_id: Option<&str>) -> Vec<&'static str> {
        let socket = market_id.and_then(bybit::source_of);
        socket.map_or(self.sources.to_vec(), |socket| vec![socket])
    }
}

pub(super) fn source(exchange: &str) -> Option<&'static Source> {
    SOURCES.iter().find(|source| source.id == exchange)
}

static SOURCES: [Source; 4] = [
    Source {
        id: "binance",
        url: "https://www.binance.com",
        sources: &[binance::SOURCE],
        price_type: Some("averageFill"),
        has_ids: false,
        undercounts: true,
        stale_after: 3 * MINUTE,
    },
    Source {
        id: "bybit",
        url: "https://www.bybit.com",
        sources: &bybit::SOURCES,
        price_type: Some("bankruptcy"),
        has_ids: false,
        undercounts: false,
        stale_after: 2 * MINUTE,
    },
    Source {
        id: "bitfinex",
        url: "https://www.bitfinex.com",
        sources: &[bitfinex::SOURCE],
        price_type: Some("averageFill"),
        has_ids: true,
        undercounts: false,
        stale_after: 5 * MINUTE,
    },
    Source {
        id: "nado",
        url: "https://www.nado.xyz",
        sources: &[nado::SOURCE],
        price_type: None,
        has_ids: false,
        undercounts: false,
        stale_after: 15 * MINUTE,
    },
];

struct Routes {
    recorder: Recorder,
    /// Ids of the exchanges Ferris serves.
    exchanges: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LiquidationsQuery {
    exchange: String,
    market_id: Option<String>,
    since: Option<i64>,
    until: Option<i64>,
    limit: Option<usize>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Response {
    source: &'static str,
    source_url: &'static str,
    fetched_at: Option<i64>,
    stale: bool,
    recorded_since: Option<i64>,
    partial: bool,
    more: bool,
    rows: Vec<Row>,
}

/// A row of the `liquidations` channel without `info` and `datetime`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Row {
    exchange: &'static str,
    market_id: Option<String>,
    exchange_market_id: String,
    symbol: Option<String>,
    kind: &'static str,
    side: Option<&'static str>,
    position_side: Option<&'static str>,
    price: Option<f64>,
    price_type: Option<&'static str>,
    amount: Option<f64>,
    amount_unit: String,
    amount_currency: Option<String>,
    notional: Option<f64>,
    notional_currency: Option<String>,
    timestamp: i64,
    id: Option<String>,
}

impl Row {
    fn new(source: &Source, row: Found) -> Self {
        let names = &row.names;
        let sides = match row.side {
            Some(1) => Some(("buy", "short")),
            Some(-1) => Some(("sell", "long")),
            _ => None,
        };
        Self {
            exchange: source.id,
            market_id: names.market_id.clone(),
            exchange_market_id: names.native_id.clone(),
            symbol: names.symbol.clone(),
            kind: "liquidation",
            side: sides.map(|(side, _)| side),
            position_side: sides.map(|(_, position)| position),
            price: row.price,
            price_type: source.price_type,
            amount: row.amount,
            amount_unit: names.amount_unit.clone().unwrap_or("unknown".into()),
            amount_currency: names.amount_currency.clone(),
            notional: row.notional,
            notional_currency: names
                .notional_currency
                .clone()
                .filter(|_| row.notional.is_some()),
            timestamp: row.time,
            id: source.has_ids.then(|| row.key.to_string()),
        }
    }
}

/// Whether something from `since` to `until` is missing, of the time in which
/// there was a recorder.
fn has_gap(covered: &[Covered], since: i64, until: i64) -> bool {
    let Some((first, last)) = covered.first().zip(covered.last()) else {
        return false;
    };
    let (since, until) = (since.max(first.since), until.min(last.until));
    let whole = covered
        .iter()
        .any(|span| span.since <= since && span.until >= until);
    since < until && !whole
}

async fn get_liquidations(
    State(routes): State<Arc<Routes>>,
    query: Result<Query<LiquidationsQuery>, QueryRejection>,
) -> Result<Json<Response>, RouteError> {
    let Query(query) = query.map_err(|error| RouteError::Validation(error.body_text()))?;
    let exchange = query.exchange.trim().to_ascii_lowercase();
    if !routes.exchanges.contains(&exchange) {
        return Err(RouteError::InvalidExchange(exchange));
    }
    let source = source(&exchange).ok_or_else(|| {
        RouteError::Unsupported(format!("the liquidations of {exchange} are not recorded"))
    })?;
    if is_off(source.id) {
        return Err(RouteError::SourceOff(exchange));
    }
    if let Some(market_id) = &query.market_id {
        let id: Option<Vec<Option<String>>> = serde_json::from_str(market_id).ok();
        let of = id.as_ref().and_then(|id| id.first()?.as_deref());
        if of != Some(source.id) {
            return Err(RouteError::BadSymbol(format!(
                "`marketId` must be one that fetchMarkets gives for {exchange}"
            )));
        }
    }
    let now = now_ms() as i64;
    let since = query.since.unwrap_or(now - DAY);
    let until = query.until.unwrap_or(now + 1);
    if since < now - REACH - TOLERANCE {
        return Err(RouteError::Validation(
            "`since` must be a time in milliseconds, at most 7 days ago".into(),
        ));
    }
    if until <= since {
        return Err(RouteError::Validation(
            "`until` must be a time in milliseconds after `since`".into(),
        ));
    }
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(RouteError::Validation(format!(
            "`limit` must be 1 to {MAX_LIMIT}"
        )));
    }
    let sources = source.sources_of(query.market_id.as_deref());
    let wanted = store::Query {
        exchange,
        market_id: query.market_id,
        since,
        until: until.min(now + TOLERANCE),
        limit,
    };
    let recorder = &routes.recorder;
    let store = recorder.store(recorder.runs(Job::Liquidations))?;
    let (covered, (rows, more)) = store
        .read(move |db| {
            // Read as of one moment.
            let db = db.unchecked_transaction()?;
            let covered = store::covered(&db, &sources)?;
            Ok((covered, store::newest(&db, &wanted)?))
        })
        .await?;
    let fetched_at = covered.last().map(|span| span.until);
    Ok(Json(Response {
        source: source.id,
        source_url: source.url,
        fetched_at,
        stale: fetched_at.is_none_or(|at| now - at >= source.stale_after),
        recorded_since: covered.first().map(|span| span.since),
        partial: source.undercounts || has_gap(&covered, since, until),
        more,
        rows: rows.into_iter().map(|row| Row::new(source, row)).collect(),
    }))
}

/// `exchanges` are the ids Ferris serves.
pub fn router(recorder: Recorder, exchanges: impl IntoIterator<Item = String>) -> Router {
    Router::new()
        .route("/v1/liquidations", get(get_liquidations))
        .with_state(Arc::new(Routes {
            recorder,
            exchanges: exchanges.into_iter().collect(),
        }))
}
