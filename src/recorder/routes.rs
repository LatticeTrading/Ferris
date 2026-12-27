//! `GET /v1/recorder` and `GET /v1/recorder/markets`, answered from what the
//! last round left in memory.

use std::{collections::BTreeSet, sync::Arc};

use axum::{
    extract::{rejection::QueryRejection, Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{ser::SerializeSeq, Deserialize, Serialize, Serializer};
use serde_json::json;

use super::{
    block::six_digits,
    figures::{MarketFigures, WINDOWS},
    Recorder, StoreError, MINUTE,
};
use crate::proxy_cache::{self, now_ms};

const SOURCE: &str = "ferris";
const STALE_AFTER: i64 = 3 * MINUTE;
/// Both are worked out once a minute.
const CLIENT_CACHE_CONTROL: &str = "public, max-age=30";

const COLUMNS: [&str; 21] = [
    "exchange",
    "marketId",
    "symbol",
    "coin",
    "coinUnits",
    "oiCoins",
    "oiUsd",
    "priceUsd",
    "volume24hUsd",
    "fundingApr",
    "oi1h",
    "oi4h",
    "oi24h",
    "oi7d",
    "price1h",
    "price4h",
    "price24h",
    "price7d",
    "bids1pctUsd",
    "asks1pctUsd",
    "depthComplete",
];

#[derive(Debug, thiserror::Error)]
pub(crate) enum RouteError {
    #[error("{0}")]
    Validation(String),
    #[error("Exchange '{0}' is not supported")]
    InvalidExchange(String),
    #[error("{0}")]
    BadSymbol(String),
    /// Neither the exchange nor the recorder will ever have it.
    #[error("{0}")]
    Unsupported(String),
    #[error("{0} is switched off on this server")]
    SourceOff(String),
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl IntoResponse for RouteError {
    fn into_response(self) -> Response {
        let (status, code) = match &self {
            Self::Validation(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
            Self::InvalidExchange(_) => (StatusCode::UNPROCESSABLE_ENTITY, "INVALID_EXCHANGE"),
            Self::BadSymbol(_) => (StatusCode::BAD_REQUEST, "BAD_SYMBOL"),
            Self::Unsupported(_) => (StatusCode::NOT_IMPLEMENTED, "UNSUPPORTED_FEATURE"),
            Self::SourceOff(_) => (StatusCode::SERVICE_UNAVAILABLE, "SOURCE_OFF"),
            Self::Store(StoreError::Off | StoreError::Stopped) => {
                (StatusCode::SERVICE_UNAVAILABLE, "RECORDER_OFF")
            }
            Self::Store(_) => (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR"),
        };
        let body = json!({"code": code, "message": self.to_string()});
        (status, Json(body)).into_response()
    }
}

struct Routes {
    recorder: Recorder,
    /// Ids of the exchanges Ferris serves.
    exchanges: BTreeSet<String>,
}

fn is_stale(recorded_at: Option<i64>) -> bool {
    recorded_at.is_none_or(|at| now_ms() as i64 - at >= STALE_AFTER)
}

fn cached(body: impl Serialize, stale: bool) -> Response {
    let mut response = Json(body).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        proxy_cache::cache_control(CLIENT_CACHE_CONTROL, stale),
    );
    response
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NoQuery {}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ExchangeRow<'a> {
    exchange: &'a str,
    markets: usize,
    since: Option<i64>,
    last_at: Option<i64>,
    minutes24h: usize,
    open_interest_since: Option<i64>,
    error: Option<&'a str>,
}

async fn get_recorder(
    State(routes): State<Arc<Routes>>,
    query: Result<Query<NoQuery>, QueryRejection>,
) -> Result<Response, RouteError> {
    let figures = routes.recorder.figures().await?;
    query.map_err(|error| RouteError::Validation(error.body_text()))?;
    let stale = is_stale(figures.recorded_at);
    let exchanges: Vec<_> = figures
        .exchanges
        .iter()
        .map(|state| ExchangeRow {
            exchange: &state.exchange,
            markets: state.markets,
            since: state.since,
            last_at: state.last_at,
            minutes24h: state.minutes_24h,
            open_interest_since: state.open_interest_since,
            error: state.error.as_deref(),
        })
        .collect();
    Ok(cached(
        json!({
            "source": SOURCE,
            "recordedAt": figures.recorded_at,
            "stale": stale,
            "since": figures.since,
            "intervalMs": MINUTE,
            "coins": figures.coins,
            "databaseBytes": figures.database_bytes,
            "lastBackupAt": figures.last_backup_at,
            "exchanges": exchanges,
        }),
        stale,
    ))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct MarketsQuery {
    /// Exchange ids, comma-separated.
    exchange: Option<String>,
    #[serde(default)]
    min_oi_usd: f64,
}

/// A market in the order of [`COLUMNS`].
struct Row<'a>(&'a MarketFigures);

impl Serialize for Row<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let row = self.0;
        let market = &row.market;
        let mut list = serializer.serialize_seq(Some(COLUMNS.len()))?;
        list.serialize_element(&market.identity.exchange)?;
        list.serialize_element(&market.identity.market_id)?;
        list.serialize_element(&market.identity.symbol)?;
        list.serialize_element(&market.coin)?;
        list.serialize_element(&market.coin_units)?;
        let numbers = [
            row.oi_coins,
            row.oi_usd,
            row.price_usd,
            row.volume_24h_usd,
            row.funding,
        ];
        let depth = [row.depth.map(|d| d.bids), row.depth.map(|d| d.asks)];
        for number in numbers
            .into_iter()
            .chain(row.oi_change)
            .chain(row.price_change)
            .chain(depth)
        {
            list.serialize_element(&number.map(six_digits))?;
        }
        list.serialize_element(&row.depth.map(|depth| depth.complete))?;
        list.end()
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MarketsResponse<'a> {
    source: &'static str,
    recorded_at: Option<i64>,
    stale: bool,
    ready_at: serde_json::Map<String, serde_json::Value>,
    columns: [&'static str; 21],
    rows: Vec<Row<'a>>,
}

async fn get_markets(
    State(routes): State<Arc<Routes>>,
    query: Result<Query<MarketsQuery>, QueryRejection>,
) -> Result<Response, RouteError> {
    let figures = routes.recorder.figures().await?;
    let Query(query) = query.map_err(|error| RouteError::Validation(error.body_text()))?;
    if !query.min_oi_usd.is_finite() || query.min_oi_usd < 0.0 {
        return Err(RouteError::Validation(
            "`minOiUsd` must be a number of dollars, 0 or more".into(),
        ));
    }
    let wanted = query
        .exchange
        .map(|exchanges| {
            exchanges
                .split(',')
                .map(|exchange| {
                    let exchange = exchange.trim().to_ascii_lowercase();
                    match routes.exchanges.contains(&exchange) {
                        true => Ok(exchange),
                        false => Err(RouteError::InvalidExchange(exchange)),
                    }
                })
                .collect::<Result<BTreeSet<_>, _>>()
        })
        .transpose()?;
    let rows = figures
        .markets
        .iter()
        .filter(|row| {
            wanted
                .as_ref()
                .is_none_or(|wanted| wanted.contains(&row.market.identity.exchange))
                && (query.min_oi_usd == 0.0 || row.oi_usd.is_some_and(|oi| oi >= query.min_oi_usd))
        })
        .map(Row)
        .collect();
    let stale = is_stale(figures.recorded_at);
    Ok(cached(
        MarketsResponse {
            source: SOURCE,
            recorded_at: figures.recorded_at,
            stale,
            ready_at: WINDOWS
                .iter()
                .map(|(name, length)| {
                    let ready_at = figures.since.map(|since| since + length);
                    (name.to_string(), json!(ready_at))
                })
                .collect(),
            columns: COLUMNS,
            rows,
        },
        stale,
    ))
}

/// `exchanges` are the ids Ferris serves.
pub fn router(recorder: Recorder, exchanges: impl IntoIterator<Item = String>) -> Router {
    Router::new()
        .route("/v1/recorder", get(get_recorder))
        .route("/v1/recorder/markets", get(get_markets))
        .with_state(Arc::new(Routes {
            recorder,
            exchanges: exchanges.into_iter().collect(),
        }))
}
