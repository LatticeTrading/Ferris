//! `GET /v1/recorder`, `GET /v1/recorder/markets`, `GET /v1/recorder/unusual`,
//! `GET /v1/market-totals` and `GET /v1/exchanges`, answered from what the last
//! round left in memory. The other route of the recorder is in
//! [`super::oi_profile`].

use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
};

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
    compared::MAJORS,
    figures::{MarketFigures, WINDOWS},
    oi_profile::{get_profile, Profiles},
    read::Total,
    unusual::{LISTED_FROM, NEEDED_HOURS},
    Funding, Group, Recorder, StoreError, MINUTE,
};
use crate::{
    errors::ApiError,
    exchanges::traits::ExchangeError,
    models::UnifiedMarketType,
    proxy_cache::{self, now_ms},
};

pub(super) const SOURCE: &str = "ferris";
const STALE_AFTER: i64 = 3 * MINUTE;
/// All are worked out once a minute.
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
    #[error("{0} was never recorded")]
    NotRecorded(String),
    #[error("{0} is switched off on this server")]
    SourceOff(String),
    #[error(transparent)]
    Exchange(#[from] ExchangeError),
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl IntoResponse for RouteError {
    fn into_response(self) -> Response {
        let (status, code) = match &self {
            Self::Exchange(error) => return ApiError::Exchange(error.clone()).into_response(),
            Self::Validation(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
            Self::InvalidExchange(_) => (StatusCode::UNPROCESSABLE_ENTITY, "INVALID_EXCHANGE"),
            Self::BadSymbol(_) => (StatusCode::BAD_REQUEST, "BAD_SYMBOL"),
            Self::Unsupported(_) => (StatusCode::NOT_IMPLEMENTED, "UNSUPPORTED_FEATURE"),
            Self::NotRecorded(_) => (StatusCode::NOT_FOUND, "NOT_RECORDED"),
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

pub(super) struct Routes {
    pub(super) recorder: Recorder,
    pub(super) profiles: Profiles,
    /// Ids of the exchanges Ferris serves.
    exchanges: BTreeSet<String>,
}

pub(super) fn is_stale(recorded_at: Option<i64>, now: i64) -> bool {
    recorded_at.is_none_or(|at| now - at >= STALE_AFTER)
}

pub(super) fn cached(body: impl Serialize, stale: bool) -> Response {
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
    let stale = is_stale(figures.recorded_at, now_ms() as i64);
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
    let stale = is_stale(figures.recorded_at, now_ms() as i64);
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

const UNUSUAL_LIMIT: usize = 200;
const MAX_UNUSUAL_LIMIT: usize = 500;
const MAX_TIMES: f64 = 100.0;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UnusualQuery {
    min_times: Option<f64>,
    limit: Option<usize>,
}

async fn get_unusual(
    State(routes): State<Arc<Routes>>,
    query: Result<Query<UnusualQuery>, QueryRejection>,
) -> Result<Response, RouteError> {
    let figures = routes.recorder.figures().await?;
    let Query(query) = query.map_err(|error| RouteError::Validation(error.body_text()))?;
    let min_times = query.min_times.unwrap_or(LISTED_FROM);
    if !(LISTED_FROM..=MAX_TIMES).contains(&min_times) {
        return Err(RouteError::Validation(format!(
            "`minTimes` must be {LISTED_FROM} to {MAX_TIMES}"
        )));
    }
    let limit = query.limit.unwrap_or(UNUSUAL_LIMIT);
    if !(1..=MAX_UNUSUAL_LIMIT).contains(&limit) {
        return Err(RouteError::Validation(format!(
            "`limit` must be 1 to {MAX_UNUSUAL_LIMIT}"
        )));
    }
    let unusual = &figures.unusual;
    let rows: Vec<_> = unusual
        .rows
        .iter()
        .take_while(|row| row.times >= min_times)
        .take(limit)
        .map(|row| {
            let identity = &row.market.identity;
            json!({
                "exchange": identity.exchange,
                "marketId": identity.market_id,
                "symbol": identity.symbol,
                "coin": row.market.coin,
                "measure": row.measure,
                "value": six_digits(row.value),
                "usual": six_digits(row.usual),
                "usualLarge": six_digits(row.usual_large),
                "times": six_digits(row.times),
                "since": row.since,
                "oiUsd": six_digits(row.oi_usd),
            })
        })
        .collect();
    let stale = is_stale(figures.recorded_at, now_ms() as i64);
    Ok(cached(
        json!({
            "source": SOURCE,
            "recordedAt": figures.recorded_at,
            "stale": stale,
            "historyDays": unusual.history_days,
            "neededDays": NEEDED_HOURS / 24,
            "learning": unusual.learning,
            "rows": rows,
        }),
        stale,
    ))
}

const TOTALS_LIMIT: usize = 500;
const MAX_TOTALS_LIMIT: usize = 2_000;
const MAX_MARKET_IDS: usize = 100;

#[derive(Deserialize, Default, Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
enum By {
    #[default]
    Exchange,
    Coin,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TotalsQuery {
    #[serde(default)]
    by: By,
    limit: Option<usize>,
    /// A JSON array, because the ids contain commas.
    market_ids: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Rate<'a> {
    exchange: &'a str,
    apr: f64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Largest<'a> {
    exchange: &'a str,
    market_id: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TotalsRow<'a> {
    key: &'a str,
    oi_usd: Option<f64>,
    oi_share: Option<f64>,
    oi24h: Option<f64>,
    volume24h_usd: Option<f64>,
    volume_share: Option<f64>,
    funding_apr: Option<f64>,
    funding_low: Option<Rate<'a>>,
    funding_high: Option<Rate<'a>>,
    markets: u32,
    exchanges: usize,
    /// Those of the query that are this coin.
    market_ids: Vec<&'a str>,
    /// Exchange, weight in percent, percent a year.
    members: Vec<(&'a str, f64, f64)>,
    largest: Option<Largest<'a>>,
}

impl<'a> TotalsRow<'a> {
    fn new(group: &'a Group, all: &Total, market_ids: Vec<&'a str>) -> Self {
        let share = |part: Option<f64>, all: Option<f64>| {
            let share = part? / all? * 100.0;
            share.is_finite().then(|| six_digits(share))
        };
        let rate = |member: &'a Funding| Rate {
            exchange: &member.exchange,
            apr: six_digits(member.apr),
        };
        let rates = || group.funding.iter();
        let by_apr = |a: &&Funding, b: &&Funding| a.apr.total_cmp(&b.apr);
        Self {
            key: &group.key,
            oi_usd: group.total.oi_usd.map(six_digits),
            oi_share: share(group.total.oi_usd, all.oi_usd),
            oi24h: group.oi_change_24h.map(six_digits),
            volume24h_usd: group.total.volume_usd.map(six_digits),
            volume_share: share(group.total.volume_usd, all.volume_usd),
            funding_apr: group.total.funding.map(six_digits),
            funding_low: rates().min_by(by_apr).map(rate),
            funding_high: rates().max_by(by_apr).map(rate),
            markets: group.total.markets,
            exchanges: group.exchanges,
            market_ids,
            members: rates()
                .map(|member| {
                    let weight = six_digits(member.weight);
                    (member.exchange.as_str(), weight, six_digits(member.apr))
                })
                .collect(),
            largest: group.largest.as_ref().map(|market| Largest {
                exchange: &market.identity.exchange,
                market_id: &market.identity.market_id,
            }),
        }
    }
}

async fn get_totals(
    State(routes): State<Arc<Routes>>,
    query: Result<Query<TotalsQuery>, QueryRejection>,
) -> Result<Response, RouteError> {
    let figures = routes.recorder.figures().await?;
    let Query(query) = query.map_err(|error| RouteError::Validation(error.body_text()))?;
    let limit = query.limit.unwrap_or(TOTALS_LIMIT);
    if !(1..=MAX_TOTALS_LIMIT).contains(&limit) {
        return Err(RouteError::Validation(format!(
            "`limit` must be 1 to {MAX_TOTALS_LIMIT}"
        )));
    }
    let market_ids = query
        .market_ids
        .map(|ids| match serde_json::from_str::<Vec<String>>(&ids) {
            _ if query.by != By::Coin => Err("`marketIds` goes with `by=coin` only".to_string()),
            Ok(ids) if ids.len() <= MAX_MARKET_IDS => Ok(ids),
            _ => Err(format!(
                "`marketIds` must be a JSON array of up to {MAX_MARKET_IDS} market ids"
            )),
        })
        .transpose()
        .map_err(RouteError::Validation)?;

    let totals = &figures.totals;
    let groups = match query.by {
        By::Exchange => &totals.exchanges,
        By::Coin => &totals.coins,
    };
    let rows: Vec<_> = match &market_ids {
        None => groups
            .iter()
            .take(limit)
            .map(|group| TotalsRow::new(group, &totals.all, Vec::new()))
            .collect(),
        Some(ids) => {
            let mut asked: HashMap<String, Vec<&str>> = HashMap::new();
            for id in ids {
                if let Some(market) = routes.recorder.market(id) {
                    asked.entry(market.coin.clone()).or_default().push(id);
                }
            }
            groups
                .iter()
                .filter_map(|group| {
                    let ids = asked.remove(&group.key)?;
                    Some(TotalsRow::new(group, &totals.all, ids))
                })
                .collect()
        }
    };
    let stale = is_stale(figures.recorded_at, now_ms() as i64);
    Ok(cached(
        json!({
            "source": SOURCE,
            "recordedAt": figures.recorded_at,
            "stale": stale,
            "by": query.by,
            "total": {
                "oiUsd": totals.all.oi_usd.map(six_digits),
                "oi24h": totals.oi_change_24h.map(six_digits),
                "volume24hUsd": totals.all.volume_usd.map(six_digits),
                "exchanges": totals.exchanges.len(),
                "keys": groups.len(),
            },
            "silent": totals.silent,
            "rows": rows,
        }),
        stale,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExchangesQuery {
    coin: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ComparedRow<'a> {
    exchange: &'a str,
    perp_volume24h_usd: Option<f64>,
    open_interest_usd: Option<f64>,
    /// Markets without a figure of it.
    open_interest_missing: usize,
    markets: usize,
    spread_bps: Option<f64>,
    depth10_bps_usd: Option<f64>,
    depth_is_floor: Option<bool>,
    volume_timing: Option<f64>,
    volume_timing_against: Option<&'a str>,
}

async fn get_exchanges(
    State(routes): State<Arc<Routes>>,
    query: Result<Query<ExchangesQuery>, QueryRejection>,
) -> Result<Response, RouteError> {
    let figures = routes.recorder.figures().await?;
    let Query(query) = query.map_err(|error| RouteError::Validation(error.body_text()))?;
    let coin = query.coin.as_deref().unwrap_or(MAJORS[0]);
    let place = MAJORS.iter().position(|major| *major == coin);
    let place = place.ok_or_else(|| {
        RouteError::Validation(format!("`coin` must be one of {}", MAJORS.join(", ")))
    })?;
    let mut rows: Vec<ComparedRow> = figures
        .compared
        .iter()
        .map(|compared| {
            let mut row = ComparedRow {
                exchange: &compared.exchange,
                perp_volume24h_usd: None,
                open_interest_usd: None,
                open_interest_missing: 0,
                markets: 0,
                spread_bps: None,
                depth10_bps_usd: None,
                depth_is_floor: None,
                volume_timing: compared.timing.as_ref().map(|timing| timing.value),
                volume_timing_against: compared.timing.as_ref().map(|t| t.against.as_str()),
            };
            if let Some(book) = compared.books[place] {
                row.spread_bps = Some(book.spread_bps);
                row.depth10_bps_usd = Some(book.depth.bids.min(book.depth.asks));
                row.depth_is_floor = Some(!book.depth.complete);
            }
            row
        })
        .collect();
    let places: HashMap<&str, usize> = rows
        .iter()
        .zip(0..)
        .map(|(row, place)| (row.exchange, place))
        .collect();
    for market in &figures.markets {
        let identity = &market.market.identity;
        if identity.market_type != UnifiedMarketType::Perp {
            continue;
        }
        let Some(place) = places.get(identity.exchange.as_str()) else {
            continue;
        };
        let row = &mut rows[*place];
        row.markets += 1;
        match market.oi_usd {
            Some(oi) => *row.open_interest_usd.get_or_insert(0.0) += oi,
            None => row.open_interest_missing += 1,
        }
        if let Some(volume) = market.volume_24h_usd {
            *row.perp_volume24h_usd.get_or_insert(0.0) += volume;
        }
    }
    let oi = |row: &ComparedRow| row.open_interest_usd.unwrap_or(-1.0);
    rows.sort_by(|a, b| oi(b).total_cmp(&oi(a)));
    for row in &mut rows {
        for number in [
            &mut row.perp_volume24h_usd,
            &mut row.open_interest_usd,
            &mut row.spread_bps,
            &mut row.depth10_bps_usd,
            &mut row.volume_timing,
        ] {
            *number = number.map(six_digits);
        }
    }
    let stale = is_stale(figures.recorded_at, now_ms() as i64);
    Ok(cached(
        json!({
            "source": SOURCE,
            "sourceUrl": null,
            "fetchedAt": figures.recorded_at,
            "stale": stale,
            "coin": coin,
            "exchanges": rows,
        }),
        stale,
    ))
}

/// `exchanges` are the ids Ferris serves.
pub fn router(recorder: Recorder, exchanges: impl IntoIterator<Item = String>) -> Router {
    Router::new()
        .route("/v1/recorder", get(get_recorder))
        .route("/v1/recorder/markets", get(get_markets))
        .route("/v1/recorder/unusual", get(get_unusual))
        .route("/v1/recorder/oi-profile", get(get_profile))
        .route("/v1/market-totals", get(get_totals))
        .route("/v1/exchanges", get(get_exchanges))
        .with_state(Arc::new(Routes {
            recorder,
            profiles: Profiles::default(),
            exchanges: exchanges.into_iter().collect(),
        }))
}
