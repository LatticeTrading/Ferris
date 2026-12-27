//! `GET /v1/market-history`: the past of one figure of one market.
//!
//! An exchange's own past is read in pages, aligned to fixed times so that
//! everybody who looks at a market shares them. Where an exchange keeps none,
//! or not for long, the recorder fills in what is older or missing. A bucket
//! never mixes the two: the exchange's own value wins.
//!
//! - One file per metric ([`open_interest`], …). It says in `offer` what each
//!   exchange has and why it has none, in `feed` which pages hold it, and has
//!   one small function per exchange that asks for a page.
//! - [`join`] walks the pages, thins them to the interval and joins them.
//! - [`upstream`] sends the requests, each within a fifth of the exchange's
//!   limit.
//! - [`market`] finds a market by the catalog's id.
//!
//! The value of a bucket is the last one in it, as the close of a candle, and
//! `time` is the bucket's start. An exchange that takes a snapshot at 13:00
//! says with it how the hour from 12:00 ended.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

use axum::{
    extract::{rejection::QueryRejection, Query, State},
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{ser::SerializeSeq, Deserialize, Serialize, Serializer};
use serde_json::json;
use tokio::time::Instant;

use crate::{
    config::Config,
    exchanges::{ccxt::CcxtService, registry::ExchangeRegistry, traits::ExchangeError},
    models::HistoryMetric,
    proxy_cache::{self, now_ms, Downloads, RefreshError},
    recorder::{Recorder, StoreError, DAY, HOUR, MINUTE},
};

mod bitfinex;
mod funding;
mod hyperliquid;
mod join;
mod liquidations;
mod long_short;
mod margin_positions;
mod market;
mod offer;
mod open_interest;
mod phoenix;
mod premium;
mod settled;
pub(crate) mod upstream;

pub use long_short::Ratios;
pub(crate) use market::Listing;
pub(crate) use offer::{about, capabilities};
pub use settled::Settlements;

use join::{By, Page, Point};
use market::Market;
use upstream::Upstream;

const DEFAULT_LIMIT: usize = 500;
const MAX_LIMIT: usize = 1_500;
const MAX_CACHE_ENTRIES: usize = 2_000;
/// Pages of one exchange that are fetched side by side.
const PER_EXCHANGE: usize = 6;
const PATIENCE: Duration = Duration::from_secs(20);
const CLIENT_CACHE_CONTROL: &str = "public, max-age=30";

const INTERVALS: [(&str, i64); 5] = [
    ("5m", 5 * MINUTE),
    ("15m", 15 * MINUTE),
    ("1h", HOUR),
    ("4h", 4 * HOUR),
    ("1d", DAY),
];

/// Without the noise of a calculation: twelve digits.
pub(crate) fn tidy(value: f64) -> f64 {
    format!("{value:.11e}").parse().unwrap_or(value)
}

/// What a row can hold, in the order of the metric's columns.
type Values = [Option<f64>; 4];

#[derive(Debug, Clone, thiserror::Error)]
pub enum HistoryError {
    #[error("{0}")]
    Validation(String),
    #[error("Exchange '{0}' is not supported")]
    InvalidExchange(String),
    #[error("{0}")]
    BadSymbol(String),
    /// Neither the exchange nor the recorder will ever have it.
    #[error("{0}")]
    Unsupported(String),
    #[error("the recorder is switched off")]
    RecorderOff,
    /// The operator took this exchange out.
    #[error("{0} is switched off on this server")]
    SourceOff(&'static str),
    #[error("{exchange} may not be asked again yet")]
    RateLimited {
        exchange: &'static str,
        retry_after: Option<Duration>,
        /// By Ferris's own budget, not by the exchange.
        ours: bool,
    },
    #[error("{0}")]
    UpstreamRequest(String),
    #[error("{0}")]
    UpstreamData(String),
    #[error("{0}")]
    Internal(String),
}

impl RefreshError for HistoryError {
    fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::RateLimited { retry_after, .. } => *retry_after,
            _ => None,
        }
    }

    fn is_definitive(&self) -> bool {
        false
    }

    fn is_own_refusal(&self) -> bool {
        matches!(self, Self::RateLimited { ours: true, .. })
    }

    fn internal(message: String) -> Self {
        Self::Internal(message)
    }
}

impl From<ExchangeError> for HistoryError {
    fn from(error: ExchangeError) -> Self {
        let message = error.to_string();
        match error {
            ExchangeError::BadSymbol(message) => Self::BadSymbol(message),
            ExchangeError::UnsupportedFeature(message) => Self::Unsupported(message),
            ExchangeError::UpstreamRequest(_)
            | ExchangeError::UpstreamConnection(_)
            | ExchangeError::UpstreamRateLimited(_) => Self::UpstreamRequest(message),
            ExchangeError::UpstreamData(_) => Self::UpstreamData(message),
            ExchangeError::Internal(_) => Self::Internal(message),
        }
    }
}

impl From<StoreError> for HistoryError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::Off | StoreError::Stopped => Self::RecorderOff,
            error => Self::Internal(error.to_string()),
        }
    }
}

impl IntoResponse for HistoryError {
    fn into_response(self) -> Response {
        let (status, code) = match &self {
            Self::Validation(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
            Self::InvalidExchange(_) => (StatusCode::UNPROCESSABLE_ENTITY, "INVALID_EXCHANGE"),
            Self::BadSymbol(_) => (StatusCode::BAD_REQUEST, "BAD_SYMBOL"),
            Self::Unsupported(_) => (StatusCode::NOT_IMPLEMENTED, "UNSUPPORTED_FEATURE"),
            Self::RecorderOff => (StatusCode::SERVICE_UNAVAILABLE, "RECORDER_OFF"),
            Self::SourceOff(_) => (StatusCode::SERVICE_UNAVAILABLE, "SOURCE_OFF"),
            Self::RateLimited { .. } => (StatusCode::SERVICE_UNAVAILABLE, "UPSTREAM_RATE_LIMITED"),
            Self::UpstreamRequest(_) => (StatusCode::BAD_GATEWAY, "UPSTREAM_REQUEST_FAILED"),
            Self::UpstreamData(_) => (StatusCode::BAD_GATEWAY, "UPSTREAM_DATA_INVALID"),
            Self::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR"),
        };
        let body = Json(json!({"code": code, "message": self.to_string()}));
        let mut response = (status, body).into_response();
        if let Some(wait) = self.retry_after() {
            response.headers_mut().insert(
                header::RETRY_AFTER,
                HeaderValue::from(wait.as_secs().max(1)),
            );
        }
        response
    }
}

type Slot = proxy_cache::Slot<Page, HistoryError>;

struct Entry {
    slot: Arc<Slot>,
    last_used: Instant,
}

struct Inner {
    ccxt: CcxtService,
    registry: Arc<ExchangeRegistry>,
    recorder: Recorder,
    upstream: Upstream,
    /// By exchange id.
    downloads: BTreeMap<String, Downloads>,
    pages: parking_lot::Mutex<HashMap<String, Entry>>,
    is_off: fn(&str) -> bool,
    /// Answers from the table of settlements, by exchange id.
    settled: BTreeMap<String, settled::Kept>,
}

#[derive(Clone)]
pub struct MarketHistory {
    inner: Arc<Inner>,
}

impl MarketHistory {
    /// `is_off` says which exchanges the operator switched off:
    /// [`crate::sources::is_off`].
    pub fn new(
        config: &Config,
        ccxt: CcxtService,
        registry: Arc<ExchangeRegistry>,
        recorder: Recorder,
        is_off: fn(&str) -> bool,
    ) -> Result<Self, HistoryError> {
        let downloads = registry
            .ids()
            .into_iter()
            .map(|id| (id.to_string(), Downloads::new(PER_EXCHANGE, PATIENCE)))
            .collect();
        let settled = registry
            .ids()
            .into_iter()
            .map(|id| (id.to_string(), Default::default()))
            .collect();
        Ok(Self {
            inner: Arc::new(Inner {
                upstream: Upstream::new(config)?,
                ccxt,
                registry,
                recorder,
                downloads,
                pages: Default::default(),
                is_off,
                settled,
            }),
        })
    }

    /// The clients and budgets, for the other routes about one market.
    pub(crate) fn upstream(&self) -> &Upstream {
        &self.inner.upstream
    }

    /// An exchange's id as the registry has it, unless it is switched off.
    pub(crate) fn exchange(&self, name: &str) -> Result<String, HistoryError> {
        let exchange = name.trim().to_ascii_lowercase();
        if !self.inner.downloads.contains_key(&exchange) {
            return Err(HistoryError::InvalidExchange(exchange));
        }
        if (self.inner.is_off)(&exchange) {
            return Err(HistoryError::SourceOff(about(&exchange).0));
        }
        Ok(exchange)
    }

    fn slot(&self, key: &str) -> Arc<Slot> {
        let mut entries = self.inner.pages.lock();
        let now = Instant::now();
        if let Some(entry) = entries.get_mut(key) {
            entry.last_used = now;
            return entry.slot.clone();
        }
        if entries.len() >= MAX_CACHE_ENTRIES {
            // A slot some request still holds stays, so its waiters keep
            // sharing one refresh.
            let idle = entries
                .iter()
                .filter(|(_, entry)| Arc::strong_count(&entry.slot) == 1)
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(key, _)| key.clone());
            if let Some(idle) = idle {
                entries.remove(&idle);
            }
        }
        let slot = Arc::<Slot>::default();
        entries.insert(
            key.to_string(),
            Entry {
                slot: slot.clone(),
                last_used: now,
            },
        );
        slot
    }

    async fn answer(&self, query: HistoryQuery) -> Result<Response, HistoryError> {
        let now = now_ms() as i64;
        let limit = query.limit.unwrap_or(DEFAULT_LIMIT);
        if !(1..=MAX_LIMIT).contains(&limit) {
            return Err(HistoryError::Validation(format!(
                "`limit` must be 1 to {MAX_LIMIT}"
            )));
        }
        let until = query.until.unwrap_or(now + 1);
        if until <= 0 {
            return Err(HistoryError::Validation(
                "`until` must be a time in milliseconds".into(),
            ));
        }
        let step = step(query.metric, query.interval.as_deref())?;
        let exchange = query.exchange.trim().to_ascii_lowercase();
        if !self.inner.downloads.contains_key(&exchange) {
            return Err(HistoryError::InvalidExchange(exchange));
        }
        let product = market::product_of(&exchange, &query.market_id)?;
        let offer = offer::of(query.metric, &exchange, self.inner.is_off)
            .map_err(HistoryError::Unsupported)?;
        if !offer.products.contains(&product) {
            return Err(HistoryError::Unsupported(offer::not_for(
                query.metric,
                product,
            )));
        }
        if offer.own.is_none() && !self.inner.recorder.is_on() {
            return Err(HistoryError::RecorderOff);
        }
        let market = self.market(&exchange, &query.market_id).await?;
        let wanted = join::Wanted {
            metric: query.metric,
            step,
            until: until.min(now + 1),
            limit,
            now,
        };
        let series = self.series(&Arc::new(market), &offer, wanted).await?;
        let (name, source_url) = about(&exchange);
        let stale = series.stale;
        let body = HistoryResponse {
            source: &exchange,
            source_url,
            fetched_at: series.fetched_at,
            stale,
            exchange: &exchange,
            market_id: &query.market_id,
            metric: query.metric,
            interval: query.interval.as_deref(),
            method: offer.method,
            available_from: series.available_from,
            partial: series.partial,
            note: offer.note.map(|note| note.replace("{exchange}", name)),
            segments: segments(&series.points, step),
            columns: columns(query.metric),
            points: series
                .points
                .iter()
                .map(|point| Cells {
                    point,
                    count: columns(query.metric).len() - 1,
                })
                .collect(),
            older: series.older,
        };
        let mut response = Json(body).into_response();
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            proxy_cache::cache_control(CLIENT_CACHE_CONTROL, stale),
        );
        Ok(response)
    }
}

/// `None` for settlements, which have no buckets.
fn step(metric: HistoryMetric, interval: Option<&str>) -> Result<Option<i64>, HistoryError> {
    match (metric, interval) {
        (HistoryMetric::Funding, None) => Ok(None),
        (HistoryMetric::Funding, Some(_)) => Err(HistoryError::Validation(
            "`funding` takes no `interval`: it answers settlements".into(),
        )),
        (_, interval) => INTERVALS
            .iter()
            .find(|(name, _)| Some(*name) == interval)
            .map(|(_, step)| Some(*step))
            .ok_or_else(|| {
                HistoryError::Validation("`interval` must be 5m, 15m, 1h, 4h or 1d".into())
            }),
    }
}

fn columns(metric: HistoryMetric) -> &'static [&'static str] {
    use HistoryMetric::*;
    match metric {
        Funding => &["time", "ratePercent", "intervalMs", "annualizedPercent"],
        OpenInterest => &["time", "amount", "value"],
        Premium => &["time", "premiumPercent"],
        LongShortAccounts | LongShortTopAccounts | LongShortTopPositions => {
            &["time", "longPercent"]
        }
        MarginPositions => &["time", "long", "short"],
        Liquidations => &["time", "long", "short", "total", "count"],
    }
}

/// Which source each stretch of the answer comes from.
fn segments(points: &[Point], step: Option<i64>) -> Vec<Segment> {
    let mut segments: Vec<Segment> = Vec::new();
    for point in points {
        // A settlement is a moment.
        let until = point.time + step.unwrap_or(1);
        match segments.last_mut() {
            Some(last) if last.by == point.by => last.until = until,
            _ => segments.push(Segment {
                from: point.time,
                until,
                by: point.by,
            }),
        }
    }
    segments
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct HistoryQuery {
    exchange: String,
    market_id: String,
    metric: HistoryMetric,
    interval: Option<String>,
    /// ms, exclusive.
    until: Option<i64>,
    limit: Option<usize>,
}

#[derive(Debug, PartialEq, Serialize)]
struct Segment {
    from: i64,
    until: i64,
    by: By,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct HistoryResponse<'a> {
    source: &'a str,
    source_url: &'static str,
    fetched_at: i64,
    stale: bool,
    exchange: &'a str,
    market_id: &'a str,
    metric: HistoryMetric,
    interval: Option<&'a str>,
    method: Option<&'static str>,
    available_from: Option<i64>,
    partial: bool,
    note: Option<String>,
    segments: Vec<Segment>,
    columns: &'static [&'static str],
    points: Vec<Cells<'a>>,
    older: Option<i64>,
}

/// A point in the order of its metric's columns.
struct Cells<'a> {
    point: &'a Point,
    count: usize,
}

impl Serialize for Cells<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut list = serializer.serialize_seq(Some(self.count + 1))?;
        list.serialize_element(&self.point.time)?;
        for value in &self.point.values[..self.count] {
            match value {
                // Without the `.0` that a float would end in.
                Some(value) if value.fract() == 0.0 && value.abs() < 9e15 => {
                    list.serialize_element(&(*value as i64))?
                }
                value => list.serialize_element(value)?,
            }
        }
        list.end()
    }
}

async fn get_history(
    State(history): State<MarketHistory>,
    query: Result<Query<HistoryQuery>, QueryRejection>,
) -> Result<Response, HistoryError> {
    let Query(query) = query.map_err(|error| HistoryError::Validation(error.body_text()))?;
    history.answer(query).await
}

/// Routes carry their own state, so they merge into the main router as is.
pub fn router(history: MarketHistory) -> Router {
    Router::new()
        .route("/v1/market-history", get(get_history))
        .route("/v1/funding-summary/:exchange", get(settled::get_summary))
        .route("/v1/funding-grid/:exchange", get(settled::get_grid))
        .with_state(history)
}

#[cfg(test)]
mod tests;
