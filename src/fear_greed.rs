//! Cached read-through proxy for alternative.me's Crypto Fear & Greed Index.
//!
//! Upstream reference: https://alternative.me/crypto/fear-and-greed-index/
//! (`GET /fng/?limit=0` on https://api.alternative.me, no key).
//!
//! The index is one value per UTC day, 0 (extreme fear) to 100 (extreme
//! greed), published since 2018-02-01. The whole history is about 300 KB
//! upstream, so every refresh takes all of it and the projection is cached as
//! one entry. The cache is refreshed at most once per TTL, and also shortly
//! after the daily rollover upstream announces through `time_until_update`.
//!
//! alternative.me's terms: commercial use is allowed when the source is
//! credited right next to the displayed data. Every response carries `source`
//! and `sourceUrl` for that.

use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::{rejection::QueryRejection, Query, State},
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::Mutex;
use tower_http::compression::CompressionLayer;

const DEFAULT_BASE_URL: &str = "https://api.alternative.me";
const SOURCE: &str = "alternative.me";
const SITE_URL: &str = "https://alternative.me/crypto/fear-and-greed-index/";
const DEFAULT_CACHE_TTL: Duration = Duration::from_secs(3600);
const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;
/// A failed refresh keeps serving the last good value, flagged `stale`, for at
/// most this long. The index moves once a day.
const MAX_STALE: Duration = Duration::from_secs(48 * 3600);
const MAX_RETRY_AFTER: Duration = Duration::from_secs(600);
/// Wait past the announced rollover before asking again, so the new day's
/// value has been published.
const ROLLOVER_GRACE: Duration = Duration::from_secs(120);
const DAY_MS: u64 = 86_400_000;
/// How long a browser may reuse a response without asking this server again.
const CLIENT_CACHE_CONTROL: &str = "public, max-age=300";

#[derive(Debug, Clone)]
pub struct FearGreedConfig {
    /// Root of the alternative.me API; `/fng/` is appended.
    pub base_url: String,
    pub ttl: Duration,
    /// Wait after a failed refresh before upstream is tried again.
    pub failure_backoff: Duration,
    pub request_timeout: Duration,
}

impl Default for FearGreedConfig {
    fn default() -> Self {
        Self {
            base_url: DEFAULT_BASE_URL.to_string(),
            ttl: DEFAULT_CACHE_TTL,
            failure_backoff: Duration::from_secs(30),
            request_timeout: Duration::from_secs(20),
        }
    }
}

impl FearGreedConfig {
    pub fn from_env() -> Result<Self, FearGreedError> {
        let mut config = Self::default();
        if let Ok(base_url) = std::env::var("FEAR_GREED_BASE_URL") {
            config.base_url = base_url;
        }
        if let Ok(seconds) = std::env::var("FEAR_GREED_CACHE_TTL_SECONDS") {
            config.ttl = seconds
                .trim()
                .parse()
                .map(Duration::from_secs)
                .map_err(|_| {
                    FearGreedError::Internal(format!(
                        "invalid FEAR_GREED_CACHE_TTL_SECONDS value: {seconds}"
                    ))
                })?;
        }
        Ok(config)
    }
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum FearGreedError {
    #[error("{0}")]
    Validation(String),
    #[error("alternative.me is rate limiting requests")]
    RateLimited { retry_after: Option<Duration> },
    #[error("alternative.me request failed: {0}")]
    UpstreamRequest(String),
    #[error("alternative.me returned unexpected data: {0}")]
    UpstreamData(String),
    #[error("{0}")]
    Internal(String),
}

impl IntoResponse for FearGreedError {
    fn into_response(self) -> Response {
        let (status, code) = match &self {
            Self::Validation(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
            Self::RateLimited { .. } => (StatusCode::SERVICE_UNAVAILABLE, "UPSTREAM_RATE_LIMITED"),
            Self::UpstreamRequest(_) => (StatusCode::BAD_GATEWAY, "UPSTREAM_REQUEST_FAILED"),
            Self::UpstreamData(_) => (StatusCode::BAD_GATEWAY, "UPSTREAM_DATA_INVALID"),
            Self::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR"),
        };
        let body = Json(json!({"code": code, "message": self.to_string()}));
        let mut response = (status, body).into_response();
        if let Self::RateLimited {
            retry_after: Some(wait),
        } = self
        {
            response.headers_mut().insert(
                header::RETRY_AFTER,
                HeaderValue::from(wait.as_secs().max(1)),
            );
        }
        response
    }
}

/// Upstream's bands, observed over the full history on 2026-12-20:
/// 0-25 Extreme Fear, 26-46 Fear, 47-54 Neutral, 55-75 Greed, 76-100
/// Extreme Greed. Used only when upstream omits the label.
fn classify(value: u8) -> &'static str {
    match value {
        0..=25 => "Extreme Fear",
        26..=46 => "Fear",
        47..=54 => "Neutral",
        55..=75 => "Greed",
        _ => "Extreme Greed",
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Reading {
    /// UTC midnight of the day the value is for, milliseconds since the epoch.
    pub timestamp: u64,
    pub value: u8,
    pub classification: String,
}

/// `[timestampMs, value]`, the layout the TVL history uses.
type Point = (u64, u8);

struct Index {
    /// Oldest first, one per day, unique timestamps.
    readings: Vec<Reading>,
    /// When upstream said the next value would be published, ms since epoch.
    next_update_at: Option<u64>,
}

impl Index {
    fn latest(&self) -> &Reading {
        self.readings.last().expect("index is never empty")
    }

    /// The reading `days` before the latest, or the nearest older one when
    /// upstream skipped that day.
    fn days_before_latest(&self, days: u64) -> Option<&Reading> {
        let target = self.latest().timestamp.checked_sub(days * DAY_MS)?;
        let at = self.readings.partition_point(|r| r.timestamp <= target);
        at.checked_sub(1).map(|i| &self.readings[i])
    }
}

#[derive(Deserialize)]
struct UpstreamBody {
    #[serde(default)]
    data: Option<Vec<UpstreamPoint>>,
    #[serde(default)]
    metadata: Option<UpstreamMetadata>,
}

#[derive(Deserialize)]
struct UpstreamMetadata {
    #[serde(default)]
    error: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct UpstreamPoint {
    #[serde(default)]
    value: Option<serde_json::Value>,
    #[serde(default)]
    value_classification: Option<String>,
    #[serde(default)]
    timestamp: Option<serde_json::Value>,
    #[serde(default)]
    time_until_update: Option<serde_json::Value>,
}

/// Upstream sends numbers as strings; accept either.
fn loose_u64(value: &serde_json::Value) -> Option<u64> {
    match value {
        serde_json::Value::Number(number) => number.as_u64(),
        serde_json::Value::String(text) => text.trim().parse().ok(),
        _ => None,
    }
}

fn project(body: UpstreamBody, fetched_at_ms: u64) -> Result<Index, FearGreedError> {
    if let Some(error) = body
        .metadata
        .and_then(|metadata| metadata.error)
        .filter(|error| !error.is_null())
    {
        return Err(FearGreedError::UpstreamData(format!(
            "upstream reported an error: {error}"
        )));
    }
    let mut next_update_at = None;
    let mut readings: Vec<Reading> = Vec::new();
    for point in body.data.unwrap_or_default() {
        let Some(timestamp) = point.timestamp.as_ref().and_then(loose_u64) else {
            continue;
        };
        let Some(value) = point
            .value
            .as_ref()
            .and_then(loose_u64)
            .and_then(|value| u8::try_from(value).ok())
            .filter(|value| *value <= 100)
        else {
            continue;
        };
        if let Some(seconds) = point.time_until_update.as_ref().and_then(loose_u64) {
            next_update_at = Some(fetched_at_ms + seconds * 1000);
        }
        let classification = point
            .value_classification
            .map(|label| label.trim().to_string())
            .filter(|label| !label.is_empty())
            .unwrap_or_else(|| classify(value).to_string());
        readings.push(Reading {
            timestamp: timestamp * 1000,
            value,
            classification,
        });
    }
    if readings.is_empty() {
        return Err(FearGreedError::UpstreamData("no index values".into()));
    }
    // Upstream is newest first. The sort is stable, so a repeated day keeps
    // the copy upstream listed first.
    readings.sort_by_key(|reading| reading.timestamp);
    readings.dedup_by_key(|reading| reading.timestamp);
    Ok(Index {
        readings,
        next_update_at,
    })
}

struct Fetched {
    data: Arc<Index>,
    at: Instant,
    wall_ms: u64,
}

#[derive(Default)]
struct Slot {
    value: Option<Fetched>,
    error: Option<FearGreedError>,
    refresh_at: Option<Instant>,
}

struct Snapshot {
    data: Arc<Index>,
    fetched_at: u64,
    stale: bool,
}

struct Inner {
    client: reqwest::Client,
    url: reqwest::Url,
    config: FearGreedConfig,
    slot: Mutex<Slot>,
}

#[derive(Clone)]
pub struct FearGreedService {
    inner: Arc<Inner>,
}

impl FearGreedService {
    pub fn from_env() -> Result<Self, FearGreedError> {
        Self::new(FearGreedConfig::from_env()?)
    }

    pub fn new(config: FearGreedConfig) -> Result<Self, FearGreedError> {
        let mut url = reqwest::Url::parse(config.base_url.trim())
            .ok()
            .filter(|url| !url.cannot_be_a_base())
            .ok_or_else(|| {
                FearGreedError::Internal("FEAR_GREED_BASE_URL is not a valid URL".into())
            })?;
        url.path_segments_mut()
            .map_err(|_| FearGreedError::Internal("FEAR_GREED_BASE_URL has no path".into()))?
            .pop_if_empty()
            .extend(["fng", ""]);
        url.query_pairs_mut()
            .append_pair("limit", "0")
            .append_pair("format", "json");
        let client = reqwest::Client::builder()
            .user_agent("ferris-market-data-backend/fear-greed")
            .timeout(config.request_timeout)
            .build()
            .map_err(|error| FearGreedError::Internal(error.to_string()))?;
        Ok(Self {
            inner: Arc::new(Inner {
                client,
                url,
                config,
                slot: Mutex::new(Slot::default()),
            }),
        })
    }

    /// Returns the cached index, refreshing it first when due. The lock is
    /// held across the refresh, so concurrent callers share one request.
    async fn index(&self) -> Result<Snapshot, FearGreedError> {
        let mut slot = self.inner.slot.lock().await;
        if slot.refresh_at.is_none_or(|at| Instant::now() >= at) {
            match self.fetch().await {
                Ok(index) => {
                    let now_wall = now_ms();
                    let mut wait = self.inner.config.ttl;
                    if let Some(next) = index.next_update_at {
                        let until = Duration::from_millis(next.saturating_sub(now_wall));
                        wait = wait.min(until + ROLLOVER_GRACE);
                    }
                    slot.value = Some(Fetched {
                        data: Arc::new(index),
                        at: Instant::now(),
                        wall_ms: now_wall,
                    });
                    slot.error = None;
                    slot.refresh_at = Some(Instant::now() + wait);
                }
                Err(error) => {
                    let backoff = self.inner.config.failure_backoff;
                    let wait = match &error {
                        FearGreedError::RateLimited {
                            retry_after: Some(wait),
                        } => (*wait).min(MAX_RETRY_AFTER).max(backoff),
                        _ => backoff,
                    };
                    tracing::warn!(%error, "Fear & Greed refresh failed");
                    slot.refresh_at = Some(Instant::now() + wait);
                    slot.error = Some(error);
                }
            }
        }
        match (&slot.value, &slot.error) {
            (Some(value), error) if error.is_none() || value.at.elapsed() <= MAX_STALE => {
                Ok(Snapshot {
                    data: value.data.clone(),
                    fetched_at: value.wall_ms,
                    stale: error.is_some(),
                })
            }
            (_, Some(error)) => Err(error.clone()),
            (_, None) => Err(FearGreedError::Internal("empty Fear & Greed cache".into())),
        }
    }

    async fn fetch(&self) -> Result<Index, FearGreedError> {
        let fetched_at = now_ms();
        let mut response = self
            .inner
            .client
            .get(self.inner.url.clone())
            .send()
            .await
            .map_err(request_error)?;
        let status = response.status();
        if status == StatusCode::TOO_MANY_REQUESTS {
            let retry_after = response
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.trim().parse().ok())
                .map(Duration::from_secs);
            return Err(FearGreedError::RateLimited { retry_after });
        }
        if !status.is_success() {
            return Err(FearGreedError::UpstreamRequest(format!(
                "HTTP {}",
                status.as_u16()
            )));
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(request_error)? {
            if body.len() + chunk.len() > MAX_BODY_BYTES {
                return Err(FearGreedError::UpstreamData(format!(
                    "response is larger than {MAX_BODY_BYTES} bytes"
                )));
            }
            body.extend_from_slice(&chunk);
        }
        let body: UpstreamBody = serde_json::from_slice(&body)
            .map_err(|error| FearGreedError::UpstreamData(error.to_string()))?;
        project(body, fetched_at)
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

fn request_error(error: reqwest::Error) -> FearGreedError {
    FearGreedError::UpstreamRequest(error.without_url().to_string())
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FearGreedQuery {
    /// Newest daily points to return in `history`. `0` omits the history;
    /// absent returns all of it.
    days: Option<usize>,
    /// Earliest point to return, ms since the epoch, inclusive.
    since: Option<u64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Comparisons<'a> {
    yesterday: Option<&'a Reading>,
    last_week: Option<&'a Reading>,
    last_month: Option<&'a Reading>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FearGreedResponse<'a> {
    source: &'static str,
    source_url: &'static str,
    fetched_at: u64,
    stale: bool,
    current: &'a Reading,
    #[serde(flatten)]
    comparisons: Comparisons<'a>,
    /// When upstream will publish the next daily value, ms since epoch.
    next_update_at: Option<u64>,
    /// Points in the history before `days` or `since` cut it.
    total: usize,
    history: Vec<Point>,
}

async fn get_fear_greed(
    State(service): State<FearGreedService>,
    query: Result<Query<FearGreedQuery>, QueryRejection>,
) -> Result<Response, FearGreedError> {
    let Query(query) = query.map_err(|error| FearGreedError::Validation(error.body_text()))?;
    let index = service.index().await?;
    let data = &index.data;
    let since = query.since.unwrap_or(0);
    let start = data.readings.partition_point(|r| r.timestamp < since);
    let mut window = &data.readings[start..];
    if let Some(days) = query.days {
        window = &window[window.len().saturating_sub(days)..];
    }
    let body = FearGreedResponse {
        source: SOURCE,
        source_url: SITE_URL,
        fetched_at: index.fetched_at,
        stale: index.stale,
        current: data.latest(),
        comparisons: Comparisons {
            yesterday: data.days_before_latest(1),
            last_week: data.days_before_latest(7),
            last_month: data.days_before_latest(30),
        },
        next_update_at: data.next_update_at,
        total: data.readings.len(),
        history: window.iter().map(|r| (r.timestamp, r.value)).collect(),
    };
    let mut response = Json(body).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(CLIENT_CACHE_CONTROL),
    );
    Ok(response)
}

/// Routes carry their own state, so they merge into the main router as is.
pub fn router(service: FearGreedService) -> Router {
    Router::new()
        .route("/v1/fear-greed", get(get_fear_greed))
        .with_state(service)
        .layer(CompressionLayer::new())
}
