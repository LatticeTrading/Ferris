//! Cached read-through proxy for DefiLlama's free TVL API.
//!
//! Upstream reference: https://api-docs.defillama.com/llms-free.txt
//! (`GET /protocols` and `GET /protocol/{slug}` on https://api.llama.fi, no key).
//!
//! The upstream payloads are far too large to hand to a browser: `/protocols`
//! is about 10 MB and `/protocol/aave-v3` about 31 MB, almost all of it
//! per-token history. Each response is therefore projected onto the fields a
//! chart or table needs, and the projection is what gets cached.
//!
//! Upstream load is bounded four ways, because the free tier has no published
//! rate limit and is used here by agreement with DefiLlama:
//! - one refresh per cache key at a time, shared by every waiting caller;
//! - a TTL per key, and a backoff after a failed refresh;
//! - a per-minute request budget across all keys;
//! - protocol slugs are checked against the cached protocol list first, so an
//!   unknown slug never reaches DefiLlama.

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    future::Future,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::{rejection::QueryRejection, Path, Query, State},
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer, Serialize};
use serde_json::json;
use tokio::sync::{Mutex, Semaphore};
use tower_http::compression::CompressionLayer;

const DEFAULT_BASE_URL: &str = "https://api.llama.fi";
const SOURCE: &str = "defillama";
const SITE_URL: &str = "https://defillama.com";

/// Largest upstream body accepted. `/protocol/aave-v3` is the largest observed
/// (31 MB on 2026-11-21).
const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;
/// A failed refresh keeps serving the last good value, flagged `stale`, for at
/// most this long. DefiLlama recomputes TVL hourly.
const MAX_STALE: Duration = Duration::from_secs(6 * 3600);
const MAX_RETRY_AFTER: Duration = Duration::from_secs(600);
/// Projected protocols kept in memory; the least recently used is dropped.
const MAX_PROTOCOL_ENTRIES: usize = 256;
/// Concurrent upstream downloads, so large protocols cannot pile up in memory.
const UPSTREAM_CONCURRENCY: usize = 2;
/// DefiLlama recomputes TVL hourly, and the terminal does not need the newest
/// reading, so both caches are refreshed at most twice an hour.
const DEFAULT_CACHE_TTL: Duration = Duration::from_secs(1800);
const DEFAULT_LIMIT: usize = 500;
const MAX_LIMIT: usize = 10_000;
/// How long a browser may reuse a response without asking this server again.
const CLIENT_CACHE_CONTROL: &str = "public, max-age=300";

/// `chainTvls` keys that are not chains. DefiLlama reports these amounts beside
/// a protocol's TVL, either alone (`borrowed`) or per chain
/// (`Ethereum-borrowed`), and none of them is part of the headline number.
const EXTRA_TVL_KEYS: [&str; 10] = [
    "borrowed",
    "staking",
    "pool2",
    "vesting",
    "offers",
    "treasury",
    "OwnTokens",
    "doublecounted",
    "liquidstaking",
    "dcAndLsOverlap",
];

#[derive(Debug, Clone)]
pub struct DefiLlamaConfig {
    /// Root of the TVL API. A paid plan uses
    /// `https://pro-api.llama.fi/{KEY}/api`, which serves the same paths.
    pub base_url: String,
    pub protocols_ttl: Duration,
    pub protocol_ttl: Duration,
    /// Wait after a failed refresh before the same key is tried again.
    pub failure_backoff: Duration,
    /// Upstream requests allowed in any 60 seconds. This is a self-imposed
    /// ceiling, not a limit DefiLlama publishes.
    pub requests_per_minute: usize,
    pub request_timeout: Duration,
}

impl Default for DefiLlamaConfig {
    fn default() -> Self {
        Self {
            base_url: DEFAULT_BASE_URL.to_string(),
            protocols_ttl: DEFAULT_CACHE_TTL,
            protocol_ttl: DEFAULT_CACHE_TTL,
            failure_backoff: Duration::from_secs(30),
            requests_per_minute: 60,
            request_timeout: Duration::from_secs(30),
        }
    }
}

impl DefiLlamaConfig {
    pub fn from_env() -> Result<Self, DefiLlamaError> {
        let mut config = Self::default();
        if let Ok(base_url) = std::env::var("DEFILLAMA_BASE_URL") {
            config.base_url = base_url;
        }
        if let Ok(seconds) = std::env::var("DEFILLAMA_CACHE_TTL_SECONDS") {
            let ttl = seconds
                .trim()
                .parse()
                .map(Duration::from_secs)
                .map_err(|_| {
                    DefiLlamaError::Internal(format!(
                        "invalid DEFILLAMA_CACHE_TTL_SECONDS value: {seconds}"
                    ))
                })?;
            config.protocols_ttl = ttl;
            config.protocol_ttl = ttl;
        }
        Ok(config)
    }
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum DefiLlamaError {
    #[error("{0}")]
    Validation(String),
    #[error("protocol `{0}` is not listed on DefiLlama")]
    ProtocolNotFound(String),
    #[error("DefiLlama request budget is exhausted")]
    RateLimited { retry_after: Option<Duration> },
    #[error("DefiLlama request failed: {0}")]
    UpstreamRequest(String),
    #[error("DefiLlama returned unexpected data: {0}")]
    UpstreamData(String),
    #[error("{0}")]
    Internal(String),
}

impl IntoResponse for DefiLlamaError {
    fn into_response(self) -> Response {
        let (status, code) = match &self {
            Self::Validation(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
            Self::ProtocolNotFound(_) => (StatusCode::NOT_FOUND, "PROTOCOL_NOT_FOUND"),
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

/// One row of the protocol list.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProtocolSummary {
    pub slug: String,
    pub name: String,
    pub symbol: Option<String>,
    pub category: Option<String>,
    pub chains: Vec<String>,
    pub logo: Option<String>,
    pub url: Option<String>,
    /// USD. `None` when DefiLlama lists the protocol without tracking its TVL.
    pub tvl: Option<f64>,
    /// Percent changes of `tvl`.
    pub change_1h: Option<f64>,
    pub change_1d: Option<f64>,
    pub change_7d: Option<f64>,
    /// Market cap of the protocol's token, USD.
    pub mcap: Option<f64>,
    /// Slug of the parent protocol this row is one product of.
    pub parent_slug: Option<String>,
    /// Milliseconds since the Unix epoch.
    pub listed_at: Option<u64>,
}

struct ProtocolIndex {
    /// Sorted by TVL, largest first, protocols without TVL last.
    rows: Vec<ProtocolSummary>,
    /// Every slug `/protocol/{slug}` accepts: listed protocols and their parents.
    slugs: HashSet<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ProtocolInfo {
    slug: String,
    name: String,
    symbol: Option<String>,
    category: Option<String>,
    chains: Vec<String>,
    logo: Option<String>,
    url: Option<String>,
    description: Option<String>,
    twitter: Option<String>,
    gecko_id: Option<String>,
    methodology: Option<String>,
    mcap: Option<f64>,
    parent_slug: Option<String>,
    is_parent: bool,
    /// Display names of the protocols sharing this one's parent.
    related_protocols: Vec<String>,
}

/// `[timestampMs, usd]`, the layout the OHLCV endpoints use for candles.
type TvlPoint = (u64, f64);

struct ProtocolTvl {
    info: ProtocolInfo,
    chain_tvls: BTreeMap<String, f64>,
    extra_tvls: BTreeMap<String, f64>,
    history: Vec<TvlPoint>,
    chain_history: BTreeMap<String, Vec<TvlPoint>>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum Loose {
    Number(f64),
    Text(String),
    Other(serde::de::IgnoredAny),
}

/// Reads a number that may arrive as a JSON number or a numeric string.
/// Anything else is `None`, so one odd field cannot fail a whole response.
fn loose_f64<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<f64>, D::Error> {
    Ok(match Loose::deserialize(deserializer)? {
        Loose::Number(value) => Some(value),
        Loose::Text(text) => text.trim().parse().ok(),
        Loose::Other(_) => None,
    }
    .filter(|value: &f64| value.is_finite()))
}

fn loose_string<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    Ok(match Loose::deserialize(deserializer)? {
        Loose::Text(text) if !text.trim().is_empty() => Some(text),
        _ => None,
    })
}

#[derive(Deserialize)]
struct UpstreamListRow {
    slug: String,
    name: String,
    #[serde(default, deserialize_with = "loose_string")]
    symbol: Option<String>,
    #[serde(default, deserialize_with = "loose_string")]
    category: Option<String>,
    #[serde(default)]
    chains: Option<Vec<String>>,
    #[serde(default, deserialize_with = "loose_string")]
    logo: Option<String>,
    #[serde(default, deserialize_with = "loose_string")]
    url: Option<String>,
    #[serde(default, deserialize_with = "loose_f64")]
    tvl: Option<f64>,
    #[serde(default, deserialize_with = "loose_f64")]
    change_1h: Option<f64>,
    #[serde(default, deserialize_with = "loose_f64")]
    change_1d: Option<f64>,
    #[serde(default, deserialize_with = "loose_f64")]
    change_7d: Option<f64>,
    #[serde(default, deserialize_with = "loose_f64")]
    mcap: Option<f64>,
    #[serde(
        default,
        rename = "parentProtocolSlug",
        deserialize_with = "loose_string"
    )]
    parent_slug: Option<String>,
    #[serde(default, rename = "listedAt", deserialize_with = "loose_f64")]
    listed_at: Option<f64>,
}

#[derive(Deserialize)]
struct UpstreamProtocol {
    name: String,
    #[serde(default, deserialize_with = "loose_string")]
    symbol: Option<String>,
    #[serde(default, deserialize_with = "loose_string")]
    category: Option<String>,
    #[serde(default)]
    chains: Option<Vec<String>>,
    #[serde(default, deserialize_with = "loose_string")]
    logo: Option<String>,
    #[serde(default, deserialize_with = "loose_string")]
    url: Option<String>,
    #[serde(default, deserialize_with = "loose_string")]
    description: Option<String>,
    #[serde(default, deserialize_with = "loose_string")]
    twitter: Option<String>,
    #[serde(default, deserialize_with = "loose_string")]
    gecko_id: Option<String>,
    #[serde(default, deserialize_with = "loose_string")]
    methodology: Option<String>,
    #[serde(default, deserialize_with = "loose_f64")]
    mcap: Option<f64>,
    #[serde(
        default,
        rename = "parentProtocolSlug",
        deserialize_with = "loose_string"
    )]
    parent_slug: Option<String>,
    #[serde(default, rename = "isParentProtocol")]
    is_parent: Option<bool>,
    #[serde(default, rename = "otherProtocols")]
    other_protocols: Option<Vec<String>>,
    #[serde(default, rename = "currentChainTvls")]
    current_chain_tvls: Option<HashMap<String, UpstreamAmount>>,
    // The per-token series (`tokens`, `tokensInUsd`) beside each `tvl` array
    // are most of the payload. They are not declared, so serde skips them
    // without building them.
    #[serde(default, rename = "chainTvls")]
    chain_tvls: Option<HashMap<String, Option<UpstreamChainTvl>>>,
    #[serde(default)]
    tvl: Option<Vec<UpstreamTvlPoint>>,
}

#[derive(Deserialize)]
#[serde(transparent)]
struct UpstreamAmount(#[serde(deserialize_with = "loose_f64")] Option<f64>);

#[derive(Deserialize)]
struct UpstreamChainTvl {
    #[serde(default)]
    tvl: Option<Vec<UpstreamTvlPoint>>,
}

#[derive(Deserialize)]
struct UpstreamTvlPoint {
    /// Unix seconds.
    #[serde(default, deserialize_with = "loose_f64")]
    date: Option<f64>,
    #[serde(default, rename = "totalLiquidityUSD", deserialize_with = "loose_f64")]
    usd: Option<f64>,
}

fn seconds_to_ms(seconds: f64) -> Option<u64> {
    (seconds >= 0.0).then(|| (seconds * 1000.0).round() as u64)
}

fn is_extra_tvl_key(key: &str) -> bool {
    let suffix = key.rsplit_once('-').map_or(key, |(_, suffix)| suffix);
    EXTRA_TVL_KEYS.contains(&suffix)
}

fn project_index(rows: Vec<UpstreamListRow>) -> ProtocolIndex {
    let mut slugs = HashSet::new();
    let mut projected = Vec::with_capacity(rows.len());
    for row in rows {
        let slug = row.slug.trim().to_lowercase();
        if slug.is_empty() {
            continue;
        }
        let parent_slug = row.parent_slug.map(|parent| parent.trim().to_lowercase());
        slugs.insert(slug.clone());
        slugs.extend(parent_slug.clone());
        projected.push(ProtocolSummary {
            slug,
            name: row.name,
            // DefiLlama writes "-" for a protocol without a token.
            symbol: row.symbol.filter(|symbol| symbol != "-"),
            category: row.category,
            chains: row.chains.unwrap_or_default(),
            logo: row.logo,
            url: row.url,
            tvl: row.tvl,
            change_1h: row.change_1h,
            change_1d: row.change_1d,
            change_7d: row.change_7d,
            mcap: row.mcap,
            parent_slug,
            listed_at: row.listed_at.and_then(seconds_to_ms),
        });
    }
    projected.sort_by(|a, b| match (a.tvl, b.tvl) {
        (Some(a), Some(b)) => b.total_cmp(&a),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    });
    ProtocolIndex {
        rows: projected,
        slugs,
    }
}

fn project_history(points: Option<Vec<UpstreamTvlPoint>>) -> Vec<TvlPoint> {
    let mut history: Vec<TvlPoint> = points
        .unwrap_or_default()
        .into_iter()
        .filter_map(|point| Some((seconds_to_ms(point.date?)?, point.usd?)))
        .collect();
    history.sort_by_key(|point| point.0);
    history
}

fn project_protocol(slug: String, upstream: UpstreamProtocol) -> ProtocolTvl {
    let mut chain_tvls = BTreeMap::new();
    let mut extra_tvls = BTreeMap::new();
    for (key, UpstreamAmount(amount)) in upstream.current_chain_tvls.unwrap_or_default() {
        let Some(amount) = amount else { continue };
        if is_extra_tvl_key(&key) {
            extra_tvls.insert(key, amount);
        } else {
            chain_tvls.insert(key, amount);
        }
    }
    let chain_history = upstream
        .chain_tvls
        .unwrap_or_default()
        .into_iter()
        .filter(|(key, _)| !is_extra_tvl_key(key))
        .map(|(key, chain)| (key, project_history(chain.and_then(|chain| chain.tvl))))
        .collect();
    ProtocolTvl {
        info: ProtocolInfo {
            slug,
            name: upstream.name,
            symbol: upstream.symbol.filter(|symbol| symbol != "-"),
            category: upstream.category,
            chains: upstream.chains.unwrap_or_default(),
            logo: upstream.logo,
            url: upstream.url,
            description: upstream.description,
            twitter: upstream.twitter,
            gecko_id: upstream.gecko_id,
            methodology: upstream.methodology,
            mcap: upstream.mcap,
            parent_slug: upstream
                .parent_slug
                .map(|parent| parent.trim().to_lowercase()),
            is_parent: upstream.is_parent.unwrap_or(false),
            related_protocols: upstream.other_protocols.unwrap_or_default(),
        },
        chain_tvls,
        extra_tvls,
        history: project_history(upstream.tvl),
        chain_history,
    }
}

struct Fetched<T> {
    data: Arc<T>,
    at: Instant,
    wall_ms: u64,
}

struct Slot<T> {
    value: Option<Fetched<T>>,
    /// Outcome of the most recent refresh when it failed.
    error: Option<DefiLlamaError>,
    refresh_at: Option<Instant>,
}

impl<T> Default for Slot<T> {
    fn default() -> Self {
        Self {
            value: None,
            error: None,
            refresh_at: None,
        }
    }
}

struct Snapshot<T> {
    data: Arc<T>,
    fetched_at: u64,
    stale: bool,
}

struct ProtocolEntry {
    slot: Arc<Mutex<Slot<ProtocolTvl>>>,
    last_used: Instant,
}

struct Inner {
    client: reqwest::Client,
    base_url: reqwest::Url,
    config: DefiLlamaConfig,
    downloads: Semaphore,
    /// Start times of the upstream requests made in the last minute.
    recent_requests: parking_lot::Mutex<VecDeque<Instant>>,
    index: Mutex<Slot<ProtocolIndex>>,
    protocols: parking_lot::Mutex<HashMap<String, ProtocolEntry>>,
}

#[derive(Clone)]
pub struct DefiLlamaService {
    inner: Arc<Inner>,
}

impl DefiLlamaService {
    pub fn from_env() -> Result<Self, DefiLlamaError> {
        Self::new(DefiLlamaConfig::from_env()?)
    }

    pub fn new(config: DefiLlamaConfig) -> Result<Self, DefiLlamaError> {
        // The URL is never echoed in an error: on a paid plan it holds the key.
        let base_url = reqwest::Url::parse(config.base_url.trim())
            .ok()
            .filter(|url| !url.cannot_be_a_base())
            .ok_or_else(|| {
                DefiLlamaError::Internal("DEFILLAMA_BASE_URL is not a valid URL".into())
            })?;
        let client = reqwest::Client::builder()
            .user_agent("ferris-market-data-backend/defillama")
            .timeout(config.request_timeout)
            .build()
            .map_err(|error| DefiLlamaError::Internal(error.to_string()))?;
        Ok(Self {
            inner: Arc::new(Inner {
                client,
                base_url,
                config,
                downloads: Semaphore::new(UPSTREAM_CONCURRENCY),
                recent_requests: parking_lot::Mutex::new(VecDeque::new()),
                index: Mutex::new(Slot::default()),
                protocols: parking_lot::Mutex::new(HashMap::new()),
            }),
        })
    }

    /// Returns the cached value, refreshing it first when its TTL has passed.
    /// The slot lock is held across the refresh, so concurrent callers share
    /// one upstream request. A failed refresh serves the previous value as
    /// stale, except when DefiLlama says the protocol no longer exists.
    async fn read<T>(
        &self,
        slot: &Mutex<Slot<T>>,
        ttl: Duration,
        fetch: impl Future<Output = Result<T, DefiLlamaError>>,
    ) -> Result<Snapshot<T>, DefiLlamaError> {
        let mut slot = slot.lock().await;
        if slot.refresh_at.is_none_or(|at| Instant::now() >= at) {
            match fetch.await {
                Ok(value) => {
                    slot.value = Some(Fetched {
                        data: Arc::new(value),
                        at: Instant::now(),
                        wall_ms: now_ms(),
                    });
                    slot.error = None;
                    slot.refresh_at = Some(Instant::now() + ttl);
                }
                Err(error) => {
                    let backoff = self.inner.config.failure_backoff;
                    let wait = match &error {
                        DefiLlamaError::RateLimited {
                            retry_after: Some(wait),
                        } => (*wait).min(MAX_RETRY_AFTER).max(backoff),
                        _ => backoff,
                    };
                    if matches!(error, DefiLlamaError::ProtocolNotFound(_)) {
                        slot.value = None;
                    }
                    tracing::warn!(%error, "DefiLlama refresh failed");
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
            (_, None) => Err(DefiLlamaError::Internal("empty DefiLlama cache".into())),
        }
    }

    async fn index(&self) -> Result<Snapshot<ProtocolIndex>, DefiLlamaError> {
        let fetch = async {
            let (status, body) = self.get(&["protocols"]).await?;
            ensure_success(status)?;
            parse(body, project_index).await
        };
        self.read(&self.inner.index, self.inner.config.protocols_ttl, fetch)
            .await
    }

    async fn protocol(&self, raw_slug: &str) -> Result<Snapshot<ProtocolTvl>, DefiLlamaError> {
        let slug = raw_slug.trim().to_lowercase();
        if slug.is_empty() {
            return Err(DefiLlamaError::Validation("protocol slug is empty".into()));
        }
        if !self.index().await?.data.slugs.contains(&slug) {
            return Err(DefiLlamaError::ProtocolNotFound(slug));
        }
        let slot = self.protocol_slot(&slug);
        let fetch = async {
            let (status, body) = self.get(&["protocol", &slug]).await?;
            // DefiLlama answers 400 "Protocol not found" for an unknown slug.
            if matches!(status, StatusCode::BAD_REQUEST | StatusCode::NOT_FOUND) {
                return Err(DefiLlamaError::ProtocolNotFound(slug.clone()));
            }
            ensure_success(status)?;
            let slug = slug.clone();
            parse(body, move |upstream| project_protocol(slug, upstream)).await
        };
        self.read(&slot, self.inner.config.protocol_ttl, fetch)
            .await
    }

    fn protocol_slot(&self, slug: &str) -> Arc<Mutex<Slot<ProtocolTvl>>> {
        let mut entries = self.inner.protocols.lock();
        let now = Instant::now();
        if let Some(entry) = entries.get_mut(slug) {
            entry.last_used = now;
            return entry.slot.clone();
        }
        if entries.len() >= MAX_PROTOCOL_ENTRIES {
            // A slot some request still holds stays, so its waiters keep
            // sharing one refresh.
            let idle = entries
                .iter()
                .filter(|(_, entry)| Arc::strong_count(&entry.slot) == 1)
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(slug, _)| slug.clone());
            if let Some(idle) = idle {
                entries.remove(&idle);
            }
        }
        let slot = Arc::new(Mutex::new(Slot::default()));
        entries.insert(
            slug.to_string(),
            ProtocolEntry {
                slot: slot.clone(),
                last_used: now,
            },
        );
        slot
    }

    /// Claims one request from the per-minute budget, or reports how long
    /// until the oldest claim leaves the window.
    fn claim_request(&self) -> Result<(), DefiLlamaError> {
        const WINDOW: Duration = Duration::from_secs(60);
        let mut recent = self.inner.recent_requests.lock();
        let now = Instant::now();
        while recent
            .front()
            .is_some_and(|at| now.duration_since(*at) >= WINDOW)
        {
            recent.pop_front();
        }
        if recent.len() >= self.inner.config.requests_per_minute {
            let retry_after = recent
                .front()
                .map(|at| WINDOW.saturating_sub(now.duration_since(*at)));
            return Err(DefiLlamaError::RateLimited { retry_after });
        }
        recent.push_back(now);
        Ok(())
    }

    async fn get(&self, segments: &[&str]) -> Result<(StatusCode, Vec<u8>), DefiLlamaError> {
        let mut url = self.inner.base_url.clone();
        url.path_segments_mut()
            .map_err(|_| DefiLlamaError::Internal("DefiLlama base URL has no path".into()))?
            .pop_if_empty()
            .extend(segments);
        let _download = self
            .inner
            .downloads
            .acquire()
            .await
            .map_err(|_| DefiLlamaError::Internal("DefiLlama client is closed".into()))?;
        self.claim_request()?;
        let mut response = self
            .inner
            .client
            .get(url)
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
            return Err(DefiLlamaError::RateLimited { retry_after });
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(request_error)? {
            if body.len() + chunk.len() > MAX_BODY_BYTES {
                return Err(DefiLlamaError::UpstreamData(format!(
                    "response is larger than {MAX_BODY_BYTES} bytes"
                )));
            }
            body.extend_from_slice(&chunk);
        }
        Ok((status, body))
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

fn request_error(error: reqwest::Error) -> DefiLlamaError {
    DefiLlamaError::UpstreamRequest(error.without_url().to_string())
}

fn ensure_success(status: StatusCode) -> Result<(), DefiLlamaError> {
    if status.is_success() {
        return Ok(());
    }
    Err(DefiLlamaError::UpstreamRequest(
        if status == StatusCode::PAYMENT_REQUIRED {
            "HTTP 402: the endpoint needs DefiLlama's paid API plan".to_string()
        } else {
            format!("HTTP {}", status.as_u16())
        },
    ))
}

/// Parses and projects off the async workers: a large protocol is tens of
/// megabytes of JSON, and the same runtime forwards realtime frames.
async fn parse<U, T>(
    body: Vec<u8>,
    project: impl FnOnce(U) -> T + Send + 'static,
) -> Result<T, DefiLlamaError>
where
    U: DeserializeOwned,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        serde_json::from_slice::<U>(&body)
            .map(project)
            .map_err(|error| DefiLlamaError::UpstreamData(error.to_string()))
    })
    .await
    .map_err(|error| DefiLlamaError::Internal(error.to_string()))?
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ProtocolsQuery {
    /// DefiLlama category, e.g. `Derivatives`. Case-insensitive.
    category: Option<String>,
    /// Chain the protocol is deployed on, e.g. `Arbitrum`. Case-insensitive.
    chain: Option<String>,
    /// Parent protocol slug, e.g. `hyperliquid`.
    parent: Option<String>,
    /// Comma-separated protocol slugs.
    slugs: Option<String>,
    /// Text contained in the name, slug or token symbol. Case-insensitive.
    search: Option<String>,
    limit: Option<usize>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ProtocolQuery {
    /// Adds `chainTvlHistory`, one series per chain.
    chains: Option<bool>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ProtocolsResponse<'a> {
    source: &'static str,
    source_url: &'static str,
    fetched_at: u64,
    stale: bool,
    /// Rows matching the filters, before `limit`.
    total: usize,
    protocols: Vec<&'a ProtocolSummary>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ProtocolResponse<'a> {
    source: &'static str,
    source_url: String,
    fetched_at: u64,
    stale: bool,
    protocol: &'a ProtocolInfo,
    /// Latest point of `tvlHistory`, USD.
    tvl: Option<f64>,
    chain_tvls: &'a BTreeMap<String, f64>,
    extra_tvls: &'a BTreeMap<String, f64>,
    tvl_history: &'a [TvlPoint],
    #[serde(skip_serializing_if = "Option::is_none")]
    chain_tvl_history: Option<&'a BTreeMap<String, Vec<TvlPoint>>>,
}

fn filter_value(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_lowercase())
        .filter(|value| !value.is_empty())
}

fn cacheable(body: impl Serialize) -> Response {
    let mut response = Json(body).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(CLIENT_CACHE_CONTROL),
    );
    response
}

async fn list_protocols(
    State(service): State<DefiLlamaService>,
    query: Result<Query<ProtocolsQuery>, QueryRejection>,
) -> Result<Response, DefiLlamaError> {
    let Query(query) = query.map_err(|error| DefiLlamaError::Validation(error.body_text()))?;
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(DefiLlamaError::Validation(format!(
            "limit must be between 1 and {MAX_LIMIT}"
        )));
    }
    let category = filter_value(query.category);
    let chain = filter_value(query.chain);
    let parent = filter_value(query.parent);
    let search = filter_value(query.search);
    let slugs: Option<HashSet<String>> = filter_value(query.slugs).map(|slugs| {
        slugs
            .split(',')
            .map(|slug| slug.trim().to_string())
            .filter(|slug| !slug.is_empty())
            .collect()
    });

    let index = service.index().await?;
    let matches = |row: &&ProtocolSummary| {
        let is = |wanted: &Option<String>, actual: Option<&str>| {
            wanted
                .as_deref()
                .is_none_or(|wanted| actual.is_some_and(|actual| actual.to_lowercase() == wanted))
        };
        is(&category, row.category.as_deref())
            && is(&parent, row.parent_slug.as_deref())
            && chain.as_deref().is_none_or(|wanted| {
                row.chains
                    .iter()
                    .any(|chain| chain.to_lowercase() == wanted)
            })
            && slugs.as_ref().is_none_or(|slugs| slugs.contains(&row.slug))
            && search.as_deref().is_none_or(|text| {
                row.slug.contains(text)
                    || row.name.to_lowercase().contains(text)
                    || row
                        .symbol
                        .as_deref()
                        .is_some_and(|symbol| symbol.to_lowercase().contains(text))
            })
    };
    let matched: Vec<&ProtocolSummary> = index.data.rows.iter().filter(matches).collect();
    Ok(cacheable(ProtocolsResponse {
        source: SOURCE,
        source_url: SITE_URL,
        fetched_at: index.fetched_at,
        stale: index.stale,
        total: matched.len(),
        protocols: matched.into_iter().take(limit).collect(),
    }))
}

async fn get_protocol(
    State(service): State<DefiLlamaService>,
    Path(slug): Path<String>,
    query: Result<Query<ProtocolQuery>, QueryRejection>,
) -> Result<Response, DefiLlamaError> {
    let Query(query) = query.map_err(|error| DefiLlamaError::Validation(error.body_text()))?;
    let protocol = service.protocol(&slug).await?;
    let data = &protocol.data;
    Ok(cacheable(ProtocolResponse {
        source: SOURCE,
        source_url: format!("{SITE_URL}/protocol/{}", data.info.slug),
        fetched_at: protocol.fetched_at,
        stale: protocol.stale,
        protocol: &data.info,
        tvl: data.history.last().map(|point| point.1),
        chain_tvls: &data.chain_tvls,
        extra_tvls: &data.extra_tvls,
        tvl_history: &data.history,
        chain_tvl_history: query.chains.unwrap_or(false).then_some(&data.chain_history),
    }))
}

/// Routes carry their own state, so they merge into the main router as is.
pub fn router(service: DefiLlamaService) -> Router {
    Router::new()
        .route("/v1/defillama/protocols", get(list_protocols))
        .route("/v1/defillama/protocol/:slug", get(get_protocol))
        .with_state(service)
        // The full protocol list is about 3 MB of JSON and nothing in front of
        // this server compresses.
        .layer(CompressionLayer::new())
}
