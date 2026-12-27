//! Cached read-through proxy for the Ethos API v2.
//!
//! Upstream reference: https://developers.ethos.network/api-documentation/api-v2
//! (OpenAPI 3.1 at https://api.ethos.network/docs/openapi.json). Base URL
//! `https://api.ethos.network/api/v2`, public reads need no key.
//!
//! Two layers, like the DefiLlama module:
//! - recipes (`/v1/ethos/markets`, `/v1/ethos/markets/{id}/candles`, ...):
//!   upstream responses projected onto chart and table fields, amounts as
//!   decimal WHUF instead of wei strings, times as epoch milliseconds;
//! - `/v1/ethos/raw/{path}`: Ethos' own JSON, unchanged, for an allowlist of
//!   public read endpoints, so the frontend can reach anything the recipes do
//!   not cover through the same cache and budget.
//!
//! [`tokens`] has the accounts behind a coin.
//!
//! Observed on 2026-12-20:
//! - Cloudflare answers 403 to a request without a User-Agent.
//! - Requests without `X-Ethos-Client` share one strict anonymous rate limit;
//!   no rate-limit headers are returned, so the budget here is our own.
//! - Live markets are the v2 ones (53), priced in WHUF (18 decimals).
//!   `volume*Credits` is WHUF paid in and out by trades. The 243 v1 markets
//!   (ETH, `/markets`) have had no volume for months and are only reachable
//!   through `raw`.
//! - `price-history` keeps at most the newest 1,001 buckets of a request.

use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    extract::{rejection::QueryRejection, Path, Query, State},
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{
    exchanges::traits::ExchangeError,
    proxy_cache::{self, now_ms, Downloads, Policy, RefreshError},
    sources,
};

pub mod tokens;

const DEFAULT_BASE_URL: &str = "https://api.ethos.network/api/v2";
const DEFAULT_CLIENT_NAME: &str = concat!("ferris-market-data-backend@", env!("CARGO_PKG_VERSION"));
const SOURCE: &str = "ethos";
const SITE_URL: &str = "https://app.ethos.network";

const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;
/// A failed refresh keeps serving the last good value, flagged `stale`, for at
/// most this long.
const MAX_STALE: Duration = Duration::from_secs(3600);
/// Cached upstream responses kept in memory; the least recently used is dropped.
const MAX_CACHE_ENTRIES: usize = 2048;
const UPSTREAM_CONCURRENCY: usize = 4;
/// Pages of 100 read when listing every v2 market (53 on 2026-12-20).
const MAX_MARKET_PAGES: usize = 20;
const CLIENT_CACHE_CONTROL: &str = "public, max-age=15";
const MAX_RAW_QUERY_BYTES: usize = 2048;

const TTL_MARKETS: Duration = Duration::from_secs(30);
const TTL_TRADES: Duration = Duration::from_secs(15);
const TTL_CANDLES_FINE: Duration = Duration::from_secs(15);
const TTL_CANDLES: Duration = Duration::from_secs(60);
const TTL_PRICES: Duration = Duration::from_secs(60);
const TTL_USERS: Duration = Duration::from_secs(300);
const TTL_SLOW: Duration = Duration::from_secs(600);

/// First path segment of every upstream endpoint `raw` may read. All are
/// public `GET`s; Ferris sends no credentials, so nothing user-private can be
/// read through it either way.
const RAW_ALLOWED: &[&str] = &[
    "activities",
    "apps",
    "categories",
    "chains",
    "endorsements",
    "event-markers",
    "exchange-rates",
    "human-verification",
    "internal",
    "invitations",
    "karma",
    "markets",
    "markets-v2",
    "nfts",
    "profiles",
    "replies",
    "reviews",
    "score",
    "slash",
    "stats",
    "user",
    "users",
    "votes",
    "vouches",
    "whuffies",
    "xp",
];
/// `internal/*` is otherwise undocumented churn; only these are exposed.
const RAW_INTERNAL_ALLOWED: &[&str] = &["users", "trending-users", "trending-news"];

/// Lower bound of each credibility level, as published in the Ethos
/// whitepaper (2026-11). Used to label scores and the distribution.
const LEVELS: [(&str, u32); 10] = [
    ("untrusted", 0),
    ("questionable", 800),
    ("neutral", 1200),
    ("known", 1400),
    ("established", 1600),
    ("reputable", 1800),
    ("exemplary", 2000),
    ("distinguished", 2200),
    ("revered", 2400),
    ("renowned", 2600),
];

#[derive(Debug, Clone)]
pub struct EthosConfig {
    pub base_url: String,
    /// The operator switched Ethos off (`SOURCES_OFF`).
    pub off: bool,
    /// Sent as `X-Ethos-Client`, which gives this server its own rate limit.
    pub client_name: String,
    /// Upstream requests allowed in any 60 seconds; our own ceiling.
    pub requests_per_minute: usize,
    /// Wait after a failed refresh before the same key is tried again.
    pub failure_backoff: Duration,
    pub request_timeout: Duration,
}

impl Default for EthosConfig {
    fn default() -> Self {
        Self {
            base_url: DEFAULT_BASE_URL.to_string(),
            off: false,
            client_name: DEFAULT_CLIENT_NAME.to_string(),
            requests_per_minute: 120,
            failure_backoff: Duration::from_secs(10),
            request_timeout: Duration::from_secs(15),
        }
    }
}

impl EthosConfig {
    pub fn from_env() -> Result<Self, EthosError> {
        let mut config = Self {
            off: sources::is_off(SOURCE),
            ..Self::default()
        };
        if let Ok(base_url) = std::env::var("ETHOS_BASE_URL") {
            config.base_url = base_url;
        }
        if let Ok(name) = std::env::var("ETHOS_CLIENT_NAME") {
            config.client_name = name.trim().to_string();
        }
        if let Ok(value) = std::env::var("ETHOS_REQUESTS_PER_MINUTE") {
            config.requests_per_minute =
                value
                    .trim()
                    .parse()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or_else(|| {
                        EthosError::Internal(format!(
                            "invalid ETHOS_REQUESTS_PER_MINUTE value: {value}"
                        ))
                    })?;
        }
        Ok(config)
    }
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum EthosError {
    #[error("{0}")]
    Validation(String),
    #[error("{0}")]
    NotFound(String),
    #[error("no Ethos account is known for `{0}`")]
    TokenNotMapped(String),
    #[error("Exchange '{0}' is not supported")]
    InvalidExchange(String),
    #[error("the exchange's markets could not be read: {0}")]
    Exchange(String),
    #[error("Ethos is switched off on this server")]
    SourceOff,
    #[error("Ethos request budget is exhausted")]
    RateLimited { retry_after: Option<Duration> },
    #[error("Ethos request failed: {0}")]
    UpstreamRequest(String),
    #[error("Ethos returned unexpected data: {0}")]
    UpstreamData(String),
    #[error("{0}")]
    Internal(String),
}

impl RefreshError for EthosError {
    fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::RateLimited { retry_after } => *retry_after,
            _ => None,
        }
    }

    fn is_definitive(&self) -> bool {
        matches!(self, Self::Validation(_) | Self::NotFound(_))
    }

    fn internal(message: String) -> Self {
        Self::Internal(message)
    }
}

impl From<ExchangeError> for EthosError {
    fn from(error: ExchangeError) -> Self {
        match error {
            ExchangeError::BadSymbol(message) => Self::Validation(message),
            error => Self::Exchange(error.to_string()),
        }
    }
}

impl IntoResponse for EthosError {
    fn into_response(self) -> Response {
        let (status, code) = match &self {
            Self::Validation(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
            Self::NotFound(_) => (StatusCode::NOT_FOUND, "NOT_FOUND"),
            Self::TokenNotMapped(_) => (StatusCode::NOT_FOUND, "TOKEN_NOT_MAPPED"),
            Self::InvalidExchange(_) => (StatusCode::UNPROCESSABLE_ENTITY, "INVALID_EXCHANGE"),
            Self::SourceOff => (StatusCode::SERVICE_UNAVAILABLE, "SOURCE_OFF"),
            Self::RateLimited { .. } => (StatusCode::SERVICE_UNAVAILABLE, "UPSTREAM_RATE_LIMITED"),
            Self::UpstreamRequest(_) | Self::Exchange(_) => {
                (StatusCode::BAD_GATEWAY, "UPSTREAM_REQUEST_FAILED")
            }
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

// ---------------------------------------------------------------------------
// Cache

type Slot = proxy_cache::Slot<Value, EthosError>;
type Snapshot = proxy_cache::Snapshot<Value>;

struct Entry {
    slot: Arc<Slot>,
    last_used: Instant,
}

struct Inner {
    client: reqwest::Client,
    base_url: reqwest::Url,
    config: EthosConfig,
    downloads: Downloads,
    recent_requests: parking_lot::Mutex<VecDeque<Instant>>,
    cache: parking_lot::Mutex<HashMap<String, Entry>>,
}

#[derive(Clone)]
pub struct EthosService {
    inner: Arc<Inner>,
}

impl EthosService {
    pub fn from_env() -> Result<Self, EthosError> {
        Self::new(EthosConfig::from_env()?)
    }

    pub fn new(config: EthosConfig) -> Result<Self, EthosError> {
        let base_url = reqwest::Url::parse(config.base_url.trim())
            .ok()
            .filter(|url| !url.cannot_be_a_base())
            .ok_or_else(|| EthosError::Internal("ETHOS_BASE_URL is not a valid URL".into()))?;
        let client_name = HeaderValue::from_str(&config.client_name)
            .map_err(|_| EthosError::Internal("ETHOS_CLIENT_NAME is not a valid header".into()))?;
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("x-ethos-client", client_name);
        let client = reqwest::Client::builder()
            // Cloudflare in front of Ethos refuses requests without one.
            .user_agent(concat!(
                "ferris-market-data-backend/",
                env!("CARGO_PKG_VERSION")
            ))
            .default_headers(headers)
            .timeout(config.request_timeout)
            .build()
            .map_err(|error| EthosError::Internal(error.to_string()))?;
        Ok(Self {
            inner: Arc::new(Inner {
                client,
                base_url,
                downloads: Downloads::new(UPSTREAM_CONCURRENCY, config.request_timeout),
                config,
                recent_requests: parking_lot::Mutex::new(VecDeque::new()),
                cache: parking_lot::Mutex::new(HashMap::new()),
            }),
        })
    }

    fn slot(&self, key: &str) -> Arc<Slot> {
        let mut entries = self.inner.cache.lock();
        let now = Instant::now();
        if let Some(entry) = entries.get_mut(key) {
            entry.last_used = now;
            return entry.slot.clone();
        }
        if entries.len() >= MAX_CACHE_ENTRIES {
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

    /// Returns the cached value for `key`, refreshing it when its TTL has
    /// passed. Concurrent callers of one key share one refresh.
    async fn cached<F>(
        &self,
        key: &str,
        ttl: Duration,
        fetch: impl FnOnce() -> F,
    ) -> Result<Snapshot, EthosError>
    where
        F: Future<Output = Result<Value, EthosError>> + Send + 'static,
    {
        // Every request of every route comes through here.
        if self.inner.config.off {
            return Err(EthosError::SourceOff);
        }
        let policy = Policy {
            source: "Ethos",
            ttl,
            failure_backoff: self.inner.config.failure_backoff,
            max_stale: MAX_STALE,
        };
        let slot = self.slot(key);
        proxy_cache::read(&slot, &self.inner.downloads, policy, key, fetch).await
    }

    /// One cached upstream `GET`. The key is the path and the sorted query.
    async fn get(
        &self,
        segments: &[&str],
        query: &[(&str, String)],
        ttl: Duration,
    ) -> Result<Snapshot, EthosError> {
        let mut sorted: Vec<_> = query.to_vec();
        sorted.sort();
        let key = format!(
            "/{}?{}",
            segments.join("/"),
            sorted
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join("&")
        );
        self.cached(&key, ttl, || {
            let (service, url) = (self.clone(), self.url(segments, &sorted));
            async move { service.request(url?).await }
        })
        .await
    }

    fn claim_request(&self) -> Result<(), EthosError> {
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
            return Err(EthosError::RateLimited { retry_after });
        }
        recent.push_back(now);
        Ok(())
    }

    fn url(&self, segments: &[&str], query: &[(&str, String)]) -> Result<reqwest::Url, EthosError> {
        let mut url = self.inner.base_url.clone();
        url.path_segments_mut()
            .map_err(|_| EthosError::Internal("Ethos base URL has no path".into()))?
            .pop_if_empty()
            .extend(segments);
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        Ok(url)
    }

    /// One uncached upstream `GET`, with Ethos' error body mapped to ours.
    async fn request(&self, url: reqwest::Url) -> Result<Value, EthosError> {
        self.claim_request()?;
        let mut response = self
            .inner
            .client
            .get(url)
            .send()
            .await
            .map_err(request_error)?;
        let status = response.status();
        let retry_after = response
            .headers()
            .get(header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.trim().parse().ok())
            .map(Duration::from_secs);
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(request_error)? {
            if body.len() + chunk.len() > MAX_BODY_BYTES {
                return Err(EthosError::UpstreamData(format!(
                    "response is larger than {MAX_BODY_BYTES} bytes"
                )));
            }
            body.extend_from_slice(&chunk);
        }
        let parsed: Option<Value> = serde_json::from_slice(&body).ok();
        if status.is_success() {
            return parsed.ok_or_else(|| EthosError::UpstreamData("body is not JSON".into()));
        }
        // Ethos errors look like {"message", "code", "data": {"code", ...}}.
        let message = parsed
            .as_ref()
            .and_then(|body| body["message"].as_str())
            .unwrap_or("")
            .to_string();
        let detail = parsed
            .as_ref()
            .and_then(|body| body["data"]["code"].as_str())
            .unwrap_or("");
        Err(match status {
            StatusCode::NOT_FOUND => EthosError::NotFound(if message.is_empty() {
                "not found on Ethos".into()
            } else {
                message
            }),
            StatusCode::BAD_REQUEST => {
                EthosError::Validation(format!("Ethos rejected the request: {message}"))
            }
            // A search Ethos gave up on, not a rate limit.
            StatusCode::TOO_MANY_REQUESTS if detail == "SEARCH_TIMED_OUT" => {
                EthosError::Validation(message)
            }
            StatusCode::TOO_MANY_REQUESTS => EthosError::RateLimited { retry_after },
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => EthosError::UpstreamRequest(
                format!("HTTP {}: not a public endpoint", status.as_u16()),
            ),
            _ => EthosError::UpstreamRequest(format!("HTTP {}", status.as_u16())),
        })
    }

    /// Every v2 market, in Ethos' default order, as one cached array.
    async fn all_markets(&self) -> Result<Snapshot, EthosError> {
        self.cached("markets-v2:all", TTL_MARKETS, || {
            let service = self.clone();
            async move { service.fetch_all_markets().await }
        })
        .await
    }

    async fn fetch_all_markets(&self) -> Result<Value, EthosError> {
        let mut rows = Vec::new();
        let mut cursor: Option<u64> = None;
        for _ in 0..MAX_MARKET_PAGES {
            let mut query = vec![("limit", "100".to_string())];
            if let Some(cursor) = cursor {
                query.push(("cursor", cursor.to_string()));
            }
            let page = self.request(self.url(&["markets-v2"], &query)?).await?;
            rows.extend(
                page["values"]
                    .as_array()
                    .ok_or_else(|| EthosError::UpstreamData("markets-v2 has no values".into()))?
                    .iter()
                    .cloned(),
            );
            match page["nextCursor"].as_u64() {
                Some(next) if Some(next) != cursor => cursor = Some(next),
                _ => break,
            }
        }
        Ok(Value::Array(rows))
    }

    async fn whuf_usd(&self) -> Option<f64> {
        let snapshot = self
            .get(&["exchange-rates", "whuf-price-in-usd"], &[], TTL_PRICES)
            .await
            .ok()?;
        snapshot.data["price"].as_f64()
    }

    /// Looks a user up by any userkey Ethos documents, plus `x:{handle}`.
    async fn user(&self, userkey: &str) -> Result<Snapshot, EthosError> {
        let userkey = userkey.trim();
        let (kind, rest) = userkey.split_once(':').ok_or_else(|| {
            EthosError::Validation(format!("`{userkey}` is not an Ethos userkey"))
        })?;
        let path: Vec<&str> = match (kind, rest) {
            ("profileId", id) => vec!["user", "by", "profile-id", id],
            ("address", address) => vec!["user", "by", "address", address],
            ("x", handle) => vec!["user", "by", "x", handle],
            ("service", rest) => match rest.split_once(':') {
                Some(("x.com", rest)) => vec![
                    "user",
                    "by",
                    "x",
                    rest.strip_prefix("username:").unwrap_or(rest),
                ],
                Some(("discord", id)) => vec!["user", "by", "discord", id],
                Some(("farcaster", id)) => vec!["user", "by", "farcaster", id],
                Some(("telegram", id)) => vec!["user", "by", "telegram", id],
                _ => vec!["internal", "users", userkey],
            },
            _ => {
                return Err(EthosError::Validation(format!(
                    "`{userkey}` is not an Ethos userkey"
                )))
            }
        };
        if path.last().is_none_or(|last| last.is_empty()) {
            return Err(EthosError::Validation(format!("`{userkey}` is incomplete")));
        }
        let mut snapshot = self.get(&path, &[], TTL_USERS).await?;
        // `internal/users` wraps the user.
        if snapshot.data.get("user").is_some_and(Value::is_object) {
            snapshot.data = Arc::new(snapshot.data["user"].clone());
        }
        if snapshot.data.is_null() {
            return Err(EthosError::NotFound(format!(
                "no Ethos user for `{userkey}`"
            )));
        }
        Ok(snapshot)
    }
}

fn request_error(error: reqwest::Error) -> EthosError {
    EthosError::UpstreamRequest(error.without_url().to_string())
}

// ---------------------------------------------------------------------------
// Projections. Upstream rows are read leniently: a missing or odd field is
// `null`, never a failed response.

/// A wei amount (decimal string or number, may be negative) in whole tokens.
fn wei(value: &Value) -> Option<f64> {
    let raw = match value {
        Value::String(text) => text.trim().parse::<i128>().ok()? as f64,
        Value::Number(number) => number.as_f64()?,
        _ => return None,
    };
    Some(raw / 1e18).filter(|v| v.is_finite())
}

fn iso_ms(value: &Value) -> Option<u64> {
    let text = value.as_str()?;
    let time = chrono::DateTime::parse_from_rfc3339(text).ok()?;
    u64::try_from(time.timestamp_millis()).ok()
}

fn ms_iso(ms: u64) -> Option<String> {
    chrono::DateTime::from_timestamp_millis(i64::try_from(ms).ok()?)
        .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}

fn level(score: f64) -> &'static str {
    LEVELS
        .iter()
        .rev()
        .find(|(_, min)| score >= f64::from(*min))
        .map_or("untrusted", |(name, _)| name)
}

fn user_key(user: &Value) -> Option<String> {
    if let Some(id) = user["profileId"].as_u64() {
        return Some(format!("profileId:{id}"));
    }
    user["userkeys"]
        .as_array()?
        .iter()
        .filter_map(Value::as_str)
        .find(|key| !key.contains(":username:"))
        .map(str::to_string)
}

/// The slim user every recipe embeds.
fn project_user(user: &Value) -> Value {
    if !user.is_object() {
        return Value::Null;
    }
    let score = user["score"].as_f64();
    let reviews = &user["stats"]["review"]["received"];
    let mut row = json!({
        "userkey": user_key(user),
        "profileId": user["profileId"],
        "displayName": user["displayName"],
        "username": user["username"],
        "avatarUrl": user["avatarUrl"],
        "score": score,
        "level": score.map(level),
        "humanVerified": user["humanVerificationStatus"].as_str() == Some("VERIFIED"),
        "profileUrl": user["links"]["profile"],
    });
    if reviews.is_object() {
        row["reviews"] = json!({
            "positive": reviews["positive"],
            "neutral": reviews["neutral"],
            "negative": reviews["negative"],
        });
    }
    row
}

/// A fuller user for the user endpoint.
fn project_user_detail(user: &Value) -> Value {
    let mut row = project_user(user);
    if row.is_null() {
        return row;
    }
    row["description"] = user["description"].clone();
    row["status"] = user["status"].clone();
    row["xpTotal"] = user["xpTotal"].clone();
    row["xpStreakDays"] = user["xpStreakDays"].clone();
    row["influenceFactor"] = user["influenceFactor"].clone();
    row["influenceFactorPercentile"] = user["influenceFactorPercentile"].clone();
    row["userkeys"] = user["userkeys"].clone();
    row["scoreBreakdownUrl"] = user["links"]["scoreBreakdown"].clone();
    row["whufHoldings"] = json!(wei(&user["stats"]["holdingsWei"]));
    let vouches: Vec<Value> = user["stats"]["vouchTotals"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|total| {
            let decimals = total["token"]["decimals"].as_i64().unwrap_or(18);
            let scale = |value: &Value| wei(value).map(|v| v * 10f64.powi(18 - decimals as i32));
            json!({
                "token": total["token"]["id"],
                "givenCount": total["count"]["given"],
                "receivedCount": total["count"]["received"],
                "givenAmount": scale(&total["balance"]["given"]),
                "receivedAmount": scale(&total["balance"]["received"]),
            })
        })
        .collect();
    row["vouches"] = Value::Array(vouches);
    row
}

fn project_market(market: &Value) -> Option<Value> {
    let id = market["marketOnchainId"].as_u64()?;
    let mut row = json!({
        "id": id,
        "subject": project_user(&market["subject"]),
        "trustPrice": wei(&market["trustPrice"]),
        "distrustPrice": wei(&market["distrustPrice"]),
        "trustSupply": wei(&market["trustSupply"]),
        "distrustSupply": wei(&market["distrustSupply"]),
        "backing": wei(&market["poolBacking"]),
        "volume24h": wei(&market["volume24hCredits"]),
        "volumeTotal": wei(&market["volumeTotalCredits"]),
        "priceChange24h": market["priceChange24hPercent"].as_f64(),
        "createdAt": iso_ms(&market["createdAt"]),
        "creatorAddress": market["creatorAddress"],
    });
    for key in ["pricingContract", "trustToken", "distrustToken"] {
        if market.get(key).is_some() {
            row[key] = market[key].clone();
        }
    }
    Some(row)
}

fn project_trade(trade: &Value) -> Option<Value> {
    let amount = wei(&trade["paymentAmount"]);
    let shares = wei(&trade["tokenAmount"]);
    let mut row = json!({
        "id": trade["id"].as_u64()?,
        "timestamp": iso_ms(&trade["createdAt"]),
        "type": trade["type"].as_str().map(str::to_lowercase),
        "side": side(&trade["isPositive"]),
        "amount": amount,
        "shares": shares,
        "price": match (amount, shares) {
            (Some(a), Some(s)) if s > 0.0 => Some(a / s),
            _ => None,
        },
        "traderAddress": trade["traderAddress"],
        "trader": project_user(&trade["trader"]),
    });
    if trade["market"].is_object() {
        row["market"] = json!({
            "id": trade["market"]["marketOnchainId"],
            "subject": project_user(&trade["market"]["subject"]),
        });
    }
    Some(row)
}

fn side(is_positive: &Value) -> Value {
    match is_positive.as_bool() {
        Some(true) => json!("trust"),
        Some(false) => json!("distrust"),
        None => Value::Null,
    }
}

// ---------------------------------------------------------------------------
// Responses

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Envelope<T: Serialize> {
    source: &'static str,
    source_url: String,
    fetched_at: u64,
    stale: bool,
    #[serde(flatten)]
    body: T,
}

fn respond<T: Serialize>(source_url: String, snapshots: &[&Snapshot], body: T) -> Response {
    let fetched_at = snapshots
        .iter()
        .map(|s| s.fetched_at)
        .min()
        .unwrap_or_else(now_ms);
    let stale = snapshots.iter().any(|s| s.stale);
    let mut response = Json(Envelope {
        source: SOURCE,
        source_url,
        fetched_at,
        stale,
        body,
    })
    .into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        proxy_cache::cache_control(CLIENT_CACHE_CONTROL, stale),
    );
    response
}

fn query<T>(query: Result<Query<T>, QueryRejection>) -> Result<T, EthosError> {
    query
        .map(|Query(query)| query)
        .map_err(|error| EthosError::Validation(error.body_text()))
}

fn check_limit(limit: Option<usize>, default: usize, max: usize) -> Result<usize, EthosError> {
    let limit = limit.unwrap_or(default);
    if (1..=max).contains(&limit) {
        Ok(limit)
    } else {
        Err(EthosError::Validation(format!(
            "limit must be between 1 and {max}"
        )))
    }
}

fn market_id(raw: &str) -> Result<u64, EthosError> {
    raw.trim()
        .parse()
        .ok()
        .filter(|id| *id > 0)
        .ok_or_else(|| EthosError::Validation(format!("`{raw}` is not a market id")))
}

fn values(snapshot: &Snapshot) -> &[Value] {
    snapshot.data["values"]
        .as_array()
        .map_or(&[], Vec::as_slice)
}

// ---------------------------------------------------------------------------
// Handlers

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct MarketsQuery {
    /// `volume24h` (default), `volumeTotal`, `backing`, `priceChange24h`,
    /// `trustPrice`, `createdAt`, `score`.
    sort: Option<String>,
    /// `desc` (default) or `asc`.
    order: Option<String>,
    /// Text in the subject's display name or username. Case-insensitive.
    search: Option<String>,
    limit: Option<usize>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MarketsBody {
    whuf_usd: Option<f64>,
    summary: Value,
    total: usize,
    markets: Vec<Value>,
}

async fn list_markets(
    State(service): State<EthosService>,
    raw: Result<Query<MarketsQuery>, QueryRejection>,
) -> Result<Response, EthosError> {
    let params = query(raw)?;
    let limit = check_limit(params.limit, 100, 1000)?;
    let sort = params.sort.as_deref().unwrap_or("volume24h");
    let key: fn(&Value) -> Option<f64> = match sort {
        "volume24h" => |m| m["volume24h"].as_f64(),
        "volumeTotal" => |m| m["volumeTotal"].as_f64(),
        "backing" => |m| m["backing"].as_f64(),
        "priceChange24h" => |m| m["priceChange24h"].as_f64(),
        "trustPrice" => |m| m["trustPrice"].as_f64(),
        "createdAt" => |m| m["createdAt"].as_f64(),
        "score" => |m| m["subject"]["score"].as_f64(),
        other => return Err(EthosError::Validation(format!("unknown sort `{other}`"))),
    };
    let ascending = match params.order.as_deref().unwrap_or("desc") {
        "desc" => false,
        "asc" => true,
        other => return Err(EthosError::Validation(format!("unknown order `{other}`"))),
    };
    let search = params
        .search
        .map(|text| text.trim().to_lowercase())
        .filter(|text| !text.is_empty());

    let (markets, whuf_usd) = tokio::join!(service.all_markets(), service.whuf_usd());
    let markets = markets?;
    let all: Vec<Value> = markets
        .data
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(project_market)
        .collect();
    let sum = |field: &str| all.iter().filter_map(|m| m[field].as_f64()).sum::<f64>();
    let summary = json!({
        "markets": all.len(),
        "backing": sum("backing"),
        "volume24h": sum("volume24h"),
        "volumeTotal": sum("volumeTotal"),
    });
    let mut matched: Vec<Value> = all
        .into_iter()
        .filter(|m| {
            search.as_deref().is_none_or(|text| {
                ["displayName", "username"].iter().any(|field| {
                    m["subject"][field]
                        .as_str()
                        .is_some_and(|value| value.to_lowercase().contains(text))
                })
            })
        })
        .collect();
    // Rows without the sort value go last either way.
    matched.sort_by(|a, b| match (key(a), key(b)) {
        (Some(a), Some(b)) if ascending => a.total_cmp(&b),
        (Some(a), Some(b)) => b.total_cmp(&a),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    });
    let total = matched.len();
    matched.truncate(limit);
    Ok(respond(
        format!("{SITE_URL}/markets"),
        &[&markets],
        MarketsBody {
            whuf_usd,
            summary,
            total,
            markets: matched,
        },
    ))
}

async fn get_market(
    State(service): State<EthosService>,
    Path(id): Path<String>,
) -> Result<Response, EthosError> {
    let id = market_id(&id)?.to_string();
    let market_path = ["markets-v2", id.as_str()];
    let count_path = ["markets-v2", id.as_str(), "holder-count"];
    let (market, holders, whuf_usd) = tokio::join!(
        service.get(&market_path, &[], TTL_MARKETS),
        service.get(&count_path, &[], TTL_MARKETS),
        service.whuf_usd(),
    );
    let market = market?;
    let mut row = project_market(&market.data)
        .ok_or_else(|| EthosError::UpstreamData("market has no marketOnchainId".into()))?;
    let mut used = vec![&market];
    if let Ok(holders) = &holders {
        row["holderCount"] = holders.data["count"].clone();
        used.push(holders);
    }
    let url = row["subject"]["profileUrl"]
        .as_str()
        .map_or_else(|| format!("{SITE_URL}/markets"), str::to_string);
    Ok(respond(
        url,
        &used,
        json!({"whufUsd": whuf_usd, "market": row}),
    ))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CandlesQuery {
    /// `1m`, `5m`, `15m`, `1h` (default), `1d`, `1w`, `1mo`, `1y`.
    interval: Option<String>,
    /// `trust` (default) or `distrust`.
    side: Option<String>,
    /// Inclusive bounds, milliseconds since the epoch.
    since: Option<u64>,
    until: Option<u64>,
}

async fn market_candles(
    State(service): State<EthosService>,
    Path(id): Path<String>,
    raw: Result<Query<CandlesQuery>, QueryRejection>,
) -> Result<Response, EthosError> {
    let id = market_id(&id)?.to_string();
    let params = query(raw)?;
    let interval = params.interval.unwrap_or_else(|| "1h".into());
    let ttl = match interval.as_str() {
        "1m" | "5m" | "15m" => TTL_CANDLES_FINE,
        "1h" | "1d" | "1w" | "1mo" | "1y" => TTL_CANDLES,
        other => {
            return Err(EthosError::Validation(format!(
                "unknown interval `{other}`"
            )))
        }
    };
    let side = params.side.unwrap_or_else(|| "trust".into());
    if side != "trust" && side != "distrust" {
        return Err(EthosError::Validation(format!("unknown side `{side}`")));
    }
    let mut upstream_query = vec![("duration", interval.clone()), ("side", side.clone())];
    for (name, ms) in [("from", params.since), ("to", params.until)] {
        if let Some(ms) = ms {
            let iso = ms_iso(ms).ok_or_else(|| EthosError::Validation(format!("bad {name}")))?;
            upstream_query.push((name, iso));
        }
    }
    let history = service
        .get(&["markets-v2", &id, "price-history"], &upstream_query, ttl)
        .await?;
    let candles: Vec<Value> = values(&history)
        .iter()
        .filter_map(|bucket| {
            let price = |key: &str| bucket[key].as_f64();
            Some(json!([
                iso_ms(&bucket["timeBucket"])?,
                price("open")?,
                price("high")?,
                price("low")?,
                price("close")?,
                null
            ]))
        })
        .collect();
    Ok(respond(
        format!("{SITE_URL}/markets"),
        &[&history],
        json!({
            "marketId": id.parse::<u64>().ok(),
            "interval": interval,
            "side": side,
            "unit": "WHUF",
            "candles": candles,
        }),
    ))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TradesQuery {
    limit: Option<usize>,
    /// `nextCursor` of the previous page.
    cursor: Option<u64>,
    /// Market trades only: one trader's address.
    trader: Option<String>,
    /// Global trades only: least trader score.
    min_score: Option<u32>,
}

async fn trades_page(
    service: &EthosService,
    segments: &[&str],
    params: TradesQuery,
    extra: Vec<(&'static str, String)>,
) -> Result<Response, EthosError> {
    let limit = check_limit(params.limit, 50, 100)?;
    let mut upstream_query = vec![("limit", limit.to_string())];
    upstream_query.extend(extra);
    if let Some(cursor) = params.cursor {
        upstream_query.push(("cursor", cursor.to_string()));
    }
    let page = service.get(segments, &upstream_query, TTL_TRADES).await?;
    let trades: Vec<Value> = values(&page).iter().filter_map(project_trade).collect();
    Ok(respond(
        format!("{SITE_URL}/markets"),
        &[&page],
        json!({"unit": "WHUF", "nextCursor": page.data["nextCursor"], "trades": trades}),
    ))
}

async fn market_trades(
    State(service): State<EthosService>,
    Path(id): Path<String>,
    raw: Result<Query<TradesQuery>, QueryRejection>,
) -> Result<Response, EthosError> {
    let id = market_id(&id)?.to_string();
    let mut params = query(raw)?;
    if params.min_score.is_some() {
        return Err(EthosError::Validation(
            "minScore applies to /v1/ethos/trades only".into(),
        ));
    }
    let extra = params
        .trader
        .take()
        .map(|t| ("traderAddress", t))
        .into_iter()
        .collect();
    trades_page(
        &service,
        &["markets-v2", &id, "trade-history"],
        params,
        extra,
    )
    .await
}

async fn all_trades(
    State(service): State<EthosService>,
    raw: Result<Query<TradesQuery>, QueryRejection>,
) -> Result<Response, EthosError> {
    let mut params = query(raw)?;
    if params.trader.is_some() {
        return Err(EthosError::Validation(
            "trader applies to market trades only".into(),
        ));
    }
    let extra = params
        .min_score
        .take()
        .map(|s| ("minScore", s.to_string()))
        .into_iter()
        .collect();
    trades_page(
        &service,
        &["markets-v2", "all-trade-history"],
        params,
        extra,
    )
    .await
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct HoldersQuery {
    side: Option<String>,
    limit: Option<usize>,
    cursor: Option<u64>,
}

async fn market_holders(
    State(service): State<EthosService>,
    Path(id): Path<String>,
    raw: Result<Query<HoldersQuery>, QueryRejection>,
) -> Result<Response, EthosError> {
    let id = market_id(&id)?.to_string();
    let params = query(raw)?;
    let limit = check_limit(params.limit, 50, 100)?;
    let mut upstream_query = vec![("limit", limit.to_string())];
    if let Some(side) = params.side {
        if side != "trust" && side != "distrust" {
            return Err(EthosError::Validation(format!("unknown side `{side}`")));
        }
        upstream_query.push(("side", side));
    }
    if let Some(cursor) = params.cursor {
        upstream_query.push(("cursor", cursor.to_string()));
    }
    let page = service
        .get(
            &["markets-v2", &id, "holders"],
            &upstream_query,
            TTL_MARKETS,
        )
        .await?;
    let holders: Vec<Value> = values(&page)
        .iter()
        .map(|holder| {
            json!({
                "traderAddress": holder["traderAddress"],
                "trader": project_user(&holder["trader"]),
                "side": side(&holder["isPositive"]),
                "shares": wei(&holder["balance"]),
                "firstTradeAt": iso_ms(&holder["firstTradeAt"]),
            })
        })
        .collect();
    Ok(respond(
        format!("{SITE_URL}/markets"),
        &[&page],
        json!({"nextCursor": page.data["nextCursor"], "holders": holders}),
    ))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct LeaderboardQuery {
    direction: Option<String>,
    metric: Option<String>,
    window: Option<String>,
    limit: Option<usize>,
}

async fn pnl_leaderboard(
    State(service): State<EthosService>,
    raw: Result<Query<LeaderboardQuery>, QueryRejection>,
) -> Result<Response, EthosError> {
    let params = query(raw)?;
    let limit = check_limit(params.limit, 10, 20)?;
    let pick = |value: Option<String>, default: &str, allowed: &[&str], name: &str| {
        let value = value.unwrap_or_else(|| default.to_string());
        if allowed.contains(&value.as_str()) {
            Ok(value)
        } else {
            Err(EthosError::Validation(format!(
                "{name} must be one of {}",
                allowed.join(", ")
            )))
        }
    };
    let direction = pick(
        params.direction,
        "winners",
        &["winners", "losers"],
        "direction",
    )?;
    let metric = pick(
        params.metric,
        "realized",
        &["realized", "unrealized"],
        "metric",
    )?;
    let window = pick(params.window, "1d", &["1d", "1w", "1m", "all"], "window")?;
    let board = service
        .get(
            &["markets-v2", "pnl-leaderboard"],
            &[
                ("direction", direction.clone()),
                ("metric", metric.clone()),
                ("window", window.clone()),
                ("limit", limit.to_string()),
            ],
            TTL_MARKETS,
        )
        .await?;
    let rows: Vec<Value> = values(&board)
        .iter()
        .map(|row| {
            json!({
                "rank": row["rank"],
                "user": project_user(&row["user"]),
                "pnl": wei(&row["pnl"]),
                "pnlPercent": row["pnlPercent"],
                "trades": row["tradesCount"],
            })
        })
        .collect();
    Ok(respond(
        format!("{SITE_URL}/markets"),
        &[&board],
        json!({"unit": "WHUF", "direction": direction, "metric": metric, "window": window, "rows": rows}),
    ))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SearchQuery {
    /// At least 2 characters. Ethos refuses searches too broad to finish.
    search: String,
    limit: Option<usize>,
}

async fn search_users(
    State(service): State<EthosService>,
    raw: Result<Query<SearchQuery>, QueryRejection>,
) -> Result<Response, EthosError> {
    let params = query(raw)?;
    let limit = check_limit(params.limit, 20, 50)?;
    let text = params.search.trim().to_string();
    if !(2..=100).contains(&text.chars().count()) {
        return Err(EthosError::Validation(
            "search must be 2 to 100 characters".into(),
        ));
    }
    let search_query = [("query", text), ("limit", limit.to_string())];
    let (page, markets) = tokio::join!(
        service.get(&["users", "search"], &search_query, TTL_USERS),
        service.all_markets(),
    );
    let page = page?;
    let users: Vec<Value> = values(&page)
        .iter()
        .map(|user| {
            let market = markets.as_ref().ok().and_then(|all| market_of(user, all));
            let mut row = project_user(user);
            row["marketId"] = json!(market.and_then(|m| m["marketOnchainId"].as_u64()));
            row
        })
        .collect();
    Ok(respond(
        SITE_URL.to_string(),
        &[&page],
        json!({"total": page.data["total"], "users": users}),
    ))
}

/// The market about `user`: one whose subject shares a userkey, else one with
/// the same profile. People without an Ethos profile have markets too.
fn market_of<'a>(user: &Value, markets: &'a Snapshot) -> Option<&'a Value> {
    let markets = markets.data.as_array()?;
    let shares_key = |market: &&Value| {
        userkeys(&market["subject"])
            .any(|theirs| userkeys(user).any(|own| same_userkey(own, theirs)))
    };
    markets.iter().find(shares_key).or_else(|| {
        let profile = user["profileId"].as_u64()?;
        markets
            .iter()
            .find(|market| market["subject"]["profileId"].as_u64() == Some(profile))
    })
}

fn userkeys(user: &Value) -> impl Iterator<Item = &str> {
    let keys = user["userkeys"].as_array().into_iter().flatten();
    keys.filter_map(Value::as_str)
}

/// Wallet addresses come with and without the capitals of their checksum.
fn same_userkey(a: &str, b: &str) -> bool {
    a == b || (a.starts_with("address:") && a.eq_ignore_ascii_case(b))
}

async fn get_user(
    State(service): State<EthosService>,
    Path(userkey): Path<String>,
) -> Result<Response, EthosError> {
    let (user, markets, whuf_usd) = tokio::join!(
        service.user(&userkey),
        service.all_markets(),
        service.whuf_usd()
    );
    let user = user?;
    let market = markets
        .as_ref()
        .ok()
        .and_then(|all| market_of(&user.data, all))
        .and_then(project_market);
    let url = user.data["links"]["profile"]
        .as_str()
        .map_or_else(|| SITE_URL.to_string(), str::to_string);
    Ok(respond(
        url,
        &[&user],
        json!({"whufUsd": whuf_usd, "user": project_user_detail(&user.data), "market": market}),
    ))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ScoreHistoryQuery {
    /// `1d`, `7d`, `30d` (default), `90d`, `6m`, `1y`, `all`.
    duration: Option<String>,
}

async fn score_history(
    State(service): State<EthosService>,
    Path(userkey): Path<String>,
    raw: Result<Query<ScoreHistoryQuery>, QueryRejection>,
) -> Result<Response, EthosError> {
    let params = query(raw)?;
    let duration = params.duration.unwrap_or_else(|| "30d".into());
    if !["1d", "7d", "30d", "90d", "6m", "1y", "all"].contains(&duration.as_str()) {
        return Err(EthosError::Validation(format!(
            "unknown duration `{duration}`"
        )));
    }
    // Score history refuses handle userkeys, so resolve to a stable key first.
    let user = service.user(&userkey).await?;
    let key = user_key(&user.data)
        .ok_or_else(|| EthosError::NotFound(format!("no Ethos user for `{userkey}`")))?;
    let history = service
        .get(
            &["score", "history"],
            &[("userkey", key.clone()), ("duration", duration.clone())],
            TTL_SLOW,
        )
        .await?;
    let points: Vec<Value> = history
        .data
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| Some(json!([iso_ms(&p["date"])?, p["score"].as_f64()?])))
        .collect();
    let current = user.data["score"].as_f64();
    Ok(respond(
        user.data["links"]["scoreBreakdown"]
            .as_str()
            .map_or_else(|| SITE_URL.to_string(), str::to_string),
        &[&user, &history],
        json!({
            "userkey": key,
            "duration": duration,
            "score": current,
            "level": current.map(level),
            "points": points,
        }),
    ))
}

async fn overview(State(service): State<EthosService>) -> Result<Response, EthosError> {
    let (markets, distribution, whuf, eth) = tokio::join!(
        service.all_markets(),
        service.get(&["stats", "score-distribution"], &[], TTL_SLOW),
        service.get(&["exchange-rates", "whuf-price-in-usd"], &[], TTL_PRICES),
        service.get(&["exchange-rates", "eth-price-in-usd"], &[], TTL_PRICES),
    );
    let markets = markets?;
    let distribution = distribution?;
    let rows: Vec<Value> = markets
        .data
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(project_market)
        .collect();
    let sum = |field: &str| rows.iter().filter_map(|m| m[field].as_f64()).sum::<f64>();
    let levels: Vec<Value> = distribution.data["distribution"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|row| {
            let name = row["level"].as_str().unwrap_or_default();
            let bounds = LEVELS
                .iter()
                .position(|(level, _)| *level == name)
                .map(|i| {
                    let min = LEVELS[i].1;
                    let max = LEVELS.get(i + 1).map_or(2800, |next| next.1 - 1);
                    (min, max)
                });
            json!({
                "level": name,
                "minScore": bounds.map(|b| b.0),
                "maxScore": bounds.map(|b| b.1),
                "profiles": row["profileCount"],
                "nonProfiles": row["nonProfileCount"],
            })
        })
        .collect();
    let mut used = vec![&markets, &distribution];
    used.extend(whuf.as_ref().ok());
    used.extend(eth.as_ref().ok());
    Ok(respond(
        format!("{SITE_URL}/data"),
        &used,
        json!({
            "prices": {
                "whufUsd": whuf.as_ref().ok().and_then(|s| s.data["price"].as_f64()),
                "ethUsd": eth.as_ref().ok().and_then(|s| s.data["price"].as_f64()),
            },
            "markets": {
                "count": rows.len(),
                "backing": sum("backing"),
                "volume24h": sum("volume24h"),
                "volumeTotal": sum("volumeTotal"),
            },
            "users": distribution.data["totals"],
            "scoreDistribution": levels,
        }),
    ))
}

/// Ethos' own JSON for an allowlisted public `GET`, through the cache.
async fn raw_passthrough(
    State(service): State<EthosService>,
    Path(path): Path<String>,
    raw_query: Result<Query<Vec<(String, String)>>, QueryRejection>,
) -> Result<Response, EthosError> {
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    let allowed = match segments.as_slice() {
        ["internal", second, ..] => RAW_INTERNAL_ALLOWED.contains(second),
        [first, ..] => RAW_ALLOWED.contains(first),
        [] => false,
    };
    // `me` paths answer for whoever is signed in; Ferris never is.
    if !allowed
        || segments
            .iter()
            .any(|s| *s == "." || *s == ".." || *s == "me")
    {
        return Err(EthosError::NotFound(format!("`/{path}` is not proxied")));
    }
    let pairs = query(raw_query)?;
    if pairs
        .iter()
        .map(|(k, v)| k.len() + v.len() + 2)
        .sum::<usize>()
        > MAX_RAW_QUERY_BYTES
    {
        return Err(EthosError::Validation("query string is too long".into()));
    }
    let pairs: Vec<(&str, String)> = pairs.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
    let snapshot = service.get(&segments, &pairs, TTL_PRICES).await?;
    let mut response = Json(snapshot.data.as_ref().clone()).into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        proxy_cache::cache_control(CLIENT_CACHE_CONTROL, snapshot.stale),
    );
    headers.insert("x-ethos-fetched-at", HeaderValue::from(snapshot.fetched_at));
    headers.insert(
        "x-ethos-stale",
        HeaderValue::from_static(if snapshot.stale { "true" } else { "false" }),
    );
    Ok(response)
}

/// Routes carry their own state, so they merge into the main router as is.
pub fn router(service: EthosService) -> Router {
    Router::new()
        .route("/v1/ethos/overview", get(overview))
        .route("/v1/ethos/markets", get(list_markets))
        .route("/v1/ethos/markets/:id", get(get_market))
        .route("/v1/ethos/markets/:id/candles", get(market_candles))
        .route("/v1/ethos/markets/:id/trades", get(market_trades))
        .route("/v1/ethos/markets/:id/holders", get(market_holders))
        .route("/v1/ethos/trades", get(all_trades))
        .route("/v1/ethos/leaderboard", get(pnl_leaderboard))
        .route("/v1/ethos/users", get(search_users))
        .route("/v1/ethos/users/:userkey", get(get_user))
        .route("/v1/ethos/users/:userkey/score-history", get(score_history))
        .route("/v1/ethos/raw/*path", get(raw_passthrough))
        .with_state(service)
}
