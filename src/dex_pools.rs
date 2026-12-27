//! `GET /v1/dex/pools/{symbol}`: a coin's largest pools on decentralized
//! exchanges, as GeckoTerminal has them.
//!
//! Upstream references: https://apiguide.geckoterminal.com (no key, documented
//! at 10 requests a minute but allowing fewer, refreshed every 60 seconds) and
//! https://docs.coingecko.com (`/coins/list`, `/coins/markets`, no key). Both
//! ask for credit: show `source` with a link to `sourceUrl`.
//!
//! - [`market`] finds the coin of a market or a name.
//! - [`contracts`] has its contracts and the tokens a pool may hold beside it.
//! - [`pools`] projects a page of pools.
//! - [`pace`] is the one queue all requests to a source wait in.
//!
//! A coin on several chains takes a request for each, and GeckoTerminal allows
//! few. So a reply waits [`GRACE`] and then names the chains still queued,
//! which are fetched whether or not anybody asks again.
//!
//! GeckoTerminal has 20 pools a page, the busiest first, and only the first is
//! read. They are the top pools, never all of them, and have no total.

use std::{collections::HashMap, sync::Arc, time::Duration};

use axum::{
    extract::{
        rejection::{PathRejection, QueryRejection},
        Path, Query, State,
    },
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::json;
use tokio::{
    sync::watch,
    time::{timeout_at, Instant},
};

use crate::{
    exchanges::registry::ExchangeRegistry,
    proxy_cache::{self, Downloads, Policy, RefreshError, Snapshot},
    sources,
};

mod contracts;
mod market;
mod pace;
mod pools;

use contracts::{Contracts, ListRow, Lookup};
use market::{Asked, Markets};
use pace::{Pace, Rate};
use pools::{Page, Pool, SITE_URL};

const DEFAULT_BASE_URL: &str = "https://api.geckoterminal.com/api/v2";
const DEFAULT_COINGECKO_BASE_URL: &str = "https://api.coingecko.com/api/v3";
const SOURCE: &str = "geckoterminal";
/// GeckoTerminal belongs to CoinGecko, which has the contracts.
const SOURCES: [&str; 2] = [SOURCE, "coingecko"];
const DEFAULT_CACHE_TTL: Duration = Duration::from_secs(300);
/// A chain without a pool of [`DEFAULT_MIN_LIQUIDITY`] is asked again after this:
/// most coins have contracts where nobody trades them, and requests are few.
const EMPTY_TTL: Duration = Duration::from_secs(3_600);
const LIST_TTL: Duration = Duration::from_secs(24 * 3_600);
const RANKS_TTL: Duration = Duration::from_secs(6 * 3_600);
/// Prices are part of a pool, so an old one is soon wrong.
const MAX_STALE: Duration = Duration::from_secs(3_600);
/// Contracts and ranks hardly change.
const LIST_MAX_STALE: Duration = Duration::from_secs(7 * 24 * 3_600);
/// The list of coins has 4 MB.
const MAX_BODY_BYTES: usize = 32 * 1024 * 1024;
/// Measured on 2026-12-27: five requests pass at once, then about one in every
/// 15 seconds, whatever the documentation says. One is left for a neighbour. In
/// no minute are these more than eight.
const GECKOTERMINAL_RATE: Rate = Rate {
    burst: 4,
    every: Duration::from_secs(15),
};
const COINGECKO_RATE: Rate = Rate {
    burst: 3,
    every: Duration::from_secs(10),
};
/// How long nobody asks after a 429 that names no time.
const REFUSED_PAUSE: Duration = Duration::from_secs(60);
/// How long a reply waits for chains that are not in yet.
const GRACE: Duration = Duration::from_secs(5);
/// Chains that may wait for their turn at once: five minutes' worth.
const MAX_QUEUED: usize = 20;
/// Chains of coins kept in memory; the least recently used is dropped.
const MAX_ENTRIES: usize = 512;
const RANK_PAGES: usize = 4;
const RANKS_PER_PAGE: &str = "250";
const DEFAULT_MIN_LIQUIDITY: f64 = 10_000.0;
const DEFAULT_LIMIT: usize = 50;
const MAX_LIMIT: usize = 100;
/// How long a browser may reuse a response without asking this server again.
const CLIENT_CACHE_CONTROL: &str = "public, max-age=60";

#[derive(Debug, Clone)]
pub struct DexPoolsConfig {
    /// Root of GeckoTerminal's API.
    pub base_url: String,
    /// Root of CoinGecko's API.
    pub coingecko_base_url: String,
    /// The operator switched one of the two off (`SOURCES_OFF`).
    pub off: bool,
    /// How long a chain's pools are reused.
    pub ttl: Duration,
    /// Wait after a failed refresh before the same thing is tried again.
    pub failure_backoff: Duration,
    pub request_timeout: Duration,
    /// How long a reply waits for chains that are not in yet.
    pub grace: Duration,
}

impl Default for DexPoolsConfig {
    fn default() -> Self {
        Self {
            base_url: DEFAULT_BASE_URL.to_string(),
            coingecko_base_url: DEFAULT_COINGECKO_BASE_URL.to_string(),
            off: false,
            ttl: DEFAULT_CACHE_TTL,
            failure_backoff: Duration::from_secs(30),
            request_timeout: Duration::from_secs(20),
            grace: GRACE,
        }
    }
}

impl DexPoolsConfig {
    pub fn from_env() -> Result<Self, DexPoolsError> {
        let mut config = Self {
            off: SOURCES.into_iter().any(sources::is_off),
            ..Self::default()
        };
        if let Ok(base_url) = std::env::var("GECKOTERMINAL_BASE_URL") {
            config.base_url = base_url;
        }
        if let Ok(base_url) = std::env::var("COINGECKO_BASE_URL") {
            config.coingecko_base_url = base_url;
        }
        if let Ok(seconds) = std::env::var("GECKOTERMINAL_CACHE_TTL_SECONDS") {
            config.ttl = seconds
                .trim()
                .parse()
                .map(Duration::from_secs)
                .map_err(|_| {
                    DexPoolsError::Internal(format!(
                        "invalid GECKOTERMINAL_CACHE_TTL_SECONDS value: {seconds}"
                    ))
                })?;
        }
        Ok(config)
    }
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum DexPoolsError {
    #[error("{0}")]
    Validation(String),
    #[error("Exchange '{0}' is not supported")]
    InvalidExchange(String),
    #[error("no pools are known for {0}")]
    NotMapped(String),
    #[error("GeckoTerminal is switched off on this server")]
    SourceOff,
    #[error("GeckoTerminal is rate limiting requests")]
    RateLimited { retry_after: Option<Duration> },
    #[error("GeckoTerminal request failed: {0}")]
    UpstreamRequest(String),
    /// The catalog that would say which coin a market is of.
    #[error("the exchange's markets are not available: {0}")]
    Exchange(String),
    #[error("GeckoTerminal returned unexpected data: {0}")]
    UpstreamData(String),
    #[error("{0}")]
    Internal(String),
}

impl RefreshError for DexPoolsError {
    fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::RateLimited { retry_after } => *retry_after,
            _ => None,
        }
    }

    fn is_definitive(&self) -> bool {
        false
    }

    fn internal(message: String) -> Self {
        Self::Internal(message)
    }
}

impl IntoResponse for DexPoolsError {
    fn into_response(self) -> Response {
        let (status, code) = match &self {
            Self::Validation(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
            Self::InvalidExchange(_) => (StatusCode::UNPROCESSABLE_ENTITY, "INVALID_EXCHANGE"),
            Self::NotMapped(_) => (StatusCode::NOT_FOUND, "TOKEN_NOT_MAPPED"),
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

type Slot<T> = proxy_cache::Slot<T, DexPoolsError>;

/// What one [`Lookup`] brought.
struct Found {
    pools: Vec<Pool>,
    /// No pool worth asking for as often as `ttl` says.
    is_idle: bool,
    ttl: Duration,
}

impl Found {
    fn valid_for(&self) -> Duration {
        match self.is_idle {
            true => EMPTY_TTL,
            false => self.ttl,
        }
    }
}

/// The end of a refresh; `None` while it is queued or under way.
type Outcome = Option<Arc<Result<Snapshot<Found>, DexPoolsError>>>;

struct Entry {
    slot: Arc<Slot<Found>>,
    last_used: Instant,
    /// The refresh started last.
    run: Option<watch::Receiver<Outcome>>,
}

impl Entry {
    /// The refresh that is queued or under way.
    fn running(&self) -> Option<&watch::Receiver<Outcome>> {
        // A sender that is gone without an outcome panicked.
        let run = self.run.as_ref()?;
        (run.borrow().is_none() && run.has_changed().is_ok()).then_some(run)
    }
}

/// What there is and what comes of a chain's pools.
struct Refresh {
    network: &'static str,
    slot: Arc<Slot<Found>>,
    /// `None` when the queue is full.
    run: Option<watch::Receiver<Outcome>>,
}

/// CoinGecko's ids by ticker, the largest market capitalization first.
type Ranks = Vec<(String, String)>;

/// An API with its queue.
struct Host {
    base_url: reqwest::Url,
    pace: Pace,
    /// One at a time, in the order asked.
    downloads: Downloads,
}

impl Host {
    fn new(
        setting: &str,
        base_url: &str,
        rate: Rate,
        patience: Duration,
    ) -> Result<Self, DexPoolsError> {
        let base_url = reqwest::Url::parse(base_url.trim())
            .ok()
            .filter(|url| !url.cannot_be_a_base())
            .ok_or_else(|| DexPoolsError::Internal(format!("{setting} is not a valid URL")))?;
        Ok(Self {
            base_url,
            pace: Pace::new(rate),
            downloads: Downloads::new(1, patience),
        })
    }
}

struct Inner {
    client: reqwest::Client,
    config: DexPoolsConfig,
    geckoterminal: Host,
    coingecko: Host,
    markets: Markets,
    contracts: Arc<Slot<Contracts>>,
    ranks: [Arc<Slot<Ranks>>; RANK_PAGES],
    entries: parking_lot::Mutex<HashMap<Lookup, Entry>>,
}

#[derive(Clone)]
pub struct DexPoolsService {
    inner: Arc<Inner>,
}

impl DexPoolsService {
    pub fn from_env(registry: Arc<ExchangeRegistry>) -> Result<Self, DexPoolsError> {
        Self::new(DexPoolsConfig::from_env()?, registry)
    }

    /// `registry` has the markets a caller may name.
    pub fn new(
        config: DexPoolsConfig,
        registry: Arc<ExchangeRegistry>,
    ) -> Result<Self, DexPoolsError> {
        let client = reqwest::Client::builder()
            .user_agent("ferris-market-data-backend/dex-pools")
            .timeout(config.request_timeout)
            .build()
            .map_err(|error| DexPoolsError::Internal(error.to_string()))?;
        Ok(Self {
            inner: Arc::new(Inner {
                client,
                geckoterminal: Host::new(
                    "GECKOTERMINAL_BASE_URL",
                    &config.base_url,
                    GECKOTERMINAL_RATE,
                    config.request_timeout,
                )?,
                coingecko: Host::new(
                    "COINGECKO_BASE_URL",
                    &config.coingecko_base_url,
                    COINGECKO_RATE,
                    config.request_timeout,
                )?,
                config,
                markets: Markets::new(registry),
                contracts: Arc::default(),
                ranks: Default::default(),
                entries: Default::default(),
            }),
        })
    }

    fn policy(&self, source: &'static str, ttl: Duration, max_stale: Duration) -> Policy {
        Policy {
            source,
            ttl,
            failure_backoff: self.inner.config.failure_backoff,
            max_stale,
        }
    }

    async fn contracts(&self) -> Result<Arc<Contracts>, DexPoolsError> {
        let inner = &self.inner;
        let policy = self.policy("CoinGecko", LIST_TTL, LIST_MAX_STALE);
        let downloads = &inner.coingecko.downloads;
        let snapshot = proxy_cache::read(&inner.contracts, downloads, policy, "coins/list", || {
            let service = self.clone();
            async move {
                let query = [("include_platform", "true")];
                let body = service
                    .get(&service.inner.coingecko, &["coins", "list"], &query)
                    .await?;
                let body = body.ok_or_else(|| DexPoolsError::UpstreamRequest("HTTP 404".into()))?;
                parse(body, |rows: Vec<ListRow>| Contracts::project(rows)).await?
            }
        });
        Ok(snapshot.await?.data)
    }

    /// CoinGecko's id of the largest coin with this ticker.
    async fn ranked(&self, ticker: &str) -> Result<Option<String>, DexPoolsError> {
        #[derive(Deserialize)]
        struct Row {
            id: String,
            symbol: String,
        }
        let inner = &self.inner;
        let policy = self.policy("CoinGecko", RANKS_TTL, LIST_MAX_STALE);
        for (slot, number) in inner.ranks.iter().zip(1..) {
            let number = format!("{number}");
            let key = format!("coins/markets {number}");
            let ranks = proxy_cache::read(slot, &inner.coingecko.downloads, policy, &key, || {
                let service = self.clone();
                async move {
                    let query = [
                        ("vs_currency", "usd"),
                        ("order", "market_cap_desc"),
                        ("per_page", RANKS_PER_PAGE),
                        ("page", &number),
                    ];
                    let body = service
                        .get(&service.inner.coingecko, &["coins", "markets"], &query)
                        .await?;
                    let body =
                        body.ok_or_else(|| DexPoolsError::UpstreamRequest("HTTP 404".into()))?;
                    let ranks: Ranks = parse(body, |rows: Vec<Row>| {
                        let rows = rows.into_iter();
                        rows.map(|row| (row.symbol.to_uppercase(), row.id))
                            .collect()
                    })
                    .await?;
                    if ranks.is_empty() {
                        return Err(DexPoolsError::UpstreamData("no ranked coins".into()));
                    }
                    Ok(ranks)
                }
            });
            let ranks = ranks.await?.data;
            if let Some((_, id)) = ranks.iter().find(|(symbol, _)| symbol == ticker) {
                return Ok(Some(id.clone()));
            }
        }
        Ok(None)
    }

    /// A refresh of each lookup: the one that runs, or a new one. New ones run
    /// one after another in the order given, so that a coin's home comes first
    /// and several coins take turns.
    fn refresh(&self, lookups: Vec<Lookup>, contracts: &Arc<Contracts>) -> Vec<Refresh> {
        let mut entries = self.inner.entries.lock();
        let now = Instant::now();
        let queued = entries.values().filter(|entry| entry.running().is_some());
        let mut room = MAX_QUEUED.saturating_sub(queued.count());
        let mut started = Vec::new();
        let mut refreshes = Vec::with_capacity(lookups.len());
        for lookup in lookups {
            if entries.len() >= MAX_ENTRIES && !entries.contains_key(&lookup) {
                let idle = entries
                    .iter()
                    .filter(|(_, entry)| entry.running().is_none())
                    .min_by_key(|(_, entry)| entry.last_used)
                    .map(|(lookup, _)| lookup.clone());
                if let Some(idle) = idle {
                    entries.remove(&idle);
                }
            }
            let entry = entries.entry(lookup.clone()).or_insert_with(|| Entry {
                slot: Arc::new(Slot::with_validity(Found::valid_for)),
                last_used: now,
                run: None,
            });
            entry.last_used = now;
            let mut run = entry.running().cloned();
            if run.is_none() && room > 0 {
                let (done, new) = watch::channel(None);
                entry.run = Some(new.clone());
                run = Some(new);
                room -= 1;
                started.push((lookup.clone(), entry.slot.clone(), done));
            }
            refreshes.push(Refresh {
                network: lookup.network,
                slot: entry.slot.clone(),
                run,
            });
        }
        drop(entries);
        if !started.is_empty() {
            let (service, contracts) = (self.clone(), contracts.clone());
            tokio::spawn(async move {
                for (lookup, slot, done) in started {
                    let outcome = service.read(lookup, &slot, contracts.clone()).await;
                    let _ = done.send(Some(Arc::new(outcome)));
                }
            });
        }
        refreshes
    }

    async fn read(
        &self,
        lookup: Lookup,
        slot: &Arc<Slot<Found>>,
        contracts: Arc<Contracts>,
    ) -> Result<Snapshot<Found>, DexPoolsError> {
        let policy = self.policy("GeckoTerminal", EMPTY_TTL, MAX_STALE);
        let key = format!("{} {}", lookup.network, lookup.address);
        let downloads = &self.inner.geckoterminal.downloads;
        proxy_cache::read_refreshed(slot, downloads, policy, &key, || {
            let service = self.clone();
            async move { service.fetch(lookup, contracts).await }
        })
        .await
    }

    async fn fetch(
        &self,
        lookup: Lookup,
        contracts: Arc<Contracts>,
    ) -> Result<Found, DexPoolsError> {
        let host = &self.inner.geckoterminal;
        let body = match lookup.search {
            Some(words) => {
                let query = [("query", words), ("network", lookup.network), ("page", "1")];
                self.get(host, &["search", "pools"], &query).await?
            }
            None => {
                let token = lookup.token();
                let segments = ["networks", lookup.network, "tokens", &token, "pools"];
                self.get(host, &segments, &[("page", "1")]).await?
            }
        };
        let pools = match body {
            Some(body) => parse(body, move |page: Page| page.project(&lookup, &contracts)).await?,
            // It knows no pool of the token.
            None => Vec::new(),
        };
        Ok(Found {
            is_idle: !pools.iter().any(|pool| {
                let liquidity = pool.liquidity_usd;
                liquidity.is_some_and(|usd| usd >= DEFAULT_MIN_LIQUIDITY)
            }),
            ttl: self.inner.config.ttl,
            pools,
        })
    }

    /// The body of a reply; `None` for a 404.
    async fn get(
        &self,
        host: &Host,
        segments: &[&str],
        query: &[(&str, &str)],
    ) -> Result<Option<Vec<u8>>, DexPoolsError> {
        let mut url = host.base_url.clone();
        url.path_segments_mut()
            .map_err(|_| DexPoolsError::Internal("the base URL has no path".into()))?
            .pop_if_empty()
            .extend(segments);
        url.query_pairs_mut().extend_pairs(query);
        host.pace.turn().await;
        let mut response = self
            .inner
            .client
            .get(url)
            // GeckoTerminal asks to name the version.
            .header(header::ACCEPT, "application/json;version=20230203")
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
                // It has been seen to say 0.
                .filter(|seconds| *seconds > 0)
                .map_or(REFUSED_PAUSE, Duration::from_secs);
            host.pace.pause(retry_after);
            return Err(DexPoolsError::RateLimited {
                retry_after: Some(retry_after),
            });
        }
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(DexPoolsError::UpstreamRequest(format!(
                "HTTP {}",
                status.as_u16()
            )));
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(request_error)? {
            if body.len() + chunk.len() > MAX_BODY_BYTES {
                return Err(DexPoolsError::UpstreamData(format!(
                    "response is larger than {MAX_BODY_BYTES} bytes"
                )));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(Some(body))
    }

    async fn answer(&self, symbol: &str, query: PoolsQuery) -> Result<Response, DexPoolsError> {
        if self.inner.config.off {
            return Err(DexPoolsError::SourceOff);
        }
        let limit = query.limit.unwrap_or(DEFAULT_LIMIT);
        if !(1..=MAX_LIMIT).contains(&limit) {
            return Err(DexPoolsError::Validation(format!(
                "limit must be between 1 and {MAX_LIMIT}"
            )));
        }
        let least = query.min_liquidity.unwrap_or(DEFAULT_MIN_LIQUIDITY);
        if !(least.is_finite() && least >= 0.0) {
            return Err(DexPoolsError::Validation(
                "minLiquidity must be an amount in US dollars".into(),
            ));
        }
        let asked = match &query.market_id {
            Some(market_id) => self.inner.markets.asked(market_id).await?,
            None => Asked::named(symbol.trim()),
        };
        let not_mapped = || DexPoolsError::NotMapped(asked.coin.clone());
        let gecko_id = match asked.gecko_id {
            Some(id) => id.to_string(),
            None if asked.by_ticker => self.ranked(&asked.coin).await?.ok_or_else(not_mapped)?,
            None => return Err(not_mapped()),
        };
        let contracts = self.contracts().await?;
        let lookups = contracts.lookups(&gecko_id);
        if lookups.is_empty() {
            return Err(not_mapped());
        }

        let deadline = Instant::now() + self.inner.config.grace;
        let mut read = Read::default();
        for refresh in self.refresh(lookups, &contracts) {
            let outcome = match refresh.run {
                Some(mut run) => timeout_at(deadline, run.wait_for(Option::is_some))
                    .await
                    .ok()
                    .map(|outcome| outcome.ok().and_then(|outcome| outcome.clone())),
                None => None,
            };
            read.add(refresh.network, &refresh.slot, outcome);
        }
        // Nothing to show and nothing to come: there is a reason.
        if read.found.is_empty() && read.pending.is_empty() {
            if let Some(error) = read.error {
                return Err(error);
            }
        }
        let mut pools: Vec<&Pool> = Vec::new();
        for found in &read.found {
            for pool in &found.pools {
                // Two lookups on one chain find the same.
                let is_new =
                    |known: &&Pool| known.chain != pool.chain || known.address != pool.address;
                if (least == 0.0 || pool.liquidity_usd.is_some_and(|usd| usd >= least))
                    && pools.iter().all(is_new)
                {
                    pools.push(pool);
                }
            }
        }
        let worth = |pool: &Pool| pool.liquidity_usd.unwrap_or(f64::NEG_INFINITY);
        pools.sort_by(|a, b| worth(b).total_cmp(&worth(a)));
        pools.truncate(limit);
        let is_whole = read.pending.is_empty() && !read.stale;
        let body = PoolsResponse {
            source: SOURCE,
            source_url: SITE_URL,
            fetched_at: read.fetched_at.or(read.idle_fetched_at),
            stale: read.stale,
            symbol: &asked.coin,
            gecko_id: &gecko_id,
            multiplier: asked.units,
            chains_pending: &read.pending,
            chains_failed: &read.failed,
            pools,
        };
        let mut response = Json(body).into_response();
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            proxy_cache::cache_control(CLIENT_CACHE_CONTROL, !is_whole),
        );
        Ok(response)
    }
}

/// What the lookups of one coin brought.
#[derive(Default)]
struct Read {
    found: Vec<Arc<Found>>,
    /// The oldest of the chains that are not idle.
    fetched_at: Option<u64>,
    idle_fetched_at: Option<u64>,
    stale: bool,
    pending: Vec<&'static str>,
    failed: Vec<&'static str>,
    error: Option<DexPoolsError>,
}

impl Read {
    /// `outcome` is `None` for a refresh that did not end in time, and holds
    /// `None` for one that never will.
    fn add(&mut self, network: &'static str, slot: &Slot<Found>, outcome: Option<Outcome>) {
        let note = |networks: &mut Vec<_>| {
            if !networks.contains(&network) {
                networks.push(network);
            }
        };
        let ended = outcome.map(|outcome| {
            outcome.unwrap_or_else(|| {
                let error = DexPoolsError::Internal("a refresh ended early".into());
                Arc::new(Err(error))
            })
        });
        match ended.as_deref() {
            Some(Ok(snapshot)) => return self.show(snapshot),
            // It is asked again by itself once the pause is over.
            None | Some(Err(DexPoolsError::RateLimited { .. })) => note(&mut self.pending),
            Some(Err(_)) => note(&mut self.failed),
        }
        if let Some(Err(error)) = ended.as_deref() {
            self.error = Some(error.clone());
            return;
        }
        if let Some(last) = slot.last(MAX_STALE) {
            self.show(&last);
        }
    }

    fn show(&mut self, snapshot: &Snapshot<Found>) {
        self.found.push(snapshot.data.clone());
        let oldest = match snapshot.data.is_idle {
            true => &mut self.idle_fetched_at,
            false => &mut self.fetched_at,
        };
        *oldest = Some(oldest.unwrap_or(u64::MAX).min(snapshot.fetched_at));
        self.stale |= snapshot.stale;
    }
}

fn request_error(error: reqwest::Error) -> DexPoolsError {
    DexPoolsError::UpstreamRequest(error.without_url().to_string())
}

/// Parses and projects off the async workers: the list of coins has 4 MB, and
/// the same runtime forwards realtime frames.
async fn parse<U, T>(
    body: Vec<u8>,
    project: impl FnOnce(U) -> T + Send + 'static,
) -> Result<T, DexPoolsError>
where
    U: DeserializeOwned,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        serde_json::from_slice::<U>(&body)
            .map(project)
            .map_err(|error| DexPoolsError::UpstreamData(error.to_string()))
    })
    .await
    .map_err(|error| DexPoolsError::Internal(error.to_string()))?
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PoolsQuery {
    /// The catalog's id of a market. It wins over the symbol.
    market_id: Option<String>,
    /// US dollars.
    min_liquidity: Option<f64>,
    limit: Option<usize>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PoolsResponse<'a> {
    source: &'static str,
    source_url: &'static str,
    /// The oldest chain's; `None` before any is in.
    fetched_at: Option<u64>,
    stale: bool,
    symbol: &'a str,
    gecko_id: &'a str,
    /// How many of the coin one unit of the market is.
    multiplier: f64,
    /// Chains still queued. What was read of them before is among the pools.
    chains_pending: &'a [&'static str],
    /// Chains that could not be read.
    chains_failed: &'a [&'static str],
    pools: Vec<&'a Pool>,
}

async fn get_pools(
    State(service): State<DexPoolsService>,
    symbol: Result<Path<String>, PathRejection>,
    query: Result<Query<PoolsQuery>, QueryRejection>,
) -> Result<Response, DexPoolsError> {
    let Path(symbol) = symbol.map_err(|error| DexPoolsError::Validation(error.body_text()))?;
    let Query(query) = query.map_err(|error| DexPoolsError::Validation(error.body_text()))?;
    service.answer(&symbol, query).await
}

/// Routes carry their own state, so they merge into the main router as is.
pub fn router(service: DexPoolsService) -> Router {
    Router::new()
        .route("/v1/dex/pools/:symbol", get(get_pools))
        .with_state(service)
}
