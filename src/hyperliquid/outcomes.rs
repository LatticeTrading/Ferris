//! `GET /v1/outcomes`: Hyperliquid's outcome markets, whose shares pay a dollar
//! if something happens. `GET /v1/outcomes/{id}/history`: what a share cost.
//!
//! Upstream reference:
//! https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint/spot
//!
//! Three replies make a market: `outcomeMeta` lists them, `outcomeTemplates`
//! has their texts, `spotMetaAndAssetCtxs` what they trade at. Each is cached
//! for itself, so that while somebody watches they take 24 of the address's
//! 1,200 weight a minute.
//!
//! Prices are served as they are. Few people trade these, so neighbouring
//! levels can contradict each other.

use std::{collections::HashMap, sync::Arc, time::Duration};

use axum::{
    extract::{
        rejection::{PathRejection, QueryRejection},
        Path, Query, State,
    },
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::time::Instant;

use super::{
    budget::Budget,
    info::{number, unexpected, For, Info, InfoError},
};
use crate::{
    proxy_cache::{self, now_ms, Downloads, Policy, Slot, Snapshot},
    sources,
};

mod project;

pub use project::{Group, Kind, Market, Outcome};
use project::{Meta, Quotes, RawTemplate, SpotContexts, Templates};

const SOURCE: &str = "Hyperliquid";
const SITE_URL: &str = "https://app.hyperliquid.xyz/";
const PATIENCE: Duration = Duration::from_secs(20);
/// Requests that run at once. The list of markets waits for its parts, so it
/// has a place of its own.
const DOWNLOADS: usize = 2;
const MAX_STALE: Duration = Duration::from_secs(3_600);
/// The texts of the templates hardly change.
const MAX_STALE_TEMPLATES: Duration = Duration::from_secs(7 * 24 * 3_600);
const MAX_HISTORIES: usize = 200;
/// Hyperliquid has the last 5,000 candles, and charges for each 60.
const CANDLES: usize = 5_000;
/// How long a browser may reuse a response without asking this server again.
const CLIENT_CACHE_CONTROL: &str = "public, max-age=30";

#[derive(Debug, Clone)]
pub struct OutcomesConfig {
    /// Hyperliquid's REST address.
    pub base_url: String,
    /// What the markets trade at, and a history.
    pub ttl: Duration,
    pub meta_ttl: Duration,
    pub templates_ttl: Duration,
    /// Wait after a failed refresh before the same thing is tried again.
    pub failure_backoff: Duration,
    /// The operator switched Hyperliquid off (`SOURCES_OFF`).
    pub off: bool,
}

impl OutcomesConfig {
    pub fn new(base_url: &str) -> Self {
        Self {
            base_url: base_url.into(),
            ttl: Duration::from_secs(60),
            meta_ttl: Duration::from_secs(300),
            templates_ttl: Duration::from_secs(24 * 3_600),
            failure_backoff: Duration::from_secs(30),
            off: sources::is_off(super::info::SOURCE),
        }
    }
}

/// All open markets.
pub(crate) struct Markets {
    pub list: Vec<Market>,
    /// The list of markets could not be read again, though the prices were.
    is_old: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Deserialize, Serialize)]
enum Interval {
    #[default]
    #[serde(rename = "1h")]
    Hour,
    #[serde(rename = "1d")]
    Day,
}

impl Interval {
    fn name(self) -> &'static str {
        match self {
            Self::Hour => "1h",
            Self::Day => "1d",
        }
    }
}

/// Start (ms) and closing price, oldest first.
type History = Vec<(u64, f64)>;

type InfoSlot<T> = Arc<Slot<T, InfoError>>;

struct Entry {
    slot: InfoSlot<History>,
    last_used: Instant,
}

struct Inner {
    info: Info,
    config: OutcomesConfig,
    parts: Downloads,
    lists: Downloads,
    meta: InfoSlot<Meta>,
    templates: InfoSlot<Templates>,
    markets: InfoSlot<Markets>,
    histories: parking_lot::Mutex<HashMap<(String, Interval), Entry>>,
}

#[derive(Clone)]
pub struct OutcomesService {
    inner: Arc<Inner>,
}

impl OutcomesService {
    pub fn new(config: OutcomesConfig, budget: Budget) -> Result<Self, InfoError> {
        Ok(Self {
            inner: Arc::new(Inner {
                info: Info::new(&config.base_url, budget)?,
                config,
                parts: Downloads::new(DOWNLOADS, PATIENCE),
                lists: Downloads::new(1, PATIENCE),
                meta: Arc::default(),
                templates: Arc::default(),
                markets: Arc::default(),
                histories: Default::default(),
            }),
        })
    }

    fn policy(&self, ttl: Duration, max_stale: Duration) -> Policy {
        Policy {
            source: "Hyperliquid outcomes",
            ttl,
            failure_backoff: self.inner.config.failure_backoff,
            max_stale,
        }
    }

    /// The open markets, at most a minute old unless Hyperliquid does not
    /// answer. Never read as background work: all callers share the answer, so a
    /// refusal by the budget would reach viewers.
    pub(crate) async fn markets(&self) -> Result<Snapshot<Markets>, InfoError> {
        let inner = &self.inner;
        if inner.config.off {
            return Err(InfoError::SourceOff);
        }
        let policy = self.policy(inner.config.ttl, MAX_STALE);
        // Who watches comes back when they are due, so he waits for new ones.
        let read =
            proxy_cache::read_refreshed(&inner.markets, &inner.lists, policy, "markets", || {
                let service = self.clone();
                async move { service.fetch_markets().await }
            });
        let mut markets = read.await?;
        markets.stale |= markets.data.is_old;
        Ok(markets)
    }

    async fn fetch_markets(&self) -> Result<Markets, InfoError> {
        let inner = &self.inner;
        let config = &inner.config;
        let meta = proxy_cache::read_refreshed(
            &inner.meta,
            &inner.parts,
            self.policy(config.meta_ttl, MAX_STALE),
            "outcomeMeta",
            || {
                let service = self.clone();
                async move {
                    let info = &service.inner.info;
                    let meta: Meta = info.ask(For::Viewer, "outcomeMeta", json!({})).await?;
                    meta.check()
                }
            },
        );
        let templates = proxy_cache::read_refreshed(
            &inner.templates,
            &inner.parts,
            self.policy(config.templates_ttl, MAX_STALE_TEMPLATES),
            "outcomeTemplates",
            || {
                let service = self.clone();
                async move {
                    let info = &service.inner.info;
                    let raw: Vec<RawTemplate> =
                        info.ask(For::Viewer, "outcomeTemplates", json!({})).await?;
                    Templates::project(raw)
                }
            },
        );
        let quotes = async {
            let contexts: SpotContexts = inner
                .info
                .ask(For::Viewer, "spotMetaAndAssetCtxs", json!({}))
                .await?;
            Quotes::project(contexts)
        };
        let (meta, templates, quotes) = tokio::try_join!(meta, templates, quotes)?;
        Ok(Markets {
            list: project::markets(&meta.data, &templates.data, &quotes, now_ms() as i64),
            is_old: meta.stale,
        })
    }

    fn history_slot(&self, key: (String, Interval)) -> InfoSlot<History> {
        let mut entries = self.inner.histories.lock();
        let now = Instant::now();
        if let Some(entry) = entries.get_mut(&key) {
            entry.last_used = now;
            return entry.slot.clone();
        }
        if entries.len() >= MAX_HISTORIES {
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
        let slot = InfoSlot::<History>::default();
        let entry = Entry {
            slot: slot.clone(),
            last_used: now,
        };
        entries.insert(key, entry);
        slot
    }

    async fn history(
        &self,
        id: &str,
        interval: Interval,
    ) -> Result<Snapshot<History>, OutcomesError> {
        let markets = self.markets().await?;
        let mut outcomes = markets.data.list.iter().flat_map(|market| &market.outcomes);
        if !outcomes.any(|outcome| outcome.id == id) {
            return Err(OutcomesError::NotFound(id.to_string()));
        }
        let slot = self.history_slot((id.to_string(), interval));
        let policy = self.policy(self.inner.config.ttl, MAX_STALE);
        let key = format!("{id} {}", interval.name());
        let history = proxy_cache::read_refreshed(&slot, &self.inner.parts, policy, &key, || {
            let (service, coin) = (self.clone(), format!("#{id}"));
            async move { service.fetch_history(coin, interval).await }
        });
        Ok(history.await?)
    }

    async fn fetch_history(&self, coin: String, interval: Interval) -> Result<History, InfoError> {
        const KIND: &str = "candleSnapshot";
        let request = json!({
            "coin": coin,
            "interval": interval.name(),
            "startTime": 0,
            "endTime": now_ms(),
        });
        let candles: Vec<Value> = self
            .inner
            .info
            .ask_rows(
                For::Viewer,
                KIND,
                json!({"req": request}),
                CANDLES,
                Vec::len,
            )
            .await?;
        project_history(&candles).ok_or_else(|| unexpected(KIND, "a candle without its figures"))
    }
}

/// Hours without a trade come as candles too, with the price before them.
fn project_history(candles: &[Value]) -> Option<History> {
    let traded = candles.iter().filter(|candle| candle["n"] != 0);
    let mut history = traded
        .map(|candle| Some((candle["t"].as_u64()?, number(candle, "c")?)))
        .collect::<Option<History>>()?;
    history.sort_by_key(|(time, _)| *time);
    Some(history)
}

#[derive(Debug, thiserror::Error)]
enum OutcomesError {
    #[error("`{0}` is no outcome of an open market")]
    NotFound(String),
    #[error(transparent)]
    Info(#[from] InfoError),
}

impl IntoResponse for OutcomesError {
    fn into_response(self) -> Response {
        match self {
            Self::Info(error) => error.into_response(),
            Self::NotFound(_) => {
                let body = json!({"code": "OUTCOME_NOT_FOUND", "message": self.to_string()});
                (StatusCode::NOT_FOUND, Json(body)).into_response()
            }
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MarketsQuery {
    group: Option<Group>,
    /// A coin, as in the reply.
    asset: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryQuery {
    #[serde(default)]
    interval: Interval,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MarketsResponse<'a> {
    source: &'static str,
    source_url: &'static str,
    fetched_at: u64,
    stale: bool,
    markets: Vec<&'a Market>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct HistoryResponse<'a> {
    source: &'static str,
    source_url: &'static str,
    fetched_at: u64,
    stale: bool,
    id: &'a str,
    interval: Interval,
    history: &'a [(u64, f64)],
}

fn cacheable(body: impl Serialize, stale: bool) -> Response {
    let mut response = Json(body).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        proxy_cache::cache_control(CLIENT_CACHE_CONTROL, stale),
    );
    response
}

async fn get_markets(
    State(service): State<OutcomesService>,
    query: Result<Query<MarketsQuery>, QueryRejection>,
) -> Result<Response, OutcomesError> {
    let Query(query) = query.map_err(|error| InfoError::Validation(error.body_text()))?;
    let markets = service.markets().await?;
    let asset = query.asset.as_deref().map(str::trim);
    let wanted = |market: &&Market| {
        let is_asset = |asset: &str| {
            let of = market.asset.as_deref();
            of.is_some_and(|of| of.eq_ignore_ascii_case(asset))
        };
        query.group.is_none_or(|group| market.group == group) && asset.is_none_or(is_asset)
    };
    let body = MarketsResponse {
        source: SOURCE,
        source_url: SITE_URL,
        fetched_at: markets.fetched_at,
        stale: markets.stale,
        markets: markets.data.list.iter().filter(wanted).collect(),
    };
    Ok(cacheable(body, markets.stale))
}

async fn get_history(
    State(service): State<OutcomesService>,
    id: Result<Path<String>, PathRejection>,
    query: Result<Query<HistoryQuery>, QueryRejection>,
) -> Result<Response, OutcomesError> {
    let Path(id) = id.map_err(|error| InfoError::Validation(error.body_text()))?;
    let Query(query) = query.map_err(|error| InfoError::Validation(error.body_text()))?;
    let history = service.history(&id, query.interval).await?;
    let body = HistoryResponse {
        source: SOURCE,
        source_url: SITE_URL,
        fetched_at: history.fetched_at,
        stale: history.stale,
        id: &id,
        interval: query.interval,
        history: &history.data,
    };
    Ok(cacheable(body, history.stale))
}

/// Routes carry their own state, so they merge into the main router as is.
pub fn router(service: OutcomesService) -> Router {
    Router::new()
        .route("/v1/outcomes", get(get_markets))
        .route("/v1/outcomes/:id/history", get(get_history))
        .with_state(service)
}
