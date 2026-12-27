//! `GET /v1/contract`: the terms of one market. Its smallest order and price
//! step, how funding is paid, what leverage and maintenance margin a position
//! of which size gets, what its index is made of, and the insurance fund.
//!
//! Most of it is in the catalogs already. For the rest [`venues`] asks an
//! exchange up to three questions about a market, within the budgets of
//! [`crate::market_history`], and [`tiers`] reads its tables of leverage.
//!
//! People see a liquidation price made from the tiers. A table that does not
//! hang together, or whose unit is not known, is therefore no table: `tiers`
//! is null rather than nearly right.

use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    sync::Arc,
    time::Duration,
};

use axum::{
    extract::{rejection::QueryRejection, Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::{
    market_history::{about, HistoryError, Listing, MarketHistory},
    market_stats::MarketStatsCoordinator,
    models::{AssetClass, UnifiedMarketType},
    proxy_cache::{self, Downloads, Policy},
};

mod tiers;
mod venues;

use tiers::Tier;

const POLICY: Policy = Policy {
    source: "contract",
    ttl: Duration::from_secs(600),
    failure_backoff: Duration::from_secs(10),
    max_stale: Duration::from_secs(6 * 3_600),
};
/// Until an answer that lacks a part is asked for again.
const RETRY: Duration = Duration::from_secs(60);
const MAX_CACHE_ENTRIES: usize = 2_000;
const CONCURRENCY: usize = 8;
const PATIENCE: Duration = Duration::from_secs(20);
const CLIENT_CACHE_CONTROL: &str = "public, max-age=60";

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
enum Unit {
    /// What a position is worth.
    Quote,
    /// How many coins it has.
    Base,
}

#[derive(Debug, PartialEq, Serialize)]
struct Part {
    /// In lower case.
    exchange: String,
    /// `None` where only the exchange is named.
    symbol: Option<String>,
    /// Fraction.
    weight: Option<f64>,
}

#[derive(Debug, PartialEq, Serialize)]
struct Balance {
    asset: String,
    amount: f64,
}

#[derive(Debug, PartialEq, Serialize)]
struct Fund {
    scope: &'static str,
    balances: Vec<Balance>,
}

impl Fund {
    fn of(balances: Vec<Balance>) -> Option<Self> {
        (!balances.is_empty()).then_some(Self {
            scope: "exchange",
            balances,
        })
    }
}

/// What the answer says of a market. `None` is "not published".
#[derive(Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Facts {
    asset_class: Option<AssetClass>,
    tick_size: Option<f64>,
    min_order_size: Option<f64>,
    contract_size: Option<f64>,
    funding_interval_ms: Option<i64>,
    /// Fraction per interval.
    funding_cap: Option<f64>,
    listed_at: Option<i64>,
    delists_at: Option<i64>,
    tiers: Option<Vec<Tier>>,
    tier_unit: Unit,
    index: Option<Vec<Part>>,
    insurance_fund: Option<Fund>,
    /// The parts that are `None` because a request failed.
    failed: Vec<&'static str>,
    /// Why a part is `None`, or ends early, where there is more to say than
    /// that nobody publishes it.
    reasons: BTreeMap<&'static str, &'static str>,
    /// Of the market's own page, or of the exchange.
    #[serde(skip)]
    source_url: String,
}

impl Facts {
    /// What the catalog has.
    fn of(exchange: &str, listing: &Listing) -> Self {
        let market = &listing.market;
        Self {
            asset_class: market.asset_class,
            tick_size: market.tick_size,
            min_order_size: market.min_order_size,
            contract_size: market.contract_size,
            funding_interval_ms: None,
            funding_cap: None,
            listed_at: listing.listed_at,
            delists_at: market.expiry,
            tiers: None,
            tier_unit: match listing.is_inverse {
                true => Unit::Base,
                false => Unit::Quote,
            },
            index: None,
            insurance_fund: None,
            failed: Vec::new(),
            reasons: BTreeMap::new(),
            source_url: venues::page(exchange, listing)
                .unwrap_or_else(|| about(exchange).1.to_string()),
        }
    }

    /// The answer to a question, or `None` and a note that it failed.
    fn part<T>(
        &mut self,
        names: &[&'static str],
        answer: Result<Option<T>, HistoryError>,
    ) -> Option<T> {
        answer.unwrap_or_else(|error| {
            tracing::warn!(%error, ?names, "a part of a contract's terms is missing");
            self.failed.extend(names);
            None
        })
    }

    fn valid_for(&self) -> Duration {
        match self.failed.is_empty() {
            true => POLICY.ttl,
            false => RETRY,
        }
    }
}

type Slot<T> = proxy_cache::Slot<T, HistoryError>;

struct Entry {
    slot: Arc<Slot<Facts>>,
    last_used: Instant,
}

struct Inner {
    history: MarketHistory,
    statistics: MarketStatsCoordinator,
    downloads: Downloads,
    markets: parking_lot::Mutex<HashMap<String, Entry>>,
    /// Answers that hold many markets, by question. There are a few dozen.
    shared: parking_lot::Mutex<HashMap<String, Arc<Slot<Value>>>>,
    shared_downloads: Downloads,
}

#[derive(Clone)]
pub struct Contracts {
    inner: Arc<Inner>,
}

impl Contracts {
    /// Shares the catalogs and the budgets of `history`.
    pub fn new(history: MarketHistory, statistics: MarketStatsCoordinator) -> Self {
        Self {
            inner: Arc::new(Inner {
                history,
                statistics,
                downloads: Downloads::new(CONCURRENCY, PATIENCE),
                markets: Default::default(),
                shared: Default::default(),
                shared_downloads: Downloads::new(CONCURRENCY, PATIENCE),
            }),
        }
    }

    fn slot(&self, key: &str) -> Arc<Slot<Facts>> {
        let mut entries = self.inner.markets.lock();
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
        let slot = Arc::new(Slot::with_validity(Facts::valid_for));
        entries.insert(
            key.to_string(),
            Entry {
                slot: slot.clone(),
                last_used: now,
            },
        );
        slot
    }

    /// An answer that other markets need as well.
    async fn shared<F>(
        &self,
        question: String,
        ask: impl FnOnce() -> F,
    ) -> Result<Arc<Value>, HistoryError>
    where
        F: Future<Output = Result<Value, HistoryError>> + Send + 'static,
    {
        let slot = {
            let mut shared = self.inner.shared.lock();
            shared.entry(question.clone()).or_default().clone()
        };
        let downloads = &self.inner.shared_downloads;
        let answer = proxy_cache::read(&slot, downloads, POLICY, &question, ask).await?;
        Ok(answer.data)
    }

    async fn answer(&self, query: ContractQuery) -> Result<Response, HistoryError> {
        let ContractQuery {
            exchange,
            market_id,
        } = query;
        let history = &self.inner.history;
        let exchange = history.exchange(&exchange)?;
        // The catalog is in memory. Reading it first keeps names that no
        // exchange has out of the cache.
        let listing = history.listing(&exchange, &market_id).await?;
        let slot = self.slot(&market_id);
        let facts = proxy_cache::read(&slot, &self.inner.downloads, POLICY, &market_id, || {
            let (contracts, exchange) = (self.clone(), exchange.clone());
            async move { Ok(venues::facts(&contracts, &exchange, listing).await) }
        })
        .await?;
        let body = ContractResponse {
            source: &exchange,
            source_url: &facts.data.source_url,
            fetched_at: facts.fetched_at,
            stale: facts.stale,
            exchange: &exchange,
            market_id: &market_id,
            facts: &facts.data,
        };
        let mut response = Json(body).into_response();
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            proxy_cache::cache_control(CLIENT_CACHE_CONTROL, facts.stale),
        );
        Ok(response)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ContractQuery {
    exchange: String,
    market_id: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ContractResponse<'a> {
    source: &'a str,
    source_url: &'a str,
    fetched_at: u64,
    stale: bool,
    exchange: &'a str,
    market_id: &'a str,
    #[serde(flatten)]
    facts: &'a Facts,
}

async fn get_contract(
    State(contracts): State<Contracts>,
    query: Result<Query<ContractQuery>, QueryRejection>,
) -> Response {
    let answer = match query {
        Ok(Query(query)) => contracts.answer(query).await,
        Err(error) => Err(HistoryError::Validation(error.body_text())),
    };
    match answer {
        Ok(response) => response,
        Err(HistoryError::BadSymbol(message)) => {
            let body = Json(json!({"code": "BAD_SYMBOL", "message": message}));
            (StatusCode::NOT_FOUND, body).into_response()
        }
        Err(error) => error.into_response(),
    }
}

/// Routes carry their own state, so they merge into the main router as is.
pub fn router(contracts: Contracts) -> Router {
    Router::new()
        .route("/v1/contract", get(get_contract))
        .with_state(contracts)
}

/// Perpetuals and dated futures have terms beyond the catalog's.
fn is_contract(listing: &Listing) -> bool {
    matches!(
        listing.market.market_type,
        UnifiedMarketType::Perp | UnifiedMarketType::Future
    )
}

#[cfg(test)]
mod tests;
