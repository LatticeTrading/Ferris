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
    proxy_cache::{self, Downloads, Policy, Snapshot},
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
/// Until an answer that lacks a part, or has an old one, is asked for again.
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

/// Which value of a position picks its tier.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
enum TierBy {
    /// At the price that is asked about.
    Value,
    /// At the price it was opened at.
    Entry,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
struct Part {
    /// In lower case.
    exchange: String,
    /// `None` where only the exchange is named.
    symbol: Option<String>,
    /// Fraction.
    weight: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
struct Balance {
    asset: String,
    amount: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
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

/// The row of the exchange's catalog, among the parts in [`Read`].
const CATALOG: &str = "catalog";

/// When the parts of an answer were read.
#[derive(Debug, PartialEq)]
struct Read {
    /// The requests for this market alone, ms.
    at: u64,
    /// Parts that are from another time, and whether they are older than they
    /// should be.
    others: BTreeMap<&'static str, (u64, bool)>,
}

impl Read {
    fn at(&self, part: &str) -> u64 {
        self.others.get(part).map_or(self.at, |(at, _)| *at)
    }

    fn oldest(&self) -> u64 {
        let others = self.others.values().map(|(at, _)| *at);
        others.fold(self.at, u64::min)
    }

    fn is_stale(&self) -> bool {
        self.others.values().any(|(_, is_stale)| *is_stale)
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
    /// What it counts: dollars where the margin is in the coin.
    contract_unit: Option<Unit>,
    funding_interval_ms: Option<i64>,
    /// Fraction per interval.
    funding_cap: Option<f64>,
    listed_at: Option<i64>,
    delists_at: Option<i64>,
    tiers: Option<Vec<Tier>>,
    tier_unit: Unit,
    tier_by: Option<TierBy>,
    /// What the exchange adds to the maintenance rate in its own formula of the
    /// liquidation price.
    liquidation_fee_rate: Option<f64>,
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
    #[serde(skip)]
    read: Read,
}

impl Facts {
    /// What the catalog has.
    fn of(exchange: &str, listing: &Listing, now: u64) -> Self {
        let market = &listing.market;
        // A catalog is read again when somebody asks. One that is this old
        // could not be, or nobody had asked.
        let is_old = now.saturating_sub(listing.fetched_at) > POLICY.ttl.as_millis() as u64;
        let catalog = (CATALOG, (listing.fetched_at, is_old));
        Self {
            asset_class: market.asset_class,
            // Hyperliquid's prices have five significant digits: the step
            // follows the price, and the catalog's is only that of now.
            tick_size: market.tick_size.filter(|_| exchange != "hyperliquid"),
            min_order_size: market.min_order_size,
            contract_size: market.contract_size,
            contract_unit: market.contract_size.map(|_| match listing.is_inverse {
                true => Unit::Quote,
                false => Unit::Base,
            }),
            funding_interval_ms: None,
            funding_cap: None,
            listed_at: listing.listed_at,
            delists_at: market.expiry,
            tiers: None,
            tier_unit: match listing.is_inverse {
                true => Unit::Base,
                false => Unit::Quote,
            },
            tier_by: None,
            liquidation_fee_rate: None,
            index: None,
            insurance_fund: None,
            failed: Vec::new(),
            reasons: BTreeMap::new(),
            source_url: venues::page(exchange, listing)
                .unwrap_or_else(|| about(exchange).1.to_string()),
            read: Read {
                at: now,
                others: BTreeMap::from([catalog]),
            },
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

    /// The same for an answer that other markets share, and may be older.
    fn shared_part(
        &mut self,
        names: &[&'static str],
        answer: Result<Snapshot<Value>, HistoryError>,
    ) -> Option<Arc<Value>> {
        let answer = self.part(names, answer.map(Some))?;
        for name in names {
            let read = (answer.fetched_at, answer.stale);
            self.read.others.insert(name, read);
        }
        Some(answer.data)
    }

    /// Takes from the answer before what could not be read this time, unless
    /// that is too old by now.
    fn keep(&mut self, before: &Self) {
        let too_old = POLICY.max_stale.as_millis() as u64;
        for part in std::mem::take(&mut self.failed) {
            let at = before.read.at(part);
            let is_known = !before.failed.contains(&part);
            if !is_known || self.read.at.saturating_sub(at) > too_old {
                self.failed.push(part);
                continue;
            }
            match part {
                "tiers" => {
                    self.tiers.clone_from(&before.tiers);
                    self.tier_unit = before.tier_unit;
                    self.tier_by = before.tier_by;
                }
                "index" => self.index.clone_from(&before.index),
                "insuranceFund" => self.insurance_fund.clone_from(&before.insurance_fund),
                "fundingIntervalMs" => self.funding_interval_ms = before.funding_interval_ms,
                "fundingCap" => self.funding_cap = before.funding_cap,
                "listedAt" => self.listed_at = before.listed_at,
                part => unreachable!("`{part}` is never asked for"),
            }
            if let Some(reason) = before.reasons.get(part) {
                self.reasons.insert(part, reason);
            }
            self.read.others.insert(part, (at, true));
        }
    }

    fn valid_for(&self) -> Duration {
        match self.failed.is_empty() && !self.read.is_stale() {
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
    ) -> Result<Snapshot<Value>, HistoryError>
    where
        F: Future<Output = Result<Value, HistoryError>> + Send + 'static,
    {
        let slot = {
            let mut shared = self.inner.shared.lock();
            shared.entry(question.clone()).or_default().clone()
        };
        let downloads = &self.inner.shared_downloads;
        // Nobody waits for it but a refresh, which would keep an old one.
        proxy_cache::read_refreshed(&slot, downloads, POLICY, &question, ask).await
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
            let before = slot.last(POLICY.max_stale);
            async move {
                let mut facts = venues::facts(&contracts, &exchange, listing).await;
                if let Some(before) = before {
                    facts.keep(&before.data);
                }
                Ok(facts)
            }
        })
        .await?;
        let stale = facts.stale || facts.data.read.is_stale();
        let body = ContractResponse {
            source: &exchange,
            source_url: &facts.data.source_url,
            fetched_at: facts.data.read.oldest(),
            stale,
            exchange: &exchange,
            market_id: &market_id,
            facts: &facts.data,
        };
        let mut response = Json(body).into_response();
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            proxy_cache::cache_control(CLIENT_CACHE_CONTROL, stale),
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
