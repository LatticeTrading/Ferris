//! `POST /v1/fetchImpact`: the costs of up to 50 markets, read from their books
//! and kept for two minutes each.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

use axum::{
    extract::{
        rejection::{JsonRejection, QueryRejection},
        Query, State,
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::time::{timeout, Instant};

use super::{own_params, Costs, Impact, ImpactError, SIZES_USD};
use crate::{
    exchanges::{registry::ExchangeRegistry, traits::ExchangeError},
    proxy_cache::{self, Downloads, Policy, RefreshError},
};

const MAX_MARKETS: usize = 50;
/// Markets of one exchange read side by side. Its order books that viewers wait
/// for go through the same queue.
const PER_EXCHANGE: usize = 3;
/// One market keeps the others of a request waiting no longer than this. A book
/// that comes later is there for the next request.
const PATIENCE: Duration = Duration::from_secs(25);
const MAX_CACHE_ENTRIES: usize = 2_000;
const POLICY: Policy = Policy {
    source: "order book cost",
    ttl: Duration::from_secs(120),
    failure_backoff: Duration::from_secs(10),
    max_stale: Duration::from_secs(600),
};

type Slot = proxy_cache::Slot<Impact, ImpactError>;

impl RefreshError for ImpactError {
    fn retry_after(&self) -> Option<Duration> {
        None
    }

    /// An empty side is what the market is like now, so the cost it had before
    /// is no longer true.
    fn is_definitive(&self) -> bool {
        matches!(
            self,
            Self::NotDollars
                | Self::NoBids
                | Self::NoAsks
                | Self::NotQuoted
                | Self::Exchange(
                    ExchangeError::BadSymbol(_) | ExchangeError::UnsupportedFeature(_)
                )
        )
    }

    fn internal(message: String) -> Self {
        Self::Exchange(ExchangeError::Internal(message))
    }
}

struct Entry {
    slot: Arc<Slot>,
    last_used: Instant,
}

struct Routes {
    registry: Arc<ExchangeRegistry>,
    /// By exchange id.
    downloads: BTreeMap<String, Downloads>,
    cache: parking_lot::Mutex<HashMap<String, Entry>>,
}

impl Routes {
    fn new(registry: Arc<ExchangeRegistry>) -> Self {
        let downloads = registry
            .ids()
            .into_iter()
            .map(|id| (id.to_string(), Downloads::new(PER_EXCHANGE, PATIENCE)))
            .collect();
        Self {
            registry,
            downloads,
            cache: Default::default(),
        }
    }

    fn slot(&self, key: &str) -> Arc<Slot> {
        let mut entries = self.cache.lock();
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

    async fn cost(&self, market: Market) -> Cost {
        let exchange = self.registry.get(&market.exchange);
        let exchange = exchange.expect("the request was checked");
        let params = own_params(&market.params);
        let key = json!([market.exchange, market.symbol, params]).to_string();
        let slot = self.slot(&key);
        let symbol = market.symbol.clone();
        let read = proxy_cache::read(
            &slot,
            &self.downloads[&market.exchange],
            POLICY,
            &key,
            || async move { exchange.fetch_impact(&symbol, &params).await },
        );
        let (source, source_url) = source(&market.exchange);
        let mut cost = Cost {
            source: source.unwrap_or(&market.exchange).to_string(),
            exchange: market.exchange,
            symbol: market.symbol,
            mid: None,
            buy_bps: None,
            sell_bps: None,
            source_url,
            fetched_at: None,
            stale: false,
            error: None,
        };
        match timeout(PATIENCE, read).await {
            Ok(Ok(snapshot)) => {
                cost.mid = Some(snapshot.data.mid);
                cost.buy_bps = Some(snapshot.data.buy_bps.map(rounded));
                cost.sell_bps = Some(snapshot.data.sell_bps.map(rounded));
                cost.fetched_at = Some(snapshot.data.received_at);
                cost.stale = snapshot.stale;
            }
            Ok(Err(error)) => cost.error = Some(error.reason()),
            Err(_) => cost.error = Some("Order book did not arrive in time".into()),
        }
        cost
    }
}

/// To a ten-thousandth of a basis point.
fn rounded(bps: Option<f64>) -> Option<f64> {
    bps.map(|bps| (bps * 10_000.0).round() / 10_000.0)
}

/// Name of an exchange and where its books come from.
fn source(exchange: &str) -> (Option<&'static str>, Option<&'static str>) {
    let (name, url) = match exchange {
        "hyperliquid" => ("Hyperliquid", "https://api.hyperliquid.xyz/info"),
        "binance" => ("Binance", "https://www.binance.com"),
        "bybit" => ("Bybit", "https://api.bybit.com/v5/market/orderbook"),
        "aster" => ("Aster", "https://fapi.asterdex.com/fapi/v3/depth"),
        "extended" => ("Extended", "https://api.starknet.extended.exchange/api/v1"),
        "lighterxyz" => ("Lighter", "https://mainnet.zklighter.elliot.ai"),
        "apex" => ("Apex", "https://omni.apex.exchange/api/v3/depth"),
        "bitfinex" => ("Bitfinex", "https://api-pub.bitfinex.com/v2/book"),
        "kucoin" => ("KuCoin", "https://www.kucoin.com"),
        "nado" => ("Nado", "https://gateway.prod.nado.xyz"),
        "phoenix" => ("Phoenix", "https://perp-api.phoenix.trade"),
        "txflow" => ("TxFlow", "https://rpc.txflow.com/info"),
        "variational" => (
            "Variational",
            "https://omni-client-api.prod.ap-northeast-1.variational.io/metadata/v2/stats",
        ),
        _ => return (None, None),
    };
    (Some(name), Some(url))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NoQuery {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ImpactRequest {
    markets: Vec<Market>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Market {
    exchange: String,
    symbol: String,
    #[serde(default)]
    params: Value,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ImpactResponse {
    sizes_usd: [f64; SIZES_USD.len()],
    markets: Vec<Cost>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Cost {
    exchange: String,
    symbol: String,
    mid: Option<f64>,
    buy_bps: Option<Costs>,
    sell_bps: Option<Costs>,
    source: String,
    source_url: Option<&'static str>,
    fetched_at: Option<u64>,
    stale: bool,
    error: Option<String>,
}

enum Refusal {
    Validation(String),
    InvalidExchange(String),
}

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        let (status, code, message) = match self {
            Self::Validation(message) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR", message),
            Self::InvalidExchange(exchange) => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "INVALID_EXCHANGE",
                format!("Exchange '{exchange}' is not supported"),
            ),
        };
        (status, Json(json!({"code": code, "message": message}))).into_response()
    }
}

async fn fetch_impact(
    State(routes): State<Arc<Routes>>,
    query: Result<Query<NoQuery>, QueryRejection>,
    body: Result<Json<ImpactRequest>, JsonRejection>,
) -> Result<Json<ImpactResponse>, Refusal> {
    query.map_err(|error| Refusal::Validation(error.body_text()))?;
    let Json(request) = body.map_err(|error| Refusal::Validation(error.body_text()))?;
    let mut markets = request.markets;
    if !(1..=MAX_MARKETS).contains(&markets.len()) {
        return Err(Refusal::Validation(format!(
            "markets must have 1 to {MAX_MARKETS} entries"
        )));
    }
    for market in &mut markets {
        market.exchange = market.exchange.trim().to_ascii_lowercase();
        if market.symbol.trim().is_empty() {
            return Err(Refusal::Validation("symbol cannot be empty".into()));
        }
        if !(market.params.is_null() || market.params.is_object()) {
            return Err(Refusal::Validation(
                "params must be an object or null".into(),
            ));
        }
        if !routes.downloads.contains_key(&market.exchange) {
            return Err(Refusal::InvalidExchange(market.exchange.clone()));
        }
    }
    let markets = join_all(markets.into_iter().map(|market| routes.cost(market))).await;
    Ok(Json(ImpactResponse {
        sizes_usd: SIZES_USD,
        markets,
    }))
}

pub fn router(registry: Arc<ExchangeRegistry>) -> Router {
    Router::new()
        .route("/v1/fetchImpact", post(fetch_impact))
        .with_state(Arc::new(Routes::new(registry)))
}

#[cfg(test)]
mod tests;
