//! `GET /v1/sectors`: which sector each market of an exchange belongs to.
//!
//! The market's class goes first: stocks and shares before their listing are
//! `stocks`, and only a coin is looked up in the table of [`coins`]. So a stock
//! never gets the sector of a coin of the same name.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

use axum::{
    extract::{rejection::QueryRejection, Query, State},
    http::header,
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{
    coins::{self, Sector},
    exchanges::{
        registry::ExchangeRegistry,
        traits::{ExchangeError, MarketDataExchange},
    },
    models::{AssetClass, FetchMarketsParams, UnifiedMarket},
    proxy_cache::{self, Downloads, Policy, RefreshError},
    recorder::RouteError,
};

const STOCKS: &str = "stocks";
const SECTORS: [(&str, &str); 4] = [
    ("layer1", "Layer 1"),
    ("defi", "DeFi"),
    ("ai", "AI"),
    (STOCKS, "Stocks"),
];
const HOUR: Duration = Duration::from_secs(3_600);
/// An answer that lacks the builder markets is replaced this soon.
const RETRY: Duration = Duration::from_secs(60);
const PATIENCE: Duration = Duration::from_secs(60);
const CLIENT_CACHE_CONTROL: &str = "public, max-age=300";

/// The market's sector; `None` is what a client calls "Other".
fn sector(market: &UnifiedMarket) -> Option<&'static str> {
    match market.asset_class? {
        AssetClass::Stock | AssetClass::PreIpo => Some(STOCKS),
        class @ AssetClass::Crypto => {
            let native_id = &market.identity.as_ref()?.exchange_market_id;
            let coin = coins::of(&market.exchange, native_id, &market.base, Some(class)).coin;
            coins::entry(&coin)?.sector.map(|sector| match sector {
                Sector::Layer1 => "layer1",
                Sector::DeFi => "defi",
                Sector::Ai => "ai",
            })
        }
        _ => None,
    }
}

struct Sectors {
    markets: BTreeMap<String, &'static str>,
    /// Hyperliquid's categories could not be read and none were known.
    incomplete: bool,
}

impl Sectors {
    fn of(markets: &[UnifiedMarket]) -> Self {
        let builders = markets.iter().filter(|market| {
            let dex = market.identity.as_ref().and_then(|ids| ids.dex.as_deref());
            dex.is_some_and(|dex| !dex.is_empty())
        });
        let mut classes = builders.map(|market| market.asset_class).peekable();
        let incomplete = classes.peek().is_some() && classes.all(|class| class.is_none());
        let markets = markets
            .iter()
            .filter_map(|market| {
                let market_id = market.identity.as_ref()?.market_id.clone();
                Some((market_id, sector(market)?))
            })
            .collect();
        Self {
            markets,
            incomplete,
        }
    }

    fn valid_for(&self) -> Duration {
        if self.incomplete {
            RETRY
        } else {
            Duration::MAX
        }
    }
}

impl RefreshError for ExchangeError {
    fn retry_after(&self) -> Option<Duration> {
        None
    }

    fn is_definitive(&self) -> bool {
        false
    }

    fn internal(message: String) -> Self {
        Self::Internal(message)
    }
}

/// Every active market of the exchange's default catalog. Binance's COIN-M
/// contracts and spot markets are catalogs of their own; Ferris loads them at
/// its start as well.
async fn load(exchange: Arc<dyn MarketDataExchange>) -> Result<Sectors, ExchangeError> {
    let mut selections = vec![json!({})];
    if exchange.id() == "binance" {
        selections.extend([json!({"category": "inverse"}), json!({"category": "spot"})]);
    }
    let mut markets = Vec::new();
    for params in selections {
        let catalog = exchange.fetch_markets(FetchMarketsParams {
            params,
            include_inactive: false,
        });
        markets.append(&mut catalog.await?.markets);
    }
    Ok(Sectors::of(&markets))
}

type Slot = proxy_cache::Slot<Sectors, ExchangeError>;

struct Routes {
    registry: Arc<ExchangeRegistry>,
    slots: HashMap<String, Arc<Slot>>,
    downloads: Downloads,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SectorsQuery {
    exchange: String,
}

#[derive(Serialize)]
struct Name {
    id: &'static str,
    name: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SectorsResponse<'a> {
    exchange: &'a str,
    list_version: u32,
    fetched_at: u64,
    stale: bool,
    sectors: [Name; 4],
    markets: &'a BTreeMap<String, &'static str>,
}

async fn get_sectors(
    State(routes): State<Arc<Routes>>,
    query: Result<Query<SectorsQuery>, QueryRejection>,
) -> Result<Response, RouteError> {
    let Query(query) = query.map_err(|error| RouteError::Validation(error.body_text()))?;
    let id = query.exchange.trim().to_ascii_lowercase();
    let exchange = routes.registry.get(&id).zip(routes.slots.get(&id));
    let Some((exchange, slot)) = exchange else {
        return Err(RouteError::InvalidExchange(id));
    };
    let policy = Policy {
        source: "sectors",
        // Builders list markets, and file them, every day.
        ttl: if id == "hyperliquid" { HOUR } else { 6 * HOUR },
        failure_backoff: Duration::from_secs(10),
        max_stale: 48 * HOUR,
    };
    let answer = proxy_cache::read(slot, &routes.downloads, policy, &id, || load(exchange)).await?;
    let stale = answer.stale || answer.data.incomplete;
    let body = Json(SectorsResponse {
        exchange: &id,
        list_version: coins::version(),
        fetched_at: answer.fetched_at,
        stale,
        sectors: SECTORS.map(|(id, name)| Name { id, name }),
        markets: &answer.data.markets,
    });
    let cache = proxy_cache::cache_control(CLIENT_CACHE_CONTROL, stale);
    Ok(([(header::CACHE_CONTROL, cache)], body).into_response())
}

pub fn router(registry: Arc<ExchangeRegistry>) -> Router {
    let slot = || Arc::new(Slot::with_validity(Sectors::valid_for));
    let slots = registry.ids().into_iter();
    Router::new()
        .route("/v1/sectors", get(get_sectors))
        .with_state(Arc::new(Routes {
            slots: slots.map(|id| (id.to_string(), slot())).collect(),
            registry,
            downloads: Downloads::new(4, PATIENCE),
        }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{MarketIdentity, UnifiedMarketInfo, UnifiedMarketType};
    use AssetClass::*;

    fn market(
        exchange: &str,
        native_id: &str,
        base: &str,
        asset_class: Option<AssetClass>,
    ) -> UnifiedMarket {
        let dex = native_id.split_once(':').map(|(dex, _)| dex.to_string());
        UnifiedMarket {
            exchange: exchange.into(),
            symbol: format!("{base}/USDT"),
            base: base.into(),
            quote: "USDT".into(),
            market_type: UnifiedMarketType::Perp,
            asset_class,
            expiry: None,
            active: true,
            min_order_size: None,
            tick_size: None,
            contract_size: None,
            fees: None,
            info: UnifiedMarketInfo::default(),
            identity: Some(MarketIdentity {
                market_id: native_id.into(),
                exchange_market_id: native_id.into(),
                category: None,
                dex,
                contract_type: None,
                settle: Some("USDT".into()),
                settlement_asset_id: None,
            }),
        }
    }

    #[test]
    fn a_markets_class_decides_before_its_name() {
        for (exchange, native_id, base, class, expected) in [
            ("bybit", "BTCUSDT", "BTC", Some(Crypto), Some("layer1")),
            ("bybit", "CVXUSDT", "CVX", Some(Crypto), Some("defi")),
            (
                "bybit",
                "CVXSTOCKUSDT",
                "CVXSTOCK",
                Some(Stock),
                Some("stocks"),
            ),
            ("variational", "CVX-PERP", "CVX", None, None),
            (
                "hyperliquid",
                "io:OAI",
                "IO-OAI",
                Some(PreIpo),
                Some("stocks"),
            ),
            ("hyperliquid", "xyz:GOLD", "XYZ-GOLD", Some(Commodity), None),
            ("bybit", "DOGEUSDT", "DOGE", Some(Crypto), None),
        ] {
            let market = market(exchange, native_id, base, class);
            assert_eq!(sector(&market), expected, "{native_id}");
        }
    }

    #[test]
    fn builder_markets_without_any_class_are_missing_for_now() {
        let own = market("hyperliquid", "BTC", "BTC", Some(Crypto));
        let unread = market("hyperliquid", "xyz:TSLA", "XYZ-TSLA", None);
        let read = market("hyperliquid", "xyz:NVDA", "XYZ-NVDA", Some(Stock));
        let all = |markets: &[&UnifiedMarket]| {
            let markets: Vec<_> = markets.iter().map(|market| (*market).clone()).collect();
            Sectors::of(&markets)
        };
        let missing = all(&[&own, &unread]);
        assert!(missing.incomplete && missing.markets.len() == 1);
        assert!(!all(&[&own, &unread, &read]).incomplete);
        assert!(!all(&[&own]).incomplete);
    }
}
