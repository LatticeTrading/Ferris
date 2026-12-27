//! Which coin the caller means: by a market's catalog id, or by a name.

use std::{collections::HashMap, sync::Arc};

use parking_lot::Mutex;
use serde_json::{json, Value};

use super::DexPoolsError;
use crate::{
    coins::{self, CoinOf},
    exchanges::{ccxt::Venue, registry::ExchangeRegistry, traits::ExchangeError},
    models::{AssetClass, FetchMarketsParams, UnifiedMarketType},
};

/// Markets remembered with their coin, so that a catalog is read once for each.
const MAX_REMEMBERED: usize = 5_000;

#[derive(Debug, Clone, PartialEq)]
pub(super) struct Asked {
    pub coin: String,
    pub units: f64,
    /// CoinGecko's id, where the table of coins has one.
    pub gecko_id: Option<&'static str>,
    /// Whether a coin that is not in the table may be looked up by its ticker.
    /// Not for a market whose class is unknown: it may be a stock.
    pub by_ticker: bool,
}

impl Asked {
    fn new(CoinOf { coin, units }: CoinOf, class: Option<AssetClass>) -> Self {
        let line = coins::entry(&coin);
        let line = line.filter(|_| matches!(class, None | Some(AssetClass::Crypto)));
        Self {
            gecko_id: line.and_then(|line| line.gecko_id.as_deref()),
            by_ticker: class == Some(AssetClass::Crypto),
            coin,
            units,
        }
    }

    /// By a name somebody typed. It is a coin's: nothing else has pools.
    pub fn named(symbol: &str) -> Self {
        let class = Some(AssetClass::Crypto);
        Self::new(coins::of("", symbol, symbol, class), class)
    }
}

pub(super) struct Markets {
    registry: Arc<ExchangeRegistry>,
    known: Mutex<HashMap<String, Asked>>,
}

fn unknown(market_id: &str) -> DexPoolsError {
    DexPoolsError::Validation(format!("`{market_id}` is not a `marketId` Ferris lists"))
}

impl Markets {
    pub fn new(registry: Arc<ExchangeRegistry>) -> Self {
        Self {
            registry,
            known: Mutex::default(),
        }
    }

    pub async fn asked(&self, market_id: &str) -> Result<Asked, DexPoolsError> {
        if let Some(asked) = self.known.lock().get(market_id) {
            return Ok(asked.clone());
        }
        type Parts = (String, UnifiedMarketType, Value, Value, String);
        let (exchange, product, ..) =
            serde_json::from_str::<Parts>(market_id).map_err(|_| unknown(market_id))?;
        let adapter = self.registry.get(&exchange);
        let adapter = adapter.ok_or_else(|| DexPoolsError::InvalidExchange(exchange.clone()))?;
        let is_contract = matches!(product, UnifiedMarketType::Perp | UnifiedMarketType::Future);
        let scopes = match Venue::from_public_id(&exchange) {
            None => vec![Value::Null],
            // An id does not always say that a contract is margined in the coin.
            Some(_) if is_contract => vec![
                json!({"type": product}),
                json!({"type": product, "category": "inverse"}),
            ],
            Some(_) => vec![json!({"type": product})],
        };
        for params in scopes {
            let catalog = adapter.fetch_markets(FetchMarketsParams {
                params,
                include_inactive: true,
            });
            let catalog = match catalog.await {
                Ok(catalog) => catalog,
                Err(ExchangeError::BadSymbol(_) | ExchangeError::UnsupportedFeature(_)) => continue,
                Err(error) => return Err(DexPoolsError::Exchange(error.to_string())),
            };
            let found = catalog.markets.iter().find_map(|market| {
                let ids = market.identity.as_ref()?;
                (ids.market_id == market_id).then_some((market, &ids.exchange_market_id))
            });
            let Some((market, native_id)) = found else {
                continue;
            };
            let class = market.asset_class;
            let asked = Asked::new(coins::of(&exchange, native_id, &market.base, class), class);
            let mut known = self.known.lock();
            if known.len() >= MAX_REMEMBERED {
                known.clear();
            }
            known.insert(market_id.to_string(), asked.clone());
            return Ok(asked);
        }
        Err(unknown(market_id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_finds_its_coin_and_a_stock_never_does() {
        let named = |symbol| {
            let asked = Asked::named(symbol);
            (asked.coin, asked.units, asked.gecko_id)
        };
        assert_eq!(named("hype"), ("HYPE".into(), 1.0, Some("hyperliquid")));
        assert_eq!(named("1000PEPE"), ("PEPE".into(), 1e3, Some("pepe")));
        assert_eq!(named("kPEPE"), ("PEPE".into(), 1e3, Some("pepe")));
        // A pool is never one of the stock's.
        assert_eq!(named("STX").0, "STX");
        assert_eq!(named("NOSUCH"), ("NOSUCH".into(), 1.0, None));

        let of = |base, class| Asked::new(coins::of("lighterxyz", "9", base, class), class);
        let stock = of("PEPE", Some(AssetClass::Stock));
        assert_eq!((stock.gecko_id, stock.by_ticker), (None, false));
        let silent = of("NOSUCH", None);
        assert_eq!((silent.gecko_id, silent.by_ticker), (None, false));
        assert_eq!(of("PEPE", None).gecko_id, Some("pepe"));
    }
}
