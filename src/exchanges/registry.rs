use std::{collections::HashMap, sync::Arc};

use serde_json::{json, Value};

use super::{
    ccxt::Venue,
    traits::{ExchangeError, MarketDataExchange},
};
use crate::{
    coins,
    models::{FetchMarketsParams, UnifiedMarket},
    recorder::Recorder,
};

/// The exchange a `marketId` begins with, as it is written there.
pub fn exchange_of(market_id: &str) -> String {
    let ids: Vec<Value> = serde_json::from_str(market_id).unwrap_or_default();
    let exchange = ids.first().and_then(Value::as_str);
    exchange.unwrap_or_default().into()
}

#[derive(Default)]
pub struct ExchangeRegistry {
    exchanges: HashMap<String, Arc<dyn MarketDataExchange>>,
}

impl ExchangeRegistry {
    pub fn new() -> Self {
        Self {
            exchanges: HashMap::new(),
        }
    }

    pub fn register(&mut self, exchange: Arc<dyn MarketDataExchange>) {
        self.exchanges
            .insert(exchange.id().to_ascii_lowercase(), exchange);
    }

    pub fn get(&self, exchange_id: &str) -> Option<Arc<dyn MarketDataExchange>> {
        self.exchanges
            .get(&exchange_id.to_ascii_lowercase())
            .cloned()
    }

    pub fn ids(&self) -> Vec<&str> {
        let mut ids: Vec<_> = self.exchanges.keys().map(String::as_str).collect();
        ids.sort_unstable();
        ids
    }

    /// The coin a `marketId` is of, a key of [`coins`]. `None` as for
    /// [`Self::market`].
    pub async fn coin(
        &self,
        recorder: &Recorder,
        market_id: &str,
    ) -> Result<Option<String>, ExchangeError> {
        // The recorder knows it better: it compares prices.
        if let Some(market) = recorder.market(market_id) {
            return Ok(Some(market.coin.clone()));
        }
        let Some(market) = self.market(market_id).await? else {
            return Ok(None);
        };
        let native_id = market.identity.as_ref().map(|ids| &ids.exchange_market_id);
        let native_id = native_id.map_or("", String::as_str);
        let coin = coins::of(
            &market.exchange,
            native_id,
            &market.base,
            market.asset_class,
        );
        Ok(Some(coin.coin))
    }

    /// The market a `marketId` of a catalog names. `None` if no exchange here
    /// has the name it begins with.
    pub async fn market(&self, market_id: &str) -> Result<Option<UnifiedMarket>, ExchangeError> {
        let unknown = || ExchangeError::BadSymbol(format!("`{market_id}` is not a `marketId`"));
        let parts: Vec<Value> = serde_json::from_str(market_id).map_err(|_| unknown())?;
        let [Value::String(id), product, category, ..] = &parts[..] else {
            return Err(unknown());
        };
        let Some(exchange) = self.get(id) else {
            return Ok(None);
        };
        let mut wanted = vec![match Venue::from_public_id(id) {
            Some(_) => json!({"type": product, "category": category}),
            None => Value::Null,
        }];
        if id == "binance" {
            // Its ids do not say which of its two futures exchanges they are of.
            wanted.push(json!({"type": product, "subType": "inverse"}));
        }
        for params in wanted {
            let request = FetchMarketsParams {
                include_inactive: true,
                params,
            };
            let catalog = exchange.fetch_markets(request).await?;
            let is_it = |market: &UnifiedMarket| {
                let identity = market.identity.as_ref();
                identity.is_some_and(|identity| identity.market_id == market_id)
            };
            if let Some(market) = catalog.markets.into_iter().find(is_it) {
                return Ok(Some(market));
            }
        }
        Err(unknown())
    }
}
