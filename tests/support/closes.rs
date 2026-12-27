//! An exchange that has daily closes and nothing else.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use ferris_market_data_backend::{
    exchanges::traits::{ExchangeError, MarketDataExchange},
    models::{
        CcxtOhlcv, CcxtOrderBook, CcxtTrade, ExchangeDataCapabilities, FetchMarketsParams,
        FetchOhlcvParams, FetchOrderBookParams, FetchTradesParams, MarketCatalog,
    },
};
use serde_json::{json, Value};

type Close = (i64, f64);
type Answer = dyn Fn(&str, i64) -> Vec<Close> + Send + Sync;

pub struct Exchange {
    id: &'static str,
    /// Of a spot market since a time, oldest first.
    closes: Box<Answer>,
    /// Symbol and `since` of every request.
    calls: Mutex<Vec<(String, i64)>>,
}

fn unsupported<T>() -> Result<T, ExchangeError> {
    Err(ExchangeError::UnsupportedFeature("not here".into()))
}

impl Exchange {
    pub fn new(
        id: &'static str,
        closes: impl Fn(&str, i64) -> Vec<Close> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            id,
            closes: Box::new(closes),
            calls: Mutex::default(),
        })
    }

    pub fn calls(&self) -> Vec<(String, i64)> {
        self.calls.lock().unwrap().clone()
    }

    /// KuCoin's closes under Binance's name, for where Binance does not answer.
    pub async fn stand_in(symbols: &[&str]) -> Arc<Self> {
        let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_secs();
        let mut markets: HashMap<String, Vec<Close>> = HashMap::new();
        for symbol in symbols {
            let mut closes = Vec::new();
            for page in 0..3 {
                let until = now - page * 1_400 * 86_400;
                let url = format!(
                    "https://api.kucoin.com/api/v1/market/candles?type=1day&symbol={}&startAt={}&endAt={until}",
                    symbol.replace('/', "-"),
                    until - 1_400 * 86_400,
                );
                let body: Value = reqwest::get(url).await.unwrap().json().await.unwrap();
                closes.extend(body["data"].as_array().unwrap().iter().map(|candle| {
                    let figure = |at: usize| candle[at].as_str().unwrap().parse::<f64>().unwrap();
                    (figure(0) as i64 * 1_000, figure(2))
                }));
            }
            closes.sort_by_key(|close| close.0);
            closes.dedup_by_key(|close| close.0);
            markets.insert(symbol.to_string(), closes);
        }
        Self::new("binance", move |symbol, since| {
            let closes = markets[symbol].iter().copied();
            closes.filter(|close| close.0 >= since).collect()
        })
    }
}

#[async_trait]
impl MarketDataExchange for Exchange {
    fn id(&self) -> &'static str {
        self.id
    }
    fn capabilities(&self) -> ExchangeDataCapabilities {
        ExchangeDataCapabilities::unsupported()
    }
    async fn fetch_trades(&self, _: FetchTradesParams) -> Result<Vec<CcxtTrade>, ExchangeError> {
        unsupported()
    }
    async fn fetch_ohlcv(&self, asked: FetchOhlcvParams) -> Result<Vec<CcxtOhlcv>, ExchangeError> {
        assert_eq!(asked.params, json!({"type": "spot"}));
        let since = asked.since.unwrap() as i64;
        self.calls
            .lock()
            .unwrap()
            .push((asked.symbol.clone(), since));
        let closes = (self.closes)(&asked.symbol, since).into_iter();
        Ok(closes
            .take(asked.limit.unwrap())
            .map(|(time, close)| (time as u64, 0.0, 0.0, 0.0, close, None))
            .collect())
    }
    async fn fetch_order_book(
        &self,
        _: FetchOrderBookParams,
    ) -> Result<CcxtOrderBook, ExchangeError> {
        unsupported()
    }
    async fn fetch_markets(&self, _: FetchMarketsParams) -> Result<MarketCatalog, ExchangeError> {
        unsupported()
    }
}
