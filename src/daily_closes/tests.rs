use super::*;
use crate::{
    models::{
        CcxtOhlcv, CcxtOrderBook, CcxtTrade, DataCapability, ExchangeDataCapabilities,
        FetchMarketsParams, FetchOrderBookParams, FetchTradesParams, MarketCatalog, MarketScope,
        UnifiedMarketType,
    },
    recorder::{Identity, Reading, RecorderConfig, Round, RoundRow, Sides},
};
use async_trait::async_trait;

/// Has a candle for every day, closing at the day's number, and at most 200 in
/// an answer, as KuCoin.
#[derive(Default)]
struct Fake {
    calls: Mutex<Vec<(String, i64, i64)>>,
}

#[async_trait]
impl MarketDataExchange for Fake {
    fn id(&self) -> &'static str {
        "kucoin"
    }

    fn capabilities(&self) -> ExchangeDataCapabilities {
        let products = vec![UnifiedMarketType::Perp];
        ExchangeDataCapabilities {
            fetch_ohlcv: DataCapability::supported(products, MarketScope::MarketSpecific),
            ..ExchangeDataCapabilities::unsupported()
        }
    }

    async fn fetch_ohlcv(&self, params: FetchOhlcvParams) -> Result<Vec<CcxtOhlcv>, ExchangeError> {
        let (since, limit) = (params.since.unwrap() as i64, params.limit.unwrap() as i64);
        let call = (params.symbol.clone(), since / DAY, limit);
        self.calls.lock().push(call);
        if params.symbol == "GONE" {
            return Err(ExchangeError::BadSymbol("GONE".into()));
        }
        let candle = |day: i64| ((day * DAY) as u64, 1.0, 1.0, 1.0, day as f64, None);
        Ok((since / DAY..)
            .take(limit.min(200) as usize)
            .map(candle)
            .collect())
    }

    async fn fetch_trades(&self, _: FetchTradesParams) -> Result<Vec<CcxtTrade>, ExchangeError> {
        unreachable!()
    }

    async fn fetch_order_book(
        &self,
        _: FetchOrderBookParams,
    ) -> Result<CcxtOrderBook, ExchangeError> {
        unreachable!()
    }

    async fn fetch_markets(&self, _: FetchMarketsParams) -> Result<MarketCatalog, ExchangeError> {
        unreachable!()
    }
}

fn row(market_id: &str, now: i64) -> RoundRow {
    RoundRow {
        identity: Identity {
            market_id: market_id.into(),
            exchange: "kucoin".into(),
            native_id: market_id.into(),
            symbol: format!("{market_id}/USDT"),
            market_type: UnifiedMarketType::Perp,
            base: market_id.into(),
            quote: "USDT".into(),
            settle: Some("USDT".into()),
            asset_class: None,
        },
        oi_sides: Sides::One,
        open_interest: None,
        mark: Some(Reading {
            value: 1.0,
            received_at: now,
        }),
        index: None,
        funding: None,
        volume: None,
    }
}

#[tokio::test]
async fn the_asked_market_comes_first_and_nothing_is_fetched_twice() {
    let folder = std::env::temp_dir().join(format!("ferris-closes-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&folder);
    let recorder = Recorder::start(RecorderConfig {
        path: Some(folder.clone()),
        ..RecorderConfig::default()
    })
    .await;
    let now = now_ms() as i64;
    let markets = ["BTC", "ETH", "GONE"];
    let round = Round {
        slot: now / MINUTE * MINUTE,
        exchange: "kucoin".into(),
        rows: markets.map(|market| row(market, now)).to_vec(),
    };
    recorder.record(round).await.unwrap();

    let fake = Arc::new(Fake::default());
    let mut registry = ExchangeRegistry::new();
    registry.register(fake.clone());
    let read = |closes: DailyCloses, days: i64| async move {
        loop {
            let known = closes.read("kucoin", markets.map(String::from).to_vec(), days);
            let known = known.await.unwrap();
            if known.values().all(|known| known.settled) {
                return known;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let patience = Duration::from_secs(20);

    let closes = DailyCloses::start(&recorder, &registry, |_| false).await;
    closes.want("kucoin", ["GONE", "BTC"], 366);
    closes.want_first("kucoin", "ETH", 366);
    let known = tokio::time::timeout(patience, read(closes.clone(), 366));
    let known = known.await.unwrap();
    let today = closed_until(now) / DAY;
    let points = &known["ETH"].closes.points;
    assert_eq!(points.len(), 366);
    assert_eq!(points[0].value, (today - 366) as f64);
    assert_eq!(points[365].value, (today - 1) as f64);
    // Refused for good, so nobody waits for it.
    assert!(known["GONE"].closes.points.is_empty());
    {
        let calls = fake.calls.lock();
        let of: Vec<_> = calls.iter().map(|(market, _, _)| market.as_str()).collect();
        assert_eq!(of, ["ETH", "ETH", "GONE", "BTC", "BTC"]);
        assert_eq!(calls[1].1, calls[0].1 + 200);
    }
    closes.stop().await;

    // After a restart only what is older is asked for.
    fake.calls.lock().clear();
    let closes = DailyCloses::start(&recorder, &registry, |_| false).await;
    closes.want("kucoin", ["BTC", "ETH"], 366);
    closes.want("kucoin", ["ETH"], 400);
    closes.want_first("kucoin", "GONE", 366);
    let known = tokio::time::timeout(patience, read(closes.clone(), 366));
    assert_eq!(known.await.unwrap()["BTC"].closes.points.len(), 366);
    let deeper = async {
        loop {
            let known = closes
                .read("kucoin", vec!["ETH".into()], 400)
                .await
                .unwrap();
            if known["ETH"].settled {
                return known["ETH"].closes.points.len();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    assert_eq!(tokio::time::timeout(patience, deeper).await.unwrap(), 400);
    let calls = fake.calls.lock().clone();
    let older = ("ETH".to_string(), today - 400, 34);
    assert_eq!(calls, [("GONE".to_string(), today - 366, 200), older]);
    closes.stop().await;
    recorder.stop().await;
    let _ = std::fs::remove_dir_all(&folder);
}

#[test]
fn a_new_day_is_asked_for_ten_minutes_after_midnight() {
    let midnight = 20_000 * DAY;
    assert_eq!(closed_until(midnight + 9 * MINUTE), midnight - DAY);
    assert_eq!(closed_until(midnight + 10 * MINUTE), midnight);
    let from = midnight - 30 * DAY;
    assert_eq!(missing(None, from, midnight), Some((from, midnight)));
    let asked = Some((from, midnight - DAY));
    assert_eq!(
        missing(asked, from, midnight),
        Some((midnight - DAY, midnight))
    );
    let recent = Some((from + DAY, midnight));
    assert_eq!(missing(recent, from, midnight), Some((from, from + DAY)));
    assert_eq!(missing(Some((from - DAY, midnight)), from, midnight), None);
}

#[test]
fn a_market_is_asked_for_by_the_name_its_exchange_knows() {
    let mut market = row("id", 0).identity;
    let mut ask = |exchange: &str, native_id: &str, settle: &str| {
        market.exchange = exchange.into();
        market.native_id = native_id.into();
        market.base = "BTC".into();
        market.settle = Some(settle.into());
        let (symbol, params) = request(&market);
        (symbol.to_string(), params)
    };
    assert_eq!(ask("bybit", "BTCUSDT", "USDT"), ("id".into(), json!({})));
    let inverse = json!({"category": "inverse"});
    assert_eq!(ask("bybit", "BTCUSD", "BTC"), ("id".into(), inverse));
    assert_eq!(ask("txflow", "35", "USDC"), ("35".into(), json!({})));
}
