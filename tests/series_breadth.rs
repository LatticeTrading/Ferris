#![cfg(unix)]
//! `market.breadth-….bybit` from the exchange's catalog and candles to the
//! route. The rules of a day are tested beside the code.

use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use axum::http::StatusCode;
use ferris_market_data_backend::{
    breadth::Breadth,
    daily_closes::{closed_until, DailyCloses},
    exchanges::{
        registry::ExchangeRegistry,
        traits::{ExchangeError, MarketDataExchange},
    },
    models::{
        CcxtOhlcv, CcxtOrderBook, CcxtTrade, DataCapability, ExchangeDataCapabilities,
        FetchMarketsParams, FetchOhlcvParams, FetchOrderBookParams, FetchTradesParams,
        MarketCatalog, MarketScope, UnifiedMarketType,
    },
    recorder::{Identity, Reading, Recorder, RecorderConfig, Round, RoundRow, Sides, DAY, MINUTE},
};
use serde_json::json;

#[allow(dead_code)]
#[path = "support/series.rs"]
mod support;
use support::{points, Setup};

const DAYS: i64 = 1_000;

struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        let name = format!("ferris-series-breadth-{}", std::process::id());
        let folder = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&folder);
        Self(folder)
    }

    async fn recorder(&self) -> Recorder {
        Recorder::start(RecorderConfig {
            path: Some(self.0.clone()),
            ..RecorderConfig::default()
        })
        .await
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn now() -> i64 {
    std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as i64
}

fn market_id(base: &str) -> String {
    format!("[\"bybit\",\"perp\",\"linear\",null,\"{base}USDT\"]")
}

/// `UP…` closes a dollar higher every day.
fn close(base: &str, day: i64) -> f64 {
    let sign = if base.starts_with("UP") { 1.0 } else { -1.0 };
    50_000.0 + sign * day as f64
}

/// Lists these bases with their class, and has a candle for every day.
struct Bybit {
    listed: Vec<(String, &'static str)>,
    /// Market, first day and candles of every request.
    calls: Mutex<Vec<(String, i64, usize)>>,
}

impl Bybit {
    fn new(listed: &[(String, &'static str)]) -> Arc<Self> {
        Arc::new(Self {
            listed: listed.to_vec(),
            calls: Mutex::default(),
        })
    }
}

fn unsupported<T>() -> Result<T, ExchangeError> {
    Err(ExchangeError::UnsupportedFeature("not here".into()))
}

#[async_trait]
impl MarketDataExchange for Bybit {
    fn id(&self) -> &'static str {
        "bybit"
    }

    fn capabilities(&self) -> ExchangeDataCapabilities {
        let products = vec![UnifiedMarketType::Perp];
        ExchangeDataCapabilities {
            fetch_ohlcv: DataCapability::supported(products, MarketScope::MarketSpecific),
            ..ExchangeDataCapabilities::unsupported()
        }
    }

    async fn fetch_ohlcv(&self, asked: FetchOhlcvParams) -> Result<Vec<CcxtOhlcv>, ExchangeError> {
        assert_eq!(asked.timeframe.as_deref(), Some("1d"));
        let base = self.listed.iter().map(|(base, _)| base);
        let base = base.into_iter().find(|b| market_id(b) == asked.symbol);
        let base = base.expect("a market it lists").clone();
        let (from, limit) = (asked.since.unwrap() as i64 / DAY, asked.limit.unwrap());
        self.calls.lock().unwrap().push((base.clone(), from, limit));
        let candle = |day: i64| ((day * DAY) as u64, 1.0, 1.0, 1.0, close(&base, day), None);
        Ok((from..).take(limit).map(candle).collect())
    }

    async fn fetch_markets(&self, _: FetchMarketsParams) -> Result<MarketCatalog, ExchangeError> {
        let markets = self.listed.iter().map(|(base, class)| {
            let market = json!({
                "exchange": "bybit", "symbol": format!("{base}/USDT"), "base": base,
                "quote": "USDT", "type": "perp", "assetClass": class, "expiry": null,
                "active": true, "info": {}, "marketId": market_id(base),
                "exchangeMarketId": format!("{base}USDT"), "settle": "USDT",
            });
            serde_json::from_value(market).unwrap()
        });
        Ok(MarketCatalog {
            markets: markets.collect(),
            timestamp: now() as u64,
        })
    }

    async fn fetch_trades(&self, _: FetchTradesParams) -> Result<Vec<CcxtTrade>, ExchangeError> {
        unsupported()
    }

    async fn fetch_order_book(
        &self,
        _: FetchOrderBookParams,
    ) -> Result<CcxtOrderBook, ExchangeError> {
        unsupported()
    }
}

async fn record(recorder: &Recorder, bases: impl Iterator<Item = String>) {
    let slot = now() / MINUTE * MINUTE;
    let rows = bases.map(|base| RoundRow {
        identity: Identity {
            market_id: market_id(&base),
            exchange: "bybit".into(),
            native_id: format!("{base}USDT"),
            symbol: format!("{base}/USDT"),
            market_type: UnifiedMarketType::Perp,
            base,
            quote: "USDT".into(),
            settle: Some("USDT".into()),
            asset_class: None,
        },
        oi_sides: Sides::One,
        open_interest: None,
        mark: Some(Reading {
            value: 1.0,
            received_at: slot,
        }),
        index: None,
        funding: None,
        volume: None,
    });
    let round = Round {
        slot,
        exchange: "bybit".into(),
        rows: rows.collect(),
    };
    recorder.record(round).await.unwrap();
}

/// Runs the job until `exchange` was asked for `calls` markets.
async fn load(
    recorder: &Recorder,
    exchange: Arc<Bybit>,
    calls: usize,
) -> Vec<(String, i64, usize)> {
    let mut registry = ExchangeRegistry::new();
    registry.register(exchange.clone());
    let closes = DailyCloses::start(recorder, &registry, |_| false).await;
    let breadth = Breadth::start(&registry, &closes);
    let last = async {
        loop {
            let asked: Vec<_> = exchange.calls.lock().unwrap().clone();
            if asked.len() >= calls {
                let ids = vec![market_id(&asked[calls - 1].0)];
                let known = closes.read("bybit", ids, DAYS).await.unwrap();
                if known.values().all(|known| known.settled) {
                    return asked;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let asked = tokio::time::timeout(Duration::from_secs(20), last).await;
    breadth.stop().await;
    closes.stop().await;
    asked.expect("closes in time")
}

#[tokio::test]
async fn an_exchanges_coins_become_a_share_a_day() {
    let folder = Folder::new();
    let recorder = folder.recorder().await;
    let ups = (0..24).map(|n| format!("UP{n}"));
    let downs = (0..8).map(|n| format!("DOWN{n}"));
    let coins: Vec<_> = ups.chain(downs).map(|base| (base, "crypto")).collect();
    let bases = coins.iter().map(|(base, _)| base.clone());
    record(&recorder, bases.chain(["UPSTOCK".into()])).await;
    let (today, until) = (closed_until(now()) / DAY, closed_until(now()));

    // All but three of the coins have their closes from before.
    let first = today - DAYS;
    for (base, _) in &coins[3..] {
        let days = (first..today).map(|day| (day * DAY, close(base, day)));
        let asked = (first * DAY, until);
        let market = market_id(base);
        let stored = recorder.record_closes(&market, asked, days.collect());
        stored.await.unwrap();
    }
    let with_a_stock: Vec<_> = coins
        .iter()
        .cloned()
        .chain([("UPSTOCK".into(), "stock")])
        .collect();
    let mut asked = load(&recorder, Bybit::new(&with_a_stock), 3).await;
    asked.sort();
    // A thousand days in one request each, and none of the stock.
    let expected = ["UP0", "UP1", "UP2"].map(|base| (base.to_string(), first, 1_000));
    assert_eq!(asked, expected);
    recorder.stop().await;

    // One is delisted, and another one is new.
    let recorder = folder.recorder().await;
    record(&recorder, ["UPNEW".into()].into_iter()).await;
    let listed: Vec<_> = coins[1..]
        .iter()
        .cloned()
        .chain([("UPNEW".into(), "crypto")])
        .collect();
    let asked = load(&recorder, Bybit::new(&listed), 1).await;
    assert_eq!(asked, [("UPNEW".to_string(), first, 1_000)]);

    let mut setup = Setup::new();
    setup.config.is_off = |id| id == "hyperliquid";
    setup.recorder = Some(recorder.clone());
    let harness = setup.start().await;
    let ids = harness.ids("?group=market%20breadth").await;
    let of = |exchange: &str| {
        ["above-50d", "above-200d", "up"].map(|id| format!("market.breadth-{id}.{exchange}"))
    };
    assert_eq!(ids, [of("binance"), of("bybit")].concat());

    for (id, first_day) in [("above-50d", 49), ("above-200d", 199), ("up", 1)] {
        let path = format!("/v1/series/market.breadth-{id}.bybit");
        let body = harness.body(&path).await;
        assert_eq!(
            (&body["unit"], &body["step"]),
            (&json!("percent"), &json!("day"))
        );
        assert_eq!(
            (&body["baseline"], &body["partial"]),
            (&json!(0.5), &json!(false))
        );
        assert_eq!(body["stale"], false);
        let note = body["note"].as_str().unwrap();
        assert!(note.contains("those delisted before recording began are missing"));
        // The delisted one still counts.
        let coins = json!([{"label": "Coins counted", "value": "33"}]);
        assert_eq!(body["facts"], coins);
        let history = points(&body);
        assert_eq!(history.len() as i64, DAYS - first_day);
        assert_eq!(history[0].0, (first + first_day) * DAY);
        assert_eq!(history.last().unwrap().0, until - DAY);
        assert!(history.iter().all(|(_, share)| *share == 25.0 / 33.0));
    }

    // Nothing loaded yet is no missing series.
    let (status, body, headers) = harness.get("/v1/series/market.breadth-up.binance").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "UPSTREAM_RATE_LIMITED");
    assert!(headers.contains_key("retry-after"));
    recorder.stop().await;
}
