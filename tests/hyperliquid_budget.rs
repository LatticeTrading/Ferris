//! What CCXT's calls leave in the process's account of Hyperliquid's limits.
//! One test, because the account is one per process.

use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use axum::{extract::State, http::StatusCode, routing::post, Json, Router};
use ferris_market_data_backend::{
    config::Config,
    exchanges::{
        ccxt::{CatalogScope, CcxtExchange, CcxtService, Venue},
        traits::MarketDataExchange,
    },
    hyperliquid::budget::{budget, Spending},
    models::{FetchOhlcvParams, FetchOrderBookParams, FetchTradesParams},
};
use serde_json::{json, Value};

async fn info(
    State(refusing): State<Arc<AtomicBool>>,
    Json(request): Json<Value>,
) -> (StatusCode, Json<Value>) {
    if refusing.load(Ordering::SeqCst) {
        return (StatusCode::TOO_MANY_REQUESTS, Json(Value::Null));
    }
    let context = json!({"markPx": "1", "midPx": "1", "openInterest": "2"});
    let spot = json!({
        "tokens": [{"index": 0, "name": "USDC", "szDecimals": 8}],
        "universe": [],
    });
    let exchange = |coin: &str| {
        json!([
            {"collateralToken": 0, "universe": [{"name": coin, "szDecimals": 2}]},
            [context],
        ])
    };
    let reply = match request["type"].as_str().unwrap() {
        "spotMeta" => spot,
        "spotMetaAndAssetCtxs" => json!([spot, []]),
        "perpDexs" => json!([null, {"name": "xyz"}, {"name": "abc"}]),
        "perpCategories" => json!([["xyz:TSLA", "stock"]]),
        "metaAndAssetCtxs" => match request["dex"].as_str() {
            Some("xyz") => exchange("xyz:TSLA"),
            Some("abc") => exchange("abc:GOLD"),
            _ => exchange("BTC"),
        },
        "l2Book" => json!({"coin": "BTC", "time": 1_700_000_000_000u64, "levels": [
            [{"px": "1", "sz": "1", "n": 1}], [{"px": "2", "sz": "1", "n": 1}]
        ]}),
        "recentTrades" => (0..21)
            .map(|tid| {
                json!({"coin": "BTC", "side": "B", "px": "1", "sz": "1", "tid": tid,
                    "time": 1_700_000_000_000u64, "hash": "0x0"})
            })
            .collect(),
        "candleSnapshot" => (0..61u64)
            .map(|minute| {
                let time = 1_700_000_040_000 + minute * 60_000;
                json!({"t": time, "T": time + 59_999, "s": "BTC", "i": "1m",
                    "o": "1", "h": "1", "l": "1", "c": "1", "v": "1", "n": 1})
            })
            .collect(),
        other => panic!("unexpected request {other}"),
    };
    (StatusCode::OK, Json(reply))
}

fn config(base: String) -> Config {
    let none = || "http://127.0.0.1:1".to_string();
    let no_ws = || "ws://127.0.0.1:1".to_string();
    Config {
        host: "127.0.0.1".into(),
        port: 0,
        hyperliquid_base_url: base,
        hyperliquid_catalog_ttl_ms: 600_000,
        extended_rest_base_url: format!("{}/api/v1", none()),
        extended_ws_url: no_ws(),
        lighter_rest_base_url: none(),
        lighter_ws_url: no_ws(),
        binance_base_url: none(),
        bybit_base_url: none(),
        aster_base_url: none(),
        apex_rest_base_url: format!("{}/api", none()),
        apex_ws_url: no_ws(),
        bitfinex_rest_base_url: none(),
        bitfinex_ws_url: no_ws(),
        kucoin_rest_base_url: none(),
        kucoin_futures_rest_base_url: none(),
        kucoin_ws_url: no_ws(),
        kucoin_futures_ws_url: no_ws(),
        nado_gateway_base_url: none(),
        nado_archive_base_url: none(),
        nado_ws_url: no_ws(),
        request_timeout_ms: 5_000,
    }
}

#[tokio::test]
async fn ccxt_calls_are_counted_and_a_429_stops_background_work() {
    let refusing = Arc::new(AtomicBool::new(false));
    let app = Router::new()
        .route("/info", post(info))
        .with_state(refusing.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let service = CcxtService::start(&config(base)).unwrap();
    let exchange = CcxtExchange::new(Venue::Hyperliquid, service.clone());
    let spent = |kind: &str| budget().totals().get(kind).copied().unwrap_or_default();
    let of = |requests, weight| Spending { requests, weight };

    service
        .catalog(Venue::Hyperliquid, CatalogScope::Default)
        .await
        .unwrap();
    assert_eq!(spent("metaAndAssetCtxs"), of(3, 60), "one per exchange");
    for kind in [
        "spotMeta",
        "perpDexs",
        "spotMetaAndAssetCtxs",
        "perpCategories",
    ] {
        assert_eq!(spent(kind), of(1, 20), "{kind}");
    }
    assert_eq!(budget().last_minute(), 140);

    let book = || FetchOrderBookParams {
        symbol: "BTC".into(),
        limit: None,
        params: Value::Null,
    };
    exchange.fetch_order_book(book()).await.unwrap();
    assert_eq!(spent("l2Book"), of(1, 2));
    let trades = FetchTradesParams {
        symbol: "BTC".into(),
        since: None,
        limit: None,
        params: Value::Null,
    };
    exchange.fetch_trades(trades).await.unwrap();
    assert_eq!(spent("recentTrades"), of(1, 22), "21 rows came");
    let candles = FetchOhlcvParams {
        symbol: "BTC".into(),
        timeframe: Some("1m".into()),
        since: Some(1_700_000_040_000),
        // More would hold up the books below: its weight is taken from the pace.
        limit: Some(120),
        params: Value::Null,
    };
    exchange.fetch_ohlcv(candles).await.unwrap();
    assert_eq!(spent("candleSnapshot"), of(1, 22), "61 rows came of 120");

    assert!(budget().ask("test", 2).is_ok());
    refusing.store(true, Ordering::SeqCst);
    assert!(exchange.fetch_order_book(book()).await.is_err());
    let refused = budget().ask("test", 2).err().expect("stopped");
    let wait = refused.retry_after.unwrap();
    assert!(wait > Duration::from_secs(50) && wait <= Duration::from_secs(60));
    refusing.store(false, Ordering::SeqCst);
    exchange.fetch_order_book(book()).await.unwrap();
    assert_eq!(spent("l2Book"), of(3, 6), "viewers go on");
    service.shutdown().await.unwrap();
}
