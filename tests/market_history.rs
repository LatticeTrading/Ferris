//! `GET /v1/market-history` against exchanges that run in this process and
//! have a value for every moment they are asked for.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use ferris_market_data_backend::{
    config::Config,
    exchanges::{
        ccxt::{CcxtExchange, CcxtService, Venue},
        registry::ExchangeRegistry,
    },
    market_history::{self, MarketHistory},
    market_stats::MarketStatsCoordinator,
    recorder::{Recorder, RecorderConfig, DAY, HOUR},
};
use serde_json::{json, Value};

const BYBIT_BTC: &str = r#"["bybit","perp","linear",null,"BTCUSDT"]"#;
/// 2020-03-15, the day Bybit lists BTCUSDT since.
const LISTED: i64 = 1_584_230_400_000;
/// 2020-08-04, a snapshot of how the day before ended.
const FIRST_OPEN_INTEREST: i64 = 1_596_499_200_000;

fn now() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    since.as_millis() as i64
}

#[derive(Clone, Default)]
struct Mock {
    /// Path and query of every request for history.
    calls: Arc<Mutex<Vec<(String, HashMap<String, String>)>>>,
    /// Answers every request for history while it is set.
    refusal: Arc<Mutex<Option<(StatusCode, Value)>>>,
}

type Asked = Query<HashMap<String, String>>;

impl Mock {
    fn note(&self, path: &str, query: &HashMap<String, String>) -> Option<Response> {
        self.calls
            .lock()
            .unwrap()
            .push((path.into(), query.clone()));
        let refusal = self.refusal.lock().unwrap().clone();
        refusal.map(|(status, body)| (status, Json(body)).into_response())
    }

    fn count(&self) -> usize {
        self.calls.lock().unwrap().len()
    }
}

fn time(query: &HashMap<String, String>, name: &str) -> i64 {
    query[name].parse().unwrap()
}

/// Bybit's figure at a time, one side: a number that says which hour it is.
fn contracts(at: i64) -> f64 {
    (at / 300_000) as f64
}

async fn bybit_open_interest(State(mock): State<Mock>, Query(query): Asked) -> Response {
    if let Some(refused) = mock.note("open-interest", &query) {
        return refused;
    }
    let step = match query["intervalTime"].as_str() {
        "5min" => 300_000,
        "15min" => 900_000,
        "1h" => HOUR,
        "4h" => 4 * HOUR,
        "1d" => DAY,
        other => panic!("interval {other}"),
    };
    let (start, end) = (time(&query, "startTime"), time(&query, "endTime"));
    assert!(end <= now(), "asked for the future");
    // The newest first, at most `limit` of them.
    let newest = end.div_euclid(step) * step;
    let rows: Vec<_> = (0..time(&query, "limit"))
        .map(|back| newest - back * step)
        .filter(|at| *at >= start.max(FIRST_OPEN_INTEREST))
        .map(|at| {
            json!({
                "openInterest": (contracts(at) * 2.0).to_string(),
                "singleOpenInterest": contracts(at).to_string(),
                "timestamp": at.to_string(),
            })
        })
        .collect();
    Json(json!({"retCode": 0, "retMsg": "OK", "result": {"list": rows}})).into_response()
}

async fn bybit_markets(Query(query): Asked) -> Json<Value> {
    let is_linear = query["category"] == "linear" && !query.contains_key("status");
    let market = json!({
        "symbol": "BTCUSDT", "contractType": "LinearPerpetual", "status": "Trading",
        "baseCoin": "BTC", "quoteCoin": "USDT", "settleCoin": "USDT",
        "launchTime": LISTED.to_string(), "deliveryTime": "0", "deliveryFeeRate": "",
        "priceScale": "2", "fundingInterval": 480,
        "leverageFilter": {"minLeverage": "1", "maxLeverage": "100", "leverageStep": "0.01"},
        "priceFilter": {"minPrice": "0.1", "maxPrice": "1999999", "tickSize": "0.1"},
        "lotSizeFilter": {"maxOrderQty": "1190", "minOrderQty": "0.001", "qtyStep": "0.001"}
    });
    let list = if is_linear { vec![market] } else { Vec::new() };
    Json(json!({
        "retCode": 0, "retMsg": "OK",
        "result": {"category": query["category"], "list": list, "nextPageCursor": ""}
    }))
}

struct Harness {
    mock: Mock,
    base: String,
    service: CcxtService,
}

impl Harness {
    async fn start() -> Self {
        Self::start_with(RecorderConfig::default(), |_| false).await
    }

    async fn start_with(recorder: RecorderConfig, is_off: fn(&str) -> bool) -> Self {
        let mock = Mock::default();
        let upstream = Router::new()
            .route("/v5/market/instruments-info", get(bybit_markets))
            .route("/v5/market/open-interest", get(bybit_open_interest))
            .with_state(mock.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, upstream).await });

        let nowhere = || "http://127.0.0.1:1".to_string();
        let no_socket = || "ws://127.0.0.1:1".to_string();
        let config = Config {
            host: "127.0.0.1".into(),
            port: 0,
            request_timeout_ms: 5_000,
            hyperliquid_base_url: url.clone(),
            hyperliquid_catalog_ttl_ms: 300_000,
            extended_rest_base_url: format!("{url}/api/v1"),
            extended_ws_url: no_socket(),
            lighter_rest_base_url: url.clone(),
            lighter_ws_url: no_socket(),
            binance_base_url: url.clone(),
            bybit_base_url: url.clone(),
            aster_base_url: nowhere(),
            apex_rest_base_url: "http://127.0.0.1:1/api".into(),
            apex_ws_url: no_socket(),
            bitfinex_rest_base_url: url.clone(),
            bitfinex_ws_url: no_socket(),
            kucoin_rest_base_url: url.clone(),
            kucoin_futures_rest_base_url: url.clone(),
            kucoin_ws_url: no_socket(),
            kucoin_futures_ws_url: no_socket(),
            nado_gateway_base_url: nowhere(),
            nado_archive_base_url: nowhere(),
            nado_ws_url: no_socket(),
        };
        let service = CcxtService::start(&config).unwrap();
        let mut registry = ExchangeRegistry::new();
        for venue in Venue::ALL {
            registry.register(Arc::new(CcxtExchange::new(venue, service.clone())));
        }
        let registry = Arc::new(registry);
        let recorder = Recorder::start(recorder).await;
        let statistics = MarketStatsCoordinator::new(registry.clone());
        let history = MarketHistory::new(
            &config,
            service.clone(),
            registry,
            statistics,
            recorder,
            is_off,
        )
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = market_history::router(history);
        tokio::spawn(async move { axum::serve(listener, app).await });
        Self {
            mock,
            base,
            service,
        }
    }

    async fn ask(&self, query: &[(&str, &str)]) -> (StatusCode, Value) {
        let client = reqwest::Client::new();
        let request = client
            .get(format!("{}/v1/market-history", self.base))
            .query(query)
            .timeout(Duration::from_secs(20));
        let response = request.send().await.unwrap();
        (response.status(), response.json().await.unwrap())
    }

    async fn history(&self, market: &str, metric: &str, more: &[(&str, &str)]) -> Value {
        let exchange: Vec<Value> = serde_json::from_str(market).unwrap();
        let mut query = vec![
            ("exchange", exchange[0].as_str().unwrap()),
            ("marketId", market),
            ("metric", metric),
        ];
        query.extend(more);
        let (status, body) = self.ask(&query).await;
        assert_eq!(status, 200, "{body}");
        body
    }

    async fn stop(self) {
        self.service.shutdown().await.unwrap();
    }
}

fn times(body: &Value) -> Vec<i64> {
    let points = body["points"].as_array().unwrap();
    points
        .iter()
        .map(|point| point[0].as_i64().unwrap())
        .collect()
}

#[tokio::test]
async fn bybit_open_interest_goes_back_to_its_first_day_without_a_gap() {
    let h = Harness::start().await;
    let day = [("interval", "1d"), ("limit", "150")];
    let first = h.history(BYBIT_BTC, "openInterest", &day).await;
    let calls = h.mock.count();
    assert!((1..=2).contains(&calls));
    let again = h.history(BYBIT_BTC, "openInterest", &day).await;
    assert_eq!(h.mock.count(), calls, "the same request asks nobody");
    assert_eq!(again["points"], first["points"]);
    assert_eq!(first["columns"], json!(["time", "amount", "value"]));
    assert_eq!(first["availableFrom"], FIRST_OPEN_INTEREST - DAY);
    // The day is named by its start and holds what was open at its end.
    let newest = first["points"].as_array().unwrap().last().unwrap();
    let today = now().div_euclid(DAY) * DAY;
    assert_eq!(*newest, json!([today - DAY, contracts(today) as i64, null]));

    let mut all = times(&first);
    let mut older = first["older"].as_i64();
    while let Some(until) = older {
        let until = until.to_string();
        let page = h
            .history(
                BYBIT_BTC,
                "openInterest",
                &[("interval", "1d"), ("limit", "700"), ("until", &until)],
            )
            .await;
        let mut times = times(&page);
        times.append(&mut all);
        all = times;
        older = page["older"].as_i64();
    }
    assert_eq!(all[0], FIRST_OPEN_INTEREST - DAY);
    assert_eq!(*all.last().unwrap(), today - DAY);
    assert!(all.windows(2).all(|pair| pair[1] - pair[0] == DAY));
    h.stop().await;
}
