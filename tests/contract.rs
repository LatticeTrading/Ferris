//! `GET /v1/contract` against exchanges that run in this process.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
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
    contract::{self, Contracts},
    exchanges::{
        ccxt::{CcxtExchange, CcxtService, Venue},
        registry::ExchangeRegistry,
    },
    market_history::MarketHistory,
    market_stats::MarketStatsCoordinator,
    recorder::{Recorder, RecorderConfig},
};
use serde_json::{json, Value};

const BYBIT_BTC: &str = r#"["bybit","perp","linear",null,"BTCUSDT"]"#;
const BYBIT_DATED: &str = r#"["bybit","future","linear",null,"BTCUSDT-25JUN27"]"#;
const BINANCE_BTC: &str = r#"["binance","perp",null,null,"BTCUSDT"]"#;
const BINANCE_WIF: &str = r#"["binance","perp",null,null,"WIFUSDT"]"#;

const KUCOIN_BTC: &str = r#"["kucoin","perp",null,null,"XBTUSDTM"]"#;

#[derive(Clone, Default)]
struct Mock {
    /// The questions about markets, in their order.
    asked: Arc<Mutex<Vec<String>>>,
    /// Of these, those that begin like this fail.
    down: Arc<Mutex<Option<&'static str>>>,
}

impl Mock {
    fn note(&self, path: &str, name: &str) {
        self.asked.lock().unwrap().push(format!("{path} {name}"));
    }

    fn fail(&self, path: Option<&'static str>) {
        *self.down.lock().unwrap() = path;
    }

    fn sorted(&self) -> Vec<String> {
        let mut calls = self.asked.lock().unwrap().clone();
        calls.sort();
        calls
    }
}

type Asked = Query<HashMap<String, String>>;

async fn bybit_markets(Query(query): Asked) -> Json<Value> {
    let market = |symbol: &str, kind: &str, delivery: &str| {
        json!({
            "symbol": symbol, "contractType": kind, "status": "Trading",
            "baseCoin": "BTC", "quoteCoin": "USDT", "settleCoin": "USDT",
            "launchTime": "1584230400000", "deliveryTime": delivery, "deliveryFeeRate": "",
            "priceScale": "2", "fundingInterval": 480, "upperFundingRate": "0.00333",
            "leverageFilter": {"minLeverage": "1", "maxLeverage": "150", "leverageStep": "0.01"},
            "priceFilter": {"minPrice": "0.1", "maxPrice": "1999999", "tickSize": "0.1"},
            "lotSizeFilter": {"maxOrderQty": "1190", "minOrderQty": "0.001", "qtyStep": "0.001"}
        })
    };
    let list = match query["category"] == "linear" && !query.contains_key("status") {
        true => vec![
            market("BTCUSDT", "LinearPerpetual", "0"),
            market("BTCUSDT-25JUN27", "LinearFutures", "1813910400000"),
        ],
        false => Vec::new(),
    };
    Json(json!({
        "retCode": 0, "retMsg": "OK",
        "result": {"category": query["category"], "list": list, "nextPageCursor": ""}
    }))
}

async fn bybit_tiers(State(mock): State<Mock>, Query(query): Asked) -> Response {
    mock.note("risk-limit", &query["symbol"]);
    assert_eq!(query["category"], "linear");
    if *mock.down.lock().unwrap() == Some("risk-limit") {
        return StatusCode::BAD_GATEWAY.into_response();
    }
    Json(
        json!({"retCode": 0, "retMsg": "OK", "result": {"category": "linear", "list": [
            {"riskLimitValue": "300000", "maintenanceMargin": "0.0033", "initialMargin": "0.0066",
             "maxLeverage": "150.00", "mmDeduction": ""},
            {"riskLimitValue": "2000000", "maintenanceMargin": "0.005", "initialMargin": "0.01",
             "maxLeverage": "100.00", "mmDeduction": "510"}
        ]}}),
    )
    .into_response()
}

async fn bybit_index(State(mock): State<Mock>, Query(query): Asked) -> Response {
    mock.note("index", &query["indexName"]);
    (StatusCode::BAD_GATEWAY, "down").into_response()
}

async fn bybit_insurance(State(mock): State<Mock>, Query(query): Asked) -> Json<Value> {
    mock.note("insurance", &query["coin"]);
    Json(json!({"retCode": 0, "retMsg": "OK", "result": {"list": [
        {"coin": "USDT", "symbols": "XBTCUSDT,ETHUSDT", "balance": "1"},
        {"coin": "USDT", "symbols": "ETHUSDT,BTCUSDT", "balance": "394974612.61"}
    ]}}))
}

async fn binance_markets() -> Json<Value> {
    let market = |symbol: &str, base: &str, delivery: i64| {
        json!({
            "symbol": symbol, "pair": symbol, "contractType": "PERPETUAL", "status": "TRADING",
            "baseAsset": base, "quoteAsset": "USDT", "marginAsset": "USDT",
            "onboardDate": 1_567_965_300_000_i64, "deliveryDate": delivery,
            "pricePrecision": 2, "quantityPrecision": 3,
            "filters": [
                {"filterType": "PRICE_FILTER", "minPrice": "0.1", "maxPrice": "1000000", "tickSize": "0.1"},
                {"filterType": "LOT_SIZE", "minQty": "0.001", "maxQty": "10000", "stepSize": "0.001"}
            ]
        })
    };
    Json(json!({"symbols": [
        market("BTCUSDT", "BTC", 4_133_404_800_000),
        market("WIFUSDT", "WIF", 1_800_000_000_000)
    ]}))
}

async fn binance_funding(State(mock): State<Mock>) -> Response {
    mock.note("fundingInfo", "");
    if *mock.down.lock().unwrap() == Some("fundingInfo") {
        return StatusCode::BAD_GATEWAY.into_response();
    }
    Json(json!([{
        "symbol": "WIFUSDT", "adjustedFundingRateCap": "0.02000000",
        "adjustedFundingRateFloor": "-0.02000000", "fundingIntervalHours": 4
    }]))
    .into_response()
}

async fn kucoin_markets() -> Json<Value> {
    Json(json!({"code": "200000", "data": [{
        "symbol": "XBTUSDTM", "rootSymbol": "USDT", "type": "FFWCSX",
        "firstOpenDate": 1_585_555_200_000_i64, "expireDate": null, "settleDate": null,
        "baseCurrency": "XBT", "quoteCurrency": "USDT", "settleCurrency": "USDT",
        "maxOrderQty": 1_000_000, "maxPrice": 1_000_000.0, "lotSize": 1, "tickSize": 0.1,
        "multiplier": 0.001, "makerFeeRate": 0.0002, "takerFeeRate": 0.0006,
        "isInverse": false, "isQuanto": true, "status": "Open",
        "nextFundingRateTime": 20_022_985, "fundingRateGranularity": 28_800_000, "fundingRateCap": 0.003,
        "sourceExchanges": ["okex", "binance"]
    }]}))
}

async fn kucoin_tiers() -> Json<Value> {
    Json(json!({"code": "200000", "data": [
        {"symbol": "XBTUSDTM", "level": 1, "maxRiskLimit": 250_000, "minRiskLimit": 0,
         "maxLeverage": 125, "initialMargin": 0.008, "maintainMargin": 0.004},
        {"symbol": "XBTUSDTM", "level": 2, "maxRiskLimit": 600_000, "minRiskLimit": 250_000,
         "maxLeverage": 100, "initialMargin": 0.01, "maintainMargin": 0.005}
    ]}))
}

async fn binance_index(Query(query): Asked) -> Response {
    if query["symbol"] == "WIFUSDT" {
        let body = json!({"code": -1121, "msg": "Invalid symbol."});
        return (StatusCode::BAD_REQUEST, Json(body)).into_response();
    }
    Json(json!({"symbol": query["symbol"], "constituents": [
        {"exchange": "binance", "symbol": "BTCUSDT", "price": "49800.01", "weight": "0.43478261"},
        {"exchange": "OKEX", "symbol": "BTC-USDT", "price": "49799.1", "weight": "0.13043478"}
    ]}))
    .into_response()
}

async fn binance_insurance() -> Json<Value> {
    Json(json!({"symbols": ["BTCUSDT"], "assets": [
        {"asset": "USDT", "marginBalance": "701537322.627008", "updateTime": 1}
    ]}))
}

struct Harness {
    mock: Mock,
    url: String,
    service: CcxtService,
}

impl Harness {
    async fn start() -> Self {
        let mock = Mock::default();
        let upstream = Router::new()
            .route("/v5/market/instruments-info", get(bybit_markets))
            .route("/v5/market/risk-limit", get(bybit_tiers))
            .route("/v5/market/index-price-components", get(bybit_index))
            .route("/v5/market/insurance", get(bybit_insurance))
            .route("/fapi/v1/exchangeInfo", get(binance_markets))
            .route("/fapi/v1/fundingInfo", get(binance_funding))
            .route("/fapi/v1/constituents", get(binance_index))
            .route("/fapi/v1/insuranceBalance", get(binance_insurance))
            .route("/api/v1/contracts/active", get(kucoin_markets))
            .route("/api/v1/contracts/risk-limit/:symbol", get(kucoin_tiers))
            .with_state(mock.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let exchanges = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, upstream).await });

        let nowhere = || "http://127.0.0.1:1".to_string();
        let no_socket = || "ws://127.0.0.1:1".to_string();
        let config = Config {
            host: "127.0.0.1".into(),
            port: 0,
            request_timeout_ms: 5_000,
            hyperliquid_base_url: nowhere(),
            hyperliquid_catalog_ttl_ms: 300_000,
            extended_rest_base_url: "http://127.0.0.1:1/api/v1".into(),
            extended_ws_url: no_socket(),
            lighter_rest_base_url: nowhere(),
            lighter_ws_url: no_socket(),
            binance_base_url: exchanges.clone(),
            bybit_base_url: exchanges.clone(),
            aster_base_url: nowhere(),
            apex_rest_base_url: "http://127.0.0.1:1/api".into(),
            apex_ws_url: no_socket(),
            bitfinex_rest_base_url: nowhere(),
            bitfinex_ws_url: no_socket(),
            kucoin_rest_base_url: nowhere(),
            kucoin_futures_rest_base_url: exchanges,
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
        let history = MarketHistory::new(
            &config,
            service.clone(),
            registry.clone(),
            Recorder::start(RecorderConfig::default()).await,
            |exchange| exchange == "nado",
        );
        let app = contract::router(Contracts::new(
            history.unwrap(),
            MarketStatsCoordinator::new(registry),
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1/contract", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        Self { mock, url, service }
    }

    async fn ask(&self, query: &[(&str, &str)]) -> (u16, Value) {
        let request = reqwest::Client::new().get(&self.url).query(query);
        let response = request.timeout(Duration::from_secs(20)).send().await;
        let response = response.unwrap();
        (response.status().as_u16(), response.json().await.unwrap())
    }

    async fn contract(&self, exchange: &str, market_id: &str) -> Value {
        let query = [("exchange", exchange), ("marketId", market_id)];
        let (status, body) = self.ask(&query).await;
        assert_eq!(status, 200, "{body}");
        body
    }
}

#[tokio::test]
async fn a_part_that_failed_is_null_and_named_and_the_rest_answers() {
    let h = Harness::start().await;
    let mut body = h.contract("bybit", BYBIT_BTC).await;
    assert!(body["fetchedAt"].take().is_u64());
    assert_eq!(
        body,
        json!({
            "source": "bybit", "sourceUrl": "https://www.bybit.com/trade/usdt/BTCUSDT",
            "fetchedAt": null, "stale": false, "exchange": "bybit", "marketId": BYBIT_BTC,
            "assetClass": "crypto", "tickSize": 0.1, "minOrderSize": 0.001, "contractSize": 1.0,
            "contractUnit": "base",
            "fundingIntervalMs": 28_800_000, "fundingCap": 0.00333,
            "listedAt": 1_584_230_400_000_i64, "delistsAt": null,
            "tiers": [
                {"from": 0.0, "to": 300_000.0, "maxLeverage": 150.0, "initialRate": 0.0066,
                 "maintenanceRate": 0.0033, "deduction": 0.0},
                {"from": 300_000.0, "to": 2_000_000.0, "maxLeverage": 100.0, "initialRate": 0.01,
                 "maintenanceRate": 0.005, "deduction": 510.0}
            ],
            "tierUnit": "quote", "tierBy": "value", "liquidationFeeRate": null, "index": null,
            // Of the pool that names this market, not one whose name holds its.
            "insuranceFund": {
                "scope": "exchange", "balances": [{"asset": "USDT", "amount": 394_974_612.61}]
            },
            "failed": ["index"], "reasons": {}
        })
    );
    h.contract("bybit", BYBIT_BTC).await;
    let asked = ["index BTCUSDT", "insurance USDT", "risk-limit BTCUSDT"];
    assert_eq!(h.mock.sorted(), asked, "the second answer is a copy");
    h.service.shutdown().await.unwrap();
}

/// Moves the clock of the copies. It must not stand still for longer, or every
/// timeout in this process would run out while a request is under way.
async fn later(by: Duration) {
    tokio::time::pause();
    tokio::time::advance(by).await;
    tokio::time::resume();
}

#[tokio::test]
async fn what_could_be_read_before_is_kept_and_stale() {
    let h = Harness::start().await;
    let first = h.contract("bybit", BYBIT_BTC).await;
    assert_eq!(
        (&first["stale"], &first["failed"]),
        (&json!(false), &json!(["index"]))
    );

    // The index is still down, and now the tiers are.
    h.mock.fail(Some("risk-limit"));
    let mut kept = first.clone();
    for _ in 0..100 {
        later(Duration::from_secs(61)).await;
        kept = h.contract("bybit", BYBIT_BTC).await;
        let asked = h.mock.sorted();
        let again = asked.iter().filter(|asked| asked.starts_with("risk"));
        if again.count() > 1 && kept["stale"] == true {
            break;
        }
    }
    assert_eq!(kept["tiers"], first["tiers"]);
    assert_eq!(
        (&kept["tierUnit"], &kept["tierBy"]),
        (&json!("quote"), &json!("value"))
    );
    assert_eq!(
        (&kept["stale"], &kept["failed"]),
        (&json!(true), &json!(["index"]))
    );

    h.mock.fail(None);
    let mut mended = kept;
    for _ in 0..100 {
        if mended["stale"] == false {
            break;
        }
        later(Duration::from_secs(61)).await;
        mended = h.contract("bybit", BYBIT_BTC).await;
    }
    assert_eq!(mended["stale"], false);
    h.service.shutdown().await.unwrap();
}

#[tokio::test]
async fn an_old_list_of_all_markets_makes_the_answer_stale() {
    let h = Harness::start().await;
    h.contract("binance", BINANCE_BTC).await;
    h.mock.fail(Some("fundingInfo"));
    later(Duration::from_secs(601)).await;
    // Of a market nobody asked about before.
    let wif = h.contract("binance", BINANCE_WIF).await;
    assert_eq!(wif["fundingIntervalMs"], 14_400_000);
    assert_eq!((&wif["stale"], &wif["failed"]), (&json!(true), &json!([])));
    h.service.shutdown().await.unwrap();
}

/// <https://www.kucoin.com/support/48142946141508>: 1 BTC bought at 30,000
/// with 50x is liquidated at 29,535.9.
#[tokio::test]
async fn kucoins_own_example_follows_from_its_answer() {
    let h = Harness::start().await;
    let body = h.contract("kucoin", KUCOIN_BTC).await;
    assert_eq!(
        (&body["tierBy"], &body["tierUnit"]),
        (&json!("entry"), &json!("quote"))
    );
    assert_eq!(
        (&body["contractSize"], &body["contractUnit"]),
        (&json!(0.001), &json!("base"))
    );
    let (entry, size, leverage) = (30_000.0, 1.0, 50.0);
    let value = entry * size;
    let tiers = body["tiers"].as_array().unwrap();
    let tier = tiers
        .iter()
        .find(|tier| value < tier["to"].as_f64().unwrap());
    let maintenance = tier.unwrap()["maintenanceRate"].as_f64().unwrap();
    let fee = body["liquidationFeeRate"].as_f64().unwrap();
    let price = (value - value / leverage) / (size * (1.0 - maintenance - fee));
    assert_eq!(format!("{price:.1}"), "29535.9");
    h.service.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_dated_future_pays_no_funding_and_ends() {
    let h = Harness::start().await;
    let body = h.contract("bybit", BYBIT_DATED).await;
    assert_eq!(body["fundingIntervalMs"], Value::Null);
    assert_eq!(body["fundingCap"], Value::Null);
    assert_eq!(body["delistsAt"], 1_813_910_400_000_i64);
    // It has the index of its perpetual, and tiers of its own.
    let asked = h.mock.sorted();
    assert!(asked.contains(&"index BTCUSDT".to_string()), "{asked:?}");
    assert!(asked.contains(&"risk-limit BTCUSDT-25JUN27".to_string()));
    h.service.shutdown().await.unwrap();
}

#[tokio::test]
async fn binance_has_everything_but_tiers() {
    let h = Harness::start().await;
    let btc = h.contract("binance", BINANCE_BTC).await;
    assert_eq!(btc["tiers"], Value::Null);
    assert!(btc["reasons"]["tiers"].is_string());
    assert_eq!(btc["failed"], json!([]));
    // Not in the list of changed markets: as all began, and no cap is known.
    assert_eq!(btc["fundingIntervalMs"], 28_800_000);
    assert_eq!(btc["fundingCap"], Value::Null);
    assert_eq!(btc["delistsAt"], Value::Null, "a placeholder");
    assert_eq!(
        btc["index"],
        json!([
            {"exchange": "binance", "symbol": "BTCUSDT", "weight": 0.43478261},
            {"exchange": "okex", "symbol": "BTC-USDT", "weight": 0.13043478}
        ])
    );
    let wif = h.contract("binance", BINANCE_WIF).await;
    assert_eq!(wif["fundingIntervalMs"], 14_400_000);
    // Binance has no index of it to show, which is no failure.
    assert_eq!((&wif["index"], &wif["failed"]), (&Value::Null, &json!([])));
    assert_eq!(wif["fundingCap"], 0.02);
    assert_eq!(wif["delistsAt"], 1_800_000_000_000_i64);
    assert_eq!(
        h.mock.sorted(),
        ["fundingInfo "],
        "one list for all markets"
    );
    h.service.shutdown().await.unwrap();
}

#[tokio::test]
async fn wrong_questions_are_refused() {
    let h = Harness::start().await;
    let gone = r#"["bybit","perp","linear",null,"GONEUSDT"]"#;
    for (query, status, code) in [
        (vec![("exchange", "bybit")], 400, "VALIDATION_ERROR"),
        (
            vec![("exchange", "bybit"), ("marketId", BYBIT_BTC), ("x", "1")],
            400,
            "VALIDATION_ERROR",
        ),
        (
            vec![("exchange", "nope"), ("marketId", BYBIT_BTC)],
            422,
            "INVALID_EXCHANGE",
        ),
        (
            vec![("exchange", "nado"), ("marketId", BYBIT_BTC)],
            503,
            "SOURCE_OFF",
        ),
        (
            vec![("exchange", "bybit"), ("marketId", gone)],
            404,
            "BAD_SYMBOL",
        ),
        // Of another exchange, and another name of a market it has.
        (
            vec![("exchange", "bybit"), ("marketId", BINANCE_BTC)],
            404,
            "BAD_SYMBOL",
        ),
        (
            vec![("exchange", "bybit"), ("marketId", "BTCUSDT")],
            404,
            "BAD_SYMBOL",
        ),
    ] {
        let (answered, body) = h.ask(&query).await;
        assert_eq!(
            (answered, &body["code"]),
            (status, &json!(code)),
            "{query:?}"
        );
        assert!(body["message"].is_string());
    }
    assert!(h.mock.sorted().is_empty());
    h.service.shutdown().await.unwrap();
}
