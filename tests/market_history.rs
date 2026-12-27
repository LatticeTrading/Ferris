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
        variational::VariationalExchange,
    },
    market_history::{self, MarketHistory, Ratios, Settlements},
    models::UnifiedMarketType,
    recorder::{
        Amount, Field, Fill, Identity, Recorder, RecorderConfig, Round, RoundRow, Sides, Unit, DAY,
        HOUR, MINUTE,
    },
};
use serde_json::{json, Value};

const BYBIT_BTC: &str = r#"["bybit","perp","linear",null,"BTCUSDT"]"#;
/// 2020-03-15, the day Bybit lists BTCUSDT since.
const LISTED: i64 = 1_584_230_400_000;
const BYBIT_DATED: &str = r#"["bybit","future","linear",null,"BTCUSDT-25JUN27"]"#;
const HYPERLIQUID_BTC: &str = r#"["hyperliquid","perp",null,"","BTC"]"#;
/// An hour of 2021-01-10 without a price of the index.
const HOLE: i64 = 1_610_280_000_000;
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

/// `NEW` is ten days old.
fn listed(symbol: &str) -> i64 {
    match symbol {
        "NEWUSDT" => now().div_euclid(DAY) * DAY - 10 * DAY,
        _ => LISTED,
    }
}

async fn bybit_funding(State(mock): State<Mock>, Query(query): Asked) -> Response {
    if let Some(refused) = mock.note("funding", &query) {
        return refused;
    }
    const EVERY: i64 = 8 * HOUR;
    let first = match query["symbol"].as_str() {
        "NEWUSDT" => listed("NEWUSDT") + EVERY,
        _ => LISTED + 5 * DAY,
    };
    let (start, end) = (time(&query, "startTime"), time(&query, "endTime"));
    let newest = end.div_euclid(EVERY) * EVERY;
    let rows: Vec<_> = (0..time(&query, "limit"))
        .map(|back| newest - back * EVERY)
        .filter(|at| *at >= start.max(first))
        .map(|at| json!({"fundingRate": "-0.0001", "fundingRateTimestamp": at.to_string()}))
        .collect();
    Json(json!({"retCode": 0, "retMsg": "OK", "result": {"list": rows}})).into_response()
}

/// The mark is a thousandth over the index. The index lacks one hour.
async fn bybit_candles(mock: Mock, query: HashMap<String, String>, close: &str) -> Response {
    if let Some(refused) = mock.note(close, &query) {
        return refused;
    }
    assert_eq!(query["interval"], "60");
    let (start, end) = (time(&query, "start"), time(&query, "end"));
    let newest = end.div_euclid(HOUR) * HOUR;
    let rows: Vec<_> = (0..time(&query, "limit"))
        .map(|back| newest - back * HOUR)
        .filter(|at| *at >= start && !(close == "1000" && *at == HOLE))
        .map(|at| json!([at.to_string(), "1", "1", "1", close]))
        .collect();
    Json(json!({"retCode": 0, "retMsg": "OK", "result": {"list": rows}})).into_response()
}

async fn bybit_mark(State(mock): State<Mock>, Query(query): Asked) -> Response {
    bybit_candles(mock, query, "1001").await
}

async fn bybit_index(State(mock): State<Mock>, Query(query): Asked) -> Response {
    assert_eq!(query["symbol"], "BTCUSDT");
    bybit_candles(mock, query, "1000").await
}

async fn bybit_markets(Query(query): Asked) -> Json<Value> {
    let is_linear = query["category"] == "linear" && !query.contains_key("status");
    let market = |symbol: &str, kind: &str, delivery: &str| {
        json!({
            "symbol": symbol, "contractType": kind, "status": "Trading",
            "baseCoin": symbol[..3], "quoteCoin": "USDT", "settleCoin": "USDT",
            "launchTime": listed(symbol).to_string(), "deliveryTime": delivery, "deliveryFeeRate": "",
            "priceScale": "2", "fundingInterval": 480,
            "leverageFilter": {"minLeverage": "1", "maxLeverage": "100", "leverageStep": "0.01"},
            "priceFilter": {"minPrice": "0.1", "maxPrice": "1999999", "tickSize": "0.1"},
            "lotSizeFilter": {"maxOrderQty": "1190", "minOrderQty": "0.001", "qtyStep": "0.001"}
        })
    };
    let list = match is_linear {
        true => vec![
            market("BTCUSDT", "LinearPerpetual", "0"),
            market("NEWUSDT", "LinearPerpetual", "0"),
            market("BTCUSDT-25JUN27", "LinearFutures", "1813910400000"),
        ],
        false => Vec::new(),
    };
    Json(json!({
        "retCode": 0, "retMsg": "OK",
        "result": {"category": query["category"], "list": list, "nextPageCursor": ""}
    }))
}

async fn binance_markets() -> Json<Value> {
    Json(json!({"symbols": [{
        "symbol": "BTCUSDT", "pair": "BTCUSDT",
        "contractType": "PERPETUAL", "status": "TRADING",
        "baseAsset": "BTC", "quoteAsset": "USDT", "marginAsset": "USDT",
        "onboardDate": 1_567_965_300_000_i64, "pricePrecision": 2, "quantityPrecision": 3,
        "filters": [
            {"filterType": "PRICE_FILTER", "minPrice": "0.1", "maxPrice": "1000000", "tickSize": "0.1"},
            {"filterType": "LOT_SIZE", "minQty": "0.001", "maxQty": "10000", "stepSize": "0.001"}
        ]
    }]}))
}

/// COIN-M: a catalog of its own, and rates like those of USD-M.
async fn binance_inverse_markets() -> Json<Value> {
    Json(json!({"symbols": [{
        "symbol": "BTCUSD_PERP", "pair": "BTCUSD",
        "contractType": "PERPETUAL", "contractStatus": "TRADING", "contractSize": 100,
        "baseAsset": "BTC", "quoteAsset": "USD", "marginAsset": "BTC",
        "onboardDate": 1_597_042_800_000_i64, "pricePrecision": 1, "quantityPrecision": 0,
        "filters": [
            {"filterType": "PRICE_FILTER", "minPrice": "0.1", "maxPrice": "1000000", "tickSize": "0.1"},
            {"filterType": "LOT_SIZE", "minQty": "1", "maxQty": "10000", "stepSize": "1"}
        ]
    }]}))
}

async fn binance_inverse_funding(Query(query): Asked) -> Json<Value> {
    assert_eq!(query["symbol"], "BTCUSD_PERP");
    let end = time(&query, "endTime").div_euclid(8 * HOUR) * 8 * HOUR;
    let row = |at| json!({"symbol": "BTCUSD_PERP", "fundingTime": at, "fundingRate": "0.0001"});
    Json(json!([row(end - 8 * HOUR), row(end)]))
}

async fn binance_open_interest(State(mock): State<Mock>, Query(query): Asked) -> Response {
    if let Some(refused) = mock.note("openInterestHist", &query) {
        return refused;
    }
    assert_eq!(query["period"], "1d");
    let (start, end) = (time(&query, "startTime"), time(&query, "endTime"));
    assert!(start > now() - 30 * DAY, "Binance refuses this");
    let first = (start + DAY - 1).div_euclid(DAY) * DAY;
    let rows: Vec<_> = (first..=end)
        .step_by(DAY as usize)
        .map(|at| {
            json!({
                "symbol": "BTCUSDT", "sumOpenInterest": "500.5",
                "sumOpenInterestValue": "1000", "timestamp": at
            })
        })
        .collect();
    Json(json!(rows)).into_response()
}

/// How many are long depends on the day a snapshot was taken on.
fn long_share(at: i64) -> f64 {
    0.5 + (at.div_euclid(DAY) % 100) as f64 / 1_000.0
}

async fn binance_ratio(mock: Mock, query: HashMap<String, String>, figure: &str) -> Response {
    if let Some(refused) = mock.note(figure, &query) {
        return refused;
    }
    let step = match query["period"].as_str() {
        "5m" => 5 * MINUTE,
        "1d" => DAY,
        other => panic!("period {other}"),
    };
    let (start, end) = (time(&query, "startTime"), time(&query, "endTime"));
    assert!(start > now() - 30 * DAY, "Binance refuses this");
    assert!(end <= now(), "asked for the future");
    let first = (start + step - 1).div_euclid(step) * step;
    let rows: Vec<_> = (first..=end)
        .step_by(step as usize)
        .take(time(&query, "limit") as usize)
        .map(|at| {
            json!({
                "symbol": query["symbol"], "timestamp": at, "longShortRatio": "1",
                "longAccount": format!("{:.4}", long_share(at)),
                "shortAccount": format!("{:.4}", 1.0 - long_share(at)),
            })
        })
        .collect();
    Json(json!(rows)).into_response()
}

async fn binance_accounts(State(mock): State<Mock>, Query(query): Asked) -> Response {
    binance_ratio(mock, query, "accounts").await
}

async fn binance_top_accounts(State(mock): State<Mock>, Query(query): Asked) -> Response {
    binance_ratio(mock, query, "topAccounts").await
}

async fn binance_top_positions(State(mock): State<Mock>, Query(query): Asked) -> Response {
    binance_ratio(mock, query, "topPositions").await
}

async fn bybit_ratio(State(mock): State<Mock>, Query(query): Asked) -> Response {
    if let Some(refused) = mock.note("account-ratio", &query) {
        return refused;
    }
    if query["symbol"] != "BTCUSDT" {
        let body =
            json!({"retCode": 10001, "retMsg": "params error: symbol not support", "result": {}});
        return Json(body).into_response();
    }
    assert_eq!(query["period"], "1d");
    let (start, end) = (time(&query, "startTime"), time(&query, "endTime"));
    let newest = end.div_euclid(DAY) * DAY;
    let rows: Vec<_> = (0..time(&query, "limit"))
        .map(|back| newest - back * DAY)
        .filter(|at| *at >= start.max(FIRST_OPEN_INTEREST + DAY))
        .map(|at| {
            json!({
                "symbol": "BTCUSDT", "timestamp": at.to_string(),
                "buyRatio": format!("{:.4}", long_share(at)),
                "sellRatio": format!("{:.4}", 1.0 - long_share(at)),
            })
        })
        .collect();
    Json(json!({"retCode": 0, "retMsg": "OK", "result": {"list": rows}})).into_response()
}

/// Settles every four hours.
async fn variational(State(mock): State<Mock>) -> Response {
    let refused = mock.note("variational", &HashMap::new());
    refused.unwrap_or_else(|| {
        Json(json!({"listings": [variational_swap(), {
            "ticker": "BTC-PERP", "contract_type": "perpetual", "name": "Bitcoin",
            "mark_price": "49315.56", "volume_24h": "1", "quotes": null,
            "open_interest": {"long_open_interest": "1", "short_open_interest": "2"},
            "funding": {
                "interval_seconds": 14_400, "next_timestamp": now() / 1_000 + 3_600,
                "last": {"annualized_rate": "0.1095", "interval_rate": "0.00005"}
            }
        }]}))
        .into_response()
    })
}

/// Pays at 17:00 New York time, and says so with an interval of a day.
fn variational_swap() -> Value {
    json!({
        "ticker": "US500-SWAP", "contract_type": "swap", "name": "S&P 500",
        "mark_price": "7000", "volume_24h": "1", "quotes": null,
        "open_interest": {"long_open_interest": "1", "short_open_interest": "2"},
        "funding": {
            "interval_seconds": 86_400, "next_timestamp": now() / 1_000 + 3_600,
            "last": {"annualized_long_rate": "0.0365"}
        }
    })
}

struct Harness {
    mock: Mock,
    base: String,
    service: CcxtService,
    history: MarketHistory,
}

impl Harness {
    async fn start() -> Self {
        Self::start_with(RecorderConfig::default(), |_| false).await
    }

    async fn start_with(recorder: RecorderConfig, is_off: fn(&str) -> bool) -> Self {
        Self::start_on(Recorder::start(recorder).await, is_off).await
    }

    async fn start_on(recorder: Recorder, is_off: fn(&str) -> bool) -> Self {
        let mock = Mock::default();
        let upstream = Router::new()
            .route("/v5/market/instruments-info", get(bybit_markets))
            .route("/v5/market/open-interest", get(bybit_open_interest))
            .route("/v5/market/funding/history", get(bybit_funding))
            .route("/v5/market/mark-price-kline", get(bybit_mark))
            .route("/v5/market/index-price-kline", get(bybit_index))
            .route("/variational", get(variational))
            .route("/fapi/v1/exchangeInfo", get(binance_markets))
            .route("/dapi/v1/exchangeInfo", get(binance_inverse_markets))
            .route("/dapi/v1/fundingRate", get(binance_inverse_funding))
            .route("/futures/data/openInterestHist", get(binance_open_interest))
            .route(
                "/futures/data/globalLongShortAccountRatio",
                get(binance_accounts),
            )
            .route(
                "/futures/data/topLongShortAccountRatio",
                get(binance_top_accounts),
            )
            .route(
                "/futures/data/topLongShortPositionRatio",
                get(binance_top_positions),
            )
            .route("/v5/market/account-ratio", get(bybit_ratio))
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
        let adapter = VariationalExchange::with_base_url(format!("{url}/variational"));
        registry.register(Arc::new(adapter.unwrap()));
        let registry = Arc::new(registry);
        let history =
            MarketHistory::new(&config, service.clone(), registry, recorder, is_off).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = market_history::router(history.clone());
        tokio::spawn(async move { axum::serve(listener, app).await });
        Self {
            mock,
            base,
            service,
            history,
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

    async fn get(&self, path: &str) -> (StatusCode, Value) {
        let response = reqwest::get(format!("{}{path}", self.base)).await.unwrap();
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

    let one = [("interval", "1d"), ("limit", "1")];
    let one = h.history(BYBIT_BTC, "openInterest", &one).await;
    assert_eq!(
        (&one["points"], &one["older"]),
        (&json!([newest]), &newest[0])
    );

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

#[tokio::test]
async fn funding_answers_settlements_with_their_interval() {
    let h = Harness::start().await;
    let first = h.history(BYBIT_BTC, "funding", &[("limit", "100")]).await;
    assert_eq!(first["interval"], Value::Null);
    let points = first["points"].as_array().unwrap();
    assert_eq!(points.len(), 100);
    // A rate of -0.0001 is -0.01% of the position, three times a day.
    for point in points {
        assert_eq!(
            point.as_array().unwrap()[1..],
            [json!(-0.01), json!(28_800_000), json!(-10.95)]
        );
    }
    let mut all = times(&first);
    let mut older = first["older"].as_i64();
    let mut last = first;
    while let Some(until) = older {
        let until = until.to_string();
        let more = [("limit", "1500"), ("until", until.as_str())];
        last = h.history(BYBIT_BTC, "funding", &more).await;
        let mut times = times(&last);
        times.append(&mut all);
        all = times;
        older = last["older"].as_i64();
    }
    assert!(all.windows(2).all(|pair| pair[1] - pair[0] == 8 * HOUR));
    assert_eq!(all[0], LISTED + 5 * DAY);
    assert_eq!(last["availableFrom"], all[0]);
    // Of the first one ever nobody knows how long it was for.
    assert_eq!(last["points"][0], json!([all[0], -0.01, null, null]));
    h.stop().await;
}

#[tokio::test]
async fn premium_divides_closes_of_the_same_hour() {
    let h = Harness::start().await;
    let until = (HOLE + 2 * HOUR).to_string();
    for market in [BYBIT_BTC, BYBIT_DATED] {
        let more = [
            ("interval", "1h"),
            ("limit", "4"),
            ("until", until.as_str()),
        ];
        let body = h.history(market, "premium", &more).await;
        assert_eq!(body["method"], "mark");
        // The hour without an index is left out, never zero.
        let expected = json!([
            [HOLE - 2 * HOUR, 0.1],
            [HOLE - HOUR, 0.1],
            [HOLE + HOUR, 0.1]
        ]);
        assert_eq!(body["points"], expected);
        assert_eq!(body["older"], HOLE - 2 * HOUR);
    }
    h.stop().await;
}

#[tokio::test]
async fn a_metric_that_will_never_be_there_is_refused_in_a_sentence() {
    let h = Harness::start_with(RecorderConfig::default(), |exchange| exchange == "nado").await;
    let spot = r#"["bybit","spot","spot",null,"BTCUSDT"]"#;
    let nado = r#"["nado","perp",null,null,"2"]"#;
    let cases = [
        (
            HYPERLIQUID_BTC,
            "longShortAccounts",
            "Hyperliquid publishes no long/short ratio",
        ),
        (
            BYBIT_BTC,
            "longShortTopAccounts",
            "Bybit publishes the ratio of all accounts only",
        ),
        (
            BYBIT_BTC,
            "marginPositions",
            "Bybit publishes no margin positions",
        ),
        (
            spot,
            "openInterest",
            "Spot markets have no open interest history here",
        ),
        (BYBIT_DATED, "funding", "Dated futures have no funding here"),
        (nado, "openInterest", "Nado is switched off on this server"),
    ];
    for (market, metric, sentence) in cases {
        let exchange: Vec<Value> = serde_json::from_str(market).unwrap();
        let mut query = vec![
            ("exchange", exchange[0].as_str().unwrap()),
            ("marketId", market),
            ("metric", metric),
        ];
        if metric != "funding" {
            query.push(("interval", "1h"));
        }
        let (status, body) = h.ask(&query).await;
        assert_eq!(status, 501, "{metric}: {body}");
        assert_eq!(
            body,
            json!({"code": "UNSUPPORTED_FEATURE", "message": sentence})
        );
    }
    assert_eq!(h.mock.count(), 0);
    h.stop().await;
}

#[tokio::test]
async fn bad_requests_are_told_apart() {
    let h = Harness::start().await;
    let good = [
        ("exchange", "bybit"),
        ("marketId", BYBIT_BTC),
        ("metric", "openInterest"),
        ("interval", "1h"),
    ];
    let with = |name: &'static str, value: &'static str| {
        let others = good.iter().filter(move |(other, _)| *other != name);
        others.copied().chain([(name, value)]).collect::<Vec<_>>()
    };
    let unlisted = r#"["bybit","perp","linear",null,"NOPEUSDT"]"#;
    let cases = [
        (with("limit", "0"), 400, "VALIDATION_ERROR"),
        (with("limit", "1501"), 400, "VALIDATION_ERROR"),
        (with("interval", "2h"), 400, "VALIDATION_ERROR"),
        (with("metric", "funding"), 400, "VALIDATION_ERROR"),
        (with("metric", "nonsense"), 400, "VALIDATION_ERROR"),
        (with("since", "1"), 400, "VALIDATION_ERROR"),
        (good[..3].to_vec(), 400, "VALIDATION_ERROR"),
        (with("exchange", "mtgox"), 422, "INVALID_EXCHANGE"),
        (with("exchange", "binance"), 400, "BAD_SYMBOL"),
        (with("marketId", "BTCUSDT"), 400, "BAD_SYMBOL"),
        (with("marketId", unlisted), 400, "BAD_SYMBOL"),
        // Nobody but the recorder has it, and that is off.
        (
            vec![
                ("exchange", "lighterxyz"),
                ("marketId", r#"["lighterxyz","perp",null,null,"1"]"#),
                ("metric", "openInterest"),
                ("interval", "1h"),
            ],
            503,
            "RECORDER_OFF",
        ),
    ];
    for (query, status, code) in cases {
        let (answered, body) = h.ask(&query).await;
        assert_eq!(
            (answered.as_u16(), &body["code"]),
            (status, &json!(code)),
            "{query:?}: {body}"
        );
    }
    assert_eq!(h.mock.count(), 0);
    h.stop().await;
}

#[tokio::test]
async fn a_refusal_is_passed_on_and_not_repeated() {
    let h = Harness::start().await;
    let refusal = json!({"retCode": 10006, "retMsg": "Too many visits!", "result": {}});
    *h.mock.refusal.lock().unwrap() = Some((StatusCode::OK, refusal));
    let query = [
        ("exchange", "bybit"),
        ("marketId", BYBIT_BTC),
        ("metric", "openInterest"),
        ("interval", "1d"),
        ("limit", "2"),
    ];
    for _ in 0..3 {
        let (status, body) = h.ask(&query).await;
        assert_eq!(
            (status.as_u16(), &body["code"]),
            (503, &json!("UPSTREAM_RATE_LIMITED"))
        );
    }
    assert!(h.mock.count() <= 2, "one for each page, once");
    h.stop().await;
}

#[tokio::test]
async fn an_older_page_that_fails_is_left_for_the_next_request() {
    let h = Harness::start().await;
    let day = [("interval", "1h"), ("limit", "100")];
    let newest = h.history(BYBIT_BTC, "openInterest", &day).await;
    let broken = (StatusCode::INTERNAL_SERVER_ERROR, json!({}));
    *h.mock.refusal.lock().unwrap() = Some(broken);
    let more = [("interval", "1h"), ("limit", "1500")];
    let body = h.history(BYBIT_BTC, "openInterest", &more).await;
    // What is in the cache is served, and the rest is still to be had.
    let kept = times(&body);
    assert!(kept.len() < 500 && kept.ends_with(&times(&newest)));
    assert_eq!(body["older"], kept[0]);
    h.stop().await;
}

#[tokio::test]
async fn a_user_gets_a_fifth_of_the_limit() {
    let h = Harness::start().await;
    // 120 requests in 5 seconds, each for pages of its own.
    let asks = (0..70).map(|back| {
        let until = (now() - back * 900 * 300_000).to_string();
        let h = &h;
        async move {
            let query = [
                ("exchange", "bybit"),
                ("marketId", BYBIT_BTC),
                ("metric", "openInterest"),
                ("interval", "5m"),
                ("limit", "700"),
                ("until", until.as_str()),
            ];
            h.ask(&query).await.0.as_u16()
        }
    });
    let answers = futures_util::future::join_all(asks).await;
    assert_eq!(h.mock.count(), 120);
    assert!(answers.contains(&200) && answers.contains(&503));
    h.stop().await;
}

struct Folder(std::path::PathBuf);

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A recorder that has just seen its first round: these markets, each with an
/// open interest of 777.
async fn recording(name: &str, exchange: &str, market_ids: &[&str]) -> (Recorder, Folder) {
    let name = format!("ferris-market-history-{}-{name}", std::process::id());
    let folder = Folder(std::env::temp_dir().join(name));
    let _ = std::fs::remove_dir_all(&folder.0);
    let config = RecorderConfig {
        path: Some(folder.0.clone()),
        ..RecorderConfig::default()
    };
    let recorder = Recorder::start(config).await;
    let slot = now() / MINUTE * MINUTE;
    let round = Round {
        slot,
        exchange: exchange.into(),
        rows: market_ids
            .iter()
            .map(|market_id| RoundRow {
                identity: Identity {
                    market_id: market_id.to_string(),
                    exchange: exchange.into(),
                    native_id: market_id.rsplit('"').nth(1).unwrap().into(),
                    symbol: "BTC/USDT".into(),
                    market_type: UnifiedMarketType::Perp,
                    base: "BTC".into(),
                    quote: "USDT".into(),
                    settle: Some("USDT".into()),
                    asset_class: None,
                },
                oi_sides: Sides::One,
                open_interest: Some(Amount {
                    coins: Some(777.0),
                    dollars: None,
                    received_at: slot,
                }),
                mark: None,
                index: None,
                funding: None,
                volume: None,
            })
            .collect(),
    };
    recorder.record(round).await.unwrap();
    (recorder, folder)
}

/// The exchange's own value wins in its buckets. The recorder has the running
/// one, and what is older than the exchange keeps.
#[tokio::test]
async fn the_recorder_fills_only_what_the_exchange_lacks() {
    const BINANCE_BTC: &str = r#"["binance","perp",null,null,"BTCUSDT"]"#;
    let (recorder, _folder) = recording("join", "binance", &[BINANCE_BTC]).await;
    let today = now().div_euclid(DAY) * DAY;
    let (long_ago, lately) = (today - 40 * DAY, today - 5 * DAY);
    let fill = Fill {
        market_id: BINANCE_BTC.into(),
        field: Field::OpenInterest,
        unit: Some(Unit::Coins),
        points: vec![(long_ago, 400.0), (lately, 999.0)],
    };
    recorder.fill(fill).await.unwrap();
    let noted = recorder.note_backfill(BINANCE_BTC, Field::OpenInterest, long_ago, true);
    noted.await.unwrap();

    let h = Harness::start_on(recorder.clone(), |_| false).await;
    let more = [("interval", "1d"), ("limit", "60")];
    let body = h.history(BINANCE_BTC, "openInterest", &more).await;
    let points = body["points"].as_array().unwrap();
    // How the day before ended.
    assert_eq!(points[0], json!([long_ago - DAY, 400, null]));
    assert_eq!(*points.last().unwrap(), json!([today, 777, null]));
    let own = &points[1..points.len() - 1];
    assert!(own
        .iter()
        .all(|point| point[1] == 500.5 && point[2] == 1000));
    let times = times(&body);
    assert!(times[1..].windows(2).all(|pair| pair[1] - pair[0] == DAY));
    assert!(times.contains(&lately));
    assert_eq!(
        body["segments"],
        json!([
            {"from": long_ago - DAY, "until": long_ago, "by": "recorder"},
            {"from": times[1], "until": today, "by": "venue"},
            {"from": today, "until": today + DAY, "by": "recorder"}
        ])
    );
    assert_eq!(
        (&body["availableFrom"], &body["older"]),
        (&json!(long_ago - 5 * MINUTE), &Value::Null)
    );
    h.stop().await;
    recorder.stop().await;
}

const VARIATIONAL_BTC: &str = r#"["variational","perp",null,null,"BTC-PERP"]"#;
const VARIATIONAL_SWAP: &str = r#"["variational","perp",null,null,"US500-SWAP"]"#;

async fn write(recorder: &Recorder, sql: String) {
    let store = recorder.store(true).unwrap();
    let written = store.write(move |db| db.execute_batch(&sql));
    written.await.unwrap();
}

/// Its interval was eight hours and is four now: the past keeps its own.
#[tokio::test]
async fn sampled_settlements_keep_the_interval_of_their_time() {
    let ids = [VARIATIONAL_BTC, VARIATIONAL_SWAP];
    let (recorder, _folder) = recording("sampled", "variational", &ids).await;
    let h = Harness::start_on(recorder.clone(), |exchange| exchange != "bybit").await;
    // Its tables.
    Settlements::start(&h.history).await.stop().await;
    let eight = now().div_euclid(DAY) * DAY - 8 * HOUR;
    let rows = [(eight, 0.02, 8 * HOUR), (eight + 4 * HOUR, 0.01, 4 * HOUR)];
    for (time, rate, interval) in rows {
        let row = format!("INSERT INTO funding_settled VALUES (1, {time}, {rate}, {interval}, 1)");
        write(&recorder, row).await;
    }
    h.stop().await;

    let h = Harness::start_on(recorder.clone(), |_| false).await;
    let body = h.history(VARIATIONAL_BTC, "funding", &[]).await;
    let points = [
        json!([eight, 0.02, 8 * HOUR, 21.9]),
        json!([eight + 4 * HOUR, 0.01, 4 * HOUR, 21.9]),
    ];
    assert_eq!(body["points"], json!(points));
    assert_eq!(body["segments"][0]["by"], "recorder");
    assert_eq!(
        (&body["older"], &body["availableFrom"], &body["stale"]),
        (&Value::Null, &json!(eight), &json!(true)),
        "nobody samples here"
    );
    assert!(body["note"]
        .as_str()
        .unwrap()
        .starts_with("Variational publishes no settled rates"));
    let newest = h
        .history(VARIATIONAL_BTC, "funding", &[("limit", "1")])
        .await;
    assert_eq!(newest["points"], json!(points[1..]));
    let older = newest["older"].as_i64().unwrap().to_string();
    let more = [("limit", "1"), ("until", older.as_str())];
    let older = h.history(VARIATIONAL_BTC, "funding", &more).await;
    assert_eq!(
        (&older["points"], &older["older"]),
        (&json!(points[..1]), &Value::Null)
    );

    let (status, body) = h
        .ask(&[
            ("exchange", "variational"),
            ("marketId", VARIATIONAL_SWAP),
            ("metric", "funding"),
        ])
        .await;
    assert_eq!(
        (status.as_u16(), &body["code"]),
        (501, &json!("UNSUPPORTED_FEATURE"))
    );
    assert!(body["message"].as_str().unwrap().contains("17:00 New York"));
    h.stop().await;
    recorder.stop().await;
}

#[tokio::test]
async fn a_coin_margined_market_of_binance_is_found_and_has_no_open_interest_of_its_own() {
    const BTC: &str = r#"["binance","perp",null,null,"BTCUSD_PERP"]"#;
    let h = Harness::start().await;
    let body = h.history(BTC, "funding", &[("limit", "1")]).await;
    assert_eq!(
        body["points"][0].as_array().unwrap()[1..3],
        [json!(0.01), json!(28_800_000)]
    );
    let query = [
        ("exchange", "binance"),
        ("marketId", BTC),
        ("metric", "openInterest"),
        ("interval", "1h"),
    ];
    let (status, body) = h.ask(&query).await;
    assert_eq!(
        (status.as_u16(), &body["code"]),
        (503, &json!("RECORDER_OFF"))
    );
    h.stop().await;
}

#[tokio::test]
async fn bybit_ratios_go_back_to_its_first_day() {
    let h = Harness::start().await;
    // 2020-09-15, exclusive.
    let until = "1600128000000";
    let more = [("interval", "1d"), ("until", until), ("limit", "1000")];
    let body = h.history(BYBIT_BTC, "longShortAccounts", &more).await;
    assert_eq!(body["columns"], json!(["time", "longPercent"]));
    let first = FIRST_OPEN_INTEREST;
    let points = body["points"].as_array().unwrap();
    // The snapshot of the next midnight ends a day.
    let share = (long_share(first + DAY) * 10_000.0).round() / 100.0;
    assert_eq!(points[0][0], first);
    assert_eq!(points[0][1].as_f64(), Some(share));
    assert_eq!(points.len(), 42);
    assert_eq!(
        (&body["availableFrom"], &body["older"]),
        (&json!(first), &Value::Null)
    );
    let query = [
        ("exchange", "bybit"),
        ("marketId", BYBIT_DATED),
        ("metric", "longShortAccounts"),
        ("interval", "1d"),
    ];
    let (status, body) = h.ask(&query).await;
    assert_eq!(status, 501, "{body}");
    assert_eq!(
        body["message"],
        "Bybit publishes no long/short ratio of this market"
    );
    h.stop().await;
}

/// The job takes every series from the oldest that Binance has. The route adds
/// what it kept where Binance no longer answers.
#[tokio::test]
async fn binance_ratios_are_kept_before_binance_drops_them() {
    const BINANCE_BTC: &str = r#"["binance","perp",null,null,"BTCUSDT"]"#;
    let (recorder, _folder) = recording("ratios", "binance", &[BINANCE_BTC]).await;
    let h = Harness::start_on(recorder.clone(), |_| false).await;
    let (idle, past) = tokio::sync::watch::channel(false);
    let ratios = Ratios::start(&h.history, Some(past));
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(h.mock.count(), 0, "it waits for the past");
    idle.send(true).unwrap();
    // Four requests at 40 a minute.
    let four = async {
        while h.mock.count() < 4 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), four)
        .await
        .expect("four requests");
    ratios.stop().await;
    let calls = h.mock.calls.lock().unwrap().clone();
    let figures: Vec<_> = calls.iter().map(|(figure, _)| figure.as_str()).collect();
    assert_eq!(
        figures,
        ["accounts", "topAccounts", "topPositions", "accounts"],
        "side by side"
    );
    let start = |call: usize| time(&calls[call].1, "startTime");
    assert!((now() - 30 * DAY..now() - 29 * DAY).contains(&start(0)));
    assert_eq!(start(3) - time(&calls[0].1, "endTime"), 5 * MINUTE);

    // Two days that Binance dropped long ago: each holds 288 times 61.70%.
    let today = now().div_euclid(DAY);
    let store = recorder.store(true).unwrap();
    let market = recorder.market(BINANCE_BTC).unwrap().id;
    store
        .write(move |db| {
            for day in [today - 41, today - 40] {
                let data: Vec<u8> = (0..288).flat_map(|_| 6_170_u16.to_le_bytes()).collect();
                db.execute(
                    "INSERT INTO long_short (market, kind, day, data, written)
                     VALUES (?1, 0, ?2, ?3, ?2)",
                    (market, day, data),
                )?;
            }
            Ok(())
        })
        .await
        .unwrap();
    let more = [("interval", "1d"), ("limit", "60")];
    let body = h.history(BINANCE_BTC, "longShortAccounts", &more).await;
    let points = body["points"].as_array().unwrap();
    assert_eq!(
        points[..2],
        [
            json!([(today - 41) * DAY, 61.7]),
            json!([(today - 40) * DAY, 61.7])
        ]
    );
    // Yesterday ended with the snapshot of last midnight.
    let share = (long_share(today * DAY) * 10_000.0).round() / 100.0;
    let last = points.last().unwrap();
    assert_eq!(last[0], (today - 1) * DAY);
    assert_eq!(last[1].as_f64(), Some(share));
    assert_eq!(body["segments"][0]["by"], "recorder");
    assert_eq!(
        body["segments"].as_array().unwrap().last().unwrap()["by"],
        "venue"
    );
    assert_eq!(
        (&body["availableFrom"], &body["older"]),
        (&json!((today - 41) * DAY), &Value::Null)
    );
    h.stop().await;
    recorder.stop().await;
}

/// Rows of the table, by market.
async fn stored(recorder: &Recorder) -> Vec<(u32, i64)> {
    let store = recorder.store(true).unwrap();
    store
        .read(|db| {
            db.prepare(
                "SELECT market, COUNT(*) FROM funding_settled GROUP BY market ORDER BY market",
            )?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })
        .await
        .unwrap()
}

async fn filled(recorder: &Recorder) -> i64 {
    let store = recorder.store(true).unwrap();
    let count = store.read(|db| {
        db.query_row("SELECT COUNT(*) FROM funding_fill WHERE done", [], |row| {
            row.get(0)
        })
    });
    count.await.unwrap()
}

#[tokio::test]
async fn the_first_fill_brings_90_days_and_both_figures_read_only_the_table() {
    const BYBIT_NEW: &str = r#"["bybit","perp","linear",null,"NEWUSDT"]"#;
    let markets = [BYBIT_BTC, BYBIT_NEW];
    let (recorder, _folder) = recording("settled", "bybit", &markets).await;
    let h = Harness::start_on(recorder.clone(), |exchange| exchange != "bybit").await;
    let job = Settlements::start(&h.history).await;
    for _ in 0..200 {
        if filled(&recorder).await == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let today = now().div_euclid(DAY) * DAY;
    let last = now().div_euclid(8 * HOUR) * 8 * HOUR;
    let calls = h.mock.count();
    // 91 days in pages of 200 settlements, and of the new one a single page.
    assert_eq!(calls, 3);
    assert_eq!(stored(&recorder).await.len(), 2);
    job.stop().await;

    let (status, summary) = h.get("/v1/funding-summary/bybit").await;
    assert_eq!(status, 200, "{summary}");
    assert_eq!(
        (&summary["by"], &summary["complete"], &summary["stale"]),
        (&json!("venue"), &json!(true), &json!(false)),
        "{summary}"
    );
    let row = |id: &str| {
        let rows = summary["rows"].as_array().unwrap();
        rows.iter().find(|row| row[0] == id).unwrap().clone()
    };
    let btc = row(BYBIT_BTC);
    assert_eq!(
        btc.as_array().unwrap()[2..],
        [
            json!(last),
            json!(-0.01),
            json!(8 * HOUR),
            json!(-0.21),
            json!(-0.9),
            json!(-2.7),
            json!(100.0)
        ]
    );
    // Ten days: a week is known, and no more.
    let new = row(BYBIT_NEW);
    assert_eq!(new[1], today - 10 * DAY + 8 * HOUR);
    assert_eq!(
        new.as_array().unwrap()[5..],
        [json!(-0.21), json!(null), json!(null), json!(null)]
    );

    let (status, grid) = h.get("/v1/funding-grid/bybit").await;
    assert_eq!(status, 200, "{grid}");
    let times: Vec<_> = (0..30).map(|day| today - (29 - day) * DAY).collect();
    assert_eq!(grid["times"], json!(times));
    let grids = grid["markets"].as_array().unwrap();
    assert_eq!(grids.len(), 2, "one row a perpetual");
    for market in grids {
        let values = market["annualizedPercent"].as_array().unwrap();
        assert_eq!(values.len(), 30);
        let since = match market["marketId"] == BYBIT_NEW {
            true => 19,
            false => 0,
        };
        assert!(values[..since].iter().all(Value::is_null));
        assert!(values[since + 1..]
            .iter()
            .all(|value| *value == json!(-10.95)));
    }
    let (_, grid) = h.get("/v1/funding-grid/bybit?bucket=8h&count=3").await;
    assert_eq!(
        grid["times"],
        json!([last - 16 * HOUR, last - 8 * HOUR, last])
    );
    assert_eq!(h.mock.count(), calls, "neither asks the exchange");

    // A restart goes on from there: nothing is due.
    let job = Settlements::start(&h.history).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let is_due = now() - last >= 2 * MINUTE;
    assert!(h.mock.count() == calls || !is_due);
    job.stop().await;
    h.stop().await;
    recorder.stop().await;
}

/// How far settlements of Variational were looked for.
async fn looked_until(recorder: &Recorder) -> i64 {
    let store = recorder.store(true).unwrap();
    let until = store.read(|db| {
        let sql = "SELECT until FROM funding_sampled WHERE exchange = 'variational'";
        db.query_row(sql, [], |row| row.get(0))
    });
    until.await.unwrap()
}

#[tokio::test]
async fn an_exchange_that_publishes_none_is_sampled_at_its_settlements() {
    const EVERY: i64 = 4 * HOUR;
    let ids = [VARIATIONAL_BTC, VARIATIONAL_SWAP];
    let (recorder, _folder) = recording("samples", "variational", &ids).await;
    let last = (now() - 5 * MINUTE).div_euclid(EVERY) * EVERY;
    let midnight = (now() - 5 * MINUTE).div_euclid(DAY) * DAY;
    for market_id in ids {
        let fill = Fill {
            market_id: market_id.into(),
            field: Field::Funding,
            unit: None,
            // Percent a year. The second is of an hour when nothing is settled.
            points: vec![
                (last - EVERY - MINUTE, 21.9),
                (last - HOUR - MINUTE, 99.0),
                (last - MINUTE, 43.8),
                (midnight - 2 * MINUTE, 3.65),
            ],
        };
        recorder.fill(fill).await.unwrap();
    }
    let h = Harness::start_on(recorder.clone(), |exchange| exchange != "variational").await;
    // Its tables, since when to look, and what the exchange said until three
    // hours before the last settlement.
    Settlements::start(&h.history).await.stop().await;
    let (since, said) = (last - EVERY - HOUR, last - 3 * HOUR);
    write(
        &recorder,
        format!(
            "DELETE FROM funding_settled; DELETE FROM funding_interval;
             INSERT OR REPLACE INTO funding_sampled VALUES ('variational', {since});
             INSERT INTO funding_interval VALUES (1, {since}, {said}, {EVERY})"
        ),
    )
    .await;

    // It does not say how often they settle: what nobody can tell has to wait.
    let refusal = (StatusCode::SERVICE_UNAVAILABLE, json!({}));
    *h.mock.refusal.lock().unwrap() = Some(refusal);
    let job = Settlements::start(&h.history).await;
    for _ in 0..200 {
        if looked_until(&recorder).await > since {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    job.stop().await;
    assert_eq!(looked_until(&recorder).await, said + HOUR);

    // The adapter waits 30 seconds after a refusal, a new one doesn't.
    h.stop().await;
    let h = Harness::start_on(recorder.clone(), |exchange| exchange != "variational").await;
    let job = Settlements::start(&h.history).await;
    for _ in 0..200 {
        if looked_until(&recorder).await >= last {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    job.stop().await;
    let (_, body) = h.get("/v1/funding-summary/variational").await;
    assert_eq!(
        (&body["by"], &body["since"]),
        (&json!("recorder"), &json!(last - EVERY))
    );
    assert!(body["note"].as_str().unwrap().contains("17:00 New York"));
    let empty: [Value; 8] = Default::default();
    let mut swap = vec![json!(VARIATIONAL_SWAP)];
    swap.extend(empty);
    let btc = json!([
        VARIATIONAL_BTC,
        last - EVERY,
        last,
        0.02,
        EVERY,
        null,
        null,
        null,
        null
    ]);
    assert_eq!(body["rows"], json!([btc, swap]));
    h.stop().await;
    recorder.stop().await;
}

#[tokio::test]
async fn the_figures_say_why_there_are_none() {
    let h = Harness::start_with(RecorderConfig::default(), |exchange| exchange == "nado").await;
    let cases = [
        ("/v1/funding-summary/bybit", 503, "RECORDER_OFF"),
        ("/v1/funding-grid/nado", 503, "SOURCE_OFF"),
        ("/v1/funding-grid/mtgox", 422, "INVALID_EXCHANGE"),
        ("/v1/funding-summary/bybit?days=7", 400, "VALIDATION_ERROR"),
        ("/v1/funding-grid/bybit?bucket=4h", 400, "VALIDATION_ERROR"),
        ("/v1/funding-grid/bybit?count=91", 400, "VALIDATION_ERROR"),
        ("/v1/funding-grid/bybit?count=0", 400, "VALIDATION_ERROR"),
    ];
    for (path, status, code) in cases {
        let (answered, body) = h.get(path).await;
        assert_eq!(
            (answered.as_u16(), &body["code"]),
            (status, &json!(code)),
            "{path}"
        );
    }
    h.stop().await;
}
