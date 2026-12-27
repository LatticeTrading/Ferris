//! Binance statistics tests: stock bulk metrics, selected open interest of
//! options and the swept open interest of USD-M. Fixtures serve the fapi paths.

use axum::{
    extract::State,
    http::{Request, StatusCode},
    response::Response,
    Router,
};
use ferris_market_data_backend::{
    exchanges::{
        ccxt::Venue,
        traits::{MarketDataExchange, MarketStatsSource},
    },
    models::FetchMarketStatsParams,
};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{oneshot, RwLock},
    task::JoinHandle,
};

#[derive(Clone)]
struct BinanceMock {
    exchange_info: Arc<RwLock<super::Reply>>,
    tickers: Arc<RwLock<super::Reply>>,
    premium: Arc<RwLock<super::Reply>>,
    funding: Arc<RwLock<super::Reply>>,
    open_interest: Arc<RwLock<BTreeMap<String, super::Reply>>>,
    counts: Arc<[AtomicUsize; 5]>,
    // Every `symbol` query the singular open-interest endpoint received, in order.
    interest_queries: Arc<RwLock<Vec<String>>>,
}

impl BinanceMock {
    async fn set_exchange_info(&self, status: StatusCode, body: Value) {
        *self.exchange_info.write().await = reply(status, body);
    }

    async fn set_tickers(&self, status: StatusCode, body: Value) {
        *self.tickers.write().await = reply(status, body);
    }

    async fn set_interest(&self, symbol: &str, status: StatusCode, body: Value) {
        self.open_interest
            .write()
            .await
            .insert(symbol.to_string(), reply(status, body));
    }

    fn calls(&self) -> [usize; 5] {
        self.counts
            .each_ref()
            .map(|count| count.load(Ordering::SeqCst))
    }

    async fn interest_symbols(&self) -> Vec<String> {
        self.interest_queries.read().await.clone()
    }
}

fn reply(status: StatusCode, body: Value) -> super::Reply {
    super::Reply {
        status,
        body,
        barrier: None,
    }
}

fn instrument(symbol: &str, base: &str, quote: &str, margin: &str, status: &str) -> Value {
    json!({
        "symbol": symbol,
        "contractType": "PERPETUAL",
        "status": status,
        "baseAsset": base,
        "quoteAsset": quote,
        "marginAsset": margin,
        "pair": format!("{base}{quote}"),
        "contractSize": "1",
        "pricePrecision": "2",
        "quantityPrecision": "3"
    })
}

fn exchange_info() -> Value {
    let mut future = instrument("FUTUSDT", "FUT", "USDT", "USDT", "TRADING");
    future["contractType"] = json!("CURRENT_QUARTER");
    future["deliveryDate"] = json!(4_000_000_000_000u64);
    json!({"symbols":[
        instrument("BTCUSDT", "BTC", "USDT", "USDT", "TRADING"),
        instrument("ETHUSDC", "ETH", "USDC", "USDC", "TRADING"),
        instrument("SOLUSDT", "SOL", "USDT", "USDT", "TRADING"),
        instrument("OLDUSDT", "OLD", "USDT", "USDT", "SETTLING"),
        future
    ]})
}

fn ticker(symbol: &str, last: &str, volume: &str, quote_volume: &str, close: u64) -> Value {
    json!({
        "symbol": symbol,
        "lastPrice": last,
        "volume": volume,
        "quoteVolume": quote_volume,
        "weightedAvgPrice": "30000.00",
        "openTime": 1699990000000u64,
        "closeTime": close
    })
}

fn tickers() -> Value {
    json!([
        // A reversed order proves identity joins rather than positional joins.
        ticker("ETHUSDC", "2000.10", "1500.5", "3000000.25", 1700000000100),
        ticker(
            "BTCUSDT",
            "30001.20",
            "1234.5",
            "37000000.50",
            1700000000123
        ),
        ticker("SOLUSDT", "150.25", "9999.9", "1500000.00", 1700000000125),
        ticker("OLDUSDT", "10", "5", "50", 1700000000124)
    ])
}

fn premium(symbol: &str, rate: &str, mark: &str, index: &str, next: u64) -> Value {
    json!({
        "symbol": symbol,
        "lastFundingRate": rate,
        "markPrice": mark,
        "indexPrice": index,
        "nextFundingTime": next,
        "time": 1700000000123u64
    })
}

fn premium_index() -> Value {
    json!([
        premium("ETHUSDC", "0", "2000.100", "2000.000", 1700028800000u64),
        premium(
            "BTCUSDT",
            "-0.00001250",
            "30000.000",
            "29999.900",
            1700028800000u64
        ),
        premium(
            "SOLUSDT",
            "0.00010000",
            "150.250",
            "150.200",
            1700028800000u64
        ),
        premium("OLDUSDT", "0.0100", "10.00", "10.00", 1700028800000u64)
    ])
}

fn funding_intervals() -> Value {
    json!([
        {"symbol": "BTCUSDT", "fundingIntervalHours": 8},
        {"symbol": "ETHUSDC", "fundingIntervalHours": 4},
        {"symbol": "SOLUSDT", "fundingIntervalHours": 8},
        {"symbol": "OLDUSDT", "fundingIntervalHours": 8}
    ])
}

async fn handler(State(mock): State<BinanceMock>, request: Request<axum::body::Body>) -> Response {
    let path = request.uri().path().to_string();
    let (index, reply) = match path.as_str() {
        "/fapi/v1/exchangeInfo" | "/dapi/v1/exchangeInfo" => {
            (0, mock.exchange_info.read().await.clone())
        }
        "/fapi/v1/ticker/24hr" | "/dapi/v1/ticker/24hr" => {
            assert_no_symbol_filter(&request);
            (1, mock.tickers.read().await.clone())
        }
        "/fapi/v1/premiumIndex" | "/dapi/v1/premiumIndex" => {
            assert_no_symbol_filter(&request);
            (2, mock.premium.read().await.clone())
        }
        "/fapi/v1/fundingInfo" | "/dapi/v1/fundingInfo" => {
            assert_no_symbol_filter(&request);
            (3, mock.funding.read().await.clone())
        }
        "/fapi/v1/openInterest" => {
            let symbol = query(request.uri().query())
                .remove("symbol")
                .expect("singular open interest requires a symbol");
            mock.interest_queries.write().await.push(symbol.clone());
            let reply = mock
                .open_interest
                .read()
                .await
                .get(&symbol)
                .cloned()
                .unwrap_or_else(|| panic!("unexpected open-interest symbol {symbol}"));
            (4, reply)
        }
        "/api/v3/exchangeInfo" => (
            0,
            reply(
                StatusCode::OK,
                json!({"symbols":[{
                    "symbol":"BTCUSDT","baseAsset":"BTC","quoteAsset":"USDT","status":"TRADING",
                    "isSpotTradingAllowed":true,"baseAssetPrecision":8,"quotePrecision":8
                }]}),
            ),
        ),
        "/api/v3/ticker/24hr" => (
            1,
            reply(
                StatusCode::OK,
                json!([ticker("BTCUSDT", "500.00", "12.5", "6250", 1700000000123)]),
            ),
        ),
        "/eapi/v1/exchangeInfo" => (
            0,
            reply(
                StatusCode::OK,
                json!({"optionSymbols":[{
                    "symbol":"BTC-261226-50000-C", "underlying":"BTCUSDT", "quoteAsset":"USDT",
                    "expiryDate":1798272000000u64, "strikePrice":"50000", "side":"CALL",
                    "unit":0.01, "priceScale":2, "quantityScale":2, "minQty":"0.01"
                }]}),
            ),
        ),
        "/eapi/v1/ticker" => (
            1,
            reply(
                StatusCode::OK,
                json!([{
                    "symbol":"BTC-261226-50000-C", "lastPrice":"1450.00", "volume":"15",
                    "amount":"2482.73", "exercisePrice":"90000", "closeTime":1700000000123u64
                }]),
            ),
        ),
        "/eapi/v1/mark" => (
            2,
            reply(
                StatusCode::OK,
                json!([{
                    "symbol":"BTC-261226-50000-C", "markPrice":"1450.5"
                }]),
            ),
        ),
        "/eapi/v1/index" => (
            2,
            reply(
                StatusCode::OK,
                json!({
                    "indexPrice":"60000.0", "time":1700000000123u64
                }),
            ),
        ),
        "/eapi/v1/openInterest" => (
            4,
            reply(
                StatusCode::OK,
                json!([{
                    "symbol":"BTC-261226-50000-C", "sumOpenInterest":"6.3",
                    "sumOpenInterestUsd":"3780", "timestamp":1700000000123u64
                }]),
            ),
        ),
        other => panic!("unexpected Binance route {other}"),
    };
    mock.counts[index].fetch_add(1, Ordering::SeqCst);
    Response::builder()
        .status(reply.status)
        .header("content-type", "application/json")
        .body(axum::body::Body::from(reply.body.to_string()))
        .unwrap()
}

fn query(raw: Option<&str>) -> BTreeMap<String, String> {
    raw.unwrap_or_default()
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (key.to_string(), value.to_string())
        })
        .collect()
}

// Bulk acquisition may carry product selectors, but never a symbol fan-out.
fn assert_no_symbol_filter(request: &Request<axum::body::Body>) {
    let params = query(request.uri().query());
    assert!(
        !params.contains_key("symbol") && !params.contains_key("symbols"),
        "bulk acquisition must not filter symbols: {}",
        request.uri()
    );
}

async fn server() -> (BinanceMock, String, oneshot::Sender<()>, JoinHandle<()>) {
    let mock = BinanceMock {
        exchange_info: Arc::new(RwLock::new(reply(StatusCode::OK, exchange_info()))),
        tickers: Arc::new(RwLock::new(reply(StatusCode::OK, tickers()))),
        premium: Arc::new(RwLock::new(reply(StatusCode::OK, premium_index()))),
        funding: Arc::new(RwLock::new(reply(StatusCode::OK, funding_intervals()))),
        open_interest: Arc::new(RwLock::new(BTreeMap::from([
            (
                "BTCUSDT".to_string(),
                reply(
                    StatusCode::OK,
                    json!({"symbol":"BTCUSDT","openInterest":"12345.678","time":1700000000123u64}),
                ),
            ),
            (
                "ETHUSDC".to_string(),
                reply(
                    StatusCode::OK,
                    json!({"symbol":"ETHUSDC","openInterest":"77.5","time":1700000000124u64}),
                ),
            ),
        ]))),
        counts: Arc::new(Default::default()),
        interest_queries: Arc::new(RwLock::new(Vec::new())),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = Router::new().fallback(handler).with_state(mock.clone());
    let (stop, shutdown) = oneshot::channel();
    let task = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown.await;
            })
            .await
            .unwrap();
    });
    (mock, format!("http://{address}"), stop, task)
}

fn id(symbol: &str) -> String {
    json!(["binance", "perp", null, null, symbol]).to_string()
}

fn request(ids: Option<Vec<String>>, fields: &[&str]) -> Value {
    json!({"exchange":"binance", "params":{}, "marketIds":ids, "fields":fields})
}

fn all_params() -> FetchMarketStatsParams {
    FetchMarketStatsParams {
        params: json!({}),
        open_interest_market_ids: Vec::new(),
        include_bulk: true,
    }
}

fn row<'a>(rows: &'a Value, market_id: &str) -> &'a Value {
    rows.as_array()
        .unwrap()
        .iter()
        .find(|row| row["marketId"] == market_id)
        .unwrap()
}

fn number(value: &Value) -> f64 {
    value.as_f64().expect("numeric metric member")
}

#[tokio::test]
async fn a_tradifi_perpetual_with_a_delivery_date_has_the_statistics_of_a_perpetual() {
    let (mock, upstream, upstream_stop, upstream_task) = server().await;
    let next = 1_700_028_800_000u64;
    {
        let mut info = mock.exchange_info.write().await;
        let mut flex = instrument("FLEXUSDT", "FLEX", "USDT", "USDT", "TRADING");
        flex["contractType"] = json!("TRADIFI_PERPETUAL");
        flex["underlyingType"] = json!("EQUITY");
        flex["deliveryDate"] = json!(4_000_000_000_000u64);
        info.body["symbols"].as_array_mut().unwrap().push(flex);
        let mut tickers = mock.tickers.write().await;
        let row = ticker("FLEXUSDT", "60.5", "10", "605", 1700000000126);
        tickers.body.as_array_mut().unwrap().push(row);
        let mut premium_index = mock.premium.write().await;
        let row = premium("FLEXUSDT", "0.0002", "60.4", "60.3", next);
        premium_index.body.as_array_mut().unwrap().push(row);
    }
    let source = super::ccxt_stats_exchange(Venue::Binance, &upstream, 2_000);
    let snapshot = source.fetch_market_stats(all_params()).await.unwrap();
    let rows = serde_json::to_value(&snapshot.rows).unwrap();
    let flex = row(&rows, &id("FLEXUSDT")).as_object().unwrap();
    assert_eq!(flex["type"], "perp");
    assert_eq!(flex["assetClass"], "stock");
    assert_eq!(flex.get("expiry"), Some(&Value::Null));
    assert_eq!(flex["fields"]["funding"]["value"]["rate"], "0.0002");
    assert_eq!(flex["fields"]["lastPrice"]["value"]["amount"], "60.5");
    let future = json!(["binance", "future", null, null, "FUTUSDT"]).to_string();
    assert_eq!(row(&rows, &future)["expiry"], 4_000_000_000_000u64);
    let _ = upstream_stop.send(());
    upstream_task.await.unwrap();
}

#[tokio::test]
async fn binance_linear_source_identity_volumes_and_variable_intervals() {
    let (mock, upstream, upstream_stop, upstream_task) = server().await;
    let source = super::ccxt_stats_exchange(Venue::Binance, &upstream, 2_000);
    let snapshot = source.fetch_market_stats(all_params()).await.unwrap();
    let rows = serde_json::to_value(&snapshot.rows).unwrap();

    // A quarter future belongs to the linear catalog but is never treated as a
    // perpetual: funding does not apply to it.
    if let Some(future) = rows
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["exchangeMarketId"] == "FUTUSDT")
    {
        assert_eq!(future["type"], "future");
        assert_eq!(future["fields"]["funding"]["state"], "notApplicable");
    }
    // An inactive USD-M contract may be enumerated but is never active.
    if let Some(old) = rows
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["exchangeMarketId"] == "OLDUSDT")
    {
        assert_eq!(old["active"], false);
    }
    let btc = row(&rows, &id("BTCUSDT"));
    assert_eq!(btc["symbol"], "BTC/USDT");
    assert_eq!(btc["exchangeMarketId"], "BTCUSDT");
    assert_eq!(btc["settle"], "USDT");
    assert_eq!(btc["settlementAssetId"], "USDT");
    assert_eq!(btc["category"], Value::Null);
    assert_eq!(btc["active"], true);

    // Prices and funding keep the upstream lexical precision.
    assert_eq!(btc["fields"]["markPrice"]["value"]["amount"], "30000.000");
    assert_eq!(btc["fields"]["markPrice"]["value"]["baseAsset"], "BTC");
    assert_eq!(btc["fields"]["markPrice"]["value"]["quoteAsset"], "USDT");
    assert_eq!(btc["fields"]["indexPrice"]["value"]["amount"], "29999.900");
    assert_eq!(btc["fields"]["lastPrice"]["value"]["amount"], "30001.20");
    let funding = &btc["fields"]["funding"]["value"];
    assert_eq!(funding["rate"], "-0.00001250");
    assert_eq!(funding["rateUnit"], "decimalFraction");
    assert_eq!(funding["rateIntervalMs"], 28_800_000u64);
    assert_eq!(funding["paymentIntervalMs"], 28_800_000u64);

    // Per-market intervals are independent, and a zero rate stays a real value.
    let eth = row(&rows, &id("ETHUSDC"));
    assert_eq!(eth["fields"]["funding"]["value"]["rate"], "0");
    assert_eq!(
        eth["fields"]["funding"]["value"]["rateIntervalMs"],
        14_400_000u64
    );
    assert_eq!(
        eth["fields"]["funding"]["value"]["equivalents"]["oneHourPercent"],
        "0"
    );

    // volume24h is numeric, quote-denominated per market.
    let volume = &btc["fields"]["volume24h"]["value"];
    assert_eq!(number(&volume["baseVolume"]), 1234.5);
    assert_eq!(number(&volume["quoteVolume"]), 37_000_000.50);
    let eth_volume = &eth["fields"]["volume24h"]["value"];
    assert_eq!(number(&eth_volume["baseVolume"]), 1500.5);
    assert_eq!(number(&eth_volume["quoteVolume"]), 3_000_000.25);

    // No selected open interest demand: the singular endpoint is never touched.
    assert!(mock.interest_symbols().await.is_empty());
    assert_eq!(mock.calls()[4], 0);
    assert!(snapshot.source_failures.is_empty());

    upstream_stop.send(()).unwrap();
    upstream_task.await.unwrap();
}

#[tokio::test]
async fn coin_margined_perpetuals_settle_every_eight_hours_unless_listed_otherwise() {
    let (mock, upstream, upstream_stop, upstream_task) = server().await;
    let contract = |symbol: &str, base: &str| {
        let mut contract = instrument(symbol, base, "USD", base, "TRADING");
        contract["contractSize"] = json!(100);
        contract["contractStatus"] = json!("TRADING");
        contract
    };
    let mut dated = contract("BTCUSD_270326", "BTC");
    dated["contractType"] = json!("CURRENT_QUARTER");
    dated["deliveryDate"] = json!(4_000_000_000_000u64);
    let perps = [
        contract("BTCUSD_PERP", "BTC"),
        contract("ETHUSD_PERP", "ETH"),
    ];
    let symbols = json!({"symbols": [perps[0], perps[1], dated]});
    mock.set_exchange_info(StatusCode::OK, symbols).await;
    let close = 1700000000123;
    let rows = json!([
        ticker("BTCUSD_PERP", "49000", "10", "0", close),
        ticker("ETHUSD_PERP", "1700", "10", "0", close),
        ticker("BTCUSD_270326", "49500", "10", "0", close),
    ]);
    mock.set_tickers(StatusCode::OK, rows).await;
    let next = 1_700_028_800_000u64;
    let rows = json!([
        premium("BTCUSD_PERP", "0.0001", "49000", "49001", next),
        premium("ETHUSD_PERP", "0.0001", "1700", "1701", next),
        premium("BTCUSD_270326", "", "49500", "49001", 0),
    ]);
    *mock.premium.write().await = reply(StatusCode::OK, rows);
    let four_hours = json!([{"symbol": "ETHUSD_PERP", "fundingIntervalHours": 4}]);
    *mock.funding.write().await = reply(StatusCode::OK, four_hours);

    let inverse = || FetchMarketStatsParams {
        params: json!({"category": "inverse"}),
        ..all_params()
    };
    let funding = |rows: &Value, kind: &str, symbol: &str| {
        let id = json!(["binance", kind, null, null, symbol]).to_string();
        row(rows, &id)["fields"]["funding"].clone()
    };
    let source = super::ccxt_stats_exchange(Venue::Binance, &upstream, 2_000);
    let snapshot = source.fetch_market_stats(inverse()).await.unwrap();
    let rows = serde_json::to_value(&snapshot.rows).unwrap();
    let btc = funding(&rows, "perp", "BTCUSD_PERP");
    assert_eq!(btc["value"]["paymentIntervalMs"], 28_800_000u64);
    assert_eq!(
        btc["value"]["equivalents"]["annualizedPercent"],
        "10.950000"
    );
    let eth = funding(&rows, "perp", "ETHUSD_PERP");
    assert_eq!(eth["value"]["paymentIntervalMs"], 14_400_000u64);
    let dated = funding(&rows, "future", "BTCUSD_270326");
    assert_eq!(dated["state"], "notApplicable");

    // As it is today: nothing was changed.
    *mock.funding.write().await = reply(StatusCode::OK, json!([]));
    let snapshot = source.fetch_market_stats(inverse()).await.unwrap();
    let rows = serde_json::to_value(&snapshot.rows).unwrap();
    let eth = funding(&rows, "perp", "ETHUSD_PERP");
    assert_eq!(eth["value"]["paymentIntervalMs"], 28_800_000u64);

    // A list that could not be read says nothing about any contract.
    *mock.funding.write().await = reply(StatusCode::BAD_GATEWAY, json!({}));
    let snapshot = source.fetch_market_stats(inverse()).await.unwrap();
    let rows = serde_json::to_value(&snapshot.rows).unwrap();
    let btc = funding(&rows, "perp", "BTCUSD_PERP");
    assert_eq!(btc["value"]["rate"], "0.0001");
    assert_eq!(btc["value"]["paymentIntervalMs"], Value::Null);
    assert_eq!(btc["value"]["equivalents"], Value::Null);

    upstream_stop.send(()).unwrap();
    upstream_task.await.unwrap();
}

#[tokio::test]
async fn binance_zero_null_and_invalid_volume_fail_per_field() {
    let (mock, upstream, upstream_stop, upstream_task) = server().await;
    // ETH: a zero base volume with a missing quote volume is one null member, not
    // a failure. SOL: a non-numeric volume clears only volume24h.
    let mut eth = ticker("ETHUSDC", "2000.10", "0", "0", 1700000000100);
    eth.as_object_mut().unwrap().remove("quoteVolume");
    let mut sol = ticker("SOLUSDT", "150.25", "9999.9", "1500000.00", 1700000000125);
    sol["volume"] = json!("not-a-number");
    mock.set_tickers(
        StatusCode::OK,
        json!([
            eth,
            ticker(
                "BTCUSDT",
                "30001.20",
                "1234.5",
                "37000000.50",
                1700000000123
            ),
            sol
        ]),
    )
    .await;
    let source = super::ccxt_stats_exchange(Venue::Binance, &upstream, 2_000);
    let snapshot = source.fetch_market_stats(all_params()).await.unwrap();
    let rows = serde_json::to_value(&snapshot.rows).unwrap();

    let eth_volume = &row(&rows, &id("ETHUSDC"))["fields"]["volume24h"];
    assert_eq!(eth_volume["state"], "available");
    assert_eq!(number(&eth_volume["value"]["baseVolume"]), 0.0);
    assert_eq!(eth_volume["value"]["quoteVolume"], Value::Null);
    // Sibling metrics on the same authoritative market are untouched.
    assert_eq!(
        row(&rows, &id("ETHUSDC"))["fields"]["funding"]["value"]["rate"],
        "0"
    );

    let sol_volume = &row(&rows, &id("SOLUSDT"))["fields"]["volume24h"];
    assert_eq!(sol_volume["state"], "unavailable");
    assert_eq!(sol_volume["value"], Value::Null);
    assert_eq!(
        row(&rows, &id("BTCUSDT"))["fields"]["volume24h"]["state"],
        "available"
    );

    upstream_stop.send(()).unwrap();
    upstream_task.await.unwrap();
}

#[tokio::test]
async fn binance_spot_tickers_cannot_publish_futures_values() {
    let (mock, upstream, upstream_stop, upstream_task) = server().await;
    let source = super::ccxt_stats_exchange(Venue::Binance, &upstream, 2_000);
    let snapshot = source
        .fetch_market_stats(FetchMarketStatsParams {
            params: json!({"category":"spot"}),
            open_interest_market_ids: vec![
                json!(["binance", "spot", null, null, "BTCUSDT"]).to_string()
            ],
            include_bulk: true,
        })
        .await
        .unwrap();
    let rows = serde_json::to_value(&snapshot.rows).unwrap();
    let btc = &rows[0]["fields"];
    assert_eq!(btc["lastPrice"]["value"]["amount"], "500.00");
    assert_eq!(
        btc["volume24h"]["value"],
        json!({"baseVolume":12.5,"quoteVolume":6250.0})
    );
    assert_eq!(btc["openInterest"]["state"], "notApplicable");
    assert_eq!(snapshot.source_failures.len(), 0);
    assert_eq!(mock.calls()[4], 0);
    upstream_stop.send(()).unwrap();
    upstream_task.await.unwrap();
}

#[tokio::test]
async fn binance_options_keep_contract_units_and_use_the_underlying_index() {
    let (_mock, upstream, upstream_stop, upstream_task) = server().await;
    let source = super::ccxt_stats_exchange(Venue::Binance, &upstream, 2_000);
    let snapshot = source
        .fetch_market_stats(FetchMarketStatsParams {
            params: json!({"category":"option"}),
            open_interest_market_ids: vec![json!([
                "binance",
                "option",
                null,
                null,
                "BTC-261226-50000-C"
            ])
            .to_string()],
            include_bulk: true,
        })
        .await
        .unwrap();
    let rows = serde_json::to_value(&snapshot.rows).unwrap();
    let option = &rows[0];
    assert_eq!(option["contractSize"], 0.01);
    let fields = &option["fields"];
    assert_eq!(fields["funding"]["state"], "notApplicable");
    assert_eq!(fields["lastPrice"]["value"]["amount"], "1450.00");
    assert_eq!(fields["markPrice"]["value"]["amount"], "1450.5");
    assert_eq!(fields["indexPrice"]["value"]["amount"], "60000.0");
    assert_eq!(
        fields["indexPrice"]["source"],
        "binance:ccxt:eapiPublicGetIndex"
    );
    assert_eq!(
        fields["volume24h"]["value"],
        json!({"baseVolume":null,"quoteVolume":2482.73})
    );
    assert_eq!(
        fields["openInterest"]["value"],
        json!({"openInterestAmount":6.3,"openInterestValue":3780.0})
    );
    upstream_stop.send(()).unwrap();
    upstream_task.await.unwrap();
}

#[tokio::test]
async fn binance_open_interest_of_all_markets_is_read_one_by_one() {
    let (mock, upstream, upstream_stop, upstream_task) = server().await;
    for (symbol, amount) in [("SOLUSDT", "0"), ("FUTUSDT", "4.5")] {
        mock.set_interest(
            symbol,
            StatusCode::OK,
            json!({"symbol":symbol,"openInterest":amount,"time":1700000000125u64}),
        )
        .await;
    }
    let source: Arc<dyn MarketDataExchange> =
        super::ccxt_stats_exchange(Venue::Binance, &upstream, 2_000);
    let (base, state, stop, task) = super::backend(source).await;
    let client = reqwest::Client::new();

    // Options are still asked for by market, and only when somebody names them.
    super::stats_http(
        &client,
        &base,
        json!({"exchange":"binance","params":{"category":"option"},"fields":["openInterest"]}),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert_eq!(mock.calls(), [0, 0, 0, 0, 0]);

    // Nobody who watches something else starts it.
    super::stats_http(
        &client,
        &base,
        request(None, &["funding", "volume24h"]),
        StatusCode::OK,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(mock.interest_symbols().await.is_empty());

    let open =
        |rows: &Value, symbol: &str| row(rows, &id(symbol))["fields"]["openInterest"].clone();
    let all = request(None, &["openInterest"]);
    let first = super::stats_http(&client, &base, all.clone(), StatusCode::OK).await;
    assert_eq!(first["markets"].as_array().unwrap().len(), 3);
    let btc = open(&first["markets"], "BTCUSDT");
    assert_eq!(btc["state"], "unavailable");
    assert_eq!(btc["reason"], "not-read-yet");
    assert_eq!(btc["value"], Value::Null);

    let filled = tokio::time::timeout(Duration::from_secs(40), async {
        loop {
            let next = super::stats_http(&client, &base, all.clone(), StatusCode::OK).await;
            if open(&next["markets"], "BTCUSDT")["state"] == "available" {
                return next;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    })
    .await
    .expect("open interest never arrived");
    // By volume, each once; the future has no ticker and comes last.
    assert_eq!(
        mock.interest_symbols().await,
        ["BTCUSDT", "ETHUSDC", "SOLUSDT", "FUTUSDT"]
    );
    let btc = open(&filled["markets"], "BTCUSDT");
    let eth = open(&filled["markets"], "ETHUSDC");
    assert_eq!(
        btc["value"],
        json!({"openInterestAmount":12345.678,"openInterestValue":null})
    );
    assert_eq!(btc["source"], "binance:fapi/v1/openInterest");
    assert_eq!(btc["exchangeTimestamp"], 1700000000123u64);
    assert!(
        btc["receivedTimestamp"].as_u64() < eth["receivedTimestamp"].as_u64(),
        "each value has the time of its own request"
    );
    let sol = open(&filled["markets"], "SOLUSDT");
    assert_eq!(sol["value"]["openInterestAmount"], 0.0, "zero is a value");

    let inactive = super::stats_http(
        &client,
        &base,
        request(Some(vec![id("OLDUSDT")]), &["openInterest"]),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        inactive["markets"][0]["fields"]["openInterest"]["reason"],
        "inactive-market"
    );
    state.shutdown_market_stats().await;
    stop.send(()).unwrap();
    task.await.unwrap();
    upstream_stop.send(()).unwrap();
    upstream_task.await.unwrap();
}

#[tokio::test]
async fn binance_singular_only_demand_skips_bulk_and_marks_other_fields_not_requested() {
    let (mock, upstream, upstream_stop, upstream_task) = server().await;
    let source = super::ccxt_stats_exchange(Venue::Binance, &upstream, 2_000);
    let option = json!(["binance", "option", null, null, "BTC-261226-50000-C"]).to_string();
    let snapshot = source
        .fetch_market_stats(FetchMarketStatsParams {
            params: json!({"category":"option"}),
            open_interest_market_ids: vec![option],
            include_bulk: false,
        })
        .await
        .unwrap();
    let rows = serde_json::to_value(&snapshot.rows).unwrap();
    let fields = &rows[0]["fields"];
    // Only the singular open-interest call happens; every bulk metric is deferred.
    assert_eq!(mock.calls()[1..], [0, 0, 0, 1]);
    assert_eq!(fields["openInterest"]["value"]["openInterestAmount"], 6.3);
    for field in ["markPrice", "indexPrice", "lastPrice", "volume24h"] {
        assert_eq!(fields[field]["state"], "unavailable", "{field}");
        assert_eq!(fields[field]["reason"], "not-requested", "{field}");
        assert_eq!(fields[field]["value"], Value::Null, "{field}");
    }

    upstream_stop.send(()).unwrap();
    upstream_task.await.unwrap();
}

#[tokio::test]
async fn binance_cold_catalog_failure_never_fabricates_unknown_identity() {
    let (mock, upstream, upstream_stop, upstream_task) = server().await;
    mock.set_exchange_info(StatusCode::OK, json!({"symbols":"invalid"}))
        .await;
    let source: Arc<dyn MarketDataExchange> =
        super::ccxt_stats_exchange(Venue::Binance, &upstream, 2_000);
    let (base, state, stop, task) = super::backend(source).await;
    let client = reqwest::Client::new();

    // Invalid selections are rejected before any acquisition.
    for invalid in [
        json!({"exchange":"binance","params":{"dex":""}}),
        json!({"exchange":"binance","marketIds":["[\"binance\",\"spot\",null,null,\"BTCUSDT\"]"]}),
        json!({"exchange":"binance","marketIds":["[\"hyperliquid\",\"perp\",null,\"\",\"BTC\"]"]}),
        json!({"exchange":"binance","marketIds":[]}),
        json!({"exchange":"binance","fields":[]}),
    ] {
        super::stats_http(&client, &base, invalid, StatusCode::BAD_REQUEST).await;
    }
    assert_eq!(mock.calls(), [0, 0, 0, 0, 0]);

    // A cold catalog failure is not an authoritative empty catalog.
    let cold = super::stats_http(&client, &base, request(None, &["funding"]), StatusCode::OK).await;
    assert_eq!(cold["markets"], json!([]));
    assert_eq!(cold["coverage"]["expectedMarkets"], Value::Null);
    assert_eq!(cold["coverage"]["enumerationComplete"], false);
    assert_eq!(
        cold["coverage"]["sourceFailures"][0]["reason"],
        "invalid-upstream-data"
    );

    // A selected identity cannot be resolved, so it is an upstream failure, not a 400.
    super::stats_http(
        &client,
        &base,
        request(Some(vec![id("BTCUSDT")]), &["funding"]),
        StatusCode::BAD_GATEWAY,
    )
    .await;

    state.shutdown_market_stats().await;
    stop.send(()).unwrap();
    task.await.unwrap();
    upstream_stop.send(()).unwrap();
    upstream_task.await.unwrap();
}
