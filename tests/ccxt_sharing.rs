//! Sharing, error fan-out and abandonment of pending CCXT REST snapshots.
//!
//! A loopback Bybit upstream holds every data request until the test answers it.
//! Waiters are polled by hand, so each one has joined before the test goes on, and
//! dropping one is what a client disconnect does to its handler.

use std::time::{Duration, Instant};

use axum::{
    body::Body,
    extract::State,
    http::{StatusCode, Uri},
    response::{IntoResponse, Response},
    Json, Router,
};
use ferris_market_data_backend::{
    config::Config,
    exchanges::{
        ccxt::{CcxtExchange, CcxtService, Venue},
        traits::{ExchangeError, MarketDataExchange},
    },
    models::{CcxtOhlcv, FetchOhlcvParams, FetchOrderBookParams},
};
use futures_util::{future::BoxFuture, poll, FutureExt};
use serde_json::{json, Value};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};

const LIMIT: Duration = Duration::from_secs(10);
/// Long enough for calls that should not be sent to show up.
const QUIET: Duration = Duration::from_millis(300);
const T: u64 = 1_700_000_000_000;

struct Call {
    uri: Uri,
    reply: oneshot::Sender<Response>,
}

impl Call {
    fn answer(self, body: Value) {
        self.reply.send(Json(body).into_response()).unwrap();
    }

    /// Refuse the call for its rate, inside an HTTP 200.
    fn refuse(self) {
        self.answer(
            json!({"retCode":10006, "retMsg":"Too many visits!", "result":{}, "retExtInfo":{}}),
        );
    }

    /// Reset the connection after the first bytes of the body.
    fn cut_off(self) {
        let body = Body::from_stream(futures_util::stream::iter([
            Ok("{\"retCode\":0,"),
            Err(std::io::Error::other("reset")),
        ]));
        self.reply.send(Response::new(body)).unwrap();
    }

    fn param(&self, name: &str) -> Option<String> {
        self.uri.query()?.split('&').find_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            (key == name).then(|| value.to_string())
        })
    }
}

async fn upstream(State(calls): State<mpsc::UnboundedSender<Call>>, uri: Uri) -> Response {
    match uri.path() {
        "/v5/market/instruments-info" => {
            let list = if uri.query().unwrap_or_default().contains("PreLaunch") {
                json!([])
            } else {
                json!([{
                    "symbol":"BTCUSDT", "contractType":"LinearPerpetual", "status":"Trading",
                    "baseCoin":"BTC", "quoteCoin":"USDT", "settleCoin":"USDT",
                    "isPreListing":false, "fundingInterval":480,
                    "priceFilter":{"tickSize":"0.1"}, "lotSizeFilter":{"qtyStep":"0.001"}
                }])
            };
            Json(json!({"retCode":0,"retMsg":"OK","result":{"category":"linear","list":list}}))
                .into_response()
        }
        "/fapi/v1/exchangeInfo" => Json(json!({"symbols":[{
            "symbol":"BTCUSDT", "pair":"BTCUSDT", "contractType":"PERPETUAL", "status":"TRADING",
            "baseAsset":"BTC", "quoteAsset":"USDT", "marginAsset":"USDT",
            "pricePrecision":2, "quantityPrecision":3, "filters":[]
        }]}))
        .into_response(),
        _ => {
            let (reply, response) = oneshot::channel();
            calls.send(Call { uri, reply }).unwrap();
            response
                .await
                .unwrap_or_else(|_| StatusCode::SERVICE_UNAVAILABLE.into_response())
        }
    }
}

struct Harness {
    service: CcxtService,
    calls: mpsc::UnboundedReceiver<Call>,
    server: tokio::task::JoinHandle<()>,
}

type Candles = BoxFuture<'static, Result<Vec<CcxtOhlcv>, ExchangeError>>;

impl Harness {
    async fn start() -> Self {
        Self::start_with_timeout(30_000).await
    }

    async fn start_with_timeout(request_timeout_ms: u64) -> Self {
        let (sender, calls) = mpsc::unbounded_channel();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new().fallback(upstream).with_state(sender);
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let unused = || "http://127.0.0.1:1".to_string();
        let unused_ws = || "ws://127.0.0.1:1".to_string();
        let config = Config {
            host: "127.0.0.1".into(),
            port: 0,
            request_timeout_ms,
            hyperliquid_base_url: unused(),
            hyperliquid_catalog_ttl_ms: 30_000,
            extended_rest_base_url: "http://127.0.0.1:1/api/v1".into(),
            extended_ws_url: unused_ws(),
            lighter_rest_base_url: unused(),
            lighter_ws_url: unused_ws(),
            binance_base_url: base.clone(),
            bybit_base_url: base,
            aster_base_url: unused(),
            apex_rest_base_url: "http://127.0.0.1:1/api".into(),
            apex_ws_url: unused_ws(),
            bitfinex_rest_base_url: unused(),
            bitfinex_ws_url: unused_ws(),
            kucoin_rest_base_url: unused(),
            kucoin_futures_rest_base_url: unused(),
            kucoin_ws_url: unused_ws(),
            kucoin_futures_ws_url: unused_ws(),
            nado_gateway_base_url: unused(),
            nado_archive_base_url: unused(),
            nado_ws_url: unused_ws(),
        };
        Self {
            service: CcxtService::start(&config).unwrap(),
            calls,
            server,
        }
    }

    /// A Bybit candle request that is already waiting. `limit` tells requests apart.
    async fn waiting(&self, limit: usize, params: Value) -> Candles {
        let exchange = CcxtExchange::new(Venue::Bybit, self.service.clone());
        let mut waiter = async move {
            exchange
                .fetch_ohlcv(FetchOhlcvParams {
                    symbol: "BTCUSDT".into(),
                    timeframe: Some("1m".into()),
                    since: None,
                    limit: Some(limit),
                    params,
                })
                .await
        }
        .boxed();
        assert!(poll!(&mut waiter).is_pending());
        waiter
    }

    async fn call(&mut self) -> Call {
        timeout(LIMIT, self.calls.recv()).await.unwrap().unwrap()
    }

    async fn candle_call(&mut self, limit: usize) -> Call {
        self.candle_call_at(limit, "/v5/market/kline").await
    }

    async fn candle_call_at(&mut self, limit: usize, path: &str) -> Call {
        let call = self.call().await;
        assert_eq!(call.uri.path(), path);
        assert_eq!(call.param("limit"), Some(limit.to_string()));
        call
    }

    async fn stop(mut self) {
        self.service.shutdown().await.unwrap();
        assert!(self.calls.try_recv().is_err(), "unexpected upstream call");
        self.server.abort();
    }
}

fn candles(close: u64) -> Value {
    json!({"retCode":0, "retMsg":"OK", "result":{
        "symbol":"BTCUSDT", "category":"linear",
        "list":[[T.to_string(), "1", "9", "1", close.to_string(), "5", "5"]]
    }})
}

async fn finish(waiter: Candles) -> Result<Vec<CcxtOhlcv>, ExchangeError> {
    timeout(LIMIT, waiter).await.unwrap()
}

async fn closes_at(waiter: Candles, close: u64) {
    let expected = vec![(T, 1.0, 9.0, 1.0, close as f64, Some(5.0))];
    assert_eq!(finish(waiter).await.unwrap(), expected);
}

#[tokio::test]
async fn equal_pending_requests_share_one_call_and_the_next_one_is_fresh() {
    let mut h = Harness::start().await;
    let first = h
        .waiting(10, json!({"category":"linear", "price":"mark"}))
        .await;
    let call = h.candle_call_at(10, "/v5/market/mark-price-kline").await;
    // Joining works on the wire too, whatever the key order of `params`.
    let second = h
        .waiting(10, json!({"price":"mark", "category":"linear"}))
        .await;
    call.answer(json!({"retCode":0, "retMsg":"OK", "result":{
        "symbol":"BTCUSDT", "category":"linear", "list":[[T.to_string(), "1", "9", "1", "7"]]
    }}));
    let expected = vec![(T, 1.0, 9.0, 1.0, 7.0, None)];
    assert_eq!(finish(first).await.unwrap(), expected);
    // The first result is out while the second is unread: a caller arriving
    // now must not be handed the finished answer.
    let third = h
        .waiting(10, json!({"category":"linear", "price":"mark"}))
        .await;
    assert_eq!(finish(second).await.unwrap(), expected);
    h.candle_call_at(10, "/v5/market/mark-price-kline")
        .await
        .answer(json!({"retCode":0, "retMsg":"OK", "result":{
            "symbol":"BTCUSDT", "category":"linear", "list":[[T.to_string(), "1", "9", "1", "8"]]
        }}));
    assert_eq!(finish(third).await.unwrap()[0].4, 8.0);
    h.stop().await;
}

#[tokio::test]
async fn an_upstream_error_reaches_every_waiter_once() {
    let mut h = Harness::start().await;
    let waiters = [
        h.waiting(10, Value::Null).await,
        h.waiting(10, Value::Null).await,
        h.waiting(10, Value::Null).await,
    ];
    h.candle_call(10)
        .await
        .answer(json!({"retCode":10016, "retMsg":"Service error", "result":{}, "retExtInfo":{}}));
    for waiter in waiters {
        match finish(waiter).await {
            Err(ExchangeError::UpstreamRequest(message)) => assert!(message.contains("10016")),
            other => panic!("expected the shared error, got {other:?}"),
        }
    }
    // Nobody retried, and the error is not remembered.
    let next = h.waiting(10, Value::Null).await;
    h.candle_call(10).await.answer(candles(2));
    closes_at(next, 2).await;
    h.stop().await;
}

fn lost(result: Result<Vec<CcxtOhlcv>, ExchangeError>) -> bool {
    matches!(result, Err(ExchangeError::UpstreamConnection(_)))
}

#[tokio::test]
async fn a_lost_connection_is_retried_once_for_a_group() {
    let mut h = Harness::start().await;
    let first = h.waiting(10, Value::Null).await;
    let second = h.waiting(10, Value::Null).await;
    h.candle_call(10).await.cut_off();
    let retry = h.candle_call(10).await;
    // The flight is still pending, so it can still be joined.
    let third = h.waiting(10, Value::Null).await;
    retry.answer(candles(2));
    for waiter in [first, second, third] {
        closes_at(waiter, 2).await;
    }

    let first = h.waiting(10, Value::Null).await;
    let second = h.waiting(10, Value::Null).await;
    h.candle_call(10).await.cut_off();
    h.candle_call(10).await.cut_off();
    assert!(lost(finish(first).await));
    assert!(lost(finish(second).await));
    h.stop().await;
}

#[tokio::test]
async fn a_lost_connection_is_not_retried_for_one_waiter() {
    let mut h = Harness::start().await;
    let left = h.waiting(10, Value::Null).await;
    let alone = h.waiting(10, Value::Null).await;
    let call = h.candle_call(10).await;
    drop(left);
    call.cut_off();
    assert!(lost(finish(alone).await));
    h.stop().await;
}

#[tokio::test]
async fn a_timeout_is_not_retried() {
    let mut h = Harness::start_with_timeout(500).await;
    let first = h.waiting(10, Value::Null).await;
    let second = h.waiting(10, Value::Null).await;
    let _held = h.candle_call(10).await;
    assert!(lost(finish(first).await));
    assert!(lost(finish(second).await));
    h.stop().await;
}

fn refused(result: Result<Vec<CcxtOhlcv>, ExchangeError>) -> bool {
    matches!(result, Err(ExchangeError::UpstreamRateLimited(_)))
}

#[tokio::test]
async fn a_bybit_call_refused_for_its_rate_is_repeated_after_a_pause() {
    let mut h = Harness::start().await;
    let waiter = h.waiting(10, Value::Null).await;
    h.candle_call(10).await.refuse();
    let at = Instant::now();
    let repeat = h.candle_call(10).await;
    assert!(at.elapsed() >= Duration::from_millis(400));
    let limited = (StatusCode::TOO_MANY_REQUESTS, "Too Many Requests").into_response();
    repeat.reply.send(limited).unwrap();
    let at = Instant::now();
    let repeat = h.candle_call(10).await;
    assert!(at.elapsed() >= Duration::from_millis(400));
    repeat.answer(candles(2));
    closes_at(waiter, 2).await;
    h.stop().await;
}

#[tokio::test]
async fn a_call_nobody_waits_for_is_not_repeated() {
    let mut h = Harness::start().await;
    let left = h.waiting(10, Value::Null).await;
    let next = h.waiting(11, Value::Null).await;
    h.candle_call(10).await.refuse();
    let at = Instant::now();
    drop(left);
    let call = h.candle_call(11).await;
    // The exchange still gets its pause.
    assert!(at.elapsed() >= Duration::from_millis(400));
    call.answer(candles(2));
    closes_at(next, 2).await;
    h.stop().await;
}

/// Stock's limiter spaces Bybit's calls 100 ms apart, so those asked for with
/// the first one are still waiting there when it is refused.
#[tokio::test]
async fn nothing_overtakes_a_refused_call_before_its_repeat_is_answered() {
    let mut h = Harness::start().await;
    let first = h.waiting(1, Value::Null).await;
    let call = h.candle_call(1).await;
    // This one is under way already, and hangs.
    let second = h.waiting(2, Value::Null).await;
    let beside = h.candle_call(2).await;
    let mut others = Vec::new();
    for limit in 3..=6 {
        others.push(h.waiting(limit, Value::Null).await);
    }
    call.refuse();
    let at = Instant::now();
    let repeat = h.candle_call(1).await;
    assert!(at.elapsed() >= Duration::from_millis(400));
    assert!(timeout(QUIET, h.calls.recv()).await.is_err());
    repeat.answer(candles(2));
    closes_at(first, 2).await;
    for (limit, waiter) in (3..=6).zip(others) {
        h.candle_call(limit).await.answer(candles(4));
        closes_at(waiter, 4).await;
    }
    beside.answer(candles(3));
    closes_at(second, 3).await;
    h.stop().await;
}

/// An exchange that stops answering is not refusing: the rest need not try one
/// by one, each for a whole timeout.
#[tokio::test]
async fn a_repeat_left_unanswered_ends_the_refusal() {
    let mut h = Harness::start_with_timeout(1_000).await;
    let first = h.waiting(1, Value::Null).await;
    let call = h.candle_call(1).await;
    let second = h.waiting(2, Value::Null).await;
    let third = h.waiting(3, Value::Null).await;
    call.refuse();
    let _held = h.candle_call(1).await;
    assert!(lost(finish(first).await));
    let at = Instant::now();
    let calls = [h.candle_call(2).await, h.candle_call(3).await];
    assert!(at.elapsed() < Duration::from_millis(500));
    for call in calls {
        call.answer(candles(2));
    }
    closes_at(second, 2).await;
    closes_at(third, 2).await;
    h.stop().await;
}

/// Stock lists 1s for every Binance product, but only spot has it.
#[tokio::test]
async fn binance_contracts_have_no_one_second_candles() {
    let h = Harness::start().await;
    let exchange = CcxtExchange::new(Venue::Binance, h.service.clone());
    let candles = exchange.fetch_ohlcv(FetchOhlcvParams {
        symbol: "BTCUSDT".into(),
        timeframe: Some("1s".into()),
        since: None,
        limit: Some(10),
        params: Value::Null,
    });
    let result = timeout(LIMIT, candles).await.unwrap();
    assert!(matches!(result, Err(ExchangeError::UnsupportedFeature(_))));
    // `stop` also checks that nothing was asked upstream.
    h.stop().await;
}

/// Stock reports the two forms of a Binance refusal as different errors.
#[tokio::test]
async fn other_venues_are_not_asked_again_after_a_refusal() {
    let mut h = Harness::start().await;
    let exchange = CcxtExchange::new(Venue::Binance, h.service.clone());
    for (status, rate_limited) in [
        (StatusCode::TOO_MANY_REQUESTS, false),
        (StatusCode::BAD_REQUEST, true),
    ] {
        let candle = exchange.fetch_ohlcv(FetchOhlcvParams {
            symbol: "BTCUSDT".into(),
            timeframe: Some("1m".into()),
            since: None,
            limit: Some(10),
            params: Value::Null,
        });
        let body = Json(json!({"code":-1003, "msg":"Too many requests"}));
        let refusal = async {
            let reply = h.call().await.reply;
            reply.send((status, body).into_response()).unwrap();
        };
        let (result, ()) = timeout(LIMIT, async { tokio::join!(candle, refusal) })
            .await
            .unwrap();
        assert!(result.is_err());
        assert_eq!(refused(result), rate_limited);
    }
    h.stop().await;
}

#[tokio::test]
async fn leaving_waiters_do_not_cancel_the_others() {
    let mut h = Harness::start().await;
    let first = h.waiting(10, Value::Null).await;
    let second = h.waiting(10, Value::Null).await;
    let third = h.waiting(10, Value::Null).await;
    let call = h.candle_call(10).await;
    drop(first);
    drop(third);
    call.answer(candles(2));
    closes_at(second, 2).await;
    h.stop().await;
}

#[tokio::test]
async fn abandoned_requests_are_skipped_and_can_be_asked_again() {
    let mut h = Harness::start().await;
    // As many as may run at once, so that the next ones wait.
    let mut running = Vec::new();
    for limit in 1..=16 {
        running.push(h.waiting(limit, Value::Null).await);
    }
    let mut calls = Vec::new();
    for _ in 1..=16 {
        calls.push(h.call().await);
    }
    drop(h.waiting(20, Value::Null).await);
    drop(h.waiting(30, Value::Null).await);
    let again = h.waiting(30, Value::Null).await;
    calls.pop().unwrap().answer(candles(2));
    let call = h.candle_call(30).await;
    let joined = h.waiting(30, Value::Null).await;
    call.answer(candles(4));
    closes_at(again, 4).await;
    closes_at(joined, 4).await;
    for call in calls {
        call.answer(candles(2));
    }
    for waiter in running {
        closes_at(waiter, 2).await;
    }
    h.stop().await;
}

#[tokio::test]
async fn venues_do_not_share() {
    let mut h = Harness::start().await;
    let [mut bybit, mut binance] = [Venue::Bybit, Venue::Binance].map(|venue| {
        let exchange = CcxtExchange::new(venue, h.service.clone());
        async move {
            exchange
                .fetch_order_book(FetchOrderBookParams {
                    symbol: "BTCUSDT".into(),
                    limit: Some(5),
                    params: Value::Null,
                })
                .await
        }
        .boxed()
    });
    assert!(poll!(&mut bybit).is_pending());
    assert!(poll!(&mut binance).is_pending());
    for _ in 0..2 {
        let call = h.call().await;
        match call.uri.path() {
            "/v5/market/orderbook" => call.answer(json!({"retCode":0, "retMsg":"OK", "result":{
                "s":"BTCUSDT", "b":[["1","1"]], "a":[["2","1"]], "ts":T, "u":1, "seq":1
            }})),
            "/fapi/v1/depth" => call.answer(json!({
                "lastUpdateId":1, "E":T, "T":T, "bids":[["3","1"]], "asks":[["4","1"]]
            })),
            other => panic!("unexpected upstream call {other}"),
        }
    }
    assert_eq!(timeout(LIMIT, bybit).await.unwrap().unwrap().bids[0].0, 1.0);
    assert_eq!(
        timeout(LIMIT, binance).await.unwrap().unwrap().bids[0].0,
        3.0
    );
    h.stop().await;
}

#[tokio::test]
async fn shutdown_releases_every_waiter() {
    let mut h = Harness::start().await;
    let running = [
        h.waiting(1, Value::Null).await,
        h.waiting(1, Value::Null).await,
    ];
    let _held = h.candle_call(1).await;
    let others = [
        h.waiting(2, Value::Null).await,
        h.waiting(2, Value::Null).await,
    ];
    let _held_too = h.candle_call(2).await;
    timeout(LIMIT, h.service.shutdown()).await.unwrap().unwrap();
    for waiter in running.into_iter().chain(others) {
        assert!(matches!(
            finish(waiter).await,
            Err(ExchangeError::Internal(_))
        ));
    }
    h.stop().await;
}
