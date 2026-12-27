//! Candle requests of one exchange over a loopback source: what runs side by
//! side, what is shared, and what one failure may touch.
use std::{
    collections::HashSet,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use axum::{
    extract::{Query, State},
    http::StatusCode,
    routing::get,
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
use serde_json::{json, Value};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(5);
/// Long enough for a request that should not be sent to show up.
const QUIET: Duration = Duration::from_millis(300);

/// A candle request that reached the source and waits for its answer.
struct Call {
    limit: usize,
    at: Instant,
    reply: oneshot::Sender<(StatusCode, Value)>,
}

impl Call {
    fn answer(self) {
        let candle = json!([1_700_000_000_000u64, "1", "2", "0.5", "1.5", "10"]);
        self.reply.send((StatusCode::OK, json!([candle]))).unwrap();
    }

    fn refuse(self, status: StatusCode) {
        self.reply.send((status, json!({}))).unwrap();
    }
}

#[derive(Clone)]
struct Routes {
    calls: mpsc::UnboundedSender<Call>,
    loads: Arc<AtomicUsize>,
}

struct Source {
    service: CcxtService,
    calls: mpsc::UnboundedReceiver<Call>,
    loads: Arc<AtomicUsize>,
    server: JoinHandle<()>,
}

async fn catalog(State(routes): State<Routes>) -> Json<Value> {
    routes.loads.fetch_add(1, Ordering::SeqCst);
    Json(json!({"symbols": [{
        "symbol": "BTCUSDT", "pair": "BTCUSDT", "contractType": "PERPETUAL", "status": "TRADING",
        "baseAsset": "BTC", "quoteAsset": "USDT", "marginAsset": "USDT",
        "pricePrecision": 2, "quantityPrecision": 3,
        "filters": [
            {"filterType":"PRICE_FILTER", "minPrice":"0.1", "maxPrice":"1000000", "tickSize":"0.1"},
            {"filterType":"LOT_SIZE", "minQty":"0.001", "maxQty":"10000", "stepSize":"0.001"}
        ]
    }]}))
}

async fn candles(
    State(routes): State<Routes>,
    Query(query): Query<std::collections::HashMap<String, String>>,
) -> (StatusCode, Json<Value>) {
    let (reply, answer) = oneshot::channel();
    let call = Call {
        limit: query["limit"].parse().unwrap(),
        at: Instant::now(),
        reply,
    };
    routes.calls.send(call).unwrap();
    let (status, body) = answer.await.unwrap();
    (status, Json(body))
}

async fn depth() -> Json<Value> {
    Json(json!({"lastUpdateId": 1, "E": 1, "T": 1, "bids": [["1", "1"]], "asks": [["2", "1"]]}))
}

impl Source {
    /// A service whose Binance catalog is loaded.
    async fn start() -> Self {
        let (calls_tx, calls) = mpsc::unbounded_channel();
        let loads = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route("/fapi/v1/exchangeInfo", get(catalog))
            .route("/fapi/v1/klines", get(candles))
            .route("/fapi/v1/depth", get(depth))
            .with_state(Routes {
                calls: calls_tx,
                loads: Arc::clone(&loads),
            });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let unused = || "http://127.0.0.1:1".to_string();
        let unused_ws = || "ws://127.0.0.1:1".to_string();
        let service = CcxtService::start(&Config {
            host: "127.0.0.1".into(),
            port: 0,
            hyperliquid_base_url: unused(),
            hyperliquid_catalog_ttl_ms: 30_000,
            extended_rest_base_url: "http://127.0.0.1:1/api/v1".into(),
            extended_ws_url: unused_ws(),
            lighter_rest_base_url: unused(),
            lighter_ws_url: unused_ws(),
            binance_base_url: base_url,
            bybit_base_url: unused(),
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
            aster_base_url: unused(),
            request_timeout_ms: 60_000,
        })
        .unwrap();
        service
            .catalog(Venue::Binance, Default::default())
            .await
            .unwrap();
        Self {
            service,
            calls,
            loads,
            server,
        }
    }

    /// One client asking for the page of `limit` candles.
    fn client(&self, limit: usize) -> JoinHandle<Result<Vec<CcxtOhlcv>, ExchangeError>> {
        let exchange = CcxtExchange::new(Venue::Binance, self.service.clone());
        tokio::spawn(async move {
            exchange
                .fetch_ohlcv(FetchOhlcvParams {
                    symbol: "BTCUSDT".into(),
                    timeframe: Some("1m".into()),
                    since: None,
                    limit: Some(limit),
                    params: json!({}),
                })
                .await
        })
    }

    async fn call(&mut self) -> Call {
        timeout(WAIT, self.calls.recv()).await.unwrap().unwrap()
    }

    async fn calls(&mut self, count: usize) -> Vec<Call> {
        let mut calls = Vec::with_capacity(count);
        for _ in 0..count {
            calls.push(self.call().await);
        }
        calls
    }

    async fn assert_quiet(&mut self) {
        assert!(timeout(QUIET, self.calls.recv()).await.is_err());
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn assert_candles(client: JoinHandle<Result<Vec<CcxtOhlcv>, ExchangeError>>) {
    let rows = timeout(WAIT, client).await.unwrap().unwrap().unwrap();
    assert_eq!(rows.len(), 1);
}

#[tokio::test]
async fn different_requests_run_side_by_side_within_a_bound() {
    let mut source = Source::start().await;
    let clients: Vec<_> = (1..=20).map(|limit| source.client(limit)).collect();
    // None of these is answered before all of them have arrived.
    let mut held = source.calls(16).await;
    source.assert_quiet().await;
    held.pop().unwrap().answer();
    held.push(source.call().await);
    held.into_iter().for_each(Call::answer);
    for call in source.calls(3).await {
        call.answer();
    }
    for client in clients {
        assert_candles(client).await;
    }
    source.service.shutdown().await.unwrap();
}

#[tokio::test]
async fn an_endpoint_that_hangs_holds_up_no_other_kind_of_call() {
    let mut source = Source::start().await;
    let _hung: Vec<_> = (1..=17).map(|limit| source.client(limit)).collect();
    let _held = source.calls(16).await;
    source.assert_quiet().await;
    let exchange = CcxtExchange::new(Venue::Binance, source.service.clone());
    let book = exchange.fetch_order_book(FetchOrderBookParams {
        symbol: "BTCUSDT".into(),
        limit: Some(5),
        params: json!({}),
    });
    let book = timeout(WAIT, book).await.expect("a book waited").unwrap();
    assert_eq!(book.bids, [(1.0, 1.0)]);
    source.service.shutdown().await.unwrap();
}

#[tokio::test]
async fn identical_requests_share_a_call_that_no_leaving_client_cancels() {
    let mut source = Source::start().await;
    let first = source.client(10);
    let call = source.call().await;
    let joined: Vec<_> = (0..5).map(|_| source.client(10)).collect();
    source.assert_quiet().await;
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    call.answer();
    for client in joined {
        assert_candles(client).await;
    }
    // Only calls in flight are shared: a later client gets new data.
    let later = source.client(10);
    source.call().await.answer();
    assert_candles(later).await;
    source.service.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_queued_request_whose_clients_left_is_never_sent() {
    let mut source = Source::start().await;
    let clients: Vec<_> = (1..=16).map(|limit| source.client(limit)).collect();
    let held = source.calls(16).await;
    let (gone, stays) = (source.client(50), source.client(51));
    source.assert_quiet().await;
    gone.abort();
    let _ = gone.await;
    held.into_iter().for_each(Call::answer);
    let call = source.call().await;
    assert_eq!(call.limit, 51);
    call.answer();
    source.assert_quiet().await;
    for client in clients.into_iter().chain([stays]) {
        assert_candles(client).await;
    }
    source.service.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_failed_call_harms_neither_its_neighbours_nor_the_loaded_catalog() {
    let mut source = Source::start().await;
    let (fails, neighbour) = (source.client(10), source.client(20));
    let mut calls = source.calls(2).await;
    calls.sort_by_key(|call| call.limit);
    let other = calls.pop().unwrap();
    calls
        .pop()
        .unwrap()
        .refuse(StatusCode::INTERNAL_SERVER_ERROR);
    assert!(matches!(
        timeout(WAIT, fails).await.unwrap().unwrap(),
        Err(ExchangeError::UpstreamRequest(_))
    ));
    let next = source.client(10);
    source.call().await.answer();
    assert_candles(next).await;
    other.answer();
    assert_candles(neighbour).await;
    assert_eq!(source.loads.load(Ordering::SeqCst), 1);
    source.service.shutdown().await.unwrap();
}

/// Binance's stock limit is a leaky bucket of one token per 50 ms that lets two
/// calls through at once. These pages cost one token each.
#[tokio::test]
async fn side_by_side_requests_keep_to_the_rate_of_one_stock_instance() {
    let mut source = Source::start().await;
    let started = Instant::now();
    let clients: Vec<_> = (1..=14).map(|limit| source.client(limit)).collect();
    let calls = source.calls(14).await;
    let last = calls.iter().map(|call| call.at).max().unwrap();
    // A few milliseconds of tolerance: the bucket reads a millisecond clock.
    assert!(last - started >= Duration::from_millis(12 * 50 - 10));
    calls.into_iter().for_each(Call::answer);
    for client in clients {
        assert_candles(client).await;
    }
    source.service.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_rate_refusal_narrows_the_exchange_to_one_call_until_it_answers() {
    let mut source = Source::start().await;
    let first = source.client(1);
    source.call().await.refuse(StatusCode::TOO_MANY_REQUESTS);
    assert!(timeout(WAIT, first).await.unwrap().unwrap().is_err());
    let clients: Vec<_> = (2..=5).map(|limit| source.client(limit)).collect();
    let refused = source.call().await;
    source.assert_quiet().await;
    refused.refuse(StatusCode::TOO_MANY_REQUESTS);
    let answered = source.call().await;
    source.assert_quiet().await;
    answered.answer();
    let rest = source.calls(2).await;
    rest.into_iter().for_each(Call::answer);
    let mut failed = 0;
    for client in clients {
        failed += usize::from(timeout(WAIT, client).await.unwrap().unwrap().is_err());
    }
    assert_eq!(failed, 1);
    source.service.shutdown().await.unwrap();
}

#[tokio::test]
async fn only_an_answer_to_the_call_that_tried_ends_a_refusal() {
    let mut source = Source::start().await;
    let (refused, slow) = (source.client(1), source.client(2));
    let mut calls = source.calls(2).await;
    calls.sort_by_key(|call| call.limit);
    let under_way = calls.pop().unwrap();
    calls.pop().unwrap().refuse(StatusCode::TOO_MANY_REQUESTS);
    assert!(timeout(WAIT, refused).await.unwrap().unwrap().is_err());
    // An answer that was on its way already, and a request that is never sent.
    under_way.answer();
    assert_candles(slow).await;
    let exchange = CcxtExchange::new(Venue::Binance, source.service.clone());
    let unknown = exchange.fetch_order_book(FetchOrderBookParams {
        symbol: "NOPEUSDT".into(),
        limit: Some(5),
        params: json!({}),
    });
    assert!(matches!(unknown.await, Err(ExchangeError::BadSymbol(_))));

    let clients: Vec<_> = (3..=5).map(|limit| source.client(limit)).collect();
    let tries = source.call().await;
    source.assert_quiet().await;
    tries.answer();
    source.calls(2).await.into_iter().for_each(Call::answer);
    for client in clients {
        assert_candles(client).await;
    }
    source.service.shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_cancels_running_and_queued_requests() {
    let mut source = Source::start().await;
    let clients: Vec<_> = (1..=20).map(|limit| source.client(limit)).collect();
    let held = source.calls(16).await;
    assert_eq!(
        held.iter()
            .map(|call| call.limit)
            .collect::<HashSet<_>>()
            .len(),
        16
    );
    timeout(WAIT, source.service.shutdown())
        .await
        .unwrap()
        .unwrap();
    for client in clients {
        assert!(matches!(
            timeout(WAIT, client).await.unwrap().unwrap(),
            Err(ExchangeError::Internal(_))
        ));
    }
    source.assert_quiet().await;
}
