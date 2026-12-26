//! One exchange's REST, statistics and subscriptions must not wait for each
//! other. A loopback Hyperliquid `/info` hangs or delays chosen request types.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use axum::{extract::State, routing::post, Json, Router};
use ferris_market_data_backend::{
    config::Config,
    exchanges::{
        ccxt::{CatalogScope, CcxtExchange, CcxtService, Venue},
        traits::{ExchangeError, MarketDataExchange, MarketStatsSource},
    },
    market_stats::MarketStatsSourceSnapshot,
    models::{FetchMarketStatsParams, FetchOhlcvParams, FetchOrderBookParams, FetchTradesParams},
    realtime::{RealtimeChannel, RealtimeService, RealtimeTopic},
};
use parking_lot::Mutex;
use serde_json::{json, Value};
use tokio::{task::JoinHandle, time::timeout};

/// Far below the 30 s a hung request takes, and above a slow test machine.
const PROMPT: Duration = Duration::from_millis(900);

#[derive(Default)]
struct Upstream {
    hung: Mutex<HashSet<&'static str>>,
    delay: Mutex<Duration>,
    sent: Mutex<HashMap<String, usize>>,
    in_flight: Mutex<(usize, usize)>,
}

impl Upstream {
    fn sent(&self, kind: &str) -> usize {
        self.sent.lock().get(kind).copied().unwrap_or(0)
    }

    async fn wait_sent(&self, kind: &str, count: usize) {
        timeout(Duration::from_secs(10), async {
            while self.sent(kind) < count {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("fewer than {count} `{kind}` requests"));
    }
}

async fn info(State(upstream): State<Arc<Upstream>>, Json(request): Json<Value>) -> Json<Value> {
    let kind = request["type"].as_str().unwrap().to_owned();
    *upstream.sent.lock().entry(kind.clone()).or_default() += 1;
    if upstream.hung.lock().contains(kind.as_str()) {
        std::future::pending::<()>().await;
    }
    let delay = *upstream.delay.lock();
    {
        let mut in_flight = upstream.in_flight.lock();
        in_flight.0 += 1;
        in_flight.1 = in_flight.1.max(in_flight.0);
    }
    tokio::time::sleep(delay).await;
    upstream.in_flight.lock().0 -= 1;
    let context = json!({"funding": "0.0001", "markPx": "60000", "oraclePx": "60000",
        "dayNtlVlm": "10", "openInterest": "1", "prevDayPx": "59000"});
    let spot = json!({
        "tokens": [
            {"index": 0, "name": "USDC", "szDecimals": 8},
            {"index": 1, "name": "PURR", "szDecimals": 0}
        ],
        "universe": [{"index": 0, "name": "PURR/USDC", "tokens": [1, 0]}]
    });
    Json(match kind.as_str() {
        "spotMeta" => spot,
        "spotMetaAndAssetCtxs" => json!([spot, [context]]),
        "perpDexs" => json!([null]),
        "metaAndAssetCtxs" => json!([
            {"collateralToken": 0, "universe": [{"name": "BTC", "szDecimals": 5}]},
            [context]
        ]),
        "l2Book" => json!({"coin": "BTC", "time": 1, "levels": [
            [{"px": "60000", "sz": "1", "n": 1}],
            [{"px": "60001", "sz": "1", "n": 1}]
        ]}),
        "recentTrades" => {
            json!([{"coin": "BTC", "side": "A", "px": "60000", "sz": "1", "time": 1, "tid": 1}])
        }
        "candleSnapshot" => json!([]),
        other => panic!("unexpected request `{other}`"),
    })
}

fn config(hyperliquid_base_url: String) -> Config {
    // Any other venue fails at once.
    let http = || "http://127.0.0.1:1".to_string();
    let ws = || "ws://127.0.0.1:1".to_string();
    Config {
        host: "127.0.0.1".into(),
        port: 0,
        request_timeout_ms: 30_000,
        hyperliquid_base_url,
        hyperliquid_catalog_ttl_ms: 600_000,
        extended_rest_base_url: "http://127.0.0.1:1/api/v1".into(),
        extended_ws_url: ws(),
        lighter_rest_base_url: http(),
        lighter_ws_url: ws(),
        binance_base_url: http(),
        bybit_base_url: http(),
        aster_base_url: http(),
        apex_rest_base_url: "http://127.0.0.1:1/api".into(),
        apex_ws_url: ws(),
        bitfinex_rest_base_url: http(),
        bitfinex_ws_url: ws(),
        kucoin_rest_base_url: http(),
        kucoin_futures_rest_base_url: http(),
        kucoin_ws_url: ws(),
        kucoin_futures_ws_url: ws(),
        nado_gateway_base_url: http(),
        nado_archive_base_url: http(),
        nado_ws_url: ws(),
    }
}

struct Harness {
    upstream: Arc<Upstream>,
    service: CcxtService,
    exchange: Arc<CcxtExchange>,
    server: JoinHandle<()>,
    requests: AtomicUsize,
}

type Statistics = Result<MarketStatsSourceSnapshot, ExchangeError>;

impl Harness {
    /// A service whose Hyperliquid catalog is loaded.
    async fn start() -> Self {
        let upstream = Arc::new(Upstream::default());
        let app = Router::new()
            .route("/info", post(info))
            .with_state(Arc::clone(&upstream));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let service = CcxtService::start(&config(format!("http://{address}"))).unwrap();
        service
            .catalog(Venue::Hyperliquid, CatalogScope::Default)
            .await
            .unwrap();
        let exchange = Arc::new(CcxtExchange::new(Venue::Hyperliquid, service.clone()));
        Self {
            upstream,
            service,
            exchange,
            server,
            requests: AtomicUsize::new(0),
        }
    }

    /// A limit no other request has. Equal pending requests share one call.
    fn limit(&self) -> Option<usize> {
        Some(self.requests.fetch_add(1, Ordering::Relaxed) + 1)
    }

    fn hang(&self, kind: &'static str) {
        self.upstream.hung.lock().insert(kind);
    }

    fn candle(&self) -> JoinHandle<bool> {
        let (exchange, limit) = (Arc::clone(&self.exchange), self.limit());
        tokio::spawn(async move {
            let params = FetchOhlcvParams {
                symbol: "BTC".into(),
                timeframe: Some("1m".into()),
                since: None,
                limit,
                params: json!({}),
            };
            exchange.fetch_ohlcv(params).await.is_ok()
        })
    }

    fn trades(&self) -> JoinHandle<bool> {
        let (exchange, limit) = (Arc::clone(&self.exchange), self.limit());
        tokio::spawn(async move {
            let params = FetchTradesParams {
                symbol: "BTC".into(),
                since: None,
                limit,
                params: json!({}),
            };
            exchange.fetch_trades(params).await.is_ok()
        })
    }

    fn book(&self) -> JoinHandle<bool> {
        let (exchange, limit) = (Arc::clone(&self.exchange), self.limit());
        tokio::spawn(async move {
            let params = FetchOrderBookParams {
                symbol: "BTC".into(),
                limit,
                params: json!({}),
            };
            exchange.fetch_order_book(params).await.is_ok()
        })
    }

    fn statistics(&self) -> JoinHandle<Statistics> {
        let exchange = Arc::clone(&self.exchange);
        tokio::spawn(async move {
            let params = FetchMarketStatsParams {
                params: json!({}),
                open_interest_market_ids: Vec::new(),
                include_bulk: true,
            };
            exchange.fetch_market_stats(params).await
        })
    }

    async fn stop(self) {
        timeout(Duration::from_secs(1), self.service.shutdown())
            .await
            .expect("shutdown must cancel every call")
            .unwrap();
        self.server.abort();
    }
}

async fn prompt(call: JoinHandle<bool>, what: &str) {
    let ok = timeout(PROMPT, call)
        .await
        .unwrap_or_else(|_| panic!("{what} waited for another lane"))
        .unwrap();
    assert!(ok, "{what} failed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscriptions_catalogs_and_statistics_do_not_wait_for_a_hung_rest_call() {
    let h = Harness::start().await;
    h.hang("candleSnapshot");
    let _hung = h.candle();
    h.upstream.wait_sent("candleSnapshot", 1).await;

    let realtime = RealtimeService::new(h.service.clone());
    let topic = RealtimeTopic::from_client_request(
        Some("hyperliquid".into()),
        Some("BTC".into()),
        json!({}),
    )
    .unwrap();
    let subscription = timeout(PROMPT, realtime.subscribe(RealtimeChannel::Trades, topic))
        .await
        .expect("a subscription waited for REST")
        .unwrap();
    drop(subscription);
    let catalog = h.service.catalog(Venue::Hyperliquid, CatalogScope::Default);
    timeout(PROMPT, catalog)
        .await
        .expect("a catalog read waited for REST")
        .unwrap();
    // A cold scope loads beside the hung call. Its three requests are paced.
    let cold = h.service.catalog(Venue::Hyperliquid, CatalogScope::Spot);
    timeout(Duration::from_secs(5), cold)
        .await
        .expect("a cold catalog waited for REST")
        .unwrap();
    let statistics = timeout(Duration::from_secs(5), h.statistics())
        .await
        .expect("statistics waited for REST")
        .unwrap()
        .unwrap();
    assert!(statistics.source_failures.is_empty());
    assert!(!statistics.rows.is_empty());
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn books_do_not_wait_for_a_statistics_poll() {
    let h = Harness::start().await;
    h.hang("metaAndAssetCtxs");
    let loaded = h.upstream.sent("metaAndAssetCtxs");
    let _poll = h.statistics();
    h.upstream.wait_sent("metaAndAssetCtxs", loaded + 1).await;
    for _ in 0..3 {
        prompt(h.book(), "a book").await;
    }
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_calls_let_others_pass_but_only_four_are_in_flight() {
    let h = Harness::start().await;
    h.hang("candleSnapshot");
    let started = Instant::now();
    let _candles: Vec<_> = (0..5).map(|_| h.candle()).collect();
    h.upstream.wait_sent("candleSnapshot", 1).await;
    // The book passes the four candles that wait in front of it: behind just
    // one of them it would take 2.4 s.
    let book = timeout(Duration::from_secs(2), h.book()).await;
    assert!(book.expect("a book waited for hung candles").unwrap());
    assert!(started.elapsed() > Duration::from_secs(1));

    // Candles never take the last call, however many wait.
    h.upstream.wait_sent("candleSnapshot", 3).await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(h.upstream.sent("candleSnapshot"), 3);
    prompt(h.book(), "a book").await;

    h.hang("l2Book");
    let _book = h.book();
    h.upstream.wait_sent("l2Book", 3).await;
    let _trades = h.trades();
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(h.upstream.sent("recentTrades"), 0);
    h.stop().await;
}

/// Each call waits 650 ms for the limiter and 800 ms for the exchange. That is
/// more than a slow call takes, but the exchange is not slow.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn calls_stay_serial_while_the_exchange_answers_within_a_second() {
    let h = Harness::start().await;
    *h.upstream.delay.lock() = Duration::from_millis(800);
    *h.upstream.in_flight.lock() = (0, 0);
    let calls: Vec<_> = (0..3).flat_map(|_| [h.trades(), h.book()]).collect();
    for call in calls {
        assert!(call.await.unwrap());
    }
    assert_eq!(h.upstream.in_flight.lock().1, 1);
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_cancels_every_lane() {
    let h = Harness::start().await;
    h.hang("candleSnapshot");
    let candles = [h.candle(), h.candle()];
    h.upstream.wait_sent("candleSnapshot", 2).await;
    h.hang("metaAndAssetCtxs");
    h.hang("spotMeta");
    let loaded = h.upstream.sent("metaAndAssetCtxs");
    let statistics = h.statistics();
    h.upstream.wait_sent("metaAndAssetCtxs", loaded + 1).await;
    let service = h.service.clone();
    let metadata = h.upstream.sent("spotMeta");
    let cold = tokio::spawn(async move {
        service
            .catalog(Venue::Hyperliquid, CatalogScope::Spot)
            .await
    });
    h.upstream.wait_sent("spotMeta", metadata + 1).await;
    h.stop().await;
    for candle in candles {
        assert!(!candle.await.unwrap());
    }
    assert!(statistics.await.unwrap().is_err());
    assert!(cold.await.unwrap().is_err());
}
