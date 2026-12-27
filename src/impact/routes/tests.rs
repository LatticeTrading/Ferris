use super::*;
use crate::{
    exchanges::traits::MarketDataExchange,
    models::{
        CcxtOhlcv, CcxtOrderBook, CcxtTrade, ExchangeDataCapabilities, FetchMarketsParams,
        FetchOhlcvParams, FetchOrderBookParams, FetchTradesParams, MarketCatalog,
    },
    orderbook::BookPolicy,
};
use async_trait::async_trait;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Quotes 99 and 101 for every symbol but a few.
#[derive(Default)]
struct Exchange {
    calls: AtomicUsize,
    running: AtomicUsize,
    most: AtomicUsize,
    /// From this call on it refuses.
    fails_from: Option<usize>,
}

fn none<T>() -> Result<T, ExchangeError> {
    Err(ExchangeError::UnsupportedFeature("test".into()))
}

#[async_trait]
impl MarketDataExchange for Exchange {
    fn id(&self) -> &'static str {
        "hyperliquid"
    }
    fn capabilities(&self) -> ExchangeDataCapabilities {
        ExchangeDataCapabilities::unsupported()
    }
    async fn fetch_trades(&self, _: FetchTradesParams) -> Result<Vec<CcxtTrade>, ExchangeError> {
        none()
    }
    async fn fetch_ohlcv(&self, _: FetchOhlcvParams) -> Result<Vec<CcxtOhlcv>, ExchangeError> {
        none()
    }
    async fn fetch_markets(&self, _: FetchMarketsParams) -> Result<MarketCatalog, ExchangeError> {
        none()
    }
    async fn fetch_order_book(
        &self,
        request: FetchOrderBookParams,
    ) -> Result<CcxtOrderBook, ExchangeError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let running = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(running, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(100)).await;
        self.running.fetch_sub(1, Ordering::SeqCst);
        if self.fails_from.is_some_and(|from| call >= from) {
            return Err(ExchangeError::UpstreamRequest("secret detail".into()));
        }
        let asks = match request.symbol.as_str() {
            "GONE" => return Err(ExchangeError::BadSymbol("GONE".into())),
            "HANGS" => std::future::pending().await,
            "NO ASKS" => vec![],
            _ => vec![(101.0, 60.0)],
        };
        Ok(CcxtOrderBook {
            symbol: Some("X/USDC:USDC".into()),
            bids: vec![(99.0, 1_000.0)],
            asks,
            ..Default::default()
        }
        .with_policy(BookPolicy::base("X", "test")))
    }
}

fn start(exchange: Exchange) -> (Arc<Exchange>, Arc<Routes>) {
    let exchange = Arc::new(exchange);
    let mut registry = ExchangeRegistry::new();
    registry.register(exchange.clone());
    (exchange, Arc::new(Routes::new(Arc::new(registry))))
}

/// Straight to the handler: a socket would let the paused clock run on.
async fn answer(routes: &Arc<Routes>, body: Value) -> Value {
    let request = Json(serde_json::from_value(body).unwrap());
    let answer = fetch_impact(State(routes.clone()), Ok(Query(NoQuery {})), Ok(request)).await;
    let Ok(Json(answer)) = answer else {
        panic!("refused");
    };
    serde_json::to_value(answer).unwrap()
}

fn markets(symbols: &[&str]) -> Value {
    let markets: Vec<_> = symbols
        .iter()
        .map(|symbol| json!({"exchange": "Hyperliquid", "symbol": symbol}))
        .collect();
    json!({"markets": markets})
}

async fn costs(routes: &Arc<Routes>, symbols: &[&str]) -> Vec<Value> {
    answer(routes, markets(symbols)).await["markets"]
        .as_array()
        .unwrap()
        .clone()
}

#[tokio::test(start_paused = true)]
async fn markets_answer_in_order_and_fail_alone() {
    let (_, app) = start(Exchange::default());
    let body = answer(&app, markets(&["GONE", "A", "HANGS", "NO ASKS"])).await;
    assert_eq!(
        body["sizesUsd"],
        json!([1000.0, 5000.0, 10000.0, 25000.0, 50000.0, 100000.0])
    );
    let rows = body["markets"].as_array().unwrap();
    let a = &rows[1];
    assert_eq!(a["exchange"], "hyperliquid");
    assert_eq!(a["symbol"], "A");
    assert_eq!(a["mid"], 100.0);
    assert_eq!(a["buyBps"], json!([100.0, 100.0, null, null, null, null]));
    assert_eq!(
        a["sellBps"],
        json!([100.0, 100.0, 100.0, 100.0, 100.0, 100.0])
    );
    assert_eq!(a["source"], "Hyperliquid");
    assert_eq!(a["sourceUrl"], "https://api.hyperliquid.xyz/info");
    assert!(a["fetchedAt"].is_u64());
    assert_eq!((&a["stale"], &a["error"]), (&json!(false), &Value::Null));
    for (row, symbol, error) in [
        (0, "GONE", "Unknown market"),
        (2, "HANGS", "Order book did not arrive in time"),
        (3, "NO ASKS", "Order book has no asks"),
    ] {
        let row = &rows[row];
        assert_eq!(
            (&row["symbol"], &row["error"]),
            (&json!(symbol), &json!(error))
        );
        for missing in ["mid", "buyBps", "sellBps", "fetchedAt"] {
            assert_eq!(row[missing], Value::Null, "{symbol} {missing}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_market_is_read_once_in_two_minutes_and_few_side_by_side() {
    let (exchange, app) = start(Exchange::default());
    let symbols: Vec<String> = (0..50).map(|market| format!("M{market}")).collect();
    let symbols: Vec<&str> = symbols.iter().map(String::as_str).collect();
    costs(&app, &symbols).await;
    assert_eq!(exchange.calls.load(Ordering::SeqCst), 50);
    assert_eq!(exchange.most.load(Ordering::SeqCst), PER_EXCHANGE);
    costs(&app, &symbols).await;
    assert_eq!(exchange.calls.load(Ordering::SeqCst), 50);
    tokio::time::advance(Duration::from_secs(121)).await;
    costs(&app, &["M0", "M0"]).await;
    assert_eq!(exchange.calls.load(Ordering::SeqCst), 51);
}

#[tokio::test(start_paused = true)]
async fn an_old_cost_is_marked_and_not_kept_for_long() {
    let (_, app) = start(Exchange {
        fails_from: Some(1),
        ..Default::default()
    });
    let first = costs(&app, &["A"]).await.remove(0);
    tokio::time::advance(Duration::from_secs(130)).await;
    let old = costs(&app, &["A"]).await.remove(0);
    assert_eq!(old["stale"], true);
    assert_eq!(old["fetchedAt"], first["fetchedAt"]);
    assert_eq!(old["buyBps"], first["buyBps"]);
    tokio::time::advance(Duration::from_secs(600)).await;
    let gone = costs(&app, &["A"]).await.remove(0);
    assert_eq!(gone["error"], "Order book unavailable");
    assert_eq!(gone["buyBps"], Value::Null);
}

#[tokio::test]
async fn requests_that_make_no_sense_are_refused() {
    let (exchange, routes) = start(Exchange::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let app = router(routes.registry.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let post_to = |path: &str, body: Value| {
        let request = reqwest::Client::new().post(format!("{base}{path}"));
        async move {
            let response = request.json(&body).send().await.unwrap();
            let status = response.status().as_u16();
            (status, response.json::<Value>().await.unwrap())
        }
    };
    let too_many = markets(&["A"; 51]);
    for (path, body) in [
        ("/v1/fetchImpact", too_many),
        ("/v1/fetchImpact", markets(&[])),
        ("/v1/fetchImpact", markets(&[" "])),
        ("/v1/fetchImpact", json!({})),
        ("/v1/fetchImpact", json!({"markets": [], "sizes": [1]})),
        (
            "/v1/fetchImpact",
            json!({"markets": [{"exchange": "hyperliquid", "symbol": "A", "limit": 5}]}),
        ),
        (
            "/v1/fetchImpact",
            json!({"markets": [{"exchange": "hyperliquid", "symbol": "A", "params": []}]}),
        ),
        ("/v1/fetchImpact?size=1", markets(&["A"])),
    ] {
        let (status, answer) = post_to(path, body.clone()).await;
        assert_eq!(status, 400, "{path} {body}");
        assert_eq!(answer["code"], "VALIDATION_ERROR");
    }
    let unknown = json!({"markets": [{"exchange": "perpl", "symbol": "A"}]});
    let (status, answer) = post_to("/v1/fetchImpact", unknown).await;
    assert_eq!(status, 422);
    assert_eq!(answer["code"], "INVALID_EXCHANGE");
    assert_eq!(exchange.calls.load(Ordering::SeqCst), 0);
    server.abort();
}
