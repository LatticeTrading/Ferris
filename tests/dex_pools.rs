//! DEX pools over a loopback fixture of GeckoTerminal and CoinGecko. The
//! replies were recorded on 2026-12-27 and shortened to the members read.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use axum::{
    extract::State,
    http::{header, HeaderMap, StatusCode, Uri},
    response::{IntoResponse, Response},
    Json, Router,
};
use ferris_market_data_backend::{
    dex_pools::{self, DexPoolsConfig, DexPoolsService},
    exchanges::{
        registry::ExchangeRegistry,
        traits::{ExchangeError, MarketDataExchange},
    },
    models::{
        CcxtOhlcv, CcxtOrderBook, CcxtTrade, ExchangeDataCapabilities, FetchMarketsParams,
        FetchOhlcvParams, FetchOrderBookParams, FetchTradesParams, MarketCatalog,
    },
};
use serde_json::{json, Value};

const SOLANA: &str = "/gt/networks/solana/tokens/So11111111111111111111111111111111111111112/pools";
const SEARCH: &str = "/gt/search/pools";
const HYPE: &str = "/gt/networks/hyperevm/tokens/0x5555555555555555555555555555555555555555/pools";
const AAVE: &str = "/gt/networks/eth/tokens/0x7fc66500c84a76ad7e9c93437bfc5ac33e2ddae9/pools";
const WETH: &str = "/gt/networks/eth/tokens/0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2/pools";
const PEPE: &str = "/gt/networks/eth/tokens/0x6982508145454ce325ddbe47a25d4ec3d2311933/pools";
const LIST: &str = "/cg/coins/list";
const RANKS: &str = "/cg/coins/markets";

macro_rules! fixture {
    ($name:literal) => {
        include_str!(concat!("fixtures/dex_pools/", $name))
    };
}

fn recorded(path: &str) -> Value {
    let text = match path {
        SOLANA => fixture!("solana_token.json"),
        SEARCH => fixture!("solana_search.json"),
        HYPE => fixture!("hype.json"),
        AAVE => fixture!("aave_eth.json"),
        WETH => fixture!("weth.json"),
        // Its pool with WETH is on both pages.
        PEPE => {
            let mut page: Value = serde_json::from_str(fixture!("weth.json")).unwrap();
            page["data"].as_array_mut().unwrap().remove(0);
            return page;
        }
        LIST => fixture!("coins_list.json"),
        RANKS => return json!([]),
        _ => return json!({"data": []}),
    };
    serde_json::from_str(text).unwrap()
}

#[derive(Default)]
struct Upstream {
    /// Path and query in arrival order.
    calls: Mutex<Vec<String>>,
    /// Statuses to answer with instead of the recording, by path.
    forced: Mutex<HashMap<String, StatusCode>>,
    /// Bodies to answer with instead, by path and query.
    bodies: Mutex<HashMap<String, Value>>,
}

impl Upstream {
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    fn paths(&self, under: &str) -> Vec<String> {
        let calls = self.calls().into_iter();
        let paths = calls.map(|call| call.split('?').next().unwrap().to_string());
        paths.filter(|path| path.starts_with(under)).collect()
    }

    fn force(&self, path: &str, status: StatusCode) {
        self.forced.lock().unwrap().insert(path.into(), status);
    }
}

async fn respond(State(upstream): State<Arc<Upstream>>, uri: Uri) -> Response {
    let call = uri.to_string();
    upstream.calls.lock().unwrap().push(call.clone());
    let forced = upstream.forced.lock().unwrap().get(uri.path()).copied();
    match forced {
        Some(StatusCode::TOO_MANY_REQUESTS) => {
            (StatusCode::TOO_MANY_REQUESTS, [(header::RETRY_AFTER, "0")]).into_response()
        }
        Some(status) => status.into_response(),
        None => {
            let body = upstream.bodies.lock().unwrap().get(&call).cloned();
            Json(body.unwrap_or_else(|| recorded(uri.path()))).into_response()
        }
    }
}

/// Lists a coin in units of a thousand, a stock that is called like it, and a
/// market whose class nobody knows.
struct Exchange;

fn market_id(native: &str) -> String {
    json!(["hyperliquid", "perp", null, null, native]).to_string()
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
    async fn fetch_order_book(
        &self,
        _: FetchOrderBookParams,
    ) -> Result<CcxtOrderBook, ExchangeError> {
        none()
    }
    async fn fetch_markets(&self, _: FetchMarketsParams) -> Result<MarketCatalog, ExchangeError> {
        let market = |native: &str, base: &str, class: Option<&str>| {
            serde_json::from_value(json!({
                "exchange": "hyperliquid", "symbol": format!("{base}/USDC:USDC"),
                "base": base, "quote": "USDC", "type": "perp", "assetClass": class,
                "expiry": null, "active": true, "info": {},
                "marketId": market_id(native), "exchangeMarketId": native,
                "category": null, "dex": null, "contractType": null, "settle": "USDC",
                "settlementAssetId": null,
            }))
            .unwrap()
        };
        Ok(MarketCatalog {
            markets: vec![
                market("kPEPE", "KPEPE", Some("crypto")),
                market("xyz:PEPE", "XYZ-PEPE", Some("stock")),
                market("SILENT", "SILENT", None),
                market("NEWCOIN", "NEWCOIN", Some("crypto")),
            ],
            timestamp: 0,
        })
    }
}

struct Harness {
    upstream: Arc<Upstream>,
    base: String,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

fn config() -> DexPoolsConfig {
    DexPoolsConfig {
        failure_backoff: Duration::ZERO,
        request_timeout: Duration::from_secs(2),
        grace: Duration::from_secs(2),
        ..DexPoolsConfig::default()
    }
}

impl Harness {
    async fn start(config: DexPoolsConfig) -> Self {
        let upstream = Arc::new(Upstream::default());
        let mock = Router::new().fallback(respond).with_state(upstream.clone());
        let (upstream_base, upstream_task) = serve(mock).await;
        let mut registry = ExchangeRegistry::new();
        registry.register(Arc::new(Exchange));
        let config = DexPoolsConfig {
            base_url: format!("{upstream_base}/gt"),
            coingecko_base_url: format!("{upstream_base}/cg/"),
            ..config
        };
        let service = DexPoolsService::new(config, Arc::new(registry)).unwrap();
        let (base, task) = serve(dex_pools::router(service)).await;
        Self {
            upstream,
            base,
            tasks: vec![upstream_task, task],
        }
    }

    async fn get(&self, path: &str, expected: StatusCode) -> (Value, HeaderMap) {
        let url = format!("{}/v1/dex/pools/{path}", self.base);
        let response = reqwest::get(url).await.unwrap();
        let (status, headers) = (response.status(), response.headers().clone());
        let value: Value = response.json().await.unwrap();
        assert_eq!(status, expected, "{path}: {value}");
        (value, headers)
    }

    async fn body(&self, path: &str) -> Value {
        self.get(path, StatusCode::OK).await.0
    }

    async fn of_market(&self, native: &str, expected: StatusCode) -> Value {
        let mut url = reqwest::Url::parse("http://x/ANYTHING").unwrap();
        url.query_pairs_mut()
            .append_pair("marketId", &market_id(native));
        let path = format!("ANYTHING?{}", url.query().unwrap());
        self.get(&path, expected).await.0
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

async fn serve(app: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (base, task)
}

fn pairs(body: &Value) -> Vec<&str> {
    let pools = body["pools"].as_array().unwrap().iter();
    pools.map(|pool| pool["pair"].as_str().unwrap()).collect()
}

#[tokio::test]
async fn hype_starts_with_its_largest_pool_and_its_own_price() {
    let harness = Harness::start(config()).await;
    let (body, headers) = harness.get("HYPE", StatusCode::OK).await;
    assert_eq!(headers[header::CACHE_CONTROL], "public, max-age=60");
    assert_eq!(body["source"], "geckoterminal");
    assert_eq!(body["sourceUrl"], "https://www.geckoterminal.com");
    assert_eq!(body["stale"], false);
    assert!(body["fetchedAt"].as_u64().unwrap() > 1_700_000_000_000);
    assert_eq!(body["symbol"], "HYPE");
    assert_eq!(body["geckoId"], "hyperliquid");
    assert_eq!(body["multiplier"], 1.0);
    assert_eq!(body["chainsPending"], json!([]));
    // Upstream names the dollar first, and prices both.
    assert_eq!(
        body["pools"][0],
        json!({
            "chain": "hyperevm",
            "address": "0x6c9a33e3b592c0d65b3ba59355d5be0d38259285",
            "dex": "project-x",
            "pair": "WHYPE/USDC",
            "feePercent": 0.05,
            "priceUsd": 69.1,
            "liquidityUsd": 13735629.1853,
            "volume24h": 11059020.2453294,
            "createdAt": 1758026880000u64,
            "url": "https://www.geckoterminal.com/hyperevm/pools/0x6c9a33e3b592c0d65b3ba59355d5be0d38259285",
        })
    );
    // The pool with KNTQ, which is on no list, is gone. The largest is first.
    assert_eq!(
        pairs(&body),
        [
            "WHYPE/USDC",
            "WHYPE/USDC",
            "WHYPE/USDC",
            "WHYPE/kHYPE",
            "WHYPE/USD₮0"
        ]
    );

    // Everything asked later comes from memory.
    let body = harness.body("hype?minLiquidity=6000000&limit=2").await;
    assert_eq!(body["pools"].as_array().unwrap().len(), 2);
    assert_eq!(harness.upstream.calls().len(), 2);
}

#[tokio::test]
async fn invented_liquidity_is_left_out_of_sol() {
    let harness = Harness::start(config()).await;
    let body = harness.body("SOL").await;
    // Both pages lead with pools that claim a billion dollars, one of them
    // against a token that calls itself `SOL-USDC`.
    assert_eq!(pairs(&body), ["SOL/USDC"; 7]);
    let largest = body["pools"][0]["liquidityUsd"].as_f64().unwrap();
    assert!((1e7..1e8).contains(&largest), "{largest}");
    // The two pages share pools; each is listed once.
    let mut addresses: Vec<_> = body["pools"].as_array().unwrap().iter().collect();
    addresses.dedup_by_key(|pool| pool["address"].clone());
    assert_eq!(addresses.len(), 7);
    let calls = harness.upstream.calls();
    assert_eq!(
        calls[1],
        format!("{SEARCH}?query=SOL+USDC&network=solana&page=1")
    );
    assert_eq!(calls[2], format!("{SOLANA}?page=1"));
}

#[tokio::test]
async fn a_chain_that_waits_for_its_turn_is_named_and_comes_later() {
    // AAVE is on more than five chains. Four requests go at once, the fifth has
    // to wait.
    let harness = Harness::start(DexPoolsConfig {
        grace: Duration::from_millis(500),
        ..config()
    })
    .await;
    let (body, headers) = harness.get("AAVE", StatusCode::OK).await;
    assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
    assert_eq!(body["chainsPending"].as_array().unwrap().len(), 1);
    // Its pools with UNI are gone: that is on no list.
    assert_eq!(
        pairs(&body),
        [
            "AAVE/WETH",
            "AAVE/USDC",
            "AAVE/wstETH",
            "AAVE/ETH",
            "AAVE/USDC",
            "AAVE/WETH"
        ]
    );
    let asked = harness.upstream.paths("/gt");
    assert_eq!(asked.len(), 4);
    assert_eq!(asked[0], AAVE, "its home comes first");

    // Asked again meanwhile, nothing is queued twice.
    let requests = (0..8).map(|_| harness.body("AAVE"));
    for body in futures_util::future::join_all(requests).await {
        assert_eq!(body["chainsPending"].as_array().unwrap().len(), 1);
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(15)).await;
    tokio::time::resume();
    let mut body = harness.body("AAVE").await;
    while body["chainsPending"] != json!([]) {
        body = harness.body("AAVE").await;
    }
    assert_eq!(harness.upstream.paths("/gt").len(), 5);
}

#[tokio::test]
async fn a_market_says_which_coin_and_how_many() {
    let harness = Harness::start(config()).await;
    let body = harness.of_market("kPEPE", StatusCode::OK).await;
    assert_eq!(body["geckoId"], "pepe");
    assert_eq!(body["multiplier"], 1000.0);
    assert_eq!(pairs(&body), ["PEPE/WETH"]);
    assert_eq!(body["pools"][0]["priceUsd"], 0.00000379023811);

    // Neither the stock of that name nor a market of unknown class.
    for native in ["xyz:PEPE", "SILENT"] {
        let body = harness.of_market(native, StatusCode::NOT_FOUND).await;
        assert_eq!(body["code"], "TOKEN_NOT_MAPPED", "{native}");
    }
    assert_eq!(harness.upstream.paths(RANKS).len(), 0);
    let body = harness.of_market("GONE", StatusCode::BAD_REQUEST).await;
    assert_eq!(body["code"], "VALIDATION_ERROR");
    let nowhere = "X?marketId=%5B%22nowhere%22,%22perp%22,null,null,%22X%22%5D";
    let (body, _) = harness.get(nowhere, StatusCode::UNPROCESSABLE_ENTITY).await;
    assert_eq!(body["code"], "INVALID_EXCHANGE");
}

#[tokio::test]
async fn a_coin_without_an_id_is_the_best_ranked_of_its_ticker() {
    let harness = Harness::start(config()).await;
    let page = |number| {
        format!("{RANKS}?vs_currency=usd&order=market_cap_desc&per_page=250&page={number}")
    };
    {
        let mut bodies = harness.upstream.bodies.lock().unwrap();
        bodies.insert(page(1), json!([{"id": "tether", "symbol": "usdt"}]));
        bodies.insert(
            page(2),
            json!([{"id": "pepe", "symbol": "newcoin"}, {"id": "aave", "symbol": "newcoin"}]),
        );
    }
    let body = harness.of_market("NEWCOIN", StatusCode::OK).await;
    assert_eq!(body["geckoId"], "pepe");
    assert_eq!(body["symbol"], "NEWCOIN");
    // The pages after the one that has it are not read.
    assert_eq!(harness.upstream.paths(RANKS).len(), 2);
}

#[tokio::test]
async fn a_pool_with_a_third_token_is_left_out() {
    let harness = Harness::start(config()).await;
    // On its page are one with USDT and WBTC, whose third token has no
    // contract there, and one with PEPE.
    let body = harness.body("ETH").await;
    assert_eq!(pairs(&body), Vec::<&str>::new());
    assert!(body["fetchedAt"].is_u64());
}

#[tokio::test]
async fn a_failure_serves_the_last_pools_and_says_so() {
    let harness = Harness::start(DexPoolsConfig {
        ttl: Duration::ZERO,
        ..config()
    })
    .await;
    harness.body("HYPE").await;
    harness
        .upstream
        .force(HYPE, StatusCode::INTERNAL_SERVER_ERROR);
    let (body, headers) = harness.get("HYPE", StatusCode::OK).await;
    assert_eq!(body["stale"], true);
    assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
    assert_eq!(body["pools"].as_array().unwrap().len(), 5);

    // Nothing to show: the reason.
    let cold = Harness::start(config()).await;
    cold.upstream.force(HYPE, StatusCode::BAD_GATEWAY);
    let (body, _) = cold.get("HYPE", StatusCode::BAD_GATEWAY).await;
    assert_eq!(body["code"], "UPSTREAM_REQUEST_FAILED");
    // One part that fails leaves the others.
    cold.upstream.force(SEARCH, StatusCode::BAD_GATEWAY);
    let body = cold.body("SOL").await;
    assert_eq!(body["chainsFailed"], json!(["solana"]));
    assert_eq!(pairs(&body), ["SOL/USDC"]);
}

#[tokio::test]
async fn a_refusal_stops_the_queue_and_the_chain_stays_pending() {
    let harness = Harness::start(config()).await;
    harness.upstream.force(HYPE, StatusCode::TOO_MANY_REQUESTS);
    let body = harness.body("HYPE").await;
    assert_eq!(body["chainsPending"], json!(["hyperevm"]));
    assert_eq!(body["fetchedAt"], Value::Null);
    harness.body("HYPE").await;
    assert_eq!(harness.upstream.paths("/gt").len(), 1);

    // CoinGecko has no contracts to give: there is nothing to queue.
    let cold = Harness::start(config()).await;
    cold.upstream.force(LIST, StatusCode::TOO_MANY_REQUESTS);
    let (body, headers) = cold.get("HYPE", StatusCode::SERVICE_UNAVAILABLE).await;
    assert_eq!(body["code"], "UPSTREAM_RATE_LIMITED");
    assert_eq!(headers[header::RETRY_AFTER], "60");
}

#[tokio::test]
async fn wrong_requests_and_a_source_switched_off() {
    let harness = Harness::start(config()).await;
    for bad in [
        "limit=0",
        "limit=101",
        "minLiquidity=-1",
        "minLiquidity=x",
        "chain=eth",
    ] {
        let (body, _) = harness
            .get(&format!("HYPE?{bad}"), StatusCode::BAD_REQUEST)
            .await;
        assert_eq!(body["code"], "VALIDATION_ERROR", "{bad}");
    }
    assert!(harness.upstream.calls().is_empty());

    let off = Harness::start(DexPoolsConfig {
        off: true,
        ..config()
    })
    .await;
    let (body, _) = off.get("HYPE", StatusCode::SERVICE_UNAVAILABLE).await;
    assert_eq!(body["code"], "SOURCE_OFF");
}
