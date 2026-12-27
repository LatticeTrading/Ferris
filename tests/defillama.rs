//! DefiLlama proxy coverage over a loopback fixture of `GET /protocols` and
//! `GET /protocol/{slug}`. Payload shapes follow the live API as observed on
//! 2026-11-21, including the per-token series the proxy must drop. The replies
//! behind the chains and the yields are recorded, cut to a few rows
//! (`fixtures/defillama`); one pool there is invented, and says so.

use std::{
    sync::{
        atomic::{AtomicU16, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use axum::{
    extract::{Path, State},
    http::{header, HeaderMap, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use ferris_market_data_backend::defillama::{self, DefiLlamaConfig, DefiLlamaService};
use serde_json::{json, Value};

#[derive(Default)]
struct Upstream {
    /// Request paths in arrival order.
    calls: Mutex<Vec<String>>,
    /// Status every request is answered with; 0 serves the fixtures.
    forced_status: AtomicU16,
    /// The one path that is answered with 500.
    broken_path: Mutex<Option<&'static str>>,
    /// Requests are not answered while a test holds this for writing.
    gate: tokio::sync::RwLock<()>,
}

impl Upstream {
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    async fn respond(&self, path: String, body: Option<Value>) -> Response {
        let broken = *self.broken_path.lock().unwrap() == Some(path.as_str());
        self.calls.lock().unwrap().push(path);
        let _open = self.gate.read().await;
        match self.forced_status.load(Ordering::SeqCst) {
            0 if broken => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
            0 => match body {
                Some(body) => Json(body).into_response(),
                None => (StatusCode::BAD_REQUEST, "Protocol not found").into_response(),
            },
            429 => (
                StatusCode::TOO_MANY_REQUESTS,
                [(header::RETRY_AFTER, "7")],
                "slow down",
            )
                .into_response(),
            status => StatusCode::from_u16(status).unwrap().into_response(),
        }
    }
}

fn protocols_fixture() -> Value {
    json!([
        {
            "id": "4481", "name": "Hyperliquid Bridge", "slug": "hyperliquid-bridge",
            "symbol": "HYPE", "category": "Bridge",
            "chains": ["Hyperliquid L1", "Arbitrum"],
            "logo": "https://icons.llamao.fi/icons/protocols/hyperliquid",
            "url": "https://app.hyperliquid.xyz",
            "tvl": 5632453075.5, "change_1h": -0.26, "change_1d": -1.48, "change_7d": -5.99,
            "mcap": null, "listedAt": 1713225288,
            "parentProtocol": "parent#hyperliquid", "parentProtocolSlug": "hyperliquid",
            "chainTvls": {"Arbitrum": 71705015.7, "Hyperliquid L1": 5560748059.7},
            "tokenBreakdowns": {}, "description": "dropped", "module": "hyperliquid/index.js"
        },
        {
            "id": "7467", "name": "Decibel", "slug": "decibel", "symbol": "-",
            "category": "Derivatives", "chains": ["Aptos"],
            "tvl": 19335113.1, "change_1h": null, "change_1d": 0.5, "change_7d": 2,
            "mcap": null, "listedAt": 1772105985, "chainTvls": {"Aptos": 19335113.1}
        },
        {
            "id": "5000", "name": "Hyperliquid Perps", "slug": "hyperliquid-perps",
            "symbol": "HYPE", "category": "Derivatives", "chains": ["Hyperliquid L1"],
            "tvl": null, "change_1h": null, "change_1d": null, "change_7d": null,
            "mcap": null, "parentProtocolSlug": "hyperliquid", "chainTvls": {}
        },
        {
            "id": "1599", "name": "Aave V3", "slug": "aave-v3", "symbol": "AAVE",
            "category": "Lending", "chains": ["Ethereum", "Arbitrum"],
            "tvl": 14782728846u64, "change_1h": 0.1, "change_1d": 0.2, "change_7d": 0.3,
            "mcap": 1505086015.4, "listedAt": 1648776877, "parentProtocolSlug": "aave",
            "chainTvls": {"Ethereum": 12687163612u64, "Ethereum-borrowed": 9000000000u64}
        },
        {
            // Types DefiLlama does not send today; one such row must not fail the list.
            "id": 9, "name": "Odd", "slug": "odd", "symbol": 5, "category": ["x"],
            "chains": null, "tvl": "12.5", "change_1d": "n/a", "listedAt": "1700000000"
        }
    ])
}

fn hyperliquid_fixture() -> Value {
    let tokens = json!([{"date": 1795132800, "tokens": {"USDC": 1.0, "HYPE": 2.0}}]);
    json!({
        "id": "parent#hyperliquid", "name": "Hyperliquid", "symbol": "HYPE",
        "url": "https://app.hyperliquid.xyz",
        "description": "Hyperliquid is a Layer 1 blockchain.",
        "logo": "https://icons.llamao.fi/icons/protocols/hyperliquid",
        "gecko_id": "hyperliquid", "twitter": "HyperliquidX", "chains": [],
        "isParentProtocol": true, "mcap": 14330495533.7, "treasury": null,
        "otherProtocols": ["Hyperliquid", "Hyperliquid Bridge", "Hyperliquid Perps"],
        "currentChainTvls": {
            "Arbitrum": 71705015, "Hyperliquid L1": 7073603974u64,
            "Hyperliquid L1-borrowed": 371149284, "borrowed": 371149284
        },
        "chainTvls": {
            "Arbitrum": {
                "tvl": [
                    {"date": 1795132800, "totalLiquidityUSD": 70000000},
                    {"date": 1795225295, "totalLiquidityUSD": 71705015}
                ],
                "tokensInUsd": tokens, "tokens": tokens
            },
            "Hyperliquid L1": {
                "tvl": [{"date": 1795225295, "totalLiquidityUSD": 7073603974u64}],
                "tokensInUsd": null, "tokens": null
            },
            "borrowed": {"tvl": [{"date": 1795225295, "totalLiquidityUSD": 371149284}]},
            "Hyperliquid L1-borrowed": {"tvl": [{"date": 1795225295, "totalLiquidityUSD": 371149284}]}
        },
        "tokensInUsd": tokens, "tokens": tokens,
        "tvl": [
            {"date": 1795132800, "totalLiquidityUSD": 7282529073u64},
            {"date": "1795219200", "totalLiquidityUSD": "7156641851"},
            {"date": 1795225295, "totalLiquidityUSD": 7145308990u64},
            {"date": 1795225296, "totalLiquidityUSD": null}
        ]
    })
}

/// A recorded reply of 2026-12-27.
fn recorded(name: &str) -> Value {
    let path = format!(
        "{}/tests/fixtures/defillama/{name}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

/// `GET path`, answered with a recorded reply and noted with its query.
fn replay(path: &'static str, name: &'static str) -> Router<Arc<Upstream>> {
    Router::new().route(
        path,
        get(
            move |State(upstream): State<Arc<Upstream>>, uri: Uri| async move {
                upstream
                    .respond(uri.to_string(), Some(recorded(name)))
                    .await
            },
        ),
    )
}

struct Harness {
    upstream: Arc<Upstream>,
    base: String,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Harness {
    /// `ttl` applies to every cache and to the failure backoff.
    async fn start(ttl: Duration, requests_per_minute: usize) -> Self {
        let upstream = Arc::new(Upstream::default());
        let mock = Router::new()
            .route(
                "/protocols",
                get(|State(upstream): State<Arc<Upstream>>| async move {
                    upstream
                        .respond("/protocols".into(), Some(protocols_fixture()))
                        .await
                }),
            )
            .route(
                "/protocol/:slug",
                get(
                    |State(upstream): State<Arc<Upstream>>, Path(slug): Path<String>| async move {
                        let body = (slug == "hyperliquid").then(hyperliquid_fixture);
                        upstream.respond(format!("/protocol/{slug}"), body).await
                    },
                ),
            )
            .merge(replay("/v2/chains", "chains"))
            .merge(replay("/overview/dexs", "overview_dexs"))
            .merge(replay("/overview/fees", "overview_fees"))
            .merge(replay("/stable/stablecoins", "stablecoins"))
            .merge(replay("/yields/pools", "pools"))
            .merge(replay("/yields/lendBorrow", "lend_borrow"))
            .with_state(upstream.clone());
        let (upstream_base, upstream_task) = serve(mock).await;

        let service = DefiLlamaService::new(DefiLlamaConfig {
            stablecoins_base_url: format!("{upstream_base}/stable"),
            yields_base_url: format!("{upstream_base}/yields"),
            base_url: upstream_base,
            off: false,
            protocols_ttl: ttl,
            protocol_ttl: ttl,
            chains_ttl: ttl,
            yields_ttl: ttl,
            failure_backoff: ttl,
            requests_per_minute,
            request_timeout: Duration::from_secs(2),
        })
        .unwrap();
        let (base, task) = serve(defillama::router(service)).await;
        Self {
            upstream,
            base,
            tasks: vec![upstream_task, task],
        }
    }

    async fn get(&self, path: &str, expected: StatusCode) -> (Value, HeaderMap) {
        let response = reqwest::get(format!("{}{path}", self.base)).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let value: Value = response.json().await.unwrap();
        assert_eq!(status, expected, "{path}: {value}");
        (value, headers)
    }

    async fn body(&self, path: &str) -> Value {
        self.get(path, StatusCode::OK).await.0
    }

    async fn error_code(&self, path: &str, expected: StatusCode) -> String {
        let (value, _) = self.get(path, expected).await;
        value["code"].as_str().unwrap().to_string()
    }

    fn fail_upstream_with(&self, status: u16) {
        self.upstream.forced_status.store(status, Ordering::SeqCst);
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

fn slugs(body: &Value) -> Vec<&str> {
    body["protocols"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["slug"].as_str().unwrap())
        .collect()
}

const CACHED: Duration = Duration::from_secs(3600);

#[tokio::test]
async fn protocol_list_is_slimmed_sorted_filtered_and_cached() {
    let harness = Harness::start(CACHED, 60).await;

    let (all, headers) = harness.get("/v1/defillama/protocols", StatusCode::OK).await;
    assert_eq!(headers[header::CACHE_CONTROL], "public, max-age=300");
    assert_eq!(all["source"], "defillama");
    assert_eq!(all["sourceUrl"], "https://defillama.com");
    assert_eq!(all["stale"], false);
    assert!(all["fetchedAt"].as_u64().unwrap() > 1_700_000_000_000);
    assert_eq!(all["total"], 5);
    // Largest TVL first; the protocol without TVL last.
    assert_eq!(
        slugs(&all),
        [
            "aave-v3",
            "hyperliquid-bridge",
            "decibel",
            "odd",
            "hyperliquid-perps"
        ]
    );

    assert_eq!(
        all["protocols"][1],
        json!({
            "slug": "hyperliquid-bridge",
            "name": "Hyperliquid Bridge",
            "symbol": "HYPE",
            "category": "Bridge",
            "chains": ["Hyperliquid L1", "Arbitrum"],
            "logo": "https://icons.llamao.fi/icons/protocols/hyperliquid",
            "url": "https://app.hyperliquid.xyz",
            "tvl": 5632453075.5,
            "change1h": -0.26,
            "change1d": -1.48,
            "change7d": -5.99,
            "mcap": null,
            "parentSlug": "hyperliquid",
            "listedAt": 1713225288000u64
        })
    );
    // "-" means the protocol has no token.
    assert_eq!(all["protocols"][2]["symbol"], Value::Null);
    assert_eq!(all["protocols"][4]["tvl"], Value::Null);
    // Unexpected field types degrade to null or to the parsed number.
    let odd = &all["protocols"][3];
    assert_eq!(odd["tvl"], 12.5);
    assert_eq!(odd["symbol"], Value::Null);
    assert_eq!(odd["category"], Value::Null);
    assert_eq!(odd["chains"], json!([]));
    assert_eq!(odd["change1d"], Value::Null);
    assert_eq!(odd["listedAt"], 1_700_000_000_000u64);

    let filtered = |query: &'static str| {
        let harness = &harness;
        async move {
            let body = harness
                .body(&format!("/v1/defillama/protocols?{query}"))
                .await;
            let found: Vec<String> = slugs(&body).into_iter().map(String::from).collect();
            (found, body["total"].as_u64().unwrap())
        }
    };
    assert_eq!(
        filtered("category=derivatives").await.0,
        ["decibel", "hyperliquid-perps"]
    );
    assert_eq!(
        filtered("chain=arbitrum").await.0,
        ["aave-v3", "hyperliquid-bridge"]
    );
    assert_eq!(
        filtered("parent=Hyperliquid").await.0,
        ["hyperliquid-bridge", "hyperliquid-perps"]
    );
    assert_eq!(
        filtered("slugs=decibel,%20AAVE-V3,missing").await.0,
        ["aave-v3", "decibel"]
    );
    assert_eq!(
        filtered("category=Derivatives&chain=Aptos").await.0,
        ["decibel"]
    );
    // Search covers name, slug and symbol.
    assert_eq!(
        filtered("search=hyper").await.0,
        ["hyperliquid-bridge", "hyperliquid-perps"]
    );
    assert_eq!(filtered("search=AAVE").await.0, ["aave-v3"]);
    assert_eq!(filtered("search=V3").await.0, ["aave-v3"]);
    assert_eq!(
        filtered("search=hype&category=bridge").await.0,
        ["hyperliquid-bridge"]
    );
    // `total` counts matches before `limit` cuts them.
    assert_eq!(
        filtered("limit=2").await,
        (vec!["aave-v3".into(), "hyperliquid-bridge".into()], 5)
    );
    // An empty filter is no filter.
    assert_eq!(filtered("category=").await.1, 5);

    assert_eq!(harness.upstream.calls(), ["/protocols"]);
}

#[tokio::test]
async fn protocol_tvl_is_projected_and_cached() {
    let harness = Harness::start(CACHED, 60).await;

    // `hyperliquid` is a parent: it appears in the list only as a parent slug.
    let (body, headers) = harness
        .get("/v1/defillama/protocol/Hyperliquid", StatusCode::OK)
        .await;
    assert_eq!(headers[header::CACHE_CONTROL], "public, max-age=300");
    assert_eq!(body["source"], "defillama");
    assert_eq!(
        body["sourceUrl"],
        "https://defillama.com/protocol/hyperliquid"
    );
    assert_eq!(body["stale"], false);
    assert_eq!(
        body["protocol"],
        json!({
            "slug": "hyperliquid",
            "name": "Hyperliquid",
            "symbol": "HYPE",
            "category": null,
            "chains": [],
            "logo": "https://icons.llamao.fi/icons/protocols/hyperliquid",
            "url": "https://app.hyperliquid.xyz",
            "description": "Hyperliquid is a Layer 1 blockchain.",
            "twitter": "HyperliquidX",
            "geckoId": "hyperliquid",
            "methodology": null,
            "mcap": 14330495533.7,
            "parentSlug": null,
            "isParent": true,
            "relatedProtocols": ["Hyperliquid", "Hyperliquid Bridge", "Hyperliquid Perps"]
        })
    );
    // Seconds become milliseconds, numeric strings parse, and the point
    // without a value is dropped.
    assert_eq!(
        body["tvlHistory"],
        json!([
            [1795132800000u64, 7282529073.0],
            [1795219200000u64, 7156641851.0],
            [1795225295000u64, 7145308990.0]
        ])
    );
    assert_eq!(body["tvl"], 7145308990.0);
    // Chains sum to `tvl`; borrowed amounts are reported apart from it.
    assert_eq!(
        body["chainTvls"],
        json!({"Arbitrum": 71705015.0, "Hyperliquid L1": 7073603974.0})
    );
    assert_eq!(
        body["extraTvls"],
        json!({"Hyperliquid L1-borrowed": 371149284.0, "borrowed": 371149284.0})
    );
    assert!(body.get("chainTvlHistory").is_none());
    assert!(!body.to_string().contains("USDC"));

    let with_chains = harness
        .body("/v1/defillama/protocol/hyperliquid?chains=true")
        .await;
    assert_eq!(
        with_chains["chainTvlHistory"],
        json!({
            "Arbitrum": [[1795132800000u64, 70000000.0], [1795225295000u64, 71705015.0]],
            "Hyperliquid L1": [[1795225295000u64, 7073603974.0]]
        })
    );

    // A slug outside the protocol list is answered without asking DefiLlama.
    assert_eq!(
        harness
            .error_code(
                "/v1/defillama/protocol/not-a-protocol",
                StatusCode::NOT_FOUND
            )
            .await,
        "PROTOCOL_NOT_FOUND"
    );
    assert_eq!(
        harness.upstream.calls(),
        ["/protocols", "/protocol/hyperliquid"]
    );

    // Listed, but DefiLlama answers 400 "Protocol not found" for it.
    assert_eq!(
        harness
            .error_code("/v1/defillama/protocol/decibel", StatusCode::NOT_FOUND)
            .await,
        "PROTOCOL_NOT_FOUND"
    );
}

#[tokio::test]
async fn failed_refresh_serves_the_last_good_value_as_stale() {
    // No TTL: every request refreshes.
    let harness = Harness::start(Duration::ZERO, 1_000).await;
    // The protocol request refreshes the list too, so the list is read last.
    let protocol = harness.body("/v1/defillama/protocol/hyperliquid").await;
    let list = harness.body("/v1/defillama/protocols").await;

    harness.fail_upstream_with(500);
    let stale_list = harness.body("/v1/defillama/protocols").await;
    assert_eq!(stale_list["stale"], true);
    assert_eq!(stale_list["fetchedAt"], list["fetchedAt"]);
    assert_eq!(stale_list["protocols"], list["protocols"]);
    let stale_protocol = harness.body("/v1/defillama/protocol/hyperliquid").await;
    assert_eq!(stale_protocol["stale"], true);
    assert_eq!(stale_protocol["fetchedAt"], protocol["fetchedAt"]);
    assert_eq!(stale_protocol["tvlHistory"], protocol["tvlHistory"]);

    harness.fail_upstream_with(0);
    assert_eq!(
        harness.body("/v1/defillama/protocols").await["stale"],
        false
    );
    assert_eq!(
        harness.body("/v1/defillama/protocol/hyperliquid").await["stale"],
        false
    );
}

#[tokio::test]
async fn expired_values_are_served_early_and_refreshed_once() {
    let harness = Harness::start(CACHED, 60).await;
    let path = "/v1/defillama/protocol/hyperliquid";
    let first = harness.body(path).await;
    let advance = |seconds| async move {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(seconds)).await;
        tokio::time::resume();
    };
    advance(3601).await;

    let gate = harness.upstream.gate.write().await;
    let requests = (0..20).map(|_| harness.get(path, StatusCode::OK));
    for (body, headers) in futures_util::future::join_all(requests).await {
        assert_eq!(body["stale"], true);
        assert_eq!(body["fetchedAt"], first["fetchedAt"]);
        assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
    }
    drop(gate);
    while harness.body(path).await["stale"] == true {}
    // The list and the protocol, each read twice.
    let calls = harness.upstream.calls();
    assert_eq!(calls.len(), 4, "{calls:?}");

    // Six hours is the limit here, below ten TTLs.
    advance(6 * 3600 + 1).await;
    let gate = harness.upstream.gate.write().await;
    let waiting = harness.body("/v1/defillama/protocols");
    assert!(tokio::time::timeout(Duration::from_millis(600), waiting)
        .await
        .is_err());
    drop(gate);
    let body = harness.body("/v1/defillama/protocols").await;
    assert_eq!(body["stale"], false);
    assert_eq!(harness.upstream.calls().len(), 5);
}

#[tokio::test]
async fn upstream_failures_without_a_cached_value_are_reported() {
    let harness = Harness::start(Duration::ZERO, 1_000).await;

    harness.fail_upstream_with(500);
    assert_eq!(
        harness
            .error_code("/v1/defillama/protocols", StatusCode::BAD_GATEWAY)
            .await,
        "UPSTREAM_REQUEST_FAILED"
    );
    // The protocol list gates every protocol request.
    assert_eq!(
        harness
            .error_code(
                "/v1/defillama/protocol/hyperliquid",
                StatusCode::BAD_GATEWAY
            )
            .await,
        "UPSTREAM_REQUEST_FAILED"
    );

    harness.fail_upstream_with(402);
    let (paid, _) = harness
        .get("/v1/defillama/protocols", StatusCode::BAD_GATEWAY)
        .await;
    assert!(paid["message"].as_str().unwrap().contains("paid API plan"));
    // The upstream address is configuration and stays out of error messages.
    assert!(!paid["message"].as_str().unwrap().contains("127.0.0.1"));
}

#[tokio::test]
async fn upstream_rate_limit_is_reported_with_its_retry_after() {
    let harness = Harness::start(CACHED, 60).await;
    harness.fail_upstream_with(429);

    let (body, headers) = harness
        .get("/v1/defillama/protocols", StatusCode::SERVICE_UNAVAILABLE)
        .await;
    assert_eq!(body["code"], "UPSTREAM_RATE_LIMITED");
    assert_eq!(headers[header::RETRY_AFTER], "7");

    // The failure is held for the backoff: recovery upstream is not seen yet,
    // and no second request was made.
    harness.fail_upstream_with(0);
    harness
        .get("/v1/defillama/protocols", StatusCode::SERVICE_UNAVAILABLE)
        .await;
    assert_eq!(harness.upstream.calls(), ["/protocols"]);
}

#[tokio::test]
async fn request_budget_caps_upstream_calls() {
    // One upstream request per minute, and no TTL.
    let harness = Harness::start(Duration::ZERO, 1).await;

    assert_eq!(
        harness.body("/v1/defillama/protocols").await["stale"],
        false
    );
    // The refresh is refused locally; the cached list is served as stale.
    assert_eq!(harness.body("/v1/defillama/protocols").await["stale"], true);
    // Nothing cached for the protocol, so the refusal is the answer.
    let (body, headers) = harness
        .get(
            "/v1/defillama/protocol/hyperliquid",
            StatusCode::SERVICE_UNAVAILABLE,
        )
        .await;
    assert_eq!(body["code"], "UPSTREAM_RATE_LIMITED");
    let retry_after: u64 = headers[header::RETRY_AFTER]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!((1..=60).contains(&retry_after), "{retry_after}");

    assert_eq!(harness.upstream.calls(), ["/protocols"]);
}

#[tokio::test]
async fn invalid_queries_are_rejected_before_any_upstream_call() {
    let harness = Harness::start(CACHED, 60).await;
    for path in [
        "/v1/defillama/protocols?limit=0",
        "/v1/defillama/protocols?limit=10001",
        "/v1/defillama/protocols?limit=many",
        "/v1/defillama/protocols?categories=Derivatives",
        "/v1/defillama/protocol/hyperliquid?chains=yes",
        "/v1/defillama/protocol/%20",
        "/v1/defillama/chains?limit=0",
        "/v1/defillama/chains?limit=501",
        "/v1/defillama/chains?chain=Solana",
        "/v1/defillama/yields?asset=DOGE",
        "/v1/defillama/yields?coin=ETH",
    ] {
        assert_eq!(
            harness.error_code(path, StatusCode::BAD_REQUEST).await,
            "VALIDATION_ERROR",
            "{path}"
        );
    }
    assert!(harness.upstream.calls().is_empty());
}

const CHAIN_CALLS: [&str; 4] = [
    "/overview/dexs?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true",
    "/overview/fees?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true",
    "/stable/stablecoins?includePrices=true",
    "/v2/chains",
];

fn chain<'a>(body: &'a Value, name: &str) -> &'a Value {
    let mut chains = body["chains"].as_array().unwrap().iter();
    chains.find(|chain| chain["name"] == name).unwrap()
}

#[tokio::test]
async fn chains_are_added_up_from_four_replies() {
    let harness = Harness::start(CACHED, 60).await;
    let (body, headers) = harness.get("/v1/defillama/chains", StatusCode::OK).await;
    assert_eq!(headers[header::CACHE_CONTROL], "public, max-age=300");
    assert_eq!(body["source"], "defillama");
    assert_eq!(body["sourceUrl"], "https://defillama.com/chains");
    assert_eq!(body["stale"], false);
    assert_eq!(body["failed"], json!([]));

    // Largest first, without `Binance` and `Optimism`, the second names of
    // two chains that are there.
    let names: Vec<&str> = body["chains"]
        .as_array()
        .unwrap()
        .iter()
        .map(|chain| chain["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "Ethereum",
            "Solana",
            "BSC",
            "Hyperliquid L1",
            "Avalanche",
            "OP Mainnet",
            "X Layer",
            "Moonbeam"
        ]
    );
    assert_eq!(body["total"], 8);

    let solana = chain(&body, "Solana");
    assert_eq!(solana["symbol"], "SOL");
    assert_eq!(solana["geckoId"], "solana");
    assert_eq!(solana["tvl"], 4094905632.6606984);
    assert_eq!(solana["dexVolume24h"], 378_671_889.0);
    assert_eq!(solana["dexVolume30d"], 10_620_338_952.0);
    // The chain's own fees stand apart, and a protocol whose fees another row
    // has is not counted.
    assert_eq!(solana["appFees24h"], 1_252_450.0);
    assert_eq!(solana["chainFees24h"], 273_881.0);
    // Dollars only: the euros on Solana are no part of it.
    assert_eq!(solana["stablecoins"], 1838337965.8033323);

    // `hyperliquid`, `optimism`, `xlayer` and `avax` in the overviews. A
    // volume counted twice is left out.
    let volume = |name| chain(&body, name)["dexVolume24h"].as_f64().unwrap();
    assert_eq!(volume("Hyperliquid L1"), 65_420_010.0);
    assert_eq!(volume("OP Mainnet"), 4_794_954.0);
    assert_eq!(volume("X Layer"), 6_018_149.0);
    assert_eq!(volume("Avalanche"), 19_317_456.0);

    // One coin on BSC has no figure of last week: it is in the supply, and
    // doesn't pass for growth.
    let bsc = chain(&body, "BSC");
    let supply = bsc["stablecoins"].as_f64().unwrap();
    assert!((supply - 9_566_737_636.4).abs() < 1.0, "{supply}");
    let change = bsc["stablecoinsChange7d"].as_f64().unwrap();
    assert!((change + 1.5138).abs() < 0.0001, "{change}");

    // Not known is null; a supply of 0 is known, its change is not.
    let moonbeam = chain(&body, "Moonbeam");
    assert_eq!(moonbeam["tvl"], 0.0);
    assert_eq!(moonbeam["dexVolume24h"], Value::Null);
    assert_eq!(moonbeam["appFees24h"], Value::Null);
    assert_eq!(moonbeam["stablecoins"], 0.0);
    assert_eq!(moonbeam["stablecoinsChange7d"], Value::Null);

    let first = harness.body("/v1/defillama/chains?limit=1").await;
    assert_eq!(first["total"], 8);
    assert_eq!(first["chains"], json!([body["chains"][0]]));
    let mut calls = harness.upstream.calls();
    calls.sort();
    assert_eq!(calls, CHAIN_CALLS);
}

#[tokio::test]
async fn a_failed_part_of_the_chains_is_null_and_named_until_it_was_read_once() {
    let harness = Harness::start(Duration::ZERO, 1_000).await;
    let broken = |path| *harness.upstream.broken_path.lock().unwrap() = path;

    broken(Some(CHAIN_CALLS[1]));
    let (body, headers) = harness.get("/v1/defillama/chains", StatusCode::OK).await;
    assert_eq!(body["failed"], json!(["fees"]));
    assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
    let solana = chain(&body, "Solana");
    assert_eq!(solana["appFees24h"], Value::Null);
    assert_eq!(solana["chainFees24h"], Value::Null);
    assert_eq!(solana["dexVolume24h"], 378_671_889.0);

    // Read once, a part that fails keeps its last figures.
    broken(None);
    let good = harness.body("/v1/defillama/chains").await;
    assert_eq!(
        (&good["stale"], &good["failed"]),
        (&json!(false), &json!([]))
    );
    broken(Some(CHAIN_CALLS[2]));
    let stale = harness.body("/v1/defillama/chains").await;
    assert_eq!(
        (&stale["stale"], &stale["failed"]),
        (&json!(true), &json!([]))
    );
    assert_eq!(stale["chains"], good["chains"]);
}

#[tokio::test]
async fn without_the_list_of_chains_there_is_no_reply() {
    let harness = Harness::start(Duration::ZERO, 1_000).await;
    *harness.upstream.broken_path.lock().unwrap() = Some("/v2/chains");
    assert_eq!(
        harness
            .error_code("/v1/defillama/chains", StatusCode::BAD_GATEWAY)
            .await,
        "UPSTREAM_REQUEST_FAILED"
    );
    harness.fail_upstream_with(429);
    let (body, headers) = harness
        .get("/v1/defillama/chains", StatusCode::SERVICE_UNAVAILABLE)
        .await;
    assert_eq!(body["code"], "UPSTREAM_RATE_LIMITED");
    assert_eq!(headers[header::RETRY_AFTER], "7");
}

#[tokio::test]
async fn a_source_that_is_off_is_not_asked() {
    let service = DefiLlamaService::new(DefiLlamaConfig {
        off: true,
        base_url: "http://127.0.0.1:1".into(),
        ..DefiLlamaConfig::default()
    })
    .unwrap();
    let (base, task) = serve(defillama::router(service)).await;
    for route in ["protocols", "protocol/aave", "chains", "yields"] {
        let response = reqwest::get(format!("{base}/v1/defillama/{route}"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["code"], "SOURCE_OFF", "{route}");
    }
    task.abort();
}

/// Five requests to the real API: the four replies, and what DefiLlama itself
/// adds up for Solana.
#[tokio::test]
#[ignore = "calls the public DefiLlama API; run with: cargo test --test defillama live_chains -- --ignored --nocapture"]
async fn live_chains_match_defillamas_own_page() {
    let service = DefiLlamaService::new(DefiLlamaConfig::default()).unwrap();
    let (base, task) = serve(defillama::router(service)).await;
    let get = |url: String| async move {
        let response = reqwest::get(url).await.unwrap();
        response.json::<Value>().await.unwrap()
    };
    let body = get(format!("{base}/v1/defillama/chains")).await;
    let own = get(
        "https://api.llama.fi/overview/dexs/Solana?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true"
            .into(),
    )
    .await;
    let solana = chain(&body, "Solana");
    println!(
        "{solana}\nDefiLlama: {} {}",
        own["total24h"], own["total30d"]
    );
    for (ours, theirs) in [("dexVolume24h", "total24h"), ("dexVolume30d", "total30d")] {
        let (ours, theirs) = (
            solana[ours].as_f64().unwrap(),
            own[theirs].as_f64().unwrap(),
        );
        assert!((ours / theirs - 1.0).abs() < 1e-6, "{ours} vs {theirs}");
    }
    assert_eq!(body["failed"], json!([]));
    task.abort();
}

/// Project, symbol and pool of each rate, which name it in the fixture.
fn rates(body: &Value) -> Vec<[&str; 3]> {
    let rows = body["yields"].as_array().unwrap().iter();
    rows.map(|row| ["project", "symbol", "poolMeta"].map(|name| row[name].as_str().unwrap_or("")))
        .collect()
}

fn rate<'a>(body: &'a Value, id: &str) -> &'a Value {
    let mut rows = body["yields"].as_array().unwrap().iter();
    rows.find(|row| row["id"] == id).unwrap()
}

const AAVE_USDC: &str = "aa70268e-4b52-42bf-a116-608b370f9501";
const FLUID_USDC: &str = "4438dabc-7f0c-430b-8136-2722711ae663";
const FLUID_ETH_FOR_USDC: &str = "cbb9fc26-2b9e-436a-95d0-c75e2c0f5869";
const AAVE_V4_CBBTC: &str = "8ffd620d-343f-4d62-8801-cb3ab1b38a1d";

#[tokio::test]
async fn yields_are_the_listed_pools_with_what_borrowing_costs() {
    let harness = Harness::start(CACHED, 60).await;
    let (body, headers) = harness.get("/v1/defillama/yields", StatusCode::OK).await;
    assert_eq!(headers[header::CACHE_CONTROL], "public, max-age=300");
    assert_eq!(body["sourceUrl"], "https://defillama.com/yields");
    assert_eq!(
        (&body["stale"], &body["failed"]),
        (&json!(false), &json!([]))
    );

    // The highest rate first. Not there: the smaller of two BUIDL pools, Aave's
    // Umbrella, a market below the size, a pool of two coins, a token lent as
    // collateral, and Morpho's isolated markets.
    assert_eq!(
        rates(&body),
        [
            ["maple", "USDC", "Syrup USDC"],
            ["jito-liquid-staking", "JITOSOL", ""],
            ["fluid-lending", "USDC", ""],
            ["jupiter-lend", "USDC", "Earn"],
            ["aave-v3", "USDT0", ""],
            ["morpho-blue", "STEAKUSDC", ""],
            ["blackrock-buidl", "BUIDL", "Institutional"],
            ["sky-lending", "SUSDS", ""],
            ["aave-v3", "USDC", ""],
            ["fluid-lending", "ETH", ""],
            ["lido", "STETH", ""],
            ["kinetiq-khype", "KHYPE", ""],
            ["aave-v3", "WETH", "Prime Instance"],
            ["aave-v3", "WETH", ""],
            ["kamino-lend", "CBBTC", "SOL/BTC Market"],
            ["aave-v4", "CBBTC", "Core"],
        ]
    );

    let mut lido = rate(&body, "747c1d2a-c668-4682-b9f9-296708a3dd90").clone();
    let apr = lido["apr"].take().as_f64().unwrap();
    assert!((apr - 2.24564).abs() < 1e-4, "{apr}");
    assert_eq!(
        lido,
        json!({
            "id": "747c1d2a-c668-4682-b9f9-296708a3dd90", "asset": "ETH", "kind": "staking",
            "project": "lido", "chain": "Ethereum", "symbol": "STETH", "poolMeta": null,
            "apy": 2.27104, "apyReward": null, "apr": null, "apyMean30d": 2.78729,
            "borrowApy": null, "borrowApr": null, "sizeUsd": 15269227683.0
        })
    );

    // What is supplied to a market, not the 352M nobody has borrowed.
    let aave = rate(&body, AAVE_USDC);
    assert_eq!(
        (&aave["kind"], &aave["asset"]),
        (&json!("lending"), &json!("USD"))
    );
    assert_eq!(aave["sizeUsd"], 2721624488.0);
    assert_eq!(aave["borrowApy"], 4.57996);
    let borrow_apr = aave["borrowApr"].as_f64().unwrap();
    assert!((borrow_apr - 4.47819).abs() < 1e-4, "{borrow_apr}");
    // Not in /lendBorrow: Fluid gives its deposits, Aave v4 only what is left.
    assert_eq!(rate(&body, FLUID_USDC)["sizeUsd"], 130613970.0);
    assert_eq!(rate(&body, AAVE_V4_CBBTC)["sizeUsd"], Value::Null);
    // The cost of borrowing dollars against ETH is none of borrowing ETH.
    let fluid = rate(&body, FLUID_ETH_FOR_USDC);
    assert_eq!(
        (&fluid["asset"], &fluid["borrowApy"]),
        (&json!("ETH"), &Value::Null)
    );

    let bitcoin = harness.body("/v1/defillama/yields?asset=btc").await;
    assert_eq!(
        rates(&bitcoin),
        [
            ["kamino-lend", "CBBTC", "SOL/BTC Market"],
            ["aave-v4", "CBBTC", "Core"]
        ]
    );
    let mut calls = harness.upstream.calls();
    calls.sort();
    assert_eq!(calls, ["/yields/lendBorrow", "/yields/pools"]);
}

#[tokio::test]
async fn yields_are_served_without_the_borrow_rates() {
    let harness = Harness::start(CACHED, 60).await;
    *harness.upstream.broken_path.lock().unwrap() = Some("/yields/lendBorrow");
    let body = harness.body("/v1/defillama/yields").await;
    assert_eq!(body["failed"], json!(["borrow"]));
    let aave = rate(&body, AAVE_USDC);
    assert_eq!(aave["apy"], 3.58941);
    assert_eq!(aave["borrowApy"], Value::Null);
    // What is left to borrow does not pass for the size.
    assert_eq!(aave["sizeUsd"], Value::Null);
    assert_eq!(rate(&body, FLUID_USDC)["sizeUsd"], 130613970.0);
}

/// Two requests to the real API.
#[tokio::test]
#[ignore = "calls the public DefiLlama API; run with: cargo test --test defillama live_yields -- --ignored --nocapture"]
async fn live_yields_list_lido_and_every_kind() {
    let service = DefiLlamaService::new(DefiLlamaConfig::default()).unwrap();
    let (base, task) = serve(defillama::router(service)).await;
    let get = |query: &'static str| {
        let url = format!("{base}/v1/defillama/yields{query}");
        async move {
            let response = reqwest::get(url).await.unwrap();
            response.json::<Value>().await.unwrap()
        }
    };
    let ether = get("?asset=ETH").await;
    let lido = rate(&ether, "747c1d2a-c668-4682-b9f9-296708a3dd90");
    println!("{lido}");
    let apy = lido["apy"].as_f64().unwrap();
    assert!((1.0..5.0).contains(&apy), "{apy}");

    let all = get("").await;
    assert_eq!(all["failed"], json!([]));
    let rows = all["yields"].as_array().unwrap();
    let count = |name: &str, value: &str| rows.iter().filter(|row| row[name] == value).count();
    let kinds = ["staking", "lending", "savings", "vault"].map(|kind| count("kind", kind));
    let assets = ["ETH", "BTC", "SOL", "HYPE", "USD"].map(|asset| count("asset", asset));
    println!("{} rows, kinds {kinds:?}, assets {assets:?}", rows.len());
    assert!(kinds.iter().chain(&assets).all(|count| *count > 0));
    task.abort();
}

/// Three requests to the real API: the list, a parent protocol, and the
/// largest protocol payload known (`aave-v3`, about 31 MB upstream).
#[tokio::test]
#[ignore = "calls the public DefiLlama API; run with: cargo test --test defillama -- --ignored --nocapture"]
async fn live_defillama_payloads_are_projected() {
    let service = DefiLlamaService::new(DefiLlamaConfig::default()).unwrap();
    let (base, task) = serve(defillama::router(service)).await;
    let fetch = |path: &'static str| {
        let url = format!("{base}{path}");
        async move {
            let started = std::time::Instant::now();
            let response = reqwest::get(url).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            let bytes = response.bytes().await.unwrap();
            println!("{path}: {} bytes in {:?}", bytes.len(), started.elapsed());
            serde_json::from_slice::<Value>(&bytes).unwrap()
        }
    };

    let perps = fetch("/v1/defillama/protocols?category=Derivatives").await;
    assert!(perps["total"].as_u64().unwrap() > 100);
    assert!(perps["protocols"][0]["tvl"].as_f64().unwrap() > 0.0);

    let hyperliquid = fetch("/v1/defillama/protocol/hyperliquid?chains=true").await;
    assert_eq!(hyperliquid["protocol"]["isParent"], true);
    let history = hyperliquid["tvlHistory"].as_array().unwrap();
    assert!(history.len() > 1_000);
    // The chains of the latest snapshot add up to the headline TVL.
    let by_chain: f64 = hyperliquid["chainTvls"]
        .as_object()
        .unwrap()
        .values()
        .map(|usd| usd.as_f64().unwrap())
        .sum();
    let tvl = hyperliquid["tvl"].as_f64().unwrap();
    assert!((by_chain - tvl).abs() / tvl < 0.01, "{by_chain} vs {tvl}");
    println!(
        "hyperliquid: tvl {tvl}, {} points, chains {:?}, extras {:?}",
        history.len(),
        hyperliquid["chainTvls"],
        hyperliquid["extraTvls"]
    );

    let aave = fetch("/v1/defillama/protocol/aave-v3").await;
    assert!(aave["tvlHistory"].as_array().unwrap().len() > 1_000);
    fetch("/v1/defillama/protocol/aave-v3").await;
    task.abort();
}
