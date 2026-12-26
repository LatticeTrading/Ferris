//! DefiLlama proxy coverage over a loopback fixture of `GET /protocols` and
//! `GET /protocol/{slug}`. Payload shapes follow the live API as observed on
//! 2026-11-21, including the per-token series the proxy must drop.

use std::{
    sync::{
        atomic::{AtomicU16, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use axum::{
    extract::{Path, State},
    http::{header, HeaderMap, StatusCode},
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
    /// Requests are not answered while a test holds this for writing.
    gate: tokio::sync::RwLock<()>,
}

impl Upstream {
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    async fn respond(&self, path: String, body: Option<Value>) -> Response {
        self.calls.lock().unwrap().push(path);
        let _open = self.gate.read().await;
        match self.forced_status.load(Ordering::SeqCst) {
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
            "id": "7532", "name": "Perpl", "slug": "perpl", "symbol": "-",
            "category": "Derivatives", "chains": ["Monad"],
            "tvl": 2938369.1, "change_1h": null, "change_1d": 0.5, "change_7d": 2,
            "mcap": null, "listedAt": 1773154239, "chainTvls": {"Monad": 2938369.1}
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

struct Harness {
    upstream: Arc<Upstream>,
    base: String,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Harness {
    /// `ttl` applies to both caches and to the failure backoff.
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
            .with_state(upstream.clone());
        let (upstream_base, upstream_task) = serve(mock).await;

        let service = DefiLlamaService::new(DefiLlamaConfig {
            base_url: upstream_base,
            protocols_ttl: ttl,
            protocol_ttl: ttl,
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
            "perpl",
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
        ["perpl", "hyperliquid-perps"]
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
        filtered("slugs=perpl,%20AAVE-V3,missing").await.0,
        ["aave-v3", "perpl"]
    );
    assert_eq!(
        filtered("category=Derivatives&chain=Monad").await.0,
        ["perpl"]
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
            .error_code("/v1/defillama/protocol/perpl", StatusCode::NOT_FOUND)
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
async fn responses_are_gzipped_for_clients_that_accept_it() {
    let harness = Harness::start(CACHED, 60).await;
    // This client leaves the body as sent, unlike `reqwest::get`.
    let client = reqwest::Client::builder().no_gzip().build().unwrap();
    let url = format!("{}/v1/defillama/protocols", harness.base);

    let plain = client.get(&url).send().await.unwrap();
    assert!(plain.headers().get(header::CONTENT_ENCODING).is_none());
    let plain_len = plain.bytes().await.unwrap().len();

    let gzipped = client
        .get(&url)
        .header(header::ACCEPT_ENCODING, "gzip")
        .send()
        .await
        .unwrap();
    assert_eq!(gzipped.headers()[header::CONTENT_ENCODING], "gzip");
    assert_eq!(
        gzipped.headers()[header::CACHE_CONTROL],
        "public, max-age=300"
    );
    let gzipped_len = gzipped.bytes().await.unwrap().len();
    assert!(gzipped_len < plain_len, "{gzipped_len} vs {plain_len}");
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
    ] {
        assert_eq!(
            harness.error_code(path, StatusCode::BAD_REQUEST).await,
            "VALIDATION_ERROR",
            "{path}"
        );
    }
    assert!(harness.upstream.calls().is_empty());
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
