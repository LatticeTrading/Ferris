//! mempool.space proxy coverage over a loopback fixture. Payload shapes follow
//! the live API as observed on 2026-12-20, including the `USD` price fields
//! the proxy must drop.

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
use ferris_market_data_backend::mempool_space::{self, MempoolSpaceConfig, MempoolSpaceService};
use serde_json::{json, Value};

#[derive(Default)]
struct Upstream {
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

    fn count(&self, path: &str) -> usize {
        self.calls().iter().filter(|call| *call == path).count()
    }

    async fn wait_for_calls(&self, path: &str, count: usize) {
        while self.count(path) < count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

fn now_s() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn fixture(path: &str) -> Option<Value> {
    let now = now_s();
    Some(match path {
        "v1/difficulty-adjustment" => json!({
            "progressPercent": 55.95, "difficultyChange": -2.82,
            "estimatedRetargetDate": 1798305666232u64, "remainingBlocks": 888,
            "remainingTime": 548774232, "previousRetarget": -7.18,
            "previousTime": 1797059800, "nextRetargetHeight": 981792,
            "timeAvg": 617989, "adjustedTimeAvg": 617989, "timeOffset": 0,
            "expectedBlocks": 1161.82
        }),
        "v1/mining/difficulty-adjustments" => json!([
            [now - 86_400 * 10, 979776, 134676186573113.9, 0.928232],
            [now - 86_400 * 400, 927360, 148000000000000.0, 1.05],
            [1231006505, 0, 1, 0]
        ]),
        p if p.starts_with("v1/mining/reward-stats/") => {
            let blocks: u64 = p.rsplit('/').next().unwrap().parse().unwrap();
            json!({"startBlock": 980905 - blocks, "endBlock": 980904,
                   "totalReward": (blocks * 314_000_000).to_string(),
                   "totalFee": (blocks * 1_500_000).to_string(),
                   "totalTx": (blocks * 4000).to_string()})
        }
        "v1/mining/pool/foundryusa" => json!({
            "pool": {"id": 112, "name": "Foundry USA", "link": "https://foundrydigital.com",
                     "addresses": ["bc1qxhm"], "regexes": ["dropped"], "slug": "foundryusa", "unique_id": 111},
            "blockCount": {"all": 77759, "24h": 32, "1w": 236},
            "blockShare": {"all": 0.079, "24h": 0.24, "1w": 0.248},
            "estimatedHashrate": 2.1e20, "reportedHashrate": null,
            "avgBlockHealth": 99.43, "totalReward": "37207348739731"
        }),
        "v1/mining/pool/foundryusa/hashrate" => json!([
            {"timestamp": 1797206400, "avgHashrate": 2.4e20, "share": 0.249, "poolName": "Foundry USA"},
            {"timestamp": 1604880000, "avgHashrate": 3.6e17, "share": 0.003, "poolName": "Foundry USA"}
        ]),
        p if p.starts_with("v1/mining/hashrate/pools/") => json!([
            {"timestamp": 1795392000, "avgHashrate": 2.4e20, "share": 0.25, "poolName": "Foundry USA"},
            {"timestamp": 1795392000, "avgHashrate": 2.1e20, "share": 0.20, "poolName": "AntPool"},
            {"timestamp": 1795996800, "avgHashrate": 2.0e20, "share": 0.21, "poolName": "AntPool"},
            {"timestamp": 1795996800, "avgHashrate": 2.5e20, "share": 0.26, "poolName": "Foundry USA"}
        ]),
        p if p.starts_with("v1/mining/hashrate/") => json!({
            "hashrates": [
                {"timestamp": 1797724800, "avgHashrate": 8.9e20},
                {"timestamp": 1797638400, "avgHashrate": 7.9e20}
            ],
            "difficulty": [
                {"time": 1797059800, "height": 979776, "difficulty": 134676186573113.9, "adjustment": 0.928232}
            ],
            "currentHashrate": 9.2e20, "currentDifficulty": 134676186573113.9
        }),
        p if p.starts_with("v1/mining/pools/") => json!({
            "pools": [
                {"poolId": 45, "name": "AntPool", "link": "https://www.antpool.com", "blockCount": 199,
                 "rank": 2, "emptyBlocks": 1, "slug": "antpool", "avgMatchRate": 99.38,
                 "avgFeeDelta": "-0.04132269", "poolUniqueId": 44},
                {"poolId": 112, "name": "Foundry USA", "link": "https://foundrydigital.com", "blockCount": 235,
                 "rank": 1, "emptyBlocks": 0, "slug": "foundryusa", "avgMatchRate": 99.98,
                 "avgFeeDelta": "-0.02216226", "poolUniqueId": 111}
            ],
            "blockCount": 949, "lastEstimatedHashrate": 8.8e20,
            "lastEstimatedHashrate3d": 8.3e20, "lastEstimatedHashrate1w": 9.0e20
        }),
        p if p.starts_with("v1/mining/blocks/fees/") => json!([
            {"avgHeight": 928746, "timestamp": 1766259809, "avgFees": 1627606, "USD": 88141},
            {"avgHeight": 928703, "timestamp": 1766232776, "avgFees": 1583288, "USD": 88217}
        ]),
        p if p.starts_with("v1/mining/blocks/rewards/") => json!([
            {"avgHeight": 928704, "timestamp": 1766233384, "avgRewards": 314143260, "USD": 88217}
        ]),
        p if p.starts_with("v1/mining/blocks/fee-rates/") => json!([
            {"avgHeight": 928704, "timestamp": 1766233384, "avgFee_0": 0, "avgFee_10": 1,
             "avgFee_25": 1, "avgFee_50": 1, "avgFee_75": 2, "avgFee_90": 3, "avgFee_100": 278}
        ]),
        p if p.starts_with("v1/mining/blocks/sizes-weights/") => json!({
            "sizes": [{"avgHeight": 928704, "timestamp": 1766233384, "avgSize": 1524480}],
            "weights": [{"avgHeight": 928704, "timestamp": 1766233384, "avgWeight": 3587183}]
        }),
        p if p.starts_with("v1/statistics/") => json!([
            {"added": 1797753637, "count": 107189.15, "vbytes_per_second": 1107.6,
             "min_fee": 0.1, "vsizes": [100, 200, 300]},
            {"added": 1797724811, "count": 111785.46, "vbytes_per_second": 1316.4,
             "min_fee": 0.1, "total_fee": 6621863, "vsizes": vec![10; 39]}
        ]),
        "v1/blocks" => json!([
            {"id": "00aa", "height": 980903, "timestamp": 1797755000, "tx_count": 10,
             "size": 100, "weight": 400, "difficulty": 1.0, "extras": {}},
            {"id": "00bb", "height": 980904, "timestamp": 1797755839, "tx_count": 6702,
             "size": 1872654, "weight": 3997632, "difficulty": 134676186573113.9,
             "extras": {"reward": 312967379, "totalFees": 467379, "medianFee": 0.236,
                        "avgFeeRate": 0, "feeRange": [0.23, 0.236, 300], "matchRate": 100,
                        "pool": {"id": 36, "name": "F2Pool", "slug": "f2pool"},
                        "coinbaseRaw": "dropped"}}
        ]),
        "v1/fees/precise" => json!({
            "fastestFee": 1.701, "halfHourFee": 0.969, "hourFee": 0.476,
            "economyFee": 0.2, "minimumFee": 0.1
        }),
        "v1/fees/mempool-blocks" => json!([
            {"blockSize": 1855331, "blockVSize": 997936.25, "nTx": 3857, "totalFees": 1448025,
             "medianFee": 1.005, "feeRange": [0.234, 1.0, 140.5]}
        ]),
        "mempool" => json!({
            "count": 104466, "vsize": 39468431, "total_fee": 6673331,
            "fee_histogram": [[5.0083055, 50306], [3.0545454, 50077]]
        }),
        _ => return None,
    })
}

async fn upstream_handler(
    State(upstream): State<Arc<Upstream>>,
    Path(path): Path<String>,
) -> Response {
    upstream.calls.lock().unwrap().push(path.clone());
    let _open = upstream.gate.read().await;
    match upstream.forced_status.load(Ordering::SeqCst) {
        0 => match fixture(&path) {
            Some(body) => Json(body).into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        },
        429 => (
            StatusCode::TOO_MANY_REQUESTS,
            [(header::RETRY_AFTER, "9")],
            "slow down",
        )
            .into_response(),
        status => StatusCode::from_u16(status).unwrap().into_response(),
    }
}

struct Harness {
    upstream: Arc<Upstream>,
    base: String,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Harness {
    async fn start(config: impl FnOnce(&mut MempoolSpaceConfig)) -> Self {
        let upstream = Arc::new(Upstream::default());
        let mock = Router::new()
            .route("/api/*path", get(upstream_handler))
            .with_state(upstream.clone());
        let (upstream_base, upstream_task) = serve(mock).await;
        let mut cfg = MempoolSpaceConfig {
            base_url: format!("{upstream_base}/api"),
            failure_backoff: Duration::ZERO,
            ..MempoolSpaceConfig::default()
        };
        config(&mut cfg);
        let service = MempoolSpaceService::new(cfg).unwrap();
        let (base, task) = serve(mempool_space::router(service)).await;
        Self {
            upstream,
            base,
            tasks: vec![upstream_task, task],
        }
    }

    async fn get(&self, path: &str, expected: StatusCode) -> (Value, HeaderMap) {
        let response = reqwest::get(format!("{}{path}", self.base)).await.unwrap();
        assert_eq!(response.status(), expected, "{path}");
        let headers = response.headers().clone();
        (response.json().await.unwrap(), headers)
    }

    async fn body(&self, path: &str) -> Value {
        self.get(path, StatusCode::OK).await.0
    }

    async fn error_code(&self, path: &str, expected: StatusCode) -> String {
        let (body, _) = self.get(path, expected).await;
        body["code"].as_str().unwrap().to_string()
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
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), task)
}

/// Moves the cache's clock without sleeping. No request may be in flight.
async fn advance(seconds: u64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(seconds)).await;
    tokio::time::resume();
}

#[tokio::test]
async fn difficulty_routes_are_projected_and_share_one_cached_record() {
    let h = Harness::start(|_| {}).await;

    let (epoch, headers) = h
        .get("/v1/bitcoin/difficulty-adjustment", StatusCode::OK)
        .await;
    assert_eq!(epoch["source"], "mempool.space");
    assert_eq!(epoch["stale"], false);
    assert_eq!(epoch["estimatedChangePercent"], -2.82);
    assert_eq!(epoch["previousRetargetAt"], 1797059800000u64);
    assert_eq!(epoch["estimatedRetargetAt"], 1798305666232u64);
    assert_eq!(epoch["remainingBlocks"], 888);
    assert_eq!(epoch["avgBlockTimeMs"], 617989);
    assert_eq!(headers[header::CACHE_CONTROL], "public, max-age=15");

    let all = h.body("/v1/bitcoin/difficulty-adjustments").await;
    assert_eq!(all["period"], "all");
    let rows = all["adjustments"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    // Oldest first, genesis has no change.
    assert_eq!(rows[0]["height"], 0);
    assert!(rows[0]["changePercent"].is_null());
    let last = &rows[2];
    assert_eq!(last["height"], 979776);
    assert!((last["changePercent"].as_f64().unwrap() - -7.1768).abs() < 1e-3);

    let (year, headers) = h
        .get(
            "/v1/bitcoin/difficulty-adjustments?period=1y",
            StatusCode::OK,
        )
        .await;
    assert_eq!(year["adjustments"].as_array().unwrap().len(), 1);
    assert_eq!(headers[header::CACHE_CONTROL], "public, max-age=120");

    // Every period is cut from one upstream record.
    h.body("/v1/bitcoin/difficulty-adjustments?period=3m").await;
    assert_eq!(h.upstream.count("v1/mining/difficulty-adjustments"), 1);
    assert_eq!(h.upstream.count("v1/difficulty-adjustment"), 1);
}

#[tokio::test]
async fn hashrate_and_pools_are_projected() {
    let h = Harness::start(|_| {}).await;

    let hashrate = h.body("/v1/bitcoin/hashrate").await;
    assert_eq!(hashrate["period"], "1y");
    assert_eq!(hashrate["currentHashrate"], 9.2e20);
    assert_eq!(
        hashrate["hashrates"],
        json!([[1797638400000u64, 7.9e20], [1797724800000u64, 8.9e20]])
    );
    assert_eq!(hashrate["difficulty"][0]["height"], 979776);
    assert_eq!(h.upstream.calls(), vec!["v1/mining/hashrate/1y"]);

    let pools = h.body("/v1/bitcoin/mining/pools?period=1M").await;
    assert_eq!(pools["period"], "1m");
    assert_eq!(pools["blockCount"], 949);
    assert_eq!(pools["pools"][0]["slug"], "foundryusa");
    assert_eq!(pools["pools"][0]["avgFeeDelta"], -0.02216226);
    assert!((pools["pools"][0]["share"].as_f64().unwrap() - 235.0 / 949.0).abs() < 1e-9);
    assert!(pools["pools"][0].get("poolId").is_none());

    let dominance = h.body("/v1/bitcoin/mining/dominance?period=3y").await;
    let series = dominance["pools"].as_array().unwrap();
    assert_eq!(series[0]["name"], "Foundry USA");
    assert_eq!(
        series[0]["points"],
        json!([
            [1795392000000u64, 2.4e20, 0.25],
            [1795996800000u64, 2.5e20, 0.26]
        ])
    );
}

#[tokio::test]
async fn block_series_drop_price_fields() {
    let h = Harness::start(|_| {}).await;

    let fees = h.body("/v1/bitcoin/blocks/fees?period=all").await;
    let points = fees["points"].as_array().unwrap();
    assert_eq!(points[0]["avgHeight"], 928703);
    assert_eq!(points[0]["timestamp"], 1766232776000u64);
    assert!(points[0].get("USD").is_none() && points[0].get("usd").is_none());

    let rewards = h.body("/v1/bitcoin/blocks/rewards").await;
    assert_eq!(rewards["points"][0]["avgRewards"], 314143260.0);
    assert!(rewards["points"][0].get("USD").is_none());

    let rates = h.body("/v1/bitcoin/blocks/fee-rates?period=24h").await;
    assert_eq!(rates["points"][0]["p100"], 278.0);
    assert_eq!(rates["points"][0]["p50"], 1.0);

    let sizes = h.body("/v1/bitcoin/blocks/sizes?period=3y").await;
    assert_eq!(sizes["points"][0]["avgSize"], 1524480.0);
    assert_eq!(sizes["points"][0]["avgWeight"], 3587183.0);

    assert_eq!(
        h.upstream.calls(),
        vec![
            "v1/mining/blocks/fees/all",
            "v1/mining/blocks/rewards/1y",
            "v1/mining/blocks/fee-rates/24h",
            "v1/mining/blocks/sizes-weights/3y"
        ]
    );
}

#[tokio::test]
async fn live_routes_and_overview_share_cache_slots() {
    let h = Harness::start(|_| {}).await;

    let fees = h.body("/v1/bitcoin/fees").await;
    assert_eq!(fees["recommended"]["fastest"], 1.701);
    assert_eq!(fees["recommended"]["minimum"], 0.1);
    assert_eq!(fees["projectedBlocks"][0]["txCount"], 3857);

    let mempool = h.body("/v1/bitcoin/mempool").await;
    assert_eq!(mempool["count"], 104466);
    assert_eq!(mempool["feeHistogram"][0], json!([5.0083055, 50306.0]));

    let blocks = h.body("/v1/bitcoin/blocks").await;
    assert_eq!(blocks["blocks"][0]["height"], 980904);
    assert_eq!(blocks["blocks"][0]["pool"]["slug"], "f2pool");
    assert_eq!(blocks["blocks"][0]["timestamp"], 1797755839000u64);
    assert!(blocks["blocks"][0].get("coinbaseRaw").is_none());
    assert!(blocks["blocks"][1]["pool"].is_null());

    let overview = h.body("/v1/bitcoin/overview").await;
    assert_eq!(overview["tipHeight"], 980904);
    assert_eq!(overview["hashrate"], 9.2e20);
    assert_eq!(overview["difficultyAdjustment"]["remainingBlocks"], 888);
    assert_eq!(overview["fees"]["hour"], 0.476);
    assert_eq!(overview["mempool"]["vsize"], 39468431);

    // Overview reused fees, mempool and blocks; it added only the epoch and
    // the 1m hashrate.
    for path in [
        "v1/fees/precise",
        "mempool",
        "v1/blocks",
        "v1/difficulty-adjustment",
    ] {
        assert_eq!(h.upstream.count(path), 1, "{path}");
    }
    h.body("/v1/bitcoin/overview").await;
    assert_eq!(h.upstream.calls().len(), 6);
}

#[tokio::test]
async fn mempool_history_pads_buckets_on_request() {
    let h = Harness::start(|_| {}).await;

    let plain = h.body("/v1/bitcoin/mempool/history").await;
    assert_eq!(plain["period"], "24h");
    let points = plain["points"].as_array().unwrap();
    assert_eq!(points[0]["timestamp"], 1797724811000u64);
    assert_eq!(points[0]["vsize"], 390.0);
    assert_eq!(points[1]["vsize"], 600.0);
    assert!(points[0].get("vsizes").is_none());
    assert!(plain.get("feeLevels").is_none());

    let full = h.body("/v1/bitcoin/mempool/history?buckets=true").await;
    assert_eq!(full["feeLevels"].as_array().unwrap().len(), 39);
    let padded = full["points"][1]["vsizes"].as_array().unwrap();
    assert_eq!(padded.len(), 39);
    assert_eq!(
        padded[35..],
        [json!(0.0), json!(100.0), json!(200.0), json!(300.0)][..]
    );
    assert_eq!(h.upstream.count("v1/statistics/24h"), 1);
}

#[tokio::test]
async fn invalid_queries_are_rejected_before_any_upstream_call() {
    let h = Harness::start(|_| {}).await;
    for path in [
        "/v1/bitcoin/hashrate?period=24h",
        "/v1/bitcoin/hashrate?period=5y",
        "/v1/bitcoin/mining/pools?period=2h",
        "/v1/bitcoin/blocks/fees?period=4y",
        "/v1/bitcoin/mempool/history?period=3d",
        "/v1/bitcoin/mempool/history?buckets=maybe",
        "/v1/bitcoin/fees?limit=1",
        "/v1/bitcoin/difficulty-adjustments?interval=1y",
    ] {
        assert_eq!(
            h.error_code(path, StatusCode::BAD_REQUEST).await,
            "VALIDATION_ERROR",
            "{path}"
        );
    }
    assert!(h.upstream.calls().is_empty());
}

#[tokio::test]
async fn failed_refresh_serves_the_last_good_value_as_stale() {
    let h = Harness::start(|config| config.live_ttl = Duration::ZERO).await;
    assert_eq!(h.body("/v1/bitcoin/mempool").await["stale"], false);

    h.upstream.forced_status.store(500, Ordering::SeqCst);
    let stale = h.body("/v1/bitcoin/mempool").await;
    assert_eq!(stale["stale"], true);
    assert_eq!(stale["count"], 104466);

    // Nothing cached: the failure is reported.
    assert_eq!(
        h.error_code("/v1/bitcoin/fees", StatusCode::BAD_GATEWAY)
            .await,
        "UPSTREAM_REQUEST_FAILED"
    );
}

#[tokio::test]
async fn expired_value_is_served_early_and_refreshed_once() {
    let h = Harness::start(|_| {}).await;
    let first = h.body("/v1/bitcoin/mempool").await;
    advance(31).await;

    let gate = h.upstream.gate.write().await;
    let callers = (0..20).map(|_| h.get("/v1/bitcoin/mempool", StatusCode::OK));
    for (body, headers) in futures_util::future::join_all(callers).await {
        assert_eq!(body["stale"], true);
        assert_eq!(body["fetchedAt"], first["fetchedAt"]);
        assert_eq!(body["count"], first["count"]);
        assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
    }
    // Every caller has left; the refresh still fills the cache.
    drop(gate);
    let mut body = h.body("/v1/bitcoin/mempool").await;
    while body["stale"] == true {
        body = h.body("/v1/bitcoin/mempool").await;
    }
    assert!(body["fetchedAt"].as_u64() > first["fetchedAt"].as_u64());
    assert_eq!(h.upstream.count("mempool"), 2);
}

#[tokio::test]
async fn value_older_than_ten_ttls_waits_for_its_refresh() {
    let h = Harness::start(|_| {}).await;
    h.body("/v1/bitcoin/mempool").await;
    advance(301).await;

    let gate = h.upstream.gate.write().await;
    let waiting = tokio::time::timeout(Duration::from_millis(600), h.body("/v1/bitcoin/mempool"));
    assert!(waiting.await.is_err());
    drop(gate);
    assert_eq!(h.body("/v1/bitcoin/mempool").await["stale"], false);
    assert_eq!(h.upstream.count("mempool"), 2);

    // A failed refresh still falls back to it, up to the two-hour limit.
    advance(301).await;
    h.upstream.forced_status.store(500, Ordering::SeqCst);
    assert_eq!(h.body("/v1/bitcoin/mempool").await["stale"], true);
    advance(2 * 3600).await;
    h.get("/v1/bitcoin/mempool", StatusCode::BAD_GATEWAY).await;
}

#[tokio::test]
async fn first_load_completes_after_its_caller_leaves() {
    let h = Harness::start(|_| {}).await;
    let gate = h.upstream.gate.write().await;
    tokio::select! {
        _ = h.body("/v1/bitcoin/mempool") => panic!("answered without upstream"),
        _ = h.upstream.wait_for_calls("mempool", 1) => {}
    }
    drop(gate);
    assert_eq!(h.body("/v1/bitcoin/mempool").await["stale"], false);
    assert_eq!(h.upstream.count("mempool"), 1);
}

#[tokio::test]
async fn hung_refreshes_do_not_block_a_route_without_a_cached_value() {
    let h = Harness::start(|_| {}).await;
    let live = [
        "/v1/bitcoin/mempool",
        "/v1/bitcoin/blocks",
        "/v1/bitcoin/fees",
        "/v1/bitcoin/difficulty-adjustment",
        "/v1/bitcoin/mempool/history",
    ];
    for path in live {
        h.body(path).await;
    }
    advance(31).await;

    let gate = h.upstream.gate.write().await;
    for body in futures_util::future::join_all(live.map(|path| h.body(path))).await {
        assert_eq!(body["stale"], true);
    }
    tokio::select! {
        _ = h.body("/v1/bitcoin/mining/pools") => panic!("answered without upstream"),
        called = tokio::time::timeout(
            Duration::from_secs(5),
            h.upstream.wait_for_calls("v1/mining/pools/1w", 1),
        ) => called.expect("queued behind background refreshes"),
    }
    drop(gate);
}

#[tokio::test]
async fn upstream_and_local_rate_limits_are_reported() {
    let h = Harness::start(|config| config.requests_per_minute = 2).await;
    h.upstream.forced_status.store(429, Ordering::SeqCst);
    let (body, headers) = h
        .get("/v1/bitcoin/mempool", StatusCode::SERVICE_UNAVAILABLE)
        .await;
    assert_eq!(body["code"], "UPSTREAM_RATE_LIMITED");
    assert_eq!(headers[header::RETRY_AFTER], "9");

    h.upstream.forced_status.store(0, Ordering::SeqCst);
    h.body("/v1/bitcoin/blocks").await;
    // Both budget slots are used; the next refresh is refused locally.
    let calls_before = h.upstream.calls().len();
    let (body, headers) = h
        .get(
            "/v1/bitcoin/mempool/history",
            StatusCode::SERVICE_UNAVAILABLE,
        )
        .await;
    assert_eq!(body["code"], "UPSTREAM_RATE_LIMITED");
    assert!(headers.contains_key(header::RETRY_AFTER));
    assert_eq!(h.upstream.calls().len(), calls_before);
}

#[tokio::test]
async fn responses_are_gzipped_for_clients_that_accept_it() {
    let h = Harness::start(|_| {}).await;
    let response = reqwest::Client::builder()
        .no_gzip()
        .build()
        .unwrap()
        .get(format!("{}/v1/bitcoin/hashrate", h.base))
        .header(header::ACCEPT_ENCODING, "gzip")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CONTENT_ENCODING], "gzip");
}

#[tokio::test]
async fn rewards_revenue_and_pool_detail_are_combined() {
    let h = Harness::start(|_| {}).await;

    let rewards = h.body("/v1/bitcoin/mining/rewards").await;
    let windows = rewards["windows"].as_array().unwrap();
    assert_eq!(
        windows
            .iter()
            .map(|w| w["window"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["24h", "1w", "1m", "1y"]
    );
    let day = &windows[0];
    assert_eq!(day["blockCount"], 144);
    assert_eq!(day["totalFees"], 144.0 * 1_500_000.0);
    assert_eq!(day["totalSubsidy"], 144.0 * 312_500_000.0);
    assert_eq!(day["avgTxPerBlock"], 4000.0);
    assert_eq!(day["avgFeePerTx"], 375.0);
    assert!(
        (day["feeSharePercent"].as_f64().unwrap() - 1_500_000.0 / 314_000_000.0 * 100.0).abs()
            < 1e-9
    );
    assert_eq!(h.upstream.count("v1/mining/reward-stats/52560"), 1);

    // rewards (one point at 928704) joined with the fees point at 928703.
    let revenue = h.body("/v1/bitcoin/blocks/revenue?period=1m").await;
    let point = &revenue["points"][0];
    assert_eq!(point["avgHeight"], 928704);
    assert_eq!(point["avgRewards"], 314143260.0);
    assert_eq!(point["avgFees"], 1583288.0);
    assert_eq!(point["avgSubsidy"], 314143260.0 - 1583288.0);
    // The joined series share cache slots with the individual routes.
    h.body("/v1/bitcoin/blocks/fees?period=1m").await;
    assert_eq!(h.upstream.count("v1/mining/blocks/fees/1m"), 1);

    let pool = h.body("/v1/bitcoin/mining/pool/FoundryUSA").await;
    assert_eq!(pool["pool"]["slug"], "foundryusa");
    assert_eq!(pool["pool"]["blockCount"]["1w"], 236);
    assert_eq!(pool["pool"]["totalReward"], 37207348739731.0);
    assert!(pool["pool"].get("regexes").is_none());
    assert_eq!(
        pool["hashrateHistory"][0],
        json!([1604880000000u64, 3.6e17, 0.003])
    );

    // Unknown pools are refused from the cached ranking.
    let before = h.upstream.calls().len();
    assert_eq!(
        h.error_code("/v1/bitcoin/mining/pool/nope", StatusCode::NOT_FOUND)
            .await,
        "POOL_NOT_FOUND"
    );
    assert_eq!(h.upstream.calls().len(), before);
}

#[test]
fn subsidy_follows_the_halving_schedule() {
    use mempool_space::subsidy_at;
    assert_eq!(subsidy_at(0), 5_000_000_000);
    assert_eq!(subsidy_at(209_999), 5_000_000_000);
    assert_eq!(subsidy_at(840_000), 312_500_000);
    assert_eq!(subsidy_at(1_050_000), 156_250_000);
    assert_eq!(subsidy_at(64 * 210_000), 0);
}

/// Hits the real mempool.space: `cargo test --test mempool_space -- --ignored --nocapture`.
#[tokio::test]
#[ignore]
async fn live_mempool_space_payloads_are_projected() {
    let service = MempoolSpaceService::new(MempoolSpaceConfig::default()).unwrap();
    let (base, task) = serve(mempool_space::router(service)).await;
    for path in [
        "/v1/bitcoin/overview",
        "/v1/bitcoin/difficulty-adjustments",
        "/v1/bitcoin/hashrate?period=all",
        "/v1/bitcoin/mining/pools?period=1w",
        "/v1/bitcoin/mining/dominance?period=1y",
        "/v1/bitcoin/blocks/fee-rates?period=1y",
        "/v1/bitcoin/blocks/sizes?period=1y",
        "/v1/bitcoin/mempool/history?period=1w&buckets=true",
        "/v1/bitcoin/fees",
        "/v1/bitcoin/mining/rewards",
        "/v1/bitcoin/blocks/revenue?period=1y",
        "/v1/bitcoin/mining/pool/foundryusa",
    ] {
        let started = std::time::Instant::now();
        let response = reqwest::get(format!("{base}{path}")).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        let body = response.bytes().await.unwrap();
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["stale"], false);
        println!("{path}: {} bytes in {:?}", body.len(), started.elapsed());
    }
    task.abort();
}
