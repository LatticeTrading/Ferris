//! Hyperliquid's leaderboard and vault files over a loopback fixture. Shapes
//! follow the live files of 2026-12-27: numbers as strings, results as pairs of
//! a period and its values, a vault's results as running totals.

use std::{
    sync::{
        atomic::{AtomicBool, AtomicU16, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use axum::{
    body::{Body, Bytes},
    extract::{Path, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use ferris_market_data_backend::hyperliquid_stats::{
    self, HyperliquidStats, HyperliquidStatsConfig, Period,
};
use serde_json::{json, Value};

const HLP: &str = "0xdfc24b077bc1425ad1dea75bcb6f8158e10df303";
const CHILD: &str = "0x010461c14e146ac35fe42271bdc1134ee31c703a";
const CLOSED: &str = "0x00043d4a2c258892172dc6ce5f62e2e3936ae0dc";
const OPEN: &str = "0x1111111111111111111111111111111111111111";
/// Sunday, 27 December 2026, 09:03:37 GMT.
const WRITTEN: u64 = 1_798_362_217_000;

#[derive(Default)]
struct Upstream {
    /// Files in the order they were asked for.
    calls: Mutex<Vec<String>>,
    /// Status `leaderboard` is answered with; 0 serves the fixture.
    leaderboard_status: AtomicU16,
    /// Status `vaults` is answered with; 0 serves the fixture.
    vaults_status: AtomicU16,
    /// Break the connection half way through a file.
    breaks_off: AtomicBool,
    /// Answer with another shape.
    changed: AtomicBool,
    running: AtomicUsize,
    most_running: AtomicUsize,
}

impl Upstream {
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    async fn respond(&self, file: String) -> Response {
        self.calls.lock().unwrap().push(file.clone());
        let running = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.most_running.fetch_max(running, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(30)).await;
        self.running.fetch_sub(1, Ordering::SeqCst);
        let (status, body) = match file.as_str() {
            "leaderboard" => (&self.leaderboard_status, leaderboard()),
            "vaults" => (&self.vaults_status, vaults()),
            other => panic!("unexpected file {other}"),
        };
        match status.load(Ordering::SeqCst) {
            0 => {}
            status => return StatusCode::from_u16(status).unwrap().into_response(),
        }
        if self.changed.load(Ordering::SeqCst) {
            return "{\"rows\": 1}".into_response();
        }
        // In pieces that end in the middle of names and numbers.
        let bytes = body.to_string().into_bytes();
        let mut pieces: Vec<Result<Bytes, std::io::Error>> = bytes
            .chunks(37)
            .map(|piece| Ok(Bytes::copy_from_slice(piece)))
            .collect();
        if self.breaks_off.load(Ordering::SeqCst) {
            pieces.truncate(pieces.len() / 2);
            pieces.push(Err(std::io::Error::other("gone")));
        }
        (
            [(header::LAST_MODIFIED, "Sun, 27 Dec 2026 09:03:37 GMT")],
            Body::from_stream(futures_util::stream::iter(pieces)),
        )
            .into_response()
    }
}

fn wallet(address: &str, name: Value, value: &str, month: Value) -> Value {
    let quiet = json!({"pnl": "1.5", "roi": "0.01", "vlm": "10.0"});
    json!({
        "ethAddress": address, "accountValue": value, "prize": 0, "displayName": name,
        "windowPerformances": [["day", quiet], ["week", quiet], ["month", month], ["allTime", quiet]]
    })
}

fn leaderboard() -> Value {
    let mut file = json!({"leaderboardRows": [
        wallet("0xAA00000000000000000000000000000000000001", json!(null), "1000.5",
            json!({"pnl": "-50.25", "roi": "-0.05", "vlm": "900.0"})),
        wallet("0xaa00000000000000000000000000000000000002", json!(" Oven\u{7} Knight "), "200.0",
            json!({"pnl": "75.0", "roi": "0.6", "vlm": "100.0"})),
        wallet("0xaa00000000000000000000000000000000000003", json!(""), "0.0",
            json!({"pnl": "300.0", "roi": "0.0", "vlm": "5000.0"})),
        wallet("0xaa00000000000000000000000000000000000004", json!(null), "50.0",
            json!({"pnl": "n/a", "roi": "0.1", "vlm": null})),
    ]});
    let weeks = [
        // Nothing traded, more lost than traded, as much, and an unknown result.
        json!({"pnl": "0.0", "roi": "0.0", "vlm": "0.0"}),
        json!({"pnl": "-20.5", "roi": "-0.1", "vlm": "20.0"}),
        json!({"pnl": "-20.0", "roi": "-0.2", "vlm": "20.0"}),
        json!({"pnl": null, "roi": "0.1", "vlm": "5.0"}),
    ];
    for (row, week) in weeks.into_iter().enumerate() {
        file["leaderboardRows"][row]["windowPerformances"][1][1] = week;
    }
    file
}

fn vault(address: &str, name: &str, kind: &str, tvl: &str, closed: bool) -> Value {
    json!({
        "apr": 0.0753,
        "pnls": [["day", ["0.0", "3.5"]], ["week", []], ["month", ["0.0", "-9.0", "81.25"]],
            ["allTime", ["0.0", "7.0"]]],
        "summary": {
            "name": name, "vaultAddress": address, "leader": "0xCC00000000000000000000000000000000000001",
            "tvl": tvl, "isClosed": closed, "relationship": {"type": kind},
            "createTimeMillis": 1_683_243_596_849u64
        }
    })
}

fn vaults() -> Value {
    json!([
        vault(CLOSED, "Snipe Trading", "normal", "0.000016", true),
        vault(CHILD, "HLP Strategy A", "child", "3247230.9", false),
        vault(OPEN, &"Long ".repeat(10), "normal", "20.5", false),
        vault(
            HLP,
            "Hyperliquidity Provider (HLP)",
            "parent",
            "140170351.67",
            false
        ),
    ])
}

struct Harness {
    upstream: Arc<Upstream>,
    service: HyperliquidStats,
    base: String,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Harness {
    async fn start(ttl: Duration) -> Self {
        let upstream = Arc::new(Upstream::default());
        let mock = Router::new()
            .route(
                "/Mainnet/:file",
                get(
                    |State(upstream): State<Arc<Upstream>>, Path(file): Path<String>| async move {
                        upstream.respond(file).await
                    },
                ),
            )
            .with_state(upstream.clone());
        let (upstream_base, upstream_task) = serve(mock).await;
        let service = HyperliquidStats::new(HyperliquidStatsConfig {
            base_url: format!("{upstream_base}/Mainnet"),
            ttl,
            failure_backoff: ttl,
            request_timeout: Duration::from_secs(5),
        })
        .unwrap();
        let (base, task) = serve(hyperliquid_stats::router(service.clone())).await;
        Self {
            upstream,
            service,
            base,
            tasks: vec![upstream_task, task],
        }
    }

    async fn get(&self, path: &str, expected: StatusCode) -> (Value, HeaderMap) {
        let url = format!("{}/v1/hyperliquid/{path}", self.base);
        let response = reqwest::get(url).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let value: Value = response.json().await.unwrap();
        assert_eq!(status, expected, "{path}: {value}");
        (value, headers)
    }

    async fn body(&self, path: &str) -> Value {
        self.get(path, StatusCode::OK).await.0
    }

    /// The last characters of the addresses in `list`.
    async fn order(&self, path: &str, list: &str) -> String {
        let body = self.body(path).await;
        let rows = body[list].as_array().unwrap().iter();
        rows.map(|row| row["address"].as_str().unwrap().chars().last().unwrap())
            .collect()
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

const CACHED: Duration = Duration::from_secs(3600);
const EXPIRES: Duration = Duration::from_millis(200);

#[tokio::test]
async fn traders_are_sorted_searched_and_cut() {
    let harness = Harness::start(CACHED).await;
    let (body, headers) = harness.get("traders?limit=2", StatusCode::OK).await;
    assert_eq!(headers[header::CACHE_CONTROL], "public, max-age=300");
    assert_eq!(body["source"], "hyperliquid");
    assert_eq!(body["sourceUrl"], "https://app.hyperliquid.xyz/leaderboard");
    assert_eq!(
        (&body["stale"], &body["period"]),
        (&json!(false), &json!("month"))
    );
    assert_eq!(
        (&body["total"], &body["holdersLeftOut"]),
        (&json!(3), &json!(1))
    );
    assert_eq!(
        body["traders"],
        json!([
            {"address": "0xaa00000000000000000000000000000000000003", "name": null,
             "accountValue": 0.0, "pnl": 300.0, "roi": 0.0, "volume": 5000.0},
            {"address": "0xaa00000000000000000000000000000000000002", "name": "Oven Knight",
             "accountValue": 200.0, "pnl": 75.0, "roi": 0.6, "volume": 100.0},
        ])
    );

    for (query, expected) in [
        // What is not known comes last, up or down.
        ("?holders=1", "3214"),
        ("?holders=1&order=asc", "1234"),
        ("?holders=1&sort=roi", "2431"),
        ("?holders=1&sort=volume", "3124"),
        ("?holders=1&sort=accountValue", "1243"),
        // Equal values follow the address.
        ("?period=day", "1234"),
        ("?holders=1&minAccountValue=50", "214"),
        ("?holders=1&minAccountValue=0", "3214"),
        ("?search=oVEN", "2"),
        ("?search=0xAA00000000000000000000000000000000000001", "1"),
        ("?search=nobody", ""),
    ] {
        let order = harness.order(&format!("traders{query}"), "traders").await;
        assert_eq!(order, expected, "{query}");
    }
    let body = harness.body("traders?search=000&limit=1").await;
    assert_eq!(body["total"], 3);
    let body = harness.body("traders?search=0000004&holders=1").await;
    assert_eq!(body["traders"][0]["pnl"], Value::Null);
    assert_eq!(body["traders"][0]["volume"], Value::Null);

    for bad in [
        "limit=0",
        "limit=1001",
        "sort=tvl",
        "period=year",
        "order=up",
        "minAccountValue=NaN",
        "holders=2",
        "page=2",
    ] {
        let path = format!("traders?{bad}");
        let (body, _) = harness.get(&path, StatusCode::BAD_REQUEST).await;
        assert_eq!(body["code"], "VALIDATION_ERROR", "{bad}");
    }
    assert_eq!(harness.upstream.calls(), ["leaderboard"]);
}

#[tokio::test]
async fn who_only_holds_is_left_out_and_counted() {
    let harness = Harness::start(CACHED).await;
    let address = "0xAA00000000000000000000000000000000000002";
    for (query, expected, left_out) in [
        ("period=week", "34", 2),
        ("period=week&sort=accountValue", "43", 2),
        ("period=week&holders=0", "34", 2),
        ("period=week&holders=1", "1324", 0),
        // Only those that would match are counted.
        ("period=week&minAccountValue=300", "", 1),
        ("period=week&search=oven", "", 1),
        // One wallet by its whole address, whatever it is.
        (&format!("period=week&search={address}"), "2", 0),
        // The same wallets trade in another period.
        ("period=day", "1234", 0),
    ] {
        let path = format!("traders?{query}");
        assert_eq!(harness.order(&path, "traders").await, expected, "{query}");
        let body = harness.body(&path).await;
        assert_eq!(body["holdersLeftOut"], left_out, "{query}");
        assert_eq!(body["total"], expected.len(), "{query}");
    }
    assert_eq!(harness.service.ranking().await.unwrap().rows().len(), 4);
}

#[tokio::test]
async fn vaults_leave_out_closed_ones_and_the_parts_of_others() {
    let harness = Harness::start(CACHED).await;
    let body = harness.body("vaults?limit=1").await;
    assert_eq!(body["sourceUrl"], "https://app.hyperliquid.xyz/vaults");
    assert_eq!(body["total"], 2);
    assert_eq!(
        body["vaults"],
        json!([{
            "address": HLP, "name": "Hyperliquidity Provider (HLP)",
            "leader": "0xcc00000000000000000000000000000000000001", "relationship": "parent",
            "tvl": 140170351.67, "apr": 0.0753, "pnl": 81.25, "createdAt": 1_683_243_596_849u64,
            "closed": false
        }])
    );
    let body = harness.body("vaults?period=week&limit=1").await;
    assert_eq!(body["vaults"][0]["pnl"], Value::Null);

    for (query, expected) in [
        ("", "31"),
        ("?order=asc", "13"),
        ("?sort=createdAt", "13"),
        ("?minTvl=21", "3"),
        ("?closed=true", "31c"),
        ("?closed=false", "31"),
        // Named, a part of HLP is found.
        ("?search=hlp", "3a"),
        ("?search=snipe", ""),
        ("?search=snipe&closed=true", "c"),
    ] {
        let order = harness.order(&format!("vaults{query}"), "vaults").await;
        assert_eq!(order, expected, "{query}");
    }
    for bad in ["sort=roi", "closed=maybe", "minAccountValue=1"] {
        let path = format!("vaults?{bad}");
        harness.get(&path, StatusCode::BAD_REQUEST).await;
    }
    assert_eq!(harness.upstream.calls(), ["vaults"]);
}

#[tokio::test]
async fn names_join_both_files_which_are_downloaded_one_at_a_time() {
    let harness = Harness::start(CACHED).await;
    let requests = (0..8).map(|_| harness.body("names"));
    let bodies = futures_util::future::join_all(requests).await;
    assert_eq!(harness.upstream.calls().len(), 2);
    assert_eq!(harness.upstream.most_running.load(Ordering::SeqCst), 1);

    let body = &bodies[0];
    assert_eq!(body["stale"], false);
    assert_eq!(body["columns"], json!(["address", "name", "kind"]));
    assert_eq!(
        body["names"],
        json!([
            [CHILD, "HLP Strategy A", "vault"],
            [OPEN, "Long Long Long Long Long Long Long Long", "vault"],
            [HLP, "Hyperliquidity Provider (HLP)", "vault"],
            [
                "0xaa00000000000000000000000000000000000002",
                "Oven Knight",
                "wallet"
            ],
        ])
    );
    harness.get("names?limit=1", StatusCode::BAD_REQUEST).await;
}

#[tokio::test]
async fn names_of_one_file_are_an_answer() {
    let harness = Harness::start(CACHED).await;
    let upstream = &harness.upstream;
    upstream.leaderboard_status.store(503, Ordering::SeqCst);
    let (body, headers) = harness.get("names", StatusCode::OK).await;
    assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
    assert_eq!(body["stale"], true);
    assert_eq!(body["names"].as_array().unwrap().len(), 3);
    assert!(body["fetchedAt"].as_u64().unwrap() > WRITTEN / 2);

    let harness = Harness::start(CACHED).await;
    let upstream = &harness.upstream;
    upstream.leaderboard_status.store(503, Ordering::SeqCst);
    upstream.vaults_status.store(503, Ordering::SeqCst);
    let (body, _) = harness.get("names", StatusCode::BAD_GATEWAY).await;
    assert_eq!(body["code"], "UPSTREAM_REQUEST_FAILED");
}

#[tokio::test]
async fn a_file_that_breaks_off_or_changes_shape_replaces_nothing() {
    let harness = Harness::start(EXPIRES).await;
    let upstream = &harness.upstream;
    upstream.breaks_off.store(true, Ordering::SeqCst);
    let (body, _) = harness.get("traders", StatusCode::BAD_GATEWAY).await;
    assert_eq!(body["code"], "UPSTREAM_REQUEST_FAILED");
    upstream.breaks_off.store(false, Ordering::SeqCst);
    upstream.changed.store(true, Ordering::SeqCst);
    let (body, _) = harness.get("vaults", StatusCode::BAD_GATEWAY).await;
    assert_eq!(body["code"], "UPSTREAM_DATA_INVALID");
    upstream.changed.store(false, Ordering::SeqCst);

    tokio::time::sleep(EXPIRES).await;
    let good = harness.service.ranking().await.unwrap();
    assert!(!good.stale);
    for broken in [&upstream.breaks_off, &upstream.changed] {
        broken.store(true, Ordering::SeqCst);
        tokio::time::sleep(EXPIRES * 2).await;
        let kept = harness.service.ranking().await.unwrap();
        assert!(kept.stale);
        assert_eq!(kept.fetched_at, good.fetched_at);
        assert_eq!(kept.rows().len(), 4);
        broken.store(false, Ordering::SeqCst);
    }
    tokio::time::sleep(EXPIRES * 2).await;
    let new = harness.service.ranking().await.unwrap();
    assert!(!new.stale && new.fetched_at > good.fetched_at);
}

/// The census reads these, without a viewer.
#[tokio::test]
async fn the_ranking_gives_addresses_values_and_its_age() {
    let harness = Harness::start(CACHED).await;
    let ranking = harness.service.ranking().await.unwrap();
    assert_eq!(ranking.written_at(), Some(WRITTEN));
    assert!(!ranking.stale && ranking.fetched_at > 1_700_000_000_000);
    let first = &ranking.rows()[0];
    assert_eq!(
        &*first.address,
        "0xaa00000000000000000000000000000000000001"
    );
    assert_eq!(first.account_value, Some(1000.5));
    let month = first.performance.of(Period::Month);
    assert_eq!((month.pnl, month.volume), (Some(-50.25), Some(900.0)));

    let vaults = harness.service.all_vaults().await.unwrap();
    let parts: Vec<_> = vaults.rows().iter().filter(|row| row.is_child()).collect();
    assert_eq!(parts.len(), 1);
    assert_eq!(&*parts[0].address, CHILD);
}
