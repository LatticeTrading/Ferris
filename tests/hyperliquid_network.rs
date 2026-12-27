//! `GET /v1/hyperliquid/network` and the job behind its history, over a
//! loopback copy of Hyperliquid's `POST /info` and of DefiLlama. The replies
//! are recorded on 2026-12-27, cut to a few rows.

use std::{
    collections::{BTreeSet, HashSet},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    extract::State,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use ferris_market_data_backend::{
    defillama::{DefiLlamaConfig, DefiLlamaService},
    hyperliquid::{
        budget::{Budget, Limits},
        network::{self, record, NetworkConfig, NetworkService},
    },
    recorder::{Job, Recorder, RecorderConfig, DAY},
};
use serde_json::{json, Value};

#[allow(dead_code)]
#[path = "support/series.rs"]
mod support;

const FUND: &str = "0xfefefefefefefefefefefefefefefefefefefefe";
const CACHED: Duration = Duration::from_secs(3600);

#[derive(Default)]
struct Upstream {
    /// What was asked of Hyperliquid, in arrival order.
    calls: Mutex<Vec<Value>>,
    /// Types that are answered with this status instead.
    broken: Mutex<HashSet<&'static str>>,
    forced_status: Mutex<Option<StatusCode>>,
    /// The fund's fills, page by page; the recorded ones when empty.
    pages: Mutex<Vec<Value>>,
}

impl Upstream {
    fn calls_of(&self, kind: &str) -> Vec<Value> {
        let calls = self.calls.lock().unwrap();
        let of_kind = calls.iter().filter(|call| call["type"] == kind);
        of_kind.cloned().collect()
    }

    fn breaks(&self, kinds: &[&'static str]) {
        *self.broken.lock().unwrap() = kinds.iter().copied().collect();
    }

    fn force(&self, status: StatusCode) {
        *self.forced_status.lock().unwrap() = Some(status);
    }

    fn respond(&self, kind: &str, answer: impl FnOnce() -> Value) -> Response {
        if let Some(status) = *self.forced_status.lock().unwrap() {
            return (status, [(header::RETRY_AFTER, "7")], "no").into_response();
        }
        if self.broken.lock().unwrap().contains(kind) {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
        Json(answer()).into_response()
    }
}

fn recorded(name: &str) -> Value {
    let root = env!("CARGO_MANIFEST_DIR");
    let path = format!("{root}/tests/fixtures/{name}.json");
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

async fn info(State(upstream): State<Arc<Upstream>>, Json(body): Json<Value>) -> Response {
    let kind = body["type"].as_str().unwrap().to_string();
    upstream.calls.lock().unwrap().push(body);
    upstream.respond(&kind, || match kind.as_str() {
        "spotClearinghouseState" => recorded("hyperliquid/assistance_fund"),
        "userFillsByTime" => {
            let mut pages = upstream.pages.lock().unwrap();
            match pages.is_empty() {
                true => recorded("hyperliquid/fund_fills"),
                false => pages.remove(0),
            }
        }
        "spotMetaAndAssetCtxs" => recorded("hyperliquid/spot_contexts"),
        "validatorSummaries" => recorded("hyperliquid/validators"),
        "perpDeployAuctionStatus" => recorded("hyperliquid/perp_auction"),
        "spotDeployState" => recorded("hyperliquid/spot_deploy_state"),
        other => panic!("nobody should ask for {other}"),
    })
}

async fn revenue(State(upstream): State<Arc<Upstream>>) -> Response {
    upstream.respond("revenue", || recorded("defillama/hyperliquid_revenue"))
}

struct Harness {
    upstream: Arc<Upstream>,
    service: NetworkService,
    budget: Budget,
    base: String,
}

impl Harness {
    /// `ttl` applies to every cache and to the failure backoff.
    async fn start(ttl: Duration) -> Self {
        let upstream = Arc::new(Upstream::default());
        let mock = Router::new()
            .route("/info", post(info))
            .route("/summary/fees/hyperliquid", get(revenue))
            .with_state(upstream.clone());
        let base_url = serve(mock).await;
        let defillama = DefiLlamaService::new(DefiLlamaConfig {
            base_url: base_url.clone(),
            protocol_ttl: ttl,
            failure_backoff: ttl,
            ..DefiLlamaConfig::default()
        });
        let budget = Budget::new(Limits::default());
        let config = NetworkConfig {
            ttl,
            auctions_ttl: ttl,
            failure_backoff: ttl,
            ..NetworkConfig::new(&base_url)
        };
        let service = NetworkService::new(config, budget.clone(), defillama.unwrap()).unwrap();
        Self {
            upstream,
            base: serve(network::router(service.clone())).await,
            service,
            budget,
        }
    }

    async fn ask(&self, query: &str) -> (StatusCode, HeaderMap, Value) {
        let url = format!("{}/v1/hyperliquid/network{query}", self.base);
        let response = reqwest::get(url).await.unwrap();
        let (status, headers) = (response.status(), response.headers().clone());
        (status, headers, response.json().await.unwrap())
    }

    async fn body(&self) -> Value {
        let (status, _, body) = self.ask("").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body
    }
}

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    base
}

fn now() -> i64 {
    std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as i64
}

fn near(value: &Value, expected: f64) {
    let value = value.as_f64().unwrap_or_else(|| panic!("{value}"));
    let off = (value - expected).abs();
    assert!(
        off <= expected.abs() * 1e-9,
        "{value} instead of {expected}"
    );
}

#[tokio::test]
async fn every_part_is_projected_from_one_request_each() {
    let harness = Harness::start(CACHED).await;
    let (status, headers, body) = harness.ask("").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(headers[header::CACHE_CONTROL], "public, max-age=60");
    assert_eq!(body["source"], "hyperliquid");
    assert_eq!(body["sourceUrl"], "https://app.hyperliquid.xyz");
    assert_eq!(
        (&body["stale"], &body["failed"]),
        (&json!(false), &json!([]))
    );

    let fund = &body["assistanceFund"];
    near(&fund["hype"], 50_572_141.684_739_23);
    near(&fund["costUsd"], 1_543_687_378.5403094);
    let bought = 69.135 * 81.82 + 69.19 * 144.52 + 69.077 * 144.76;
    near(&fund["bought24hUsd"], bought);

    near(&body["supply"]["circulating"], 300_397_342.9768193);
    near(&body["supply"]["total"], 998_508_979.859859);

    // Four validators, of which the last two are out: they count as staked
    // and not towards the yield.
    let staking = &body["staking"];
    let stakes = [6_404_782.49392165, 5_140_779.0903848, 103.0, 1_275.59751782];
    near(&staking["hype"], stakes.iter().sum());
    let apr = stakes[0] * 2.15047256 + stakes[1] * 2.1280718;
    near(&staking["aprPercent"], apr / (stakes[0] + stakes[1]));
    let counts = ["validators", "active", "jailed"].map(|name| staking[name].as_u64().unwrap());
    assert_eq!(counts, [4, 2, 1]);

    // The running day has a point too, of 0.
    let revenue = json!({"source": "defillama", "day": 1_798_243_200_000u64,
        "dayUsd": 1_328_658.0, "days30Usd": 84_938_052.0});
    assert_eq!(body["revenue"], revenue);

    let auctions = json!([
        {"kind": "perp", "startedAt": 1_798_322_400_000u64, "durationMs": 111_600_000,
         "startHype": 1205.95568, "currentHype": 935.70452889},
        {"kind": "spot", "startedAt": 1_798_322_400_000u64, "durationMs": 111_600_000,
         "startHype": 500.0, "currentHype": 500.0},
    ]);
    assert_eq!(body["auctions"], auctions);

    // Asked once, whoever asks again, and counted.
    assert_eq!(harness.body().await["fetchedAt"], body["fetchedAt"]);
    assert_eq!(harness.upstream.calls.lock().unwrap().len(), 6);
    let asked = &harness.upstream.calls_of("userFillsByTime")[0];
    assert_eq!(
        (&asked["user"], &asked["aggregateByTime"]),
        (&json!(FUND), &json!(true))
    );
    assert_eq!(harness.budget.last_minute(), 2 + 21 + 20 * 4);

    let (status, _, refused) = harness.ask("?days=1").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(refused["code"], "VALIDATION_ERROR");
}

#[tokio::test]
async fn a_busy_day_is_read_page_by_page_and_no_fill_counts_twice() {
    let harness = Harness::start(CACHED).await;
    let start = now() - DAY + 60_000;
    let fill = |id: i64, side: &str| {
        json!({"coin": "@107", "px": "2.0", "sz": "1.5", "side": side, "tid": id,
            "time": start + id / 2})
    };
    let first: Vec<_> = (0..2_000).map(|id| fill(id, "B")).collect();
    // It begins with the millisecond the first page ended in.
    let mut second = vec![fill(1_998, "B"), fill(1_999, "B"), fill(2_000, "B")];
    // Neither a sale nor another coin is HYPE bought.
    second.push(fill(2_001, "A"));
    second.push(
        json!({"coin": "@1", "px": "9", "sz": "9", "side": "B", "tid": 5_000,
        "time": start + 2_000}),
    );
    *harness.upstream.pages.lock().unwrap() = vec![json!(first), json!(second)];

    let body = harness.body().await;
    near(&body["assistanceFund"]["bought24hUsd"], 2_001.0 * 3.0);
    let asked = harness.upstream.calls_of("userFillsByTime");
    assert_eq!(asked.len(), 2);
    assert_eq!(asked[1]["startTime"], start + 999);
}

#[tokio::test]
async fn a_part_that_fails_is_null_and_named() {
    let harness = Harness::start(CACHED).await;
    let broken = [
        "userFillsByTime",
        "validatorSummaries",
        "spotDeployState",
        "revenue",
    ];
    harness.upstream.breaks(&broken);
    let (status, headers, body) = harness.ask("").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
    assert_eq!(
        body["failed"],
        json!(["assistanceFund", "staking", "revenue", "auctions"])
    );
    assert_eq!(
        (&body["staking"], &body["revenue"]),
        (&Value::Null, &Value::Null)
    );
    // What did come of a member stays.
    assert_eq!(body["assistanceFund"]["bought24hUsd"], Value::Null);
    near(&body["assistanceFund"]["hype"], 50_572_141.684_739_23);
    assert_eq!(body["auctions"].as_array().unwrap().len(), 1);
    assert_eq!(body["auctions"][0]["kind"], "perp");
    near(&body["supply"]["total"], 998_508_979.859859);
}

#[tokio::test]
async fn failures_serve_the_last_copy_and_a_refusal_says_when_to_come_back() {
    let harness = Harness::start(Duration::ZERO).await;
    let first = harness.body().await;
    harness.upstream.force(StatusCode::BAD_GATEWAY);
    let (_, headers, body) = harness.ask("").await;
    assert_eq!(
        (&body["stale"], &body["failed"]),
        (&json!(true), &json!([]))
    );
    assert_eq!(body["staking"], first["staking"]);
    assert_eq!(headers[header::CACHE_CONTROL], "no-cache");

    // With nothing to fall back on, the error is the answer.
    let cold = Harness::start(CACHED).await;
    cold.upstream.force(StatusCode::TOO_MANY_REQUESTS);
    let (status, headers, body) = cold.ask("").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "UPSTREAM_RATE_LIMITED");
    assert_eq!(headers[header::RETRY_AFTER], "7");
    // The ledger knows, so background work stands back.
    assert!(cold.budget.ask("job", 1).is_err());
}

struct Folder(PathBuf);

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn the_job_keeps_the_balance_and_the_stake_of_each_day_once() {
    let harness = Harness::start(CACHED).await;
    // One of the two fails: the other is stored without it.
    harness.upstream.breaks(&["validatorSummaries"]);
    let name = format!("ferris-hyperliquid-network-{}", std::process::id());
    let folder = Folder(std::env::temp_dir().join(name));
    let _ = std::fs::remove_dir_all(&folder.0);
    let config = |job| RecorderConfig {
        path: Some(folder.0.clone()),
        read: None,
        jobs: Some(BTreeSet::from([job])),
    };

    let recorder = Recorder::start(config(Job::Books)).await;
    record::start(&recorder, &harness.service);
    assert_eq!(record::days(&recorder).await.unwrap(), []);
    recorder.stop().await;

    let recorder = Recorder::start(config(Job::Network)).await;
    record::start(&recorder, &harness.service);
    let day = until(&recorder, |day| day.fund_hype.is_some()).await;
    assert_eq!(day.time, now().div_euclid(DAY) * DAY);
    assert_eq!(
        (day.fund_hype, day.staked_hype),
        (Some(50_572_141.684_739_23), None)
    );
    assert_eq!(harness.budget.last_minute_of("hyperliquidNetwork"), 22);
    recorder.stop().await;

    // After a restart it asks for what is missing, and only for that.
    harness.upstream.breaks(&[]);
    let recorder = Recorder::start(config(Job::Network)).await;
    record::start(&recorder, &harness.service);
    let day = until(&recorder, |day| day.staked_hype.is_some()).await;
    near(&json!(day.staked_hype), 11_546_940.1818242);
    assert_eq!(record::days(&recorder).await.unwrap().len(), 1);

    // The Data Chart has both as series.
    let mut setup = support::Setup::new();
    setup.recorder = Some(recorder.clone());
    let series = setup.start().await;
    let ids = series.ids("?asset=HYPE&group=Hyperliquid").await;
    assert_eq!(ids, ["asset.hype.assistance-fund", "asset.hype.staked"]);
    let body = series.body("/v1/series/asset.hype.assistance-fund").await;
    assert_eq!(support::points(&body), [(day.time, 50_572_141.684_739_23)]);
    assert_eq!(
        (&body["unit"], &body["stale"]),
        (&json!("coins"), &json!(false))
    );
    assert_eq!(harness.upstream.calls_of("spotClearinghouseState").len(), 1);
    recorder.stop().await;
}

async fn until(recorder: &Recorder, is_done: impl Fn(&record::Day) -> bool) -> record::Day {
    for _ in 0..200 {
        let days = record::days(recorder).await.unwrap();
        if let Some(day) = days.last().filter(|day| is_done(day)) {
            return *day;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("nothing was stored");
}
