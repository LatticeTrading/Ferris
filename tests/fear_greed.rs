//! Fear & Greed proxy coverage over a loopback fixture of alternative.me's
//! `GET /fng/?limit=0`. Payload shape follows the live API as observed on
//! 2026-12-20: newest first, numbers as strings, Unix-second UTC midnights,
//! `time_until_update` on the newest row only.

use std::{
    sync::{
        atomic::{AtomicU16, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use axum::{
    extract::{RawQuery, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use ferris_market_data_backend::fear_greed::{self, FearGreedConfig, FearGreedService};
use serde_json::{json, Value};

const DAY: u64 = 86_400;
/// 2026-12-20T00:00:00Z.
const LATEST: u64 = 1_797_724_800;

#[derive(Default)]
struct Upstream {
    /// Query strings in arrival order.
    calls: Mutex<Vec<String>>,
    /// Status every request is answered with; 0 serves the fixture.
    forced_status: AtomicU16,
    /// `time_until_update` on the newest row, seconds.
    until_update: AtomicU64,
    /// Requests are not answered while a test holds this for writing.
    gate: tokio::sync::RwLock<()>,
}

impl Upstream {
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    async fn respond(&self, query: String) -> Response {
        self.calls.lock().unwrap().push(query);
        let _open = self.gate.read().await;
        match self.forced_status.load(Ordering::SeqCst) {
            0 => Json(fixture(self.until_update.load(Ordering::SeqCst))).into_response(),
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

/// 40 days ending at `LATEST`, value = days ago + 10, with day 3 missing (as
/// upstream has real gaps), a repeated day, and rows that must be skipped.
fn fixture(until_update: u64) -> Value {
    let mut data = Vec::new();
    for ago in 0..40u64 {
        if ago == 3 {
            continue;
        }
        let mut row = json!({
            "value": (ago + 10).to_string(),
            "value_classification": "Extreme Fear",
            "timestamp": (LATEST - ago * DAY).to_string(),
        });
        if ago == 0 {
            row["time_until_update"] = json!(until_update.to_string());
        }
        if ago == 5 {
            // A number instead of a string, and no label.
            row["value"] = json!(15);
            row.as_object_mut().unwrap().remove("value_classification");
        }
        data.push(row);
        if ago == 10 {
            // Repeated day: the first copy wins.
            data.push(
                json!({"value": "99", "value_classification": "Extreme Greed",
                "timestamp": (LATEST - 10 * DAY).to_string()}),
            );
        }
    }
    data.push(json!({"value": "n/a", "timestamp": "1"}));
    data.push(json!({"value": "150", "timestamp": "2"}));
    data.push(json!({"value": "50"}));
    json!({"name": "Fear and Greed Index", "data": data, "metadata": {"error": null}})
}

struct Harness {
    upstream: Arc<Upstream>,
    base: String,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Harness {
    async fn start(ttl: Duration, until_update: u64) -> Self {
        let upstream = Arc::new(Upstream::default());
        upstream.until_update.store(until_update, Ordering::SeqCst);
        let mock = Router::new()
            .route(
                "/fng/",
                get(
                    |State(upstream): State<Arc<Upstream>>, RawQuery(query): RawQuery| async move {
                        upstream.respond(query.unwrap_or_default()).await
                    },
                ),
            )
            .with_state(upstream.clone());
        let (upstream_base, upstream_task) = serve(mock).await;
        let service = FearGreedService::new(FearGreedConfig {
            base_url: upstream_base,
            ttl,
            failure_backoff: ttl,
            request_timeout: Duration::from_secs(2),
        })
        .unwrap();
        let (base, task) = serve(fear_greed::router(service)).await;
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

fn ms(seconds: u64) -> u64 {
    seconds * 1000
}

const CACHED: Duration = Duration::from_secs(3600);
const FAR: u64 = 50_000;

#[tokio::test]
async fn index_is_projected_with_history_and_comparisons() {
    let harness = Harness::start(CACHED, FAR).await;
    let (body, headers) = harness.get("/v1/fear-greed", StatusCode::OK).await;

    assert_eq!(headers[header::CACHE_CONTROL], "public, max-age=300");
    assert_eq!(body["source"], "alternative.me");
    assert_eq!(
        body["sourceUrl"],
        "https://alternative.me/crypto/fear-and-greed-index/"
    );
    assert_eq!(body["stale"], false);
    let fetched_at = body["fetchedAt"].as_u64().unwrap();
    assert!(fetched_at > 1_700_000_000_000);
    let next = body["nextUpdateAt"].as_u64().unwrap();
    assert!((next - fetched_at).abs_diff(FAR * 1000) < 5_000);

    assert_eq!(
        body["current"],
        json!({"timestamp": ms(LATEST), "value": 10, "classification": "Extreme Fear"})
    );
    assert_eq!(body["yesterday"]["value"], 11);
    assert_eq!(body["lastWeek"]["value"], 17);
    assert_eq!(body["lastMonth"]["value"], 40);

    // 39 days survive: day 3 missing, the duplicate and the bad rows dropped.
    assert_eq!(body["total"], 39);
    let history = body["history"].as_array().unwrap();
    assert_eq!(history.len(), 39);
    assert_eq!(history[0], json!([ms(LATEST - 39 * DAY), 49]));
    assert_eq!(history[38], json!([ms(LATEST), 10]));
    assert!(history
        .windows(2)
        .all(|w| w[0][0].as_u64() < w[1][0].as_u64()));
    assert!(history.contains(&json!([ms(LATEST - 10 * DAY), 20])));

    // Upstream asked for the full history once.
    assert_eq!(harness.upstream.calls(), ["limit=0&format=json"]);
}

#[tokio::test]
async fn days_and_since_cut_the_history() {
    let harness = Harness::start(CACHED, FAR).await;

    let body = harness.body("/v1/fear-greed?days=3").await;
    assert_eq!(
        body["history"],
        json!([
            [ms(LATEST - 2 * DAY), 12],
            [ms(LATEST - DAY), 11],
            [ms(LATEST), 10]
        ])
    );
    assert_eq!(body["total"], 39);

    let body = harness.body("/v1/fear-greed?days=0").await;
    assert_eq!(body["history"], json!([]));
    assert_eq!(body["current"]["value"], 10);

    let since = ms(LATEST - 5 * DAY);
    let body = harness.body(&format!("/v1/fear-greed?since={since}")).await;
    // Day 3 is missing upstream.
    assert_eq!(body["history"].as_array().unwrap().len(), 5);
    assert_eq!(body["history"][0], json!([since, 15]));

    let body = harness
        .body(&format!("/v1/fear-greed?since={since}&days=2"))
        .await;
    assert_eq!(body["history"].as_array().unwrap().len(), 2);

    // A label upstream omitted is derived from the value.
    let body = harness.body("/v1/fear-greed?days=0").await;
    assert_eq!(body["current"]["classification"], "Extreme Fear");

    for bad in ["days=-1", "since=x", "limit=5"] {
        let (value, _) = harness
            .get(&format!("/v1/fear-greed?{bad}"), StatusCode::BAD_REQUEST)
            .await;
        assert_eq!(value["code"], "VALIDATION_ERROR", "{bad}");
    }
    assert_eq!(harness.upstream.calls().len(), 1);
}

#[tokio::test]
async fn concurrent_callers_share_one_refresh() {
    let harness = Harness::start(CACHED, FAR).await;
    let requests = (0..16).map(|_| harness.body("/v1/fear-greed?days=1"));
    for body in futures_util::future::join_all(requests).await {
        assert_eq!(body["current"]["value"], 10);
    }
    assert_eq!(harness.upstream.calls().len(), 1);
}

#[tokio::test]
async fn refresh_follows_the_daily_rollover() {
    // TTL is an hour, but upstream says the next value is due in 0 seconds,
    // so the refresh is due after the grace period, not the TTL.
    let harness = Harness::start(CACHED, 0).await;
    harness.body("/v1/fear-greed?days=0").await;
    harness.body("/v1/fear-greed?days=0").await;
    assert_eq!(harness.upstream.calls().len(), 1);

    // An expired TTL refreshes.
    let harness = Harness::start(Duration::ZERO, FAR).await;
    harness.body("/v1/fear-greed?days=0").await;
    harness.body("/v1/fear-greed?days=0").await;
    assert_eq!(harness.upstream.calls().len(), 2);
}

#[tokio::test]
async fn previous_day_is_served_early_while_the_rollover_refresh_runs() {
    // Upstream announced the next value for now, so the refresh is due after
    // the two-minute grace.
    let harness = Harness::start(CACHED, 0).await;
    let first = harness.body("/v1/fear-greed?days=1").await;
    let advance = |seconds| async move {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(seconds)).await;
        tokio::time::resume();
    };
    advance(121).await;

    let gate = harness.upstream.gate.write().await;
    let requests = (0..20).map(|_| harness.get("/v1/fear-greed?days=1", StatusCode::OK));
    for (body, headers) in futures_util::future::join_all(requests).await {
        assert_eq!(body["stale"], true);
        assert_eq!(body["fetchedAt"], first["fetchedAt"]);
        assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
    }
    drop(gate);
    let mut body = harness.body("/v1/fear-greed?days=1").await;
    while body["stale"] == true {
        body = harness.body("/v1/fear-greed?days=1").await;
    }
    assert_eq!(harness.upstream.calls().len(), 2);

    // Ten TTLs on, the caller waits for the refresh.
    advance(10 * 3600 + 1).await;
    let gate = harness.upstream.gate.write().await;
    let waiting = harness.body("/v1/fear-greed?days=1");
    assert!(tokio::time::timeout(Duration::from_millis(600), waiting)
        .await
        .is_err());
    drop(gate);
    let body = harness.body("/v1/fear-greed?days=1").await;
    assert_eq!(body["stale"], false);
    assert_eq!(harness.upstream.calls().len(), 3);
}

#[tokio::test]
async fn failed_refresh_serves_stale_then_errors_without_cache() {
    let harness = Harness::start(Duration::ZERO, FAR).await;
    harness.body("/v1/fear-greed?days=0").await;

    harness.upstream.forced_status.store(500, Ordering::SeqCst);
    let body = harness.body("/v1/fear-greed?days=2").await;
    assert_eq!(body["stale"], true);
    assert_eq!(body["current"]["value"], 10);
    assert_eq!(body["history"].as_array().unwrap().len(), 2);

    harness.upstream.forced_status.store(0, Ordering::SeqCst);
    let body = harness.body("/v1/fear-greed?days=0").await;
    assert_eq!(body["stale"], false);

    // Nothing cached: errors pass through.
    let cold = Harness::start(Duration::ZERO, FAR).await;
    cold.upstream.forced_status.store(502, Ordering::SeqCst);
    let (value, _) = cold.get("/v1/fear-greed", StatusCode::BAD_GATEWAY).await;
    assert_eq!(value["code"], "UPSTREAM_REQUEST_FAILED");

    cold.upstream.forced_status.store(429, Ordering::SeqCst);
    let (value, headers) = cold
        .get("/v1/fear-greed", StatusCode::SERVICE_UNAVAILABLE)
        .await;
    assert_eq!(value["code"], "UPSTREAM_RATE_LIMITED");
    assert_eq!(headers[header::RETRY_AFTER], "7");
}

#[tokio::test]
async fn backoff_holds_upstream_after_a_failure() {
    let harness = Harness::start(CACHED, FAR).await;
    harness.upstream.forced_status.store(500, Ordering::SeqCst);
    harness.get("/v1/fear-greed", StatusCode::BAD_GATEWAY).await;
    harness.upstream.forced_status.store(0, Ordering::SeqCst);
    // Still inside the backoff: the cached error is returned.
    harness.get("/v1/fear-greed", StatusCode::BAD_GATEWAY).await;
    assert_eq!(harness.upstream.calls().len(), 1);
}

#[tokio::test]
#[ignore = "calls api.alternative.me"]
async fn live_upstream() {
    let service = FearGreedService::new(FearGreedConfig::default()).unwrap();
    let (base, _task) = serve(fear_greed::router(service)).await;
    let body: Value = reqwest::get(format!("{base}/v1/fear-greed"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(body["current"]["value"].as_u64().unwrap() <= 100);
    assert!(body["total"].as_u64().unwrap() > 3000);
    assert_eq!(
        body["history"][0][0].as_u64().unwrap(),
        1_517_443_200_000,
        "history starts 2018-02-01"
    );
}
