//! `GET /v1/hyperliquid/apps` and the job that reads the daily files, over a
//! loopback copy of Hyperliquid's `stats-data` and `info`.

use std::{
    collections::{BTreeSet, HashMap},
    io::Write,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    extract::{Path, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use ferris_market_data_backend::{
    hyperliquid::{
        apps::{self, job, read, AppsConfig, KnownApp},
        budget::{Budget, Limits},
    },
    recorder::{Job, Recorder, RecorderConfig, DAY, HOUR},
};
use serde_json::{json, Value};

#[allow(dead_code)]
#[path = "support/series.rs"]
mod support;

const HEADER: &str = "time,user,coin,side,px,sz,crossed,special_trade_type,tif,is_trigger,\
                      counterparty,closed_pnl,twap_id,builder_fee\n";

#[derive(Default)]
struct Upstream {
    /// By address and date, `0xa/20261224`.
    files: Mutex<HashMap<String, String>>,
    /// What is answered instead of a file.
    broken: Mutex<HashMap<String, StatusCode>>,
    calls: Mutex<Vec<String>>,
}

impl Upstream {
    /// `fills` are user, coin, dollars and fee.
    fn publish(&self, address: &str, day: i64, fills: &[(&str, &str, f64, f64)]) {
        let rows = fills.iter().map(|(user, coin, usd, fee)| {
            format!(
                "2026-12-24T00:00:00Z,{user},{coin},Bid,2,{},true,Na,Ioc,false,0xf,0,0,{fee}\n",
                usd / 2.0
            )
        });
        let csv = format!("{HEADER}{}", rows.collect::<String>());
        self.files.lock().unwrap().insert(name(address, day), csv);
    }

    fn asked(&self) -> Vec<String> {
        std::mem::take(&mut self.calls.lock().unwrap())
    }
}

fn name(address: &str, day: i64) -> String {
    let date = chrono::DateTime::from_timestamp_millis(day * DAY).unwrap();
    format!("{address}/{}", date.format("%Y%m%d"))
}

async fn file(
    State(upstream): State<Arc<Upstream>>,
    Path((address, date)): Path<(String, String)>,
) -> Response {
    let name = format!("{address}/{}", date.trim_end_matches(".csv.lz4"));
    upstream.calls.lock().unwrap().push(name.clone());
    if let Some(status) = upstream.broken.lock().unwrap().get(&name) {
        return status.into_response();
    }
    match upstream.files.lock().unwrap().get(&name) {
        Some(csv) => {
            let mut file = lz4_flex::frame::FrameEncoder::new(Vec::new());
            file.write_all(csv.as_bytes()).unwrap();
            file.finish().unwrap().into_response()
        }
        None => StatusCode::FORBIDDEN.into_response(),
    }
}

/// 1,000 dollars on each of the last 15 days, and less on the running one.
async fn info(Json(body): Json<Value>) -> Json<Value> {
    assert_eq!(body["type"], "userFees");
    let today = now().div_euclid(DAY);
    let days: Vec<_> = (0..=14)
        .map(|ago| {
            let date = chrono::DateTime::from_timestamp_millis((today - ago) * DAY).unwrap();
            let volume = if ago == 0 { "1.0" } else { "1000.0" };
            json!({"date": date.format("%Y-%m-%d").to_string(), "userCross": "0.0",
                "userAdd": "0.0", "exchange": volume})
        })
        .collect();
    Json(json!({"dailyUserVlm": days, "feeSchedule": {}}))
}

fn now() -> i64 {
    std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as i64
}

/// The last day whose files should be out.
fn newest() -> i64 {
    (now() - 8 * HOUR).div_euclid(DAY) - 2
}

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    base
}

struct Harness {
    upstream: Arc<Upstream>,
    folder: PathBuf,
    config: AppsConfig,
    budget: Budget,
}

impl Drop for Harness {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.folder);
    }
}

impl Harness {
    async fn start(name: &str) -> Self {
        let upstream = Arc::new(Upstream::default());
        let mock = Router::new()
            .route("/stats/builder_fills/:address/:date", get(file))
            .route("/info", post(info))
            .with_state(upstream.clone());
        let base = serve(mock).await;
        let app = |id: &str, name: &str, addresses: &[&str]| KnownApp {
            id: id.into(),
            name: name.into(),
            url: Some(format!("https://{id}.example")),
            addresses: addresses
                .iter()
                .map(|address| address.to_string())
                .collect(),
        };
        let config = AppsConfig {
            stats_url: format!("{base}/stats"),
            apps: vec![
                app("phantom", "Phantom", &["0xa"]),
                app("metamask", "MetaMask", &["0xb", "0xc"]),
                app("rabby", "Rabby", &["0xd"]),
            ],
            days: 2,
            pause: Duration::ZERO,
            ..AppsConfig::new(&base)
        };
        let folder = format!("ferris-hyperliquid-apps-{}-{name}", std::process::id());
        let folder = std::env::temp_dir().join(folder);
        let _ = std::fs::remove_dir_all(&folder);
        Self {
            upstream,
            folder,
            config,
            budget: Budget::new(Limits::default()),
        }
    }

    /// A process that does the job, until it has asked for `last`.
    async fn record(&self, last: String) -> Recorder {
        let recorder = Recorder::start(RecorderConfig {
            path: Some(self.folder.clone()),
            read: None,
            jobs: Some(BTreeSet::from([Job::Apps])),
        })
        .await;
        job::start(&recorder, self.config.clone(), self.budget.clone()).unwrap();
        for _ in 0..250 {
            if self.upstream.calls.lock().unwrap().contains(&last) {
                // The answer has to be stored too.
                tokio::time::sleep(Duration::from_millis(100)).await;
                return recorder;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("it does not ask for {last}");
    }

    async fn ask(&self, recorder: &Recorder, query: &str) -> (StatusCode, HeaderMap, Value) {
        let base = serve(apps::router(recorder.clone(), self.config.clone())).await;
        let response = reqwest::get(format!("{base}/v1/hyperliquid/apps{query}"))
            .await
            .unwrap();
        let (status, headers) = (response.status(), response.headers().clone());
        (status, headers, response.json().await.unwrap())
    }
}

#[tokio::test]
async fn the_files_of_two_days_become_rows_shares_and_series() {
    let harness = Harness::start("rows").await;
    let day = newest();
    let upstream = &harness.upstream;
    upstream.publish(
        "0xa",
        day,
        &[("0x1", "BTC", 90.0, 0.05), ("0x2", "xyz:GOLD", 30.0, 0.07)],
    );
    upstream.publish("0xa", day - 1, &[("0x1", "BTC", 60.0, 0.0)]);
    // Two addresses of one app, with a wallet that uses both.
    upstream.publish(
        "0xb",
        day,
        &[("0x1", "@107", 10.0, 0.0), ("0x3", "ETH", 10.0, 0.0)],
    );
    upstream.publish("0xc", day, &[("0x1", "ETH", 20.0, 0.0)]);
    let recorder = harness.record(name("0xd", day - 1)).await;

    let (status, headers, body) = harness.ask(&recorder, "?days=1").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(headers[header::CACHE_CONTROL], "public, max-age=300");
    assert_eq!(
        (&body["source"], &body["stale"]),
        (&json!("hyperliquid"), &json!(false))
    );
    assert_eq!(body["from"], day * DAY);
    assert_eq!(body["to"], (day + 1) * DAY);
    assert!((now() - body["fetchedAt"].as_i64().unwrap()).abs() < 60_000);
    assert_eq!((&body["days"], &body["daysStored"]), (&json!(1), &json!(2)));
    assert_eq!(body["exchangeVolumeUsd"], 1_000.0);
    // Rabby has no file on either day: no trades, and no row.
    assert_eq!(body["apps"].as_array().unwrap().len(), 2);
    let phantom = &body["apps"][0];
    assert_eq!(phantom["id"], "phantom");
    assert_eq!(
        (&phantom["name"], &phantom["url"]),
        (&json!("Phantom"), &json!("https://phantom.example"))
    );
    assert_eq!(
        (&phantom["volumeUsd"], &phantom["previousVolumeUsd"]),
        (&json!(120.0), &json!(60.0))
    );
    assert_eq!(
        (&phantom["sharePercent"], &phantom["walletsPerDay"]),
        (&json!(6.0), &json!(2.0))
    );
    assert_eq!(phantom["builderDexVolumeUsd"], 30.0);
    assert!((phantom["feesUsd"].as_f64().unwrap() - 0.12).abs() < 1e-12);
    assert!((phantom["feeBps"].as_f64().unwrap() - 10.0).abs() < 1e-9);
    let metamask = &body["apps"][1];
    assert_eq!(
        (&metamask["volumeUsd"], &metamask["walletsPerDay"]),
        (&json!(40.0), &json!(2.0))
    );
    assert_eq!(
        (&metamask["previousVolumeUsd"], &metamask["feeBps"]),
        (&json!(0.0), &json!(0.0))
    );

    // A week that is still being fetched: what there is, and no share.
    let (_, headers, body) = harness.ask(&recorder, "").await;
    assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
    assert_eq!((&body["days"], &body["daysStored"]), (&json!(7), &json!(2)));
    assert_eq!(body["from"], (day - 1) * DAY);
    assert_eq!(body["apps"][0]["volumeUsd"], 180.0);
    assert_eq!(body["apps"][0]["sharePercent"], Value::Null);

    for query in ["?days=2", "?days=x", "?period=7"] {
        let (status, _, body) = harness.ask(&recorder, query).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}");
        assert_eq!(body["code"], "VALIDATION_ERROR");
    }
    // One request of weight 20, for the exchange's volume.
    assert_eq!(harness.budget.last_minute_of("hyperliquidApps"), 20);

    let mut setup = support::Setup::new();
    setup.recorder = Some(recorder.clone());
    let series = setup.start().await;
    let id = "hyperliquid.app.phantom.volume";
    assert_eq!(series.ids("?search=phantom").await, [id]);
    assert!(!series.ids("").await.contains(&id.to_string()));
    let body = series.body(&format!("/v1/series/{id}")).await;
    assert_eq!(
        support::points(&body),
        [((day - 1) * DAY, 60.0), (day * DAY, 120.0)]
    );
    assert_eq!(
        (&body["unit"], &body["shape"]),
        (&json!("usd"), &json!("flow"))
    );
    recorder.stop().await;
}

#[tokio::test]
async fn a_restart_asks_only_for_what_failed_and_for_new_addresses() {
    let mut harness = Harness::start("restart").await;
    let day = newest();
    let upstream = harness.upstream.clone();
    for day in [day, day - 1] {
        upstream.publish("0xa", day, &[("0x1", "BTC", 90.0, 0.0)]);
        upstream.publish("0xd", day, &[("0x1", "BTC", 10.0, 0.0)]);
    }
    let broken = (name("0xd", day), StatusCode::INTERNAL_SERVER_ERROR);
    upstream.broken.lock().unwrap().extend([broken]);
    let recorder = harness.record(name("0xd", day - 1)).await;
    // Not known is not zero.
    let (_, _, body) = harness.ask(&recorder, "?days=1").await;
    assert_eq!(body["apps"][0]["id"], "phantom");
    let rabby = &body["apps"][1];
    assert_eq!(
        (&rabby["id"], &rabby["volumeUsd"]),
        (&json!("rabby"), &Value::Null)
    );
    assert_eq!(rabby["previousVolumeUsd"], 10.0);
    recorder.stop().await;
    upstream.asked();

    upstream.broken.lock().unwrap().clear();
    harness.config.apps[0].addresses.push("0xe".into());
    let recorder = harness.record(name("0xe", day - 1)).await;
    let (_, _, body) = harness.ask(&recorder, "?days=1").await;
    assert_eq!(body["apps"][1]["volumeUsd"], 10.0);
    let expected = [
        name("0xa", day),
        name("0xe", day),
        name("0xd", day),
        name("0xa", day - 1),
        name("0xe", day - 1),
    ];
    assert_eq!(upstream.asked(), expected);
    recorder.stop().await;
}

#[tokio::test]
async fn a_day_nobody_has_a_file_for_is_not_a_day_without_trades() {
    let mut harness = Harness::start("unpublished").await;
    harness.config.days = 1;
    let recorder = harness.record(name("0xd", newest())).await;
    let (status, headers, body) = harness.ask(&recorder, "?days=1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
    assert_eq!(
        (&body["daysStored"], &body["apps"]),
        (&json!(0), &json!([]))
    );
    assert_eq!(
        (&body["to"], &body["fetchedAt"]),
        (&Value::Null, &Value::Null)
    );
    assert_eq!(read::traded(&recorder).await.unwrap(), BTreeSet::new());
    recorder.stop().await;

    // Without a recorder there is nothing to read, and with the source
    // switched off nothing is said.
    let off = Recorder::start(RecorderConfig::default()).await;
    let (status, _, body) = harness.ask(&off, "").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "RECORDER_OFF");
    harness.config.off = true;
    let (status, _, body) = harness.ask(&off, "").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "SOURCE_OFF");
}
