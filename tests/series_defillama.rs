//! DefiLlama's series beyond value locked, over mocks of its replies as they
//! were on 2026-12-27.

use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::StatusCode;
use serde_json::{json, Value};

#[allow(dead_code)]
#[path = "support/series.rs"]
mod support;
use support::{points, Harness, Setup, Upstream};

const DAY: u64 = 86_400;

/// Unix seconds of the UTC midnight so many days ago.
fn ago(days: u64) -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    (now.as_secs() / DAY - days) * DAY
}

/// History as `(days ago, value)`.
fn days(body: &Value) -> Vec<(u64, f64)> {
    let days = points(body).into_iter();
    days.map(|(ms, value)| ((ago(0) - ms as u64 / 1000) / DAY, value))
        .collect()
}

async fn start(answer: fn(&str) -> Option<Value>) -> (std::sync::Arc<Upstream>, Harness) {
    let upstream = Upstream::start(move |path| Some(answer(path)?.to_string())).await;
    let mut setup = Setup::new();
    setup.defillama.base_url = upstream.base.clone();
    setup.defillama.stablecoins_base_url = upstream.base.clone();
    let harness = setup.start().await;
    (upstream, harness)
}

fn stablecoins(path: &str) -> Option<Value> {
    let chart = |now: f64| {
        json!([
            // The date is a text here, and only here.
            {"date": ago(3).to_string(), "totalCirculatingUSD": {"peggedUSD": 100.0}},
            {"date": ago(2).to_string(), "totalCirculatingUSD": {"peggedEUR": 7.0}},
            {"date": ago(1).to_string(), "totalCirculating": {"peggedUSD": 1.0},
             "totalCirculatingUSD": {"peggedUSD": now, "peggedJPY": 9e9}},
        ])
    };
    Some(match path {
        "/stablecoincharts/all" => chart(279e9),
        "/stablecoincharts/all?stablecoin=2" => chart(69e9),
        "/stablecoincharts/Hyperliquid%20L1" => chart(5e9),
        "/stablecoins" => json!({"peggedAssets": [
            {"id": "1", "symbol": "USDT", "chainCirculating": {
                "Tron": {"current": {"peggedUSD": 90e9}}, "BSC": {"current": {"peggedUSD": 9e9}}}},
            {"id": "2", "symbol": "USDC", "chainCirculating": {
                "Hyperliquid L1": {"current": {"peggedUSD": 5e9}},
                "BSC": {"current": {"peggedUSD": 1e9}}}},
            {"id": "50", "symbol": "EURC", "chainCirculating": {
                "BSC": {"current": {"peggedEUR": 3e9}}}},
        ]}),
        _ => return None,
    })
}

#[tokio::test]
async fn stablecoins_count_dollars_only() {
    let (upstream, harness) = start(stablecoins).await;
    let listed = harness.ids("?group=stablecoins").await;
    assert_eq!(listed.len(), 10);
    assert_eq!(listed[0], "stablecoins.supply");
    assert!(listed.contains(&"stablecoins.chain.bsc.supply".into()));

    let body = harness.body("/v1/series/stablecoins.supply").await;
    assert_eq!(body["name"], "Stablecoin supply");
    // A day with no dollars in it is missing, not 0.
    assert_eq!(days(&body), [(3, 100.0), (1, 279e9)]);
    assert_eq!(
        body["parts"],
        json!([{"name": "USDT", "value": 99e9}, {"name": "USDC", "value": 6e9}])
    );
    let body = harness.body("/v1/series/stablecoins.usdc.supply").await;
    assert_eq!(days(&body)[1], (1, 69e9));
    assert_eq!(
        body["parts"][0],
        json!({"name": "Hyperliquid L1", "value": 5e9})
    );
    let body = harness
        .body("/v1/series/stablecoins.chain.hyperliquid.supply")
        .await;
    assert_eq!(body["parts"], json!([{"name": "USDC", "value": 5e9}]));
    let asked = upstream.calls().len();
    harness.body("/v1/series/stablecoins.supply").await;
    assert_eq!(upstream.calls().len(), asked);
    // Nothing for this chain here.
    let (status, ..) = harness
        .get("/v1/series/stablecoins.chain.tron.supply")
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
#[ignore = "calls DefiLlama"]
async fn live_stablecoins() {
    let mut setup = Setup::new();
    setup.defillama = Default::default();
    let harness = setup.start().await;
    for id in harness.ids("?group=stablecoins").await {
        let body = harness.body(&format!("/v1/series/{id}")).await;
        let history = points(&body);
        println!(
            "{id}: {} points, {:?}, {}",
            history.len(),
            history.last(),
            body["parts"]
        );
        assert!(history.len() > 700);
        if id == "stablecoins.supply" {
            assert!(history.len() > 3_300);
        }
    }
}
