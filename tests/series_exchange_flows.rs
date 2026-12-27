//! Item 103 over a mock of Coin Metrics. The rows are what it answered on
//! 27 December 2026.

use axum::http::StatusCode;
use serde_json::{json, Value};

#[allow(dead_code)]
#[path = "support/series.rs"]
mod support;
use support::{points, Harness, Setup, Upstream};

/// 2026-12-24T00:00:00Z.
const THE_24TH: i64 = 1_798_070_400_000;
const DAY: i64 = 86_400_000;

fn row(coin: &str, date: &str, values: [Option<&str>; 4]) -> Value {
    let [inflow, outflow, supply, mvrv] = values;
    json!({
        "asset": coin, "time": format!("{date}T00:00:00.000000000Z"), "CapMVRVCur": mvrv,
        "FlowInExNtv": inflow, "FlowInExNtv-status": inflow.map(|_| "flash"),
        "FlowOutExNtv": outflow, "FlowOutExNtv-status": outflow.map(|_| "flash"),
        "SplyExNtv": supply, "SplyExNtv-status": supply.map(|_| "flash"),
    })
}

/// Bitcoin in two pages. The metrics begin after the first row, and the inflow
/// of the 24th is missing.
fn coinmetrics(asked: &str) -> Option<String> {
    assert!(asked.starts_with("/timeseries/asset-metrics?assets="));
    let bitcoin = |date, values| row("btc", date, values);
    let body = if asked.contains("assets=eth") {
        json!({"data": [
            row("eth", "2026-12-26", [Some("57806.38"), Some("77813.44"), Some("15817869.1"),
                Some("0.830292798310617903")]),
        ]})
    } else if asked.contains("next_page_token=more") {
        json!({"data": [
            bitcoin("2026-12-24", [None, Some("63225"), Some("2393353"), Some("1.0")]),
            bitcoin("2026-12-25", [Some("12444.50552319"), Some("15437.80830259"),
                Some("2390359.72856369"), Some("1.009092977680027427")]),
        ]})
    } else {
        json!({
            "data": [
                bitcoin("2010-07-18", [None, None, None, Some("146.0383322")]),
                bitcoin("2026-12-23", [Some("0"), Some("5"), Some("2"), Some("1.0")]),
            ],
            "next_page_token": "more", "next_page_url": "https://elsewhere.example/",
        })
    };
    Some(body.to_string())
}

async fn start() -> (std::sync::Arc<Upstream>, Harness) {
    let upstream = Upstream::start(coinmetrics).await;
    let mut setup = Setup::new();
    setup.set("COINMETRICS_BASE_URL", &upstream.base);
    (upstream, setup.start().await)
}

#[tokio::test]
async fn net_flow_is_what_came_in_less_what_went_out() {
    let (upstream, harness) = start().await;
    let ids = harness.ids("?asset=BTC&group=Exchange%20flows").await;
    let measures = ["netflow", "inflow", "outflow", "supply"];
    assert_eq!(ids, measures.map(|m| format!("asset.btc.exchange-{m}")));

    let body = harness.body("/v1/series/asset.btc.exchange-netflow").await;
    // A day without one of the two has no net flow, and is not 0.
    let history = points(&body);
    assert_eq!(history[0], (THE_24TH - DAY, -5.0));
    assert_eq!(history[1].0, THE_24TH + DAY);
    assert!((history[1].1 + 2_993.302_779_4).abs() < 1e-6);
    assert_eq!(history.len(), 2);
    assert_eq!(
        json!([
            body["unit"],
            body["shape"],
            body["baseline"],
            body["partial"],
            body["name"]
        ]),
        json!([
            "coins",
            "flow",
            0.0,
            true,
            "Bitcoin net flow into exchanges"
        ])
    );
    assert_eq!(body["credit"], "Data: Coin Metrics, CC BY-NC 4.0");
    assert!(body["note"].as_str().unwrap().contains("own list"));

    let supply = harness.body("/v1/series/asset.btc.exchange-supply").await;
    assert_eq!(points(&supply).len(), 3);
    // One coin is one dataset, whatever was asked of it.
    assert_eq!(upstream.calls().len(), 2);
}

#[tokio::test]
async fn ether_has_its_mvrv_from_here_and_bitcoin_does_not() {
    let (_upstream, harness) = start().await;
    let body = harness.body("/v1/series/asset.eth.mvrv").await;
    assert_eq!(
        points(&body),
        [(THE_24TH + 2 * DAY, 0.830_292_798_310_617_9)]
    );
    assert_eq!(body["baseline"], 1.0);
    let listed = harness.body("/v1/series?asset=BTC&search=mvrv").await;
    let rows = listed["series"].as_array().unwrap();
    assert!(rows.iter().all(|row| row["source"]["id"] != "coinmetrics"));
}

#[tokio::test]
async fn a_refusal_is_told_and_not_kept_as_an_empty_past() {
    let (upstream, harness) = start().await;
    upstream.fail_with(429);
    let path = "/v1/series/asset.btc.exchange-inflow";
    let (status, body, _) = harness.get(path).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "UPSTREAM_RATE_LIMITED");
}

#[tokio::test]
#[ignore = "calls community-api.coinmetrics.io"]
async fn live_exchange_flows() {
    let harness = support::live(Setup::new()).await;
    let body = harness.body("/v1/series/asset.btc.exchange-netflow").await;
    let history = points(&body);
    let christmas = history.iter().find(|point| point.0 == THE_24TH + DAY);
    println!("{} days, {:?}, {christmas:?}", history.len(), history[0]);
    assert!((christmas.unwrap().1 + 2_993.0).abs() < 100.0);
    let eth = harness.body("/v1/series/asset.eth.exchange-supply").await;
    println!("{:?}", points(&eth).last());
    assert!(points(&eth).len() > 4_000);
}
