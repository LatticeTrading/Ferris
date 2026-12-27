//! Item 98 over a mock of Explore21. The rows are what it answered on
//! 27 December 2026.

use axum::http::StatusCode;
use serde_json::Value;

#[allow(dead_code)]
#[path = "support/series.rs"]
mod support;
use support::{points, Harness, Setup, Upstream};

/// 2026-12-26T00:00:00Z.
const THE_26TH: i64 = 1_798_243_200_000;
const DAY: i64 = 86_400_000;
const HEADER: &str = "date,realized_price_usd,sth_realized_price_usd,btc_close_usd";

fn latest(asked: &str) -> Option<String> {
    assert_eq!(asked, "/metrics/bitcoin-realized-price/latest?format=csv");
    Some(format!("{HEADER}\n2026-12-28,49400,56900,51870\n"))
}

async fn start(upstream: &Upstream, key: Option<&str>) -> Harness {
    let mut setup = Setup::new();
    setup.set("EXPLORE21_BASE_URL", &upstream.base);
    if let Some(key) = key {
        setup.set("EXPLORE21_KEY", key);
    }
    setup.start().await
}

fn at(body: &Value, day: i64) -> f64 {
    let point = points(body).into_iter().find(|point| point.0 == day);
    point.unwrap_or_else(|| panic!("nothing on {day}")).1
}

#[tokio::test]
async fn without_a_key_the_newest_day_follows_the_saved_past() {
    let upstream = Upstream::start(latest).await;
    let harness = start(&upstream, None).await;
    let realized = harness.body("/v1/series/asset.btc.realized-price").await;
    let short_term = harness.body("/v1/series/asset.btc.short-term-cost").await;
    let mvrv = harness.body("/v1/series/asset.btc.mvrv").await;
    assert_eq!(at(&realized, THE_26TH).round(), 49_426.0);
    assert_eq!(at(&short_term, THE_26TH).round(), 56_928.0);
    let close = at(&mvrv, THE_26TH) * at(&realized, THE_26TH);
    assert_eq!(close.round(), 49_306.0);

    // The 27th is missing and stays so.
    let history = points(&realized);
    assert_eq!(history.len(), 5_611);
    assert_eq!(history[0].0, 1_313_625_600_000, "2011-08-18");
    assert_eq!(history[5_610], (THE_26TH + 2 * DAY, 49_400.0));
    assert_eq!(points(&mvrv)[5_610].1, 1.05);

    assert_eq!(realized["unit"], "price");
    assert_eq!(realized["credit"], "Data: Explore21, CC BY 4.0");
    let page = "https://charts.explore21.com/bitcoin-realized-price";
    assert_eq!(realized["sourceUrl"], page);
    assert_eq!(mvrv["baseline"], 1.0);
    let note = short_term["note"].as_str().unwrap();
    assert!(note.contains("no second source"), "{note}");
    assert_eq!(upstream.header("x-developer-key"), None);
    // One dataset for the three.
    assert_eq!(upstream.calls().len(), 1);
}

#[tokio::test]
async fn with_a_key_the_whole_past_comes_from_the_source() {
    let upstream = Upstream::start(|asked| {
        assert_eq!(asked, "/metrics/bitcoin-realized-price?format=csv");
        // A cell without a figure is a missing day, not a zero.
        Some(format!(
            "{HEADER}\n2026-12-25,49433.05,,49875.53\n2026-12-26,49426.47,56928.13,49306.39\n"
        ))
    })
    .await;
    let harness = start(&upstream, Some("secret")).await;
    let realized = harness.body("/v1/series/asset.btc.realized-price").await;
    assert_eq!(points(&realized).len(), 2);
    let short_term = harness.body("/v1/series/asset.btc.short-term-cost").await;
    assert_eq!(points(&short_term), [(THE_26TH, 56_928.13)]);
    let key = upstream.header("x-developer-key");
    assert_eq!(key.as_deref(), Some("secret"));
}

#[tokio::test]
async fn other_columns_are_refused() {
    let upstream = Upstream::start(|_| Some("day,price\n2026-12-26,1\n".into())).await;
    let harness = start(&upstream, Some("secret")).await;
    let path = "/v1/series/asset.btc.mvrv";
    let (status, body, _) = harness.get(path).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(body["code"], "UPSTREAM_DATA_INVALID");
    assert!(!body.to_string().contains("secret"));
}

#[tokio::test]
#[ignore = "calls data.explore21.com and community-api.coinmetrics.io"]
async fn live_holders() {
    let harness = support::live(Setup::new()).await;
    for id in [
        "btc.realized-price",
        "btc.short-term-cost",
        "btc.mvrv",
        "eth.mvrv",
    ] {
        let body = harness.body(&format!("/v1/series/asset.{id}")).await;
        let history = points(&body);
        println!(
            "{id}: {} days, 26 Dec {}",
            history.len(),
            at(&body, THE_26TH)
        );
        assert!(history.len() > 4_000);
    }
}
