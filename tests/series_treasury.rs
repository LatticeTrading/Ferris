//! The US Treasury's yields in `/v1/series`, over a mock with its CSVs of
//! 2026-12-27, cut to a few days.

use axum::http::StatusCode;
use serde_json::{json, Value};

#[allow(dead_code)]
#[path = "support/series.rs"]
mod support;
use support::{points, Harness, Setup, Upstream};

const NOMINAL: &str = include_str!("fixtures/series/treasury_nominal.csv");
const REAL: &str = include_str!("fixtures/series/treasury_real.csv");
/// 24 December 2026.
const CHRISTMAS_EVE: i64 = 1_798_070_400_000;

fn treasury(path: &str) -> Option<String> {
    let csv = "/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/all/all";
    let query = path.strip_prefix(csv)?;
    let curve = match query.contains("type=daily_treasury_real_yield_curve&") {
        true => REAL,
        false => NOMINAL,
    };
    Some(curve.to_string())
}

async fn start(url: &str) -> Harness {
    let mut setup = Setup::new();
    setup.set("TREASURY_BASE_URL", url);
    setup.start().await
}

fn row<'a>(body: &'a Value, id: &str) -> &'a Value {
    let mut rows = body["series"].as_array().unwrap().iter();
    rows.find(|row| row["id"] == id).unwrap()
}

#[tokio::test]
async fn yields_spreads_and_breakeven_come_from_two_requests() {
    let upstream = Upstream::start(treasury).await;
    let harness = start(&upstream.base).await;
    let ids = harness.ids("?search=us%20year&group=US%20macro").await;
    assert!(ids.contains(&"us.real-yield.10y".to_string()), "{ids:?}");
    assert!(upstream.calls().is_empty());

    let latest = harness
        .body(
            "/v1/series/latest?ago=30&ids=us.yield.6w,us.yield.2y,us.yield.10y,\
             us.real-yield.10y,us.spread.2y-10y,us.spread.3m-10y,us.breakeven.10y",
        )
        .await;
    let values: Vec<_> = latest["series"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            assert_eq!(
                (&row["time"], &row["unit"]),
                (&json!(CHRISTMAS_EVE), &json!("yield"))
            );
            row["value"].as_f64().unwrap()
        })
        .collect();
    // The spreads are exact hundredths, as the yields are.
    assert_eq!(values, [4.44, 4.85, 5.04, 2.87, 0.19, 0.58, 2.17]);
    let ten = row(&latest, "us.yield.10y");
    assert_eq!(ten["name"], "US 10-year yield");
    assert_eq!(ten["sourceName"], "US Treasury");
    assert_eq!(ten["credit"], "Data: US Treasury");
    assert_eq!(ten["ago"]["30"][0], CHRISTMAS_EVE - 30 * 86_400_000);
    assert_eq!(upstream.calls().len(), 2, "{:?}", upstream.calls());
}

#[tokio::test]
async fn a_maturity_that_was_not_sold_has_no_points() {
    let upstream = Upstream::start(treasury).await;
    let harness = start(&upstream.base).await;
    let first = |body: &Value| points(body)[0];

    let ten = harness.body("/v1/series/us.yield.10y").await;
    assert_eq!(first(&ten), (631_238_400_000, 7.94));
    // A day's value is final when it is published.
    assert_eq!(ten["partial"], false);
    // No one-month bill before 2001, no 30-year bond in 2004.
    let month = harness.body("/v1/series/us.yield.1m").await;
    assert_eq!(first(&month).0, 996_537_600_000);
    let thirty = harness.body("/v1/series/us.yield.30y").await;
    assert!(!points(&thirty)
        .iter()
        .any(|point| point.0 == 1_078_099_200_000));
    // A breakeven needs both curves.
    let breakeven = harness.body("/v1/series/us.breakeven.10y").await;
    assert_eq!(first(&breakeven).0, 1_078_099_200_000);
    let spread = harness.body("/v1/series/us.spread.2y-10y").await;
    assert_eq!(spread["baseline"], 0.0);
    assert_eq!(first(&spread), (631_238_400_000, 0.07));
}

#[tokio::test]
async fn a_page_that_is_no_curve_is_refused() {
    let upstream = Upstream::start(|_| Some("<!doctype html><title>Maintenance".into())).await;
    let harness = start(&upstream.base).await;
    let (status, body, _) = harness.get("/v1/series/us.yield.10y").await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(body["code"], "UPSTREAM_DATA_INVALID");
}

#[tokio::test]
#[ignore = "asks the US Treasury twice; run with: cargo test --test series_treasury -- --ignored --nocapture"]
async fn live_yields() {
    let harness = start("https://home.treasury.gov").await;
    let latest = "/v1/series/latest?ids=us.yield.2y,us.yield.10y,us.breakeven.10y&ago=30";
    let body = harness.body(latest).await;
    for row in body["series"].as_array().unwrap() {
        println!(
            "{} {} {} {}",
            row["id"], row["time"], row["value"], row["ago"]
        );
        assert!(row["value"].is_f64() && row["ago"]["30"].is_array());
    }
    let ten = harness.body("/v1/series/us.yield.10y").await;
    assert!(points(&ten).len() > 9_000);
}
