//! The Federal Reserve's and the Treasury's figures in `/v1/series`, over mocks
//! with their replies of 2026-12-27, cut to a few days.

use axum::http::StatusCode;
use serde_json::{json, Value};

#[allow(dead_code)]
#[path = "support/series.rs"]
mod support;
use support::{points, Harness, Setup, Upstream};

const DAY: i64 = 86_400_000;
/// 23 December 2026, a Wednesday.
const WEDNESDAY: i64 = 1_797_984_000_000;

fn new_york_fed(path: &str) -> Option<String> {
    let reply = if path.starts_with("/api/rates/unsecured/effr/search.json?") {
        include_str!("fixtures/series/nyfed_effr.json")
    } else if path.starts_with("/api/rates/secured/sofr/search.json?") {
        include_str!("fixtures/series/nyfed_sofr.json")
    } else if path.starts_with("/api/rp/results/search.json?startDate=2013-09-23&")
        && path.ends_with("&operationTypes=reverserepo&term=overnight")
    {
        include_str!("fixtures/series/nyfed_reverse_repo.json")
    } else {
        return None;
    };
    Some(reply.into())
}

/// The account under its name of the winter of 2021 is asked for apart.
fn fiscal_data(path: &str) -> Option<String> {
    let query = path.strip_prefix("/v1/accounting/dts/operating_cash_balance?")?;
    let reply = match query.contains("filter=account_type%3Aeq%3A") {
        true => include_str!("fixtures/series/fiscaldata_2021.json"),
        false => include_str!("fixtures/series/fiscaldata.json"),
    };
    Some(reply.into())
}

/// Its release of 17 December stands in the program's own file. The next one
/// comes on a Monday, after the holiday.
fn federal_reserve(path: &str) -> Option<String> {
    Some(match path {
        "/releases/h41/releaseDates.json" => json!([
            {"yearValue": "2026", "Months": [
                {"MonthName": "December", "MonthValue": "202612",
                 "Dates": ["20261210", "20261217", "20261228"]}
            ]},
        ])
        .to_string(),
        "/releases/h41/20261228/" => include_str!("fixtures/series/h41.htm").into(),
        "/releases/h10/summary/jrxwtfb_nb.htm" => {
            include_str!("fixtures/series/h10_broad.htm").into()
        }
        _ => return None,
    })
}

async fn start(new_york: &str, fiscal: &str, board: &str) -> Harness {
    let mut setup = Setup::new();
    setup.set("NEWYORKFED_BASE_URL", new_york);
    setup.set("FISCALDATA_BASE_URL", fiscal);
    setup.set("FEDERALRESERVE_BASE_URL", board);
    setup.start().await
}

#[tokio::test]
async fn the_target_is_a_range_and_the_rates_are_of_their_day() {
    let upstream = Upstream::start(new_york_fed).await;
    let harness = start(&upstream.base, "http://127.0.0.1:1", "http://127.0.0.1:1").await;
    let latest = "/v1/series/latest?ids=us.fed-target,us.effr,us.sofr,us.sofr-effr";
    let body = harness.body(latest).await;
    let rows = body["series"].as_array().unwrap();
    let values: Vec<_> = rows
        .iter()
        .map(|row| {
            assert_eq!(
                (&row["time"], &row["unit"]),
                (&json!(WEDNESDAY), &json!("yield"))
            );
            row["value"].as_f64().unwrap()
        })
        .collect();
    assert_eq!(values, [4.25, 4.14, 4.19, 0.05]);
    assert_eq!(rows[0]["text"], "4.00 to 4.25%");
    assert_eq!(rows[1]["text"], Value::Null);
    assert_eq!(rows[0]["credit"], "Data: New York Fed");
    // Both rates' whole past in one request each.
    assert_eq!(upstream.calls().len(), 2);

    let target = harness.body("/v1/series/us.fed-target").await;
    assert!(target["note"].as_str().unwrap().contains("Terms of Use"));
    let target = points(&target);
    // A single target until the middle of December 2008.
    assert_eq!(target[0], (962_582_400_000, 6.5));
    assert_eq!((target[1].1, target[2].1), (1.0, 0.25));
}

#[tokio::test]
async fn an_exercise_beside_the_reverse_repo_is_added_to_it() {
    let upstream = Upstream::start(new_york_fed).await;
    let harness = start(&upstream.base, "http://127.0.0.1:1", "http://127.0.0.1:1").await;
    let body = harness.body("/v1/series/us.reverse-repo").await;
    let history = points(&body);
    assert_eq!(history.last(), Some(&(WEDNESDAY + DAY, 850e6)));
    assert_eq!(history[1].1, 3_609e6 + 110e6);
}

#[tokio::test]
async fn the_treasury_account_closes_in_whatever_row_it_is_in() {
    let upstream = Upstream::start(fiscal_data).await;
    let harness = start("http://127.0.0.1:1", &upstream.base, "http://127.0.0.1:1").await;
    let body = harness.body("/v1/series/us.treasury-account").await;
    let usd: Vec<_> = points(&body).iter().map(|point| point.1).collect();
    assert_eq!(
        usd,
        [5_448e6, 215_160e6, 132_452e6, 578_473e6, 841_253e6, 905_768e6, 872_525e6]
    );
}

#[tokio::test]
async fn fed_assets_go_on_from_the_file_with_each_release() {
    let upstream = Upstream::start(federal_reserve).await;
    let harness = start("http://127.0.0.1:1", "http://127.0.0.1:1", &upstream.base).await;
    let body = harness.body("/v1/series/us.fed-assets").await;
    assert_eq!(
        (&body["step"], &body["unit"]),
        (&json!("week"), &json!("usd"))
    );
    let history = points(&body);
    assert_eq!(history.len(), 1_254);
    assert_eq!(history[0], (1_040_169_600_000, 719_542e6));
    assert_eq!(
        history[1_252..],
        [(WEDNESDAY - 7 * DAY, 6_749_679e6), (WEDNESDAY, 6_751_234e6)]
    );
    assert_eq!(upstream.calls().len(), 2);

    let body = harness.body("/v1/series/us.dollar-broad").await;
    let history = points(&body);
    // 26 November was a holiday, `ND`.
    let day = |date: i64| WEDNESDAY + (date - 23) * DAY;
    assert!(!history.iter().any(|point| point.0 == day(-4)));
    assert_eq!(history.last(), Some(&(day(18), 125.8799)));
    assert_eq!(history[0], (1_136_160_000_000, 101.4155));
}

#[tokio::test]
async fn a_newest_release_that_cannot_be_read_is_an_error() {
    let upstream = Upstream::start(|path| match path.ends_with("/20261228/") {
        true => Some("<html><p>Total assets</p><p>moved</p></html>".into()),
        false => federal_reserve(path),
    })
    .await;
    let harness = start("http://127.0.0.1:1", "http://127.0.0.1:1", &upstream.base).await;
    let (status, body, _) = harness.get("/v1/series/us.fed-assets").await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(body["code"], "UPSTREAM_DATA_INVALID");
}

#[tokio::test]
async fn net_liquidity_takes_each_figure_as_last_known() {
    let new_york = Upstream::start(new_york_fed).await;
    let fiscal = Upstream::start(fiscal_data).await;
    let board = Upstream::start(federal_reserve).await;
    let harness = start(&new_york.base, &fiscal.base, &board.base).await;
    let body = harness.body("/v1/series/us.net-liquidity").await;
    let history = points(&body);
    let newest: Vec<_> = history.iter().rev().take(3).copied().collect();
    assert_eq!(
        newest,
        [
            // The account of the 24th is not out yet.
            (WEDNESDAY + DAY, 6_751_234e6 - 872_525e6 - 850e6),
            (WEDNESDAY, 6_751_234e6 - 872_525e6 - 1_415e6),
            // The balance sheet is still the last Wednesday's.
            (WEDNESDAY - DAY, 6_749_679e6 - 905_768e6 - 262e6),
        ]
    );
    // Nothing before all three are known.
    assert_eq!(history[0].0, 1_379_894_400_000);
    assert_eq!(body["partial"], true);
    assert_eq!(
        body["parts"][0],
        json!({"name": "Fed assets", "value": 6_751_234e6})
    );
    assert_eq!(
        body["facts"],
        json!([
            {"label": "Fed assets of", "value": "23 Dec 2026"},
            {"label": "Treasury account of", "value": "23 Dec 2026"},
            {"label": "Reverse repo of", "value": "24 Dec 2026"},
        ])
    );
    let credit = body["credit"].as_str().unwrap();
    for source in ["Federal Reserve", "Fiscal Data", "New York Fed"] {
        assert!(credit.contains(source), "{credit}");
    }
}

#[tokio::test]
#[ignore = "asks the Fed and the Treasury; run with: cargo test --test series_macro -- --ignored --nocapture"]
async fn live_macro() {
    let harness = start(
        "https://markets.newyorkfed.org",
        "https://api.fiscaldata.treasury.gov/services/api/fiscal_service",
        "https://www.federalreserve.gov",
    )
    .await;
    let latest = "/v1/series/latest?ago=30&ids=us.fed-target,us.effr,us.sofr,us.sofr-effr,\
                  us.reverse-repo,us.treasury-account,us.fed-assets,us.dollar-broad,us.net-liquidity";
    let body = harness.body(latest).await;
    for row in body["series"].as_array().unwrap() {
        println!(
            "{} {} {} {} {}",
            row["id"], row["time"], row["value"], row["text"], row["ago"]
        );
        assert!(
            row["value"].is_f64() && row["ago"]["30"].is_array(),
            "{row}"
        );
    }
    let net = harness.body("/v1/series/us.net-liquidity").await;
    for point in points(&net).iter().rev().take(4) {
        println!("{point:?}");
    }
    println!(
        "{} points, {}, {}",
        net["total"], net["facts"], net["credit"]
    );
}
