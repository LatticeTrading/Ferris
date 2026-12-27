//! Volumes of exchanges at CoinGecko, over a mock of its replies as they were
//! on 2026-12-27.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::http::StatusCode;
use serde_json::{json, Value};

#[allow(dead_code)]
#[path = "support/series.rs"]
mod support;
use support::{points, Setup, Upstream};

const DAY: i64 = 86_400_000;

fn today() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    now.as_millis() as i64 / DAY * DAY
}

/// Bitcoin at 50,000 and 40,000; Binance trades 10 of it a day.
fn coingecko(path: &str) -> Option<Value> {
    Some(match path {
        "/coins/bitcoin/market_chart?vs_currency=usd&days=365&interval=daily" => json!({
            "prices": [[today() - 2 * DAY, 45_000], [today() - DAY, 50_000], [today(), 40_000],
                       [today() + 7, 1]],
            "market_caps": [],
        }),
        "/exchanges/binance/volume_chart?days=365" => json!([
            [today() - 2 * DAY, null],
            [today() - DAY, "10.0"],
            [today(), "10.0"],
        ]),
        _ => return None,
    })
}

#[tokio::test]
async fn a_volume_is_of_the_day_before_its_midnight_and_at_its_close() {
    let upstream = Upstream::start(|path| Some(coingecko(path)?.to_string())).await;
    let mut setup = Setup::new();
    setup.set("COINGECKO_BASE_URL", &upstream.base);
    // The second request has to wait 15 seconds for its turn.
    setup.config.patience = Duration::from_millis(300);
    let harness = setup.start().await;
    let bnb = harness.ids("?asset=BNB&group=exchange%20volume").await;
    let ids = [
        "exchange-spot-volume",
        "exchange-futures-volume",
        "exchange-volume-share",
    ];
    assert_eq!(bnb, ids.map(|id| format!("asset.bnb.{id}")));
    assert!(harness
        .ids("?asset=HYPE&group=exchange%20volume")
        .await
        .is_empty());

    let path = "/v1/series/asset.bnb.exchange-spot-volume";
    let (status, body, headers) = harness.get(path).await;
    assert_eq!(
        (status, &body["code"]),
        (
            StatusCode::SERVICE_UNAVAILABLE,
            &json!("UPSTREAM_RATE_LIMITED")
        )
    );
    assert_eq!(headers["retry-after"], "10");
    assert_eq!(upstream.calls().len(), 1);
    // It went on without us.
    let body = loop {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let (status, body, _) = harness.get(path).await;
        if status == StatusCode::OK {
            break body;
        }
    };
    // What midnight says is of the day that ended, and yesterday is whole.
    assert_eq!(
        points(&body),
        [(today() - 2 * DAY, 500_000.0), (today() - DAY, 400_000.0)]
    );
    assert_eq!(
        (&body["name"], &body["shape"]),
        (&json!("Binance spot volume"), &json!("flow"))
    );
    assert_eq!(body["credit"], "Data provided by CoinGecko");
    assert_eq!(upstream.calls().len(), 2);
}

/// Thirteen requests, 15 seconds apart.
#[tokio::test]
#[ignore = "calls CoinGecko for three minutes"]
async fn live_shares_of_six() {
    let mut setup = Setup::new();
    setup.config.settings.remove("COINGECKO_BASE_URL");
    let harness = setup.start().await;
    let mut last = Vec::new();
    for coin in ["bnb", "okb", "bgb", "gt", "kcs", "cro"] {
        let path = format!("/v1/series/asset.{coin}.exchange-volume-share");
        let body = loop {
            let (status, body, _) = harness.get(&path).await;
            if status == StatusCode::OK {
                break body;
            }
            println!("{status} {}", body["message"]);
            tokio::time::sleep(Duration::from_secs(10)).await;
        };
        let history = points(&body);
        println!(
            "{coin}: {} points, last {:?}",
            history.len(),
            history.last()
        );
        assert!(history.len() > 355 && history.iter().all(|point| (0.0..=1.0).contains(&point.1)));
        last.push(history.last().unwrap().1);
    }
    println!("sum {}", last.iter().sum::<f64>());
    assert!((last.iter().sum::<f64>() - 1.0).abs() < 1e-9);
}
