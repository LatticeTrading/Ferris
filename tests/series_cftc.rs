//! CME positioning in `/v1/series`, over a mock with the CFTC's replies of
//! 2026-12-27, cut to the first report and the last three.

use serde_json::{json, Value};

#[allow(dead_code)]
#[path = "support/series.rs"]
mod support;
use support::{points, Harness, Setup, Upstream};

/// 16 and 21 December 2026.
const DEC_16: i64 = 1_797_379_200_000;
const DEC_21: i64 = 1_797_811_200_000;

fn cftc(path: &str) -> Option<String> {
    let query = path.strip_prefix("/resource/gpe5-46if.json?cftc_contract_market_code=")?;
    Some(match query.split_once('&')?.0 {
        "133741" => include_str!("fixtures/series/cftc_btc.json").into(),
        "146021" => include_str!("fixtures/series/cftc_eth.json").into(),
        _ => return None,
    })
}

async fn start(url: &str) -> Harness {
    let mut setup = Setup::new();
    setup.set("CFTC_BASE_URL", url);
    setup.start().await
}

#[tokio::test]
async fn net_positions_are_in_coins_and_carry_the_report_they_come_from() {
    let upstream = Upstream::start(cftc).await;
    let harness = start(&upstream.base).await;
    let ids = harness.ids("?asset=BTC&group=Positioning").await;
    assert_eq!(
        ids,
        [
            "asset.btc.cme-leveraged-net",
            "asset.btc.cme-asset-manager-net",
            "asset.btc.cme-dealer-net",
            "asset.btc.cme-open-interest"
        ]
    );

    let body = harness.body("/v1/series/asset.btc.cme-leveraged-net").await;
    let history = points(&body);
    assert_eq!(history[0], (1_523_318_400_000, (902.0 - 1_108.0) * 5.0));
    assert_eq!(history[2..], [(DEC_16, -14_710.0), (DEC_21, -26_365.0)]);
    assert_eq!(
        (
            &body["unit"],
            &body["step"],
            &body["baseline"],
            &body["partial"]
        ),
        (&json!("coins"), &json!("week"), &json!(0.0), &json!(false))
    );
    assert_eq!(
        body["facts"],
        json!([
            {"label": "Long", "value": "21,185 BTC"},
            {"label": "Short", "value": "47,550 BTC"},
            {"label": "Spread", "value": "6,005 BTC"},
        ])
    );
    let note = body["note"].as_str().unwrap();
    assert!(
        note.contains("three days later") && note.contains("micro"),
        "{note}"
    );

    // The other three come in the same reply.
    let interest = harness.body("/v1/series/asset.btc.cme-open-interest").await;
    assert_eq!(points(&interest)[3], (DEC_21, 17_633.0 * 5.0));
    assert_eq!(
        (&interest["baseline"], &interest["facts"]),
        (&Value::Null, &json!([]))
    );
    assert_eq!(upstream.calls().len(), 1);

    // 50 ether a contract.
    let ether = harness.body("/v1/series/asset.eth.cme-leveraged-net").await;
    assert_eq!(points(&ether)[3], (DEC_21, -114_550.0));
}

#[tokio::test]
#[ignore = "asks the CFTC twice; run with: cargo test --test series_cftc -- --ignored --nocapture"]
async fn live_positioning() {
    let harness = start("https://publicreporting.cftc.gov").await;
    for (coin, first) in [("btc", 1_523_318_400_000), ("eth", 1_617_667_200_000)] {
        let body = harness
            .body(&format!("/v1/series/asset.{coin}.cme-leveraged-net"))
            .await;
        let history = points(&body);
        println!(
            "{coin}: {} points, {:?}",
            history.len(),
            &history[history.len() - 2..]
        );
        println!("{}", body["facts"]);
        assert_eq!(history[0].0, first);
    }
}
