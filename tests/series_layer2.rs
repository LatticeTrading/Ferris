//! Item 105 over a mock of ETHBEAT. The figures are what it answered on
//! 27 December 2026 at 09:55 UTC.

use axum::http::StatusCode;
use serde_json::{json, Value};

#[allow(dead_code)]
#[path = "support/series.rs"]
mod support;
use support::{points, Harness, Setup, Upstream};

/// 2026-12-25T00:00:00Z.
const THE_25TH: i64 = 1_798_156_800_000;
const DAY: i64 = 86_400_000;

fn secured(seconds: i64, by_source: [f64; 3]) -> Value {
    let [native, canonical, external] = by_source;
    json!({"timestamp": seconds, "totalTvs": native + canonical + external, "ethPrice": null,
           "bySource": {"native": native, "canonical": canonical, "external": external}})
}

/// The 26th is missing, and the last point is of 08:00 on the running day.
fn ethbeat(asked: &str) -> Option<String> {
    let day = THE_25TH / 1000;
    let histories = json!([
        secured(1_622_246_400, [0.0, 0.0, 0.0]),
        secured(1_622_332_800, [0.0, 6_198.75, 0.0]),
        secured(day, [1_333_352_261.5, 2_530_609_636.5, 3_391_854_779.75]),
        secured(
            day + 2 * 86_400,
            [1_314_325_859.5, 2_534_813_638.0, 3_344_268_210.25]
        ),
        secured(day + 2 * 86_400 + 28_800, [1.0, 2.0, 3.0]),
    ]);
    let body = match asked {
        "/tvs/arbitrum?range=max" | "/tvs/xlayer?range=max" | "/tvs?range=max" => histories,
        "/activity/arbitrum?range=max" => json!([
            {"timestamp": day - 86_400, "txCount": 1404811, "uopsCount": 2},
            {"timestamp": day, "txCount": 1186861, "uopsCount": 2},
        ]),
        "/project/arbitrum" => json!({
            "slug": "arbitrum", "stage": "Stage 1", "isUnderReview": true,
            "risks": [
                {"name": "Sequencer Failure", "value": "Self sequence", "sentiment": "good"},
                {"name": "Exit Window", "value": "None", "regular": {"value": "10d"}},
            ],
        }),
        "/project/xlayer" => json!({"slug": "xlayer", "stage": "Not applicable"}),
        _ => return None,
    };
    Some(body.to_string())
}

async fn start() -> (std::sync::Arc<Upstream>, Harness) {
    let upstream = Upstream::start(ethbeat).await;
    let mut setup = Setup::new();
    setup.set("ETHBEAT_BASE_URL", &upstream.base);
    (upstream, setup.start().await)
}

#[tokio::test]
async fn value_secured_has_a_point_a_day_its_split_and_its_stage() {
    let (upstream, harness) = start().await;
    let body = harness.body("/v1/series/asset.arb.value-secured").await;
    let newest = (THE_25TH + 2 * DAY, 7_193_407_707.75);
    assert_eq!(
        points(&body),
        [
            (1_622_332_800_000, 6_198.75),
            (THE_25TH, 7_255_816_677.75),
            newest
        ]
    );
    // Of the same point as the newest value.
    assert_eq!(
        body["parts"],
        json!([{"name": "External", "value": 3_344_268_210.25},
               {"name": "Canonical", "value": 2_534_813_638.0},
               {"name": "Native", "value": 1_314_325_859.5}])
    );
    assert_eq!(
        body["facts"],
        json!([{"label": "Stage", "value": "Stage 1"},
               {"label": "Assessment", "value": "Under review"},
               {"label": "Sequencer Failure", "value": "Self sequence"},
               {"label": "Exit Window", "value": "None, for regular upgrades 10d"}])
    );
    assert_eq!(body["name"], "Arbitrum value secured");
    assert_eq!(
        body["sourceUrl"],
        "https://ethbeat.org/layer2s/projects/arbitrum"
    );
    assert_eq!(upstream.calls().len(), 2);

    // What ETHBEAT gives no stage has none here.
    let body = harness.body("/v1/series/asset.okb.value-secured").await;
    assert_eq!(
        (&body["name"], &body["facts"]),
        (&json!("X Layer value secured"), &json!([]))
    );
}

#[tokio::test]
async fn transactions_are_a_flow_and_the_total_is_of_no_coin() {
    let (_upstream, harness) = start().await;
    let body = harness.body("/v1/series/asset.arb.transactions").await;
    assert_eq!(
        points(&body),
        [(THE_25TH - DAY, 1_404_811.0), (THE_25TH, 1_186_861.0)]
    );
    assert_eq!(
        (&body["unit"], &body["shape"]),
        (&json!("count"), &json!("flow"))
    );
    let body = harness.body("/v1/series/l2.value-secured").await;
    assert_eq!((&body["asset"], &body["total"]), (&Value::Null, &json!(3)));
}

#[tokio::test]
async fn only_chains_that_are_counted_have_transactions() {
    let (upstream, harness) = start().await;
    let ids = harness.ids("?asset=APEX&group=Layer%202s").await;
    assert_eq!(ids, ["asset.apex.value-secured"]);
    let named = harness.body("/v1/series?asset=UNI&group=Layer%202s").await;
    let name = named["series"][0]["name"].as_str().unwrap();
    assert_eq!(name, "Unichain value secured");
    let (status, body, _) = harness.get("/v1/series/asset.apex.transactions").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert!(upstream.calls().is_empty());
}

#[tokio::test]
#[ignore = "calls api.ethbeat.org"]
async fn live_value_secured_and_transactions() {
    let harness = support::live(Setup::new()).await;
    let body = harness.body("/v1/series/asset.arb.value-secured").await;
    let history = points(&body);
    println!("{} {:?} {:?}", history.len(), history[0], history.last());
    println!("{} {}", body["parts"], body["facts"]);
    // May 2021.
    assert!((1_619_827_200_000..1_622_505_600_000).contains(&history[0].0));
    assert_eq!(
        body["facts"][0],
        json!({"label": "Stage", "value": "Stage 1"})
    );
    for id in [
        "l2.value-secured",
        "l2.transactions",
        "asset.strk.transactions",
    ] {
        let body = harness.body(&format!("/v1/series/{id}")).await;
        println!("{id}: {} {:?}", body["total"], points(&body).last());
    }
}
