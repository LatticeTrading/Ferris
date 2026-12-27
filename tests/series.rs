//! `/v1/series` over mocks of the sources whose services Ferris had before:
//! DefiLlama's TVL and the Fear & Greed Index. What the frame does with a
//! source that fails, lies or is slow is tested beside it.

use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::{header, StatusCode};
use serde_json::{json, Value};

#[allow(dead_code)]
#[path = "support/series.rs"]
mod support;
use support::{points, Setup, Upstream};

const DAY: u64 = 86_400;

fn today() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    now.as_secs() / DAY * DAY
}

/// 40 days up to today without the one 30 days ago; the value is how many days
/// ago it was, and 10 more.
fn fear_greed(_: &str) -> Option<String> {
    let days = (0..40u64).filter(|ago| *ago != 30).map(|ago| {
        json!({"value": (ago + 10).to_string(), "value_classification": "Extreme Fear",
               "timestamp": (today() - ago * DAY).to_string()})
    });
    Some(json!({"data": days.collect::<Vec<_>>(), "metadata": {"error": null}}).to_string())
}

fn defillama(path: &str) -> Option<String> {
    let row = |slug: &str, name: &str, symbol: &str, tvl: Option<f64>| {
        json!({"slug": slug, "name": name, "symbol": symbol, "tvl": tvl,
               "parentProtocolSlug": slug.starts_with("aave").then_some("aave")})
    };
    let body = match path {
        "/protocols" => json!([
            row("pump.fun", "pump.fun", "PUMP", Some(5e6)),
            row("aave-v3", "Aave V3", "AAVE", Some(14e9)),
            row("aave-v2", "Aave V2", "AAVE", Some(1e8)),
            row("hyperliquid-perps", "Hyperliquid Perps", "HYPE", None),
        ]),
        "/protocol/aave" => json!({
            "name": "Aave", "isParentProtocol": true,
            "currentChainTvls": {"Arbitrum": 1e9, "Ethereum": 12e9, "borrowed": 5e9},
            "chainTvls": {},
            "tvl": [
                {"date": today() - 3 * DAY, "totalLiquidityUSD": 10e9},
                {"date": today() - DAY, "totalLiquidityUSD": 12.5e9},
                {"date": today(), "totalLiquidityUSD": 13e9},
            ],
        }),
        _ => return None,
    };
    Some(body.to_string())
}

#[tokio::test]
async fn fear_and_greed_is_listed_and_has_its_past() {
    let upstream = Upstream::start(fear_greed).await;
    let mut setup = Setup::new();
    setup.fear_greed.base_url = upstream.base.clone();
    let harness = setup.start().await;

    // The catalog asks nobody, except the list behind a search, which does not
    // answer here and takes nothing away.
    let (status, body, headers) = harness.get("/v1/series?search=Fear").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CACHE_CONTROL], "public, max-age=60");
    assert_eq!((&body["total"], &body["asset"]), (&json!(1), &Value::Null));
    assert_eq!(
        body["series"][0],
        json!({
            "id": "market.fear-greed", "pattern": null,
            "name": "Crypto Fear & Greed Index", "group": "Sentiment", "asset": null,
            "unit": "index", "step": "day", "shape": "level", "baseline": 50.0,
            "source": {"id": "alternative.me", "name": "alternative.me",
                       "url": "https://alternative.me/crypto/fear-and-greed-index/"},
            "note": "0 is extreme fear, 100 extreme greed. One value a day.",
        })
    );
    assert!(upstream.calls().is_empty());

    let body = harness.body("/v1/series/market.fear-greed").await;
    assert_eq!(body["credit"], "Data: alternative.me");
    assert_eq!(body["sourceName"], "alternative.me");
    assert_eq!(
        (&body["stale"], &body["partial"]),
        (&json!(false), &json!(false))
    );
    assert_eq!(
        body["facts"],
        json!([{"label": "Reading", "value": "Extreme Fear"}])
    );
    assert_eq!((&body["total"], &body["parts"]), (&json!(39), &json!([])));
    let ms = |ago: u64| ((today() - ago * DAY) * 1000) as i64;
    let history = points(&body);
    assert_eq!((history.len(), history[38]), (39, (ms(0), 10.0)));

    let since = format!("/v1/series/market.fear-greed?since={}", ms(1));
    let body = harness.body(&since).await;
    assert_eq!(points(&body), [(ms(1), 11.0), (ms(0), 10.0)]);
    assert_eq!(body["total"], 39);

    let latest = "/v1/series/latest?ids=market.fear-greed,no.such&ago=30,3650";
    let body = harness.body(latest).await;
    let rows = body["series"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        (&rows[0]["value"], &rows[0]["time"]),
        (&json!(10.0), &json!(ms(0)))
    );
    assert_eq!(rows[0]["previous"], json!([ms(1), 11.0]));
    // That day is missing, so the one before it.
    assert_eq!(rows[0]["ago"], json!({"30": [ms(31), 41.0], "3650": null}));
    assert_eq!(
        (&rows[0]["unit"], &rows[0]["error"]),
        (&json!("index"), &Value::Null)
    );
    assert_eq!(
        rows[1],
        json!({"id": "no.such", "name": null, "unit": null, "time": null, "value": null,
               "text": null, "previous": null, "ago": {}, "source": null, "sourceName": null,
               "sourceUrl": null, "credit": null, "fetchedAt": null, "stale": false,
               "error": "SERIES_NOT_FOUND"})
    );
    assert_eq!(upstream.calls().len(), 1);
}

#[tokio::test]
async fn any_protocol_is_found_and_has_the_history_of_its_own_route() {
    let upstream = Upstream::start(defillama).await;
    let mut setup = Setup::new();
    setup.defillama.base_url = upstream.base.clone();
    let harness = setup.start().await;
    // Beside the overviews a search looks for, which are not here.
    let asked = || {
        let calls = upstream.calls().into_iter();
        let calls = calls.filter(|path| path.starts_with("/protocol"));
        calls.collect::<Vec<_>>()
    };

    // There are thousands: only a search finds them, by name, slug and token.
    let listed = harness.ids("?limit=1000").await;
    assert!(!listed.iter().any(|id| id.starts_with("protocol.")));
    assert!(upstream.calls().is_empty());
    let tvl = |ids: Vec<String>| -> Vec<String> {
        ids.into_iter().filter(|id| id.ends_with(".tvl")).collect()
    };
    // All of Aave first, then its products.
    let aave = [
        "protocol.aave.tvl",
        "protocol.aave-v3.tvl",
        "protocol.aave-v2.tvl",
    ];
    assert_eq!(tvl(harness.ids("?search=aave").await), aave);
    assert_eq!(tvl(harness.ids("?search=V3%20aave").await), aave[1..2]);
    assert_eq!(
        tvl(harness.ids("?search=pump").await),
        ["protocol.pump.fun.tvl"]
    );
    // One without a value has no such series.
    assert!(tvl(harness.ids("?search=perps").await).is_empty());
    assert_eq!(harness.ids("?search=aave&limit=1").await.len(), 1);
    assert_eq!(asked(), ["/protocols"]);

    let body = harness.body("/v1/series/Protocol.Aave.TVL").await;
    let own = harness.body("/v1/defillama/protocol/aave").await;
    let own: Vec<(i64, f64)> = serde_json::from_value(own["tvlHistory"].clone()).unwrap();
    assert_eq!(points(&body), own);
    assert_eq!(own.len(), 3);
    assert_eq!(
        (&body["id"], &body["name"]),
        (&json!("protocol.aave.tvl"), &json!("Aave value locked"))
    );
    assert_eq!(
        (&body["unit"], &body["partial"]),
        (&json!("usd"), &json!(true))
    );
    assert_eq!(body["sourceUrl"], "https://defillama.com/protocol/aave");
    assert_eq!(body["parts"][0], json!({"name": "Ethereum", "value": 12e9}));
    assert_eq!(asked(), ["/protocols", "/protocol/aave"]);

    for unknown in [
        "protocol.nobody.tvl",
        "protocol.aave.magic",
        "asset.aave.magic",
        "x",
    ] {
        let (status, body, _) = harness.get(&format!("/v1/series/{unknown}")).await;
        assert_eq!(
            (status, &body["code"]),
            (StatusCode::NOT_FOUND, &json!("SERIES_NOT_FOUND"))
        );
    }
    assert_eq!(asked().len(), 2);
}

#[tokio::test]
async fn a_question_that_makes_no_sense_is_refused() {
    let harness = Setup::new().start().await;
    let many = vec!["a"; 41].join(",");
    for path in [
        "/v1/series?sort=name",
        "/v1/series?limit=0",
        "/v1/series?limit=1001",
        "/v1/series?marketId=BTC",
        "/v1/series/market.fear-greed?days=3",
        "/v1/series/market.fear-greed?since=x",
        "/v1/series/latest",
        "/v1/series/latest?ids=,",
        &format!("/v1/series/latest?ids={many}"),
        "/v1/series/latest?ids=a&ago=0",
        "/v1/series/latest?ids=a&ago=3651",
        "/v1/series/latest?ids=a&ago=1,2,3,4,5,6",
        "/v1/series/latest?ids=a&ago=week",
    ] {
        let (status, body, _) = harness.get(path).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
        assert_eq!(body["code"], "VALIDATION_ERROR", "{path}");
    }
    let unknown = "/v1/series?marketId=%5B%22nowhere%22,%22perp%22,null,null,%22X%22%5D";
    let (status, body, _) = harness.get(unknown).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["code"], "INVALID_EXCHANGE");
}

fn mempool(path: &str) -> Option<String> {
    let at = |ago: u64, seconds: u64| today() - ago * DAY + seconds;
    let body = match path {
        "/v1/mining/hashrate/all" => json!({
            "hashrates": [{"timestamp": at(2, 0), "avgHashrate": 8e20},
                          {"timestamp": at(1, 0), "avgHashrate": 9e20}],
            "difficulty": [{"time": at(4, 7), "height": 1, "difficulty": 1e14, "adjustment": 0},
                           {"time": at(1, 7), "height": 2, "difficulty": 2e14, "adjustment": 2}],
        }),
        "/v1/mining/blocks/fees/all" => json!([
            {"avgHeight": 5, "timestamp": at(2, 900), "avgFees": 2_500_000, "USD": 9},
        ]),
        "/v1/mining/blocks/rewards/all" => json!([
            {"avgHeight": 5, "timestamp": at(2, 900), "avgRewards": 315_000_000, "USD": 9},
        ]),
        _ => return None,
    };
    Some(body.to_string())
}

#[tokio::test]
async fn bitcoins_network_follows_btc_and_its_difficulty_has_every_day() {
    let upstream = Upstream::start(mempool).await;
    let mut setup = Setup::new();
    setup.mempool_space.base_url = upstream.base.clone();
    let harness = setup.start().await;
    let listed = harness.ids("?asset=XBT&group=Bitcoin%20network").await;
    let ids = ["hashrate", "difficulty", "block-reward", "block-fees"];
    assert_eq!(listed, ids.map(|id| format!("asset.btc.{id}")));

    let days = |id: &str| {
        let path = format!("/v1/series/asset.btc.{id}");
        let harness = &harness;
        async move {
            let body = harness.body(&path).await;
            let days = points(&body).into_iter();
            let ago = |ms: i64| today() as i64 / DAY as i64 - ms / 1000 / DAY as i64;
            days.map(|(ms, value)| (ago(ms), value)).collect::<Vec<_>>()
        }
    };
    assert_eq!(days("hashrate").await, [(2, 8e20), (1, 9e20)]);
    let set = [(4, 1e14), (3, 1e14), (2, 1e14), (1, 2e14), (0, 2e14)];
    assert_eq!(days("difficulty").await, set);
    assert_eq!(upstream.calls().len(), 1);
    // In coins, not satoshis.
    assert_eq!(days("block-reward").await, [(2, 3.15)]);
    assert_eq!(days("block-fees").await, [(2, 0.025)]);
}

/// Six requests: the index, DefiLlama's list and one protocol, three past
/// figures of mempool.space.
#[tokio::test]
#[ignore = "calls alternative.me, DefiLlama and mempool.space"]
async fn live_sources() {
    let mut setup = Setup::new();
    setup.defillama = Default::default();
    setup.fear_greed = Default::default();
    setup.mempool_space = Default::default();
    let harness = setup.start().await;
    let body = harness.body("/v1/series/market.fear-greed").await;
    assert!(points(&body).len() > 3_000);
    let body = harness.body("/v1/series/protocol.aave.tvl").await;
    let own = harness.body("/v1/defillama/protocol/aave").await;
    println!(
        "{} of {}",
        points(&body).len(),
        own["tvlHistory"].as_array().unwrap().len()
    );
    assert!(points(&body).len() > 1_500);
    for id in ["hashrate", "difficulty", "block-reward", "block-fees"] {
        let body = harness.body(&format!("/v1/series/asset.btc.{id}")).await;
        let history = points(&body);
        println!("{id}: {} points, {:?}", history.len(), history.last());
        assert!(history.len() > 6_000);
    }
}
