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

/// Hyperliquid's fees and revenue over 40 days, 10 and 4 dollars a day, and
/// its market cap.
fn earnings(path: &str) -> Option<Value> {
    let by_day = |usd: f64| {
        let days = (0..=40).rev();
        json!({
            "name": "Hyperliquid",
            // Today has begun.
            "totalDataChart": days.clone()
                .map(|day| json!([ago(day), if day == 0 { 0.5 } else { usd }]))
                .collect::<Vec<_>>(),
            "totalDataChartBreakdown": days
                .map(|day| json!([ago(day), {"Hyperliquid L1": {
                    "Hyperliquid Perps": usd - 1.0, "Hyperliquid Spot": 1.0, "Hyperliquid HLP": 0,
                }}]))
                .collect::<Vec<_>>(),
        })
    };
    let overview = |slugs: &[&str]| {
        let rows = slugs
            .iter()
            .map(|slug| json!({"slug": slug, "totalAllTime": 5}));
        let idle = json!({"slug": "aave-v3", "totalAllTime": 0});
        json!({"protocols": rows.chain([idle]).collect::<Vec<_>>()})
    };
    let no_charts = "&excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true";
    Some(match path.strip_suffix(no_charts).unwrap_or(path) {
        "/protocols" => json!([
            {"slug": "hyperliquid-bridge", "name": "Hyperliquid Bridge", "tvl": 5e9,
             "symbol": "HYPE", "parentProtocolSlug": "hyperliquid"},
            {"slug": "aave-v3", "name": "Aave V3", "tvl": 1e9, "symbol": "AAVE"},
            {"slug": "hyperliquid-perps", "name": "Hyperliquid Perps", "tvl": null,
             "symbol": "HYPE", "parentProtocolSlug": "hyperliquid"},
        ]),
        "/overview/fees?dataType=dailyFees" => overview(&["hyperliquid-perps"]),
        "/overview/fees?dataType=dailyRevenue" => overview(&["hyperliquid-perps"]),
        "/overview/fees?dataType=dailyHoldersRevenue" => overview(&[]),
        "/overview/dexs?dataType=dailyVolume" => overview(&["hyperliquid-perps"]),
        "/summary/fees/hyperliquid?dataType=dailyFees" => by_day(10.0),
        "/summary/fees/hyperliquid?dataType=dailyRevenue" => by_day(4.0),
        "/coins/hyperliquid/market_chart?vs_currency=usd&days=365&interval=daily" => json!({
            "prices": [],
            "market_caps": [[ago(20) * 1000, 9e3], [ago(2) * 1000, 0], [ago(1) * 1000, 14_600.0],
                            [ago(0) * 1000, 29_200.0], [ago(0) * 1000 + 5, 14_600.0]],
        }),
        _ => return None,
    })
}

#[tokio::test]
async fn a_coin_has_what_its_protocol_earns_and_the_multiple_paid_for_it() {
    let upstream = Upstream::start(|path| Some(earnings(path)?.to_string())).await;
    let mut setup = Setup::new();
    setup.defillama.base_url = upstream.base.clone();
    setup.set("COINGECKO_BASE_URL", &upstream.base);
    let harness = setup.start().await;

    let of = |coin: &str| format!("?asset={coin}");
    let hype = harness.ids(&of("HYPE")).await;
    for measure in [
        "fees",
        "revenue",
        "holders-revenue",
        "market-cap",
        "cap-to-fees",
        "cap-to-revenue",
    ] {
        assert!(hype.contains(&format!("asset.hype.{measure}")), "{measure}");
    }
    // Fees that are all burned or paid to miners are no revenue.
    let btc = harness.ids(&of("BTC")).await;
    assert!(btc.contains(&"asset.btc.cap-to-fees".into()));
    assert!(!btc.iter().any(|id| id.contains("revenue")), "{btc:?}");
    // No fees at DefiLlama.
    let tia = harness.ids(&of("TIA")).await;
    assert_eq!(tia, ["asset.tia.market-cap"]);
    assert!(upstream.calls().is_empty());

    let body = harness.body("/v1/series/asset.hype.revenue").await;
    let history = days(&body);
    assert_eq!((history.len(), history[39]), (40, (1, 4.0)));
    assert_eq!(body["name"], "Hyperliquid revenue");
    assert_eq!(
        (&body["shape"], &body["partial"]),
        (&json!("flow"), &json!(false))
    );
    assert_eq!(
        body["parts"],
        json!([{"name": "Hyperliquid Perps", "value": 3.0}, {"name": "Hyperliquid Spot", "value": 1.0}])
    );
    let asked = upstream.calls().len();
    let same = harness
        .body("/v1/series/protocol.hyperliquid.revenue")
        .await;
    assert_eq!(
        (&same["history"], &same["asset"]),
        (&body["history"], &Value::Null)
    );
    // One reply for both ids; the list only says that there is such a slug.
    assert_eq!(upstream.calls()[asked..], ["/protocols"]);

    // 4 dollars a day are 1,460 a year. No multiple of the day 20 days ago:
    // there are only 20 days before it. A cap of 0 is not known.
    let body = harness.body("/v1/series/asset.hype.cap-to-revenue").await;
    assert_eq!(days(&body), [(1, 10.0), (0, 10.0)]);
    assert_eq!(
        body["credit"],
        "Data provided by CoinGecko; Data: DefiLlama"
    );
    assert_eq!(
        (&body["unit"], &body["partial"]),
        (&json!("ratio"), &json!(true))
    );
    let body = harness.body("/v1/series/asset.hype.market-cap").await;
    assert_eq!(days(&body), [(20, 9e3), (1, 14_600.0), (0, 14_600.0)]);

    // The source has none of this one: gone from the list with its first miss.
    let missing = "/v1/series/asset.hype.holders-revenue";
    assert_eq!(harness.get(missing).await.0, StatusCode::NOT_FOUND);
    assert!(!harness
        .ids(&of("HYPE"))
        .await
        .contains(&"asset.hype.holders-revenue".into()));

    let found = harness
        .ids("?search=hyperliquid%20revenue&group=protocols")
        .await;
    assert_eq!(
        found,
        [
            "asset.hype.revenue",
            "protocol.hyperliquid.revenue",
            "protocol.hyperliquid-perps.revenue"
        ]
    );
    let found = harness.ids("?search=aave&group=protocols").await;
    assert_eq!(found.last().unwrap(), "protocol.aave-v3.tvl");
}

fn open_interest(path: &str) -> Option<Value> {
    let named = |slug: &str, name: &str| json!({"slug": slug, "name": name, "displayName": name});
    Some(match path {
        "/v2/metrics/open-interest" => json!({"protocols": [
            named("gmx-evm", "GMX EVM"), named("gmx-solana", "GMX Solana"),
            named("hyperliquid-perps", "Hyperliquid Perps"), named("rabbitx", "RabbitX"),
        ]}),
        "/overview/open-interest?excludeTotalDataChart=true" => json!({
            "totalDataChart": [],
            "totalDataChartBreakdown": [
                [ago(4), {"GMX EVM": 100.0, "RabbitX": 100.0}],
                // Options are on no list of perpetuals; a 0 is no figure.
                [ago(3), {"GMX EVM": 60.0, "Hyperliquid Perps": 300.0, "GMX Solana": 40.0,
                          "Derive V3 Options": 9e9, "RabbitX": 0}],
                [ago(2), {"GMX EVM": 0, "Hyperliquid Perps": 300.0, "GMX Solana": 100.0}],
                [ago(1), {"GMX EVM": 50.0, "Hyperliquid Perps": 600.0, "GMX Solana": 150.0}],
                // Hyperliquid has not reported yet.
                [ago(0), {"GMX EVM": 50.0, "GMX Solana": 150.0}],
            ],
        }),
        _ => return None,
    })
}

#[tokio::test]
async fn a_venues_share_is_of_the_perpetuals_that_were_open() {
    let (upstream, harness) = start(open_interest).await;
    let hype = harness.ids("?asset=HYPE&group=perp%20dexs").await;
    assert_eq!(hype, ["asset.hype.perp-dex-share"]);
    // The largest of when this was written, until there is a reply.
    let listed = harness.ids("?group=perp%20dexs&limit=1000").await;
    assert!(listed.contains(&"perp-dex.aster-perps.open-interest".into()));
    assert!(upstream.calls().is_empty());

    let body = harness.body("/v1/series/asset.hype.perp-dex-share").await;
    assert_eq!(days(&body), [(3, 0.75), (2, 0.75), (1, 0.75)]);
    assert_eq!(body["name"], "Hyperliquid, share of perp DEX open interest");
    assert_eq!(
        (&body["unit"], &body["partial"]),
        (&json!("percent"), &json!(false))
    );
    assert_eq!(
        body["parts"],
        json!([{"name": "Hyperliquid Perps", "value": 0.75}, {"name": "GMX Solana", "value": 0.1875},
               {"name": "GMX EVM", "value": 0.0625}])
    );
    // GMX has two venues, and only the one that reported counts.
    let body = harness.body("/v1/series/asset.gmx.perp-dex-share").await;
    assert_eq!(days(&body), [(4, 0.5), (3, 0.25), (2, 0.25), (1, 0.25)]);
    let body = harness.body("/v1/series/perp-dex.open-interest").await;
    assert_eq!(
        days(&body),
        [(4, 200.0), (3, 400.0), (2, 400.0), (1, 800.0)]
    );
    assert_eq!(
        body["parts"][0],
        json!({"name": "Hyperliquid Perps", "value": 600.0})
    );
    let body = harness
        .body("/v1/series/perp-dex.rabbitx.open-interest")
        .await;
    assert_eq!(
        (days(&body), &body["name"]),
        (vec![(4, 100.0)], &json!("RabbitX open interest"))
    );
    let options = "/v1/series/perp-dex.derive-v3-options.open-interest";
    assert_eq!(harness.get(options).await.0, StatusCode::NOT_FOUND);
    assert_eq!(upstream.calls().len(), 2);
}

fn activity(path: &str) -> Option<Value> {
    let protocol = |name: &str, category: &str, doublecounted: bool| {
        json!({"name": name, "displayName": name, "category": category,
               "doublecounted": doublecounted})
    };
    let protocols = json!([
        protocol("pump.fun", "Launchpad", false),
        protocol("Flap \"sh\"", "Launchpad", false),
        protocol("Bags", "Launchpad", true),
        protocol("Uniswap V4", "Dexs", false),
        protocol("Curve DEX", "Dexs", false),
        protocol("EulerSwap", "Dexs", true),
        protocol("Polymarket", "Prediction Market", false),
    ]);
    Some(match path {
        "/overview/dexs?excludeTotalDataChart=true" => json!({
            "totalDataChart": [],
            "totalDataChartBreakdown": [
                [ago(4), {"Curve DEX": 30, "Polymarket": 5e9}],
                [ago(3), {"Curve DEX": 30, "Uniswap V4": 70, "pump.fun": 90, "Flap \"sh\"": 10,
                          "Bags": 7, "EulerSwap": 7}],
                [ago(2), {"Curve DEX": 0.5, "Uniswap V4": 99.5, "pump.fun": 80, "Flap \"sh\"": 20}],
                // pump.fun is a day behind. That Curve is, makes no difference.
                [ago(1), {"Uniswap V4": 120, "Flap \"sh\"": 20}],
                [ago(0), {"Uniswap V4": 3, "Flap \"sh\"": 2}],
            ],
            "total24h": 1, "protocols": protocols,
        }),
        "/overview/fees?excludeTotalDataChart=true" => json!({
            "totalDataChartBreakdown": [
                [ago(1), {"pump.fun": 2, "Flap \"sh\"": null, "Uniswap V4": 9}],
            ],
            "protocols": protocols,
        }),
        "/protocols" => json!([{"slug": "pump.fun", "name": "pump.fun", "tvl": null}]),
        "/summary/dexs/pump.fun?dataType=dailyVolume" => json!({
            "name": "pump.fun", "totalDataChart": [[ago(2), 80]],
        }),
        _ => return None,
    })
}

#[tokio::test]
async fn launchpads_and_dexs_are_added_up_to_the_last_complete_day() {
    let (upstream, harness) = start(activity).await;
    let listed = harness.ids("?group=dexs%20and%20launchpads").await;
    assert_eq!(listed, ["dex.volume", "launchpad.volume", "launchpad.fees"]);

    let body = harness.body("/v1/series/launchpad.volume").await;
    assert_eq!(days(&body), [(3, 100.0), (2, 100.0)]);
    assert_eq!(
        body["parts"],
        json!([{"name": "pump.fun", "value": 80.0}, {"name": "Flap \"sh\"", "value": 20.0}])
    );
    assert_eq!(
        (&body["shape"], &body["partial"]),
        (&json!("flow"), &json!(false))
    );
    let body = harness.body("/v1/series/dex.volume").await;
    assert_eq!(days(&body), [(4, 30.0), (3, 100.0), (2, 100.0), (1, 120.0)]);
    assert_eq!(upstream.calls().len(), 1);
    let body = harness.body("/v1/series/launchpad.fees").await;
    assert_eq!(days(&body), [(1, 2.0)]);
    let body = harness.body("/v1/series/protocol.pump.fun.volume").await;
    assert_eq!(
        (days(&body), &body["name"]),
        (vec![(2, 80.0)], &json!("pump.fun volume"))
    );
}

/// After a start both of the largest are asked for, and take minutes.
#[tokio::test]
async fn a_small_series_does_not_wait_for_the_largest() {
    let slow = Upstream::start(|_| None).await;
    let quick = Upstream::start(|path| Some(stablecoins(path)?.to_string())).await;
    let mut setup = Setup::new();
    setup.defillama.base_url = slow.base.clone();
    setup.defillama.stablecoins_base_url = quick.base.clone();
    let harness = std::sync::Arc::new(setup.start().await);
    let _closed = slow.gate.write().await;
    let largest = ["dex.volume", "launchpad.fees"].map(|id| {
        let harness = harness.clone();
        tokio::spawn(async move { harness.get(&format!("/v1/series/{id}")).await.0 })
    });
    while slow.calls().is_empty() {
        tokio::task::yield_now().await;
    }
    // Both have their place by now: one asks, one waits for it.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let small = harness.body("/v1/series/stablecoins.supply");
    let small = tokio::time::timeout(std::time::Duration::from_secs(2), small).await;
    assert_eq!(days(&small.expect("no place left")).len(), 2);
    assert!(largest.iter().all(|one| !one.is_finished()));
}

#[tokio::test]
#[ignore = "calls DefiLlama"]
async fn live_activity() {
    let mut setup = Setup::new();
    setup.defillama = Default::default();
    let harness = setup.start().await;
    for id in [
        "launchpad.fees",
        "launchpad.volume",
        "dex.volume",
        "protocol.flap-sh.volume",
        "protocol.pump.fun.fees",
    ] {
        let started = std::time::Instant::now();
        let body = harness.body(&format!("/v1/series/{id}")).await;
        let december = points(&body).into_iter();
        let december = december.filter(|point| point.0 >= 1_796_083_200_000);
        let december: Vec<f64> = december.map(|point| point.1).collect();
        println!(
            "{id}: {:?}, December 2026 {} over {} days, last {:?}, {}",
            started.elapsed(),
            december.iter().sum::<f64>() / december.len() as f64,
            december.len(),
            points(&body).last(),
            body["parts"]
        );
    }
}

#[tokio::test]
#[ignore = "calls DefiLlama"]
async fn live_shares() {
    let mut setup = Setup::new();
    setup.defillama = Default::default();
    let harness = setup.start().await;
    for id in [
        "asset.hype.perp-dex-share",
        "asset.edge.perp-dex-share",
        "perp-dex.open-interest",
    ] {
        let body = harness.body(&format!("/v1/series/{id}")).await;
        // June 2025.
        let june = points(&body);
        let june = june
            .iter()
            .filter(|(ms, _)| (1_748_736_000_000..1_751_328_000_000).contains(ms));
        let june: Vec<f64> = june.map(|point| point.1).collect();
        let mean = june.iter().sum::<f64>() / june.len() as f64;
        println!(
            "{id}: June 2025 {mean} (most {:?}), last {:?}, {}",
            june.iter().copied().fold(0.0, f64::max),
            points(&body).last(),
            body["parts"]
        );
    }
}

#[tokio::test]
#[ignore = "calls DefiLlama and CoinGecko"]
async fn live_multiple() {
    let mut setup = Setup::new();
    setup.defillama = Default::default();
    setup.config.settings.remove("COINGECKO_BASE_URL");
    let harness = setup.start().await;
    let body = harness.body("/v1/series/asset.hype.cap-to-revenue").await;
    let history = points(&body);
    println!(
        "{} points, last {:?}, {}",
        history.len(),
        history.last(),
        body["credit"]
    );
    assert!(history.len() > 300);
    for query in ["?search=pump.fun", "?search=aave&group=Protocols&limit=12"] {
        println!("{:?}", harness.ids(query).await);
    }
    let body = harness.body("/v1/series/asset.aave.fees").await;
    println!("{:?} {}", points(&body).last(), body["parts"]);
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
