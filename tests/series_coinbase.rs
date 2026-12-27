//! Item 99 over a mock of Coinbase, and a Binance that has only closes.

use std::{sync::Arc, time::Duration};

use serde_json::json;

#[allow(dead_code)]
#[path = "support/closes.rs"]
mod closes;
#[allow(dead_code)]
#[path = "support/series.rs"]
mod support;
use closes::Exchange;
use support::{points, Harness, Setup, Upstream};

const DAY: i64 = 86_400_000;
/// 2021-05-04T00:00:00Z.
const FIRST: i64 = 1_620_086_400_000;
const PATH: &str = "/v1/series/asset.btc.coinbase-premium";

fn today() -> i64 {
    let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as i64;
    now / DAY * DAY
}

/// 26 December 2026: 8.6 bp too low in USDT, 0.19 too high in dollars.
const BITCOIN: f64 = 49_303.86;
const BINANCE: f64 = 49_346.35;
const USDT: f64 = 0.99912;

/// Every day the same, but that Coinbase has no bitcoin 400 days ago.
fn coinbase(asked: &str) -> Option<String> {
    let url = reqwest::Url::parse(&format!("http://x{asked}")).unwrap();
    let query = |name: &str| {
        let (_, value) = url.query_pairs().find(|(key, _)| key == name).unwrap();
        value.to_string()
    };
    assert_eq!(query("granularity"), "86400");
    let time = |name| {
        let time = chrono::DateTime::parse_from_rfc3339(&query(name)).unwrap();
        time.timestamp_millis()
    };
    let (start, end) = (time("start"), time("end"));
    assert!((end - start) / DAY < 300, "more than 300 candles");
    let close = match url.path() {
        "/products/BTC-USD/candles" => BITCOIN,
        "/products/USDT-USD/candles" => USDT,
        _ => return None,
    };
    let missing = today() - 400 * DAY;
    let days = (start + DAY - 1) / DAY..=end / DAY;
    let candles = days
        .rev()
        .filter(|day| day * DAY != missing || close == USDT)
        .map(|day| json!([day * DAY / 1_000, 1.0, 2.0, 1.5, close, 10.0]));
    Some(json!(candles.collect::<Vec<_>>()).to_string())
}

fn binance() -> Arc<Exchange> {
    Exchange::new("binance", |symbol, since| {
        assert_eq!(symbol, "BTC/USDT");
        let days = (since + DAY - 1) / DAY..=today() / DAY;
        days.map(|day| (day * DAY, BINANCE)).collect()
    })
}

async fn start(change: impl FnOnce(&mut Setup)) -> (Arc<Upstream>, Arc<Exchange>, Harness) {
    let (upstream, binance) = (Upstream::start(coinbase).await, binance());
    let mut setup = Setup::new();
    setup.set("COINBASE_BASE_URL", &upstream.base);
    setup.registry.register(binance.clone());
    change(&mut setup);
    (upstream, binance, setup.start().await)
}

#[tokio::test]
async fn the_premium_is_in_dollars_and_not_in_usdt() {
    let (_upstream, _binance, harness) = start(|_| {}).await;
    let body = harness.body(PATH).await;
    let history = points(&body);
    assert_eq!(history[0], (FIRST, 0.19));
    assert_eq!(*history.last().unwrap(), (today(), 0.19));
    // A day that one of them lacks has no premium.
    let days = (today() - FIRST) / DAY + 1;
    assert_eq!(history.len() as i64, days - 1);
    assert!(history.iter().all(|day| day.0 != today() - 400 * DAY));
    let said = ["unit", "baseline", "partial", "credit", "sourceUrl"].map(|name| &body[name]);
    assert_eq!(
        json!(said),
        json!([
            "bp",
            0.0,
            true,
            "Data: Coinbase, Binance",
            "https://www.coinbase.com"
        ])
    );
}

#[tokio::test]
async fn only_the_newest_page_is_read_again() {
    let (upstream, binance, harness) = start(|setup| {
        setup.config.ttl = Some(Duration::ZERO);
    })
    .await;
    harness.body(PATH).await;
    let (first, first_there) = (upstream.calls().len(), binance.calls().len());
    let mut body = harness.body(PATH).await;
    while body["stale"] == true {
        body = harness.body(PATH).await;
    }
    let calls = upstream.calls().split_off(first);
    let there = binance.calls().split_off(first_there);
    // One page of bitcoin and one of USDT each time; before that all of them.
    assert_eq!(calls.len(), there.len() * 2);
    assert!(first > calls.len() * 5, "{first}");
    assert!(there.iter().all(|(_, since)| *since > today() - 300 * DAY));
    assert_eq!(points(&body)[0].0, FIRST);
}

#[tokio::test]
async fn it_needs_both_exchanges() {
    let premiums = "?search=coinbase-premium";
    let (_upstream, _binance, harness) = start(|_| {}).await;
    let coins = ["btc", "eth", "sol"];
    assert_eq!(
        harness.ids(premiums).await,
        coins.map(|coin| format!("asset.{coin}.coinbase-premium"))
    );
    for off in [
        (|source| source == "binance") as fn(&str) -> bool,
        |source| source == "coinbase",
    ] {
        let (_upstream, _binance, harness) = start(|setup| setup.config.is_off = off).await;
        assert!(harness.ids(premiums).await.is_empty());
    }
}

#[tokio::test]
#[ignore = "calls api.exchange.coinbase.com and api.kucoin.com"]
async fn live_premium() {
    let symbols = ["BTC/USDT", "ETH/USDT", "SOL/USDT"];
    let mut setup = Setup::new();
    let stand_in = Exchange::stand_in(&symbols).await;
    setup.registry.register(stand_in);
    let harness = support::live(setup).await;
    for coin in ["btc", "eth", "sol"] {
        let path = format!("/v1/series/asset.{coin}.coinbase-premium");
        let history = points(&harness.body(&path).await);
        let last = history.last().unwrap();
        println!(
            "{coin}: {} days since {}, {:?}",
            history.len(),
            history[0].0,
            &history[history.len() - 5..]
        );
        assert!(history[0].0 >= FIRST);
        assert!(last.0 == today() && last.1.abs() < 20.0, "{last:?}");
    }
}
