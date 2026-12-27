//! Item 107 over a mock of Upbit and Frankfurter, and a Binance that has only
//! closes. The prices are those of 26 December 2026.

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Datelike, Weekday};
use serde_json::{json, Value};

#[allow(dead_code)]
#[path = "support/closes.rs"]
mod closes;
#[allow(dead_code)]
#[path = "support/series.rs"]
mod support;
use closes::Exchange;
use support::{points, Harness, Setup, Upstream};

const DAY: i64 = 86_400_000;
/// 2024-06-07T00:00:00Z, Upbit's first day of USDT.
const FIRST_USDT: i64 = 1_717_718_400_000;
/// 2017-09-25T00:00:00Z, and of bitcoin.
const FIRST: i64 = 1_506_297_600_000;

fn today() -> i64 {
    let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as i64;
    now / DAY * DAY
}

fn date(day: i64) -> chrono::NaiveDate {
    DateTime::from_timestamp_millis(day).unwrap().date_naive()
}

fn upbit(asked: &str) -> Option<String> {
    let url = reqwest::Url::parse(&format!("http://x{asked}")).unwrap();
    assert_eq!(url.path(), "/candles/days");
    let query = |name: &str| {
        let (_, value) = url.query_pairs().find(|(key, _)| key == name).unwrap();
        value.to_string()
    };
    let to = DateTime::parse_from_rfc3339(&query("to")).unwrap();
    let count: usize = query("count").parse().unwrap();
    assert!(count <= 200);
    let (first, price) = match &*query("market") {
        "KRW-BTC" => (FIRST, 66_486_000.0),
        "KRW-USDT" => (FIRST_USDT, 1_351.0),
        _ => return None,
    };
    // The newest first, without a day that begins at `to`.
    let newest = (to.timestamp_millis() - 1).div_euclid(DAY);
    let days = (first / DAY..=newest).rev().take(count);
    let candles = days.map(|day| {
        json!({"candle_date_time_utc": format!("{}T00:00:00", date(day * DAY)),
            "candle_date_time_kst": format!("{}T09:00:00", date(day * DAY)),
            "trade_price": price})
    });
    Some(Value::from_iter(candles).to_string())
}

/// 1,332.78 won, but 1,000 on Saturdays and Sundays if it had any.
fn frankfurter(asked: &str) -> Option<String> {
    let since = asked.strip_prefix('/')?;
    let since = since.strip_suffix("..?base=USD&symbols=KRW")?;
    let since: chrono::NaiveDate = since.parse().unwrap();
    let from = since.and_time(Default::default()).and_utc();
    let from = from.timestamp_millis() / DAY - 3;
    let days = (from..=today() / DAY - 1).map(|day| date(day * DAY));
    let open = days.filter(|day| !matches!(day.weekday(), Weekday::Sat | Weekday::Sun));
    let rates = open.map(|day| (day.to_string(), json!({"KRW": 1332.78})));
    let rates: serde_json::Map<_, _> = rates.collect();
    Some(json!({"amount": 1.0, "base": "USD", "rates": rates}).to_string())
}

type IsOff = fn(&str) -> bool;

struct Mocks {
    upbit: Arc<Upstream>,
    frankfurter: Arc<Upstream>,
    binance: Arc<Exchange>,
}

async fn start(change: impl FnOnce(&mut Setup)) -> (Mocks, Harness) {
    let mocks = Mocks {
        upbit: Upstream::start(upbit).await,
        frankfurter: Upstream::start(frankfurter).await,
        binance: Exchange::new("binance", |symbol, since| {
            assert_eq!(symbol, "BTC/USDT");
            let days = (since + DAY - 1) / DAY..=today() / DAY;
            days.map(|day| (day * DAY, 49_172.0)).collect()
        }),
    };
    let mut setup = Setup::new();
    setup.set("UPBIT_BASE_URL", &mocks.upbit.base);
    setup.set("FRANKFURTER_BASE_URL", &mocks.frankfurter.base);
    setup.registry.register(mocks.binance.clone());
    change(&mut setup);
    (mocks, setup.start().await)
}

#[tokio::test]
async fn bitcoin_and_usdt_have_the_same_premium() {
    let (mocks, harness) = start(|_| {}).await;
    let bitcoin = harness.body("/v1/series/asset.btc.korea-premium").await;
    let history = points(&bitcoin);
    // Weekends count, at the rate of the Friday before.
    assert_eq!(history.len() as i64, (today() - FIRST) / DAY + 1);
    assert_eq!(history[0], (FIRST, 0.014504));
    assert_eq!(*history.last().unwrap(), (today(), 0.014504));
    let said = ["unit", "baseline", "partial", "sourceUrl"].map(|name| &bitcoin[name]);
    assert_eq!(
        json!(said),
        json!(["percent", 0.0, true, "https://upbit.com"])
    );
    let mut friday = today() - DAY;
    while matches!(date(friday).weekday(), Weekday::Sat | Weekday::Sun) {
        friday -= DAY;
    }
    let of = date(friday).format("%-d %b %Y");
    let fact = json!([{"label": "USD/KRW", "value": format!("1332.78 of {of}")}]);
    assert_eq!(bitcoin["facts"], fact);

    // It asks no other exchange.
    let asked = mocks.binance.calls().len();
    let usdt = harness.body("/v1/series/asset.usdt.korea-premium").await;
    let history = points(&usdt);
    assert_eq!(history[0], (FIRST_USDT, 0.013671));
    assert_eq!(history.last().unwrap().0, today());
    assert_eq!(mocks.binance.calls().len(), asked);
    // The rates' past was there already.
    assert_eq!(mocks.frankfurter.calls().len(), 3);
}

#[tokio::test]
async fn only_the_newest_page_is_read_again() {
    let (mocks, harness) = start(|setup| setup.config.ttl = Some(Duration::ZERO)).await;
    let path = "/v1/series/asset.usdt.korea-premium";
    harness.body(path).await;
    let first = mocks.upbit.calls().len();
    let mut body = harness.body(path).await;
    while body["stale"] == true {
        body = harness.body(path).await;
    }
    let pages = mocks.upbit.calls().len() - first;
    let rates = mocks.frankfurter.calls().len() - 2;
    assert_eq!(pages, rates);
    assert!(first > 4, "{first}");
    assert_eq!(points(&body)[0].0, FIRST_USDT);
}

#[tokio::test]
async fn it_is_listed_as_long_as_its_sources_are_on() {
    let all = ["btc", "eth", "xrp", "usdt"];
    let cases: [(IsOff, &[&str]); 4] = [
        (|_| false, &all),
        (|source| source == "binance", &["usdt"]),
        (|source| source == "frankfurter", &[]),
        (|source| source == "upbit", &[]),
    ];
    for (is_off, coins) in cases {
        let (_mocks, harness) = start(|setup| setup.config.is_off = is_off).await;
        let expected = coins
            .iter()
            .map(|coin| format!("asset.{coin}.korea-premium"));
        assert_eq!(
            harness.ids("?search=korea").await,
            expected.collect::<Vec<_>>()
        );
    }
}

#[tokio::test]
#[ignore = "calls api.upbit.com, api.frankfurter.dev and api.kucoin.com"]
async fn live_premium() {
    let mut setup = Setup::new();
    let symbols = ["BTC/USDT", "ETH/USDT", "XRP/USDT"];
    setup.registry.register(Exchange::stand_in(&symbols).await);
    let harness = support::live(setup).await;
    let mut last = Vec::new();
    for coin in ["btc", "eth", "xrp", "usdt"] {
        let path = format!("/v1/series/asset.{coin}.korea-premium");
        let body = harness.body(&path).await;
        let history = points(&body);
        println!(
            "{coin}: {} days since {}, {:?} {}",
            history.len(),
            date(history[0].0),
            &history[history.len() - 3..],
            body["facts"]
        );
        assert_eq!(history.last().unwrap().0, today());
        last.push(history.last().unwrap().1);
    }
    assert!((last[0] - last[3]).abs() < 0.01, "{last:?}");
}
