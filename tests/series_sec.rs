//! Treasury companies in `/v1/series`, over a mock of the SEC. Its newest
//! reports are those of 2026-12-21 with their dates a week on, so they follow
//! what the program's own file has.

use std::sync::Arc;

use async_trait::async_trait;
use ferris_market_data_backend::{
    exchanges::traits::{ExchangeError, MarketDataExchange},
    models::{
        CcxtOhlcv, CcxtOrderBook, CcxtTrade, ExchangeDataCapabilities, FetchMarketsParams,
        FetchOhlcvParams, FetchOrderBookParams, FetchTradesParams, MarketCatalog,
    },
};
use serde_json::{json, Value};

#[allow(dead_code)]
#[path = "support/series.rs"]
mod support;
use support::{points, Harness, Setup, Upstream};

const DAY: i64 = 86_400_000;
/// 20 December 2026.
const KNOWN: i64 = 1_797_724_800_000;

/// The same price every day.
struct Exchange;

fn unsupported<T>() -> Result<T, ExchangeError> {
    Err(ExchangeError::UnsupportedFeature("not here".into()))
}

#[async_trait]
impl MarketDataExchange for Exchange {
    fn id(&self) -> &'static str {
        "hyperliquid"
    }
    fn capabilities(&self) -> ExchangeDataCapabilities {
        ExchangeDataCapabilities::unsupported()
    }
    async fn fetch_trades(&self, _: FetchTradesParams) -> Result<Vec<CcxtTrade>, ExchangeError> {
        unsupported()
    }
    async fn fetch_ohlcv(&self, asked: FetchOhlcvParams) -> Result<Vec<CcxtOhlcv>, ExchangeError> {
        let close = match asked.symbol.as_str() {
            "BTC/USDC:USDC" => 50_000.0,
            "ETH/USDC:USDC" => 1_500.0,
            "XYZ-MSTR/USDC:USDC" => 70.0,
            "XYZ-BMNR/USDC:USDC" => 14.0,
            _ => return unsupported(),
        };
        // Up to 28 December 2026, whatever day it is.
        let first = (asked.since.unwrap() as i64 + DAY - 1) / DAY;
        let days = first..=KNOWN / DAY + 8;
        Ok(days
            .take(1_000)
            .map(|day| ((day * DAY) as u64, 0.0, 0.0, 0.0, close, None))
            .collect())
    }
    async fn fetch_order_book(
        &self,
        _: FetchOrderBookParams,
    ) -> Result<CcxtOrderBook, ExchangeError> {
        unsupported()
    }
    async fn fetch_markets(&self, _: FetchMarketsParams) -> Result<MarketCatalog, ExchangeError> {
        unsupported()
    }
}

/// The newest first: a report on something else, the new one, the one the file
/// ends with, and a quarterly report.
fn submissions() -> String {
    json!({"filings": {"recent": {
        "form": ["8-K", "8-K", "8-K", "10-Q"],
        "filingDate": ["2026-12-30", "2026-12-28", "2026-12-21", "2026-12-20"],
        "accessionNumber": ["0-26-4", "0-26-3", "0-26-2", "0-26-1"],
        "primaryDocument": ["other.htm", "new.htm", "old.htm", "10q.htm"],
        "items": ["8.01,9.01", "7.01,8.01", "7.01,8.01", ""],
    }}})
    .to_string()
}

fn a_week_on(report: &str) -> String {
    report
        .replace("December 20, 2026", "December 27, 2026")
        .replace("December 14, 2026", "December 21, 2026")
}

fn sec(path: &str, held: &str) -> Option<String> {
    let strategy = include_str!("fixtures/series/sec_mstr.htm");
    let bitmine = include_str!("fixtures/series/sec_bmnr.htm");
    Some(match path {
        "/submissions/CIK0001050446.json" | "/submissions/CIK0001829311.json" => submissions(),
        "/Archives/edgar/data/1050446/0263/new.htm" => a_week_on(strategy).replace("855,000", held),
        "/Archives/edgar/data/1050446/0262/old.htm" => strategy.into(),
        "/Archives/edgar/data/1050446/0264/other.htm" => "<p>Notes were bought back.</p>".into(),
        "/Archives/edgar/data/1829311/0263/ex99-1.htm" => {
            a_week_on(bitmine).replace("6,115,953", "6,120,000")
        }
        "/Archives/edgar/data/1829311/0262/ex99-1.htm" => bitmine.into(),
        _ => return None,
    })
}

async fn start(url: &str, contact: &str) -> Harness {
    let mut setup = Setup::new();
    setup.set("SEC_BASE_URL", url);
    setup.set("SEC_DATA_BASE_URL", url);
    setup.set("FERRIS_CONTACT_EMAIL", contact);
    setup.registry.register(Arc::new(Exchange));
    setup.start().await
}

#[tokio::test]
async fn a_new_report_goes_on_from_the_file() {
    let upstream = Upstream::start(|path| sec(path, "856,000")).await;
    let harness = start(&upstream.base, "someone@example.com").await;
    let body = harness.body("/v1/series/asset.mstr.coin-holdings").await;
    let history = points(&body);
    assert_eq!(
        history[history.len() - 2..],
        [(KNOWN, 855_000.0), (KNOWN + 7 * DAY, 856_000.0)]
    );
    assert_eq!(
        (&body["unit"], &body["step"]),
        (&json!("coins"), &json!("week"))
    );
    let url = body["sourceUrl"].as_str().unwrap();
    assert!(url.ends_with("/1050446/0263/new.htm"), "{url}");
    assert_eq!(upstream.calls().len(), 4);

    let nav = harness.body("/v1/series/asset.mstr.nav-per-share").await;
    let history = points(&nav);
    // Of the week before, and with what was sold and bought back since.
    let per_share = |btc: f64, preferred: f64, shares: f64| {
        (btc * 50_000.0 + (4_740.0 - 6_713.7 - preferred) * 1e6) / shares
    };
    let close = |(day, value): (i64, f64), expected: f64| {
        assert!(
            (value / expected - 1.0).abs() < 1e-9,
            "{day}: {value}, not {expected}"
        );
    };
    close(
        history[history.len() - 3],
        per_share(855_000.0, 11_375.1, 450_704_573.0),
    );
    let now = per_share(856_000.0, 11_375.1 - 353.0104, 461_638_035.0);
    close(history[history.len() - 2], now);
    // The texts are kept: only the list was asked for again.
    assert_eq!(upstream.calls().len(), 5);
    let ratio = harness.body("/v1/series/asset.mstr.price-to-nav").await;
    close(*points(&ratio).last().unwrap(), 70.0 / now);
    assert_eq!(ratio["baseline"], 1.0);
    let ratio = harness
        .body("/v1/series/asset.mstr.price-to-coin-value")
        .await;
    close(
        *points(&ratio).last().unwrap(),
        70.0 * 461_638_035.0 / (856_000.0 * 50_000.0),
    );

    // The program has no figures of its coins without its few bitcoin.
    let nav = harness.body("/v1/series/asset.bmnr.nav-per-share").await;
    let coins = 6_120_000.0 * 1_500.0 + 216.0 * 50_000.0;
    let history = points(&nav);
    close(
        history[history.len() - 1],
        (coins + (211.0 - 349.0) * 1e6) / 616_185_868.0,
    );
    // From the first report that gives the shares, 9 July 2026.
    assert_eq!(history[0].0, 1_783_555_200_000);
}

/// The reports of the three weeks after the file, the newest first, each held
/// at a path of its own: `/{cik}/0261/…` is the first.
fn three_weeks(path: &str) -> Option<String> {
    path.starts_with("/submissions/").then(|| {
        json!({"filings": {"recent": {
            "form": ["8-K", "8-K", "8-K"],
            "filingDate": ["2027-01-11", "2027-01-04", "2026-12-28"],
            "accessionNumber": ["0-26-3", "0-26-2", "0-26-1"],
            "primaryDocument": ["a.htm", "a.htm", "a.htm"],
            "items": ["7.01,8.01", "7.01,8.01", "7.01,8.01"],
        }}})
        .to_string()
    })
}

/// The report of 2026-12-21 so many weeks on.
fn weeks_on(report: &str, weeks: usize) -> String {
    let ends = [
        "December 20, 2026",
        "December 27, 2026",
        "January 3, 2027",
        "January 10, 2027",
    ];
    let begins = [
        "December 14, 2026",
        "December 21, 2026",
        "December 28, 2026",
        "January 4, 2027",
    ];
    report
        .replace(ends[0], ends[weeks])
        .replace(begins[0], begins[weeks])
}

async fn newest(harness: &Harness, id: &str) -> (f64, Value) {
    let body = harness.body(&format!("/v1/series/{id}")).await;
    (points(&body).last().unwrap().1, body["stale"].clone())
}

#[tokio::test]
async fn a_refused_report_is_stale_until_a_later_one_says_what_is_held() {
    let strategy = include_str!("fixtures/series/sec_mstr.htm");
    // The first is misread, and by the first server the others too.
    let answers = |second: &'static str, third: &'static str| {
        move |path: &str| {
            let held = |weeks, held| Some(weeks_on(strategy, weeks).replace("855,000", held));
            match path.strip_prefix("/Archives/edgar/data/1050446/") {
                Some("0261/a.htm") => held(1, "85,000"),
                Some("0262/a.htm") => held(2, second),
                Some("0263/a.htm") => held(3, third),
                _ => three_weeks(path),
            }
        }
    };
    let upstream = Upstream::start(answers("8,570,000", "857")).await;
    let harness = start(&upstream.base, "someone@example.com").await;
    let holdings = "asset.mstr.coin-holdings";
    assert_eq!(newest(&harness, holdings).await, (855_000.0, json!(true)));
    let (_, stale) = newest(&harness, "asset.mstr.price-to-nav").await;
    assert_eq!(stale, true);

    let upstream = Upstream::start(answers("857,000", "858,000")).await;
    let harness = start(&upstream.base, "someone@example.com").await;
    assert_eq!(newest(&harness, holdings).await, (858_000.0, json!(false)));
    // The shares sold in the first week are not in these.
    let (_, stale) = newest(&harness, "asset.mstr.price-to-nav").await;
    assert_eq!(stale, true);

    // A true jump is believed when the next week says the same.
    let upstream = Upstream::start(answers("90,000", "91,000")).await;
    let harness = start(&upstream.base, "someone@example.com").await;
    let body = harness.body(&format!("/v1/series/{holdings}")).await;
    assert_eq!(
        points(&body)[points(&body).len() - 3..],
        [
            (KNOWN, 855_000.0),
            (KNOWN + 14 * DAY, 90_000.0),
            (KNOWN + 21 * DAY, 91_000.0)
        ]
    );
    assert_eq!(body["stale"], false);
}

#[tokio::test]
async fn a_filing_without_the_weekly_report_is_passed_over() {
    let bitmine = include_str!("fixtures/series/sec_bmnr.htm");
    let upstream = Upstream::start(move |path| {
        match path.strip_prefix("/Archives/edgar/data/1829311/") {
            // The first has no exhibit of this name.
            Some("0262/ex99-1.htm") => Some(bitmine.replace("comprised of", "made of")),
            Some("0263/ex99-1.htm") => Some(weeks_on(bitmine, 3).replace("6,115,953", "6,130,000")),
            _ => three_weeks(path),
        }
    })
    .await;
    let harness = start(&upstream.base, "someone@example.com").await;
    let holdings = newest(&harness, "asset.bmnr.coin-holdings").await;
    assert_eq!(holdings, (6_130_000.0, json!(false)));
    // It states every figure of its own.
    let (_, stale) = newest(&harness, "asset.bmnr.price-to-nav").await;
    assert_eq!(stale, false);
}

#[tokio::test]
async fn without_the_sec_the_file_is_served() {
    let upstream = Upstream::start(|path| sec(path, "856,000")).await;
    let harness = start(&upstream.base, "").await;
    let path = "/v1/series/asset.mstr.coin-holdings";
    let body = harness.body(path).await;
    assert_eq!(points(&body).last(), Some(&(KNOWN, 855_000.0)));
    assert_eq!(
        (&body["stale"], &body["credit"]),
        (&json!(false), &json!("Data: SEC EDGAR"))
    );
    assert!(upstream.calls().is_empty());

    // Asked and down: the same, and it says so.
    upstream.fail_with(503);
    let harness = start(&upstream.base, "someone@example.com").await;
    let body = harness.body(path).await;
    assert_eq!(points(&body).last(), Some(&(KNOWN, 855_000.0)));
    assert_eq!(body["stale"], true);
}
