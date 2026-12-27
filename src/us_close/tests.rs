use std::path::PathBuf;

use chrono::Utc;

use super::*;
use crate::{
    models::UnifiedMarketType,
    recorder::{Fill, Identity, Reading, RecorderConfig, Round, RoundRow, Sides},
};

/// UTC.
fn utc(year: i32, month: u32, day: u32, hour: u32, minute: u32) -> i64 {
    let at = Utc.with_ymd_and_hms(year, month, day, hour, minute, 0);
    at.unwrap().timestamp_millis()
}

#[test]
fn closes_follow_the_calendar_and_the_clocks_of_new_york() {
    let christmas_eve = utc(2026, 12, 24, 18, 0);
    let monday = utc(2026, 12, 28, 21, 0);
    for (now, last, next) in [
        // A normal day, before, at and after 16:00.
        (
            utc(2026, 12, 23, 20, 59),
            utc(2026, 12, 22, 21, 0),
            utc(2026, 12, 23, 21, 0),
        ),
        (
            utc(2026, 12, 23, 21, 0),
            utc(2026, 12, 23, 21, 0),
            christmas_eve,
        ),
        // 13:00, then a Friday holiday and the weekend.
        (
            utc(2026, 12, 24, 17, 59),
            utc(2026, 12, 23, 21, 0),
            christmas_eve,
        ),
        (utc(2026, 12, 24, 19, 0), christmas_eve, monday),
        (utc(2026, 12, 25, 22, 0), christmas_eve, monday),
        (utc(2026, 12, 27, 12, 0), christmas_eve, monday),
        // It is the next day in UTC, still the same one in New York.
        (
            utc(2026, 12, 23, 3, 0),
            utc(2026, 12, 22, 21, 0),
            utc(2026, 12, 23, 21, 0),
        ),
        // The clocks go forward on 8 March and back on 1 November 2026.
        (
            utc(2026, 3, 8, 12, 0),
            utc(2026, 3, 6, 21, 0),
            utc(2026, 3, 9, 20, 0),
        ),
        (
            utc(2026, 11, 1, 12, 0),
            utc(2026, 10, 30, 20, 0),
            utc(2026, 11, 2, 21, 0),
        ),
        // Over New Year, and a year whose holiday falls on a Saturday.
        (
            utc(2027, 1, 2, 0, 0),
            utc(2026, 12, 31, 21, 0),
            utc(2027, 1, 4, 21, 0),
        ),
        (
            utc(2028, 1, 1, 12, 0),
            utc(2027, 12, 31, 21, 0),
            utc(2028, 1, 3, 21, 0),
        ),
    ] {
        let at = Utc.timestamp_millis_opt(now).unwrap();
        assert_eq!(last_close(now), Some(last), "last at {at}");
        assert_eq!(next_close(now), Some(next), "next at {at}");
    }
}

#[test]
fn a_year_without_a_table_has_no_close() {
    let new_year = utc(2026, 1, 1, 12, 0);
    assert_eq!(last_close(new_year), None, "2025 is not in the table");
    assert_eq!(next_close(new_year), Some(utc(2026, 1, 2, 21, 0)));
    let last = utc(2029, 12, 31, 21, 0);
    assert_eq!(last_close(last), Some(last));
    assert_eq!(next_close(last), None);
    let after = utc(2030, 1, 2, 12, 0);
    assert_eq!((last_close(after), next_close(after)), (None, None));
}

#[test]
fn the_table_names_weekdays_only() {
    for year in &YEARS {
        for (month, day) in year.closed.iter().chain(year.short) {
            let date = NaiveDate::from_ymd_opt(year.year, *month, *day).unwrap();
            assert!(date.weekday().num_days_from_monday() < 5, "{date}");
        }
        assert!(year.short.iter().all(|day| !year.closed.contains(day)));
    }
}

struct Bench {
    routes: Routes,
    folder: PathBuf,
}

impl Bench {
    /// A recorder that has seen these markets of `hyperliquid`.
    async fn start(name: &str, markets: &[&str]) -> Self {
        let name = format!("ferris-us-close-{}-{name}", std::process::id());
        let folder = std::env::temp_dir().join(name);
        let config = RecorderConfig {
            path: Some(folder.clone()),
            ..RecorderConfig::default()
        };
        let recorder = Recorder::start(config).await;
        for (exchange, markets) in [("hyperliquid", markets), ("bybit", &["OTHER"][..])] {
            let now = now_ms() as i64;
            let rows = markets.iter().map(|market| row(exchange, market, now));
            let round = Round {
                slot: now,
                exchange: exchange.into(),
                rows: rows.collect(),
            };
            recorder.record(round).await.unwrap();
        }
        let exchanges = ["hyperliquid", "bybit", "aster"];
        let exchanges = exchanges.map(|id| (id.to_string(), Mutex::default()));
        Self {
            routes: Routes {
                recorder,
                exchanges: exchanges.into(),
            },
            folder,
        }
    }

    async fn price(&self, market: &str, at: i64, price: f64) {
        let fill = Fill {
            market_id: market.into(),
            field: Field::Mark,
            unit: None,
            points: vec![(at, price)],
        };
        assert_eq!(self.routes.recorder.fill(fill).await.unwrap(), 1);
    }

    async fn closes(&self, exchange: &str, now: i64) -> Arc<Closes> {
        self.routes.closes(exchange, now).await.unwrap()
    }

    async fn stop(self) {
        self.routes.recorder.stop().await;
        let _ = std::fs::remove_dir_all(self.folder);
    }
}

fn row(exchange: &str, market: &str, now: i64) -> RoundRow {
    RoundRow {
        identity: Identity {
            market_id: market.into(),
            exchange: exchange.into(),
            native_id: market.into(),
            symbol: format!("{market}/USDC"),
            market_type: UnifiedMarketType::Perp,
            base: market.into(),
            quote: "USDC".into(),
            settle: Some("USDC".into()),
            asset_class: None,
        },
        oi_sides: Sides::One,
        open_interest: None,
        mark: Some(Reading {
            value: 1.0,
            received_at: now,
        }),
        index: None,
        funding: None,
        volume: None,
    }
}

fn prices(closes: &Closes) -> Vec<(&str, f64)> {
    let prices = closes.prices.iter();
    prices.map(|(id, price)| (id.as_str(), *price)).collect()
}

#[tokio::test]
async fn prices_are_those_of_the_minute_nearest_to_the_close() {
    let bench = Bench::start("nearest", &["GOLD", "TSLA", "EARLY", "TIE", "FAR", "NONE"]).await;
    let close = utc(2026, 12, 24, 18, 0);
    for (market, minutes, price) in [
        ("GOLD", -1, 3_640.0),
        ("GOLD", 0, 3_643.7),
        ("GOLD", 1, 3_650.0),
        ("TSLA", -5, 390.0),
        ("TSLA", 2, 391.64),
        ("EARLY", -10, 5.0),
        ("TIE", -3, 7.0),
        ("TIE", 3, 8.0),
        ("FAR", -11, 1.0),
        ("FAR", 11, 1.0),
    ] {
        bench.price(market, close + minutes * MINUTE, price).await;
    }
    bench.price("OTHER", close, 9.0).await;
    // Two days later, over a holiday and a weekend, from packed blocks.
    let closes = bench.closes("hyperliquid", utc(2026, 12, 27, 6, 0)).await;
    assert_eq!(closes.closed_at, Some(close));
    assert_eq!(closes.next_close_at, Some(utc(2026, 12, 28, 21, 0)));
    assert_eq!(
        prices(&closes),
        [
            ("GOLD", 3_643.7),
            ("TSLA", 391.64),
            ("EARLY", 5.0),
            ("TIE", 7.0)
        ]
    );
    bench.stop().await;
}

#[tokio::test]
async fn each_close_is_read_at_its_own_hour() {
    let bench = Bench::start("hours", &["GOLD"]).await;
    let closes = [
        // 16:00 in winter and in summer time, around both changes.
        (utc(2026, 3, 6, 21, 0), utc(2026, 3, 8, 12, 0), 1.0),
        (utc(2026, 3, 9, 20, 0), utc(2026, 3, 9, 21, 30), 2.0),
        (utc(2026, 10, 30, 20, 0), utc(2026, 11, 1, 12, 0), 3.0),
        (utc(2026, 11, 2, 21, 0), utc(2026, 11, 3, 6, 0), 4.0),
        // 13:00.
        (utc(2026, 11, 27, 18, 0), utc(2026, 11, 28, 12, 0), 5.0),
    ];
    for (close, now, price) in closes {
        bench.price("GOLD", close - 60 * MINUTE, 100.0).await;
        bench.price("GOLD", close, price).await;
        bench.price("GOLD", close + 60 * MINUTE, 100.0).await;
        let found = bench.closes("hyperliquid", now).await;
        assert_eq!(found.closed_at, Some(close));
        assert_eq!(prices(&found), [("GOLD", price)]);
    }
    bench.stop().await;
}

#[tokio::test]
async fn an_answer_is_kept_until_the_next_close_once_its_rounds_are_in() {
    let bench = Bench::start("kept", &["GOLD"]).await;
    let close = utc(2026, 12, 22, 21, 0);
    let next = utc(2026, 12, 23, 21, 0);
    let price = |closes: Arc<Closes>| closes.prices.first().map(|(_, price)| *price);

    bench.price("GOLD", close - 2 * MINUTE, 1.0).await;
    assert_eq!(price(bench.closes("hyperliquid", close).await), Some(1.0));
    // The round of the close itself arrives after the first request.
    bench.price("GOLD", close, 2.0).await;
    let later = close + SETTLED_AFTER;
    let settled = bench.closes("hyperliquid", later).await;
    assert_eq!(price(settled.clone()), Some(2.0));
    let kept = bench.closes("hyperliquid", next - 1).await;
    assert!(Arc::ptr_eq(&settled, &kept));

    // Nothing around the next one yet: said so, and asked again soon.
    let empty = bench.closes("hyperliquid", next + SETTLED_AFTER).await;
    assert_eq!((empty.closed_at, empty.prices.len()), (None, 0));
    assert_eq!(empty.next_close_at, Some(utc(2026, 12, 24, 18, 0)));
    bench.price("GOLD", next, 3.0).await;
    let filled = bench.closes("hyperliquid", next + SETTLED_AFTER + MINUTE);
    assert_eq!(price(filled.await), Some(3.0));
    // An exchange the recorder never saw.
    assert_eq!(bench.closes("aster", next).await.closed_at, None);
    // A year without a table.
    let unknown = bench.closes("bybit", utc(2030, 6, 1, 0, 0)).await;
    assert_eq!((unknown.closed_at, unknown.next_close_at), (None, None));
    bench.stop().await;
}

async fn get(base: &str, query: &str) -> (u16, serde_json::Value) {
    let reply = reqwest::get(format!("{base}/v1/us-close{query}"));
    let reply = reply.await.unwrap();
    (reply.status().as_u16(), reply.json().await.unwrap())
}

async fn serve(recorder: Recorder) -> (String, tokio::task::JoinHandle<()>) {
    let app = router(recorder, ["hyperliquid".to_string()]);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (base, task)
}

#[tokio::test]
async fn the_route_refuses_what_it_does_not_know() {
    let (base, task) = serve(Recorder::start(RecorderConfig::default()).await).await;
    let (status, body) = get(&base, "?exchange=hyperliquid").await;
    assert_eq!((status, &body["code"]), (503, &"RECORDER_OFF".into()));
    task.abort();

    let bench = Bench::start("route", &["GOLD"]).await;
    let (base, task) = serve(bench.routes.recorder.clone()).await;
    for (query, status, code) in [
        ("", 400, "VALIDATION_ERROR"),
        ("?exchange=hyperliquid&day=1", 400, "VALIDATION_ERROR"),
        ("?exchange=nowhere", 422, "INVALID_EXCHANGE"),
    ] {
        let (found, body) = get(&base, query).await;
        assert_eq!((found, &body["code"]), (status, &code.into()), "{query}");
    }
    let (status, body) = get(&base, "?exchange=Hyperliquid").await;
    assert_eq!(status, 200);
    assert_eq!(body["exchange"], "hyperliquid");
    assert_eq!(body["columns"], serde_json::json!(["marketId", "price"]));
    let members = body.as_object().unwrap();
    for member in ["timestamp", "closedAt", "nextCloseAt", "prices"] {
        assert!(members.contains_key(member), "{member}");
    }
    task.abort();
    bench.stop().await;
}
