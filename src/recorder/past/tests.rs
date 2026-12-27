use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::atomic::{AtomicU32, Ordering},
};

use axum::{
    body::Bytes,
    extract::Query,
    http::Uri,
    response::{IntoResponse, Response},
    Json, Router,
};
use parking_lot::Mutex;
use serde_json::json;

use super::{
    sources::{Kind, Reach},
    *,
};
use crate::{
    exchanges::budget::Budget,
    models::UnifiedMarketType,
    recorder::{
        read::{In, Span},
        Amount, Identity, RecorderConfig, Sides, HOUR,
    },
};

const STEP: i64 = 5 * MINUTE;

struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let next = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("ferris-past-{}-{next}", std::process::id());
        Self(std::env::temp_dir().join(name))
    }

    async fn recorder(&self) -> Recorder {
        Recorder::start(RecorderConfig {
            path: Some(self.0.clone()),
            read: None,
            jobs: Some(BTreeSet::from([Job::Past])),
        })
        .await
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Debug, Clone)]
struct Call {
    path: String,
    query: BTreeMap<String, String>,
    body: Value,
    at: Instant,
}

impl Call {
    fn number(&self, name: &str) -> i64 {
        self.query[name].parse().unwrap()
    }
}

/// An exchange on this machine. It answers with `answer`, given the call and
/// how many came before it; `None` is an answer that never comes.
struct Mock {
    base: String,
    calls: Arc<Mutex<Vec<Call>>>,
    server: JoinHandle<()>,
}

impl Mock {
    async fn start(
        answer: impl Fn(&Call, usize) -> Option<Response> + Clone + Send + Sync + 'static,
    ) -> Self {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let seen = calls.clone();
        let handler =
            move |uri: Uri, Query(query): Query<BTreeMap<String, String>>, body: Bytes| {
                let call = Call {
                    path: uri.path().into(),
                    query,
                    body: serde_json::from_slice(&body).unwrap_or_default(),
                    at: Instant::now(),
                };
                let before = {
                    let mut seen = seen.lock();
                    seen.push(call.clone());
                    seen.len() - 1
                };
                let answer = answer(&call, before);
                async move {
                    match answer {
                        Some(answer) => answer,
                        None => std::future::pending().await,
                    }
                }
            };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new().fallback(handler);
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            base,
            calls,
            server,
        }
    }

    fn calls(&self) -> Vec<Call> {
        self.calls.lock().clone()
    }

    fn source(&self, kind: Kind) -> Source {
        Source {
            id: "binance",
            kind,
            base: self.base.clone(),
            lists: Vec::new(),
            budget: Arc::new(Budget::new(1_000_000, Duration::from_secs(1), 60_000)),
            flights: 1,
            batch: 1,
            reach: Reach::Last(30 * DAY),
        }
    }
}

impl Drop for Mock {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// What the mock's Binance had open at a time. Exact in 32 bits.
fn coins_at(time: i64) -> f64 {
    (time / STEP % 10_000 + 1) as f64
}

/// Rows for every mark asked for, at most 500, at a price of 2.
fn binance(call: &Call) -> Response {
    let (from, until) = (call.number("startTime"), call.number("endTime"));
    let first = (from + STEP - 1).div_euclid(STEP) * STEP;
    let rows: Vec<_> = (first..=until)
        .step_by(STEP as usize)
        .take(500)
        .map(|time| {
            json!({
                "symbol": call.query["symbol"], "timestamp": time,
                "sumOpenInterest": format!("{:.8}", coins_at(time)),
                "sumOpenInterestValue": format!("{:.8}", coins_at(time) * 2.0),
            })
        })
        .collect();
    Json(rows).into_response()
}

fn market_id(native_id: &str) -> String {
    format!("[\"binance\",\"{native_id}\"]")
}

/// Records one round with open interest `coins`, and returns the targets.
async fn record(recorder: &Recorder, native_ids: &[&str], slot: i64, coins: f64) -> Vec<Target> {
    let received_at = now_ms() as i64;
    let rows = native_ids.iter().map(|native_id| RoundRow {
        identity: Identity {
            market_id: market_id(native_id),
            exchange: "binance".into(),
            native_id: (*native_id).into(),
            symbol: format!("{native_id}/USDT"),
            market_type: UnifiedMarketType::Perp,
            base: (*native_id).into(),
            quote: "USDT".into(),
            settle: Some("USDT".into()),
            asset_class: None,
        },
        oi_sides: Sides::One,
        open_interest: Some(Amount {
            coins: Some(coins),
            dollars: None,
            received_at,
        }),
        mark: None,
        index: None,
        funding: None,
        volume: None,
    });
    let round = Round {
        slot,
        exchange: "binance".into(),
        rows: rows.collect(),
    };
    assert_eq!(recorder.record(round).await.unwrap(), native_ids.len());
    native_ids
        .iter()
        .map(|native_id| Target {
            id: recorder.market(&market_id(native_id)).unwrap().id,
            market_id: market_id(native_id),
            native_id: (*native_id).into(),
            unit: Unit::Coins,
            contract_size: Some(1.0),
            volume: 0.0,
        })
        .collect()
}

/// Works until nothing is left to do.
async fn finish(fetcher: &Fetcher, targets: &[Target], seen: &mut Vec<i64>) {
    let work = fetcher.work(targets.to_vec(), seen);
    let done = async {
        loop {
            tokio::time::sleep(Duration::from_millis(50)).await;
            // The table of gaps is made by `work`.
            if fetcher
                .unfinished(targets)
                .await
                .is_ok_and(|q| q.is_empty())
            {
                break;
            }
        }
    };
    tokio::select! {
        ended = work => panic!("{ended:?}"),
        () = done => {}
        () = tokio::time::sleep(Duration::from_secs(20)) => panic!("not done in time"),
    }
}

async fn stored(recorder: &Recorder, native_id: &str, field: Field) -> BTreeMap<i64, f64> {
    let now = now_ms() as i64;
    let span = Span {
        from: now - 400 * DAY,
        until: now + MINUTE,
        step: MINUTE,
    };
    let id = market_id(native_id);
    let history = recorder.history(&id, field, In::Stored, span).await;
    let points = history.unwrap().unwrap().points;
    points.into_iter().map(|p| (p.time, p.value)).collect()
}

/// A minute that is no 5-minute mark, with nothing recorded near it.
fn round_slot() -> i64 {
    let now = now_ms() as i64 / MINUTE * MINUTE;
    if now % STEP == 0 {
        now - MINUTE
    } else {
        now
    }
}

#[tokio::test]
async fn pages_join_without_a_gap_or_a_repeated_time() {
    let mock = Mock::start(|call, _| Some(binance(call))).await;
    let folder = Folder::new();
    let recorder = folder.recorder().await;
    let slot = round_slot();
    let targets = record(&recorder, &["LARGE", "SMALL"], slot, 7.0).await;
    let fetcher = Fetcher::new(recorder.clone(), mock.source(Kind::Binance)).unwrap();
    finish(&fetcher, &targets, &mut Vec::new()).await;

    let calls = mock.calls();
    let (large, small) = calls.split_at(calls.len() / 2);
    for (name, calls) in [("LARGE", large), ("SMALL", small)] {
        assert!(calls.iter().all(|call| call.query["symbol"] == name));
        assert_eq!(calls.len(), 18);
        for pair in calls.windows(2) {
            assert_eq!(pair[0].number("startTime") - 1, pair[1].number("endTime"));
        }
        let from = calls.last().unwrap().number("startTime");
        let until = calls[0].number("endTime");
        assert!((until - from - 30 * DAY).abs() < MINUTE);

        let mut amounts = stored(&recorder, name, Field::OpenInterest).await;
        assert_eq!(amounts.remove(&slot), Some(7.0));
        let marks: Vec<_> = (from / STEP * STEP + STEP..=until)
            .step_by(STEP as usize)
            .collect();
        assert_eq!(amounts.keys().copied().collect::<Vec<_>>(), marks);
        assert!(amounts
            .iter()
            .all(|(time, coins)| *coins == coins_at(*time)));
        let prices = stored(&recorder, name, Field::Mark).await;
        assert_eq!(prices.len(), marks.len());
        assert!(prices.values().all(|price| *price == 2.0));
    }
    // Once is enough.
    finish(&fetcher, &targets, &mut Vec::new()).await;
    assert_eq!(mock.calls().len(), 36);
    recorder.stop().await;
}

#[tokio::test]
async fn a_restart_goes_on_where_the_fetch_stopped() {
    // The sixth answer never comes.
    let mock = Mock::start(|call, before| (before != 5).then(|| binance(call))).await;
    let folder = Folder::new();
    let recorder = folder.recorder().await;
    let targets = record(&recorder, &["LARGE", "SMALL"], round_slot(), 7.0).await;
    let fetcher = Fetcher::new(recorder.clone(), mock.source(Kind::Binance)).unwrap();
    let work = tokio::spawn(async move { fetcher.work(targets, &mut Vec::new()).await });
    while mock.calls().len() < 6 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    work.abort();
    let _ = work.await;
    recorder.stop().await;

    let recorder = folder.recorder().await;
    // The market begun is the smaller one by now, and still comes first.
    let slot = round_slot();
    let targets = record(&recorder, &["SMALL", "LARGE"], slot, 7.0).await;
    let fetcher = Fetcher::new(recorder.clone(), mock.source(Kind::Binance)).unwrap();
    finish(&fetcher, &targets, &mut Vec::new()).await;
    let calls = mock.calls();
    assert_eq!(calls[6].query["symbol"], "LARGE");
    assert_eq!(calls[6].query["endTime"], calls[5].query["endTime"]);
    assert_eq!(calls.len(), 36 + 1);
    let amounts = stored(&recorder, "LARGE", Field::OpenInterest).await;
    let times: Vec<_> = amounts.keys().filter(|time| *time % STEP == 0).collect();
    assert!(times.len() >= 8_639);
    assert!(times.windows(2).all(|pair| pair[1] - pair[0] == STEP));
    recorder.stop().await;
}

#[tokio::test]
async fn a_gap_in_the_rounds_is_fetched_and_survives_a_restart() {
    // Everything, then an answer that never comes, then the gap.
    let mock = Mock::start(|call, before| (before != 18).then(|| binance(call))).await;
    let folder = Folder::new();
    let recorder = folder.recorder().await;
    let slot = round_slot();
    let targets = record(&recorder, &["BTC"], slot, 7.0).await;
    let id = targets[0].id as usize;
    let fetcher = Fetcher::new(recorder.clone(), mock.source(Kind::Binance)).unwrap();
    let mut seen = Vec::new();
    finish(&fetcher, &targets, &mut seen).await;
    assert_eq!(mock.calls().len(), 18);
    assert_eq!(seen[id], slot);

    // Ten minutes are no gap yet, an hour is one.
    seen[id] = slot - 10 * MINUTE;
    finish(&fetcher, &targets, &mut seen).await;
    assert_eq!(mock.calls().len(), 18);
    seen[id] = slot - HOUR;
    let copy = targets.clone();
    let work = tokio::spawn(async move { fetcher.work(copy, &mut seen).await });
    while mock.calls().len() < 19 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    work.abort();
    let _ = work.await;

    let fetcher = Fetcher::new(recorder.clone(), mock.source(Kind::Binance)).unwrap();
    let mut seen = fetcher.newest().unwrap();
    finish(&fetcher, &targets, &mut seen).await;
    let calls = mock.calls();
    assert_eq!(calls.len(), 20);
    for call in &calls[18..] {
        assert_eq!(call.number("startTime"), slot - HOUR + MINUTE);
        assert_eq!(call.number("endTime"), slot - 1);
    }
    recorder.stop().await;
}

#[tokio::test]
async fn a_refusal_is_waited_out_and_loses_nothing() {
    let mock = Mock::start(|call, before| {
        Some(match before {
            2 => (
                axum::http::StatusCode::TOO_MANY_REQUESTS,
                [("retry-after", "1")],
                "slow down",
            )
                .into_response(),
            _ => binance(call),
        })
    })
    .await;
    let folder = Folder::new();
    let recorder = folder.recorder().await;
    let targets = record(&recorder, &["BTC"], round_slot(), 7.0).await;
    let fetcher = Fetcher::new(recorder.clone(), mock.source(Kind::Binance)).unwrap();
    finish(&fetcher, &targets, &mut Vec::new()).await;
    let calls = mock.calls();
    assert_eq!(calls.len(), 18 + 1);
    assert_eq!(calls[3].query, calls[2].query);
    assert!(calls[3].at - calls[2].at >= Duration::from_secs(1));
    recorder.stop().await;
}

#[tokio::test]
async fn a_gap_that_could_not_be_noted_is_found_again() {
    let mock = Mock::start(|call, _| Some(binance(call))).await;
    let folder = Folder::new();
    let recorder = folder.recorder().await;
    let slot = round_slot();
    let targets = record(&recorder, &["BTC"], slot, 7.0).await;
    let fetcher = Fetcher::new(recorder.clone(), mock.source(Kind::Binance)).unwrap();
    finish(&fetcher, &targets, &mut Vec::new()).await;
    let mut seen = fetcher.newest().unwrap();
    seen[targets[0].id as usize] = slot - HOUR;
    let refuse = "CREATE TRIGGER refuse BEFORE INSERT ON past_gap
                  BEGIN SELECT RAISE(ABORT, 'no space'); END";
    fetcher.store.create(refuse).await.unwrap();
    assert!(fetcher.new_gaps(&targets, &mut seen).await.is_err());
    fetcher.store.create("DROP TRIGGER refuse").await.unwrap();
    assert_eq!(
        fetcher.new_gaps(&targets, &mut seen).await.unwrap().len(),
        1
    );
    assert_eq!(
        fetcher.new_gaps(&targets, &mut seen).await.unwrap().len(),
        0
    );
    recorder.stop().await;
}

#[tokio::test]
async fn a_ban_is_shared_with_the_rounds() {
    let mock = Mock::start(|call, before| {
        Some(match before {
            0 => (
                axum::http::StatusCode::IM_A_TEAPOT,
                [("retry-after", "1")],
                "banned",
            )
                .into_response(),
            _ => binance(call),
        })
    })
    .await;
    let folder = Folder::new();
    let recorder = folder.recorder().await;
    let targets = record(&recorder, &["BTC"], round_slot(), 7.0).await;
    let fetcher = Fetcher::new(recorder.clone(), mock.source(Kind::Binance)).unwrap();
    let ban = recorder.ban("binance");
    // Of the rounds.
    let start = Instant::now();
    ban.banned(Some(Duration::from_secs(1)));
    let watch = async {
        while mock.calls().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(mock.calls()[0].at - start >= Duration::from_secs(1));
        // Of the past.
        while ban.until().is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let mut seen = Vec::new();
    tokio::join!(finish(&fetcher, &targets, &mut seen), watch);
    let calls = mock.calls();
    assert!(calls[1].at - calls[0].at >= Duration::from_secs(1));
    recorder.stop().await;
}

#[tokio::test]
async fn recorded_minutes_keep_their_value_and_the_past_shows_since_when() {
    let mock = Mock::start(|call, _| Some(binance(call))).await;
    let folder = Folder::new();
    let recorder = folder.recorder().await;
    let mark = now_ms() as i64 / STEP * STEP;
    let targets = record(&recorder, &["BTC"], mark, 0.5).await;
    let fetcher = Fetcher::new(recorder.clone(), mock.source(Kind::Binance)).unwrap();
    finish(&fetcher, &targets, &mut Vec::new()).await;
    let amounts = stored(&recorder, "BTC", Field::OpenInterest).await;
    assert_eq!(amounts[&mark], 0.5);
    assert_eq!(amounts[&(mark - STEP)], coins_at(mark - STEP));
    // The price of that minute was empty.
    assert_eq!(stored(&recorder, "BTC", Field::Mark).await[&mark], 2.0);

    let oldest = *amounts.keys().next().unwrap();
    let noted = recorder.backfills("binance", Field::OpenInterest).await;
    assert_eq!(noted.unwrap()[&market_id("BTC")].oldest, Some(oldest));
    recorder.stop().await;
    let recorder = folder.recorder().await;
    let figures = recorder.figures().await.unwrap();
    assert_eq!(figures.exchanges[0].open_interest_since, Some(oldest));
    recorder.stop().await;
}

#[tokio::test]
async fn a_market_listed_last_week_is_done_early_and_a_rejected_one_stops_nobody() {
    let listed = now_ms() as i64 - 7 * DAY;
    let mock = Mock::start(move |call, _| {
        if call.query["symbol"] == "GONE" {
            let body = json!({"code": -1121, "msg": "Invalid symbol."});
            return Some((axum::http::StatusCode::BAD_REQUEST, Json(body)).into_response());
        }
        if call.number("endTime") < listed {
            return Some(Json(json!([])).into_response());
        }
        Some(binance(call))
    })
    .await;
    let folder = Folder::new();
    let recorder = folder.recorder().await;
    let targets = record(&recorder, &["GONE", "NEW"], round_slot(), 7.0).await;
    let fetcher = Fetcher::new(recorder.clone(), mock.source(Kind::Binance)).unwrap();
    finish(&fetcher, &targets[1..], &mut Vec::new()).await;
    let calls = mock.calls().len();
    // Five pages with values, then four days without any.
    assert!((7..=9).contains(&calls), "{calls}");

    let mut waits = vec![0; 10];
    let work = fetcher.work(targets, &mut waits);
    let asked = async {
        while mock.calls().len() == calls {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    tokio::select! {
        ended = work => panic!("{ended:?}"),
        () = asked => {}
    }
    assert_eq!(mock.calls().len(), calls + 1);
    recorder.stop().await;
}

/// A page of the last two hours.
async fn page(mock: &Mock, kind: Kind, targets: &[Target]) -> Vec<Vec<Sample>> {
    let source = mock.source(kind);
    let http = Http::new(&source, Arc::default()).unwrap();
    let now = AT + 1;
    let page = source.page(&http, targets, AT - 2 * HOUR, now, now).await;
    page.unwrap().samples
}

/// 2026-12-27 07:00 UTC.
const AT: i64 = 1_798_354_800_000;

fn target(native_id: &str) -> Target {
    Target {
        id: 1,
        market_id: market_id(native_id),
        native_id: native_id.into(),
        unit: Unit::Coins,
        contract_size: Some(0.001),
        volume: 0.0,
    }
}

fn amounts(samples: &[Sample]) -> Vec<(i64, Option<f64>)> {
    let since = |sample: &Sample| (sample.time - AT) / MINUTE;
    samples
        .iter()
        .map(|sample| {
            let rounded = sample.open_interest.map(|oi| (oi * 1e6).round() / 1e6);
            (since(sample), rounded)
        })
        .collect()
}

#[tokio::test]
async fn exchanges_that_count_both_sides_are_halved() {
    let mock = Mock::start(|call, _| {
        let body = match call.path.as_str() {
            "/info/BTC-USD/open-interests" => {
                assert_eq!(call.query["interval"], "PT1H");
                json!({"status": "OK", "data": [
                    {"i": "13549235.38", "I": "273.5", "t": AT - HOUR}
                ]})
            }
            "/v1" => {
                let asked = &call.body["market_snapshots"];
                assert_eq!(asked["product_ids"], json!([2, 4]));
                assert_eq!(asked["interval"]["max_time"], json!(AT / 1_000));
                assert_eq!(asked["interval"]["count"], json!(25));
                let whole = |number: u64| format!("{number}000000000000000000");
                json!({"snapshots": [
                    {"timestamp": AT / 1_000 - 1,
                     "open_interests": {"2": whole(12_000_000), "4": whole(900)},
                     "oracle_prices": {"2": whole(50_000), "4": whole(3)}},
                    // Between two marks: the later one's.
                    {"timestamp": AT / 1_000 - 304,
                     "open_interests": {"2": whole(5_000_000)},
                     "oracle_prices": {"2": whole(50_000)}},
                ]})
            }
            path => panic!("{path}"),
        };
        Some(Json(body).into_response())
    })
    .await;
    let extended = page(&mock, Kind::Extended, &[target("BTC-USD")]).await;
    assert_eq!(amounts(&extended[0]), [(0, Some(136.75))]);
    assert_eq!(extended[0][0].mark, None);

    let nado = page(&mock, Kind::Nado, &[target("2"), target("4")]).await;
    assert_eq!(amounts(&nado[0]), [(-5, Some(50.0)), (0, Some(120.0))]);
    assert_eq!(amounts(&nado[1]), [(0, Some(150.0))]);
    assert!((nado[0][0].index.unwrap() - 50_000.0).abs() < 1e-6);
}

#[tokio::test]
async fn a_row_of_extended_is_the_value_at_the_end_of_its_hour() {
    let mock = Mock::start(|_, _| {
        let row = |t: i64, both: &str| json!({"I": both, "t": t});
        // Also when it is not asked for, the running hour's row counts nothing.
        let rows = [row(AT - 2 * HOUR, "4"), row(AT - HOUR, "6"), row(AT, "8")];
        Some(Json(json!({"status": "OK", "data": rows})).into_response())
    })
    .await;
    let source = mock.source(Kind::Extended);
    let http = Http::new(&source, Arc::default()).unwrap();
    // 07:20, from 05:30.
    let (floor, now) = (AT - 90 * MINUTE, AT + 20 * MINUTE);
    let targets = [target("BTC-USD")];
    let page = source
        .page(&http, &targets, floor, now + 1, now)
        .await
        .unwrap();
    assert_eq!(
        amounts(&page.samples[0]),
        [(-60, Some(2.0)), (0, Some(3.0))]
    );
    let call = &mock.calls()[0];
    assert_eq!(call.number("startTime"), floor - HOUR);
    assert_eq!(call.number("endTime"), now - HOUR);
}

#[tokio::test]
async fn bybits_hourly_rows_are_the_values_at_their_time() {
    let mock = Mock::start(|call, _| {
        assert_eq!(call.query["intervalTime"], "1h");
        let list = [json!({"openInterest": "10", "singleOpenInterest": "5",
            "timestamp": AT.to_string()})];
        Some(Json(json!({"retCode": 0, "result": {"list": list}})).into_response())
    })
    .await;
    let source = mock.source(Kind::Bybit);
    let http = Http::new(&source, Arc::default()).unwrap();
    let targets = [target("BTCUSDT")];
    let now = AT + 31 * DAY;
    let page = source
        .page(&http, &targets, AT - DAY, AT + 1, now)
        .await
        .unwrap();
    assert_eq!(amounts(&page.samples[0]), [(0, Some(5.0))]);
}

#[tokio::test]
async fn bybit_is_halved_only_where_a_neighbour_shows_both_sides() {
    let row = |time: i64, both: &str, single: Option<&str>| {
        let mut row = json!({"openInterest": both, "timestamp": time.to_string()});
        if let Some(single) = single {
            row["singleOpenInterest"] = json!(single);
        }
        row
    };
    let mock = Mock::start(move |call, _| {
        // The last hour, asked for when a page has no figure to compare.
        let is_check = call.number("startTime") != AT - 2 * HOUR;
        let list = match (call.query["symbol"].as_str(), is_check) {
            ("MIXED", false) => vec![row(AT, "10.0", Some("5")), row(AT - STEP, "8.0", None)],
            ("BOTH", true) => vec![row(AT, "10.0", Some("5"))],
            ("SINGLE", true) => vec![row(AT, "5.0", Some("5"))],
            (_, true) => vec![row(AT, "5.0", None)],
            _ => vec![row(AT, "8.0", None)],
        };
        let body = json!({"retCode": 0, "retMsg": "OK", "result": {"list": list}});
        Some(Json(body).into_response())
    })
    .await;
    let mut read = Vec::new();
    for name in ["MIXED", "BOTH", "SINGLE", "UNKNOWN"] {
        read.push(amounts(&page(&mock, Kind::Bybit, &[target(name)]).await[0]));
    }
    assert_eq!(read[0], [(0, Some(5.0)), (-5, Some(4.0))]);
    assert_eq!(read[1], [(0, Some(4.0))]);
    assert_eq!(read[2], [(0, Some(8.0))]);
    assert_eq!(read[3], [(0, None)]);
}

#[tokio::test]
async fn contracts_become_coins_and_snapshots_marks() {
    let mock = Mock::start(|call, _| {
        let body = match call.path.as_str() {
            "/api/ua/v1/market/open-interest" => json!({"code": "200000", "data": [
                {"openInterest": "13692000", "ts": AT}
            ]}),
            "/v1/market/SOL/stats" => {
                assert_eq!(call.query["start_time"], "2026-12-27T05:00:00Z");
                assert_eq!(call.query["end_time"], "2026-12-27T07:00:00Z");
                json!({"stats": [{"open_interest": 560.5, "mark_price": 60.09,
                    "spot_price": 60.1, "timestamp": "2026-12-27T07:00:00Z"}]})
            }
            path => {
                assert_eq!(path, "/v2/status/deriv/tBTCF0:USTF0/hist");
                // A full page: what is before its oldest row is the next one's.
                let row = |at: i64, oi: i64| {
                    let mut row = vec![Value::Null; 23];
                    (row[0], row[14], row[17]) = (json!(at), json!(49_639.5), json!(oi));
                    row
                };
                let rows: Vec<_> = (0..5_000).map(|n| row(AT - n * 1_000, n)).collect();
                json!(rows)
            }
        };
        Some(Json(body).into_response())
    })
    .await;
    let kucoin = page(&mock, Kind::Kucoin, &[target("XBTUSDTM")]).await;
    assert_eq!(amounts(&kucoin[0]), [(0, Some(13_692.0))]);
    let phoenix = page(&mock, Kind::Phoenix, &[target("SOL")]).await;
    assert_eq!(amounts(&phoenix[0]), [(0, Some(560.5))]);
    assert_eq!(
        (phoenix[0][0].mark, phoenix[0][0].index),
        (Some(60.09), Some(60.1))
    );

    let source = mock.source(Kind::Bitfinex);
    let http = Http::new(&source, Arc::default()).unwrap();
    let targets = [target("tBTCF0:USTF0")];
    let page = source
        .page(&http, &targets, AT - DAY, AT + 1, AT + 1)
        .await
        .unwrap();
    assert_eq!(page.reached, AT - 4_999_000);
    let marks = amounts(&page.samples[0]);
    assert_eq!(marks.len(), 17);
    assert_eq!(marks[16], (0, Some(0.0)));
    assert_eq!(marks[15], (-5, Some(300.0)));
    assert_eq!(page.samples[0][0].mark, Some(49_639.5));
}
