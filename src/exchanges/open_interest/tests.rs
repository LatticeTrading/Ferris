use std::sync::atomic::{AtomicUsize, Ordering};

use axum::{
    extract::{Query, State as Shared},
    http::StatusCode,
    response::IntoResponse,
    routing::get,
    Json, Router,
};
use serde_json::json;

use super::*;

fn sweep(url: &str, largest: usize) -> Sweep {
    Sweep::new(Plan {
        source: "test:openInterest",
        url: url.into(),
        largest,
        timeout: Duration::from_secs(5),
    })
    .unwrap()
}

fn market(id: &str, volume: f64) -> Market {
    Market {
        id: id.into(),
        volume,
        usd_per_contract: None,
    }
}

/// Answers every request at once and says what was asked when, until `end`.
async fn requests(sweep: &Sweep, end: Instant) -> Vec<(String, Duration)> {
    let begin = Instant::now();
    let mut asked = Vec::new();
    loop {
        let now = Instant::now();
        match sweep.inner.next(now) {
            Next::Ask(id) => {
                asked.push((id.clone(), now - begin));
                sweep
                    .inner
                    .record(&id, now, Answer::Read(Some(1.0), Some(7)));
            }
            Next::Wait(Some(at)) if at < end => tokio::time::sleep_until(at).await,
            Next::Wait(_) => return asked,
        }
    }
}

#[tokio::test(start_paused = true)]
async fn the_first_fill_goes_by_volume_and_repeats_wait_for_it() {
    let sweep = sweep("http://127.0.0.1:1", 2);
    // 300 markets take 75 s, so the two largest are due again during the fill.
    sweep.list(
        (0..300)
            .map(|n| market(&format!("M{n}"), f64::from(n)))
            .collect(),
    );
    let begin = Instant::now();
    let asked = requests(&sweep, begin + Duration::from_secs(300)).await;
    let first: Vec<_> = asked[..300].iter().map(|(id, _)| id.clone()).collect();
    let by_volume: Vec<_> = (0..300).rev().map(|n| format!("M{n}")).collect();
    assert_eq!(first, by_volume);
    for (n, (_, at)) in asked.iter().enumerate() {
        assert!(*at >= PACE * n as u32, "request {n} came at {at:?}");
    }
    // Every minute for the two, nothing else before the round is over.
    assert_eq!(asked[300].0, "M299");
    assert_eq!(asked[301].0, "M298");
    let largest = asked.iter().filter(|(id, _)| id == "M299").count();
    assert_eq!(largest, 5, "{:?}", &asked[300..]);
    assert_eq!(asked.iter().filter(|(id, _)| id == "M0").count(), 1);
    let next = requests(&sweep, begin + Duration::from_secs(400)).await;
    assert_eq!(next.iter().filter(|(id, _)| id == "M0").count(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_refusal_stops_everything_for_as_long_as_it_says() {
    let sweep = sweep("http://127.0.0.1:1", 0);
    sweep.list(vec![market("BIG", 2.0), market("SMALL", 1.0)]);
    let begin = Instant::now();
    assert!(matches!(sweep.inner.next(begin), Next::Ask(id) if id == "BIG"));
    tokio::time::advance(PACE).await;
    assert!(matches!(sweep.inner.next(Instant::now()), Next::Ask(id) if id == "SMALL"));
    let wait = Duration::from_secs(90);
    sweep.inner.record(
        "BIG",
        begin,
        Answer::Refused {
            is_ban: false,
            retry_after: Some(wait),
        },
    );
    let until = Instant::now() + wait;
    // An answer that was still under way neither shortens nor hides the pause.
    sweep
        .inner
        .record("SMALL", begin, Answer::Read(Some(1.0), None));
    assert!(sweep.failure().unwrap().contains("90 s"));
    assert!(matches!(sweep.inner.next(Instant::now()), Next::Wait(Some(at)) if at == until));
    tokio::time::advance(wait).await;
    // The refused market kept its turn.
    assert!(matches!(sweep.inner.next(Instant::now()), Next::Ask(id) if id == "BIG"));
    sweep
        .inner
        .record("BIG", begin, Answer::Read(Some(1.0), None));
    assert_eq!(sweep.failure(), None);
}

#[tokio::test(start_paused = true)]
async fn each_reading_has_its_own_time_and_a_failure_keeps_the_last() {
    let sweep = sweep("http://127.0.0.1:1", 0);
    let inverse = |volume| Market {
        usd_per_contract: Some(100.0),
        ..market("INVERSE", volume)
    };
    sweep.list(vec![market("LINEAR", 2.0), inverse(1.0)]);
    assert_eq!(sweep.reading("LINEAR"), None);
    let begin = Instant::now();
    sweep
        .inner
        .record("LINEAR", begin, Answer::Read(Some(12.5), Some(7)));
    tokio::time::advance(Duration::from_secs(10)).await;
    sweep
        .inner
        .record("INVERSE", begin, Answer::Read(Some(3.0), None));
    let linear = sweep.reading("LINEAR").unwrap();
    assert_eq!(linear.received_at, begin);
    assert_eq!(linear.exchange_timestamp, Some(7));
    assert_eq!(
        linear.value.as_ref().unwrap().open_interest_amount,
        Some(12.5)
    );
    let reading = sweep.reading("INVERSE").unwrap();
    assert_eq!(reading.received_at, begin + Duration::from_secs(10));
    let value = reading.value.unwrap();
    assert_eq!(value.open_interest_amount, None);
    assert_eq!(value.open_interest_value, Some(300.0));

    let failed = Instant::now();
    sweep
        .inner
        .record("LINEAR", failed, Answer::Failed("HTTP 502".into()));
    assert_eq!(sweep.reading("LINEAR"), Some(linear));
    assert_eq!(sweep.failure().as_deref(), Some("LINEAR: HTTP 502"));
    assert!(matches!(
        sweep.inner.next(failed),
        Next::Wait(Some(at)) if at == failed + RETRY
    ));

    // A delisted market goes, the others keep what they have.
    sweep.list(vec![inverse(5.0)]);
    assert_eq!(sweep.reading("LINEAR"), None);
    assert!(sweep.reading("INVERSE").is_some());
}

#[tokio::test]
async fn it_runs_only_while_held_and_does_not_ask_twice() {
    let requests = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route(
            "/openInterest",
            get(
                |Shared(requests): Shared<Arc<AtomicUsize>>,
                 Query(query): Query<HashMap<String, String>>| async move {
                    requests.fetch_add(1, Ordering::SeqCst);
                    match query["symbol"].as_str() {
                        "币安人生USDT" => {
                            Json(json!({"openInterest":"12.5","time":7})).into_response()
                        }
                        "ZERO" => Json(json!({"openInterest":"0"})).into_response(),
                        "UNREADABLE" => Json(json!({"openInterest":"NaN"})).into_response(),
                        _ => (StatusCode::IM_A_TEAPOT, [("retry-after", "30")]).into_response(),
                    }
                },
            ),
        )
        .with_state(requests.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/openInterest", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let sweep = sweep(&url, 0);
    let markets = || {
        vec![
            market("币安人生USDT", 4.0),
            market("ZERO", 3.0),
            market("UNREADABLE", 2.0),
            market("REFUSED", 1.0),
        ]
    };
    sweep.list(markets());
    tokio::time::sleep(PACE * 2).await;
    assert_eq!(requests.load(Ordering::SeqCst), 0, "nobody holds it");

    let ban = Arc::new(Ban::default());
    sweep.report_bans(ban.clone());
    let hold = sweep.hold();
    let second = sweep.hold();
    drop(hold);
    tokio::time::timeout(Duration::from_secs(10), async {
        while sweep.failure().is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the refusal was not seen");
    let left = ban.until().unwrap() - Instant::now();
    assert!(left > Duration::from_secs(20) && left <= Duration::from_secs(30));
    assert_eq!(requests.load(Ordering::SeqCst), 4);
    let amount = |id| {
        sweep
            .reading(id)
            .unwrap()
            .value
            .map(|value| value.open_interest_amount)
    };
    assert_eq!(amount("币安人生USDT"), Some(Some(12.5)));
    assert_eq!(amount("ZERO"), Some(Some(0.0)));
    assert_eq!(amount("UNREADABLE"), None);
    assert_eq!(sweep.reading("REFUSED"), None);
    drop(second);
    assert!(sweep.inner.state.lock().worker.is_none());

    // Somebody else takes it up: the pause holds, and nothing is due.
    let _hold = sweep.hold();
    sweep.list(markets());
    tokio::time::sleep(PACE * 3).await;
    assert_eq!(requests.load(Ordering::SeqCst), 4);
    server.abort();
}
