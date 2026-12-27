//! The event sources over loopback copies of what they answered on
//! 27 December 2026, shortened (`tests/fixtures/events/`).

use std::sync::{Arc, Mutex};

use axum::{
    extract::State,
    http::{header, StatusCode, Uri},
    response::{IntoResponse, Response},
    Json, Router,
};
use ferris_market_data_backend::events::{
    record::Record,
    sources::{forkcast::Forkcast, snapshot::Snapshot, Reader, SourceError},
};
use serde_json::{json, Value};

const FORKCAST: &str = include_str!("fixtures/events/forkcast_upgrades.json");
const SNAPSHOT: &str = include_str!("fixtures/events/snapshot_proposals.json");
/// 2027-01-26T00:00:00Z.
const GLAMSTERDAM: u64 = 1_800_921_600_000;

/// Answers every request alike and keeps what was asked.
struct Upstream {
    answer: Mutex<(StatusCode, Value)>,
    asked: Mutex<Vec<(String, Value)>>,
    base: String,
}

impl Upstream {
    async fn start(answer: Value) -> Arc<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = Arc::new(Self {
            answer: Mutex::new((StatusCode::OK, answer)),
            asked: Mutex::default(),
            base: format!("http://{}", listener.local_addr().unwrap()),
        });
        let mock = Router::new()
            .fallback(Self::respond)
            .with_state(upstream.clone());
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
        upstream
    }

    async fn respond(State(upstream): State<Arc<Self>>, uri: Uri, body: String) -> Response {
        let body = serde_json::from_str(&body).unwrap_or(Value::Null);
        let asked = (uri.path().to_string(), body);
        upstream.asked.lock().unwrap().push(asked);
        let (status, answer) = upstream.answer.lock().unwrap().clone();
        (status, [(header::RETRY_AFTER, "7")], Json(answer)).into_response()
    }

    fn answer(&self, status: StatusCode, answer: Value) {
        *self.answer.lock().unwrap() = (status, answer);
    }
}

fn recorded(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

fn by_id(records: &[Record], id: &str) -> Value {
    let record = records.iter().find(|record| record.id == id);
    serde_json::to_value(record.unwrap_or_else(|| panic!("no {id}"))).unwrap()
}

#[tokio::test]
async fn upgrades_are_dates_and_only_shipped_ones_are_certain() {
    let upstream = Upstream::start(recorded(FORKCAST)).await;
    let records = Forkcast::new(&upstream.base).unwrap().read().await.unwrap();
    assert_eq!(upstream.asked.lock().unwrap()[0].0, "/api/upgrades.json");
    assert_eq!(records.len(), 4);
    assert_eq!(
        by_id(&records, "forkcast:glamsterdam"),
        json!({
            "id": "forkcast:glamsterdam", "source": "forkcast", "kind": "upgrade", "topic": null, "exchange": null,
            "importance": "high", "title": "Glamsterdam Upgrade",
            "detail": "The date is Forkcast's estimate, not an announced one. \
                ePBS (EIP-7732) and Block-Level Access Lists (EIP-7928)",
            "at": GLAMSTERDAM, "until": null, "precision": "day", "tentative": true,
            "publishedAt": null, "assets": ["ETH"],
            "url": "https://forkcast.org/upgrade/glamsterdam",
        })
    );
    // Shipped: the label is all there is.
    let fusaka = by_id(&records, "forkcast:fusaka");
    assert_eq!(fusaka["at"], 1_764_720_000_000_u64);
    assert_eq!(
        (&fusaka["tentative"], &fusaka["importance"]),
        (&json!(false), &json!("high"))
    );
    assert!(!fusaka["detail"].as_str().unwrap().contains("estimate"));
    let shapella = by_id(&records, "forkcast:shapella");
    assert_eq!(shapella["url"], "https://forkcast.org");
    let hegota = by_id(&records, "forkcast:hegota");
    assert_eq!(hegota["importance"], "low");
    assert!(hegota["detail"]
        .as_str()
        .unwrap()
        .starts_with("Planned for 2027."));
}

#[tokio::test]
async fn an_upgrade_without_a_day_is_left_out() {
    let mut reply = recorded(FORKCAST);
    let upgrades = reply["upgrades"].as_array_mut().unwrap();
    upgrades[0]["activationDateLabel"] = json!("Spring 2023");
    upgrades[3]["projectedActivation"] = Value::Null;
    upgrades.push(json!({ "id": 7 }));
    let upstream = Upstream::start(reply).await;
    let source = Forkcast::new(&upstream.base).unwrap();
    let ids: Vec<_> = source.read().await.unwrap();
    let ids: Vec<_> = ids.iter().map(|record| record.id.as_str()).collect();
    assert_eq!(ids, ["forkcast:fusaka", "forkcast:glamsterdam"]);

    upstream.answer(StatusCode::OK, json!({ "upgrades": [] }));
    assert!(matches!(source.read().await, Err(SourceError::Data(_))));
}

#[tokio::test]
async fn a_vote_runs_from_its_start_to_its_end_and_names_its_coin() {
    let mut reply = recorded(SNAPSHOT);
    let proposals = reply["data"]["proposals"].as_array_mut().unwrap();
    let mut stranger = proposals[0].clone();
    stranger["space"]["id"] = json!("aave.eth");
    proposals.push(stranger);
    proposals.push(json!({ "id": "0x1", "title": null }));
    let upstream = Upstream::start(reply).await;
    let source = Snapshot::new(&upstream.base).unwrap();
    let records = source.read().await.unwrap();
    assert_eq!(records.len(), 3);
    let id = "0xe894b5f35717a8486f0368d232af711b1dbe266de192e3b246794182217fd3e5";
    assert_eq!(
        by_id(&records, &format!("snapshot:{id}")),
        json!({
            "id": format!("snapshot:{id}"), "source": "snapshot", "kind": "vote", "topic": null, "exchange": null,
            "importance": "low",
            "title": "Do you support Starknet L1's approach to consensus and finality?",
            "detail": null,
            "at": 1_797_953_722_000_u64, "until": 1_798_558_522_000_u64,
            "precision": "minute", "tentative": false,
            "publishedAt": 1_797_946_522_000_u64, "assets": ["STRK"],
            "url": format!("https://snapshot.box/#/s:starknet.eth/proposal/{id}"),
        })
    );
    let asked = upstream.asked.lock().unwrap();
    let (path, body) = &asked[0];
    assert_eq!((asked.len(), path.as_str()), (1, "/graphql"));
    let spaces = body["variables"]["spaces"].as_array().unwrap();
    assert!(spaces.contains(&json!("aavedao.eth")));
}

#[tokio::test]
async fn a_failed_read_is_an_error_and_not_an_empty_list() {
    let upstream = Upstream::start(Value::Null).await;
    let source = Snapshot::new(&upstream.base).unwrap();
    // How Snapshot refuses a query.
    let refusal = json!({ "errors": [{ "message": "Unknown argument" }], "data": null });
    upstream.answer(StatusCode::OK, refusal);
    assert!(matches!(source.read().await, Err(SourceError::Data(_))));
    upstream.answer(StatusCode::INTERNAL_SERVER_ERROR, Value::Null);
    assert!(matches!(source.read().await, Err(SourceError::Request(_))));
    upstream.answer(StatusCode::TOO_MANY_REQUESTS, Value::Null);
    let Err(SourceError::RateLimited { retry_after }) = source.read().await else {
        panic!("not rate limited");
    };
    assert_eq!(retry_after.unwrap().as_secs(), 7);
}

#[tokio::test]
#[ignore = "calls forkcast.org and hub.snapshot.org"]
async fn live_upgrades_and_votes() {
    let upgrades = Forkcast::from_env().unwrap().read().await.unwrap();
    println!("{:#?}", by_id(&upgrades, "forkcast:glamsterdam"));
    let votes = Snapshot::from_env().unwrap().read().await.unwrap();
    let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as u64;
    let open = votes.iter().filter(|vote| vote.until.unwrap() > now);
    println!(
        "{} votes, open: {:#?}",
        votes.len(),
        open.collect::<Vec<_>>()
    );
    assert!(votes.len() > 50 && upgrades.len() >= 7);
}
