use super::*;
use crate::hyperliquid::budget::Limits;
use axum::{
    extract::{
        ws::{Message as Frame, WebSocketUpgrade},
        State,
    },
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use tokio::{sync::broadcast, time::timeout};

/// Taken from Hyperliquid on 2026-12-27: some markets of five exchanges, which
/// the names list in another order than the message.
fn recorded() -> (Value, Value) {
    let mut recorded: Value = serde_json::from_str(include_str!("recorded.json")).unwrap();
    (recorded["message"].take(), recorded["names"].take())
}

#[derive(Clone)]
struct Peer {
    names: Arc<Mutex<Value>>,
    /// Requests for them.
    asked: Arc<AtomicUsize>,
    messages: broadcast::Sender<String>,
    sockets: Arc<AtomicUsize>,
}

async fn peer(names: Value) -> (Peer, String) {
    let peer = Peer {
        names: Arc::new(Mutex::new(names)),
        asked: Arc::default(),
        messages: broadcast::channel(16).0,
        sockets: Arc::default(),
    };
    let app = Router::new()
        .route("/info", post(info))
        .route("/ws", get(socket))
        .with_state(peer.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (peer, base)
}

async fn info(State(peer): State<Peer>, Json(request): Json<Value>) -> Json<Value> {
    assert_eq!(request, json!({"type": NAMES}));
    peer.asked.fetch_add(1, Ordering::SeqCst);
    Json(peer.names.lock().clone())
}

async fn socket(upgrade: WebSocketUpgrade, State(peer): State<Peer>) -> impl IntoResponse {
    upgrade.on_upgrade(|mut socket| async move {
        let request = socket.recv().await.unwrap().unwrap().into_text().unwrap();
        let expected = json!({"method": "subscribe", "subscription": {"type": CHANNEL}});
        assert_eq!(serde_json::from_str::<Value>(&request).unwrap(), expected);
        let mut messages = peer.messages.subscribe();
        peer.sockets.fetch_add(1, Ordering::SeqCst);
        let answer = json!({"channel": "subscriptionResponse", "data": expected});
        let _ = socket.send(Frame::Text(answer.to_string())).await;
        loop {
            tokio::select! {
                message = messages.recv() => {
                    if socket.send(Frame::Text(message.unwrap())).await.is_err() {
                        break;
                    }
                }
                frame = socket.recv() => {
                    if !matches!(frame, Some(Ok(_))) {
                        break;
                    }
                }
            }
        }
        peer.sockets.fetch_sub(1, Ordering::SeqCst);
    })
}

async fn until(what: &str, done: impl Fn() -> bool) {
    let wait = async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    timeout(Duration::from_secs(5), wait).await.expect(what);
}

async fn next(updates: &mut watch::Receiver<Option<Arc<Snapshot>>>) -> Arc<Snapshot> {
    let changed = timeout(Duration::from_secs(5), updates.changed()).await;
    changed.expect("values in time").unwrap();
    updates.borrow_and_update().clone().unwrap()
}

fn budget_of(weight: u32) -> Budget {
    Budget::new(Limits {
        weight,
        connections: 3,
    })
}

#[tokio::test]
async fn a_recorded_message_gives_every_market_its_own_values() {
    let (message, names) = recorded();
    let first = |rows: &Value| rows[1]["universe"][0]["name"].as_str().unwrap().to_string();
    assert_eq!(message["data"]["ctxs"][1][0], "cash");
    assert_eq!(first(&names), "xyz:XYZ100", "the orders have to differ");

    let (peer, base) = peer(names).await;
    let budget = budget_of(29);
    let contexts = Contexts::new(&base, budget.clone()).unwrap();
    assert!(contexts.latest().is_none());
    let mut updates = contexts.updates();
    let lease = contexts.hold().unwrap();
    until("a socket", || peer.sockets.load(Ordering::SeqCst) == 1).await;
    peer.messages.send(message.to_string()).unwrap();
    let values = next(&mut updates).await;

    // Marks as the message has them at each exchange's own position.
    let expected = [
        ("BTC", 49250.0),
        ("ETH", 1577.4),
        ("SOL", 59.962),
        ("xyz:XYZ100", 27888.0),
        ("xyz:TSLA", 391.74),
        ("xyz:NVDA", 141.14),
        ("flx:TSLA", 395.5),
        ("flx:NVDA", 208.99),
        ("cash:USA500", 7457.8),
        ("io:OAI", 1585.6),
        ("io:ANTH", 2768.6),
    ];
    assert_eq!(values.len(), expected.len());
    for (coin, mark) in expected {
        let context = values.get(coin).unwrap_or_else(|| panic!("no {coin}"));
        assert_eq!(context.mark_price(), Some(mark), "{coin}");
    }

    let btc = values.get("BTC").unwrap();
    assert_eq!(btc.open_interest(), Some(51278.99446 / 2.0), "one side");
    assert_eq!(btc.raw()["openInterest"], 25639.49723);
    assert_eq!(btc.funding(), Some(0.0000125));
    assert_eq!(btc.oracle_price(), Some(49269.8));
    assert_eq!(btc.mid_price(), Some(49244.5));
    assert_eq!(btc.open_price_24h(), Some(48910.0));
    assert_eq!(btc.quote_volume_24h(), Some(1368044975.597338438));
    let delisted = values.get("cash:USA500").unwrap();
    assert_eq!(delisted.mid_price(), None, "missing is not zero");
    assert_eq!(delisted.open_interest(), Some(0.0));

    assert_eq!(peer.asked.load(Ordering::SeqCst), 1);
    assert_eq!(budget.last_minute_of(NAMES), 20, "the values cost nothing");
    drop(lease);
    until("the socket to close", || {
        peer.sockets.load(Ordering::SeqCst) == 0
    })
    .await;
    assert!(contexts.latest().is_some());
    contexts.shutdown().await;
}

#[tokio::test]
async fn a_new_listing_makes_the_names_be_read_again() {
    let (mut message, mut names) = recorded();
    let (peer, base) = peer(names.clone()).await;
    let contexts = Contexts::new(&base, budget_of(1_000)).unwrap();
    let mut updates = contexts.updates();
    let _lease = contexts.hold().unwrap();
    until("a socket", || peer.sockets.load(Ordering::SeqCst) == 1).await;
    peer.messages.send(message.to_string()).unwrap();
    assert_eq!(next(&mut updates).await.len(), 11);

    let listed = json!({"markPx": "7", "openInterest": "4", "funding": null});
    let exchanges = message["data"]["ctxs"].as_array_mut().unwrap();
    let xyz = exchanges.iter_mut().find(|row| row[0] == "xyz").unwrap();
    xyz[1].as_array_mut().unwrap().push(listed);
    // The names do not have it yet: nothing of `xyz` may be guessed.
    peer.messages.send(message.to_string()).unwrap();
    let partial = next(&mut updates).await;
    assert_eq!(partial.len(), 8);
    assert!(partial.get("xyz:TSLA").is_none());
    until("the names", || peer.asked.load(Ordering::SeqCst) == 2).await;

    // Asked again only after a pause, not with every message.
    peer.messages.send(message.to_string()).unwrap();
    while next(&mut updates).await.received_at == partial.received_at {}
    assert_eq!(peer.asked.load(Ordering::SeqCst), 2);
    let xyz = names.as_array_mut().unwrap();
    let xyz = xyz
        .iter_mut()
        .find(|meta| meta["universe"][0]["name"] == "xyz:XYZ100");
    let xyz = xyz.unwrap()["universe"].as_array_mut().unwrap();
    xyz.push(json!({"name": "xyz:NEW"}));
    *peer.names.lock() = names;
    contexts.store.names.lock().retry_at = None;
    peer.messages.send(message.to_string()).unwrap();
    let complete = loop {
        let values = next(&mut updates).await;
        if values.len() == 12 {
            break values;
        }
    };
    let new = complete.get("xyz:NEW").unwrap();
    assert_eq!(new.mark_price(), Some(7.0));
    assert_eq!(new.open_interest(), Some(2.0));
    assert_eq!(new.funding(), None);
    assert_eq!(complete.get("xyz:TSLA").unwrap().mark_price(), Some(391.74));
    assert_eq!(peer.asked.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn only_background_work_waits_for_weight_to_read_the_names() {
    let (message, names) = recorded();
    let (peer, base) = peer(names).await;
    let budget = budget_of(30);
    drop(budget.viewer("l2Book", 11));
    let contexts = Contexts::new(&base, budget).unwrap();
    let background = contexts.hold().unwrap();
    until("a socket", || peer.sockets.load(Ordering::SeqCst) == 1).await;
    peer.messages.send(message.to_string()).unwrap();
    until("the message", || {
        contexts.store.names.lock().waiting.is_some()
    })
    .await;
    assert_eq!(peer.asked.load(Ordering::SeqCst), 0);
    assert!(
        contexts.latest().is_none(),
        "positions without names are nothing"
    );

    let mut updates = contexts.updates();
    let _viewer = contexts.watch().unwrap();
    assert_eq!(
        next(&mut updates).await.len(),
        11,
        "from the message that waited"
    );
    assert_eq!(peer.asked.load(Ordering::SeqCst), 1);
    assert_eq!(peer.sockets.load(Ordering::SeqCst), 1);
    drop(background);
}

#[tokio::test(start_paused = true)]
async fn a_connection_without_values_is_replaced() {
    let contexts = Contexts::new("http://127.0.0.1:1", budget_of(1)).unwrap();
    let mut reading = Reading {
        store: Arc::clone(&contexts.store),
        last_values: None,
    };
    let request = reading.reconcile(Vec::new()).unwrap().unwrap();
    assert!(request.contains(CHANNEL));
    tokio::time::advance(SILENCE - Duration::from_secs(1)).await;
    assert_eq!(reading.reconcile(Vec::new()), Ok(None));
    reading.message(r#"{"channel":"pong"}"#).unwrap();
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(reading.reconcile(Vec::new()).is_err());
    assert!(reading
        .message(r#"{"channel":"error","data":"no such subscription"}"#)
        .is_err());
}

#[test]
fn names_that_cannot_be_joined_by_prefix_are_refused() {
    let parse = |metas: Value| by_exchange(serde_json::from_value(metas).unwrap());
    let mixed = json!([{"universe": [{"name": "xyz:A"}, {"name": "B"}]}]);
    assert!(parse(mixed).is_err());
    let twice = json!([{"universe": [{"name": "A"}]}, {"universe": [{"name": "B"}]}]);
    assert!(parse(twice).is_err());
    let empty = json!([{"universe": []}, {"universe": [{"name": "A"}]}]);
    assert_eq!(parse(empty).unwrap().len(), 1);
}
