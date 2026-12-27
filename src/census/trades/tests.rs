use axum::{
    extract::{
        ws::{Message as Frame, WebSocketUpgrade},
        State,
    },
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use tokio::time::timeout;

use super::*;
use crate::hyperliquid::budget::Limits;

pub(in crate::census) const BUYER: &str = "0x0400ad96331e0a3d41e75a1d7950b93e466d1173";
pub(in crate::census) const SELLER: &str = "0x87f9cd15f5050a9283b8896300f7c8cf69ece2cf";
const TWAP: &str = "0x0000000000000000000000000000000000000000000000000000000000000000";

/// A Hyperliquid of its own: REST and both sockets.
#[derive(Clone)]
pub(in crate::census) struct Peer {
    /// The answer to `allPerpMetas`.
    names: Value,
    /// Sent to every connection that asks for the perpetuals' values.
    values: watch::Sender<Value>,
    trades: broadcast::Sender<Value>,
    subscribed: Arc<Mutex<Vec<String>>>,
    /// Positions by wallet; others hold nothing.
    pub holdings: Arc<Mutex<HashMap<String, Value>>>,
    pub asked: Arc<Mutex<Vec<String>>>,
    /// The answers to other types of request.
    pub answers: Arc<Mutex<HashMap<String, Value>>>,
}

/// The values of one exchange: mark and open interest of both sides.
fn values_of(exchange: &str, markets: &[(&str, f64, f64)]) -> Value {
    let values = markets.iter().map(|(_, mark, both_sides)| {
        let mid = (*both_sides > 0.0).then(|| mark.to_string());
        json!({"markPx": mark.to_string(), "openInterest": both_sides.to_string(), "midPx": mid})
    });
    json!([exchange, values.collect::<Vec<_>>()])
}

fn names_of(markets: &[(&str, f64, f64)]) -> Value {
    let names = markets.iter().map(|(coin, ..)| json!({"name": coin}));
    json!({"universe": names.collect::<Vec<_>>()})
}

impl Peer {
    pub async fn start(exchanges: &[(&str, &[(&str, f64, f64)])]) -> (Self, String) {
        let ctxs = (exchanges.iter()).map(|(name, markets)| values_of(name, markets));
        let values = json!({
            "channel": "allDexsAssetCtxs", "data": {"ctxs": ctxs.collect::<Vec<_>>()}
        });
        let names = exchanges.iter().map(|(_, markets)| names_of(markets));
        let peer = Self {
            names: names.collect(),
            values: watch::channel(values).0,
            trades: broadcast::channel(16).0,
            subscribed: Arc::default(),
            holdings: Arc::default(),
            asked: Arc::default(),
            answers: Arc::default(),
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

    pub fn subscribed(&self) -> Vec<String> {
        let mut coins = self.subscribed.lock().clone();
        coins.sort();
        coins
    }

    pub fn trade(&self, prints: Value) {
        let message = json!({"channel": "trades", "data": prints});
        self.trades.send(message).unwrap();
    }

    /// Ends every connection that follows trades.
    fn hang_up(&self) {
        self.subscribed.lock().clear();
        self.trades.send(Value::Null).unwrap();
    }
}

async fn info(State(peer): State<Peer>, Json(request): Json<Value>) -> Json<Value> {
    Json(match request["type"].as_str().unwrap() {
        "allPerpMetas" => peer.names.clone(),
        "clearinghouseState" => {
            let user = request["user"].as_str().unwrap().to_string();
            let holdings = peer.holdings.lock().get(&user).cloned();
            peer.asked.lock().push(user);
            json!({"assetPositions": holdings.unwrap_or(json!([]))})
        }
        other => {
            let answer = peer.answers.lock().get(other).cloned();
            answer.unwrap_or_else(|| panic!("asked for {other}"))
        }
    })
}

async fn socket(upgrade: WebSocketUpgrade, State(peer): State<Peer>) -> impl IntoResponse {
    upgrade.on_upgrade(|mut socket| async move {
        let mut trades = peer.trades.subscribe();
        loop {
            tokio::select! {
                message = trades.recv() => {
                    let message = message.unwrap();
                    let is_over = message.is_null();
                    if is_over || socket.send(Frame::Text(message.to_string())).await.is_err() {
                        return;
                    }
                }
                frame = socket.recv() => {
                    let Some(Ok(frame)) = frame else { return };
                    let Frame::Text(text) = frame else { continue };
                    let request: Value = serde_json::from_str(&text).unwrap();
                    let wanted = &request["subscription"];
                    match wanted["type"].as_str() {
                        Some("trades") => {
                            let coin = wanted["coin"].as_str().unwrap().to_string();
                            peer.subscribed.lock().push(coin);
                        }
                        Some("allDexsAssetCtxs") => {
                            let values = peer.values.borrow().to_string();
                            socket.send(Frame::Text(values)).await.unwrap();
                        }
                        _ => {}
                    }
                }
            }
        }
    })
}

pub(in crate::census) async fn until(what: &str, done: impl Fn() -> bool) {
    let wait = async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    timeout(Duration::from_secs(20), wait).await.expect(what);
}

pub(in crate::census) fn budget() -> Budget {
    Budget::new(Limits {
        weight: 500,
        connections: 3,
    })
}

pub(in crate::census) fn print(coin: &str, time: i64, id: u64) -> Value {
    json!({
        "coin": coin, "side": "A", "px": "100.5", "sz": "2", "time": time,
        "hash": "0xc4890000", "tid": id, "users": [BUYER, SELLER],
    })
}

struct Bench {
    peer: Peer,
    trades: Trades,
    stop: watch::Sender<bool>,
    _contexts: contexts::Lease,
}

async fn bench() -> Bench {
    let (peer, base) = Peer::start(&[
        ("", &[("BTC", 100.0, 10.0), ("GONE", 1.0, 0.0)]),
        ("flx", &[("flx:TSLA", 400.0, 10.0)]),
        ("xyz", &[("xyz:GOLD", 4_000.0, 10.0)]),
    ])
    .await;
    let contexts = Contexts::new(&base, budget()).unwrap();
    let lease = contexts.hold().unwrap();
    let trades = Trades::new(&base, contexts, budget()).unwrap();
    let (stop, stopping) = watch::channel(false);
    let running = trades.clone();
    tokio::spawn(async move { running.run(Stop(stopping)).await });
    until("subscriptions", || peer.subscribed().len() == 2).await;
    Bench {
        peer,
        trades,
        stop,
        _contexts: lease,
    }
}

async fn ids(trades: &mut broadcast::Receiver<Arc<[Trade]>>) -> Vec<u64> {
    let batch = timeout(Duration::from_secs(5), trades.recv()).await;
    batch.unwrap().unwrap().iter().map(|it| it.id).collect()
}

#[tokio::test]
async fn trades_name_both_wallets_and_slices_are_marked() {
    let bench = bench().await;
    assert_eq!(bench.peer.subscribed(), ["BTC", "xyz:GOLD"]);
    let mut since = bench.trades.watching_since();
    since.wait_for(Option::is_some).await.unwrap();

    let mut trades = bench.trades.subscribe();
    let time = now_ms() as i64 + 1_000;
    let mut slice = print("BTC", time + 1, 2);
    slice["hash"] = TWAP.into();
    slice["side"] = "B".into();
    bench.peer.trade(json!([slice, print("BTC", time, 1)]));
    let batch = trades.recv().await.unwrap();
    let (first, second) = (&batch[0], &batch[1]);
    assert_eq!((first.id, first.is_twap), (1, false));
    assert_eq!((second.id, second.is_twap), (2, true));
    assert_eq!(first.taker().to_string(), SELLER);
    assert_eq!(second.taker().to_string(), BUYER);
    assert_eq!(
        (&*first.coin, first.notional(), first.time),
        ("BTC", 201.0, time)
    );

    bench.stop.send_replace(true);
    since.wait_for(Option::is_none).await.unwrap();
}

#[tokio::test]
async fn trades_repeated_after_an_interruption_are_dropped() {
    let bench = bench().await;
    let mut trades = bench.trades.subscribe();
    let time = now_ms() as i64 + 1_000;
    // The first message repeats what was before the connection.
    bench
        .peer
        .trade(json!([print("BTC", time, 2), print("BTC", 5, 1)]));
    assert_eq!(ids(&mut trades).await, [2]);
    bench.peer.trade(json!([print("BTC", time, 3)]));
    assert_eq!(ids(&mut trades).await, [3], "of the same moment");

    let mut since = bench.trades.watching_since();
    since.wait_for(Option::is_some).await.unwrap();
    bench.peer.hang_up();
    since.wait_for(Option::is_none).await.unwrap();
    until("subscriptions", || bench.peer.subscribed().len() == 2).await;
    let missed = print("BTC", time + 7, 4);
    bench.peer.trade(json!([
        missed,
        print("BTC", time, 3),
        print("BTC", time, 2)
    ]));
    assert_eq!(ids(&mut trades).await, [4]);
}

#[test]
fn addresses_are_read_in_any_case() {
    let address: Address = "0x87F9cd15f5050a9283b8896300f7c8cf69ece2cf"
        .parse()
        .unwrap();
    assert_eq!(address.to_string(), SELLER);
    for wrong in [
        "",
        "87f9",
        "0x87f9",
        "0x87f9cd15f5050a9283b8896300f7c8cf69ece2cg",
    ] {
        assert_eq!(wrong.parse::<Address>(), Err(NoAddress), "{wrong}");
    }
}
