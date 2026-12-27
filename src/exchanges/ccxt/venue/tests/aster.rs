//! Aster's subscription requests and what they deliver, against a local peer.
//! Frames are mainnet captures of 2026-12-26, books cut to two levels.

use std::{
    collections::HashMap,
    sync::{atomic::Ordering, Arc},
    time::{Duration, Instant},
};

use axum::{
    extract::{Query, State},
    http::StatusCode,
    routing::get,
    Json, Router,
};
use parking_lot::Mutex;
use serde_json::{json, Value};
use tokio::{net::TcpListener, sync::Semaphore, task::JoinHandle, time::timeout};

use super::{
    super::Venue,
    liquidations::{contract, next, quiet, Fixture, Peer},
};
use crate::{
    exchanges::ccxt::live::LiveHub,
    models::CcxtOrderBook,
    realtime::{RealtimeChannel, RealtimeSubscription, RealtimeUpdate},
};

const CHANNELS: [RealtimeChannel; 3] = [
    RealtimeChannel::OrderBook,
    RealtimeChannel::Trades,
    RealtimeChannel::Ohlcv,
];
const STREAMS: [&str; 3] = [
    "btcusdt@depth@100ms",
    "btcusdt@aggTrade",
    "btcusdt@kline_1m",
];

const TIME: u64 = 1_798_308_170_000;

/// Aster's REST books: each request takes a permit and gets the book of now.
#[derive(Clone)]
struct Rest {
    url: String,
    book: Arc<Mutex<Value>>,
    asked: Arc<Mutex<Vec<HashMap<String, String>>>>,
    permits: Arc<Semaphore>,
    task: Arc<JoinHandle<()>>,
}

impl Rest {
    async fn start(book: Value) -> Self {
        type Shared = (
            Arc<Mutex<Value>>,
            Arc<Mutex<Vec<HashMap<String, String>>>>,
            Arc<Semaphore>,
        );
        async fn depth(
            State((book, asked, permits)): State<Shared>,
            Query(query): Query<HashMap<String, String>>,
        ) -> (StatusCode, Json<Value>) {
            asked.lock().push(query);
            permits.acquire().await.unwrap().forget();
            let book = book.lock().clone();
            let status = if book.is_null() {
                StatusCode::BAD_GATEWAY
            } else {
                StatusCode::OK
            };
            (status, Json(book))
        }
        let shared: Shared = (
            Arc::new(Mutex::new(book)),
            Default::default(),
            Arc::new(Semaphore::new(1_000)),
        );
        let app = Router::new()
            .route("/v3/depth", get(depth))
            .with_state(shared.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            url,
            book: shared.0,
            asked: shared.1,
            permits: shared.2,
            task: Arc::new(task),
        }
    }

    fn serve(&self, fixture: &mut Fixture) {
        for api in ["fapiPublic", "sapiPublic"] {
            fixture.config.value["urls"]["api"][api] = json!(self.url);
        }
    }

    async fn until_asked(&self, times: usize) {
        timeout(Duration::from_secs(10), async {
            while self.asked.lock().len() < times {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the REST book was not asked for {times} times"));
    }
}

/// The two-level book of `frame` as REST has it after the update `id`.
fn rest_book(id: u64) -> Value {
    json!({"lastUpdateId": id, "E": TIME + id, "T": TIME + id,
        "bids": [["49444.69", "0.00951"], ["49444.68", "0.80497"]],
        "asks": [["49444.70", "1.5"], ["49444.80", "0.25"]]})
}

async fn next_book(viewer: &mut RealtimeSubscription) -> Arc<CcxtOrderBook> {
    match next(&mut viewer.receiver).await {
        RealtimeUpdate::OrderBook(book) => book,
        RealtimeUpdate::Error(error) => panic!("unexpected source error: {error}"),
        _ => panic!("a book viewer received another channel's update"),
    }
}

/// The frame `n` of `channel`; for a book, the change after the update `last`.
fn frame(channel: RealtimeChannel, last: u64, n: u64) -> Value {
    let time = TIME + n;
    match channel {
        RealtimeChannel::OrderBook => json!({"stream": STREAMS[0], "data": {
            "e": "depthUpdate", "E": time + 200, "T": time, "s": "BTCUSDT", "U": n, "u": n, "pu": last,
            "b": [["49444.69", "0.00951"], ["49444.68", "0.80497"]],
            "a": [["49444.70", "1.5"], ["49444.80", "0.25"]]}}),
        RealtimeChannel::Trades => json!({"stream": STREAMS[1], "data": {
            "e": "aggTrade", "E": time, "a": n, "s": "BTCUSDT", "p": "49422.1", "q": "0.718",
            "f": n, "l": n, "T": time, "m": false}}),
        _ => json!({"stream": STREAMS[2], "data": {"e": "kline", "E": time, "s": "BTCUSDT", "k": {
            "t": 1_798_308_120_000u64, "T": 1_798_308_179_999u64, "s": "BTCUSDT", "i": "1m", "f": 1, "L": n,
            "o": "49400.0", "c": "49422.1", "h": "49430.0", "l": "49390.5", "v": "12.5", "n": 3, "x": false,
            "q": "617776.25", "V": "1", "Q": "49422.1", "B": "0"}}}),
    }
}

/// Returns once everything sent before has been taken in: the connection is
/// read in order, so a trade that arrives has all of it behind it.
async fn taken_in(peer: &Peer, trades: &mut RealtimeSubscription, n: u64) {
    peer.send(frame(RealtimeChannel::Trades, 0, n));
    let RealtimeUpdate::Trades(rows) = next(&mut trades.receiver).await else {
        panic!("a trades viewer received another update");
    };
    assert_eq!(rows[0].id.as_deref(), Some(n.to_string().as_str()));
}

/// The frame `n` of `channel` reaches its viewer, and is the next thing it sees.
async fn delivers(
    peer: &Peer,
    rest: &Rest,
    viewer: &mut RealtimeSubscription,
    channel: RealtimeChannel,
    n: u64,
) {
    let last = rest.book.lock()["lastUpdateId"].as_u64().unwrap();
    peer.send(frame(channel, last, n));
    if channel == RealtimeChannel::OrderBook {
        *rest.book.lock() = rest_book(n);
    }
    let time = TIME + n;
    match next(&mut viewer.receiver).await {
        RealtimeUpdate::OrderBook(book) => {
            assert_eq!(channel, RealtimeChannel::OrderBook);
            let book = serde_json::to_value(&*book).unwrap();
            assert_eq!(book["timestamp"], time);
            assert_eq!(
                book["bids"],
                json!([[49444.69, 0.00951], [49444.68, 0.80497]])
            );
            assert_eq!(book["asks"], json!([[49444.7, 1.5], [49444.8, 0.25]]));
        }
        RealtimeUpdate::Trades(rows) => {
            assert_eq!(channel, RealtimeChannel::Trades);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].id.as_deref(), Some(n.to_string().as_str()));
            assert_eq!(
                (rows[0].price, rows[0].amount),
                (Some(49422.1), Some(0.718))
            );
            assert_eq!(rows[0].timestamp, Some(time));
        }
        RealtimeUpdate::Ohlcv(rows) => {
            assert_eq!(channel, RealtimeChannel::Ohlcv);
            assert_eq!(
                serde_json::to_value(&*rows).unwrap(),
                json!([[
                    1_798_308_120_000u64,
                    49400.0,
                    49430.0,
                    49390.5,
                    49422.1,
                    12.5
                ]])
            );
        }
        RealtimeUpdate::Error(error) => panic!("unexpected source error: {error}"),
        _ => panic!("another channel's update"),
    }
}

/// What a new subscription shows before anything happens: a book is read at
/// once, trades and candles wait for the next one.
async fn opens(rest: &Rest, viewer: &mut RealtimeSubscription, channel: RealtimeChannel) {
    if channel == RealtimeChannel::OrderBook {
        let book = next_book(viewer).await;
        assert_eq!(book.nonce, rest.book.lock()["lastUpdateId"].as_u64());
        assert_eq!(book.bids[..], [(49444.69, 0.00951), (49444.68, 0.80497)]);
    } else {
        quiet(&mut viewer.receiver, "a frame from before the subscription").await;
    }
}

async fn every_channel(product: &str, market: Value) {
    let peer = Peer::start().await;
    // Stock tells the product of a frame by the host name in the URL.
    let host = if product == "swap" {
        "fstream"
    } else {
        "sstream"
    };
    let url = peer.url.replace("/ws", &format!("/{host}"));
    let symbol = market["symbol"].as_str().unwrap().to_string();
    let mut fixture = Fixture::new(Venue::Aster, &url, vec![market]);
    fixture.hub = LiveHub::new(Duration::ZERO);
    let rest = Rest::start(rest_book(1)).await;
    rest.serve(&mut fixture);
    let subscribe = async |channel| {
        let prepared = fixture
            .prepare_with(channel, &symbol, json!({"type": product}))
            .await
            .unwrap();
        fixture.hub.subscribe(prepared).await.unwrap()
    };
    let asked = |count: usize| {
        move |peer: &Peer| {
            let mut topics = peer.topics("SUBSCRIBE");
            topics.sort();
            let mut expected = STREAMS.repeat(count);
            expected.sort();
            topics == expected
        }
    };

    let mut viewers = Vec::new();
    for channel in CHANNELS {
        viewers.push(subscribe(channel).await);
    }
    peer.until("each stream by name, once", asked(1)).await;
    assert_eq!(peer.connections.load(Ordering::SeqCst), 1);
    for request in peer.frames.lock().iter() {
        assert_eq!(
            *request,
            json!({"method": "SUBSCRIBE", "params": request["params"], "id": request["id"]})
        );
    }
    for (viewer, channel) in viewers.iter_mut().zip(CHANNELS) {
        opens(&rest, viewer, channel).await;
        delivers(&peer, &rest, viewer, channel, 2).await;
    }

    // A second viewer costs no request, and its leaving none either.
    let mut second = subscribe(RealtimeChannel::Trades).await;
    peer.send(frame(RealtimeChannel::Trades, 0, 3));
    for viewer in [&mut second, &mut viewers[1]] {
        let RealtimeUpdate::Trades(rows) = next(&mut viewer.receiver).await else {
            panic!("a trades viewer received another channel's update");
        };
        assert_eq!(rows[0].id.as_deref(), Some("3"));
    }
    drop(second);

    // Each channel in turn leaves by name, stays silent, and comes back,
    // while the other two notice nothing.
    for (index, channel) in CHANNELS.into_iter().enumerate() {
        let before = peer.frames.lock().len();
        drop(viewers.remove(index));
        peer.until("the retired stream", |peer| {
            peer.frames.lock().len() == before + 1
        })
        .await;
        assert_eq!(peer.frames.lock()[before]["method"], "UNSUBSCRIBE");
        assert_eq!(
            peer.frames.lock()[before]["params"],
            json!([STREAMS[index]])
        );
        peer.send(frame(channel, 2, 4)); // still on its way when Aster processed it
        for (viewer, other) in viewers
            .iter_mut()
            .zip(CHANNELS.into_iter().filter(|other| *other != channel))
        {
            delivers(&peer, &rest, viewer, other, 10 + 20 * index as u64).await;
        }
        let mut again = subscribe(channel).await;
        peer.until("the same stream again", |peer| {
            peer.frames.lock().len() == before + 2
        })
        .await;
        assert_eq!(peer.frames.lock()[before + 1]["method"], "SUBSCRIBE");
        assert_eq!(
            peer.frames.lock()[before + 1]["params"],
            json!([STREAMS[index]])
        );
        opens(&rest, &mut again, channel).await;
        delivers(&peer, &rest, &mut again, channel, 20 + 20 * index as u64).await;
        viewers.insert(index, again);
    }
    peer.until("nothing else was asked for", asked(2)).await;

    // After a drop every stream is asked for once more, and delivers.
    peer.drop_connection.notify_one();
    for viewer in &mut viewers {
        let RealtimeUpdate::Error(_) = next(&mut viewer.receiver).await else {
            panic!("a lost upstream connection must surface as a source error");
        };
    }
    peer.until("each stream after the reconnect", asked(3))
        .await;
    for (viewer, channel) in viewers.iter_mut().zip(CHANNELS) {
        opens(&rest, viewer, channel).await;
        delivers(&peer, &rest, viewer, channel, 100).await;
    }

    drop(viewers);
    fixture.hub.shutdown().await.unwrap();
    peer.task.abort();
    rest.task.abort();
}

/// A thousand levels a side, from one REST book and the changes after it. The
/// changes it already holds are skipped, and it is read again after a missing
/// one, after a refused request and after a reconnect.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deep_book_follows_its_changes_through_a_gap_and_a_reconnect() {
    let peer = Peer::start().await;
    let mut fixture = Fixture::new(
        Venue::Aster,
        &peer.url.replace("/ws", "/fstream"),
        vec![contract("BTCUSDT", "BTC/USDT:USDT", "BTC", false)],
    );
    let deep = |id: u64, best: &str| {
        let side = |first: u64, step: i64| -> Vec<Value> {
            (1..1_000)
                .map(|n| json!([(first as i64 + step * n).to_string(), "1"]))
                .collect()
        };
        let (mut bids, mut asks) = (side(5_000, -1), side(5_001, 1));
        bids.insert(0, json!(["5000", best]));
        asks.insert(0, json!(["5001", "1"]));
        json!({"lastUpdateId": id, "E": TIME, "T": TIME, "bids": bids, "asks": asks})
    };
    let change = |previous: u64, last: u64, price: &str, amount: &str| {
        peer.send(json!({"stream": STREAMS[0], "data": {"e": "depthUpdate", "E": TIME, "T": TIME + last,
            "s": "BTCUSDT", "U": previous + 3, "u": last, "pu": previous, "b": [[price, amount]], "a": []}}));
    };
    let rest = Rest::start(deep(100, "7")).await;
    rest.serve(&mut fixture);
    rest.permits.forget_permits(1_000);
    let prepared = fixture
        .prepare_with(
            RealtimeChannel::Trades,
            "BTC/USDT:USDT",
            json!({"type": "swap"}),
        )
        .await
        .unwrap();
    let mut trades = fixture.hub.subscribe(prepared).await.unwrap();
    peer.until("the trades", |peer| {
        peer.topics("SUBSCRIBE").contains(&STREAMS[1].to_string())
    })
    .await;
    let prepared = fixture
        .prepare_with(
            RealtimeChannel::OrderBook,
            "BTC/USDT:USDT",
            json!({"limit": 5_000}),
        )
        .await
        .unwrap();
    assert_eq!(prepared.levels, 1_000);
    assert_eq!(prepared.topic.params, json!({"limit": 5_000}));
    let mut viewer = fixture.hub.subscribe(prepared).await.unwrap();

    rest.until_asked(1).await;
    let query = rest.asked.lock()[0].clone();
    assert_eq!((&*query["symbol"], &*query["limit"]), ("BTCUSDT", "1000"));
    change(80, 90, "5000", "3");
    change(90, 100, "4999", "0");
    change(100, 110, "4998", "8");
    taken_in(&peer, &mut trades, 1).await;
    quiet(&mut viewer.receiver, "changes without a REST book").await;
    rest.permits.add_permits(1);
    let book = next_book(&mut viewer).await;
    assert_eq!((book.bids.len(), book.asks.len()), (1_000, 1_000));
    assert_eq!(
        book.bids[..3],
        [(5_000.0, 7.0), (4_999.0, 1.0), (4_998.0, 8.0)]
    );
    assert_eq!((book.nonce, book.timestamp), (Some(110), Some(TIME + 110)));
    change(110, 120, "4999", "0");
    let book = next_book(&mut viewer).await;
    assert_eq!(book.bids[..2], [(5_000.0, 7.0), (4_998.0, 8.0)]);

    // 121 to 130 never came: nothing more is shown until REST has the book.
    change(130, 140, "5000", "2");
    rest.until_asked(2).await;
    quiet(&mut viewer.receiver, "a book with a missing change").await;
    *rest.book.lock() = Value::Null;
    rest.permits.add_permits(1);
    rest.until_asked(3).await;
    *rest.book.lock() = deep(135, "4");
    change(140, 150, "4997", "6");
    // Without this the REST book can overtake the change, and is shown first.
    taken_in(&peer, &mut trades, 2).await;
    rest.permits.add_permits(1);
    let book = next_book(&mut viewer).await;
    assert_eq!(book.nonce, Some(150));
    assert_eq!(
        book.bids[..4],
        [
            (5_000.0, 2.0),
            (4_999.0, 1.0),
            (4_998.0, 1.0),
            (4_997.0, 6.0)
        ]
    );

    peer.drop_connection.notify_one();
    let RealtimeUpdate::Error(_) = next(&mut viewer.receiver).await else {
        panic!("a lost upstream connection must surface as a source error");
    };
    rest.until_asked(4).await;
    *rest.book.lock() = deep(500, "9");
    rest.permits.add_permits(1);
    let book = next_book(&mut viewer).await;
    assert_eq!((book.nonce, book.bids[0]), (Some(500), (5_000.0, 9.0)));

    drop((viewer, trades));
    fixture.hub.shutdown().await.unwrap();
    peer.task.abort();
    rest.task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn perpetual_streams_are_asked_for_by_name_retired_and_restored() {
    every_channel("swap", contract("BTCUSDT", "BTC/USDT:USDT", "BTC", false)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spot_streams_are_asked_for_by_name_retired_and_restored() {
    let mut market = contract("BTCUSDT", "BTC/USDT", "BTC", false);
    for (key, value) in [
        ("type", json!("spot")),
        ("spot", json!(true)),
        ("swap", json!(false)),
        ("contract", json!(false)),
        ("settle", Value::Null),
        ("linear", Value::Null),
        ("inverse", Value::Null),
        ("contractSize", Value::Null),
    ] {
        market[key] = value;
    }
    every_channel("spot", market).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_of_topics_stays_within_asters_message_limit() {
    let peer = Peer::start().await;
    let ids: Vec<String> = (0..30).map(|n| format!("M{n:02}USDT")).collect();
    let markets = ids
        .iter()
        .map(|id| {
            let base = id.trim_end_matches("USDT");
            contract(id, &format!("{base}/USDT:USDT"), base, false)
        })
        .collect();
    let fixture = Fixture::new(Venue::Aster, &peer.url, markets);
    let mut viewers = Vec::new();
    let started = Instant::now();
    for id in &ids {
        let prepared = fixture.prepare(RealtimeChannel::Trades, id).await.unwrap();
        viewers.push(fixture.hub.subscribe(prepared).await.unwrap());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    peer.until("every stream", |peer| {
        peer.topics("SUBSCRIBE").len() == ids.len()
    })
    .await;
    let quarters = started.elapsed().as_millis() / 250;
    let messages = peer.frames.lock().len() as u128;
    assert!(messages <= quarters + 1, "{messages} in {quarters}/4 s");
    drop(viewers);
    fixture.hub.shutdown().await.unwrap();
    peer.task.abort();
}
