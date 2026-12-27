//! Aster's subscription requests and what they deliver, against a local peer.
//! Frames are mainnet captures of 2026-12-26, books cut to two levels.

use std::{
    sync::atomic::Ordering,
    time::{Duration, Instant},
};

use serde_json::{json, Value};

use super::{
    super::Venue,
    liquidations::{contract, next, quiet, Fixture, Peer},
};
use crate::{
    exchanges::ccxt::live::LiveHub,
    realtime::{RealtimeChannel, RealtimeSubscription, RealtimeUpdate},
};

const CHANNELS: [RealtimeChannel; 3] = [
    RealtimeChannel::OrderBook,
    RealtimeChannel::Trades,
    RealtimeChannel::Ohlcv,
];
const STREAMS: [&str; 3] = ["btcusdt@depth20", "btcusdt@aggTrade", "btcusdt@kline_1m"];

fn frame(channel: RealtimeChannel, n: u64) -> Value {
    let time = 1_798_308_170_000 + n;
    match channel {
        RealtimeChannel::OrderBook => json!({"stream": STREAMS[0], "data": {
            "e": "depthUpdate", "E": time + 200, "T": time, "s": "BTCUSDT", "U": n, "u": n, "pu": n - 1,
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

/// The frame `n` of `channel` reaches its viewer, and is the next thing it sees.
async fn delivers(
    peer: &Peer,
    viewer: &mut RealtimeSubscription,
    channel: RealtimeChannel,
    n: u64,
) {
    peer.send(frame(channel, n));
    let time = 1_798_308_170_000 + n;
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
            json!({"method": "SUBSCRIBE", "params": request["params"], "id": 1})
        );
    }
    for (viewer, channel) in viewers.iter_mut().zip(CHANNELS) {
        delivers(&peer, viewer, channel, 1).await;
    }

    // A second viewer costs no request, and its leaving none either.
    let mut second = subscribe(RealtimeChannel::Trades).await;
    peer.send(frame(RealtimeChannel::Trades, 2));
    for viewer in [&mut second, &mut viewers[1]] {
        let RealtimeUpdate::Trades(rows) = next(&mut viewer.receiver).await else {
            panic!("a trades viewer received another channel's update");
        };
        assert_eq!(rows[0].id.as_deref(), Some("2"));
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
        assert_eq!(
            peer.frames.lock()[before],
            json!({"method": "UNSUBSCRIBE", "params": [STREAMS[index]], "id": 1})
        );
        peer.send(frame(channel, 3)); // still on its way when Aster processed it
        for (viewer, other) in viewers
            .iter_mut()
            .zip(CHANNELS.into_iter().filter(|other| *other != channel))
        {
            delivers(&peer, viewer, other, 10 + index as u64).await;
        }
        let mut again = subscribe(channel).await;
        peer.until("the same stream again", |peer| {
            peer.frames.lock().len() == before + 2
        })
        .await;
        assert_eq!(
            peer.frames.lock()[before + 1],
            json!({"method": "SUBSCRIBE", "params": [STREAMS[index]], "id": 1})
        );
        quiet(&mut again.receiver, "a frame from before the subscription").await;
        delivers(&peer, &mut again, channel, 20 + index as u64).await;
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
        delivers(&peer, viewer, channel, 30).await;
    }

    drop(viewers);
    fixture.hub.shutdown().await.unwrap();
    peer.task.abort();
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
