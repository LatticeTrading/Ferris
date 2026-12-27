use super::*;
use crate::{
    exchanges::ccxt::{venues, Venue},
    realtime::RealtimeChannel,
};
use serde_json::json;

struct TestProtocol;
impl Protocol for TestProtocol {
    type Core = ccxt::exchange::BaseCore;
    fn subscription(_: &LiveSpec, _: &Value) -> Result<Subscription, ExchangeError> {
        unreachable!()
    }
    fn unsubscribe(topic: &str) -> Value {
        Value::from_json(&json!({"op":"unsubscribe","args":[topic]}))
    }
    fn incoming(value: &Value) -> Incoming {
        let value = value.to_json();
        if let Some(kind) = value["ack"].as_str() {
            Incoming::Ack {
                topics: value["topics"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap().to_string())
                    .collect(),
                unsubscribe: kind == "unsubscribe",
                accepted: value["ok"] == true,
            }
        } else {
            Incoming::Data {
                topic: value["topic"].as_str().unwrap().into(),
                snapshot: value["snapshot"] == true,
            }
        }
    }
}
type Driver = Controlled<ccxt::exchange::BaseCore, TestProtocol>;

struct ReplayProtocol;
impl Protocol for ReplayProtocol {
    type Core = ccxt::exchange::BaseCore;
    const REPLAY_BOOK_DELTAS: bool = true;
    fn subscription(_: &LiveSpec, _: &Value) -> Result<Subscription, ExchangeError> {
        unreachable!()
    }
    fn unsubscribe(_: &str) -> Value {
        Value::Null
    }
    fn incoming(_: &Value) -> Incoming {
        Incoming::Other
    }
}

fn driver() -> Driver {
    Controlled::new(ccxt::exchange::BaseCore::new(Exchange::new(None)))
}
fn held(topic: &str) -> Held {
    Held {
        subscription: Subscription {
            topic: topic.into(),
            hash: format!("hash:{topic}"),
            snapshot_required: true,
            unsubscribe: None,
        },
        retiring: false,
        unsubscribe_sent: false,
        awaiting_subscribe: true,
        awaiting_snapshot: true,
        channel_id: None,
        book: None,
    }
}
fn input(json: serde_json::Value) -> Value {
    Value::from_json(&json)
}

#[test]
fn unsubscribe_policy_is_per_channel_and_preserves_stock_defaults() {
    for venue in Venue::ALL {
        for channel in [
            LiveChannel::Client(RealtimeChannel::Trades),
            LiveChannel::Client(RealtimeChannel::OrderBook),
            LiveChannel::Client(RealtimeChannel::Ohlcv),
            LiveChannel::Statistics,
        ] {
            let actual =
                venues::dispatch!(venue, exchange => exchange::stream::unsubscribe_mode(channel));
            let expected = match (venue, channel) {
                (Venue::Extended, _)
                | (Venue::Apex | Venue::Bitfinex | Venue::Kucoin, LiveChannel::Statistics) => {
                    UnsubscribeMode::Reconnect
                }
                (Venue::Apex | Venue::Bitfinex, _) => UnsubscribeMode::Native,
                (Venue::Nado, _) => UnsubscribeMode::Reconnect,
                (Venue::Hyperliquid, LiveChannel::Client(RealtimeChannel::OrderBook)) => {
                    UnsubscribeMode::Native
                }
                _ => UnsubscribeMode::Stock,
            };
            assert_eq!(actual, expected, "{venue:?} {channel:?}");
        }
    }
}

#[test]
fn native_control_requires_ordered_ack_and_snapshot_and_retires_only_matching_topics() {
    let mut driver = driver();
    driver.held.insert("book".into(), held("book"));
    let snapshot = input(json!({"topic":"book","snapshot":true}));
    assert!(driver.intercept(&input(json!({"topic":"book","snapshot":false}))));
    assert!(!driver.intercept(&snapshot)); // Apex sends snapshots BEFORE subscribe ACK
    driver.intercept(&input(
        json!({"ack":"subscribe","topics":["book"],"ok":true}),
    ));
    assert!(!driver.intercept(&input(json!({"topic":"book","snapshot":false}))));
    driver.held.get_mut("book").unwrap().retiring = true;
    let ack = input(json!({"ack":"unsubscribe","topics":["book","unknown"],"ok":true}));
    driver.intercept(&ack); // not sent yet; a stale ACK cannot retire this generation
    assert!(driver.events.is_empty());
    driver.held.get_mut("book").unwrap().unsubscribe_sent = true;
    assert!(driver.intercept(&snapshot));
    driver.intercept(&ack);
    assert!(
        matches!(driver.events.pop_front(),Some(Ok(LiveEvent::Unsubscribed(hash))) if hash=="hash:book")
    );
    driver.intercept(&ack);
    assert!(driver.events.is_empty());
    assert!(driver.held.is_empty());
    driver.held.insert("book".into(), held("book"));
    driver.intercept(&ack); // duplicate from previous generation is harmless while active
    assert!(driver.held.contains_key("book"));
    assert!(driver.intercept(&input(json!({"topic":"book","snapshot":false}))));
    assert!(!driver.intercept(&snapshot));
}

#[test]
fn one_batched_ack_preserves_all_retirement_events() {
    let mut driver = driver();
    for topic in ["one", "two"] {
        let mut held = held(topic);
        held.retiring = true;
        held.unsubscribe_sent = true;
        driver.held.insert(topic.into(), held);
    }
    driver.intercept(&input(
        json!({"ack":"unsubscribe","topics":["one","two"],"ok":true}),
    ));
    assert_eq!(driver.events.len(), 2);
    assert!(driver.held.is_empty());
}

#[test]
fn bitfinex_channel_ids_fence_retirement_and_cleanup_stock_routes() {
    use venues::bitfinex::stream::BitfinexControl;
    let url = "ws://bitfinex-control-test.invalid/cleanup";
    ccxt_pro::pro::ws_client::mock_setup(url);
    let mut driver: Controlled<_, BitfinexControl> =
        Controlled::new(ccxt_pro::pro::bitfinex::BitfinexCore::new(None));
    driver.bind_url(url);
    driver
        .held
        .insert("book:tBTCUSD".into(), held("book:tBTCUSD"));
    assert!(!driver.intercept(&input(
        json!({"event":"subscribed","channel":"book","symbol":"tBTCUSD","chanId":7})
    )));
    let client = ccxt_pro::pro::ws_client::get_client(url).unwrap();
    ccxt_pro::pro::ws_client::value_subs_insert(url, "7", input(json!({"channel":"book"})));
    ccxt_pro::pro::ws_client::value_subs_insert(
        url,
        "unsubscribe:orderbook:BTC/USD",
        Value::from("7"),
    );
    ccxt_pro::pro::ws_client::value_subs_insert(url, "unrelated", Value::from("8"));
    let retired = input(json!({"event":"unsubscribed","status":"OK","chanId":7}));
    driver.intercept(&retired); // active, not retiring
    assert!(driver.events.is_empty());
    let book = driver.held.get_mut("book:tBTCUSD").unwrap();
    book.retiring = true;
    book.unsubscribe_sent = true;
    driver.intercept(&retired);
    assert_eq!(driver.events.len(), 1);
    assert!(driver.routes.is_empty());
    let subs = client.subscriptions_value();
    assert!(ccxt::value::get_value_k(&subs, "7").is_null());
    assert!(ccxt::value::get_value_k(&subs, "unsubscribe:orderbook:BTC/USD").is_null());
    assert_eq!(
        ccxt::value::get_value_k(&subs, "unrelated").as_str(),
        Some("8")
    );
    driver.events.clear();
    assert!(driver.intercept(&input(json!([7, [[1, 1, 2]]]))));
    driver.intercept(&retired);
    assert!(driver.events.is_empty()); // retired late data and duplicate ACK
    ccxt_pro::pro::ws_client::drop_client(url);
}

#[test]
fn bitfinex_invalid_assignments_control_errors_and_bounded_history_reconnect() {
    use venues::bitfinex::stream::BitfinexControl;
    for message in [
        json!([99, [[1, 1, 2]]]), // data without assignment
        json!({"event":"subscribed","channel":"book","symbol":"unknown","chanId":2}),
        json!({"event":"subscribed","channel":"book","symbol":"tBTCUSD"}),
        json!({"event":"error","code":10300,"msg":"subscription failed"}),
        json!({"event":"info","code":20060}),
        json!({"event":"info","platform":{"status":0}}),
    ] {
        let mut driver: Controlled<_, BitfinexControl> =
            Controlled::new(ccxt_pro::pro::bitfinex::BitfinexCore::new(None));
        assert!(driver.intercept(&input(message)));
        assert!(matches!(driver.events.pop_front(), Some(Err(_))));
    }
    let mut driver: Controlled<_, BitfinexControl> =
        Controlled::new(ccxt_pro::pro::bitfinex::BitfinexCore::new(None));
    driver
        .held
        .insert("book:tBTCUSD".into(), held("book:tBTCUSD"));
    driver.seen_ids.extend((1..=4096).map(|n| n.to_string()));
    assert!(driver.intercept(&input(
        json!({"event":"subscribed","channel":"book","symbol":"tBTCUSD","chanId":5000})
    )));
    assert!(matches!(driver.events.pop_front(), Some(Err(_))));
    assert_eq!(driver.seen_ids.len(), 4096);
}

#[tokio::test]
async fn malformed_replay_arguments_are_safe() {
    let mut driver: Controlled<_, ReplayProtocol> =
        Controlled::new(ccxt::exchange::BaseCore::new(Exchange::new(None)));
    assert_eq!(
        driver.call_dynamic("handle_deltas", Vec::new()).await,
        Value::Null
    );
    assert_eq!(
        driver
            .call_dynamic("handle_deltas", vec![Value::Null, Value::Null])
            .await,
        Value::Null
    );
}

#[tokio::test]
#[should_panic(expected = "buffered book replay has no stock delta dispatcher")]
async fn opted_in_replay_cannot_silently_miss_dispatch() {
    let mut driver: Controlled<_, ReplayProtocol> =
        Controlled::new(ccxt::exchange::BaseCore::new(Exchange::new(None)));
    driver
        .call_dynamic("handle_deltas", vec![input(json!({})), input(json!([{}]))])
        .await;
}

#[tokio::test]
async fn kucoin_replay_uses_stock_handles_order_and_cache_selection() {
    use venues::kucoin::stream::KucoinControl;
    let mut driver: Controlled<_, KucoinControl> =
        Controlled::new(ccxt_pro::pro::kucoin::KucoinCore::new(None));
    let mut book = driver.core.order_book(&[]);
    book.reset(input(json!({"nonce":1,"bids":[[100,1]],"asks":[[101,1]]})));
    let deltas = input(json!([
        {"sequence":"2", "change":"100,buy,4", "timestamp":1700000000000u64},
        {"sequence":3, "change":"100,buy,9", "timestamp":1700000000001u64}
    ]));
    assert_eq!(
        driver
            .call_dynamic("get_cache_index", vec![book.clone(), deltas.clone()])
            .await,
        Value::Int(0)
    );
    let before = book.clone();
    driver
        .call_dynamic("handle_deltas", vec![book.clone(), deltas])
        .await;
    assert_eq!(
        ccxt::get_value(&before, &Value::from("nonce")),
        Value::Int(3)
    );
    let bids = ccxt::get_value(&before, &Value::from("bids"));
    assert_eq!(
        ccxt::get_value(&ccxt::get_value(&bids, &Value::Int(0)), &Value::Int(1)).as_f64(),
        Some(9.0)
    );
    for deltas in [
        json!([]),
        json!([null]),
        json!([{"sequence":2}, null, {"sequence":4}]),
    ] {
        let deltas = input(deltas);
        assert_eq!(
            driver
                .call_dynamic("get_cache_index", vec![book.clone(), deltas.clone()])
                .await,
            driver.core.get_cache_index(book.clone(), deltas)
        );
    }
    for args in [
        vec![],
        vec![book.clone()],
        vec![Value::Null, input(json!([]))],
        vec![book.clone(), Value::Null],
        vec![book, input(json!([]))],
    ] {
        assert_eq!(
            driver.call_dynamic("handle_deltas", args).await,
            Value::Null
        );
    }
}

/// A driver bound to a mock client, as after a successful dial.
fn bound<C: ExchangeBase, P: Protocol<Core = C>>(url: &str, core: C) -> Controlled<C, P> {
    ccxt_pro::pro::ws_client::mock_setup(url);
    let mut driver = Controlled::new(core);
    driver.bind_url(url);
    driver
}

fn sent(url: &str) -> serde_json::Value {
    ccxt_pro::pro::ws_client::get_client(url)
        .unwrap()
        .mock_sent_value()
        .to_json()
}

#[test]
fn each_answering_venue_sends_its_ping_and_one_missed_answer_is_a_dead_peer() {
    macro_rules! check {
        ($venue:ident, $control:ident, $core:expr, $field:literal, $ping:literal, $pong:expr) => {{
            let url = concat!("ws://heartbeat-", stringify!($venue), ".invalid");
            let mut driver: Controlled<_, venues::$venue::stream::$control> = bound(url, $core);
            driver.heartbeat().unwrap();
            assert_eq!(sent(url)[0][$field], $ping, "{}", sent(url));
            driver.intercept(&input($pong));
            driver.heartbeat().unwrap();
            let error = driver.heartbeat().unwrap_err().to_string();
            assert!(error.contains("timed out"), "{error}");
            assert_eq!(sent(url).as_array().unwrap().len(), 2);
            ccxt_pro::pro::ws_client::drop_client(url);
        }};
    }
    use ccxt_pro::pro;
    check!(
        hyperliquid,
        HyperliquidControl,
        pro::hyperliquid::HyperliquidCore::new(None),
        "method",
        "ping",
        json!({"channel":"pong"})
    );
    check!(
        bybit,
        BybitControl,
        pro::bybit::BybitCore::new(None),
        "op",
        "ping",
        json!({"success":true,"ret_msg":"pong","op":"ping"})
    );
    check!(
        apex,
        ApexControl,
        pro::apex::ApexCore::new(None),
        "op",
        "ping",
        json!({"op":"pong","args":["1"]})
    );
    check!(
        lighter,
        LighterControl,
        pro::lighter::LighterCore::new(None),
        "type",
        "ping",
        json!({"type":"pong"})
    );
    check!(
        kucoin,
        KucoinControl,
        pro::kucoin::KucoinCore::new(None),
        "type",
        "ping",
        json!({"type":"pong","id":"1"})
    );
    check!(
        nado,
        NadoControl,
        pro::nado::NadoCore::new(None),
        "method",
        "ping",
        json!({"result":{"method":"pong"},"id":1})
    );
}

#[test]
fn any_inbound_frame_keeps_the_connection_alive() {
    use venues::hyperliquid::stream::HyperliquidControl;
    let url = "ws://heartbeat-any-frame.invalid";
    let mut driver: Controlled<_, HyperliquidControl> =
        bound(url, ccxt_pro::pro::hyperliquid::HyperliquidCore::new(None));
    for _ in 0..3 {
        driver.heartbeat().unwrap();
        // The pong is late, but data flows.
        driver.intercept(&input(json!({"channel":"trades","data":[]})));
    }
    ccxt_pro::pro::ws_client::drop_client(url);
}

#[test]
fn a_frame_received_but_not_dispatched_yet_is_not_a_miss() {
    use venues::hyperliquid::stream::HyperliquidControl;
    let url = "ws://heartbeat-queued.invalid";
    let mut driver: Controlled<_, HyperliquidControl> =
        bound(url, ccxt_pro::pro::hyperliquid::HyperliquidCore::new(None));
    driver.heartbeat().unwrap();
    let client = ccxt_pro::pro::ws_client::get_client(url).unwrap();
    client.mock_inject(input(json!({"channel":"pong"})));
    driver.heartbeat().unwrap();
    client.pop_queued_message().unwrap();
    assert!(driver.heartbeat().is_err());
    ccxt_pro::pro::ws_client::drop_client(url);
}

#[test]
fn bitfinex_waits_three_periods_for_the_servers_heartbeat_and_sends_nothing() {
    use venues::bitfinex::stream::BitfinexControl;
    let url = "ws://heartbeat-bitfinex.invalid";
    let mut driver: Controlled<_, BitfinexControl> =
        bound(url, ccxt_pro::pro::bitfinex::BitfinexCore::new(None));
    driver.seen_ids.insert("7".into());
    for _ in 0..2 {
        for _ in 0..3 {
            driver.heartbeat().unwrap();
        }
        driver.intercept(&input(json!([7, "hb"])));
    }
    for _ in 0..3 {
        driver.heartbeat().unwrap();
    }
    assert!(driver.heartbeat().is_err());
    assert_eq!(sent(url), json!([]));
    ccxt_pro::pro::ws_client::drop_client(url);
}

#[tokio::test]
async fn a_missed_heartbeat_ends_the_session_once() {
    use venues::hyperliquid::stream::HyperliquidControl;
    let url = "ws://heartbeat-once.invalid";
    let mut driver: Controlled<_, HyperliquidControl> =
        bound(url, ccxt_pro::pro::hyperliquid::HyperliquidCore::new(None));
    driver.call_dynamic(HEARTBEAT, vec![]).await;
    assert_eq!(sent(url), json!([]), "a check that is not due is ignored");
    for _ in 0..3 {
        driver.heartbeat_due = Instant::now();
        driver.call_dynamic(HEARTBEAT, vec![]).await;
        if !driver.events.is_empty() {
            break;
        }
    }
    let ended = driver.next(url, &["orderbook:BTC".into()]).await;
    assert!(
        matches!(ended, Err(ExchangeError::UpstreamRequest(message)) if message.contains("timed out"))
    );
    assert!(driver.events.is_empty());
    ccxt_pro::pro::ws_client::drop_client(url);
}

#[tokio::test]
async fn native_send_failure_is_reported_without_a_second_socket() {
    let mut driver = driver();
    driver
        .call_dynamic(UNSUBSCRIBE, vec![Value::from("book")])
        .await;
    assert!(
        matches!(driver.events.pop_front(), Some(Err(ExchangeError::UpstreamRequest(message))) if message.contains("send failed"))
    );
}

type Books = Controlled<
    ccxt_pro::pro::hyperliquid::HyperliquidCore,
    venues::hyperliquid::stream::HyperliquidControl,
>;

fn books() -> Books {
    let mut driver = Controlled::new(ccxt_pro::pro::hyperliquid::HyperliquidCore::new(None));
    driver.held.insert("HYPE".into(), held("HYPE"));
    driver
}

fn snapshot(time: i64) -> Value {
    input(
        json!({"channel":"l2","data":{"s":{"coin":"HYPE","time":time,"levels":[
            [{"px":"70.013","sz":"5","n":2},{"px":"70.0","sz":"1.5","n":1}],
            [{"px":"70.02","sz":"3","n":1}]
        ]}}}),
    )
}

fn packed(text: &str) -> Value {
    use base64::Engine;
    use std::io::Write;
    let mut deflate = flate2::write::DeflateEncoder::new(Vec::new(), Default::default());
    deflate.write_all(text.as_bytes()).unwrap();
    let text = base64::engine::general_purpose::STANDARD.encode(deflate.finish().unwrap());
    input(json!({"channel":"l2","data":{"c":text}}))
}

/// What stock was given since the last call.
fn given(driver: &mut Books) -> Vec<serde_json::Value> {
    driver
        .full_books
        .drain(..)
        .map(|book| book.to_json())
        .collect()
}

#[test]
fn hyperliquid_books_are_rebuilt_from_plain_and_compressed_diffs() {
    let mut driver = books();
    // As recorded from the venue: 70.013 x 0.03, 69.993 x 9.54 / 70.034 x 77.84.
    let recorded = input(
        json!({"channel":"l2","data":{"c":"TYyxCoAwEEP/JfNRrl61ve6Co6tIJ1cHUTfpv9uiglvCy8uFBRHDNPYgnIjWaxAOzK4RS1gR5/nCVjaeDVsB4SilZEGmh3RqVD+ipnXIiX6WuNfy3oQKE2Gvx2WVUr4B"}}),
    );
    assert!(driver.intercept(&recorded), "a diff before the snapshot");
    assert!(given(&mut driver).is_empty() && driver.events.is_empty());

    let time = 1_798_308_004_231i64;
    assert!(driver.intercept(&snapshot(time - 1)));
    assert!(driver.intercept(&recorded));
    assert!(driver.intercept(&input(json!({"channel":"l2","data":{"u":{
        "c":"HYPE","t":time + 1,"l":[[],[{"p":"70.02","s":"4"}]],"r":[[2],[]],"s":"0.001"
    }}}))));
    let level = |px: &str, sz: &str| json!({"px":px,"sz":sz});
    let rest = level("70.034", "77.84");
    let books = given(&mut driver);
    assert_eq!(books.len(), 3);
    assert_eq!(
        books[1],
        json!({"channel":"l2Book","data":{"coin":"HYPE","time":time,"levels":[
            [level("70.013", "0.03"), level("70.0", "1.5"), level("69.993", "9.54")],
            [level("70.02", "3"), rest]
        ]}})
    );
    assert_eq!(
        books[2]["data"]["levels"],
        json!([
            [level("70.013", "0.03"), level("70.0", "1.5")],
            [level("70.02", "4"), rest]
        ])
    );
    assert!(driver.events.is_empty());
}

#[test]
fn a_hyperliquid_book_in_doubt_is_dropped_until_the_next_snapshot() {
    let diff = |time: i64, removed: &str| {
        format!(r#"{{"c":"HYPE","t":{time},"l":[[],[]],"r":[[{removed}],[]]}}"#)
    };
    let bomb = format!("{}{}", " ".repeat(1 << 20), diff(11, ""));
    let mut truncated = packed(&diff(11, "")).to_json();
    truncated["data"]["c"] = json!(&truncated["data"]["c"].as_str().unwrap()[..8]);
    for bad in [
        packed(&diff(11, "2")),
        packed(&diff(11, "-1")),
        packed("[]"),
        packed(&bomb),
        input(truncated),
        input(json!({"channel":"l2","data":{"c":"*"}})),
        input(json!({"channel":"l2","data":{"c":7}})),
        input(json!({"channel":"l2","data":{"u":{"c":"HYPE","t":11}}})),
        input(json!({"channel":"l2","data":{}})),
    ] {
        let mut driver = books();
        driver.intercept(&snapshot(10));
        given(&mut driver);
        assert!(driver.intercept(&bad));
        assert!(
            matches!(
                driver.events.pop_front(),
                Some(Err(ExchangeError::UpstreamRequest(_)))
            ),
            "{bad:?}"
        );
        driver.intercept(&packed(&diff(12, "")));
        assert!(given(&mut driver).is_empty(), "{bad:?}");
        driver.intercept(&snapshot(13));
        driver.intercept(&packed(&diff(14, "1")));
        assert_eq!(given(&mut driver).len(), 2);
    }
}

#[test]
fn a_hyperliquid_book_does_not_outlive_its_subscription() {
    let diff = |time: i64| {
        packed(&format!(
            r#"{{"c":"HYPE","t":{time},"l":[[],[]],"r":[[1],[]]}}"#
        ))
    };
    let mut driver = books();
    driver.intercept(&snapshot(10));
    given(&mut driver);
    let old = driver.held.get_mut("HYPE").unwrap();
    old.retiring = true;
    old.unsubscribe_sent = true;
    driver.intercept(&diff(11));
    driver.intercept(&input(json!({"channel":"pong"})));
    // Either answer ends it.
    let ended = |driver: &mut Books, answer| {
        driver.intercept(&input(answer));
        assert!(matches!(
            driver.events.pop_front(),
            Some(Ok(LiveEvent::Unsubscribed(_)))
        ));
        assert!(driver.held.is_empty());
    };
    let request = json!({"type":"l2","c":"HYPE","s":null,"m":null});
    ended(
        &mut driver,
        json!({"channel":"subscriptionResponse","data":{"method":"unsubscribe","subscription":request}}),
    );
    driver.intercept(&diff(12));

    let mut again = held("HYPE");
    again.retiring = true;
    again.unsubscribe_sent = true;
    driver.held.insert("HYPE".into(), again);
    ended(
        &mut driver,
        json!({"channel":"error","data":format!("Already unsubscribed: {request}")}),
    );

    driver.held.insert("HYPE".into(), held("HYPE"));
    driver.intercept(&diff(13));
    assert!(given(&mut driver).is_empty() && driver.events.is_empty());
    driver.intercept(&snapshot(14));
    assert_eq!(given(&mut driver).len(), 1);
}

#[test]
fn a_pong_repeats_the_books_that_did_not_change() {
    let mut driver = books();
    let pong = input(json!({"channel":"pong"}));
    assert!(!driver.intercept(&pong), "stock reads it too");
    driver.intercept(&snapshot(10));
    let first = given(&mut driver);
    driver.intercept(&pong);
    assert!(given(&mut driver).is_empty(), "it was only just sent");
    let sent = &mut driver
        .held
        .get_mut("HYPE")
        .unwrap()
        .book
        .as_mut()
        .unwrap()
        .1;
    *sent = sent.checked_sub(QUIET_BOOK * 2).unwrap();
    driver.intercept(&pong);
    assert_eq!(given(&mut driver), first);
}
