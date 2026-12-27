use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    },
    time::Duration,
};

use axum::{extract::State, routing::get, Json, Router};
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use serde_json::{json, Value};
use tokio::{
    net::TcpListener,
    sync::{broadcast, Notify},
};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        handshake::server::{Request, Response},
        Message,
    },
};

use super::{
    binance, bitfinex, buckets, bybit, client, nado, router,
    store::{self, covered, newest, Covered, Found, Query, Sink},
};
use crate::{
    exchanges::ccxt::{LiquidationMarkets, Venue},
    models::Liquidation,
    proxy_cache::now_ms,
    realtime::{LiquidationBatch, Publication, RealtimeReceiver, RealtimeUpdate},
    recorder::{self, read::Span, Recorder, RecorderConfig, Store, DAY, HOUR, MINUTE},
};

struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let next = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("ferris-liquidations-{}-{next}", std::process::id());
        Self(std::env::temp_dir().join(name))
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn recorder(path: &Path) -> Recorder {
    Recorder::start(RecorderConfig {
        path: Some(path.to_path_buf()),
        ..RecorderConfig::default()
    })
    .await
}

async fn database(folder: &Folder) -> (Recorder, Store) {
    let recorder = recorder(&folder.0).await;
    let store = recorder.store(true).unwrap();
    store::create(&store).await.unwrap();
    (recorder, store)
}

fn now() -> i64 {
    now_ms() as i64
}

fn contract(id: &str, base: &str, quote: &str, linear: bool) -> Value {
    let settle = if linear { quote } else { base };
    json!({
        "id": id, "symbol": format!("{base}/{quote}:{settle}"), "base": base, "quote": quote,
        "settle": settle, "type": "swap", "spot": false, "swap": true, "future": false,
        "option": false, "active": true, "contract": true, "linear": linear, "inverse": !linear,
        "contractSize": 1, "precision": {"amount": 0.001, "price": 0.1}, "limits": {},
        "info": {"symbol": id, "contractType": "PERPETUAL", "settleCoin": settle}
    })
}

async fn read(store: &Store, exchange: &str) -> Vec<Found> {
    let query = Query {
        exchange: exchange.into(),
        market_id: None,
        since: 0,
        until: i64::MAX / 8,
        limit: 1_000_000,
    };
    let found = store.read(move |db| newest(db, &query)).await.unwrap();
    assert!(!found.1);
    found.0
}

async fn spans(store: &Store, sources: &'static [&'static str]) -> Vec<Covered> {
    store.read(move |db| covered(db, sources)).await.unwrap()
}

async fn until<T>(label: &str, mut look: impl AsyncFnMut() -> Option<T>) -> T {
    for _ in 0..1_000 {
        if let Some(found) = look().await {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never saw {label}");
}

/// Bybit: takes subscriptions, sends what a test says to all connections of a
/// category, and can drop them.
#[derive(Clone)]
struct Bybit {
    url: String,
    /// Category, topics and whether the request was accepted.
    asked: Arc<Mutex<Vec<(String, Vec<String>, bool)>>>,
    frames: broadcast::Sender<Option<(&'static str, Value)>>,
}

impl Bybit {
    async fn start(unknown: &'static str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bybit = Self {
            url: format!("ws://{}", listener.local_addr().unwrap()),
            asked: Arc::default(),
            frames: broadcast::channel(16).0,
        };
        let server = bybit.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(server.clone().serve(stream, unknown));
            }
        });
        bybit
    }

    async fn serve(self, stream: tokio::net::TcpStream, unknown: &'static str) {
        let mut category = String::new();
        #[allow(clippy::result_large_err)]
        let read_path = |request: &Request, response: Response| {
            category = request.uri().path().trim_start_matches('/').to_string();
            Ok(response)
        };
        let mut socket = accept_hdr_async(stream, read_path).await.unwrap();
        let mut frames = self.frames.subscribe();
        loop {
            tokio::select! {
                message = socket.next() => {
                    let Some(Ok(message)) = message else { return };
                    let Message::Text(text) = message else { continue };
                    let request: Value = serde_json::from_str(&text).unwrap();
                    if request["op"] != "subscribe" { continue }
                    let topics: Vec<String> = serde_json::from_value(request["args"].clone()).unwrap();
                    let bad = topics.iter().find(|topic| topic.ends_with(unknown));
                    let answer = json!({"op": "subscribe", "success": bad.is_none(),
                        "req_id": request["req_id"],
                        "ret_msg": bad.map_or(String::new(), |topic| format!("error:handler not found,topic:{topic}"))});
                    let accepted = bad.is_none();
                    if socket.send(Message::Text(answer.to_string())).await.is_err() { return }
                    self.asked.lock().push((category.clone(), topics, accepted));
                }
                frame = frames.recv() => match frame {
                    Ok(Some((to, frame))) if to == category => {
                        socket.send(Message::Text(frame.to_string())).await.unwrap();
                    }
                    Ok(Some(_)) => {}
                    Ok(None) | Err(_) => { let _ = socket.close(None).await; return }
                }
            }
        }
    }

    async fn until_subscribed(&self, times: usize) {
        until("the subscriptions", async || {
            let asked = self.asked.lock();
            (asked.iter().filter(|(_, _, accepted)| *accepted).count() == times).then_some(())
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bybits_rows_are_stored_once_and_a_lost_connection_leaves_a_gap() {
    let folder = Folder::new();
    let (recorder, store) = database(&folder).await;
    let bybit = Bybit::start("GONEUSDT").await;
    let sink = Sink::start(store.clone());
    let sockets = bybit::open(&bybit.url, &sink);
    let linear = LiquidationMarkets::of(
        Venue::Bybit,
        &[
            contract("HYPEUSDT", "HYPE", "USDT", true),
            contract("BTCUSDT", "BTC", "USDT", true),
            contract("ETHUSDT", "ETH", "USDT", true),
            contract("GONEUSDT", "GONE", "USDT", true),
        ],
    );
    let inverse = LiquidationMarkets::of(Venue::Bybit, &[contract("BTCUSD", "BTC", "USD", false)]);
    bybit::ask_for(&sockets, &Arc::new(linear), &Arc::new(inverse));
    // Bybit refused one name and with it a whole request; without it all went.
    bybit.until_subscribed(3).await;
    let first: HashSet<String> = {
        let asked = bybit.asked.lock();
        let refused = asked.iter().filter(|(_, _, accepted)| !accepted);
        assert_eq!(refused.count(), 1);
        let accepted = asked.iter().filter(|(_, _, accepted)| *accepted);
        accepted.flat_map(|(_, topics, _)| topics.clone()).collect()
    };
    let topics =
        ["HYPEUSDT", "BTCUSDT", "ETHUSDT", "BTCUSD"].map(|id| format!("allLiquidation.{id}"));
    assert_eq!(first, HashSet::from(topics));

    let time = now() - 1_000;
    let row = json!({"T": time, "s": "HYPEUSDT", "S": "Sell", "v": "1.00", "p": "64.488"});
    // Two that are equal in everything are two.
    let twice = json!({"topic": "allLiquidation.HYPEUSDT", "ts": time + 400, "data": [row, row]});
    let inverse = json!({"topic": "allLiquidation.BTCUSD", "ts": time + 400,
        "data": [{"T": time + 1, "s": "BTCUSD", "S": "Buy", "v": "300", "p": "49000"}]});
    bybit.frames.send(Some(("linear", twice.clone()))).unwrap();
    bybit.frames.send(Some(("inverse", inverse))).unwrap();
    let rows = until("three rows", async || {
        let rows = read(&store, "bybit").await;
        (rows.len() == 3).then_some(rows)
    })
    .await;
    assert_eq!((rows[0].side, rows[0].notional), (Some(1), Some(64.488)));
    // A contract of the inverse market is a dollar.
    assert_eq!((rows[2].side, rows[2].notional), (Some(-1), Some(300.0)));
    assert!(rows[0].names.since.is_some());

    until("every socket's start", async || {
        (!spans(&store, &bybit::SOURCES).await.is_empty()).then_some(())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    bybit.frames.send(None).unwrap();
    bybit.until_subscribed(6).await;
    // Both linear sockets get it: the market is only on one.
    bybit.frames.send(Some(("linear", twice))).unwrap();
    let ping = json!({"op": "pong"});
    bybit.frames.send(Some(("inverse", ping))).unwrap();
    let spans = until("a second stretch", async || {
        let spans = spans(&store, &bybit::SOURCES).await;
        (spans.len() == 2).then_some(spans)
    })
    .await;
    assert!(spans[0].until < spans[1].since, "{spans:?}");
    assert_eq!(read(&store, "bybit").await.len(), 3);
    recorder.stop().await;
}

fn liquidation(exchange: &str, base: &str, timestamp: i64, amount: f64) -> Liquidation {
    let row = json!({"T": timestamp, "s": format!("{base}USDT"), "S": "Sell",
        "v": amount.to_string(), "p": "2"});
    let id = format!("{base}USDT");
    let markets = LiquidationMarkets::of(Venue::Bybit, &[contract(&id, base, "USDT", true)]);
    Liquidation {
        exchange: exchange.into(),
        ..markets.bybit(&row).unwrap()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binance_counts_as_read_from_its_first_row_to_the_next_error() {
    let folder = Folder::new();
    let (recorder, store) = database(&folder).await;
    let (sender, receiver) = broadcast::channel(16);
    let mut receiver = RealtimeReceiver::new(receiver, Arc::default(), Arc::<Notify>::default());
    let sink = Sink::start(store.clone());
    let reading = tokio::spawn(async move { binance::read(&mut receiver, &sink).await });
    let time = now();
    let send = |snapshot: bool, rows: Vec<Liquidation>| {
        let batch = Arc::new(LiquidationBatch { snapshot, rows });
        let sent = sender.send(Publication::new(RealtimeUpdate::Liquidations(batch)));
        assert!(sent.is_ok());
    };
    let old = liquidation("binance", "BTC", time - 60_000, 1.0);
    let new = liquidation("binance", "BTC", time, 1.0);
    send(true, vec![old.clone()]);
    until("the row from before", async || {
        (read(&store, "binance").await.len() == 1).then_some(())
    })
    .await;
    assert_eq!(spans(&store, &[binance::SOURCE]).await, []);
    send(false, vec![new.clone()]);
    until("the first stretch", async || {
        (spans(&store, &[binance::SOURCE]).await.len() == 1).then_some(())
    })
    .await;
    let lost = Publication::new(RealtimeUpdate::Error("lost".into()));
    assert!(sender.send(lost).is_ok());
    tokio::time::sleep(Duration::from_millis(20)).await;
    // The feed repeats what it holds to nobody, but if it did, once is enough.
    send(true, vec![old, new.clone()]);
    send(false, vec![new, liquidation("binance", "ETH", time, 3.0)]);
    until("the second stretch", async || {
        (spans(&store, &[binance::SOURCE]).await.len() == 2).then_some(())
    })
    .await;
    assert_eq!(read(&store, "binance").await.len(), 3);
    drop(sender);
    assert!(reading.await.unwrap());
    recorder.stop().await;
}

/// As Bitfinex sent them on 2026-12-27 and, for May 2020, on the same day.
#[test]
fn a_position_of_bitfinex_is_one_row_at_its_average_price() {
    let markets = LiquidationMarkets::of(
        Venue::Bitfinex,
        &[contract("tETCF0:USTF0", "ETC", "USDT", true)],
    );
    let row = |id: i64, time: i64, symbol: &str, amount: f64, flags: (i64, i64), price: Value| {
        json!([[
            "pos",
            id,
            time,
            null,
            symbol,
            amount,
            4.877139917053,
            null,
            flags.0,
            flags.1,
            null,
            price
        ]])
    };
    let etc = "tETCF0:USTF0";
    let answer = json!([
        row(
            196282653,
            1798308341329,
            etc,
            -179.60205199,
            (1, 1),
            json!(4.9501)
        ),
        row(
            196282653,
            1798308341327,
            etc,
            -195.184426,
            (1, 1),
            json!(4.9301)
        ),
        row(
            196282653,
            1798308341325,
            etc,
            -195.184426,
            (0, 1),
            Value::Null
        ),
        row(
            195709648,
            1797800925394,
            "tONDOF0:USTF0",
            94.06180089,
            (0, 0),
            json!(0.19175)
        ),
        row(
            195709648,
            1797800925392,
            "tONDOF0:USTF0",
            94.06180089,
            (0, 1),
            Value::Null
        ),
        row(
            195332472,
            1797800925391,
            "tTESTBTCF0:TESTUSDTF0",
            1.0,
            (0, 1),
            Value::Null
        ),
        // Its first row is further back.
        row(
            185666940,
            1797772187242,
            "tBTCF0:USTF0",
            2392.6,
            (1, 1),
            json!(46465)
        ),
        row(
            142655832,
            1589450926564,
            "tEOSBTC",
            600.0,
            (1, 1),
            json!(0.0002)
        ),
        row(
            142655832,
            1589450926562,
            "tEOSBTC",
            400.0,
            (1, 1),
            json!(0.0003)
        ),
        row(
            142655832,
            1589450926560,
            "tEOSBTC",
            1000.0,
            (0, 1),
            Value::Null
        ),
        row(
            141760440,
            1564826079180,
            "tLTCUSD",
            7125.0,
            (0, 0),
            Value::Null
        ),
    ]);
    let walk = bitfinex::Walk {
        positions: i64::MAX,
        rows: i64::MAX,
        until: 0,
    };
    let page = bitfinex::page(&answer, walk, &markets).unwrap();
    assert_eq!((page.reached, page.next), (None, None));
    let mut found = page.found;
    found.sort_by_key(|row| -row.time);
    assert_eq!(found.len(), 4);
    let price = (15.58237401 * 4.9301 + 179.60205199 * 4.9501) / 195.184426;
    assert_eq!(
        (found[0].key, found[0].time, found[0].side, found[0].amount),
        (196282653, 1798308341325, Some(1), Some(195.184426))
    );
    assert!((found[0].price.unwrap() - price).abs() < 1e-9);
    assert!((found[0].notional.unwrap() - price * 195.184426).abs() < 1e-6);
    assert_eq!(found[0].market.symbol.as_deref(), Some("ETC/USDT"));
    assert_eq!((found[1].price, found[1].side), (Some(0.19175), Some(-1)));
    // Not in the catalog any more: the row stays, without a value.
    assert_eq!(
        (found[2].notional, &found[2].market.market_id),
        (None, &None)
    );
    assert!((found[2].price.unwrap() - 0.00024).abs() < 1e-12);
    assert_eq!(found[3].price, None);
}

async fn serve(app: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    base
}

#[tokio::test]
async fn bitfinexs_past_and_news_meet_without_a_double_or_missing_position() {
    type Rows = Arc<Mutex<Vec<(i64, i64, Value)>>>;
    async fn hist(
        State(rows): State<Rows>,
        axum::extract::Query(query): axum::extract::Query<std::collections::HashMap<String, i64>>,
    ) -> Json<Value> {
        let rows = rows.lock();
        let found = rows
            .iter()
            .rev()
            .filter(|(time, _, _)| (query["start"]..=query["end"]).contains(time));
        let found = found.take(query["limit"] as usize - 9);
        Json(found.map(|(_, _, row)| row.clone()).collect())
    }
    let rows: Rows = Arc::default();
    let add = |id: i64, begin: i64, trades: i64| {
        let mut rows = rows.lock();
        let mut push = |time: i64, amount: i64, is_trade: i64, sold: i64, price: Value| {
            let row = json!([[
                "pos",
                id,
                time,
                null,
                "tBTCF0:USTF0",
                amount,
                1,
                null,
                is_trade,
                sold,
                null,
                price
            ]]);
            rows.push((time, id, row));
        };
        push(begin, 10, 0, 1, Value::Null);
        for n in 0..trades {
            push(begin + 2 + n * 9, 10 - n, 1, 1, json!(100));
        }
        push(begin + 2 + trades * 9, 10 - trades, 0, 0, json!(100));
        rows.sort_by_key(|(time, _, _)| *time);
    };
    let start = now();
    // Every 100 seconds a position of five rows, 25,000 rows in all.
    let count = 5_000;
    for id in 1..=count {
        add(id, start - id * 100_000, 3);
    }
    let folder = Folder::new();
    let (recorder, store) = database(&folder).await;
    let app = Router::new()
        .route("/hist", get(hist))
        .with_state(rows.clone());
    let reader = bitfinex::Reader {
        store: store.clone(),
        client: client().unwrap(),
        url: format!("{}/hist", serve(app).await),
    };
    let btc = contract("tBTCF0:USTF0", "BTC", "USDT", true);
    let markets = LiquidationMarkets::of(Venue::Bitfinex, &[btc]);
    let mut news = None;
    // Two pages of the past, then a time without a recorder in which more came
    // than a page holds.
    for _ in 0..3 {
        reader.step(&markets, &mut news).await.unwrap();
    }
    let away = 2 * DAY;
    let back = store.write(move |db| {
        db.execute("DELETE FROM liquidation WHERE time > ?1", [start - away])?;
        db.execute("UPDATE liquidation_span SET until = ?1", [start - away])
    });
    back.await.unwrap();
    let mut steps = 0;
    while spans(&store, &[bitfinex::SOURCE]).await[0].since > 1_564_272_000_000 {
        reader.step(&markets, &mut news).await.unwrap();
        steps += 1;
        assert!(steps < 100);
    }
    let found = read(&store, "bitfinex").await;
    let ids: HashSet<i64> = found.iter().map(|row| row.key).collect();
    assert_eq!((found.len(), ids.len()), (5_000, 5_000));
    assert!(found
        .iter()
        .all(|row| row.time == start - row.key * 100_000));
    assert!(found.iter().all(|row| row.notional == Some(1_000.0)));
    recorder.stop().await;
}

#[tokio::test]
async fn nados_differences_add_up_to_its_last_snapshot() {
    /// Every hundred seconds ten dollars, from the first snapshot on.
    const FIRST: i64 = 1_763_398_721;
    fn dollars(at: i64) -> i64 {
        (at - FIRST).div_euclid(100) * 10
    }
    async fn archive(Json(body): Json<Value>) -> Json<Value> {
        let interval = &body["market_snapshots"]["interval"];
        let step = interval["granularity"].as_i64().unwrap();
        let last: i64 = interval["max_time"].as_str().unwrap().parse().unwrap();
        let last = last.min(now() / 1_000);
        // The last one before each full step, and now and then one more than
        // was asked for.
        let count = interval["count"].as_i64().unwrap() + last / 300 % 2;
        assert!(count <= 21);
        let snapshots: Vec<_> = (0..count)
            .map(|n| {
                if n == 0 {
                    last - 6
                } else {
                    (last + 1).div_euclid(step) * step - n * step - 7
                }
            })
            .filter(|at| *at >= FIRST)
            .map(|at| {
                let amount = format!("{}000000000000000000", dollars(at));
                json!({"timestamp": at, "cumulative_liquidation_amounts": {"2": amount, "4": "0"}})
            })
            .collect();
        Json(json!({ "snapshots": snapshots }))
    }
    let folder = Folder::new();
    let (recorder, store) = database(&folder).await;
    let app = Router::new().route("/v1", axum::routing::post(archive));
    let reader = nado::Reader {
        store: store.clone(),
        client: client().unwrap(),
        url: format!("{}/v1", serve(app).await),
    };
    let markets = LiquidationMarkets::of(Venue::Nado, &[contract("2", "BTC", "USDT0", true)]);
    // It ran for 25 minutes and then stopped for longer than fine steps go.
    let begun = now().div_euclid(HOUR) * HOUR - 40 * HOUR;
    let odd = begun + 25 * MINUTE;
    let create = store.write(move |db| {
        for source in [nado::SOURCE, nado::FINE_SOURCE] {
            let span = Covered {
                since: begun,
                until: odd,
            };
            store::cover(db, source, span)?;
        }
        Ok(())
    });
    create.await.unwrap();
    let mut steps = 0;
    loop {
        reader.step(&markets).await.unwrap();
        steps += 1;
        assert!(steps < 1_000);
        let since = spans(&store, &[nado::SOURCE]).await[0].since;
        if since == 1_763_402_400_000 {
            break;
        }
    }
    let span = spans(&store, &[nado::SOURCE]).await[0];
    assert!(now() - span.until < 6 * MINUTE);
    let found = read(&store, "nado").await;
    let total: f64 = found.iter().map(|row| row.notional.unwrap()).sum();
    let first = dollars(1_763_402_400 - 7);
    let last = dollars(span.until / 1_000 - 7);
    // Nobody stored those 25 minutes here.
    let ran = dollars(odd / 1_000 - 7) - dollars(begun / 1_000 - 7);
    assert_eq!(total, (last - first - ran) as f64);
    assert!(found
        .iter()
        .all(|row| row.side.is_none() && row.amount.is_none()));
    // Hours, and five minutes since the last start.
    let fine = spans(&store, &[nado::FINE_SOURCE]).await;
    let fine = fine.last().unwrap();
    assert!(fine.since > begun && fine.until == span.until);
    recorder.stop().await;
}

#[tokio::test]
async fn the_route_answers_rows_gaps_and_refusals() {
    let folder = Folder::new();
    let (recorder, store) = database(&folder).await;
    let ids = ["bybit", "binance", "bitfinex", "nado", "hyperliquid"].map(String::from);
    let base = serve(router(recorder.clone(), ids.clone())).await;
    let ask = async |query: &str| {
        let url = format!("{base}/v1/liquidations?{query}");
        let response = reqwest::get(url).await.unwrap();
        let status = response.status().as_u16();
        (status, response.json::<Value>().await.unwrap())
    };
    let (status, body) = ask("exchange=bybit").await;
    assert_eq!(status, 200);
    assert_eq!(
        (&body["recordedSince"], &body["stale"], &body["rows"]),
        (&Value::Null, &json!(true), &json!([]))
    );

    let now = now();
    let rows: Vec<_> = (1..=10)
        .map(|n| liquidation("bybit", "HYPE", now - n * HOUR, n as f64))
        .chain([liquidation("bybit", "BTC", now - 90 * MINUTE, 1.0)])
        .collect();
    let span = |since, until| Covered { since, until };
    let long = span(now - 3 * DAY, now - 5 * HOUR);
    let recent = span(now - 4 * HOUR, now);
    let write = store.write(move |db| {
        store::save(db, &store::rows(&rows))?;
        for source in bybit::SOURCES {
            store::cover(db, source, long)?;
            store::cover(db, source, recent)?;
        }
        Ok(())
    });
    write.await.unwrap();
    let (_, body) = ask("exchange=bybit").await;
    assert_eq!(body["source"], "bybit");
    assert_eq!(
        (&body["fetchedAt"], &body["recordedSince"]),
        (&json!(now), &json!(now - 3 * DAY))
    );
    assert_eq!(
        (&body["stale"], &body["more"]),
        (&json!(false), &json!(false))
    );
    assert_eq!(body["partial"], true, "an hour of the day is missing");
    let rows = body["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 11);
    assert_eq!(
        rows[10],
        json!({
            "exchange": "bybit", "marketId": "[\"bybit\",\"perp\",\"linear\",null,\"HYPEUSDT\"]",
            "exchangeMarketId": "HYPEUSDT", "symbol": "HYPE/USDT", "kind": "liquidation",
            "side": "buy", "positionSide": "short", "price": 2.0, "priceType": "bankruptcy",
            "amount": 1.0, "amountUnit": "base", "amountCurrency": "HYPE",
            "notional": 2.0, "notionalCurrency": "USDT", "timestamp": now - HOUR, "id": null
        })
    );

    // The newest, and back from the oldest of them.
    let hype = "exchange=bybit&marketId=[%22bybit%22,%22perp%22,%22linear%22,null,%22HYPEUSDT%22]";
    let (_, body) = ask(&format!("{hype}&limit=3&since={}", now - 4 * HOUR)).await;
    let times = |body: &Value| -> Vec<i64> {
        let rows = body["rows"].as_array().unwrap().iter();
        rows.map(|row| (now - row["timestamp"].as_i64().unwrap()) / HOUR)
            .collect()
    };
    assert_eq!((times(&body), &body["more"]), (vec![3, 2, 1], &json!(true)));
    assert_eq!(body["partial"], false);
    let (_, body) = ask(&format!("{hype}&limit=3&until={}", now - 3 * HOUR + 1)).await;
    assert_eq!((times(&body), &body["more"]), (vec![5, 4, 3], &json!(true)));

    for (query, expected, code) in [
        ("exchange=hyperliquid", 501, "UNSUPPORTED_FEATURE"),
        ("exchange=nowhere", 422, "INVALID_EXCHANGE"),
        ("exchange=bybit&marketId=BTC", 400, "BAD_SYMBOL"),
        ("exchange=bybit&since=1", 400, "VALIDATION_ERROR"),
        ("exchange=bybit&limit=5001", 400, "VALIDATION_ERROR"),
        ("exchange=bybit&until=5", 400, "VALIDATION_ERROR"),
        ("exchange=bybit&unknown=1", 400, "VALIDATION_ERROR"),
        ("", 400, "VALIDATION_ERROR"),
    ] {
        let (status, body) = ask(query).await;
        assert_eq!((status, &body["code"]), (expected, &json!(code)), "{query}");
    }
    recorder.stop().await;

    let off = Recorder::start(RecorderConfig::default()).await;
    let base = serve(router(off, ids)).await;
    let response = reqwest::get(format!("{base}/v1/liquidations?exchange=nado"));
    let response = response.await.unwrap();
    assert_eq!(response.status().as_u16(), 503);
    assert_eq!(
        response.json::<Value>().await.unwrap()["code"],
        "RECORDER_OFF"
    );
}

#[tokio::test]
async fn liquidations_come_back_from_the_daily_backup() {
    let folder = Folder::new();
    let (recording, store) = database(&folder).await;
    let midnight = now().div_euclid(DAY) * DAY;
    // Two days ago is copied in any case; yesterday only from 00:10 on.
    let days = [midnight - 2 * DAY, midnight - DAY - 1, midnight - DAY];
    let write = store.write(move |db| {
        let rows = days.map(|time| liquidation("bybit", "HYPE", time, 1.0));
        store::save(db, &store::rows(&rows))?;
        let (since, until) = (days[0], midnight);
        store::cover(db, bybit::SOURCES[0], Covered { since, until })?;
        let before = days[0] / DAY - 1;
        db.execute(
            "UPDATE meta SET value = ?1 WHERE key = 'kept_day'",
            [before],
        )
    });
    write.await.unwrap();
    recording.stop().await;

    // The next start finds the days that ended meanwhile.
    let recording = recorder(&folder.0).await;
    let backups = folder.0.join("backup");
    let day = chrono::DateTime::from_timestamp_millis(days[0]).unwrap();
    let file = backups.join(format!("{}.sqlite", day.format("%Y-%m-%d")));
    // One file a minute, the newest first; a start counts as one.
    recording.figures().await.unwrap();
    recording.stop().await;
    if !file.exists() {
        let recording = recorder(&folder.0).await;
        recording.figures().await.unwrap();
        recording.stop().await;
    }
    assert!(file.exists());

    let other = Folder::new();
    recorder::restore(&other.0, &backups).unwrap();
    let (restored, store) = database(&other).await;
    let rows = read(&store, "bybit").await;
    assert!(rows.len() >= 2, "{rows:?}");
    assert_eq!((rows[0].time, rows[0].notional), (days[0], Some(2.0)));
    assert_eq!(rows[0].names.symbol.as_deref(), Some("HYPE/USDT"));
    assert_eq!(spans(&store, &["bybit/linear/0"]).await.len(), 1);
    restored.stop().await;
}

#[tokio::test]
async fn a_bucket_is_zero_only_where_somebody_was_reading() {
    let folder = Folder::new();
    let (recorder, store) = database(&folder).await;
    let day = now().div_euclid(DAY) * DAY - 2 * DAY;
    let at = move |hours: i64| day + hours * HOUR;
    let long = Liquidation {
        side: Some("sell".into()),
        ..liquidation("bybit", "HYPE", at(1) + 5, 3.0)
    };
    let rows = [
        long,
        liquidation("bybit", "HYPE", at(2) - 1, 1.0),
        // Three hours later the connection was gone for the end of the hour.
        liquidation("bybit", "HYPE", at(4) + 10, 2.0),
    ];
    let market_id = rows[0].market_id.clone().unwrap();
    let source = bybit::source_of(&market_id).unwrap();
    let write = store.write(move |db| {
        store::save(db, &store::rows(&rows))?;
        db.execute("UPDATE liquidation_market SET since = ?1", [at(0) + 1])?;
        let first = Covered {
            since: at(0) - 5 * HOUR,
            until: at(4) + 30 * MINUTE,
        };
        store::cover(db, source, first)?;
        let second = Covered {
            since: at(6),
            until: at(7) + 30 * MINUTE,
        };
        store::cover(db, source, second)
    });
    write.await.unwrap();
    let ask = async |step, from, until| {
        let span = Span { from, until, step };
        let found = buckets(&recorder, "bybit", &market_id, None, span).await;
        found.unwrap()
    };
    let found = ask(HOUR, at(-3), at(8)).await;
    assert_eq!(found.since, Some(at(0) + 1));
    assert!(found.partial && found.stale);
    let values: Vec<_> = found
        .buckets
        .iter()
        .map(|b| ((b.time - day) / HOUR, b.long, b.short, b.total, b.count))
        .collect();
    let zero = Some(0.0);
    let gap = |hour| (hour, None, None, None, None);
    assert_eq!(
        values,
        [
            // The socket was there, and the market from its second millisecond.
            (0, zero, zero, zero, Some(0)),
            (1, Some(6.0), Some(2.0), Some(8.0), Some(2)),
            (2, zero, zero, zero, Some(0)),
            (3, zero, zero, zero, Some(0)),
            // What was seen before the gap.
            (4, zero, Some(4.0), Some(4.0), Some(1)),
            gap(5),
            (6, zero, zero, zero, Some(0)),
            gap(7),
        ]
    );
    let found = ask(HOUR, at(1), at(4)).await;
    assert!(!found.partial);
    let found = ask(DAY, at(-24), at(24)).await;
    assert_eq!(
        (found.buckets.len(), found.buckets[0].total),
        (1, Some(12.0))
    );

    // Nobody asked for another market.
    let other = market_id.replace("HYPE", "DOGE");
    let span = Span {
        from: at(0),
        until: at(8),
        step: HOUR,
    };
    let found = buckets(&recorder, "bybit", &other, Some(1), span).await;
    let found = found.unwrap();
    assert_eq!((found.since, found.buckets.len()), (None, 0));
    recorder.stop().await;
}

#[tokio::test]
async fn nados_hours_are_not_shown_as_five_minutes() {
    let folder = Folder::new();
    let (recorder, store) = database(&folder).await;
    let end = now().div_euclid(HOUR) * HOUR;
    let begun = end - 3 * HOUR;
    let market_id = "[\"nado\",\"perp\",null,null,\"2\"]";
    let row = move |time: i64, key: i64, value: f64| store::Row {
        market: store::Names {
            exchange: "nado".into(),
            native_id: "2".into(),
            market_id: Some(market_id.into()),
            ..store::Names::default()
        },
        time,
        key,
        side: None,
        price: None,
        amount: None,
        notional: Some(value),
    };
    let write = store.write(move |db| {
        store::save(
            db,
            &[
                row(begun - 1_000, HOUR, 100.0),
                row(begun + 5 * MINUTE - 1_000, nado::FINE, 7.0),
            ],
        )?;
        let until = end;
        let all = Covered {
            since: begun - DAY,
            until,
        };
        store::cover(db, nado::SOURCE, all)?;
        let since = begun;
        store::cover(db, nado::FINE_SOURCE, Covered { since, until })
    });
    write.await.unwrap();
    let ask = async |step| {
        let span = Span {
            from: begun - HOUR,
            until: end,
            step,
        };
        let found = buckets(&recorder, "nado", market_id, None, span).await;
        found.unwrap().buckets
    };
    let hours: Vec<_> = ask(HOUR).await.iter().map(|b| b.total).collect();
    assert_eq!(hours, [Some(100.0), Some(7.0), Some(0.0), Some(0.0)]);
    let fine = ask(5 * MINUTE).await;
    assert_eq!((fine.len(), fine[0].time), (36, begun));
    assert_eq!((fine[0].total, fine[1].total), (Some(7.0), Some(0.0)));
    assert!(fine[0].long.is_none() && fine[0].count.is_none());
    recorder.stop().await;
}
