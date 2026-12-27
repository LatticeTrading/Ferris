//! `liquidations` over the stock Pro watchers against a local peer. Frames are
//! mainnet captures of 2026-12-09 (Binance `!forceOrder@arr`, Bybit
//! `allLiquidation.{symbol}`); nothing here reaches a venue.

use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use ccxt::types::Market;
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use serde_json::{json, Value};
use tokio::{
    net::TcpListener,
    sync::{broadcast, Notify},
    task::JoinHandle,
    time::timeout,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};

use super::super::{CatalogScope, Provider, ProviderConfig, Venue};
use crate::{
    exchanges::ccxt::{
        catalog::Catalog,
        live::{CatalogWatch, LiveHub, LINGER},
        owner::CatalogSnapshot,
        stream::{prepare_live, PreparedTopic},
    },
    models::Liquidation,
    realtime::{
        RealtimeChannel, RealtimeReceiver, RealtimeSubscription, RealtimeTopic, RealtimeUpdate,
        ALL_MARKETS,
    },
};

const WINDOW: Duration = Duration::from_secs(10);
const QUIET: Duration = Duration::from_millis(300);

/// A venue peer that outlives its connections: it records every client frame,
/// acknowledges (un)subscriptions and can drop the socket to force a reconnect.
pub(super) struct Peer {
    pub(super) url: String,
    pub(super) frames: Arc<Mutex<Vec<Value>>>,
    outgoing: broadcast::Sender<Value>,
    pub(super) drop_connection: Arc<Notify>,
    pub(super) connections: Arc<AtomicUsize>,
    pub(super) task: JoinHandle<()>,
}

impl Peer {
    pub(super) async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/ws", listener.local_addr().unwrap());
        let frames = Arc::new(Mutex::new(Vec::new()));
        let (outgoing, _) = broadcast::channel::<Value>(64);
        let drop_connection = Arc::new(Notify::new());
        let connections = Arc::new(AtomicUsize::new(0));
        let task = tokio::spawn({
            let (frames, outgoing, drop_connection, connections) = (
                frames.clone(),
                outgoing.clone(),
                drop_connection.clone(),
                connections.clone(),
            );
            async move {
                while let Ok((socket, _)) = listener.accept().await {
                    let Ok(mut socket) = accept_async(socket).await else {
                        continue;
                    };
                    let mut input = outgoing.subscribe();
                    connections.fetch_add(1, Ordering::SeqCst);
                    loop {
                        tokio::select! {
                            frame = socket.next() => match frame {
                                Some(Ok(Message::Text(text))) => {
                                    let request: Value = serde_json::from_str(&text).unwrap();
                                    let ack = if request["method"].is_string() {
                                        Some(json!({"id": request["id"], "result": null}))
                                    } else if matches!(request["op"].as_str(), Some("subscribe" | "unsubscribe")) {
                                        Some(json!({"op": request["op"], "success": true, "ret_msg": "",
                                            "conn_id": "fixture", "req_id": request["req_id"]}))
                                    } else {
                                        None
                                    };
                                    frames.lock().push(request);
                                    if let Some(ack) = ack {
                                        if socket.send(Message::Text(ack.to_string())).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                                Some(Ok(Message::Ping(data))) => { let _ = socket.send(Message::Pong(data)).await; }
                                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                                _ => {}
                            },
                            frame = input.recv() => match frame {
                                Ok(frame) => {
                                    if socket.send(Message::Text(frame.to_string())).await.is_err() {
                                        break;
                                    }
                                }
                                Err(_) => break,
                            },
                            _ = drop_connection.notified() => {
                                let _ = socket.close(None).await;
                                break;
                            }
                        }
                    }
                    connections.fetch_sub(1, Ordering::SeqCst);
                }
            }
        });
        Self {
            url,
            frames,
            outgoing,
            drop_connection,
            connections,
            task,
        }
    }

    pub(super) fn send(&self, frame: Value) {
        self.outgoing.send(frame).expect("a connected client");
    }

    /// Topics named by the client frames matching `op` (Bybit `args`, Binance `params`).
    pub(super) fn topics(&self, op: &str) -> Vec<String> {
        self.frames
            .lock()
            .iter()
            .filter(|frame| frame["op"] == op || frame["method"] == op)
            .flat_map(|frame| {
                frame["args"]
                    .as_array()
                    .or(frame["params"].as_array())
                    .cloned()
                    .unwrap_or_default()
            })
            .filter_map(|topic| topic.as_str().map(str::to_string))
            .collect()
    }

    pub(super) async fn until(&self, label: &str, ready: impl Fn(&Peer) -> bool) {
        timeout(WINDOW, async {
            while !ready(self) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("peer never observed: {label}"));
    }
}

pub(super) fn contract(id: &str, symbol: &str, base: &str, inverse: bool) -> Value {
    json!({
        "id": id, "symbol": symbol, "base": base, "quote": if inverse { "USD" } else { "USDT" },
        "settle": if inverse { base } else { "USDT" },
        "type": "swap", "spot": false, "swap": true, "future": false, "option": false,
        "active": true, "contract": true, "linear": !inverse, "inverse": inverse,
        "contractSize": if inverse { 100 } else { 1 },
        "precision": {"amount": 0.001, "price": 0.1}, "limits": {"amount": {"min": 0.001}},
        "info": {"symbol": id, "contractType": "PERPETUAL", "settleCoin": "USDT",
            "marginAsset": "USDT", "contractSize": if inverse { json!(100) } else { Value::Null }}
    })
}

pub(super) struct Fixture {
    venue: Venue,
    pub(super) config: ProviderConfig,
    catalog: Arc<CatalogSnapshot>,
    provider: Provider,
    pub(super) hub: LiveHub,
}

impl Fixture {
    pub(super) fn new(venue: Venue, url: &str, markets: Vec<Value>) -> Self {
        let scope = CatalogScope::Linear;
        let ws = match venue {
            Venue::Binance => json!({"linear": url}),
            Venue::Aster => json!({"public": {"swap": url, "spot": url}}),
            _ => json!({"public": {"linear": url}}),
        };
        let config = ProviderConfig {
            value: json!({
                "enableRateLimit": true, "urls": {"api": {"ws": ws}},
                "options": {"defaultType": "swap", "defaultSubType": "linear"}
            }),
            catalog_ttl: Duration::from_secs(30),
            throttle: Default::default(),
            snapshots: Default::default(),
        };
        let catalog = Arc::new(CatalogSnapshot {
            venue,
            scope,
            received_at: tokio::time::Instant::now(),
            timestamp: 1,
            generation: 1,
            catalog: Catalog::from_markets(
                venue,
                markets
                    .iter()
                    .map(|market| Market::from_value(ccxt::Value::from_json(market)))
                    .collect(),
                ccxt::runtime::TICK_SIZE,
            )
            .unwrap(),
        });
        Self {
            venue,
            provider: Provider::new(venue, scope, &config),
            config,
            catalog,
            hub: LiveHub::new(LINGER),
        }
    }

    pub(super) async fn prepare(
        &self,
        channel: RealtimeChannel,
        symbol: &str,
    ) -> Result<PreparedTopic, crate::exchanges::traits::ExchangeError> {
        self.prepare_with(channel, symbol, json!({})).await
    }

    pub(super) async fn prepare_with(
        &self,
        channel: RealtimeChannel,
        symbol: &str,
        params: Value,
    ) -> Result<PreparedTopic, crate::exchanges::traits::ExchangeError> {
        let mut prepared = prepare_live(
            self.venue,
            channel,
            RealtimeTopic {
                exchange: self.venue.public_id().into(),
                symbol: symbol.into(),
                params,
            },
            self.catalog.clone(),
            &self.provider,
            &self.config,
        )
        .await?;
        if symbol == ALL_MARKETS {
            // The owner attaches the shared catalog cell to an all-market plan.
            Arc::get_mut(&mut prepared.spec).unwrap().catalog =
                Some(Arc::new(CatalogWatch::new(self.catalog.clone())));
        }
        Ok(prepared)
    }

    async fn subscribe(&self, channel: RealtimeChannel, symbol: &str) -> RealtimeSubscription {
        let prepared = self.prepare(channel, symbol).await.unwrap();
        self.hub.subscribe(prepared).await.unwrap()
    }
}

pub(super) async fn next(receiver: &mut RealtimeReceiver) -> RealtimeUpdate {
    timeout(WINDOW, receiver.recv())
        .await
        .expect("an update within the window")
        .expect("an open feed")
}

async fn batch(receiver: &mut RealtimeReceiver, snapshot: bool) -> Vec<Liquidation> {
    match next(receiver).await {
        RealtimeUpdate::Liquidations(batch) => {
            assert_eq!(batch.snapshot, snapshot, "{batch:?}");
            batch.rows.clone()
        }
        RealtimeUpdate::Error(error) => panic!("unexpected source error: {error}"),
        _ => panic!("a liquidations viewer received another channel's update"),
    }
}

pub(super) async fn quiet(receiver: &mut RealtimeReceiver, label: &str) {
    assert!(
        timeout(QUIET, receiver.recv()).await.is_err(),
        "unexpected update: {label}"
    );
}

fn bybit_frame(symbol: &str, rows: Value) -> Value {
    json!({"topic": format!("allLiquidation.{symbol}"), "type": "snapshot",
        "ts": 1_796_854_299_327u64, "data": rows})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bybit_topics_share_one_connection_keep_every_row_and_retire_without_a_restart() {
    let peer = Peer::start().await;
    let fixture = Fixture::new(
        Venue::Bybit,
        &peer.url,
        vec![
            contract("ETHUSDT", "ETH/USDT:USDT", "ETH", false),
            contract("BTCUSDT", "BTC/USDT:USDT", "BTC", false),
        ],
    );

    let mut first = fixture
        .subscribe(RealtimeChannel::Liquidations, "ETH/USDT:USDT")
        .await;
    assert_eq!(first.topic.symbol, "ETH/USDT:USDT");
    // A new topic retains nothing: the snapshot is present and empty.
    assert_eq!(batch(&mut first.receiver, true).await, vec![]);
    peer.until("the liquidation topic", |peer| {
        peer.topics("subscribe") == ["allLiquidation.ETHUSDT"]
    })
    .await;

    // One frame, two liquidations. Stock settles the awaited hash with the
    // last row only; both must arrive, oldest first.
    peer.send(bybit_frame(
        "ETHUSDT",
        json!([
            {"T": 1_796_854_299_083u64, "s": "ETHUSDT", "S": "Sell", "v": "0.36", "p": "1511.94"},
            {"T": 1_796_854_299_271u64, "s": "ETHUSDT", "S": "Buy", "v": "0.03", "p": "1512.01"}
        ]),
    ));
    let rows = batch(&mut first.receiver, false).await;
    assert_eq!(
        serde_json::to_value(&rows).unwrap(),
        json!([
            {
                "exchange": "bybit", "marketId": "[\"bybit\",\"perp\",\"linear\",null,\"ETHUSDT\"]",
                "exchangeMarketId": "ETHUSDT", "symbol": "ETH/USDT", "kind": "liquidation",
                // `S` is the position side: a liquidated short is bought back.
                "side": "buy", "positionSide": "short",
                "price": 1511.94, "priceType": "bankruptcy",
                "amount": 0.36, "amountUnit": "base", "amountCurrency": "ETH",
                "notional": 0.36 * 1511.94, "notionalCurrency": "USDT",
                "timestamp": 1_796_854_299_083u64, "datetime": "2026-12-09T22:11:39.083Z",
                "id": null,
                "info": {"T": 1_796_854_299_083u64, "s": "ETHUSDT", "S": "Sell", "v": "0.36", "p": "1511.94"}
            },
            {
                "exchange": "bybit", "marketId": "[\"bybit\",\"perp\",\"linear\",null,\"ETHUSDT\"]",
                "exchangeMarketId": "ETHUSDT", "symbol": "ETH/USDT", "kind": "liquidation",
                "side": "sell", "positionSide": "long",
                "price": 1512.01, "priceType": "bankruptcy",
                "amount": 0.03, "amountUnit": "base", "amountCurrency": "ETH",
                "notional": 0.03 * 1512.01, "notionalCurrency": "USDT",
                "timestamp": 1_796_854_299_271u64, "datetime": "2026-12-09T22:11:39.271Z",
                "id": null,
                "info": {"T": 1_796_854_299_271u64, "s": "ETHUSDT", "S": "Buy", "v": "0.03", "p": "1512.01"}
            }
        ])
    );

    // A late joiner shares the upstream topic and starts from the retained
    // rows; the existing viewer is not replayed to.
    let mut late = fixture
        .subscribe(RealtimeChannel::Liquidations, "ETHUSDT")
        .await;
    assert_eq!(batch(&mut late.receiver, true).await, rows);
    quiet(
        &mut first.receiver,
        "a late joiner replayed to an existing viewer",
    )
    .await;
    assert_eq!(peer.topics("subscribe"), ["allLiquidation.ETHUSDT"]);

    // Trades and a second market's liquidations ride the same connection.
    let mut trades = fixture
        .subscribe(RealtimeChannel::Trades, "BTC/USDT:USDT")
        .await;
    let mut btc = fixture
        .subscribe(RealtimeChannel::Liquidations, "BTC/USDT:USDT")
        .await;
    assert_eq!(batch(&mut btc.receiver, true).await, vec![]);
    peer.until("three topics on one socket", |peer| {
        peer.topics("subscribe").len() == 3 && peer.connections.load(Ordering::SeqCst) == 1
    })
    .await;
    for id in [1u64, 2] {
        peer.send(json!({"topic": "publicTrade.BTCUSDT", "type": "snapshot", "ts": 1_796_854_300_000u64 + id,
            "data": [{"T": 1_796_854_300_000u64 + id, "s": "BTCUSDT", "S": "Buy", "v": "0.2", "p": "50000",
                "i": id.to_string(), "BT": false}]}));
        let RealtimeUpdate::Trades(rows) = next(&mut trades.receiver).await else {
            panic!("a trades viewer received another channel's update");
        };
        assert_eq!(rows[0].id.as_deref(), Some(id.to_string().as_str()));
        assert_eq!(rows[0].forced, None);
    }
    // Unrelated frames never republish a liquidation, and rows stay with
    // their own market.
    quiet(
        &mut first.receiver,
        "a trade frame republished liquidations",
    )
    .await;
    peer.send(bybit_frame(
        "BTCUSDT",
        json!([{"T": 1_796_854_017_330u64, "s": "BTCUSDT", "S": "Sell", "v": "0.169", "p": "50245.90"}]),
    ));
    let rows = batch(&mut btc.receiver, false).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].exchange_market_id, "BTCUSDT");
    assert_eq!(rows[0].amount_currency.as_deref(), Some("BTC"));
    quiet(&mut first.receiver, "another market's liquidation").await;
    quiet(&mut late.receiver, "another market's liquidation").await;

    // Removing one of two viewers keeps the topic; removing the last retires
    // exactly that topic with stock's topic unwatch. Nothing else restarts.
    drop(first);
    peer.send(bybit_frame(
        "ETHUSDT",
        json!([{"T": 1_796_854_045_371u64, "s": "ETHUSDT", "S": "Sell", "v": "0.03", "p": "1510.14"}]),
    ));
    assert_eq!(batch(&mut late.receiver, false).await.len(), 1);
    assert!(peer.topics("unsubscribe").is_empty());
    drop(late);
    peer.until("the retired topic", |peer| {
        peer.topics("unsubscribe") == ["allLiquidation.ETHUSDT"]
    })
    .await;
    peer.send(
        json!({"topic": "publicTrade.BTCUSDT", "type": "snapshot", "ts": 1_796_854_300_009u64,
        "data": [{"T": 1_796_854_300_009u64, "s": "BTCUSDT", "S": "Sell", "v": "0.1", "p": "50001",
            "i": "9", "BT": false}]}),
    );
    let RealtimeUpdate::Trades(rows) = next(&mut trades.receiver).await else {
        panic!("the shared stream restarted when a liquidation topic retired");
    };
    assert_eq!(rows[0].id.as_deref(), Some("9"));
    assert_eq!(peer.connections.load(Ordering::SeqCst), 1);

    // A new generation of the retired topic starts empty: no durable history.
    let mut again = fixture
        .subscribe(RealtimeChannel::Liquidations, "ETH/USDT:USDT")
        .await;
    assert_eq!(batch(&mut again.receiver, true).await, vec![]);

    drop((again, btc, trades));
    fixture.hub.shutdown().await.unwrap();
    peer.task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bybit_rows_beyond_the_stock_cache_are_reported_as_lag_on_a_connection_that_stays_up() {
    let peer = Peer::start().await;
    let fixture = Fixture::new(
        Venue::Bybit,
        &peer.url,
        vec![
            contract("ETHUSDT", "ETH/USDT:USDT", "ETH", false),
            contract("BTCUSDT", "BTC/USDT:USDT", "BTC", false),
        ],
    );
    let mut trades = fixture
        .subscribe(RealtimeChannel::Trades, "BTC/USDT:USDT")
        .await;
    let mut viewer = fixture
        .subscribe(RealtimeChannel::Liquidations, "ETH/USDT:USDT")
        .await;
    assert_eq!(batch(&mut viewer.receiver, true).await, vec![]);
    let mut other = fixture
        .subscribe(RealtimeChannel::Liquidations, "BTC/USDT:USDT")
        .await;
    assert_eq!(batch(&mut other.receiver, true).await, vec![]);
    peer.until("both channels on one socket", |peer| {
        peer.topics("subscribe").len() == 3 && peer.connections.load(Ordering::SeqCst) == 1
    })
    .await;

    // One frame with more rows than stock's 1,000-row cache: the three oldest
    // are evicted before Ferris can read them.
    const FIRST: u64 = 1_796_854_300_000;
    let rows: Vec<Value> = (0..1_003u64)
        .map(|n| json!({"T": FIRST + n, "s": "ETHUSDT", "S": "Sell", "v": "0.01", "p": "1500"}))
        .collect();
    peer.send(bybit_frame("ETHUSDT", json!(rows)));

    // The loss is announced first, as a count, and the surviving rows follow
    // in order. It is not a source error.
    let RealtimeUpdate::LiquidationsDropped(lost) = next(&mut viewer.receiver).await else {
        panic!("the evicted rows must be reported before the survivors");
    };
    assert_eq!(lost, 3);
    let delivered = batch(&mut viewer.receiver, false).await;
    assert_eq!(delivered.len(), 1_000);
    assert_eq!(delivered[0].timestamp, Some(FIRST + 3));
    assert_eq!(delivered[999].timestamp, Some(FIRST + 1_002));
    // The stock cache does not say whose rows it evicted: the URL's other
    // liquidation topic is told too, and receives no rows that are not its own.
    let RealtimeUpdate::LiquidationsDropped(lost) = next(&mut other.receiver).await else {
        panic!("every liquidation topic of the connection is told about the loss");
    };
    assert_eq!(lost, 3);
    quiet(&mut other.receiver, "another market's liquidations").await;

    // Trades on the same socket saw neither an error nor a reconnect.
    peer.send(json!({"topic": "publicTrade.BTCUSDT", "type": "snapshot", "ts": FIRST,
        "data": [{"T": FIRST, "s": "BTCUSDT", "S": "Buy", "v": "0.2", "p": "50000", "i": "1", "BT": false}]}));
    let RealtimeUpdate::Trades(rows) = next(&mut trades.receiver).await else {
        panic!("a liquidation overflow disturbed the trades feed of the shared connection");
    };
    assert_eq!(rows[0].id.as_deref(), Some("1"));
    assert_eq!(peer.connections.load(Ordering::SeqCst), 1);
    assert_eq!(
        peer.topics("subscribe").len(),
        3,
        "nothing was resubscribed"
    );

    // A late joiner gets the newest retained rows, and no stale loss notice.
    let mut late = fixture
        .subscribe(RealtimeChannel::Liquidations, "ETH/USDT:USDT")
        .await;
    let retained = batch(&mut late.receiver, true).await;
    assert_eq!(retained.len(), 100);
    assert_eq!(retained[99].timestamp, Some(FIRST + 1_002));
    quiet(&mut late.receiver, "a loss before this viewer joined").await;

    drop((viewer, other, late, trades));
    fixture.hub.shutdown().await.unwrap();
    peer.task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bybit_reconnect_resubscribes_and_keeps_the_retained_rows() {
    let peer = Peer::start().await;
    let fixture = Fixture::new(
        Venue::Bybit,
        &peer.url,
        vec![contract("BTCUSDT", "BTC/USDT:USDT", "BTC", false)],
    );
    let mut viewer = fixture
        .subscribe(RealtimeChannel::Liquidations, "BTC/USDT:USDT")
        .await;
    assert_eq!(batch(&mut viewer.receiver, true).await, vec![]);
    peer.until("the first subscription", |peer| {
        peer.topics("subscribe").len() == 1
    })
    .await;
    peer.send(bybit_frame(
        "BTCUSDT",
        json!([{"T": 1_796_854_017_330u64, "s": "BTCUSDT", "S": "Sell", "v": "0.169", "p": "50245.90"}]),
    ));
    let before = batch(&mut viewer.receiver, false).await;

    // The venue drops the socket: the viewer learns that continuity was lost,
    // and the same topic is subscribed again on a new connection.
    peer.drop_connection.notify_one();
    let RealtimeUpdate::Error(_) = next(&mut viewer.receiver).await else {
        panic!("a lost upstream connection must surface as a source error");
    };
    peer.until("the resubscription", |peer| {
        peer.topics("subscribe") == ["allLiquidation.BTCUSDT", "allLiquidation.BTCUSDT"]
            && peer.connections.load(Ordering::SeqCst) == 1
    })
    .await;
    peer.send(bybit_frame(
        "BTCUSDT",
        json!([{"T": 1_796_854_027_686u64, "s": "BTCUSDT", "S": "Sell", "v": "0.124", "p": "50303.10"}]),
    ));
    let after = batch(&mut viewer.receiver, false).await;
    assert_eq!(after[0].timestamp, Some(1_796_854_027_686));

    // Events before the reconnect are still true: a joiner gets both.
    let mut late = fixture
        .subscribe(RealtimeChannel::Liquidations, "BTC/USDT:USDT")
        .await;
    assert_eq!(
        batch(&mut late.receiver, true).await,
        [before, after].concat()
    );

    drop((viewer, late));
    fixture.hub.shutdown().await.unwrap();
    peer.task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn binance_all_market_stream_is_one_subscription_resolved_through_the_catalog() {
    let peer = Peer::start().await;
    let fixture = Fixture::new(
        Venue::Binance,
        &peer.url,
        vec![
            contract("RIFUSDT", "RIF/USDT:USDT", "RIF", false),
            contract("SOXLUSDT", "SOXL/USDT:USDT", "SOXL", false),
        ],
    );
    // The stream has no per-market form here: a symbol is rejected, not
    // silently widened to every market.
    let error = fixture
        .prepare(RealtimeChannel::Liquidations, "RIF/USDT:USDT")
        .await
        .err()
        .expect("a symbol on the all-market stream is rejected");
    assert!(error.to_string().contains("omit `symbol`"), "{error}");

    let mut first = fixture
        .subscribe(RealtimeChannel::Liquidations, ALL_MARKETS)
        .await;
    assert_eq!(first.topic.symbol, "*");
    assert_eq!(batch(&mut first.receiver, true).await, vec![]);
    peer.until("the all-market subscription", |peer| {
        peer.topics("SUBSCRIBE") == ["!forceOrder@arr"]
    })
    .await;

    let force_order =
        |order: Value| json!({"e": "forceOrder", "E": 1_796_854_193_091u64, "o": order});
    // `z` (filled) and `ap` (average price), not stock's `l` (last fill).
    peer.send(force_order(
        json!({"s": "RIFUSDT", "S": "BUY", "o": "LIMIT", "f": "IOC", "q": "7300",
        "p": "0.0393400", "ap": "0.0389621", "X": "FILLED", "l": "717", "z": "7300",
        "T": 1_796_854_204_265u64, "ps": "RIFUSDT", "st": 1}),
    ));
    let rows = batch(&mut first.receiver, false).await;
    assert_eq!(
        serde_json::to_value(&rows).unwrap(),
        json!([{
            "exchange": "binance", "marketId": "[\"binance\",\"perp\",null,null,\"RIFUSDT\"]",
            "exchangeMarketId": "RIFUSDT", "symbol": "RIF/USDT", "kind": "liquidation",
            "side": "buy", "positionSide": "short",
            "price": 0.0389621, "priceType": "averageFill",
            "amount": 7300.0, "amountUnit": "base", "amountCurrency": "RIF",
            "notional": 7300.0 * 0.0389621, "notionalCurrency": "USDT",
            "timestamp": 1_796_854_204_265u64, "datetime": "2026-12-09T22:10:04.265Z", "id": null,
            "info": {"s": "RIFUSDT", "S": "BUY", "o": "LIMIT", "f": "IOC", "q": "7300",
                "p": "0.0393400", "ap": "0.0389621", "X": "FILLED", "l": "717", "z": "7300",
                "T": 1_796_854_204_265u64, "ps": "RIFUSDT", "st": 1}
        }])
    );

    // A second viewer shares the single upstream subscription.
    let mut second = fixture
        .subscribe(RealtimeChannel::Liquidations, ALL_MARKETS)
        .await;
    assert_eq!(batch(&mut second.receiver, true).await, rows);
    assert_eq!(peer.topics("SUBSCRIBE"), ["!forceOrder@arr"]);

    // Another market, a market the catalog does not know, and an order with
    // nothing filled.
    peer.send(force_order(
        json!({"s": "SOXLUSDT", "S": "SELL", "o": "LIMIT", "f": "IOC", "q": "35.03",
        "p": "37.34000", "ap": "37.04000", "X": "FILLED", "l": "35.03", "z": "35.03",
        "T": 1_796_854_202_634u64, "ps": "SOXLUSDT", "st": 1}),
    ));
    peer.send(force_order(
        json!({"s": "NEWUSDT", "S": "SELL", "o": "LIMIT", "f": "IOC", "q": "5",
        "p": "2.00", "ap": "1.99", "X": "FILLED", "l": "5", "z": "5",
        "T": 1_796_854_202_700u64, "ps": "NEWUSDT", "st": 1}),
    ));
    peer.send(force_order(
        json!({"s": "RIFUSDT", "S": "SELL", "o": "LIMIT", "f": "IOC", "q": "10",
        "p": "0.03", "ap": "0", "X": "NEW", "l": "0", "z": "0",
        "T": 1_796_854_202_800u64, "ps": "RIFUSDT", "st": 1}),
    ));
    for receiver in [&mut first.receiver, &mut second.receiver] {
        let known = batch(receiver, false).await;
        assert_eq!(known[0].symbol.as_deref(), Some("SOXL/USDT"));
        assert_eq!(known[0].position_side.as_deref(), Some("long"));
        // Identity and unit are unknown, so nothing is derived from them.
        let unknown = batch(receiver, false).await;
        assert_eq!(
            serde_json::to_value(&unknown).unwrap()[0],
            json!({
                "exchange": "binance", "marketId": null, "exchangeMarketId": "NEWUSDT",
                "symbol": null, "kind": "liquidation", "side": "sell", "positionSide": "long",
                "price": 1.99, "priceType": "averageFill", "amount": 5.0,
                "amountUnit": "unknown", "amountCurrency": null,
                "notional": null, "notionalCurrency": null,
                "timestamp": 1_796_854_202_700u64, "datetime": "2026-12-09T22:10:02.700Z",
                "id": null,
                "info": {"s": "NEWUSDT", "S": "SELL", "o": "LIMIT", "f": "IOC", "q": "5",
                    "p": "2.00", "ap": "1.99", "X": "FILLED", "l": "5", "z": "5",
                    "T": 1_796_854_202_700u64, "ps": "NEWUSDT", "st": 1}
            })
        );
        quiet(receiver, "an unfilled order published as a liquidation").await;
    }

    // The stream owns its connection: the last viewer leaving closes it.
    drop(first);
    assert_eq!(peer.connections.load(Ordering::SeqCst), 1);
    drop(second);
    peer.until("the closed connection", |peer| {
        peer.connections.load(Ordering::SeqCst) == 0
    })
    .await;

    fixture.hub.shutdown().await.unwrap();
    peer.task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_per_market_venue_rejects_the_all_market_topic_before_any_subscription() {
    let peer = Peer::start().await;
    let fixture = Fixture::new(
        Venue::Bybit,
        &peer.url,
        vec![contract("BTCUSDT", "BTC/USDT:USDT", "BTC", false)],
    );
    let error = fixture
        .prepare(RealtimeChannel::Liquidations, ALL_MARKETS)
        .await
        .err()
        .expect("Bybit has no all-market stream");
    assert!(
        error.to_string().contains("`symbol` is required"),
        "{error}"
    );
    assert!(peer.frames.lock().is_empty());
    peer.task.abort();
}
