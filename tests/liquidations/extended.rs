//! Extended flags its public prints (`tT`). One shared `publicTrades` stream
//! serves both the `trades` and the `liquidations` channel; REST trades carry
//! the same marker.

use std::{sync::Arc, time::Duration};

use axum::{
    extract::{
        ws::{Message as AxumWsMessage, WebSocketUpgrade},
        State,
    },
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use ferris_market_data_backend::{
    config::Config,
    exchanges::{
        ccxt::{CcxtExchange, CcxtService, Venue},
        registry::ExchangeRegistry,
    },
    realtime::RealtimeService,
    web::{self, AppState},
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::{
    net::TcpListener,
    sync::{broadcast, oneshot, watch},
    task::JoinHandle,
    time::timeout,
};
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};

const WINDOW: Duration = Duration::from_secs(15);
const QUIET: Duration = Duration::from_millis(300);

pub(super) type Client = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

#[derive(Clone)]
struct Venue_ {
    frames: broadcast::Sender<Value>,
    drop_connections: broadcast::Sender<()>,
    connected: watch::Sender<usize>,
    /// Every upstream websocket upgrade this fixture accepted.
    accepted: watch::Sender<usize>,
}

fn print(id: u64, kind: &str, side: &str, price: &str, quantity: &str) -> Value {
    json!({"i": id, "m": "BTC-USD", "S": side, "tT": kind,
        "T": 1_796_853_930_000u64 + id, "p": price, "q": quantity})
}

async fn stream(ws: WebSocketUpgrade, State(venue): State<Venue_>) -> impl IntoResponse {
    ws.on_upgrade(move |mut socket| async move {
        let mut frames = venue.frames.subscribe();
        let mut dropped = venue.drop_connections.subscribe();
        venue.accepted.send_modify(|count| *count += 1);
        venue.connected.send_modify(|count| *count += 1);
        loop {
            tokio::select! {
                frame = frames.recv() => match frame {
                    Ok(frame) => {
                        if socket.send(AxumWsMessage::Text(frame.to_string())).await.is_err() { break; }
                    }
                    Err(_) => break,
                },
                _ = dropped.recv() => break,
                frame = socket.recv() => match frame {
                    Some(Ok(AxumWsMessage::Close(_))) | Some(Err(_)) | None => break,
                    _ => {}
                },
            }
        }
        venue.connected.send_modify(|count| *count -= 1);
    })
}

pub(super) fn config(bind: &str) -> Config {
    Config {
        host: "127.0.0.1".into(),
        port: 0,
        hyperliquid_base_url: "http://127.0.0.1:1".into(),
        hyperliquid_catalog_ttl_ms: 30_000,
        extended_rest_base_url: format!("http://{bind}/api/v1"),
        extended_ws_url: format!("ws://{bind}/stream"),
        lighter_rest_base_url: "http://127.0.0.1:1".into(),
        lighter_ws_url: "ws://127.0.0.1:1".into(),
        binance_base_url: "http://127.0.0.1:1".into(),
        bybit_base_url: "http://127.0.0.1:1".into(),
        aster_base_url: "http://127.0.0.1:1".into(),
        apex_rest_base_url: "http://127.0.0.1:1/api".into(),
        apex_ws_url: "ws://127.0.0.1:1".into(),
        bitfinex_rest_base_url: "http://127.0.0.1:1".into(),
        bitfinex_ws_url: "ws://127.0.0.1:1".into(),
        kucoin_rest_base_url: "http://127.0.0.1:1".into(),
        kucoin_futures_rest_base_url: "http://127.0.0.1:1".into(),
        kucoin_ws_url: "ws://127.0.0.1:1".into(),
        kucoin_futures_ws_url: "ws://127.0.0.1:1".into(),
        nado_gateway_base_url: "http://127.0.0.1:1".into(),
        nado_archive_base_url: "http://127.0.0.1:1".into(),
        nado_ws_url: "ws://127.0.0.1:1".into(),
        request_timeout_ms: 5_000,
    }
}

pub(super) async fn serve(app: Router) -> (String, oneshot::Sender<()>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bind = listener.local_addr().unwrap().to_string();
    let (stop, stopped) = oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    (bind, stop, task)
}

pub(super) async fn send(client: &mut Client, command: Value) {
    client
        .send(Message::Text(command.to_string()))
        .await
        .unwrap();
}

pub(super) async fn next(client: &mut Client) -> Value {
    timeout(WINDOW, async {
        loop {
            match client.next().await.expect("an open client socket").unwrap() {
                Message::Text(text) => return serde_json::from_str::<Value>(&text).unwrap(),
                Message::Ping(payload) => client.send(Message::Pong(payload)).await.unwrap(),
                _ => {}
            }
        }
    })
    .await
    .expect("a frame within the window")
}

async fn quiet(client: &mut Client, label: &str) {
    assert!(
        timeout(QUIET, client.next()).await.is_err(),
        "unexpected frame: {label}"
    );
}

fn command(op: &str, channel: &str) -> Value {
    json!({"op": op, "channel": channel, "exchange": "extended", "symbol": "BTC-USD"})
}

fn ids(rows: &Value) -> Vec<&str> {
    rows.as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn extended_liquidations_share_the_trades_stream_over_the_public_contract() {
    let (frames, _) = broadcast::channel(64);
    let (drop_connections, _) = broadcast::channel(4);
    let (connected, mut connections) = watch::channel(0usize);
    let (accepted, accepts) = watch::channel(0usize);
    let venue = Venue_ {
        frames,
        drop_connections,
        connected,
        accepted,
    };
    let rest_prints = json!({"status": "OK", "data": [
        print(1, "TRADE", "BUY", "49960", "0.2"),
        print(2, "LIQUIDATION", "SELL", "49961", "0.00165"),
        print(3, "DELEVERAGE", "BUY", "49962", "0.5"),
    ]});
    let upstream = Router::new()
        .route("/api/v1/info/assets", get(|| async { Json(json!({"status":"OK","data":[
            {"id":1,"name":"USD","symbol":"USD","precision":6,"isActive":true,"type":"SPOT"}
        ]})) }))
        .route("/api/v1/info/markets", get(|| async { Json(json!({"status":"OK","data":[{
            "name":"BTC-USD","assetName":"BTC","collateralAssetName":"USD","status":"ACTIVE","active":true,"isRfq":false,
            "tradingConfig":{"minOrderSize":"0.0001","minOrderSizeChange":"0.00001","minPriceChange":"1"}
        }]})) }))
        .route(
            "/api/v1/info/markets/:market/trades",
            get(move || {
                let prints = rest_prints.clone();
                async move { Json(prints) }
            }),
        )
        .route("/stream/publicTrades/:market", get(stream))
        .with_state(venue.clone());
    let (bind, upstream_stop, upstream_task) = serve(upstream).await;

    let ccxt = CcxtService::start(&config(&bind)).unwrap();
    let mut registry = ExchangeRegistry::new();
    for exchange in Venue::ALL {
        registry.register(Arc::new(CcxtExchange::new(exchange, ccxt.clone())));
    }
    let state = AppState::new(Arc::new(registry), RealtimeService::new(ccxt.clone()));
    let app = Router::new()
        .route("/v1/ws", get(web::trades_stream_ws))
        .route("/v1/fetchTrades", post(web::fetch_trades))
        .route("/v1/capabilities", get(web::capabilities))
        .with_state(state.clone());
    let (base, stop, task) = serve(app).await;
    let connect = || async { connect_async(format!("ws://{base}/v1/ws")).await.unwrap().0 };

    // --- One socket, both channels, one upstream stream. -------------------
    let mut first = connect().await;
    send(&mut first, command("subscribe", "trades")).await;
    let trades_ack = next(&mut first).await;
    assert_eq!(trades_ack["type"], "subscribed", "{trades_ack}");
    send(&mut first, command("subscribe", "liquidations")).await;
    let ack = next(&mut first).await;
    assert_eq!(ack["type"], "subscribed", "{ack}");
    let topic = ack["topic"].clone();
    assert_eq!(
        topic,
        json!({"exchange": "extended", "symbol": "BTC/USDC:USDC", "params": {}})
    );
    // The two channels share this topic: only `channel` tells their
    // acknowledgements apart, and nothing else was added to the frame.
    assert_eq!(
        trades_ack,
        json!({"type": "subscribed", "op": "subscribe", "channel": "trades", "topic": topic})
    );
    assert_eq!(
        ack,
        json!({"type": "subscribed", "op": "subscribe", "channel": "liquidations", "topic": topic})
    );
    // The retained rows always come first, even when there are none.
    assert_eq!(
        next(&mut first).await,
        json!({"type": "liquidations", "topic": topic, "mode": "snapshot", "data": []})
    );
    send(&mut first, command("subscribe", "liquidations")).await;
    assert_eq!(
        next(&mut first).await,
        json!({"type": "alreadySubscribed", "op": "subscribe", "channel": "liquidations", "topic": topic})
    );
    timeout(WINDOW, connections.wait_for(|count| *count == 1))
        .await
        .unwrap()
        .unwrap();

    venue
        .frames
        .send(json!({"ts": 1_796_853_930_003u64, "seq": 1, "data": [
            print(1, "TRADE", "BUY", "49960", "0.2"),
            print(2, "LIQUIDATION", "SELL", "49961", "0.00165"),
            print(3, "DELEVERAGE", "BUY", "49962", "0.5"),
        ]}))
        .unwrap();
    // Trades keep every print and mark only the forced ones; `type` is the
    // stock order type (null on Extended) and is never overloaded.
    // The two channels have independent forwarders on this socket, so their
    // frames for one upstream frame may arrive in either order.
    let (one, two) = (next(&mut first).await, next(&mut first).await);
    let (trades, update) = if one["type"] == "trades" {
        (one, two)
    } else {
        (two, one)
    };
    assert_eq!(trades["type"], "trades", "{trades}");
    assert_eq!(ids(&trades["data"]), ["1", "2", "3"]);
    assert!(trades["data"][0].get("forced").is_none());
    assert_eq!(trades["data"][1]["forced"], "liquidation");
    assert_eq!(trades["data"][2]["forced"], "deleverage");
    for row in trades["data"].as_array().unwrap() {
        assert_eq!(row["type"], Value::Null);
    }
    assert_eq!(update["type"], "liquidations", "{update}");
    assert_eq!(update["mode"], "update");
    assert_eq!(update["topic"], topic);
    assert_eq!(
        update["data"],
        json!([
            {
                "exchange": "extended", "marketId": "[\"extended\",\"perp\",null,null,\"BTC-USD\"]",
                "exchangeMarketId": "BTC-USD", "symbol": "BTC/USD", "kind": "liquidation",
                "side": "sell", "positionSide": "long", "price": 49961.0, "priceType": "fill",
                "amount": 0.00165, "amountUnit": "base", "amountCurrency": "BTC",
                "notional": 49961.0 * 0.00165, "notionalCurrency": "USD",
                "timestamp": 1_796_853_930_002u64, "datetime": "2026-12-09T22:05:30.002Z",
                "id": "2", "info": print(2, "LIQUIDATION", "SELL", "49961", "0.00165"),
            },
            {
                "exchange": "extended", "marketId": "[\"extended\",\"perp\",null,null,\"BTC-USD\"]",
                "exchangeMarketId": "BTC-USD", "symbol": "BTC/USD", "kind": "deleverage",
                "side": "buy", "positionSide": null, "price": 49962.0, "priceType": "fill",
                "amount": 0.5, "amountUnit": "base", "amountCurrency": "BTC",
                "notional": 49962.0 * 0.5, "notionalCurrency": "USD",
                "timestamp": 1_796_853_930_003u64, "datetime": "2026-12-09T22:05:30.003Z",
                "id": "3", "info": print(3, "DELEVERAGE", "BUY", "49962", "0.5"),
            }
        ])
    );

    // --- A late joiner starts from the retained rows, on the same stream. --
    let mut late = connect().await;
    send(&mut late, command("subscribe", "liquidations")).await;
    assert_eq!(next(&mut late).await["type"], "subscribed");
    let snapshot = next(&mut late).await;
    assert_eq!(snapshot["mode"], "snapshot", "{snapshot}");
    assert_eq!(snapshot["data"], update["data"]);
    quiet(&mut first, "a late joiner replayed to an existing viewer").await;
    assert_eq!(*accepts.borrow(), 1, "a second upstream stream was opened");

    // --- Unsubscribing one channel leaves the other and the stream alone. --
    send(&mut first, command("unsubscribe", "liquidations")).await;
    let ack = next(&mut first).await;
    assert_eq!(
        ack,
        json!({"type": "unsubscribed", "op": "unsubscribe", "channel": "liquidations", "topic": topic})
    );
    // A second unsubscribe of that channel is refused by name, although the
    // market's trades topic is still subscribed on this socket.
    send(&mut first, command("unsubscribe", "liquidations")).await;
    let refused = next(&mut first).await;
    assert_eq!(refused["type"], "error", "{refused}");
    assert_eq!(refused["code"], "NOT_SUBSCRIBED", "{refused}");
    assert_eq!(refused["channel"], "liquidations", "{refused}");
    assert_eq!(refused["topic"]["exchange"], "extended", "{refused}");
    venue
        .frames
        .send(json!({"ts": 1_796_853_930_004u64, "seq": 2, "data": [
            print(4, "LIQUIDATION", "BUY", "49970", "0.01"),
        ]}))
        .unwrap();
    let trades = next(&mut first).await;
    assert_eq!(trades["type"], "trades");
    assert_eq!(trades["data"][0]["forced"], "liquidation");
    quiet(&mut first, "liquidations after unsubscribe").await;
    let update = next(&mut late).await;
    assert_eq!(
        (update["mode"].as_str(), ids(&update["data"])),
        (Some("update"), vec!["4"])
    );
    assert_eq!(update["data"][0]["positionSide"], "short");
    assert_eq!(*accepts.borrow(), 1);

    // --- Reconnect: continuity loss is announced; a replayed print is not
    // published twice, a new one is. ----------------------------------------
    venue.drop_connections.send(()).unwrap();
    let error = next(&mut late).await;
    assert_eq!(
        (error["type"].as_str(), error["code"].as_str()),
        (Some("error"), Some("UPSTREAM_ERROR")),
        "{error}"
    );
    let error = next(&mut first).await;
    assert_eq!(error["code"], "UPSTREAM_ERROR", "{error}");
    let mut reconnected = accepts.clone();
    timeout(WINDOW, reconnected.wait_for(|count| *count == 2))
        .await
        .unwrap()
        .unwrap();
    timeout(WINDOW, connections.wait_for(|count| *count == 1))
        .await
        .unwrap()
        .unwrap();
    venue
        .frames
        .send(json!({"ts": 1_796_853_930_005u64, "seq": 1, "data": [
            print(4, "LIQUIDATION", "BUY", "49970", "0.01"),
            print(5, "LIQUIDATION", "SELL", "49950", "0.02"),
        ]}))
        .unwrap();
    let update = next(&mut late).await;
    assert_eq!(
        (update["mode"].as_str(), ids(&update["data"])),
        (Some("update"), vec!["5"])
    );
    let trades = next(&mut first).await;
    assert_eq!(ids(&trades["data"]), ["4", "5"]);

    // --- REST trades carry the same marker. --------------------------------
    let client = reqwest::Client::new();
    let rest: Value = client
        .post(format!("http://{base}/v1/fetchTrades"))
        .json(&json!({"exchange": "extended", "symbol": "BTC-USD"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let rows = rest.as_array().expect("a trade list");
    let forced = |id: &str| {
        rows.iter()
            .find(|row| row["id"] == id)
            .unwrap_or_else(|| panic!("print {id} in {rest}"))
            .get("forced")
            .cloned()
    };
    assert_eq!(forced("1"), None);
    assert_eq!(forced("2"), Some(json!("liquidation")));
    assert_eq!(forced("3"), Some(json!("deleverage")));

    // --- Rejections name the reason and cost no upstream work. -------------
    for (request, reason, refused_topic) in [
        (
            json!({"op": "subscribe", "channel": "liquidations", "exchange": "extended"}),
            "`symbol` is required",
            json!({"exchange": "extended", "symbol": "*", "params": {}}),
        ),
        (
            json!({"op": "subscribe", "channel": "liquidations", "exchange": "hyperliquid", "symbol": "BTC"}),
            "publishes no public liquidation stream",
            json!({"exchange": "hyperliquid", "symbol": "BTC", "params": {}}),
        ),
        (
            json!({"op": "subscribe", "channel": "liquidations", "exchange": "aster", "symbol": "BTCUSDT"}),
            "no qualified public liquidation source",
            json!({"exchange": "aster", "symbol": "BTCUSDT", "params": {}}),
        ),
    ] {
        send(&mut late, request).await;
        let error = next(&mut late).await;
        assert_eq!(error["code"], "INVALID_TOPIC", "{error}");
        assert!(
            error["message"].as_str().unwrap().contains(reason),
            "{error}"
        );
        // The refusal names its channel and the topic as requested.
        assert_eq!(error["channel"], "liquidations", "{error}");
        assert_eq!(error["topic"], refused_topic, "{error}");
        assert_eq!(error.as_object().unwrap().len(), 5, "{error}");
    }

    // --- Capabilities disclose the source and its limits per venue. --------
    let capabilities: Value = client
        .get(format!("http://{base}/v1/capabilities"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let entry = |exchange: &str| {
        capabilities["exchanges"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["exchange"] == exchange)
            .unwrap()["features"]["realtime"]["liquidations"]
            .clone()
    };
    let binance = entry("binance");
    assert_eq!(
        (
            binance["state"].as_str(),
            binance["reason"].as_str(),
            binance["marketScope"].as_str()
        ),
        (Some("partial"), Some("partial_support"), Some("allMarkets"))
    );
    assert_eq!(binance["supportedProducts"], json!(["future", "perp"]));
    assert!(binance["message"].as_str().unwrap().contains("undercount"));
    let bybit = entry("bybit");
    assert_eq!(
        (
            bybit["state"].as_str(),
            bybit["marketScope"].as_str(),
            bybit["mode"].as_str()
        ),
        (Some("supported"), Some("marketSpecific"), Some("websocket"))
    );
    assert!(bybit["message"]
        .as_str()
        .unwrap()
        .contains("bankruptcy price"));
    for exchange in ["extended", "lighterxyz"] {
        let flagged = entry(exchange);
        assert_eq!(flagged["state"], "supported", "{exchange}");
        assert_eq!(flagged["supportedProducts"], json!(["perp"]));
        assert!(flagged["message"]
            .as_str()
            .unwrap()
            .contains("no durable history"));
    }
    // The market-data channels this very test drives are advertised too.
    let extended = capabilities["exchanges"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["exchange"] == "extended")
        .unwrap()["features"]["realtime"]
        .clone();
    for channel in ["trades", "orderbook", "ohlcv"] {
        assert_eq!(
            (
                extended[channel]["state"].as_str(),
                extended[channel]["mode"].as_str(),
                extended[channel]["marketScope"].as_str()
            ),
            (Some("supported"), Some("websocket"), Some("marketSpecific")),
            "{channel}"
        );
        assert_eq!(extended[channel]["supportedProducts"], json!(["perp"]));
    }
    // A client may ask for a book's changes, and only a book's.
    assert_eq!(
        extended["orderbook"]["updateModes"],
        json!(["snapshot", "delta"])
    );
    assert_eq!(extended["trades"].get("updateModes"), None);
    assert!(extended["orderbook"]["message"]
        .as_str()
        .unwrap()
        .contains("RFQ"));
    let hyperliquid = entry("hyperliquid");
    assert_eq!(
        (
            hyperliquid["state"].as_str(),
            hyperliquid["reason"].as_str()
        ),
        (Some("unsupported"), Some("venue_data_unavailable"))
    );
    for exchange in ["aster", "apex", "bitfinex", "kucoin", "nado"] {
        let unsupported = entry(exchange);
        assert_eq!(
            (
                unsupported["state"].as_str(),
                unsupported["reason"].as_str()
            ),
            (Some("unsupported"), Some("adapter_not_implemented")),
            "{exchange}"
        );
    }

    // --- Each venue discloses its own upstream connection budget. ---------
    let limits = |exchange: &str| {
        capabilities["exchanges"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["exchange"] == exchange)
            .unwrap()["realtimeLimits"]
            .clone()
    };
    // The per-feed venues: one connection is one market and channel.
    assert_eq!(
        limits("binance"),
        json!({"maxUpstreamConnections": 64, "maxFeedsPerConnection": 1,
            "globalMaxUpstreamConnections": 128})
    );
    assert_eq!(
        limits("extended"),
        json!({"maxUpstreamConnections": 42, "maxFeedsPerConnection": 1,
            "globalMaxUpstreamConnections": 128})
    );
    assert_eq!(
        limits("bybit"),
        json!({"maxUpstreamConnections": 6, "maxFeedsPerConnection": 200,
            "globalMaxUpstreamConnections": 128})
    );
    // The budgets are reservations within the global ceiling.
    let budgeted: u64 = capabilities["exchanges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            row["realtimeLimits"]["maxUpstreamConnections"]
                .as_u64()
                .unwrap()
        })
        .sum();
    assert_eq!(budgeted, 128);

    // --- The last viewer leaving closes the upstream stream. ---------------
    drop(first);
    drop(late);
    timeout(WINDOW, connections.wait_for(|count| *count == 0))
        .await
        .unwrap()
        .unwrap();

    state.shutdown_websockets().await;
    state.shutdown_realtime().await.unwrap();
    ccxt.shutdown().await.unwrap();
    let _ = stop.send(());
    task.await.unwrap();
    let _ = upstream_stop.send(());
    upstream_task.await.unwrap();
}
