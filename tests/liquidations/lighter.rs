//! Lighter forced prints without a price. A deleverage print reports price
//! `0.00` and only its size and notional: it is delivered with `price: null`
//! in REST and realtime output instead of a trade at zero. The rows are mainnet
//! captures (ARM `trade/206`, 2026-12-09).

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use axum::{
    extract::{
        ws::{Message as AxumWsMessage, WebSocket, WebSocketUpgrade},
        Query, State,
    },
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use ferris_market_data_backend::{
    exchanges::{
        ccxt::{CcxtExchange, CcxtService, Venue},
        registry::ExchangeRegistry,
    },
    realtime::RealtimeService,
    web::{self, AppState},
};
use futures_util::StreamExt;
use reqwest::StatusCode;
use serde_json::{json, Value};
use tokio_tungstenite::connect_async;

use super::extended::{config, next, send, serve};

const ARM: u64 = 206;
const IDLE: u64 = 184;
const ZERO: u64 = 300;
const BROKEN: u64 = 301;
const NO_LIST: u64 = 302;

/// Auto-deleverage: no order ids, price `0.00`, notional in `usd_amount`.
fn deleverage() -> Value {
    json!({"trade_id":41867608518u64,"trade_id_str":"41867608518",
        "tx_hash":"00000023e5535488000001a1fab95d1d000000000000000000000000000000000000000000000000",
        "type":"deleverage","market_id":ARM,"market_symbol":"ARM","market_kind":"perps",
        "size":"0.1000","price":"0.00","usd_amount":"14.667806","ask_id":0,"bid_id":0,
        "ask_account_id":742436,"bid_account_id":281474976710654u64,"is_maker_ask":false,
        "block_height":396411876,"timestamp":1795207814429u64,
        "taker_position_size_before":"0.1000","taker_position_sign_changed":true,
        "maker_position_size_before":"-1.8115"})
}

fn ordinary(market: u64, id: u64, price: &str) -> Value {
    json!({"trade_id":id,"trade_id_str":id.to_string(),
        "tx_hash":"abaf47616b0e3f23c85f1712f3038f2b62daeab364abb22413249ef31c41d429f7481d0dee867c39",
        "type":"trade","market_id":market,"market_symbol":"ARM","market_kind":"perps",
        "size":"1.4800","price":price,"usd_amount":"268.516400",
        "ask_id":58265320179163120u64,"bid_id":58546795155469290u64,
        "ask_account_id":721359,"bid_account_id":281474976710654u64,"is_maker_ask":false,
        "block_height":412823787,"timestamp":1796319259335u64,
        "taker_position_size_before":"1.4800","maker_position_size_before":"-1.7115"})
}

#[derive(Clone)]
struct Mock {
    connections: Arc<AtomicUsize>,
}

async fn recent_trades(Query(query): Query<HashMap<String, String>>) -> Json<Value> {
    Json(match query["market_id"].parse::<u64>().unwrap() {
        ARM => json!({"code":200,"trades":[ordinary(ARM, 43025173255, "181.43"), deleverage()]}),
        // The venue's answer for a market with no print in its recent window.
        IDLE => json!({"code":200,"trades":null}),
        ZERO => json!({"code":200,"trades":[ordinary(ZERO, 1, "0.00")]}),
        BROKEN => json!({"code":200,"trades":[ordinary(BROKEN, 2, "not-a-price")]}),
        _ => json!({"code":200}),
    })
}

async fn stream(ws: WebSocketUpgrade, State(mock): State<Mock>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| stream_socket(socket, mock))
}

async fn stream_socket(mut socket: WebSocket, mock: Mock) {
    mock.connections.fetch_add(1, Ordering::SeqCst);
    while let Some(Ok(message)) = socket.next().await {
        match message {
            AxumWsMessage::Text(text) if text.contains("trade/206") => {
                // The subscription snapshot lists the retained prints, forced
                // ones included, oldest last.
                let frame = json!({"channel":"trade:206","liquidation_trades":[],"nonce":30679149513u64,
                    "trades":[ordinary(ARM, 43025173255, "181.43"), deleverage()],
                    "type":"subscribed/trade"});
                let _ = socket.send(AxumWsMessage::Text(frame.to_string())).await;
            }
            AxumWsMessage::Text(text) if text.contains("\"type\":\"ping\"") => {
                let _ = socket
                    .send(AxumWsMessage::Text(json!({"type":"pong"}).to_string()))
                    .await;
            }
            AxumWsMessage::Ping(payload) => {
                let _ = socket.send(AxumWsMessage::Pong(payload)).await;
            }
            AxumWsMessage::Close(_) => break,
            _ => {}
        }
    }
    mock.connections.fetch_sub(1, Ordering::SeqCst);
}

fn market_id(native: u64) -> String {
    json!(["lighterxyz", "perp", null, null, native.to_string()]).to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lighter_forced_print_without_a_price_is_null_in_rest_and_realtime() {
    let mock = Mock {
        connections: Arc::new(AtomicUsize::new(0)),
    };
    let detail = |id: u64, symbol: &str| {
        json!({"market_id":id,"symbol":symbol,"market_type":"perp","status":"active","quote_asset_id":7,
            "last_trade_price":"181.43","daily_base_token_volume":0.0,"daily_quote_token_volume":0.0})
    };
    let details = json!({"code":200,"order_book_details":[
        detail(ARM, "ARM"), detail(IDLE, "IDLE"), detail(ZERO, "ZERO"),
        detail(BROKEN, "BROKEN"), detail(NO_LIST, "NOLIST"),
    ],"spot_order_book_details":[]});
    let upstream = Router::new()
        .route(
            "/api/v1/assetDetails",
            get(|| async {
                Json(json!({"code":200,"asset_details":[{"asset_id":7,"symbol":"USDC","decimals":6}]}))
            }),
        )
        .route(
            "/api/v1/orderBookDetails",
            get(move || {
                let details = details.clone();
                async move { Json(details) }
            }),
        )
        .route("/api/v1/recentTrades", get(recent_trades))
        .route("/stream", get(stream))
        .with_state(mock.clone());
    let (bind, upstream_stop, upstream_task) = serve(upstream).await;

    let mut config = config("127.0.0.1:1");
    config.lighter_rest_base_url = format!("http://{bind}");
    config.lighter_ws_url = format!("ws://{bind}/stream");
    let ccxt = CcxtService::start(&config).unwrap();
    let mut registry = ExchangeRegistry::new();
    for exchange in Venue::ALL {
        registry.register(Arc::new(CcxtExchange::new(exchange, ccxt.clone())));
    }
    let state = AppState::new(Arc::new(registry), RealtimeService::new(ccxt.clone()));
    let app = Router::new()
        .route("/v1/ws", get(web::trades_stream_ws))
        .route("/v1/fetchTrades", post(web::fetch_trades))
        .with_state(state.clone());
    let (base, stop, task) = serve(app).await;
    let client = reqwest::Client::new();
    let trades = |native: u64| {
        let request = client
            .post(format!("http://{base}/v1/fetchTrades"))
            .json(&json!({"exchange": "lighterxyz", "symbol": market_id(native)}));
        async move {
            let response = request.send().await.unwrap();
            (response.status(), response.json::<Value>().await.unwrap())
        }
    };

    // --- REST: the window is returned; only the forced print loses its price.
    let (status, rows) = trades(ARM).await;
    assert_eq!(status, StatusCode::OK, "{rows}");
    assert_eq!(rows.as_array().unwrap().len(), 2, "{rows}");
    let (plain, forced) = (&rows[0], &rows[1]);
    assert_eq!(plain["id"], "43025173255");
    assert_eq!(plain["price"], 181.43);
    assert!(plain.get("forced").is_none());
    assert_eq!(forced["id"], "41867608518");
    assert_eq!(forced["forced"], "deleverage");
    assert_eq!(forced["price"], Value::Null);
    // Size, side, the venue's own notional and the raw row are untouched.
    assert_eq!(forced["amount"], 0.1);
    assert_eq!(forced["side"], "sell");
    assert_eq!(forced["cost"], 14.667806);
    assert_eq!(forced["type"], "deleverage");
    assert_eq!(forced["info"]["price"], "0.00");
    assert_eq!(forced["symbol"], "ARM/USDC:USDC");

    // --- REST: an idle market's `trades: null` is an empty window.
    assert_eq!(trades(IDLE).await, (StatusCode::OK, json!([])));

    // --- REST: unmarked prints are handled exactly as before this change. A
    // zero price is carried as the venue sent it, and stock's parser turns an
    // unparseable price into null; neither is marked forced.
    let (status, rows) = trades(ZERO).await;
    assert_eq!(status, StatusCode::OK, "{rows}");
    assert_eq!(rows[0]["price"], 0.0);
    assert!(rows[0].get("forced").is_none());
    let (status, rows) = trades(BROKEN).await;
    assert_eq!(status, StatusCode::OK, "{rows}");
    assert_eq!(rows[0]["price"], Value::Null);
    assert_eq!(rows[0]["info"]["price"], "not-a-price");
    assert!(rows[0].get("forced").is_none());
    // A body without the list is still a malformed response.
    let (status, error) = trades(NO_LIST).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{error}");
    assert_eq!(error["code"], "UPSTREAM_DATA_INVALID", "{error}");

    // --- Realtime: the same print on the trades channel...
    let mut socket = connect_async(format!("ws://{base}/v1/ws")).await.unwrap().0;
    let subscribe = |channel: &str| json!({"op": "subscribe", "channel": channel, "exchange": "lighterxyz", "symbol": market_id(ARM)});
    send(&mut socket, subscribe("trades")).await;
    assert_eq!(next(&mut socket).await["type"], "subscribed");
    let frame = next(&mut socket).await;
    assert_eq!(frame["type"], "trades", "{frame}");
    let live = frame["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == "41867608518")
        .unwrap_or_else(|| panic!("the deleverage print in {frame}"));
    assert_eq!(live["forced"], "deleverage");
    assert_eq!(live["price"], Value::Null);
    assert_eq!(live["amount"], 0.1);
    assert_eq!(live["cost"], 14.667806);
    let plain = frame["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == "43025173255")
        .unwrap();
    assert_eq!(plain["price"], 181.43);
    assert!(plain.get("forced").is_none());

    // ...and as a liquidations row, retained for the late joiner on the same
    // upstream stream.
    send(&mut socket, subscribe("liquidations")).await;
    assert_eq!(next(&mut socket).await["type"], "subscribed");
    let snapshot = next(&mut socket).await;
    assert_eq!(
        (snapshot["type"].as_str(), snapshot["mode"].as_str()),
        (Some("liquidations"), Some("snapshot")),
        "{snapshot}"
    );
    let row = &snapshot["data"][0];
    assert_eq!(snapshot["data"].as_array().unwrap().len(), 1);
    assert_eq!(row["kind"], "deleverage");
    assert_eq!(row["price"], Value::Null);
    assert_eq!(row["positionSide"], Value::Null);
    assert_eq!(row["amount"], 0.1);
    assert_eq!(row["notional"], 14.667806);
    assert_eq!(row["notionalCurrency"], "USDC");
    assert_eq!(row["id"], "41867608518");
    assert_eq!(mock.connections.load(Ordering::SeqCst), 1);

    drop(socket);
    state.shutdown_websockets().await;
    state.shutdown_realtime().await.unwrap();
    ccxt.shutdown().await.unwrap();
    let _ = stop.send(());
    task.await.unwrap();
    let _ = upstream_stop.send(());
    upstream_task.await.unwrap();
}
