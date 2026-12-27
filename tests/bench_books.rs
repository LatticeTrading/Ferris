//! Benchmark (ignored by default): live order-book throughput through the stock
//! CCXT drive loop against a loopback Hyperliquid mock. See
//! docs/perf-roadmap/00-benchmark-harness.md for the knobs and commands.
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use axum::{
    extract::{
        ws::{Message as AxumWsMessage, WebSocket, WebSocketUpgrade},
        State,
    },
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use ferris_market_data_backend::{
    config::Config,
    exchanges::ccxt::CcxtService,
    realtime::{RealtimeChannel, RealtimeService, RealtimeTopic, RealtimeUpdate},
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::{net::TcpListener, sync::watch};

const BASE_TIME: u64 = 1_700_000_000_000;

fn env(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn coin(index: usize) -> String {
    let letters = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ";
    format!(
        "Q{}{}{}",
        letters[index / 676 % 26] as char,
        letters[index / 26 % 26] as char,
        letters[index % 26] as char
    )
}

fn context(mark: &str) -> Value {
    json!({
        "dayNtlVlm": "1000.0", "funding": "0.00001", "impactPxs": [mark, mark],
        "markPx": mark, "midPx": mark, "openInterest": "10.0", "oraclePx": mark,
        "premium": "0.0", "prevDayPx": mark
    })
}

fn spot_meta() -> Value {
    json!({
        "tokens": [
            {"name": "USDC", "szDecimals": 8, "weiDecimals": 8, "index": 0, "tokenId": "0xusdc", "isCanonical": true},
            {"name": "PURR", "szDecimals": 1, "weiDecimals": 5, "index": 2, "tokenId": "0xpurr", "isCanonical": true}
        ],
        "universe": [{"name": "PURR/USDC", "tokens": [2, 0], "index": 0, "isCanonical": true}]
    })
}

#[derive(Clone)]
struct Upstream {
    markets: usize,
    levels: usize,
    subscribed: Arc<AtomicUsize>,
    /// (feeds, rounds); a change starts a blast on the live connection.
    blast: watch::Sender<(usize, usize, u64)>,
}

async fn info(State(upstream): State<Upstream>, Json(request): Json<Value>) -> Json<Value> {
    let response = match request["type"].as_str() {
        Some("spotMeta") => spot_meta(),
        Some("spotMetaAndAssetCtxs") => json!([spot_meta(), [context("0.14")]]),
        Some("perpDexs") => json!([null]),
        Some("perpCategories") => json!([]),
        Some("metaAndAssetCtxs") => {
            let universe: Vec<Value> = (0..upstream.markets)
                .map(|i| json!({"name": coin(i), "szDecimals": 5, "maxLeverage": 50, "onlyIsolated": false}))
                .collect();
            let contexts: Vec<Value> = (0..upstream.markets).map(|_| context("100")).collect();
            json!([{"universe": universe}, contexts])
        }
        other => panic!("unexpected /info request: {other:?}"),
    };
    Json(response)
}

async fn ws(ws: WebSocketUpgrade, State(upstream): State<Upstream>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| serve(socket, upstream))
}

async fn serve(socket: WebSocket, upstream: Upstream) {
    let (mut sender, mut receiver) = socket.split();
    let (pong_tx, mut pong_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
    let subscribed = Arc::clone(&upstream.subscribed);
    tokio::spawn(async move {
        while let Some(Ok(message)) = receiver.next().await {
            if let AxumWsMessage::Text(text) = message {
                let Ok(frame) = serde_json::from_str::<Value>(&text) else {
                    continue;
                };
                match frame["method"].as_str() {
                    Some("subscribe") => {
                        subscribed.fetch_add(1, Ordering::AcqRel);
                    }
                    Some("ping") => {
                        let _ = pong_tx.send(());
                    }
                    _ => {}
                }
            }
        }
    });
    let side = |start: f64, step: f64| -> String {
        let rows: Vec<String> = (0..upstream.levels)
            .map(|i| {
                format!(
                    r#"{{"px":"{}","sz":"{}","n":{}}}"#,
                    start + step * i as f64,
                    1.5 + i as f64,
                    i + 1
                )
            })
            .collect();
        format!("[{}]", rows.join(","))
    };
    let levels = format!("[{},{}]", side(100.0, -0.5), side(100.5, 0.5));
    let mut blast = upstream.blast.subscribe();
    loop {
        tokio::select! {
            pong = pong_rx.recv() => {
                if pong.is_none() { return; }
                if sender.send(AxumWsMessage::Text(r#"{"channel":"pong"}"#.into())).await.is_err() { return; }
            }
            changed = blast.changed() => {
                if changed.is_err() { return; }
                let (feeds, rounds, base) = *blast.borrow_and_update();
                let mut pending = 0usize;
                for round in 0..rounds {
                    for feed in 0..feeds {
                        let text = format!(
                            r#"{{"channel":"l2","data":{{"s":{{"coin":"{}","time":{},"levels":{}}}}}}}"#,
                            coin(feed), base + round as u64, levels
                        );
                        if sender.feed(AxumWsMessage::Text(text.into())).await.is_err() { return; }
                        pending += 1;
                        if pending == 32 {
                            pending = 0;
                            if sender.flush().await.is_err() { return; }
                        }
                    }
                }
                if sender.flush().await.is_err() { return; }
            }
        }
    }
}

fn config(base: &str) -> Config {
    Config {
        host: "127.0.0.1".into(),
        port: 0,
        hyperliquid_base_url: base.to_string(),
        hyperliquid_catalog_ttl_ms: 300_000,
        extended_rest_base_url: "http://127.0.0.1:1/api/v1".into(),
        extended_ws_url: "ws://127.0.0.1:1".into(),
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

struct Run {
    subscribe_first: Duration,
    subscribe_rest: Duration,
    blast: Duration,
    frames: usize,
}

async fn run(feeds: usize, frames: usize, levels: usize, markets: usize) -> Run {
    let (blast, _) = watch::channel((0, 0, 0));
    let upstream = Upstream {
        markets,
        levels,
        subscribed: Arc::new(AtomicUsize::new(0)),
        blast,
    };
    let app = Router::new()
        .route("/info", post(info))
        .route("/ws", get(ws))
        .with_state(upstream.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).tcp_nodelay(true).await.unwrap() });
    let service = CcxtService::start(&config(&format!("http://{addr}"))).unwrap();
    let realtime = RealtimeService::new(service.clone());

    let mut receivers = Vec::new();
    let started = Instant::now();
    let mut subscribe_first = Duration::ZERO;
    for feed in 0..feeds {
        let subscription = realtime
            .subscribe(
                RealtimeChannel::OrderBook,
                RealtimeTopic {
                    exchange: "hyperliquid".into(),
                    symbol: format!("{}/USDC:USDC", coin(feed)),
                    params: json!({}),
                },
            )
            .await
            .expect("subscribe");
        if feed == 0 {
            subscribe_first = started.elapsed();
        }
        receivers.push(subscription.receiver);
    }
    let subscribe_rest = started.elapsed() - subscribe_first;
    while upstream.subscribed.load(Ordering::Acquire) < feeds {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Warm-up round so every stock book and Ferris policy exists.
    let rounds = (frames / feeds).max(1);
    let last = BASE_TIME + 1_000_000 + rounds as u64 - 1;
    let mut tasks = Vec::new();
    for mut receiver in receivers {
        tasks.push(tokio::spawn(async move {
            loop {
                match receiver.recv().await {
                    Ok(RealtimeUpdate::OrderBook(book)) if book.timestamp == Some(last) => {
                        return receiver
                    }
                    Ok(RealtimeUpdate::Error(error)) => eprintln!("upstream error: {error}"),
                    Ok(_) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(error) => panic!("receiver closed: {error}"),
                }
            }
        }));
    }
    upstream.blast.send_replace((feeds, 20, BASE_TIME));
    tokio::time::sleep(Duration::from_millis(500)).await;
    let go = Instant::now();
    upstream
        .blast
        .send_replace((feeds, rounds, BASE_TIME + 1_000_000));
    let mut kept = Vec::new();
    for task in tasks {
        kept.push(
            tokio::time::timeout(Duration::from_secs(600), task)
                .await
                .expect("blast timed out")
                .unwrap(),
        );
    }
    let blast = go.elapsed();
    drop(kept);
    service.shutdown().await.unwrap();
    Run {
        subscribe_first,
        subscribe_rest,
        blast,
        frames: rounds * feeds,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "benchmark; run with --ignored --nocapture"]
async fn bench_books() {
    let feeds = env("BENCH_FEEDS", 20);
    let frames = env("BENCH_FRAMES", 100_000);
    let levels = env("BENCH_LEVELS", 20);
    let parallel = env("BENCH_PARALLEL", 1);
    let markets = env("BENCH_MARKETS", feeds.max(200));
    let mode = std::env::var("BENCH_LABEL").unwrap_or_else(|_| "build".into());
    let started = Instant::now();
    let runs = futures_util::future::join_all(
        (0..parallel).map(|_| tokio::spawn(run(feeds, frames, levels, markets))),
    )
    .await;
    let wall = started.elapsed();
    for run in runs {
        let run = run.unwrap();
        println!(
            "RESULT mode={mode} parallel={parallel} feeds={feeds} levels={levels} frames={} blast_ms={:.0} us_per_frame={:.1} frames_per_s={:.0} sub_first_ms={:.1} sub_rest_ms={:.1} sub_rest_each_ms={:.2}",
            run.frames,
            run.blast.as_secs_f64() * 1e3,
            run.blast.as_secs_f64() * 1e6 / run.frames as f64,
            run.frames as f64 / run.blast.as_secs_f64(),
            run.subscribe_first.as_secs_f64() * 1e3,
            run.subscribe_rest.as_secs_f64() * 1e3,
            run.subscribe_rest.as_secs_f64() * 1e3 / (feeds.max(2) - 1) as f64,
        );
    }
    println!("WALL {:.1}s", wall.as_secs_f64());
}

/// Cost of the stock client-store primitives the drive loop uses per frame.
#[test]
#[ignore = "benchmark; run with --ignored --nocapture"]
fn bench_store_ops() {
    use ccxt_pro::pro::ws_client;
    let mode = std::env::var("BENCH_LABEL").unwrap_or_else(|_| "build".into());
    for subs in [1usize, 20, 100, 200] {
        let url = format!("ws://bench.invalid/{subs}");
        let _ = ws_client::client_value(&url);
        let client = ws_client::get_client(&url).expect("slot");
        let hashes: Vec<String> = (0..subs)
            .map(|i| format!("orderbook:{}", coin(i)))
            .collect();
        for hash in &hashes {
            client.subscribe_once(hash, ccxt::Value::Bool(true));
        }
        client.note_futures(&hashes);
        let n = 20_000;
        let t = Instant::now();
        for _ in 0..n {
            std::hint::black_box(client.is_subscribed("missing"));
        }
        let hop = t.elapsed().as_secs_f64() * 1e6 / n as f64;
        let t = Instant::now();
        for _ in 0..n {
            std::hint::black_box(client.take_settled(&hashes));
        }
        let settled = t.elapsed().as_secs_f64() * 1e6 / n as f64;
        let t = Instant::now();
        for _ in 0..n {
            client.note_futures(&hashes);
        }
        let note = t.elapsed().as_secs_f64() * 1e6 / n as f64;
        let t = Instant::now();
        for _ in 0..n {
            std::hint::black_box(ws_client::client_value(&url));
        }
        let value = t.elapsed().as_secs_f64() * 1e6 / n as f64;
        println!(
            "OPS mode={mode} subs={subs} hop_us={hop:.2} take_settled_us={settled:.2} note_futures_us={note:.2} client_value_us={value:.2}"
        );
        ws_client::drop_client(&url);
    }
}
