#![cfg(unix)]

//! Response compression as the real executable applies it: `main` puts one layer
//! on the merged router, so a proxy router built on its own does not compress.

use std::{
    process::{Child, Command},
    time::Duration,
};

use axum::{extract::Path, routing::get, Json, Router};
use futures_util::{SinkExt, StreamExt};
use reqwest::{header, StatusCode};
use serde_json::{json, Value};
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message},
};

/// One upstream body per proxy, each well above the 1 KB threshold once served.
async fn upstream(Path(path): Path<String>) -> Json<Value> {
    let rows = 0..60u64;
    Json(match path.as_str() {
        "protocols" => rows
            .map(|i| json!({"id": i.to_string(), "name": format!("P{i}"), "slug": format!("p{i}"), "category": "Dexs", "chains": ["Ethereum"], "tvl": i}))
            .collect(),
        "fng/" => json!({"data": rows
            .map(|i| json!({"value": "20", "value_classification": "Fear", "timestamp": (1_790_000_000 - i * 86_400).to_string()}))
            .collect::<Vec<_>>()}),
        "v1/blocks" => rows
            .map(|i| json!({"id": format!("00{i}"), "height": 980_000 + i, "timestamp": 1_797_755_000 + i, "tx_count": i, "size": 100, "weight": 400, "difficulty": 1.0, "extras": {}}))
            .collect(),
        "markets" => json!({"values": rows.map(|i| json!({"id": i, "name": "market"})).collect::<Vec<_>>()}),
        other => panic!("unexpected upstream path {other}"),
    })
}

struct Backend {
    addr: String,
    process: Child,
    upstream: JoinHandle<()>,
}

impl Backend {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let upstream = tokio::spawn(async move {
            axum::serve(listener, Router::new().route("/*path", get(upstream)))
                .await
                .unwrap();
        });
        let reserved = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = reserved.local_addr().unwrap();
        drop(reserved);
        let process = Command::new(env!("CARGO_BIN_EXE_ferris-market-data-backend"))
            .env("HOST", "127.0.0.1")
            .env("PORT", addr.port().to_string())
            .env("DEFILLAMA_BASE_URL", &base)
            .env("ETHOS_BASE_URL", &base)
            .env("FEAR_GREED_BASE_URL", &base)
            .env("MEMPOOL_BASE_URL", &base)
            .spawn()
            .unwrap();
        let mut backend = Self {
            addr: addr.to_string(),
            process,
            upstream,
        };
        while reqwest::get(backend.url("/healthz")).await.is_err() {
            assert!(
                backend.process.try_wait().unwrap().is_none(),
                "backend exited before listening"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        backend
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }
}

impl Drop for Backend {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
        self.upstream.abort();
    }
}

#[tokio::test]
async fn market_data_and_proxy_responses_are_gzipped_once_for_clients_that_accept_it() {
    let backend = Backend::start().await;
    // Leaves bodies as sent; the other client undoes exactly one gzip.
    let raw = reqwest::Client::builder().no_gzip().build().unwrap();
    let decoding = reqwest::Client::builder().gzip(true).build().unwrap();

    for path in [
        "/v1/capabilities",
        "/v1/defillama/protocols",
        "/v1/ethos/raw/markets",
        "/v1/fear-greed",
        "/v1/bitcoin/blocks",
    ] {
        let url = backend.url(path);
        let plain = raw.get(&url).send().await.unwrap();
        assert_eq!(plain.status(), StatusCode::OK, "{path}");
        assert!(!plain.headers().contains_key(header::CONTENT_ENCODING));
        assert!(plain.headers().contains_key(header::CONTENT_LENGTH));
        let cache_control = plain.headers().get(header::CACHE_CONTROL).cloned();
        let plain = plain.bytes().await.unwrap();

        let gzipped = raw
            .get(&url)
            .header(header::ACCEPT_ENCODING, "gzip")
            .send()
            .await
            .unwrap();
        let encodings: Vec<_> = gzipped
            .headers()
            .get_all(header::CONTENT_ENCODING)
            .iter()
            .collect();
        assert_eq!(encodings, ["gzip"], "{path}");
        assert_eq!(
            gzipped.headers().get(header::CACHE_CONTROL),
            cache_control.as_ref(),
            "{path}"
        );
        assert!(gzipped.bytes().await.unwrap().len() < plain.len(), "{path}");

        let decoded = decoding.get(&url).send().await.unwrap();
        assert_eq!(decoded.bytes().await.unwrap(), plain, "{path}");
    }
}

#[tokio::test]
async fn small_responses_errors_and_websocket_upgrades_are_not_compressed() {
    let backend = Backend::start().await;
    let raw = reqwest::Client::builder().no_gzip().build().unwrap();

    let health = raw.get(backend.url("/healthz"));
    let error = raw
        .post(backend.url("/v1/fetchMarkets"))
        .json(&json!({"exchange": "nowhere"}));
    for (request, status) in [
        (health, StatusCode::OK),
        (error, StatusCode::UNPROCESSABLE_ENTITY),
    ] {
        let response = request
            .header(header::ACCEPT_ENCODING, "gzip")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), status);
        assert!(!response.headers().contains_key(header::CONTENT_ENCODING));
        response.json::<Value>().await.unwrap();
    }

    let mut upgrade = format!("ws://{}/v1/ws", backend.addr)
        .into_client_request()
        .unwrap();
    upgrade
        .headers_mut()
        .insert("accept-encoding", "gzip".parse().unwrap());
    let (mut socket, response) = connect_async(upgrade).await.unwrap();
    assert_eq!(response.status().as_u16(), 101);
    assert!(!response.headers().contains_key("content-encoding"));
    socket
        .send(Message::Text(json!({"op": "ping"}).to_string()))
        .await
        .unwrap();
    let reply = socket.next().await.unwrap().unwrap().into_text().unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&reply).unwrap(),
        json!({"type": "pong"})
    );
}
