#![cfg(unix)]
//! Transport layers of the real executable: what is compressed, what is not,
//! and how long a browser may remember a preflight answer.

use std::{process::Command, time::Duration};

use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::{connect_async, tungstenite::client::IntoClientRequest};

struct ChildGuard(std::process::Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn market_routes_are_compressed_the_websocket_is_not_and_preflights_are_remembered() {
    let reserved = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = reserved.local_addr().unwrap();
    drop(reserved);
    let mut command = Command::new(env!("CARGO_BIN_EXE_ferris-market-data-backend"));
    command
        .env("HOST", "127.0.0.1")
        .env("PORT", addr.port().to_string());
    // No venue is reachable: nothing here needs one, and nothing may leave.
    for name in [
        "HYPERLIQUID_BASE_URL",
        "BINANCE_BASE_URL",
        "BYBIT_BASE_URL",
        "ASTER_BASE_URL",
        "LIGHTER_REST_BASE_URL",
        "BITFINEX_REST_BASE_URL",
        "KUCOIN_REST_BASE_URL",
        "KUCOIN_FUTURES_REST_BASE_URL",
        "NADO_GATEWAY_BASE_URL",
        "NADO_ARCHIVE_BASE_URL",
    ] {
        command.env(name, "http://127.0.0.1:1");
    }
    command
        .env("EXTENDED_REST_BASE_URL", "http://127.0.0.1:1/api/v1")
        .env("APEX_REST_BASE_URL", "http://127.0.0.1:1/api");
    let mut process = ChildGuard(command.spawn().unwrap());
    // reqwest negotiates and hides gzip; ask by hand to see the header.
    let client = reqwest::Client::builder().no_gzip().build().unwrap();
    while client
        .get(format!("http://{addr}/healthz"))
        .send()
        .await
        .is_err()
    {
        assert!(process.0.try_wait().unwrap().is_none(), "backend exited");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let capabilities = format!("http://{addr}/v1/capabilities");
    let plain = client.get(&capabilities).send().await.unwrap();
    assert!(plain.headers().get("content-encoding").is_none());
    let plain = plain.bytes().await.unwrap();
    let packed = client
        .get(&capabilities)
        .header("accept-encoding", "gzip")
        .send()
        .await
        .unwrap();
    assert_eq!(packed.headers()["content-encoding"], "gzip");
    let packed = packed.bytes().await.unwrap();
    assert!(
        packed.len() * 5 < plain.len(),
        "{} of {} bytes",
        packed.len(),
        plain.len()
    );

    let preflight = client
        .request(
            reqwest::Method::OPTIONS,
            format!("http://{addr}/v1/fetchMarkets"),
        )
        .header("origin", "https://app.example")
        .header("access-control-request-method", "POST")
        .header("access-control-request-headers", "content-type")
        .send()
        .await
        .unwrap();
    assert_eq!(preflight.headers()["access-control-max-age"], "7200");

    let mut request = format!("ws://{addr}/v1/ws").into_client_request().unwrap();
    request
        .headers_mut()
        .insert("accept-encoding", "gzip".parse().unwrap());
    let (mut socket, response) = connect_async(request).await.unwrap();
    assert!(response.headers().get("content-encoding").is_none());
    socket.send(r#"{"op":"ping"}"#.into()).await.unwrap();
    let pong = socket.next().await.unwrap().unwrap();
    assert_eq!(pong.into_text().unwrap(), r#"{"type":"pong"}"#);
}
