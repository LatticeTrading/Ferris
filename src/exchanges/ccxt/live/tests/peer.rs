//! What a session does when the peer stops answering without closing. The peer
//! is real (loopback); the clock is only moved while nothing is in flight.

use super::*;
use crate::exchanges::ccxt::venue::{CatalogScope, ProviderConfig};
use futures_util::{SinkExt, StreamExt};
use tokio::{net::TcpListener, sync::mpsc, time::timeout};
use tokio_tungstenite::tungstenite::Message;

pub(super) const WINDOW: Duration = Duration::from_secs(10);
/// Of the patched stock client, see `vendor/README.md`.
const PING_PERIOD: Duration = Duration::from_secs(15);

/// `peer` is the `host:port` of the loopback exchange.
pub(super) async fn spec(venue: Venue, channel: RealtimeChannel, peer: &str) -> Arc<LiveSpec> {
    let mut config = super::catalog::config();
    config.hyperliquid_base_url = format!("http://{peer}");
    config.extended_ws_url = format!("ws://{peer}");
    let (id, symbol) = ("BTC-USD", "BTC/USD:USD");
    let mut spec = LiveSpec {
        key: format!("watchdog-{}", channel.as_str()),
        venue,
        scope: CatalogScope::Default,
        channel: LiveChannel::Client(channel),
        symbol: symbol.into(),
        timeframe: None,
        depth: None,
        // Extended turns any parameter into a query, so into another connection.
        params: match venue {
            Venue::Hyperliquid => json!({"subscription": {"type": "l2", "c": "BTC"}}),
            _ => json!({}),
        },
        market: json!({
            "id": id, "symbol": symbol, "base": "BTC", "baseName": "BTC", "quote": "USD",
            "settle": "USD", "type": "swap", "spot": false, "swap": true, "future": false,
            "option": false, "active": true, "contract": true, "linear": true, "inverse": false,
            "contractSize": 1, "precision": {}, "limits": {}, "info": {"name": id}
        }),
        url: String::new(),
        slots: None,
        hash: String::new(),
        catalog: None,
        book_catalog: None,
        liquidation: None,
        config: ProviderConfig::new(venue, &config).unwrap(),
        candle_cache_key: None,
    };
    spec.hash = crate::exchanges::ccxt::venues::dispatch!(venue, exchange => exchange::stream::message_hash(&spec));
    spec.url = LiveProvider::new(&spec, None).url(&spec).await.unwrap();
    Arc::new(spec)
}

/// A peer that accepts, reports every text frame and never says anything but
/// the Pong its WebSocket stack sends by itself.
pub(super) async fn silent_peer() -> (String, mpsc::UnboundedReceiver<String>) {
    answering_peer(|_| None).await
}

/// A peer that accepts one connection and is gone, without closing it.
async fn vanished_peer() -> (String, mpsc::UnboundedReceiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer = listener.local_addr().unwrap().to_string();
    let (seen, frames) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let _socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        let _ = seen.send("connected".into());
        std::future::pending::<()>().await;
    });
    (peer, frames)
}

pub(super) async fn answering_peer(
    answer: fn(&str) -> Option<String>,
) -> (String, mpsc::UnboundedReceiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer = listener.local_addr().unwrap().to_string();
    let (seen, frames) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let seen = seen.clone();
            tokio::spawn(async move {
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                let _ = seen.send("connected".into());
                while let Some(Ok(message)) = socket.next().await {
                    if let Message::Text(text) = message {
                        if let Some(answer) = answer(&text) {
                            socket.send(Message::Text(answer)).await.unwrap();
                        }
                        let _ = seen.send(text);
                    }
                }
            });
        }
    });
    (peer, frames)
}

pub(super) struct Session {
    pub task: tokio::task::JoinHandle<SessionExit>,
    _receiver: RealtimeReceiver,
    _stop: watch::Sender<bool>,
}

pub(super) fn session(spec: Arc<LiveSpec>) -> Session {
    let changed = Arc::new(Notify::new());
    let (feed, receiver) = new_feed(Arc::clone(&spec), Arc::clone(&changed), false);
    let control = Mutex::new(Control {
        accepting: true,
        linger: Duration::ZERO,
        feeds: HashMap::from([(spec.key.clone(), feed)]),
    });
    let (stop, mut stopping) = watch::channel(false);
    let mut url = spec.url.clone();
    Session {
        task: tokio::spawn(async move {
            run_session(
                &mut url,
                None, // no Binance slot
                BOOK_SILENCE,
                &control,
                &changed,
                &mut stopping,
                &mut None,
            )
            .await
        }),
        _receiver: receiver,
        _stop: stop,
    }
}

pub(super) async fn skip(time: Duration) {
    // Let the session reach its wait before the clock moves.
    tokio::time::sleep(Duration::from_millis(100)).await;
    tokio::time::pause();
    tokio::time::advance(time).await;
    tokio::time::resume();
}

#[tokio::test]
async fn a_quiet_market_does_not_end_a_session_of_trades() {
    let (peer, mut frames) = silent_peer().await;
    let trades = session(spec(Venue::Extended, RealtimeChannel::Trades, &peer).await);
    timeout(WINDOW, frames.recv()).await.unwrap().unwrap();
    for _ in 0..20 {
        skip(PING_PERIOD).await;
    }
    // Nor does a clock that jumps, as after a suspended process.
    skip(Duration::from_secs(7_200)).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!trades.task.is_finished());
    trades.task.abort();
}

#[tokio::test]
async fn a_peer_that_answers_no_ping_ends_a_session_of_trades() {
    let (peer, mut frames) = vanished_peer().await;
    let trades = session(spec(Venue::Extended, RealtimeChannel::Trades, &peer).await);
    timeout(WINDOW, frames.recv()).await.unwrap().unwrap();
    skip(PING_PERIOD).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!trades.task.is_finished());
    skip(PING_PERIOD).await;
    let exit = timeout(WINDOW, trades.task).await.unwrap().unwrap();
    assert!(matches!(exit, SessionExit::Reconnect(_)));
}
