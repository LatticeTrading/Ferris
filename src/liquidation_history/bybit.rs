//! Bybit: a topic for each market, on sockets of the recorder's own.
//!
//! One connection takes about 21,000 characters of topics. The 940 or so linear
//! contracts have 25,000, so they are split over two by their names, which
//! keeps a market on its socket from one start to the next. The 22 inverse ones
//! have an address of their own.

use std::{collections::HashSet, sync::Arc, time::Duration};

use parking_lot::Mutex;
use serde_json::{json, Value};
use tokio::sync::broadcast::error::RecvError;

use super::{
    pause_after,
    store::{rows, Event, Names, Sink},
};
use crate::{
    exchanges::{
        ccxt::{CatalogScope, CcxtService, LiquidationMarkets, Venue},
        traits::ExchangeError,
    },
    proxy_cache::now_ms,
    realtime::{
        native::{Feed, Protocol, Session, SharedHub},
        RealtimeUpdate,
    },
};

pub(super) const URL: &str = "wss://stream.bybit.com/v5/public";
pub(super) const SOURCES: [&str; 3] = ["bybit/linear/0", "bybit/linear/1", "bybit/inverse"];
const TOPIC: &str = "allLiquidation.";
/// Topics in one request.
const BATCH: usize = 200;
const PING_EVERY: Duration = Duration::from_secs(15);
/// New listings are asked for within this time.
const CATALOG_EVERY: Duration = Duration::from_secs(300);

/// The socket a linear market is on.
fn half(native_id: &str) -> usize {
    native_id.bytes().map(usize::from).sum::<usize>() % 2
}

/// The source that has a market, by the catalog's id of it.
pub(super) fn source_of(market_id: &str) -> Option<&'static str> {
    let id: Vec<Option<String>> = serde_json::from_str(market_id).ok()?;
    let native_id = id.get(4)?.as_deref()?;
    if id.first()?.as_deref() != Some("bybit") {
        return None;
    }
    match id.get(2)?.as_deref()? {
        "linear" => Some(SOURCES[half(native_id)]),
        "inverse" => Some(SOURCES[2]),
        _ => None,
    }
}

pub(super) async fn run(ccxt: CcxtService, sink: Sink, url: String) {
    let mut sockets: Option<[Arc<Socket>; 3]> = None;
    let mut failures = 0;
    loop {
        let scopes = [CatalogScope::Linear, CatalogScope::Inverse];
        let [linear, inverse] = scopes.map(|scope| ccxt.liquidation_markets(Venue::Bybit, scope));
        let wait = match tokio::try_join!(linear, inverse) {
            Ok((linear, inverse)) => {
                failures = 0;
                let sockets = sockets.get_or_insert_with(|| open(&url, &sink));
                ask_for(sockets, &linear, &inverse);
                CATALOG_EVERY
            }
            Err(error) => {
                tracing::warn!(%error, exchange = "bybit", "liquidations: no list of markets");
                failures += 1;
                pause_after(failures).min(CATALOG_EVERY)
            }
        };
        tokio::time::sleep(wait).await;
        if sink.is_closed() {
            return;
        }
    }
}

/// Hands every socket its markets. The sessions ask for those that are new.
pub(super) fn ask_for(
    sockets: &[Arc<Socket>; 3],
    linear: &Arc<LiquidationMarkets>,
    inverse: &Arc<LiquidationMarkets>,
) {
    for (index, socket) in sockets.iter().enumerate() {
        let markets = if index < 2 { linear } else { inverse };
        let ids = markets.contracts.iter();
        let ids = ids.filter(|id| index == 2 || half(id) == index).cloned();
        *socket.wanted.lock() = Some(Wanted {
            topics: ids.collect(),
            markets: Arc::clone(markets),
        });
    }
}

pub(super) fn open(url: &str, sink: &Sink) -> [Arc<Socket>; 3] {
    SOURCES.map(|source| {
        let socket = Arc::new(Socket {
            source,
            sink: sink.clone(),
            wanted: Mutex::new(None),
            refused: Mutex::default(),
        });
        let category = source.split('/').nth(1).expect("a category");
        let hub = SharedHub::new(format!("{url}/{category}"), Reader(socket.clone()));
        tokio::spawn(hold(hub, source));
        socket
    })
}

/// Keeps the socket open until the server ends.
async fn hold(hub: SharedHub<Reader>, source: &'static str) {
    loop {
        let subscribed: Result<_, ExchangeError> = hub.subscribe(source.into(), ());
        let Ok(mut receiver) = subscribed else {
            return;
        };
        loop {
            match receiver.recv().await {
                Ok(RealtimeUpdate::Error(error)) => {
                    tracing::warn!(%error, source, "liquidations are not read for a moment");
                }
                Ok(_) | Err(RecvError::Lagged(_)) => {}
                Err(RecvError::Closed) => break,
            }
        }
        tokio::time::sleep(pause_after(1)).await;
    }
}

struct Wanted {
    /// Native ids.
    topics: Vec<String>,
    markets: Arc<LiquidationMarkets>,
}

pub(super) struct Socket {
    source: &'static str,
    sink: Sink,
    /// Replaced with every catalog.
    wanted: Mutex<Option<Wanted>>,
    /// Markets Bybit has no such topic for.
    refused: Mutex<HashSet<String>>,
}

struct Reader(Arc<Socket>);

impl Protocol for Reader {
    type Spec = ();
    type Session = Reading;

    fn capacity(&self) -> usize {
        1
    }

    fn max_connections(&self) -> usize {
        1
    }

    fn keepalive(&self) -> Option<(Duration, String)> {
        Some((PING_EVERY, json!({"op": "ping"}).to_string()))
    }

    fn session(&self) -> Reading {
        Reading {
            socket: Arc::clone(&self.0),
            markets: None,
            asked: HashSet::new(),
            to_ask: Vec::new(),
            unanswered: Vec::new(),
            is_up: false,
        }
    }
}

/// One connection.
struct Reading {
    socket: Arc<Socket>,
    markets: Option<Arc<LiquidationMarkets>>,
    asked: HashSet<String>,
    to_ask: Vec<String>,
    /// Requests without an answer: their number and markets.
    unanswered: Vec<(usize, Vec<String>)>,
    /// Whether every market of the first list is confirmed.
    is_up: bool,
}

impl Reading {
    fn take_list(&mut self) {
        let wanted = self.socket.wanted.lock();
        let Some(wanted) = wanted.as_ref() else {
            return;
        };
        let current = self.markets.as_ref();
        if current.is_some_and(|markets| Arc::ptr_eq(markets, &wanted.markets)) {
            return;
        }
        let refused = self.socket.refused.lock();
        for id in &wanted.topics {
            if !refused.contains(id) && self.asked.insert(id.clone()) {
                self.to_ask.push(id.clone());
            }
        }
        self.markets = Some(Arc::clone(&wanted.markets));
    }

    fn answer(&mut self, frame: &Value) -> Result<(), String> {
        if frame["success"] != true {
            let message = frame["ret_msg"].as_str().unwrap_or("no reason");
            // One unknown name refuses the whole request. The next connection
            // does without it.
            if let Some((_, id)) = message.split_once(TOPIC) {
                self.socket.refused.lock().insert(id.trim().to_string());
            }
            return Err(format!("Bybit refused a subscription: {message}"));
        }
        let number = frame["req_id"].as_str().and_then(|id| id.parse().ok());
        let Some(index) = self
            .unanswered
            .iter()
            .position(|(request, _)| Some(*request) == number)
        else {
            return Ok(());
        };
        let (_, ids) = self.unanswered.remove(index);
        let markets = self.markets.as_ref().expect("asked for from a list");
        let now = now_ms() as i64;
        let names = ids.into_iter().map(|native_id| {
            let names = markets.names(&native_id);
            Names {
                exchange: "bybit".into(),
                market_id: names.map(|(id, _)| id.to_string()),
                symbol: names.map(|(_, symbol)| symbol.to_string()),
                native_id,
                since: Some(now),
                ..Names::default()
            }
        });
        self.socket.sink.send(Event::Markets(names.collect()));
        self.is_up |= self.unanswered.is_empty() && self.to_ask.is_empty();
        Ok(())
    }
}

impl Session<()> for Reading {
    fn reconcile(&mut self, _: Vec<Arc<Feed<()>>>) -> Result<Option<String>, String> {
        self.take_list();
        if self.to_ask.is_empty() {
            return Ok(None);
        }
        let rest = self.to_ask.split_off(self.to_ask.len().min(BATCH));
        let ids = std::mem::replace(&mut self.to_ask, rest);
        let topics: Vec<_> = ids.iter().map(|id| format!("{TOPIC}{id}")).collect();
        let number = self.asked.len() - self.to_ask.len();
        self.unanswered.push((number, ids));
        let request = json!({"op": "subscribe", "req_id": number.to_string(), "args": topics});
        Ok(Some(request.to_string()))
    }

    fn message(&mut self, text: &str) -> Result<(), String> {
        let frame: Value = serde_json::from_str(text)
            .map_err(|error| format!("undecodable Bybit message: {error}"))?;
        if frame["op"] == "subscribe" {
            self.answer(&frame)?;
        } else if let (Some(data), Some(markets)) = (frame["data"].as_array(), &self.markets) {
            let found: Vec<_> = data.iter().filter_map(|row| markets.bybit(row)).collect();
            if found.len() < data.len() {
                tracing::warn!(text, "a liquidation of Bybit's could not be read");
            }
            self.socket.sink.send(Event::Rows(rows(&found)));
        }
        // Answers to pings show as well that nothing was missed.
        if self.is_up {
            self.socket.sink.send(Event::Up(self.socket.source));
        }
        Ok(())
    }
}

impl Drop for Reading {
    fn drop(&mut self) {
        self.socket.sink.send(Event::Down(self.socket.source));
    }
}
