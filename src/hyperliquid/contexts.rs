//! The newest values of every Hyperliquid perpetual, of the main exchange and
//! all builder exchanges, from one socket on `allDexsAssetCtxs`. Hyperliquid
//! sends all of them in one message, for no request weight: at once when asked,
//! then every 30 seconds (measured on 2026-12-27, with the second message
//! anywhere within the first 30).
//!
//! The message has positions, not names. `allPerpMetas` has the names: within
//! one exchange, position `i` is `universe[i]`. The exchanges come in another
//! order there, so they are joined by the prefix of their coins. When a count
//! differs the names are read again; until they fit, that exchange is left out
//! and the others go on.
//!
//! The socket is open while somebody holds a [`Lease`]: the statistics of a
//! viewer, or the server itself while something records without viewers.
//!
//! ```ignore
//! if let Some(newest) = contexts.latest() {
//!     // Check the age: `latest` also keeps the last values of a closed socket.
//!     if newest.received_at.elapsed() < Duration::from_secs(60) {
//!         let mark = newest.get("xyz:GOLD").and_then(Context::mark_price);
//!     }
//! }
//! ```

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::{
    sync::{broadcast::error::RecvError, watch},
    time::Instant,
};
use tracing::warn;

use crate::{
    exchanges::traits::ExchangeError,
    proxy_cache::now_ms,
    realtime::{
        native::{Feed, Protocol, Session, SharedHub},
        RealtimeReceiver, RealtimeUpdate,
    },
};

use super::budget::{weight, Budget};

const CHANNEL: &str = "allDexsAssetCtxs";
const NAMES: &str = "allPerpMetas";
/// Messages come 30 seconds apart. A connection without one for this long is
/// replaced, even if it still answers pings.
const SILENCE: Duration = Duration::from_secs(45);
/// Values older than this mean an outage that replacing the connection did not
/// end. Statistics expire by themselves after 90 seconds.
pub(crate) const OUTAGE: Duration = Duration::from_secs(75);
const PING_EVERY: Duration = Duration::from_secs(15);
const TIMEOUT: Duration = Duration::from_secs(10);
/// Pause before the names are asked for again when they could not be read or
/// still do not fit; it doubles up to the longest.
const FIRST_PAUSE: Duration = Duration::from_secs(5);
const LONGEST_PAUSE: Duration = Duration::from_secs(300);

/// Hyperliquid's own values of one perpetual, except that open interest is
/// halved, see [`Self::open_interest`]. `None` is a value it does not give or
/// one that is no number.
#[derive(Debug, Clone, PartialEq)]
pub struct Context(Value);

impl Context {
    /// This is the one place where Hyperliquid's open interest becomes Ferris's:
    /// it counts both sides (every market is an even number of lots), Ferris
    /// counts each contract once.
    fn new(mut raw: Value) -> Self {
        if let Some(both_sides) = number(&raw, "openInterest") {
            raw["openInterest"] = json!(both_sides / 2.0);
        }
        Self(raw)
    }

    /// One side, in coins: each contract counts once.
    pub fn open_interest(&self) -> Option<f64> {
        number(&self.0, "openInterest")
    }

    pub fn mark_price(&self) -> Option<f64> {
        number(&self.0, "markPx")
    }

    pub fn oracle_price(&self) -> Option<f64> {
        number(&self.0, "oraclePx")
    }

    /// `None` without orders on both sides.
    pub fn mid_price(&self) -> Option<f64> {
        number(&self.0, "midPx")
    }

    /// The price 24 hours ago.
    pub fn open_price_24h(&self) -> Option<f64> {
        number(&self.0, "prevDayPx")
    }

    /// In the quote asset, over 24 hours.
    pub fn quote_volume_24h(&self) -> Option<f64> {
        number(&self.0, "dayNtlVlm")
    }

    /// The rate of one hour as a fraction: 0.0000125 is 0.00125%.
    pub fn funding(&self) -> Option<f64> {
        number(&self.0, "funding")
    }

    /// Hyperliquid's members by its own names, `openInterest` halved.
    pub(crate) fn raw(&self) -> &Value {
        &self.0
    }
}

fn number(raw: &Value, key: &str) -> Option<f64> {
    let number = match raw.get(key)? {
        Value::String(text) => text.parse().ok()?,
        other => other.as_f64()?,
    };
    f64::is_finite(number).then_some(number)
}

/// The values of one message.
#[derive(Debug)]
pub struct Snapshot {
    pub received_at: Instant,
    /// The same by the wall clock, in milliseconds since 1970.
    pub timestamp: u64,
    markets: HashMap<Arc<str>, Context>,
}

impl Snapshot {
    /// By Hyperliquid's own name, which is the catalog's `exchangeMarketId`:
    /// `BTC`, `xyz:GOLD`.
    pub fn get(&self, coin: &str) -> Option<&Context> {
        self.markets.get(coin)
    }

    /// Every perpetual in no order, delisted ones with their last values too.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Context)> {
        self.markets
            .iter()
            .map(|(coin, context)| (&**coin, context))
    }

    pub fn len(&self) -> usize {
        self.markets.len()
    }

    pub fn is_empty(&self) -> bool {
        self.markets.is_empty()
    }
}

/// A cheap handle; clones share the socket.
#[derive(Clone)]
pub struct Contexts {
    store: Arc<Store>,
    hub: Arc<SharedHub<Reader>>,
}

/// Keeps the socket open until it is dropped.
pub struct Lease {
    receiver: RealtimeReceiver,
    store: Arc<Store>,
    viewer: bool,
}

impl Lease {
    /// The next trouble with the connection, which is being replaced already;
    /// `None` once the server shuts down.
    pub(crate) async fn trouble(&mut self) -> Option<Arc<str>> {
        loop {
            match self.receiver.recv().await {
                Ok(RealtimeUpdate::Error(error)) => return Some(error),
                Ok(_) | Err(RecvError::Lagged(_)) => {}
                Err(RecvError::Closed) => return None,
            }
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if self.viewer {
            self.store.viewers.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl Contexts {
    /// Opens nothing yet. `base` is the REST address; the socket is beside it.
    pub fn new(base: &str, budget: Budget) -> Result<Self, ExchangeError> {
        let base = base.trim_end_matches('/');
        let client = reqwest::Client::builder()
            .timeout(TIMEOUT)
            .build()
            .map_err(|error| ExchangeError::Internal(error.to_string()))?;
        let store = Arc::new(Store {
            client,
            info_url: format!("{base}/info"),
            budget,
            viewers: AtomicUsize::new(0),
            newest: watch::channel(None).0,
            names: Mutex::default(),
        });
        let reader = Reader {
            store: Arc::clone(&store),
        };
        Ok(Self {
            store,
            hub: Arc::new(SharedHub::new(super::ws_url(base)?, reader)),
        })
    }

    /// The newest values, if any came yet. They stay after the socket closed,
    /// so look at `received_at`.
    pub fn latest(&self) -> Option<Arc<Snapshot>> {
        self.store.newest.borrow().clone()
    }

    /// Changes with every message.
    pub fn updates(&self) -> watch::Receiver<Option<Arc<Snapshot>>> {
        self.store.newest.subscribe()
    }

    /// Keep the socket open for work without viewers.
    pub fn hold(&self) -> Result<Lease, ExchangeError> {
        self.lease(false)
    }

    /// Keep it open for somebody who waits: reading the names is then never
    /// refused for its weight.
    pub(crate) fn watch(&self) -> Result<Lease, ExchangeError> {
        let lease = self.lease(true)?;
        let mut names = self.store.names.lock();
        if names.waiting.is_some() {
            self.store.read_names(&mut names);
        }
        drop(names);
        Ok(lease)
    }

    fn lease(&self, viewer: bool) -> Result<Lease, ExchangeError> {
        // Counted first: the connection may ask for the names at once.
        if viewer {
            self.store.viewers.fetch_add(1, Ordering::AcqRel);
        }
        match self.hub.subscribe(CHANNEL.into(), ()) {
            Ok(receiver) => Ok(Lease {
                receiver,
                store: Arc::clone(&self.store),
                viewer,
            }),
            Err(error) => {
                if viewer {
                    self.store.viewers.fetch_sub(1, Ordering::AcqRel);
                }
                Err(error)
            }
        }
    }

    pub(crate) async fn shutdown(&self) {
        self.hub.shutdown().await;
    }
}

struct Reader {
    store: Arc<Store>,
}

impl Protocol for Reader {
    type Spec = ();
    type Session = Reading;

    fn capacity(&self) -> usize {
        1
    }

    /// One is used. The second lets a new lease in while the socket of the last
    /// one is still closing.
    fn max_connections(&self) -> usize {
        2
    }

    fn keepalive(&self) -> Option<(Duration, String)> {
        Some((PING_EVERY, json!({"method": "ping"}).to_string()))
    }

    fn session(&self) -> Reading {
        self.store.read_names_first();
        Reading {
            store: Arc::clone(&self.store),
            last_values: None,
        }
    }
}

struct Reading {
    store: Arc<Store>,
    /// Of this connection; the subscription counts as the first. `None` before it.
    last_values: Option<Instant>,
}

impl Session<()> for Reading {
    fn reconcile(&mut self, _: Vec<Arc<Feed<()>>>) -> Result<Option<String>, String> {
        match self.last_values {
            None => {
                self.last_values = Some(Instant::now());
                let request = json!({"method": "subscribe", "subscription": {"type": CHANNEL}});
                Ok(Some(request.to_string()))
            }
            Some(at) if at.elapsed() >= SILENCE => {
                Err("Hyperliquid stopped sending perpetuals' values; reconnecting".into())
            }
            Some(_) => Ok(None),
        }
    }

    fn message(&mut self, text: &str) -> Result<(), String> {
        let received_at = Instant::now();
        let mut frame: Value = serde_json::from_str(text)
            .map_err(|error| format!("undecodable Hyperliquid message: {error}"))?;
        match frame["channel"].as_str() {
            Some(CHANNEL) => {}
            Some("error") => return Err(format!("Hyperliquid refused: {}", frame["data"])),
            _ => return Ok(()),
        }
        let exchanges = Vec::deserialize(frame["data"]["ctxs"].take())
            .map_err(|error| format!("undecodable {CHANNEL} message: {error}"))?;
        self.last_values = Some(received_at);
        self.store.take(Message {
            received_at,
            timestamp: now_ms(),
            exchanges,
        });
        Ok(())
    }
}

/// One message as it came: per exchange, the values by position.
struct Message {
    received_at: Instant,
    timestamp: u64,
    exchanges: Vec<(String, Vec<Value>)>,
}

struct Store {
    client: reqwest::Client,
    info_url: String,
    budget: Budget,
    viewers: AtomicUsize,
    newest: watch::Sender<Option<Arc<Snapshot>>>,
    names: Mutex<Names>,
}

#[derive(Default)]
struct Names {
    /// By exchange, `""` for the main one, in the order of its positions.
    coins: HashMap<String, Vec<Arc<str>>>,
    /// The newest message, while the names do not fit all of it.
    waiting: Option<Message>,
    loading: bool,
    failures: u32,
    retry_at: Option<Instant>,
    /// Without a viewer: when the budget may have room for the request.
    refused_until: Option<Instant>,
}

impl Store {
    /// The first message needs them within a second.
    fn read_names_first(self: &Arc<Self>) {
        let mut names = self.names.lock();
        if names.coins.is_empty() {
            self.read_names(&mut names);
        }
    }

    fn take(self: &Arc<Self>, message: Message) {
        let mut names = self.names.lock();
        if self.publish(&names.coins, &message) {
            names.waiting = None;
            names.failures = 0;
            names.retry_at = None;
        } else {
            names.waiting = Some(message);
            self.read_names(&mut names);
        }
    }

    /// Publish what the names fit; false if they do not fit every exchange.
    fn publish(&self, coins: &HashMap<String, Vec<Arc<str>>>, message: &Message) -> bool {
        let count = message.exchanges.iter().map(|(_, values)| values.len());
        let mut markets = HashMap::with_capacity(count.sum());
        let mut complete = true;
        for (exchange, values) in &message.exchanges {
            match coins.get(exchange) {
                Some(coins) if coins.len() == values.len() => {
                    let contexts = values.iter().cloned().map(Context::new);
                    markets.extend(coins.iter().cloned().zip(contexts));
                }
                _ => complete &= values.is_empty(),
            }
        }
        if !markets.is_empty() {
            self.newest.send_replace(Some(Arc::new(Snapshot {
                received_at: message.received_at,
                timestamp: message.timestamp,
                markets,
            })));
        }
        complete
    }

    fn read_names(self: &Arc<Self>, names: &mut Names) {
        let now = Instant::now();
        if names.loading || names.retry_at.is_some_and(|at| now < at) {
            return;
        }
        let weight = weight(NAMES, 0);
        if self.viewers.load(Ordering::Acquire) > 0 {
            drop(self.budget.viewer(NAMES, weight));
        } else if names.refused_until.is_some_and(|at| now < at) {
            return;
        } else if let Err(refused) = self.budget.ask(NAMES, weight) {
            names.refused_until = Some(now + refused.retry_after.unwrap_or(LONGEST_PAUSE));
            return;
        }
        names.loading = true;
        let store = Arc::clone(self);
        tokio::spawn(async move {
            let result = store.fetch_names().await;
            store.settle(result);
        });
    }

    fn settle(&self, result: Result<HashMap<String, Vec<Arc<str>>>, String>) {
        let mut names = self.names.lock();
        names.loading = false;
        let problem = match result {
            Ok(coins) => {
                names.coins = coins;
                let waiting = names.waiting.take();
                match waiting {
                    Some(message) if !self.publish(&names.coins, &message) => {
                        names.waiting = Some(message);
                        Some("their counts differ from the values'".to_string())
                    }
                    _ => None,
                }
            }
            Err(error) => Some(error),
        };
        match problem {
            None => {
                names.failures = 0;
                names.retry_at = None;
            }
            Some(problem) => {
                let pause = FIRST_PAUSE
                    .saturating_mul(1 << names.failures.min(16))
                    .min(LONGEST_PAUSE);
                names.failures += 1;
                names.retry_at = Some(Instant::now() + pause);
                warn!(
                    pause_seconds = pause.as_secs(),
                    %problem,
                    "Hyperliquid's perpetuals could not be named"
                );
            }
        }
    }

    async fn fetch_names(&self) -> Result<HashMap<String, Vec<Arc<str>>>, String> {
        let request = self.client.post(&self.info_url);
        let response = request
            .json(&json!({"type": NAMES}))
            .send()
            .await
            .map_err(|error| error.without_url().to_string())?;
        if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
            self.budget.rate_limited();
        }
        let metas = response
            .error_for_status()
            .map_err(|error| error.without_url().to_string())?
            .json()
            .await
            .map_err(|error| error.without_url().to_string())?;
        by_exchange(metas)
    }
}

#[derive(Deserialize)]
struct Meta {
    universe: Vec<Named>,
}

#[derive(Deserialize)]
struct Named {
    name: String,
}

/// The coins of every exchange, found by their prefix. An exchange without a
/// market has none, and no values either.
fn by_exchange(metas: Vec<Meta>) -> Result<HashMap<String, Vec<Arc<str>>>, String> {
    let prefix = |coin: &str| {
        coin.split_once(':')
            .map_or("", |(prefix, _)| prefix)
            .to_string()
    };
    let mut exchanges = HashMap::with_capacity(metas.len());
    for Meta { universe } in metas {
        let Some(first) = universe.first() else {
            continue;
        };
        let exchange = prefix(&first.name);
        if let Some(other) = universe.iter().find(|coin| prefix(&coin.name) != exchange) {
            return Err(format!(
                "`{}` and `{}` are listed as one exchange",
                first.name, other.name
            ));
        }
        let coins = universe.into_iter().map(|coin| coin.name.into()).collect();
        if exchanges.insert(exchange.clone(), coins).is_some() {
            return Err(format!("exchange `{exchange}` is listed twice"));
        }
    }
    Ok(exchanges)
}

#[cfg(test)]
mod tests;
