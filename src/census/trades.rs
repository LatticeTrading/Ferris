//! Every trade of Hyperliquid's main exchange and of `xyz`, from one socket,
//! for whoever follows wallets: each print names its buyer and its seller. A
//! print with an all-zero hash is a slice of a TWAP; those are kept and marked.
//!
//! Which markets there are comes from [`Contexts`]: a new listing is added
//! within its next message. The socket is one of Hyperliquid's ten per address
//! ([`Budget::socket`]) and costs no request weight.
//!
//! After an interruption Hyperliquid sends the last few trades of each market
//! again. Those that came before are dropped, those that were missed are passed
//! on; in a busy market there can be a gap all the same.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    fmt,
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use parking_lot::Mutex;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{json, Value};
use tokio::{
    sync::{broadcast, watch},
    time::Instant,
};
use tracing::{info, warn};

use super::Stop;
use crate::{
    exchanges::traits::ExchangeError,
    hyperliquid::{self, budget::Budget, contexts, Contexts},
    proxy_cache::now_ms,
    realtime::{
        native::{Feed, Protocol, Session, SharedHub},
        RealtimeUpdate,
    },
};

/// The builder exchange whose markets are followed too.
const BUILDER: &str = "xyz:";
/// Batches that wait for a slow reader.
const QUEUE: usize = 8_192;
/// 340 subscriptions take 17 seconds, and reconnecting over and over stays
/// under the 2,000 messages a minute Hyperliquid takes from an address.
const SUBSCRIBE_EVERY: Duration = Duration::from_millis(50);
/// Somebody trades somewhere every second.
const SILENCE: Duration = Duration::from_secs(45);
const PING_EVERY: Duration = Duration::from_secs(15);
const RETRY_AFTER: Duration = Duration::from_secs(30);

/// A wallet. It is written in lower case.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Address([u8; 20]);

impl fmt::Display for Address {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("0x")?;
        self.0.iter().try_for_each(|byte| write!(out, "{byte:02x}"))
    }
}

impl fmt::Debug for Address {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, out)
    }
}

impl Serialize for Address {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Address {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

/// What a taker did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("not an address")]
pub struct NoAddress;

impl FromStr for Address {
    type Err = NoAddress;

    fn from_str(text: &str) -> Result<Self, NoAddress> {
        let digits = text.strip_prefix("0x").ok_or(NoAddress)?.as_bytes();
        let digit = |place: usize| char::from(digits[place]).to_digit(16).ok_or(NoAddress);
        if digits.len() != 40 {
            return Err(NoAddress);
        }
        let mut address = [0; 20];
        for (place, byte) in address.iter_mut().enumerate() {
            *byte = (digit(2 * place)? << 4 | digit(2 * place + 1)?) as u8;
        }
        Ok(Self(address))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Trade {
    /// Hyperliquid's own name: `BTC`, `xyz:GOLD`.
    pub coin: Arc<str>,
    pub price: f64,
    /// In the coin.
    pub size: f64,
    pub buyer: Address,
    pub seller: Address,
    /// The buyer took the seller's order, or else the other way round.
    pub buyer_is_taker: bool,
    /// Milliseconds.
    pub time: i64,
    /// Hyperliquid's id of the trade.
    pub id: u64,
    /// Its hash is all zeros: it is a slice of the taker's TWAP.
    pub is_twap: bool,
}

impl Trade {
    pub fn taker(&self) -> Address {
        if self.buyer_is_taker {
            self.buyer
        } else {
            self.seller
        }
    }

    pub fn taker_side(&self) -> Side {
        if self.buyer_is_taker {
            Side::Buy
        } else {
            Side::Sell
        }
    }

    /// Dollars.
    pub fn notional(&self) -> f64 {
        self.price * self.size
    }
}

/// Whether a market is of the exchanges whose trades are read: not spot (`@107`,
/// `PURR/USDC`), and of the builders' only one.
pub(super) fn is_followed(coin: &str) -> bool {
    match coin.contains(':') {
        true => coin.starts_with(BUILDER),
        false => !coin.starts_with('@') && !coin.contains('/'),
    }
}

#[derive(Deserialize)]
struct Print {
    coin: String,
    side: String,
    px: String,
    sz: String,
    time: i64,
    hash: String,
    tid: u64,
    /// Buyer and seller.
    users: [String; 2],
}

/// A cheap handle; clones share the socket.
#[derive(Clone)]
pub struct Trades {
    inner: Arc<Inner>,
}

struct Inner {
    hub: SharedHub<Reader>,
    store: Arc<Store>,
    budget: Budget,
}

struct Store {
    contexts: Contexts,
    trades: broadcast::Sender<Arc<[Trade]>>,
    watching_since: watch::Sender<Option<i64>>,
    /// Time of the newest trade of each market.
    newest: Mutex<HashMap<Arc<str>, i64>>,
}

impl Trades {
    /// Opens nothing yet; [`Self::run`] does. `base` is the REST address.
    pub fn new(base: &str, contexts: Contexts, budget: Budget) -> Result<Self, ExchangeError> {
        let store = Arc::new(Store {
            contexts,
            trades: broadcast::channel(QUEUE).0,
            watching_since: watch::channel(None).0,
            newest: Mutex::default(),
        });
        let reader = Reader(store.clone());
        Ok(Self {
            inner: Arc::new(Inner {
                hub: SharedHub::new(hyperliquid::ws_url(base)?, reader),
                store,
                budget,
            }),
        })
    }

    /// The trades from now on, as they come: each batch is of one market, in
    /// the order of its trades.
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<[Trade]>> {
        self.inner.store.trades.subscribe()
    }

    /// Since when (ms) no trade was missed: the socket is up and follows every
    /// market. `None` while it does not.
    pub fn watching_since(&self) -> watch::Receiver<Option<i64>> {
        self.inner.store.watching_since.subscribe()
    }

    /// Keeps the socket open until `stop`.
    pub async fn run(&self, mut stop: Stop) {
        tokio::select! {
            () = stop.stopped() => {}
            () = self.keep_open() => {}
        }
        self.inner.hub.shutdown().await;
        self.inner.store.watching_since.send_replace(None);
    }

    async fn keep_open(&self) {
        let mut refused = false;
        loop {
            let place = self.inner.budget.socket();
            if place.is_none() && !refused {
                refused = true;
                warn!("no connection is left for Hyperliquid's trades; trying again");
            }
            if let Some(_place) = place {
                refused = false;
                match self.inner.hub.subscribe("trades".into(), ()) {
                    Ok(mut updates) => loop {
                        match updates.recv().await {
                            Ok(RealtimeUpdate::Error(error)) => {
                                warn!(%error, "Hyperliquid's trades were interrupted");
                                self.inner.store.watching_since.send_replace(None);
                            }
                            Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                            Err(broadcast::error::RecvError::Closed) => break,
                        }
                    },
                    Err(error) => warn!(%error, "Hyperliquid's trades cannot be followed"),
                }
            }
            tokio::time::sleep(RETRY_AFTER).await;
        }
    }
}

struct Reader(Arc<Store>);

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
        Some((PING_EVERY, json!({"method": "ping"}).to_string()))
    }

    fn session(&self) -> Reading {
        let mut markets = self.0.contexts.updates();
        markets.mark_changed();
        Reading {
            store: self.0.clone(),
            started_at: now_ms() as i64,
            markets,
            coins: HashSet::new(),
            wanted: VecDeque::new(),
            sent_at: None,
            last_trade: Instant::now(),
            begun: HashSet::new(),
        }
    }
}

/// One connection.
struct Reading {
    store: Arc<Store>,
    started_at: i64,
    markets: watch::Receiver<Option<Arc<contexts::Snapshot>>>,
    /// Subscribed, or about to be.
    coins: HashSet<Arc<str>>,
    /// Still to subscribe.
    wanted: VecDeque<Arc<str>>,
    sent_at: Option<Instant>,
    last_trade: Instant,
    /// Markets whose first message came: it repeats the last trades.
    begun: HashSet<Arc<str>>,
}

impl Reading {
    /// Every live market that is not followed yet.
    fn list(&mut self) {
        let Some(newest) = self.markets.borrow_and_update().clone() else {
            return;
        };
        for (coin, context) in newest.iter() {
            // A delisted one has neither orders nor open interest.
            let is_live =
                context.mid_price().is_some() || context.open_interest().is_some_and(|it| it > 0.0);
            if is_live && is_followed(coin) && !self.coins.contains(coin) {
                let coin: Arc<str> = coin.into();
                self.coins.insert(coin.clone());
                self.wanted.push_back(coin);
            }
        }
    }

    fn take(&mut self, prints: Vec<Print>) -> Result<(), String> {
        let Some(coin) = prints.first().map(|print| print.coin.as_str()) else {
            return Ok(());
        };
        let coin = match self.coins.get(coin) {
            Some(coin) => coin.clone(),
            None => return Err(format!("trades of `{coin}`, which nobody asked for")),
        };
        let mut trades = prints
            .into_iter()
            .map(|print| trade(&coin, print))
            .collect::<Result<Vec<_>, _>>()?;
        // The first message comes newest first.
        trades.sort_by_key(|trade| trade.time);
        let mut newest = self.store.newest.lock();
        if self.begun.insert(coin.clone()) {
            // What is from before the first connection is nobody's business.
            let known = newest.get(&coin).copied().unwrap_or(self.started_at);
            trades.retain(|trade| trade.time > known);
        }
        let Some(last) = trades.last() else {
            return Ok(());
        };
        newest.insert(coin, last.time);
        drop(newest);
        // Nobody may be listening.
        let _ = self.store.trades.send(trades.into());
        Ok(())
    }
}

fn trade(coin: &Arc<str>, print: Print) -> Result<Trade, String> {
    let number = |text: &str| match text.parse::<f64>() {
        Ok(number) if number.is_finite() => Ok(number),
        _ => Err(format!("a trade of `{coin}` with the number `{text}`")),
    };
    let user = |text: &str| {
        let address = text.parse::<Address>();
        address.map_err(|_| format!("a trade of `{coin}` with the wallet `{text}`"))
    };
    let [buyer, seller] = &print.users;
    Ok(Trade {
        coin: coin.clone(),
        price: number(&print.px)?,
        size: number(&print.sz)?,
        buyer: user(buyer)?,
        seller: user(seller)?,
        buyer_is_taker: print.side == "B",
        time: print.time,
        id: print.tid,
        is_twap: print
            .hash
            .trim_start_matches("0x")
            .bytes()
            .all(|it| it == b'0'),
    })
}

impl Session<()> for Reading {
    fn reconcile(&mut self, _: Vec<Arc<Feed<()>>>) -> Result<Option<String>, String> {
        if self.markets.has_changed().unwrap_or(false) {
            self.list();
        }
        if self.coins.is_empty() {
            // The markets are not known yet, so no trade can come.
            self.last_trade = Instant::now();
        } else if self.last_trade.elapsed() >= SILENCE {
            return Err("Hyperliquid stopped sending trades; reconnecting".into());
        }
        if (self.sent_at).is_some_and(|at| at.elapsed() < SUBSCRIBE_EVERY) {
            return Ok(None);
        }
        let Some(coin) = self.wanted.pop_front() else {
            return Ok(None);
        };
        self.sent_at = Some(Instant::now());
        if self.wanted.is_empty() && self.store.watching_since.borrow().is_none() {
            info!(
                markets = self.coins.len(),
                "following Hyperliquid's trades with their wallets"
            );
            let now = now_ms() as i64;
            self.store.watching_since.send_replace(Some(now));
        }
        let subscription = json!({"type": "trades", "coin": &*coin});
        let request = json!({"method": "subscribe", "subscription": subscription});
        Ok(Some(request.to_string()))
    }

    fn message(&mut self, text: &str) -> Result<(), String> {
        let mut frame: Value = serde_json::from_str(text)
            .map_err(|error| format!("undecodable Hyperliquid message: {error}"))?;
        match frame["channel"].as_str() {
            Some("trades") => {}
            // One market less, such as one that was delisted just now.
            Some("error") => {
                warn!(error = %frame["data"], "Hyperliquid refused a subscription to trades");
                return Ok(());
            }
            _ => return Ok(()),
        }
        self.last_trade = Instant::now();
        let prints = Vec::deserialize(frame["data"].take())
            .map_err(|error| format!("undecodable trades: {error}"))?;
        self.take(prints)
    }
}

#[cfg(test)]
pub(super) mod tests;
