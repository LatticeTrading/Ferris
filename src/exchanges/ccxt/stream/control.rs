//! Optional native subscription control around the stock multi-hash driver.
//! No second reader, transport, or market-data parser. Venue protocols describe
//! control frames and data-topic identity; this layer owns their lifecycle.
use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::Future,
    ops::{Deref, DerefMut},
    pin::Pin,
    time::{Duration, Instant},
};

use ccxt::{
    exchange::{DerivedExchange, Exchange, ExchangeRuntime},
    exchange_generated::ExchangeBase,
    Value,
};

use super::{
    diff_book::{BookUpdate, DiffBook},
    LiveChannel, LiveSpec,
};
use crate::exchanges::traits::ExchangeError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::exchanges::ccxt) enum UnsubscribeMode {
    Stock,
    Native,
    Reconnect,
}

pub(in crate::exchanges::ccxt) fn stock_unsubscribe(_channel: LiveChannel) -> UnsubscribeMode {
    UnsubscribeMode::Stock
}

/// Stock unwatch for market data; the all-market liquidation stream has no
/// stock unwatch and owns its URL slot, so removing it closes that slot.
pub(in crate::exchanges::ccxt) fn stock_unsubscribe_except_liquidations(
    channel: LiveChannel,
) -> UnsubscribeMode {
    if channel == LiveChannel::Client(crate::realtime::RealtimeChannel::Liquidations) {
        UnsubscribeMode::Reconnect
    } else {
        UnsubscribeMode::Stock
    }
}

pub(in crate::exchanges::ccxt) enum LiveEvent {
    Data(Value),
    /// A book the provider keeps itself has changed, by unified symbol: see
    /// `LiveProvider::kept_book`.
    Book(String),
    Unsubscribed(String),
}

pub(in crate::exchanges::ccxt) struct Subscription {
    pub topic: String,
    pub hash: String,
    pub snapshot_required: bool,
    /// Set where the topic alone does not say what to unsubscribe.
    pub unsubscribe: Option<Value>,
}

pub(in crate::exchanges::ccxt) enum Incoming {
    Other,
    /// Server-assigned channel IDs fence subscription generations (Bitfinex).
    Subscribed {
        topic: String,
        id: String,
        cleanup: Vec<String>,
    },
    Retired {
        id: String,
        accepted: bool,
    },
    RoutedData {
        id: String,
        snapshot: bool,
    },
    Failure(String),
    Ack {
        topics: Vec<String>,
        unsubscribe: bool,
        accepted: bool,
    },
    Data {
        topic: String,
        snapshot: bool,
    },
    /// Part of a book stock cannot follow. It is kept here, and stock gets a
    /// full book (`Protocol::full_book`) for every change.
    Book {
        topic: String,
        update: BookUpdate,
    },
    /// Answer to `Protocol::ping`.
    Pong,
}

/// Topic-correlated control protocol. Qualify before reuse: unsubscribe ACK
/// must fence the old generation's data; re-add is serialized behind that ACK.
/// Subscribe ACK need not precede data (Apex sends its snapshot first). Without
/// request IDs a delayed duplicate across an entire later retirement cannot be
/// distinguished; protocols lacking ordered unsubscribe semantics must use
/// Reconnect (or a future request-ID-aware adapter), not this implementation.
pub(in crate::exchanges::ccxt) trait Protocol: Send {
    type Core: ExchangeBase;
    const CHANNEL_IDS: bool = false;
    /// Period of the liveness check. The stock transport sends protocol-level
    /// Ping but never looks for the Pong, so a peer that goes silent without
    /// closing is only noticed here. No extra socket or reader is introduced.
    const HEARTBEAT: Option<Duration> = None;
    /// Whole periods without any inbound frame after which the peer is dead.
    const SILENT_PERIODS: u32 = 1;
    /// Application ping the venue answers, sent once per period. `None` when
    /// the server sends heartbeats unasked.
    fn ping(_core: &mut Self::Core) -> Option<Value> {
        None
    }
    /// The defaults leave subscription control to stock (`UnsubscribeMode::Stock`
    /// or `Reconnect`): no topic is ever held and every frame is forwarded.
    fn subscription(spec: &LiveSpec, _timeframes: &Value) -> Result<Subscription, ExchangeError> {
        Ok(Subscription {
            topic: spec.hash.clone(),
            hash: spec.hash.clone(),
            snapshot_required: false,
            unsubscribe: None,
        })
    }
    fn unsubscribe(_topic: &str) -> Value {
        Value::Null
    }
    fn incoming(_message: &Value) -> Incoming {
        Incoming::Other
    }
    /// The message that gives stock a book sent as `Incoming::Book`.
    fn full_book(_topic: &str, _book: &DiffBook) -> Value {
        unreachable!("no diff book on this venue")
    }
    /// Optional override for the incremental-book snapshot replay index. The
    /// default keeps the stock behavior unchanged.
    fn get_cache_index(_core: &Self::Core, _orderbook: &Value, _deltas: &Value) -> Option<Value> {
        None
    }

    /// Opt in only when stock's snapshot driver cannot dispatch `handle_deltas`.
    /// Selection, reset, cache clearing and resolution remain in stock ws_run.
    const REPLAY_BOOK_DELTAS: bool = false;

    /// Dispatch one cached delta to the stock parser. A protocol opting in must
    /// supply a verified dispatch arm; a missing implementation fails loudly.
    fn replay_book_delta(_core: &mut Self::Core, _orderbook: Value, _delta: Value) {
        panic!("buffered book replay has no stock delta dispatcher");
    }

    /// Escape hatch for a stock data handler that is broken upstream: return
    /// the value to resolve on the held subscription hash to bypass stock for
    /// this routed message. The default (`None`) leaves stock in charge.
    fn handle_data(_core: &mut Self::Core, _topic: &str, _message: &Value) -> Option<Value> {
        None
    }
}

struct Held {
    subscription: Subscription,
    retiring: bool,
    unsubscribe_sent: bool,
    awaiting_subscribe: bool,
    awaiting_snapshot: bool,
    channel_id: Option<String>,
    /// The book of `Incoming::Book` updates, and when stock last got it. None
    /// until this subscription's own snapshot, and again once it is in doubt.
    book: Option<(DiffBook, Instant)>,
}

/// A pong shows that every book not updated since is still current. Those that
/// were silent for longer than this are given to stock again, as a feed that
/// only sends changes cannot be told from a stalled one otherwise.
const QUIET_BOOK: Duration = Duration::from_secs(1);

const CONTROL_HASH: &str = "ferris:native-control";
const UNSUBSCRIBE: &str = "ferris_native_unsubscribe";
const HEARTBEAT: &str = "ferris_application_heartbeat";

#[cfg(test)]
mod tests;

/// Used ONLY as the outer ws_run driver. Every dynamic method, including all
/// stock watches/parsers, delegates to the original core except handle_message,
/// optional snapshot hooks, and queued control/heartbeat sends. Nested stock
/// ws_run calls use the same-URL branch and never become competing readers.
pub(in crate::exchanges::ccxt) struct Controlled<C, P> {
    pub core: C,
    held: HashMap<String, Held>,
    routes: HashMap<String, (String, Vec<String>)>,
    seen_ids: HashSet<String>,
    events: VecDeque<Result<LiveEvent, ExchangeError>>,
    /// Full books for stock, in place of the message just intercepted.
    full_books: Vec<Value>,
    url: String,
    /// Liveness checks since the last inbound frame.
    silent_periods: u32,
    /// When the next liveness check is due.
    heartbeat_due: Instant,
    protocol: std::marker::PhantomData<P>,
}

impl<C: ExchangeBase, P: Protocol<Core = C>> Controlled<C, P> {
    pub fn new(core: C) -> Self {
        Self {
            core,
            held: HashMap::new(),
            routes: HashMap::new(),
            seen_ids: HashSet::new(),
            events: VecDeque::new(),
            full_books: Vec::new(),
            url: String::new(),
            silent_periods: 0,
            heartbeat_due: Instant::now(),
            protocol: std::marker::PhantomData,
        }
    }

    pub fn bind_url(&mut self, url: &str) {
        self.url = url.to_string();
        self.silent_periods = 0;
        self.schedule_heartbeat();
    }

    pub fn subscribe(&mut self, spec: &LiveSpec) -> Result<(), ExchangeError> {
        let subscription = P::subscription(spec, &self.core.timeframes)?;
        if self.held.contains_key(&subscription.topic) {
            return Err(ExchangeError::Internal(
                "native topic is still owned or retiring".into(),
            ));
        }
        self.held.insert(
            subscription.topic.clone(),
            Held {
                awaiting_snapshot: subscription.snapshot_required,
                subscription,
                retiring: false,
                unsubscribe_sent: false,
                awaiting_subscribe: true,
                channel_id: None,
                book: None,
            },
        );
        Ok(())
    }

    pub fn unsubscribe(&mut self, spec: &LiveSpec) -> Result<(), ExchangeError> {
        let topic = self
            .held
            .iter_mut()
            .find(|(_, held)| held.subscription.hash == spec.hash)
            .ok_or_else(|| {
                ExchangeError::Internal("native unsubscribe has no owned topic".into())
            })?;
        topic.1.retiring = true;
        // Queue on the stock driver, AFTER any already-queued watch. Sending
        // directly here would race a subscription not yet sent or connected.
        ccxt::exchange_stubs::enqueue_spawn(UNSUBSCRIBE, vec![Value::from(topic.0.as_str())]);
        Ok(())
    }

    pub async fn next(&mut self, url: &str, hashes: &[String]) -> Result<LiveEvent, ExchangeError> {
        // A caller that drops this future while a queued REST seed is awaited
        // also drops the checks drained with it: queue an overdue one again.
        if P::HEARTBEAT.is_some() && Instant::now() >= self.heartbeat_due {
            ccxt::exchange_stubs::enqueue_spawn(HEARTBEAT, vec![]);
        }
        loop {
            if let Some(event) = self.events.pop_front() {
                return event;
            }
            let mut awaited = Vec::with_capacity(hashes.len() + 1);
            awaited.extend_from_slice(hashes);
            awaited.push(CONTROL_HASH.to_string());
            let raw = self
                .ws_run(url.to_string(), awaited, Value::Null, vec![], Value::Null)
                .await;
            if raw.as_str() != Some(CONTROL_HASH) {
                return Ok(LiveEvent::Data(raw));
            }
        }
    }

    fn schedule_heartbeat(&mut self) {
        if let Some(period) = P::HEARTBEAT {
            self.heartbeat_due = Instant::now() + period;
            // Use the stock drive-loop timer queue, not a select that could
            // cancel a snapshot fetch halfway through draining stock work.
            ccxt::exchange_stubs::enqueue_spawn_after(HEARTBEAT, vec![], period.as_millis() as i64);
        }
    }

    /// One liveness check: fail if no frame came since the earlier ones, else
    /// send the venue's ping, whose answer is the frame the next check needs.
    fn heartbeat(&mut self) -> Result<(), ExchangeError> {
        let client = ccxt_pro::pro::ws_client::get_client(&self.url);
        // This timer runs before the next queued frame is read, so a driver
        // that was busy may find the answer received but not dispatched yet.
        if client.as_ref().is_some_and(|c| c.has_queued_messages()) {
            self.silent_periods = 0;
        }
        if self.silent_periods >= P::SILENT_PERIODS {
            return Err(ExchangeError::UpstreamRequest(
                "application heartbeat timed out".into(),
            ));
        }
        self.silent_periods += 1;
        if let Some(ping) = P::ping(&mut self.core) {
            if !client.is_some_and(|client| client.send_text(ping.to_json().to_string())) {
                return Err(ExchangeError::UpstreamRequest(
                    "application heartbeat send failed".into(),
                ));
            }
        }
        self.schedule_heartbeat();
        Ok(())
    }

    fn intercept(&mut self, message: &Value) -> bool {
        self.silent_periods = 0;
        match P::incoming(message) {
            Incoming::Other => false,
            Incoming::Failure(message) => {
                self.fail(message);
                true
            }
            Incoming::Subscribed { topic, id, cleanup } => {
                let Some(held) = self.held.get_mut(&topic) else {
                    self.fail("unmatched native subscribe acknowledgment".into());
                    return true;
                };
                if held.channel_id.as_deref() == Some(&id) {
                    return true; // duplicate; never rewrite stock routing
                }
                if held.channel_id.is_some()
                    || self.seen_ids.contains(&id)
                    || self.seen_ids.len() >= 4096
                {
                    self.fail("reused or excessive native channel IDs".into());
                    return true;
                }
                held.channel_id = Some(id.clone());
                held.awaiting_subscribe = false;
                self.seen_ids.insert(id.clone());
                self.routes.insert(id, (topic.clone(), cleanup));
                if held.retiring {
                    ccxt::exchange_stubs::enqueue_spawn(UNSUBSCRIBE, vec![Value::from(topic)]);
                }
                false // stock must record chanId -> subscription for its parsers
            }
            Incoming::Retired { id, accepted } => {
                let Some((topic, _)) = self.routes.get(&id) else {
                    return true;
                };
                let topic = topic.clone();
                let Some(held) = self.held.get(&topic) else {
                    return true;
                };
                if !held.retiring || !held.unsubscribe_sent {
                    return true;
                }
                if accepted {
                    let (_, cleanup) = self.routes.remove(&id).expect("owned channel");
                    // Stock stores reverse lookup aliases containing the channel
                    // ID as a scalar. Remove only this generation's aliases.
                    if let Some(client) = ccxt_pro::pro::ws_client::get_client(&self.url) {
                        if let Some(subs) = client.subscriptions_value().as_map() {
                            for (key, value) in subs {
                                if value.as_str() == Some(&id) {
                                    ccxt_pro::pro::ws_client::value_subs_remove(&self.url, key);
                                }
                            }
                        }
                    }
                    for key in std::iter::once(id).chain(cleanup) {
                        ccxt_pro::pro::ws_client::value_subs_remove(&self.url, &key);
                    }
                }
                self.ack(vec![topic], true, accepted);
                true
            }
            Incoming::RoutedData { id, snapshot } => {
                if let Some((topic, _)) = self.routes.get(&id) {
                    let topic = topic.clone();
                    if self.data(&topic, snapshot) {
                        return true;
                    }
                    let Some(value) = P::handle_data(&mut self.core, &topic, message) else {
                        return false;
                    };
                    // `data` returned false, so the topic is held and live.
                    let hash = &self.held[&topic].subscription.hash;
                    if let Some(client) = ccxt_pro::pro::ws_client::get_client(&self.url) {
                        client.resolve(hash, value);
                    }
                    true
                } else {
                    if !self.seen_ids.contains(&id) {
                        // Without the subscribe ACK there is no safe way to route
                        // a snapshot. Do not silently lose it and accept deltas.
                        self.fail("native data preceded channel assignment".into());
                    }
                    true
                }
            }
            Incoming::Data { topic, snapshot } => self.data(&topic, snapshot),
            Incoming::Book { topic, update } => {
                self.update_book(&topic, update);
                true
            }
            Incoming::Pong => {
                for (topic, held) in &mut self.held {
                    if let Some((book, sent)) = &mut held.book {
                        if !held.retiring && sent.elapsed() > QUIET_BOOK {
                            *sent = Instant::now();
                            self.full_books.push(P::full_book(topic, book));
                        }
                    }
                }
                false
            }
            Incoming::Ack {
                topics,
                unsubscribe,
                accepted,
            } => {
                self.ack(topics, unsubscribe, accepted);
                true
            }
        }
    }

    fn update_book(&mut self, topic: &str, update: BookUpdate) {
        let Some(held) = self.held.get_mut(topic).filter(|held| !held.retiring) else {
            return;
        };
        let updated = match (held.book.take(), update) {
            (_, BookUpdate::Snapshot { time, levels }) => DiffBook::new(time, levels),
            (
                Some((mut book, sent)),
                BookUpdate::Diff {
                    time,
                    levels,
                    removed,
                },
            ) => match book.apply(time, levels, removed) {
                Ok(false) => {
                    held.book = Some((book, sent));
                    return;
                }
                changed => changed.map(|_| book),
            },
            // Of the subscription before this one.
            (None, BookUpdate::Diff { .. }) => return,
        };
        match updated {
            Ok(book) => {
                self.full_books.push(P::full_book(topic, &book));
                held.book = Some((book, Instant::now()));
            }
            Err(error) => self.fail(format!("lost the order book of {topic}: {error}")),
        }
    }

    fn data(&mut self, topic: &str, snapshot: bool) -> bool {
        let Some(held) = self.held.get_mut(topic) else {
            return true;
        };
        if held.retiring || (held.awaiting_snapshot && !snapshot) {
            return true;
        }
        held.awaiting_snapshot = false;
        false
    }

    /// Ends the session. What is still read until then may follow a message that
    /// was lost, so no book is continued.
    fn fail(&mut self, message: String) {
        for held in self.held.values_mut() {
            held.book = None;
        }
        self.events
            .push_back(Err(ExchangeError::UpstreamRequest(message)));
        self.wake();
    }

    fn wake(&self) {
        if let Some(client) = ccxt_pro::pro::ws_client::get_client(&self.url) {
            client.resolve(CONTROL_HASH, Value::from(CONTROL_HASH));
        }
    }

    fn ack(&mut self, topics: Vec<String>, unsubscribe: bool, accepted: bool) {
        for topic in topics {
            let Some(held) = self.held.get_mut(&topic) else {
                continue;
            };
            if unsubscribe {
                if !held.retiring || !held.unsubscribe_sent {
                    continue;
                }
                if accepted {
                    let held = self.held.remove(&topic).expect("retiring topic");
                    self.events
                        .push_back(Ok(LiveEvent::Unsubscribed(held.subscription.hash)));
                } else {
                    self.events
                        .push_back(Err(ExchangeError::UpstreamRequest(format!(
                            "native unsubscribe rejected for {topic}"
                        ))));
                }
            } else if held.awaiting_subscribe {
                if accepted {
                    // Initial snapshots may precede this ACK. Retirement,
                    // not subscription acknowledgment, fences generations.
                    held.awaiting_subscribe = false;
                } else {
                    self.events
                        .push_back(Err(ExchangeError::UpstreamRequest(format!(
                            "native subscribe rejected for {topic}"
                        ))));
                }
            }
        }
        if !self.events.is_empty() {
            self.wake();
        }
    }
}

impl<C: ExchangeBase, P: Protocol<Core = C>> Deref for Controlled<C, P> {
    type Target = Exchange;
    fn deref(&self) -> &Exchange {
        &self.core
    }
}
impl<C: ExchangeBase, P: Protocol<Core = C>> DerefMut for Controlled<C, P> {
    fn deref_mut(&mut self) -> &mut Exchange {
        &mut self.core
    }
}
// No parser runs on this wrapper: call_dynamic forwards to the original core.
impl<C: ExchangeBase, P: Protocol<Core = C>> DerivedExchange for Controlled<C, P> {}
impl<C: ExchangeBase, P: Protocol<Core = C>> ExchangeBase for Controlled<C, P> {
    fn call_dynamic<'a>(
        &'a mut self,
        method: &'a str,
        args: Vec<Value>,
    ) -> Pin<Box<dyn Future<Output = Value> + Send + 'a>> {
        Box::pin(async move {
            if method == HEARTBEAT {
                // Ignore the duplicate of a check that ran after all.
                if Instant::now() >= self.heartbeat_due {
                    if let Err(error) = self.heartbeat() {
                        self.events.push_back(Err(error));
                        self.wake();
                    }
                }
                return Value::Null;
            }
            if method == UNSUBSCRIBE {
                let topic = args[0].as_str().expect("internal native topic");
                let mut identity = topic.to_string();
                let mut request = None;
                if let Some(held) = self.held.get_mut(topic) {
                    if held.unsubscribe_sent {
                        return Value::Null;
                    }
                    if P::CHANNEL_IDS {
                        let Some(id) = &held.channel_id else {
                            return Value::Null;
                        };
                        identity = id.clone();
                    }
                    held.unsubscribe_sent = true;
                    request = held.subscription.unsubscribe.take();
                }
                let request = request.unwrap_or_else(|| P::unsubscribe(&identity));
                let client = ccxt_pro::pro::ws_client::get_client(&self.url);
                if !client.is_some_and(|client| client.send_text(request.to_json().to_string())) {
                    self.events.push_back(Err(ExchangeError::UpstreamRequest(
                        "native unsubscribe send failed".into(),
                    )));
                    if let Some(client) = ccxt_pro::pro::ws_client::get_client(&self.url) {
                        client.resolve(CONTROL_HASH, Value::from(CONTROL_HASH));
                    }
                }
                return Value::Null;
            }
            // Since ccxt 4.5.93 the base router dispatches each inbound frame
            // by shape (object, JSON array, text); every one must be seen here.
            if matches!(
                method,
                "handle_message" | "handle_list_message" | "handle_text_message"
            ) {
                let consumed = args.get(1).is_some_and(|message| self.intercept(message));
                for book in std::mem::take(&mut self.full_books) {
                    let args = vec![args[0].clone(), book];
                    self.core.call_dynamic("handle_message", args).await;
                }
                if consumed {
                    return Value::Null;
                }
            }
            if method == "get_cache_index" {
                if let (Some(orderbook), Some(deltas)) = (args.first(), args.get(1)) {
                    if let Some(value) = P::get_cache_index(&self.core, orderbook, deltas) {
                        return value;
                    }
                }
            }
            if method == "handle_deltas" && P::REPLAY_BOOK_DELTAS {
                let (Some(orderbook), Some(deltas)) = (args.first(), args.get(1)) else {
                    return Value::Null;
                };
                let Some(deltas) = deltas.as_array() else {
                    return Value::Null;
                };
                if orderbook.as_map().is_none() {
                    return Value::Null;
                }
                // Match stock handle_book_deltas: clone the same Value handle
                // for each delta, in order. Never serialize/rebuild the book:
                // __book_id and book-side handles carry shared mutation state.
                for delta in deltas {
                    P::replay_book_delta(&mut self.core, orderbook.clone(), delta.clone());
                }
                return Value::Null;
            }
            self.core.call_dynamic(method, args).await
        })
    }
}
