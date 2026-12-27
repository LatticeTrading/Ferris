//! Aster Pro subscription requests and policy, hashes and URL selection.
use std::{
    collections::BTreeMap,
    future::Future,
    ops::{Deref, DerefMut},
    pin::Pin,
    sync::Arc,
    time::Duration,
};

use ccxt::{
    exchange::{DerivedExchange, Exchange, ExchangeRuntime},
    exchange_generated::ExchangeBase,
    Value,
};
use ccxt_pro::pro::aster::AsterCore;
use serde_json::{json, Value as JsonValue};
use tokio::{sync::Notify, time::Instant};

use crate::{
    exchanges::{
        ccxt::{
            catalog::CatalogMarket,
            stream::{control::LiveEvent, params::field, LiveChannel, LiveSpec},
            venue::Venue,
        },
        traits::ExchangeError,
    },
    models::CcxtOrderBook,
    realtime::RealtimeChannel,
};

use super::book::{self, Books};

/// Settled on the client only to make `ws_run` return after a message that was
/// for Ferris itself.
const BOOK_HASH: &str = "ferris:aster-books";

/// In place, without waiting for Aster's answer: a retirement simply expires, and a feed that comes back earlier is just asked for again.
pub(in crate::exchanges::ccxt) use crate::exchanges::ccxt::stream::control::stock_unsubscribe as unsubscribe_mode;

const VENUE: Venue = Venue::Aster;
pub(in crate::exchanges::ccxt) const CANDLES: bool = true;
pub(in crate::exchanges::ccxt) const UNWATCH_BOOK_LIMIT: bool = false;

/// Upstream connections this venue may hold at once (`live::owner_budget`).
/// One shared connection per product (spot, swap), with headroom.
pub(in crate::exchanges::ccxt) const LIVE_OWNERS: usize = 3;

/// No stock liquidation watcher; nothing is inferred from trades.
pub(in crate::exchanges::ccxt) const LIQUIDATIONS: crate::exchanges::ccxt::stream::LiquidationSource =
    crate::exchanges::ccxt::stream::LiquidationSource::Unsupported(
        "no qualified public liquidation source: stock CCXT Pro 4.5.93 has no liquidation watcher for this venue and its public prints carry no liquidation flag",
    );

pub(in crate::exchanges::ccxt) fn allows(_channel: RealtimeChannel, key: &str) -> bool {
    match key {
        "coin" => true,
        _ => false,
    }
}

pub(in crate::exchanges::ccxt) fn book_depth(
    _market: &CatalogMarket,
) -> (usize, usize, Option<usize>) {
    (20, book::LEVELS, Some(book::LEVELS))
}

pub(in crate::exchanges::ccxt) fn book_params(
    _market: &CatalogMarket,
    _input: &JsonValue,
    _params: &mut JsonValue,
) -> Result<(), ExchangeError> {
    Ok(())
}

pub(in crate::exchanges::ccxt) fn candle_params(
    market: &CatalogMarket,
    input: &JsonValue,
    params: &mut JsonValue,
) -> Result<(), ExchangeError> {
    super::super::shared_stream::candle_params(VENUE, market, input, params, false)
}

pub(in crate::exchanges::ccxt) fn candle_cache_key(
    _timeframe: Option<&str>,
    _params: &JsonValue,
) -> Option<String> {
    None
}

pub(in crate::exchanges::ccxt) fn message_hash(spec: &LiveSpec) -> String {
    match spec.channel {
        LiveChannel::Client(RealtimeChannel::Liquidations) => {
            unreachable!("liquidations never own a feed on this venue")
        }
        LiveChannel::Statistics => "tickers".to_string(),
        LiveChannel::Client(RealtimeChannel::Trades) => format!("trade::{}", spec.symbol),
        LiveChannel::Client(RealtimeChannel::OrderBook) => format!("orderbook:{}", spec.symbol),
        LiveChannel::Client(RealtimeChannel::Ohlcv) => format!(
            "ohlcv:{}:{}",
            spec.symbol,
            spec.timeframe.as_deref().unwrap()
        ),
    }
}

pub(in crate::exchanges::ccxt) fn unsubscribe_hash(spec: &LiveSpec) -> String {
    super::super::shared_stream::unsubscribe_hash(spec)
}

pub(in crate::exchanges::ccxt) async fn url(
    core: &mut AsterCore,
    spec: &LiveSpec,
) -> Result<Value, ExchangeError> {
    Ok(field(
        &core.urls,
        &[
            "api",
            "ws",
            "public",
            spec.market["type"].as_str().unwrap_or("swap"),
        ],
    ))
}

/// Aster closes a connection that sends more than 10 messages a second and may
/// ban an IP it keeps closing. One flush is at most two messages.
const FLUSH_EVERY: Duration = Duration::from_millis(250);

/// The (un)subscriptions of one connection that are not sent yet.
///
/// Workaround for ccxt 4.5.93 (also in 4.5.95): stock's watch and unwatch copy
/// the list of stream names into the request before filling it and so ask for
/// `"params":[]`, which Aster accepts and then sends nothing. Ferris therefore
/// writes these requests itself and never calls stock's; stock still owns the
/// socket, the trade and candle parsers, their caches and the message hashes.
struct Outbox {
    /// Stream name -> wanted. The last word on a stream wins: Aster ignores a
    /// SUBSCRIBE it already serves and an UNSUBSCRIBE it does not.
    changes: BTreeMap<String, bool>,
    due: Instant,
    /// The id of the last request; the answer repeats it.
    request: u64,
}

impl Outbox {
    fn due(&self) -> Option<Instant> {
        (!self.changes.is_empty()).then_some(self.due)
    }

    /// The streams now asked for, and the id of that request.
    fn flush(&mut self, url: &str) -> Result<(Vec<String>, u64), ExchangeError> {
        self.due = Instant::now() + FLUSH_EVERY;
        let (subscribe, unsubscribe): (Vec<_>, Vec<_>) = std::mem::take(&mut self.changes)
            .into_iter()
            .partition(|(_, wanted)| *wanted);
        let names = |streams: Vec<(String, bool)>| -> Vec<String> {
            streams.into_iter().map(|(name, _)| name).collect()
        };
        let subscribe = names(subscribe);
        let client = ccxt_pro::pro::ws_client::get_client(url);
        // Leaving first keeps a full connection within Aster's 200 streams.
        for (method, streams) in [
            ("UNSUBSCRIBE", &names(unsubscribe)),
            ("SUBSCRIBE", &subscribe),
        ] {
            if streams.is_empty() {
                continue;
            }
            self.request += 1;
            let request =
                json!({"method": method, "params": streams, "id": self.request}).to_string();
            if !client.as_ref().is_some_and(|c| c.send_text(request)) {
                return Err(ExchangeError::UpstreamRequest(
                    "aster subscription request could not be sent".into(),
                ));
            }
        }
        Ok((subscribe, self.request))
    }
}

/// The names stock's watchers build: lower-case native id and channel.
fn stream_name(spec: &LiveSpec) -> String {
    let id = book::native_id(spec);
    match spec.channel {
        LiveChannel::Client(RealtimeChannel::Trades) => {
            format!("{}@aggTrade", id.to_lowercase())
        }
        LiveChannel::Client(RealtimeChannel::OrderBook) => book::stream_name(id),
        LiveChannel::Client(RealtimeChannel::Ohlcv) => {
            // Every stock timeframe is Aster's own interval name.
            format!(
                "{}@kline_{}",
                id.to_lowercase(),
                spec.timeframe.as_deref().unwrap()
            )
        }
        LiveChannel::Client(RealtimeChannel::Liquidations) | LiveChannel::Statistics => {
            unreachable!("not a live feed on this venue")
        }
    }
}

/// Stock's core as the driver of one connection. Everything but the books and
/// the answers to subscription requests goes through to it.
pub(in crate::exchanges::ccxt) struct Provider {
    core: AsterCore,
    outbox: Outbox,
    books: Books,
    /// The address of the connection.
    url: String,
    /// A REST book has arrived.
    arrived: Arc<Notify>,
    failure: Option<ExchangeError>,
}

impl Provider {
    pub fn new(core: AsterCore) -> Self {
        Self {
            core,
            outbox: Outbox {
                changes: BTreeMap::new(),
                due: Instant::now(),
                request: 0,
            },
            books: Books::new(),
            url: String::new(),
            arrived: Arc::default(),
            failure: None,
        }
    }

    pub fn bind_url(&mut self, url: &str) {
        self.url = url.to_string();
    }

    pub async fn url(&mut self, spec: &LiveSpec) -> Result<Value, ExchangeError> {
        url(&mut self.core, spec).await
    }

    pub fn enqueue(&mut self, spec: &LiveSpec, wanted: bool) -> Result<(), ExchangeError> {
        if spec.channel == LiveChannel::Client(RealtimeChannel::OrderBook) {
            if wanted {
                self.books.watch(spec, &self.core.urls)?;
            } else {
                self.books.leave(spec);
            }
        }
        self.outbox.changes.insert(stream_name(spec), wanted);
        Ok(())
    }

    /// The book `LiveEvent::Book` announced: see `Books::view`.
    pub fn book(&mut self, spec: &LiveSpec, wanted: usize) -> Option<(CcxtOrderBook, usize)> {
        self.books.view(spec, wanted, &self.arrived)
    }

    pub async fn next(&mut self, url: &str, hashes: &[String]) -> Result<LiveEvent, ExchangeError> {
        let mut awaited = Vec::with_capacity(hashes.len() + 1);
        awaited.extend_from_slice(hashes);
        awaited.push(BOOK_HASH.to_string());
        let arrived = Arc::clone(&self.arrived);
        loop {
            if let Some(error) = self.failure.take() {
                return Err(error);
            }
            self.books.settle(&self.arrived);
            if let Some(symbol) = self.books.next_changed() {
                return Ok(LiveEvent::Book(symbol));
            }
            let (due, lost) = (self.outbox.due(), self.books.lost_at());
            // Cancelling `ws_run` loses nothing here: Aster's handlers never wait.
            tokio::select! {
                biased;
                _ = at(due) => {
                    let (streams, request) = self.outbox.flush(url)?;
                    self.books.requested(&streams, request);
                }
                _ = arrived.notified() => {}
                _ = at(lost) => return Err(ExchangeError::UpstreamRequest(
                    "aster: an order book lost a change and could not be read again".into(),
                )),
                data = self.ws_run(
                    url.to_string(), awaited.clone(), Value::Null, Vec::new(), Value::Null,
                ) => if data.as_str() != Some(BOOK_HASH) {
                    return Ok(LiveEvent::Data(data));
                },
            }
        }
    }

    /// Whether `message` was for Ferris itself.
    fn intercept(&mut self, message: &Value) -> bool {
        let answered = ccxt::value::get_value_k(message, "id").as_i64();
        if let Some(request) = answered.and_then(|id| u64::try_from(id).ok()) {
            // A refusal names no stream either; the book's own deadline asks again.
            if ccxt::value::get_value_k(message, "error").is_null()
                && ccxt::value::get_value_k(message, "code").is_null()
            {
                self.books.accepted(request, &self.arrived);
            }
            return true;
        }
        let data = ccxt::value::get_value_k(message, "data");
        if ccxt::value::get_value_k(&data, "e").as_str() != Some("depthUpdate") {
            return false;
        }
        if let Err(error) = self.books.change(&data, &self.arrived) {
            self.failure = Some(error);
        }
        if let Some(client) = ccxt_pro::pro::ws_client::get_client(&self.url) {
            client.resolve(BOOK_HASH, Value::from(BOOK_HASH));
        }
        true
    }
}

async fn at(time: Option<Instant>) {
    match time {
        Some(time) => tokio::time::sleep_until(time).await,
        None => std::future::pending().await,
    }
}

impl Deref for Provider {
    type Target = Exchange;
    fn deref(&self) -> &Exchange {
        &self.core
    }
}
impl DerefMut for Provider {
    fn deref_mut(&mut self) -> &mut Exchange {
        &mut self.core
    }
}
// No parser runs on this wrapper: call_dynamic forwards to the original core.
impl DerivedExchange for Provider {}
impl ExchangeBase for Provider {
    fn call_dynamic<'a>(
        &'a mut self,
        method: &'a str,
        args: Vec<Value>,
    ) -> Pin<Box<dyn Future<Output = Value> + Send + 'a>> {
        Box::pin(async move {
            if method == "handle_message"
                && args.get(1).is_some_and(|message| self.intercept(message))
            {
                return Value::Null;
            }
            self.core.call_dynamic(method, args).await
        })
    }
}
