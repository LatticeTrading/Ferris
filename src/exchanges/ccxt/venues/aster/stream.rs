//! Aster Pro subscription requests and policy, hashes and URL selection.
use std::{collections::BTreeMap, time::Duration};

use ccxt::{exchange::ExchangeRuntime, Value};
use serde_json::{json, Value as JsonValue};
use tokio::time::Instant;

use crate::{
    exchanges::{
        ccxt::{
            catalog::CatalogMarket,
            stream::{control::LiveEvent, params::field, LiveChannel, LiveSpec},
            venue::Venue,
        },
        traits::ExchangeError,
    },
    realtime::RealtimeChannel,
};

/// In place, without waiting: Aster's answer names no stream, so a retirement
/// simply expires, and a feed that comes back earlier is just asked for again.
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
    (20, 20, Some(20))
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
    core: &mut ccxt_pro::pro::aster::AsterCore,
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
/// socket, every parser, the caches and the message hashes.
pub(in crate::exchanges::ccxt) struct Outbox {
    /// Stream name -> wanted. The last word on a stream wins: Aster ignores a
    /// SUBSCRIBE it already serves and an UNSUBSCRIBE it does not.
    changes: BTreeMap<String, bool>,
    due: Instant,
}

impl Outbox {
    pub fn new() -> Self {
        Self {
            changes: BTreeMap::new(),
            due: Instant::now(),
        }
    }

    pub fn push(&mut self, spec: &LiveSpec, wanted: bool) {
        self.changes.insert(stream_name(spec), wanted);
    }

    async fn ready(&self) {
        if self.changes.is_empty() {
            std::future::pending::<()>().await;
        }
        tokio::time::sleep_until(self.due).await;
    }

    fn flush(&mut self, url: &str) -> Result<(), ExchangeError> {
        self.due = Instant::now() + FLUSH_EVERY;
        let (subscribe, unsubscribe): (Vec<_>, Vec<_>) = std::mem::take(&mut self.changes)
            .into_iter()
            .partition(|(_, wanted)| *wanted);
        let client = ccxt_pro::pro::ws_client::get_client(url);
        // Leaving first keeps a full connection within Aster's 200 streams.
        for (method, streams) in [("UNSUBSCRIBE", unsubscribe), ("SUBSCRIBE", subscribe)] {
            if streams.is_empty() {
                continue;
            }
            let names: Vec<_> = streams.into_iter().map(|(name, _)| name).collect();
            let request = json!({"method": method, "params": names, "id": 1}).to_string();
            if !client.as_ref().is_some_and(|c| c.send_text(request)) {
                return Err(ExchangeError::UpstreamRequest(
                    "aster subscription request could not be sent".into(),
                ));
            }
        }
        Ok(())
    }
}

/// The names stock's watchers build: lower-case native id and channel.
fn stream_name(spec: &LiveSpec) -> String {
    let id = spec.market["id"]
        .as_str()
        .expect("catalog id")
        .to_lowercase();
    match spec.channel {
        LiveChannel::Client(RealtimeChannel::Trades) => format!("{id}@aggTrade"),
        LiveChannel::Client(RealtimeChannel::OrderBook) => {
            format!("{id}@depth{}", spec.depth.expect("fixed book depth"))
        }
        LiveChannel::Client(RealtimeChannel::Ohlcv) => {
            // Every stock timeframe is Aster's own interval name.
            format!("{id}@kline_{}", spec.timeframe.as_deref().unwrap())
        }
        LiveChannel::Client(RealtimeChannel::Liquidations) | LiveChannel::Statistics => {
            unreachable!("not a live feed on this venue")
        }
    }
}

pub(in crate::exchanges::ccxt) async fn next(
    core: &mut ccxt_pro::pro::aster::AsterCore,
    outbox: &mut Outbox,
    url: &str,
    hashes: &[String],
) -> Result<LiveEvent, ExchangeError> {
    loop {
        // Cancelling `ws_run` loses nothing here: Aster's handlers never wait.
        tokio::select! {
            biased;
            _ = outbox.ready() => outbox.flush(url)?,
            data = core.ws_run(
                url.to_string(), hashes.to_vec(), Value::Null, Vec::new(), Value::Null,
            ) => return Ok(LiveEvent::Data(data)),
        }
    }
}
