//! Stock Pro cores and shared multi-hash driver/cache operations.

use std::sync::Arc;

use ccxt::{exchange::ExchangeRuntime, exchange_generated::ExchangeBase, Value};
use futures_util::FutureExt;
use serde_json::json;

use crate::{
    exchanges::{
        ccxt::{catalog::CatalogMarket, venue::Venue, venues},
        traits::ExchangeError,
    },
    realtime::RealtimeChannel,
};

use super::{
    control::{Controlled, LiveEvent, UnsubscribeMode},
    panic_error,
    params::field,
    spec::{LiveChannel, LiveSpec},
};

/// Result of one read of the stock liquidation cache.
#[derive(Default)]
pub(in crate::exchanges::ccxt) struct UnreadLiquidations {
    /// Unread rows the cache still held, oldest first.
    pub rows: Vec<Value>,
    /// Unread rows the cache had already evicted.
    pub lost: u64,
}

// Concrete cores are deliberately not typed wrappers: ExchangeRuntime's
// multi-hash driver must own ALL channels at an actual URL, not await them in turn.
pub(in crate::exchanges::ccxt) enum LiveProvider {
    Binance(ccxt_pro::pro::binance::BinanceCore),
    Bybit(venues::bybit::stream::Provider),
    Hyperliquid(venues::hyperliquid::stream::Provider),
    Lighter(venues::lighter::stream::Provider),
    Aster(venues::aster::stream::Provider),
    Extended(ccxt_pro::pro::extended::ExtendedCore),
    Apex(venues::apex::stream::Provider),
    Bitfinex(venues::bitfinex::stream::Provider),
    Kucoin(venues::kucoin::stream::Provider),
    Nado(venues::nado::stream::Provider),
}

macro_rules! dispatch {
    ($provider:expr, $core:ident => $body:expr) => {
        match $provider {
            LiveProvider::Binance($core) => $body,
            LiveProvider::Bybit($core) => $body,
            LiveProvider::Hyperliquid($core) => $body,
            LiveProvider::Lighter($core) => $body,
            LiveProvider::Aster($core) => $body,
            LiveProvider::Extended($core) => $body,
            LiveProvider::Apex($core) => $body,
            LiveProvider::Bitfinex($core) => $body,
            LiveProvider::Kucoin($core) => $body,
            LiveProvider::Nado($core) => $body,
        }
    };
}

impl LiveProvider {
    pub(in crate::exchanges::ccxt) fn new(spec: &LiveSpec, slot: Option<usize>) -> Self {
        let mut config = spec.config.for_scope(spec.venue, spec.scope);
        let markets = match &spec.catalog {
            // Statistics resolves rows for every loaded market: seed them all so
            // the stock parser names each row instead of building a synthetic one.
            Some(watch) => watch
                .load()
                .catalog
                .entries()
                .iter()
                .map(|entry| Value::from_json(&entry.raw))
                .collect(),
            None => vec![Value::from_json(&spec.market)],
        };
        ccxt::set_value(&mut config, &Value::from("markets"), Value::from(markets));
        if let Some(slot) = slot {
            let mut options = ccxt::value::get_value_k(&config, "options");
            ccxt::set_value(
                &mut options,
                &Value::from("streamIndex"),
                Value::Int(slot as i64 - 1),
            );
            ccxt::set_value(&mut config, &Value::from("options"), options);
        }
        let config = Some(config);
        match spec.venue {
            Venue::Binance => Self::Binance(ccxt_pro::pro::binance::BinanceCore::new(config)),
            Venue::Bybit => Self::Bybit(Controlled::new(ccxt_pro::pro::bybit::BybitCore::new(
                config,
            ))),
            Venue::Hyperliquid => {
                let mut core = ccxt_pro::pro::hyperliquid::HyperliquidCore::new(config);
                if let Some(watch) = &spec.catalog {
                    let snapshot = watch.load();
                    for entry in snapshot.catalog.entries() {
                        venues::hyperliquid::stream::index_market(&mut core, &entry.raw);
                    }
                } else {
                    venues::hyperliquid::stream::index_market(&mut core, &spec.market);
                }
                Self::Hyperliquid(Controlled::new(core))
            }
            Venue::Lighter => Self::Lighter(Controlled::new(
                ccxt_pro::pro::lighter::LighterCore::new(config),
            )),
            Venue::Aster => Self::Aster(venues::aster::stream::Provider::new(
                ccxt_pro::pro::aster::AsterCore::new(config),
            )),
            Venue::Apex => Self::Apex(venues::apex::stream::provider(config)),
            Venue::Bitfinex => Self::Bitfinex(venues::bitfinex::stream::provider(config)),
            Venue::Kucoin => Self::Kucoin(venues::kucoin::stream::provider(config)),
            Venue::Nado => Self::Nado(venues::nado::stream::provider(config)),
            Venue::Extended => {
                Self::Extended(super::super::venues::extended::stream::provider(config))
            }
        }
    }

    pub(in crate::exchanges::ccxt) async fn url(
        &mut self,
        spec: &LiveSpec,
    ) -> Result<String, ExchangeError> {
        let url = match self {
            Self::Binance(core) => super::super::venues::binance::stream::url(core, spec).await?,
            Self::Bybit(core) => {
                super::super::venues::bybit::stream::url(&mut core.core, spec).await?
            }
            Self::Hyperliquid(core) => {
                super::super::venues::hyperliquid::stream::url(&mut core.core, spec).await?
            }
            Self::Lighter(core) => {
                super::super::venues::lighter::stream::url(&mut core.core, spec).await?
            }
            Self::Aster(core) => core.url(spec).await?,
            Self::Apex(core) => venues::apex::stream::url(&mut core.core, spec).await?,
            Self::Bitfinex(core) => venues::bitfinex::stream::url(&mut core.core, spec).await?,
            Self::Kucoin(core) => venues::kucoin::stream::url(&mut core.core, spec).await?,
            Self::Nado(core) => venues::nado::stream::url(&mut core.core, spec).await?,
            Self::Extended(core) => super::super::venues::extended::stream::url(core, spec).await?,
        };
        url.as_str()
            .filter(|s| s.starts_with("ws://") || s.starts_with("wss://"))
            .map(str::to_string)
            .ok_or_else(|| ExchangeError::UpstreamData("invalid stock websocket URL".into()))
    }

    /// KuCoin mints its public WebSocket URL from a REST `bullet-public`
    /// negotiation carrying an expiring token. The stable `url()` value is only
    /// an owner identity; a fresh session URL is negotiated on every connect.
    pub(in crate::exchanges::ccxt) async fn session_url(
        &mut self,
        spec: &LiveSpec,
    ) -> Result<String, ExchangeError> {
        match self {
            Self::Kucoin(core) => venues::kucoin::stream::session_url(&mut core.core, spec).await,
            _ => Err(ExchangeError::Internal(
                "session URL negotiation is only defined for KuCoin".into(),
            )),
        }
    }

    /// Bind every stock watch to the actual session URL, including its fresh
    /// connection timestamp. Owner/preparation identity stays timestamp-free.
    pub(in crate::exchanges::ccxt) fn bind_url(&mut self, url: &str) {
        match self {
            Self::Bybit(core) => core.bind_url(url),
            Self::Hyperliquid(core) => core.bind_url(url),
            Self::Lighter(core) => core.bind_url(url),
            Self::Apex(core) => core.bind_url(url),
            Self::Bitfinex(core) => core.bind_url(url),
            Self::Kucoin(core) => core.bind_url(url),
            Self::Nado(core) => core.bind_url(url),
            Self::Aster(core) => core.bind_url(url),
            Self::Binance(_) | Self::Extended(_) => {}
        }
        if let Self::Kucoin(core) = self {
            venues::kucoin::stream::bind_url(&mut core.core, url);
        }
        if let Self::Hyperliquid(core) = self {
            venues::hyperliquid::stream::bind_url(&mut core.core, url);
        }
        if let Self::Apex(core) = self {
            ccxt::set_value(
                &mut core.options,
                &Value::from("wsPublicUrl"),
                Value::from(url),
            );
        }
    }

    /// Dial `url` exactly as stock `ws_run` would (same proxy, upgrade headers
    /// and binary decompression), so the session's cancellable `ws_run` calls
    /// find the socket already connected.
    ///
    /// ccxt 4.5.93 `ensure_client` is not cancel-safe: it claims the dial with
    /// a `connecting` flag that only its error paths clear. Dropping `ws_run`
    /// mid-dial (our `select!` does on every subscription change) strands the
    /// claim and every later `ws_run` on that URL waits forever. Only shutdown
    /// may cancel this call, and the worker then drops the slot anyway.
    pub(in crate::exchanges::ccxt) async fn connect(&self, url: &str) -> Result<(), ExchangeError> {
        let (proxy, headers, decompress) = dispatch!(self, core => {
            let proxy = [&core.wsProxy, &core.ws_proxy, &core.wssProxy]
                .into_iter()
                .find_map(|v| v.as_str().filter(|s| !s.is_empty()).map(str::to_owned));
            let decompress = ccxt::get_value(&core.options, &Value::from("decompressBinary"))
                != Value::Bool(false);
            let headers = field(&core.options, &["ws", "options", "headers"]);
            (proxy, headers, decompress)
        });
        let headers: Vec<(String, String)> = headers
            .as_map()
            .map(|map| {
                map.iter()
                    .filter_map(|(key, value)| match value {
                        Value::Str(s) => Some((key.clone(), s.to_string())),
                        Value::Int(n) => Some((key.clone(), n.to_string())),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default();
        ccxt_pro::pro::ws_client::ensure_client_with_headers(url, &headers, proxy, decompress)
            .await
            .map(drop)
            .map_err(ExchangeError::UpstreamRequest)
    }

    pub(super) fn slots(&self, spec: &LiveSpec) -> Result<Option<usize>, ExchangeError> {
        match self {
            Self::Binance(core) => venues::binance::stream::slots(core, spec),
            _ => Ok(None),
        }
    }

    pub(in crate::exchanges::ccxt) fn add_market(&mut self, spec: &LiveSpec) {
        if let Some(watch) = &spec.catalog {
            self.add_catalog(watch.load().catalog.entries());
            return;
        }
        dispatch!(self, core => {
            if ccxt::value::get_value_k(&core.markets, &spec.symbol).is_null() {
                let mut markets = core.markets.clone();
                ccxt::set_value(&mut markets, &Value::from(spec.symbol.as_str()), Value::from_json(&spec.market));
                core.set_markets(markets, &[]);
            }
        });
        if let Self::Hyperliquid(core) = self {
            venues::hyperliquid::stream::index_market(&mut core.core, &spec.market);
        }
        if let Self::Apex(core) = self {
            venues::apex::stream::index_market_ids(&mut core.core);
        }
    }

    /// Merge catalog rows the live core has not seen yet. The statistics feed
    /// calls this when the shared catalog cell advances, so a newly listed
    /// market is parseable without restarting the shared URL.
    pub(in crate::exchanges::ccxt) fn add_catalog(&mut self, entries: &[CatalogMarket]) {
        if let Self::Hyperliquid(core) = self {
            for entry in entries {
                venues::hyperliquid::stream::index_market(&mut core.core, &entry.raw);
            }
        }
        dispatch!(self, core => {
            let mut markets = core.markets.clone();
            let mut changed = false;
            for entry in entries {
                if ccxt::value::get_value_k(&markets, &entry.ccxt_symbol).is_null() {
                    ccxt::set_value(
                        &mut markets,
                        &Value::from(entry.ccxt_symbol.as_str()),
                        Value::from_json(&entry.raw),
                    );
                    changed = true;
                }
            }
            if changed {
                core.set_markets(markets, &[]);
            }
        });
    }

    pub(in crate::exchanges::ccxt) fn unsubscribe_mode(spec: &LiveSpec) -> UnsubscribeMode {
        venues::dispatch!(spec.venue, exchange => exchange::stream::unsubscribe_mode(spec.channel))
    }

    pub(in crate::exchanges::ccxt) fn enqueue(
        &mut self,
        spec: &LiveSpec,
        unwatch: bool,
    ) -> Result<(), ExchangeError> {
        if unwatch && Self::unsubscribe_mode(spec) == UnsubscribeMode::Reconnect {
            return Err(ExchangeError::Internal(
                "reconnect-only feed cannot unwatch".into(),
            ));
        }
        if let Self::Apex(core) = self {
            if unwatch {
                return core.unsubscribe(spec);
            }
            core.subscribe(spec)?;
        }
        if let Self::Bitfinex(core) = self {
            if unwatch {
                return core.unsubscribe(spec);
            }
            core.subscribe(spec)?;
        }
        if let Self::Aster(core) = self {
            return core.enqueue(spec, !unwatch);
        }
        if let Self::Hyperliquid(core) = self {
            // Its other channels stay under stock control.
            if Self::unsubscribe_mode(spec) == UnsubscribeMode::Native {
                if unwatch {
                    return core.unsubscribe(spec);
                }
                core.subscribe(spec)?;
            }
        }
        let symbol = Value::from(spec.symbol.as_str());
        let params = Value::from_json(&spec.params);
        if spec.channel == LiveChannel::Statistics {
            spec.statistics_feed().enqueue(spec, unwatch);
            return Ok(());
        }
        let limit = spec
            .depth
            .map(|depth| Value::Int(depth as i64))
            .unwrap_or_default();
        let timeframe = Value::from(spec.timeframe.as_deref().unwrap_or("1m"));
        let (method, args) = match (spec.channel.client().expect("client channel"), unwatch) {
            (RealtimeChannel::Trades, false) => (
                "watch_trades",
                vec![symbol, Value::Null, Value::Null, params],
            ),
            (RealtimeChannel::OrderBook, false) => {
                ("watch_order_book", vec![symbol, limit, params])
            }
            (RealtimeChannel::Ohlcv, false) => (
                "watch_ohlcv",
                vec![symbol, timeframe, Value::Null, Value::Null, params],
            ),
            (RealtimeChannel::Trades, true) => ("un_watch_trades", vec![symbol, params]),
            (RealtimeChannel::OrderBook, true) => {
                let mut params = params;
                if venues::dispatch!(spec.venue, exchange => exchange::stream::UNWATCH_BOOK_LIMIT) {
                    ccxt::set_value(&mut params, &Value::from("limit"), limit);
                }
                ("un_watch_order_book", vec![symbol, params])
            }
            (RealtimeChannel::Ohlcv, true) => ("un_watch_ohlcv", vec![symbol, timeframe, params]),
            (RealtimeChannel::Liquidations, false)
                if spec.symbol == crate::realtime::ALL_MARKETS =>
            {
                (
                    "watch_liquidations_for_symbols",
                    vec![Value::Null, Value::Null, Value::Null, params],
                )
            }
            (RealtimeChannel::Liquidations, false) => (
                "watch_liquidations",
                vec![symbol, Value::Null, Value::Null, params],
            ),
            // Stock has no unWatchLiquidations. Bybit's generic topic unwatch
            // retires exactly this topic; a venue without one is reconnect-only
            // and was rejected above.
            (RealtimeChannel::Liquidations, true) => (
                "un_watch_topics",
                vec![
                    Value::from(spec.url.as_str()),
                    Value::from("liquidations"),
                    Value::from(vec![symbol]),
                    Value::from(vec![Value::from(spec.unsubscribe_hash().as_str())]),
                    Value::from(vec![Value::from(spec.hash.as_str())]),
                    Value::from(vec![Value::from(
                        format!(
                            "allLiquidation.{}",
                            spec.market["id"].as_str().unwrap_or_default()
                        )
                        .as_str(),
                    )]),
                    params,
                ],
            ),
        };
        // Native watches invoked inside the single ws_run loop register their
        // stock frames and return via its same-URL nested branch. They must not
        // be awaited sequentially on quiet per-channel futures.
        ccxt::exchange_stubs::enqueue_spawn(method, args);
        Ok(())
    }

    pub(in crate::exchanges::ccxt) async fn next(
        &mut self,
        url: &str,
        hashes: &[String],
    ) -> Result<LiveEvent, ExchangeError> {
        std::panic::AssertUnwindSafe(async {
            macro_rules! stock {
                ($core:expr) => {
                    Ok(LiveEvent::Data(
                        $core
                            .ws_run(
                                url.to_string(),
                                hashes.to_vec(),
                                Value::Null,
                                Vec::new(),
                                Value::Null,
                            )
                            .await,
                    ))
                };
            }
            match self {
                Self::Bybit(core) => core.next(url, hashes).await,
                Self::Hyperliquid(core) => core.next(url, hashes).await,
                Self::Lighter(core) => core.next(url, hashes).await,
                Self::Apex(core) => core.next(url, hashes).await,
                Self::Bitfinex(core) => core.next(url, hashes).await,
                Self::Kucoin(core) => core.next(url, hashes).await,
                Self::Nado(core) => core.next(url, hashes).await,
                Self::Binance(core) => stock!(core),
                Self::Aster(core) => core.next(url, hashes).await,
                Self::Extended(core) => stock!(core),
            }
        })
        .catch_unwind()
        .await
        .map_err(panic_error)?
    }

    /// The `wanted` best levels a side of a book `LiveEvent::Book` announced, and
    /// the depth they can serve (as `convert_book_to_depth`). `None` when it is
    /// no longer in step with the venue.
    pub(in crate::exchanges::ccxt) fn kept_book(
        &mut self,
        spec: &LiveSpec,
        wanted: usize,
    ) -> Option<(crate::models::CcxtOrderBook, usize)> {
        match self {
            Self::Aster(core) => core.book(spec, wanted),
            _ => None,
        }
    }

    pub(in crate::exchanges::ccxt) fn cache(&self, spec: &LiveSpec) -> Value {
        if spec.channel == LiveChannel::Statistics {
            return spec.statistics_feed().cache(self);
        }
        dispatch!(self, core => match spec.channel.client().expect("client channel") {
            RealtimeChannel::OrderBook => ccxt::value::get_value_k(&core.orderbooks, &spec.symbol),
            RealtimeChannel::Trades => ccxt::value::get_value_k(&core.trades, &spec.symbol),
            RealtimeChannel::Ohlcv => field(&core.ohlcvs, &[&spec.symbol, spec.candle_key()]),
            // One stock cache holds every market's liquidations; rows are
            // read through `new_liquidations`, never routed by cache identity.
            RealtimeChannel::Liquidations => Value::Null,
        })
    }

    /// Stock liquidation structures appended since the previous call, oldest
    /// first, for every market of this URL. Stock settles each awaited hash
    /// with only the latest row, so a frame carrying several liquidations (or
    /// two frames before the driver is polled) would lose rows; the stock
    /// cache keeps them all and counts the unread ones.
    ///
    /// The cache is bounded by stock. More unread rows than it holds means the
    /// oldest were evicted before this read: the survivors are returned and
    /// the evicted ones counted, instead of failing the connection that other
    /// channels share.
    pub(in crate::exchanges::ccxt) fn new_liquidations(&mut self) -> UnreadLiquidations {
        let mut cache = match self {
            Self::Binance(core) => core.liquidations.clone(),
            Self::Bybit(core) => core.liquidations.clone(),
            _ => return UnreadLiquidations::default(),
        };
        if cache.is_null() {
            return UnreadLiquidations::default();
        }
        let unread = cache.get_limit(Value::Null, Value::Null);
        let Some(unread) = unread.as_i64().filter(|unread| *unread > 0) else {
            return UnreadLiquidations::default();
        };
        let held = ccxt::runtime::get_array_length(&cache)
            .as_i64()
            .map_or(unread, |size| size.max(0));
        let readable = unread.min(held);
        let rows = dispatch!(self, core => core.filter_by_since_limit(cache, &[
            Value::Null, Value::Int(readable), Value::from("timestamp"), Value::Bool(true),
        ]));
        UnreadLiquidations {
            rows: rows.as_array().cloned().unwrap_or_default(),
            lost: (unread - readable) as u64,
        }
    }

    /// Empty and release the stock liquidation cache at the end of a session.
    /// The process-wide stock store never frees a cache cell, so rows left in
    /// one would stay in memory after the connection is gone.
    pub(in crate::exchanges::ccxt) fn clear_liquidations(&mut self) {
        let cache = match self {
            Self::Binance(core) => &mut core.liquidations,
            Self::Bybit(core) => &mut core.liquidations,
            _ => return,
        };
        if !cache.is_null() {
            cache.clear();
            *cache = Value::Null;
        }
    }

    pub(in crate::exchanges::ccxt) fn incremental(
        &self,
        spec: &LiveSpec,
        mut cache: Value,
    ) -> Result<Value, ExchangeError> {
        if spec.channel == LiveChannel::Statistics {
            // Tickers are a live keyed map, not an append-only cache: the
            // statistics path compares per-symbol cache pointers itself.
            return Ok(cache);
        }
        let limit = cache.get_limit(Value::from(spec.symbol.as_str()), Value::Null);
        if limit
            .as_i64()
            .zip(ccxt::runtime::get_array_length(&cache).as_i64())
            .is_some_and(|(count, size)| count > size)
        {
            return Err(ExchangeError::UpstreamData(
                "stock incremental cache overflow".into(),
            ));
        }
        Ok(dispatch!(self, core => core.filter_by_since_limit(cache, &[
            Value::Null, limit,
            if spec.channel == LiveChannel::Client(RealtimeChannel::Trades) { Value::from("timestamp") } else { Value::Int(0) },
            Value::Bool(true),
        ])))
    }

    pub(in crate::exchanges::ccxt) fn clear_feed(&mut self, spec: &LiveSpec) {
        if spec.channel == LiveChannel::Statistics {
            spec.statistics_feed().clear_cache(self);
            return;
        }
        if spec.channel == LiveChannel::Client(RealtimeChannel::Liquidations) {
            // The stock liquidation cache is shared by every market of the
            // URL and bounded by stock; one feed leaving must not clear it.
            return;
        }
        let mut cache = self.cache(spec);
        if spec.channel == LiveChannel::Client(RealtimeChannel::OrderBook) {
            cache.reset(Value::from_json(&json!({"bids": [], "asks": []})));
            ccxt::set_value(
                &mut cache,
                &Value::from("cache"),
                Value::from(Vec::<Value>::new()),
            );
        } else {
            cache.clear();
        }
        dispatch!(self, core => {
            let map = match spec.channel.client().expect("client channel") {
                RealtimeChannel::OrderBook => &mut core.orderbooks,
                RealtimeChannel::Trades => &mut core.trades,
                RealtimeChannel::Ohlcv => &mut core.ohlcvs,
                RealtimeChannel::Liquidations => unreachable!("returned above"),
            };
            if let Value::Dict(map) = map {
                if spec.channel == LiveChannel::Client(RealtimeChannel::Ohlcv) {
                    if let Some(Value::Dict(timeframes)) = Arc::make_mut(map).get_mut(&spec.symbol) {
                        Arc::make_mut(timeframes).shift_remove(spec.candle_key());
                    }
                } else {
                    Arc::make_mut(map).shift_remove(&spec.symbol);
                }
            }
        });
    }

    pub(in crate::exchanges::ccxt) fn clear_retained(&self, cache: Option<Value>) {
        if let Some(mut cache) = cache {
            if ccxt::value::get_value_k(&cache, "__book_id")
                .as_i64()
                .is_some()
            {
                cache.reset(Value::from_json(&json!({"bids": [], "asks": []})));
                ccxt::set_value(
                    &mut cache,
                    &Value::from("cache"),
                    Value::from(Vec::<Value>::new()),
                );
            } else {
                cache.clear();
            }
        }
    }

    pub(in crate::exchanges::ccxt) fn expire_unsubscribe(&self, url: &str, spec: &LiveSpec) {
        let unsubscribe = spec.unsubscribe_hash();
        dispatch!(self, core => core.clean_unsubscription(
            ccxt_pro::pro::ws_client::client_value(url), Value::from(spec.hash.as_str()),
            Value::from(unsubscribe.as_str()), &[],
        ));
        if let Some(client) = ccxt_pro::pro::ws_client::get_client(url) {
            // Only this retired feed's settlements: never drain the shared
            // source queue or discard an unrelated warm hash.
            let hashes = [spec.hash.clone(), unsubscribe];
            while client.take_settled(&hashes).is_some() {}
        }
    }
}
