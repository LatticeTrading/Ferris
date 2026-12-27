//! Stock Pro dispatch and request policy. CCXT owns parsing and book maintenance.

use std::sync::Arc;

use serde_json::{json, Value as JsonValue};

use crate::{
    exchanges::traits::ExchangeError,
    orderbook::BookAmountMode,
    realtime::{RealtimeChannel, RealtimeTopic},
};

use super::{
    catalog::catalog_scope,
    owner::CatalogSnapshot,
    venue::{CatalogScope, Provider, ProviderConfig, Venue},
    venues,
};

pub(in crate::exchanges::ccxt) mod control;
pub(in crate::exchanges::ccxt) mod diff_book;
pub(in crate::exchanges::ccxt) mod params;
mod provider;
mod spec;
pub(in crate::exchanges::ccxt) mod statistics;

use params::{integer, string, unsupported};
pub(super) use provider::LiveProvider;
pub(in crate::exchanges::ccxt) use spec::LiquidationSource;
pub(crate) use spec::{LiveChannel, LiveSpec, PreparedTopic};

pub(super) fn live_scope(
    venue: Venue,
    channel: RealtimeChannel,
    params: &JsonValue,
) -> Result<CatalogScope, ExchangeError> {
    use RealtimeChannel::*;
    if channel == OrderBook {
        BookAmountMode::parse(params)?;
    }
    if channel == Liquidations {
        // Rejected before any catalog load: an unsupported venue costs no I/O.
        if let LiquidationSource::Unsupported(reason) =
            venues::dispatch!(venue, exchange => exchange::stream::LIQUIDATIONS)
        {
            return Err(unsupported(venue, reason));
        }
    }
    if channel == Ohlcv && !venues::dispatch!(venue, exchange => exchange::stream::CANDLES) {
        return Err(unsupported(venue, "stock CCXT Pro has no candle watcher"));
    }
    let map = params
        .as_object()
        .ok_or_else(|| ExchangeError::BadSymbol("`params` must be an object or null".into()))?;
    for key in map.keys().map(String::as_str) {
        let allowed = match key {
            "type" | "category" | "subType" | "settle" => true,
            "levels" | "depth" | "limit" | "amountUnit" => channel == OrderBook,
            "timeframe" | "interval" => channel == Ohlcv,
            _ => venues::dispatch!(venue, exchange => exchange::stream::allows(channel, key)),
        };
        if !allowed {
            return Err(unsupported(
                venue,
                &format!("unsupported live parameter `{key}`"),
            ));
        }
    }
    let scope = catalog_scope(venue, params)?;
    Ok(venue.data_scope(scope))
}

pub(super) async fn prepare_live(
    venue: Venue,
    channel: RealtimeChannel,
    mut topic: RealtimeTopic,
    catalog: Arc<CatalogSnapshot>,
    provider: &Provider,
    config: &ProviderConfig,
) -> Result<PreparedTopic, ExchangeError> {
    use RealtimeChannel::*;
    let source = (channel == Liquidations)
        .then(|| venues::dispatch!(venue, exchange => exchange::stream::LIQUIDATIONS));
    let all_markets = topic.symbol == crate::realtime::ALL_MARKETS;
    match source {
        Some(LiquidationSource::Unsupported(reason)) => return Err(unsupported(venue, reason)),
        Some(LiquidationSource::AllMarkets) => {
            if !all_markets {
                return Err(unsupported(
                    venue,
                    "liquidations are one all-market stream on this venue; omit `symbol` and filter rows by `marketId`",
                ));
            }
            return prepare_all_market_liquidations(venue, topic, catalog, config).await;
        }
        Some(_) if all_markets => {
            return Err(ExchangeError::BadSymbol(format!(
                "{} liquidations are per market; `symbol` is required",
                venue.public_id()
            )));
        }
        _ => {}
    }
    // A venue that flags its prints serves liquidations from its trades feed:
    // the spec (and so the shared upstream stream) is the trades one.
    let flagged_prints = venues::dispatch!(venue, exchange => exchange::stream::LIQUIDATIONS)
        == LiquidationSource::TradePrints;
    let feed_channel = if source == Some(LiquidationSource::TradePrints) {
        Trades
    } else {
        channel
    };
    let market = catalog.catalog.resolve(&topic.symbol, &topic.params)?;
    let option = market.raw["option"].as_bool() == Some(true);
    let contract = market.raw["contract"].as_bool() == Some(true);
    if source.is_some() && (!contract || option) {
        return Err(unsupported(
            venue,
            "liquidations exist only for perpetual and futures markets",
        ));
    }
    let mut params = json!({});
    let mut timeframe = None;
    let mut depth = None;
    let mut levels = usize::MAX;
    let mut asked = levels;
    match feed_channel {
        OrderBook => {
            super::book::policy(venue, market, catalog.timestamp)
                .validate_mode(BookAmountMode::parse(&topic.params)?)?;
            let (default, maximum, acquisition) =
                venues::dispatch!(venue, exchange => exchange::stream::book_depth(market));
            asked = integer(&topic.params, &["levels", "depth", "limit"])?
                .map(usize::try_from)
                .transpose()
                .map_err(|_| ExchangeError::BadSymbol("book depth is too large".into()))?
                .unwrap_or(default);
            if asked == 0 {
                return Err(ExchangeError::BadSymbol(
                    "book depth must be positive".into(),
                ));
            }
            // Released copies of Lattice ask for more than some venues have.
            levels = asked.min(maximum);
            depth = acquisition;
            venues::dispatch!(venue, exchange => exchange::stream::book_params(market, &topic.params, &mut params))?;
        }
        Trades => {
            if let Some(name) = string(&topic.params, &["name"])? {
                if !matches!(name, "trade" | "aggTrade") {
                    return Err(unsupported(venue, "trade name must be trade or aggTrade"));
                }
                if name != "trade" {
                    params["name"] = json!(name);
                }
            }
        }
        Ohlcv => {
            if option && !venues::dispatch!(venue, exchange => exchange::rest::OPTION_CANDLES) {
                return Err(unsupported(venue, "Bybit option candles are not supported"));
            }
            let input = string(&topic.params, &["timeframe", "interval"])?.unwrap_or("1m");
            let normalized = if provider.has_timeframe(input) {
                input.to_string()
            } else {
                provider.timeframe_alias(input).ok_or_else(|| {
                    unsupported(venue, &format!("unsupported candle timeframe `{input}`"))
                })?
            };
            if !provider.has_market_timeframe(market, &normalized) {
                return Err(unsupported(
                    venue,
                    &format!("unsupported market timeframe `{normalized}`"),
                ));
            }
            timeframe = Some(normalized);
            venues::dispatch!(venue, exchange => exchange::stream::candle_params(market, &topic.params, &mut params))?;
        }
        // A per-market stock liquidation topic takes no request options.
        Liquidations => {}
    }
    if venue == Venue::Hyperliquid {
        venues::hyperliquid::stream::subscription_params(
            market,
            feed_channel,
            timeframe.as_deref(),
            &mut params,
        )?;
    }
    let symbol = market.ccxt_symbol.clone();
    let candle_cache_key = venues::dispatch!(venue, exchange => exchange::stream::candle_cache_key(timeframe.as_deref(), &params));
    // Every trades feed of a flagged-print venue classifies its prints, whoever
    // opened it: a later liquidations viewer joins the same feed.
    let liquidation = (feed_channel == Liquidations
        || (feed_channel == Trades && flagged_prints && contract && !option))
        .then(|| {
            Arc::new(super::liquidations::LiquidationMarket::new(
                venue,
                market,
                catalog.timestamp,
            ))
        });
    let mut spec = LiveSpec {
        key: serde_json::to_string(&(
            venue.public_id(),
            &market.market.identity,
            feed_channel.as_str(),
            &timeframe,
            &params,
        ))
        .map_err(|e| ExchangeError::Internal(e.to_string()))?,
        venue,
        scope: catalog.scope,
        channel: LiveChannel::Client(feed_channel),
        symbol: symbol.clone(),
        timeframe,
        depth,
        params,
        market: market.raw.clone(),
        url: String::new(),
        hash: String::new(),
        slots: None,
        catalog: None,
        book_catalog: (feed_channel == OrderBook)
            .then(|| Arc::new(super::live::CatalogWatch::new(Arc::clone(&catalog)))),
        liquidation,
        config: config.clone(),
        candle_cache_key,
    };
    let mut pro = LiveProvider::new(&spec, None);
    spec.slots = pro.slots(&spec)?;
    spec.url = pro.url(&spec).await?;
    spec.hash = venues::dispatch!(venue, exchange => exchange::stream::message_hash(&spec));
    topic.symbol = symbol;
    let mode = BookAmountMode::parse(&topic.params)?;
    let client_key = if source.is_some() {
        serde_json::to_string(&(&spec.key, "liquidations"))
    } else {
        serde_json::to_string(&(
            &spec.key,
            // As asked for, not as served: each topic gets frames of its own.
            (feed_channel == OrderBook).then_some((asked, mode)),
        ))
    }
    .map_err(|e| ExchangeError::Internal(e.to_string()))?;
    Ok(PreparedTopic {
        spec: Arc::new(spec),
        topic,
        levels,
        client_key,
        liquidations: source.is_some(),
    })
}

/// One stock subscription for every market of the product profile. The owner
/// attaches the shared catalog cell afterwards, so the live core is seeded with
/// every market and each row resolves to its catalog identity.
async fn prepare_all_market_liquidations(
    venue: Venue,
    mut topic: RealtimeTopic,
    catalog: Arc<CatalogSnapshot>,
    config: &ProviderConfig,
) -> Result<PreparedTopic, ExchangeError> {
    // Only the linear profile is qualified. On 2026-12-09 the venue's COIN-M
    // host answered `!forceOrder@arr` with USDⓈ-M symbols, so an inverse
    // subscription could not be told apart from the linear one; it is rejected
    // rather than published under the wrong product.
    if catalog.scope != CatalogScope::Linear {
        return Err(unsupported(
            venue,
            "the all-market liquidation stream is qualified for USD-M (linear) contracts only",
        ));
    }
    let representative = catalog
        .catalog
        .entries()
        .iter()
        .find(|entry| entry.raw["contract"] == true)
        .ok_or_else(|| {
            ExchangeError::UpstreamData(format!(
                "{} catalog has no contract market",
                venue.public_id()
            ))
        })?;
    let key = serde_json::to_string(&(
        venue.public_id(),
        RealtimeChannel::Liquidations.as_str(),
        format!("{:?}", catalog.scope),
    ))
    .map_err(|e| ExchangeError::Internal(e.to_string()))?;
    let mut spec = LiveSpec {
        key: key.clone(),
        venue,
        scope: catalog.scope,
        channel: LiveChannel::Client(RealtimeChannel::Liquidations),
        symbol: crate::realtime::ALL_MARKETS.to_string(),
        timeframe: None,
        depth: None,
        // Without a market, stock derives the product from its options;
        // name the qualified profile explicitly.
        params: json!({"subType": "linear"}),
        market: representative.raw.clone(),
        url: String::new(),
        hash: String::new(),
        slots: None,
        catalog: None,
        book_catalog: None,
        liquidation: None,
        config: config.clone(),
        candle_cache_key: None,
    };
    let mut pro = LiveProvider::new(&spec, None);
    spec.slots = pro.slots(&spec)?;
    spec.url = pro.url(&spec).await?;
    spec.hash = venues::dispatch!(venue, exchange => exchange::stream::message_hash(&spec));
    topic.symbol = crate::realtime::ALL_MARKETS.to_string();
    Ok(PreparedTopic {
        spec: Arc::new(spec),
        topic,
        levels: usize::MAX,
        client_key: key,
        liquidations: true,
    })
}

pub(super) fn panic_error(panic: Box<dyn std::any::Any + Send>) -> ExchangeError {
    let message = panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_else(|| "unknown CCXT panic".into());
    ExchangeError::UpstreamRequest(message)
}
