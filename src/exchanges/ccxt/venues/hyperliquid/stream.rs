//! Hyperliquid Pro subscription policy, hashes and URL selection.

use ccxt::Value;
use serde_json::{json, Value as JsonValue};

use crate::{
    exchanges::{
        ccxt::{
            catalog::CatalogMarket,
            stream::{
                control::{Controlled, Incoming, Protocol, Subscription, UnsubscribeMode},
                diff_book::DiffBook,
                params::{field, integer},
                LiveChannel, LiveSpec,
            },
            venue::Venue,
        },
        traits::ExchangeError,
    },
    realtime::RealtimeChannel,
};

/// Books are kept from diffs (`l2`): a subscription must start from its own
/// snapshot, so it waits until the one before it has ended.
pub(in crate::exchanges::ccxt) fn unsubscribe_mode(channel: LiveChannel) -> UnsubscribeMode {
    match channel {
        LiveChannel::Client(RealtimeChannel::OrderBook) => UnsubscribeMode::Native,
        _ => UnsubscribeMode::Stock,
    }
}

const VENUE: Venue = Venue::Hyperliquid;
pub(in crate::exchanges::ccxt) const CANDLES: bool = true;
pub(in crate::exchanges::ccxt) const UNWATCH_BOOK_LIMIT: bool = false;

/// Upstream connections this venue may hold at once (`live::owner_budget`).
/// One for everything but grouped books, and one for each `nSigFigs`: 4, 3 and
/// 2 beside it, with headroom.
pub(in crate::exchanges::ccxt) const LIVE_OWNERS: usize = 5;

/// Hyperliquid has no public source; liquidations are never inferred.
pub(in crate::exchanges::ccxt) const LIQUIDATIONS: crate::exchanges::ccxt::stream::LiquidationSource =
    crate::exchanges::ccxt::stream::LiquidationSource::Unsupported(
        "Hyperliquid publishes no public liquidation stream and does not flag liquidation prints; counterparty addresses are not used to infer one",
    );

/// Seeding stock markets skips fetch_hip3_markets, which normally builds this
/// parser lookup. Preserve its native coin -> unified base/collateral mapping;
/// otherwise coin_to_market_id silently assumes USDC (also for unsubscribe ACKs).
pub(in crate::exchanges::ccxt) fn index_market(
    core: &mut ccxt_pro::pro::hyperliquid::HyperliquidCore,
    market: &JsonValue,
) {
    if market["info"]["dex"]
        .as_str()
        .is_none_or(|dex| dex.is_empty())
    {
        return;
    }
    let coin = market["baseName"].as_str().expect("validated native coin");
    let tokens = ccxt::runtime::get_value_mut(&mut core.options, &Value::from("hip3TokensByName"));
    if tokens.is_null() {
        *tokens = ccxt::Params::none().into_value_object();
    }
    if !ccxt::value::get_value_k(tokens, coin).is_null() {
        return;
    }
    ccxt::set_value(
        tokens,
        &Value::from(coin),
        ccxt::Params::none()
            .with_str("code", market["base"].as_str().expect("catalog base"))
            .with_str("quote", market["quote"].as_str().expect("catalog quote"))
            .into_value_object(),
    );
}

pub(in crate::exchanges::ccxt) fn subscription_params(
    market: &CatalogMarket,
    channel: RealtimeChannel,
    timeframe: Option<&str>,
    params: &mut JsonValue,
) -> Result<(), ExchangeError> {
    // Pro extends the request root, not the nested subscription. A root dex or
    // coin would not select the HIP3 market. Use the catalog's native coin for
    // both watch and unwatch; retain any book aggregation already prepared.
    if !params["subscription"].is_object() {
        params["subscription"] = json!({});
    }
    let subscription = &mut params["subscription"];
    let coin = super::native_coin(market)?;
    if channel == RealtimeChannel::OrderBook {
        // `l2Book` sends a book every 18 seconds, or 5 levels with `fast`.
        subscription["type"] = json!("l2");
        subscription["c"] = json!(coin);
        return Ok(());
    }
    subscription["coin"] = json!(coin);
    subscription["type"] = json!(match channel {
        RealtimeChannel::Trades => "trades",
        RealtimeChannel::OrderBook => unreachable!("returned above"),
        RealtimeChannel::Ohlcv => "candle",
        RealtimeChannel::Liquidations => {
            unreachable!("Hyperliquid liquidations are rejected before preparation")
        }
    });
    if let Some(timeframe) = timeframe {
        subscription["interval"] = json!(timeframe);
    }
    Ok(())
}

pub(in crate::exchanges::ccxt) fn allows(channel: RealtimeChannel, key: &str) -> bool {
    match key {
        "coin" => true,
        "dex" => true,
        "nSigFigs" | "mantissa" => channel == RealtimeChannel::OrderBook,
        _ => false,
    }
}

pub(in crate::exchanges::ccxt) fn book_depth(
    _market: &CatalogMarket,
) -> (usize, usize, Option<usize>) {
    (20, 20, None)
}

pub(in crate::exchanges::ccxt) fn book_params(
    _market: &CatalogMarket,
    input: &JsonValue,
    params: &mut JsonValue,
) -> Result<(), ExchangeError> {
    let figures = integer(input, &["nSigFigs"])?;
    let mantissa = integer(input, &["mantissa"])?;
    if figures.is_some_and(|n| !(2..=5).contains(&n)) {
        return Err(ExchangeError::BadSymbol(
            "nSigFigs must be between 2 and 5".into(),
        ));
    }
    if mantissa.is_some_and(|m| figures != Some(5) || !matches!(m, 1 | 2 | 5)) {
        return Err(ExchangeError::BadSymbol(
            "mantissa requires nSigFigs=5 and 1, 2, or 5".into(),
        ));
    }
    // subscription_params supplies the native coin and channel afterward.
    if let Some(figures) = figures {
        params["subscription"] = json!({"s": figures});
        if let Some(mantissa) = mantissa {
            params["subscription"]["m"] = json!(mantissa);
        }
    }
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
        LiveChannel::Client(RealtimeChannel::Trades) => format!("trade:{}", spec.symbol),
        LiveChannel::Client(RealtimeChannel::OrderBook) => format!("orderbook:{}", spec.symbol),
        LiveChannel::Client(RealtimeChannel::Ohlcv) => format!(
            "candles:{}:{}",
            spec.timeframe.as_deref().unwrap(),
            spec.symbol
        ),
    }
}

pub(in crate::exchanges::ccxt) fn unsubscribe_hash(spec: &LiveSpec) -> String {
    format!("unsubscribe:{}", spec.hash)
}

pub(in crate::exchanges::ccxt) async fn url(
    core: &mut ccxt_pro::pro::hyperliquid::HyperliquidCore,
    spec: &LiveSpec,
) -> Result<Value, ExchangeError> {
    let base = field(&core.urls, &["api", "ws", "public"]);
    // Messages name only the coin, so two groupings of one book could not be
    // told apart on one connection. Hyperliquid ignores the query.
    let request = &spec.params["subscription"];
    let (Some(url), Some(figures)) = (base.as_str(), request["s"].as_i64()) else {
        return Ok(base);
    };
    let mut url = format!("{url}?figures={figures}");
    if let Some(mantissa) = request["m"].as_i64() {
        url.push_str(&format!("&mantissa={mantissa}"));
    }
    Ok(Value::from(url.as_str()))
}

/// Stock's watchers take the address from here; it has to be the one this
/// session is connected to.
pub(in crate::exchanges::ccxt) fn bind_url(
    core: &mut ccxt_pro::pro::hyperliquid::HyperliquidCore,
    url: &str,
) {
    let mut public = Value::from_json(&json!({}));
    ccxt::set_value(&mut public, &Value::from("public"), Value::from(url));
    let mut api = field(&core.urls, &["api"]);
    ccxt::set_value(&mut api, &Value::from("ws"), public);
    ccxt::set_value(&mut core.urls, &Value::from("api"), api);
}

pub(in crate::exchanges::ccxt) type Provider =
    Controlled<ccxt_pro::pro::hyperliquid::HyperliquidCore, HyperliquidControl>;

/// Liveness, and books from `l2`: stock keeps every parser, and subscriptions
/// and unwatch of the other channels.
pub(in crate::exchanges::ccxt) struct HyperliquidControl;
impl Protocol for HyperliquidControl {
    type Core = ccxt_pro::pro::hyperliquid::HyperliquidCore;
    const HEARTBEAT: Option<std::time::Duration> = Some(std::time::Duration::from_secs(15));
    fn ping(core: &mut Self::Core) -> Option<Value> {
        Some(core.ping(Value::Null))
    }
    /// Books only; `l2` data names nothing but the coin.
    fn subscription(spec: &LiveSpec, _: &Value) -> Result<Subscription, ExchangeError> {
        let request = &spec.params["subscription"];
        let coin = request["c"]
            .as_str()
            .ok_or_else(|| ExchangeError::Internal("missing Hyperliquid book coin".into()))?;
        Ok(Subscription {
            topic: coin.to_string(),
            hash: spec.hash.clone(),
            snapshot_required: false,
            unsubscribe: Some(Value::from_json(
                &json!({"method": "unsubscribe", "subscription": request}),
            )),
        })
    }
    fn incoming(message: &Value) -> Incoming {
        let data = || ccxt::value::get_value_k(message, "data");
        // The end of an `l2` subscription, also of one the venue did not have.
        let ended = match ccxt::value::get_value_k(message, "channel").as_str() {
            Some("l2") => return super::l2::incoming(message),
            Some("pong") => return Incoming::Pong,
            Some("subscriptionResponse") => {
                let data = data().to_json();
                (data["method"] == "unsubscribe").then(|| data["subscription"].clone())
            }
            Some("error") => data()
                .as_str()
                .and_then(|text| text.strip_prefix("Already unsubscribed: "))
                .and_then(|text| serde_json::from_str(text).ok()),
            _ => None,
        };
        match ended {
            Some(subscription) if subscription["type"] == "l2" => Incoming::Ack {
                topics: subscription["c"]
                    .as_str()
                    .map(str::to_string)
                    .into_iter()
                    .collect(),
                unsubscribe: true,
                accepted: true,
            },
            _ => Incoming::Other,
        }
    }
    fn full_book(coin: &str, book: &DiffBook) -> Value {
        super::l2::full(coin, book)
    }
}
