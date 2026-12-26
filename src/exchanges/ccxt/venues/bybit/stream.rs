//! Bybit Pro subscription policy, hashes and URL selection.

use ccxt::Value;
use serde_json::Value as JsonValue;

use crate::{
    exchanges::{
        ccxt::{
            catalog::CatalogMarket,
            stream::{
                control::{Controlled, Protocol},
                LiveChannel, LiveSpec,
            },
            venue::Venue,
        },
        traits::ExchangeError,
    },
    realtime::RealtimeChannel,
};

pub(in crate::exchanges::ccxt) use crate::exchanges::ccxt::stream::control::stock_unsubscribe as unsubscribe_mode;

const VENUE: Venue = Venue::Bybit;
pub(in crate::exchanges::ccxt) const CANDLES: bool = true;
pub(in crate::exchanges::ccxt) const UNWATCH_BOOK_LIMIT: bool = true;

/// Upstream connections this venue may hold at once (`live::owner_budget`).
/// One shared connection per product category (spot, linear, inverse, option),
/// with headroom.
pub(in crate::exchanges::ccxt) const LIVE_OWNERS: usize = 6;

/// `allLiquidation.{symbol}`: one stock topic per market.
pub(in crate::exchanges::ccxt) const LIQUIDATIONS:
    crate::exchanges::ccxt::stream::LiquidationSource =
    crate::exchanges::ccxt::stream::LiquidationSource::PerMarket;

pub(in crate::exchanges::ccxt) fn allows(_channel: RealtimeChannel, key: &str) -> bool {
    match key {
        "coin" => true,
        _ => false,
    }
}

pub(in crate::exchanges::ccxt) fn book_depth(
    market: &CatalogMarket,
) -> (usize, usize, Option<usize>) {
    if market.raw["option"] == true {
        (100, 100, Some(100))
    } else {
        (1_000, 1_000, Some(1_000))
    }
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
        LiveChannel::Statistics => "tickers".to_string(),
        LiveChannel::Client(RealtimeChannel::Liquidations) => {
            format!("liquidations::{}", spec.symbol)
        }
        LiveChannel::Client(RealtimeChannel::Trades) => format!("trade:{}", spec.symbol),
        LiveChannel::Client(RealtimeChannel::OrderBook) => format!("orderbook:{}", spec.symbol),
        LiveChannel::Client(RealtimeChannel::Ohlcv) => format!(
            "ohlcv::{}::{}",
            spec.symbol,
            spec.timeframe.as_deref().unwrap()
        ),
    }
}

/// `allLiquidation` row. `S` is the *position* side (`Buy`: a long was
/// liquidated), so the forced order is the opposite side; `v` is the executed
/// size and `p` the bankruptcy price, not an execution price.
pub(in crate::exchanges::ccxt) fn liquidation(
    info: &Value,
) -> Option<crate::exchanges::ccxt::liquidations::NativeLiquidation> {
    use crate::exchanges::ccxt::liquidations::{millis, positive, NativeLiquidation};
    use ccxt::value::get_value_k;
    Some(NativeLiquidation {
        exchange_market_id: get_value_k(info, "s").as_str()?.to_string(),
        side: match get_value_k(info, "S").as_str()? {
            "Buy" => "sell",
            "Sell" => "buy",
            _ => return None,
        },
        price: positive(&get_value_k(info, "p"))?,
        price_type: crate::models::LiquidationPriceType::Bankruptcy,
        amount: positive(&get_value_k(info, "v"))?,
        timestamp: millis(&get_value_k(info, "T")),
    })
}

pub(in crate::exchanges::ccxt) fn unsubscribe_hash(spec: &LiveSpec) -> String {
    if spec.channel == LiveChannel::Client(RealtimeChannel::Ohlcv) {
        format!("unsubscribe::{}", spec.hash)
    } else {
        format!("unsubscribe:{}", spec.hash)
    }
}

pub(in crate::exchanges::ccxt) async fn url(
    core: &mut ccxt_pro::pro::bybit::BybitCore,
    spec: &LiveSpec,
) -> Result<Value, ExchangeError> {
    Ok({
        core.get_url_by_market_type(&[
            Value::from(spec.symbol.as_str()),
            Value::Bool(false),
            Value::from("watchOrderBook"),
            Value::from_json(&spec.params),
        ])
        .await
    })
}

pub(in crate::exchanges::ccxt) type Provider =
    Controlled<ccxt_pro::pro::bybit::BybitCore, BybitControl>;

/// Liveness only: stock keeps subscriptions, unwatch and every parser.
pub(in crate::exchanges::ccxt) struct BybitControl;
impl Protocol for BybitControl {
    type Core = ccxt_pro::pro::bybit::BybitCore;
    const HEARTBEAT: Option<std::time::Duration> = Some(std::time::Duration::from_secs(15));
    fn ping(core: &mut Self::Core) -> Option<Value> {
        Some(core.ping(Value::Null))
    }
}
