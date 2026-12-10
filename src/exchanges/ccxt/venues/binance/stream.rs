//! Binance Pro subscription policy, hashes and URL selection.

use ccxt::Value;
use serde_json::{json, Value as JsonValue};

use crate::{
    exchanges::{
        ccxt::{
            catalog::CatalogMarket,
            stream::{
                params::{field, unsupported},
                LiveChannel, LiveSpec,
            },
            venue::Venue,
        },
        traits::ExchangeError,
    },
    realtime::RealtimeChannel,
};

pub(in crate::exchanges::ccxt) use crate::exchanges::ccxt::stream::control::stock_unsubscribe_except_liquidations as unsubscribe_mode;

const VENUE: Venue = Venue::Binance;
pub(in crate::exchanges::ccxt) const CANDLES: bool = true;
pub(in crate::exchanges::ccxt) const UNWATCH_BOOK_LIMIT: bool = false;

/// Upstream connections this venue may hold at once (`live::owner_budget`).
/// One upstream connection per feed (stock URL slots): 64 feeds, e.g. trades,
/// book and one candle interval of 21 markets.
pub(in crate::exchanges::ccxt) const LIVE_OWNERS: usize = 64;

/// `!forceOrder@arr`: one stock subscription for every market of a profile.
pub(in crate::exchanges::ccxt) const LIQUIDATIONS:
    crate::exchanges::ccxt::stream::LiquidationSource =
    crate::exchanges::ccxt::stream::LiquidationSource::AllMarkets;

pub(in crate::exchanges::ccxt) fn allows(channel: RealtimeChannel, key: &str) -> bool {
    match key {
        "coin" => true,
        "rpi" => channel == RealtimeChannel::OrderBook,
        "name" => channel == RealtimeChannel::Trades,
        "price" => channel == RealtimeChannel::Ohlcv,
        _ => false,
    }
}

pub(in crate::exchanges::ccxt) fn book_depth(
    market: &CatalogMarket,
) -> (usize, usize, Option<usize>) {
    if market.raw["contract"] != true {
        (20, 5_000, Some(5_000))
    } else {
        (20, 1_000, Some(1_000))
    }
}

pub(in crate::exchanges::ccxt) fn book_params(
    market: &CatalogMarket,
    input: &JsonValue,
    params: &mut JsonValue,
) -> Result<(), ExchangeError> {
    if let Some(rpi) = input.get("rpi").filter(|v| !v.is_null()) {
        let rpi = rpi
            .as_bool()
            .ok_or_else(|| ExchangeError::BadSymbol("rpi must be a boolean".into()))?;
        if rpi && market.linear != Some(true) {
            return Err(unsupported(VENUE, "RPI books require a linear contract"));
        }
        if rpi {
            params["rpi"] = json!(true);
        }
    }
    Ok(())
}

pub(in crate::exchanges::ccxt) fn candle_params(
    market: &CatalogMarket,
    input: &JsonValue,
    params: &mut JsonValue,
) -> Result<(), ExchangeError> {
    super::super::shared_stream::candle_params(VENUE, market, input, params, true)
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
        // Stock resolves every forced order on the all-market hash.
        LiveChannel::Client(RealtimeChannel::Liquidations) => "liquidations".to_string(),
        LiveChannel::Client(RealtimeChannel::Trades) => format!("trade::{}", spec.symbol),
        LiveChannel::Client(RealtimeChannel::OrderBook) => format!("orderbook::{}", spec.symbol),
        LiveChannel::Client(RealtimeChannel::Ohlcv) => format!(
            "ohlcv::{}::{}",
            spec.symbol,
            spec.timeframe.as_deref().unwrap()
        ),
    }
}

pub(in crate::exchanges::ccxt) fn unsubscribe_hash(spec: &LiveSpec) -> String {
    super::super::shared_stream::unsubscribe_hash(spec)
}

pub(in crate::exchanges::ccxt) async fn url(
    core: &mut ccxt_pro::pro::binance::BinanceCore,
    spec: &LiveSpec,
) -> Result<Value, ExchangeError> {
    Ok({
        let kind = binance_kind(spec);
        let name = match spec.channel {
            LiveChannel::Client(RealtimeChannel::OrderBook) => {
                if spec.params["rpi"] == true {
                    "rpiDepth"
                } else {
                    "depth"
                }
            }
            LiveChannel::Client(RealtimeChannel::Trades) => {
                spec.params["name"].as_str().unwrap_or("trade")
            }
            LiveChannel::Client(RealtimeChannel::Ohlcv) => {
                spec.params["channel"].as_str().unwrap_or("kline")
            }
            // Stock routes `forceOrder` to the `market` stream category.
            LiveChannel::Client(RealtimeChannel::Liquidations) => "forceOrder",
            LiveChannel::Statistics => unreachable!("statistics is Lighter-only"),
        };
        // 4.5.93 returns `Option<String>` and an empty string for an unknown
        // kind; keep the pre-4.5.93 `Null` for a missing URL.
        core.get_ws_url(
            Value::from(kind),
            core.get_future_ws_category(Value::from(name))
                .map(Value::from)
                .unwrap_or(Value::Null),
        )
        .filter(|url| !url.is_empty())
        .map_or(Value::Null, Value::from)
    })
}

/// `forceOrder` order snapshot (`o`). `S` is the liquidation order's side,
/// `ap` its average fill price and `z` its accumulated filled quantity; the
/// stock structure reports `l` (the last fill only), which undercounts an
/// order filled in several steps. An order with nothing filled is no print.
pub(in crate::exchanges::ccxt) fn liquidation(
    info: &Value,
) -> Option<crate::exchanges::ccxt::liquidations::NativeLiquidation> {
    use crate::exchanges::ccxt::liquidations::{millis, positive, NativeLiquidation};
    use ccxt::value::get_value_k;
    Some(NativeLiquidation {
        exchange_market_id: get_value_k(info, "s").as_str()?.to_string(),
        side: match get_value_k(info, "S").as_str()? {
            "SELL" => "sell",
            "BUY" => "buy",
            _ => return None,
        },
        price: positive(&get_value_k(info, "ap"))?,
        price_type: crate::models::LiquidationPriceType::AverageFill,
        amount: positive(&get_value_k(info, "z"))?,
        timestamp: millis(&get_value_k(info, "T")),
    })
}

fn binance_kind(spec: &LiveSpec) -> &'static str {
    if spec.channel == LiveChannel::Client(RealtimeChannel::Liquidations) {
        // The all-market stream belongs to the linear profile, not a market.
        return "linear";
    }
    if spec.market["option"] == true {
        if spec.channel == LiveChannel::Client(RealtimeChannel::Ohlcv) {
            "optionMarket"
        } else {
            "option"
        }
    } else if spec.market["contract"] == true {
        if spec.market["linear"] == true {
            "linear"
        } else {
            "inverse"
        }
    } else {
        "spot"
    }
}

pub(in crate::exchanges::ccxt) fn slots(
    core: &ccxt_pro::pro::binance::BinanceCore,
    spec: &LiveSpec,
) -> Result<Option<usize>, ExchangeError> {
    let slots = field(&core.options, &["streamLimits", binance_kind(spec)])
        .as_i64()
        .unwrap_or(50)
        .try_into()
        .ok();
    if slots.is_none_or(|slots| slots == 0) {
        return Err(ExchangeError::Internal(
            "invalid stock Binance stream allocator".into(),
        ));
    }
    Ok(slots)
}
