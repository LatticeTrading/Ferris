//! Forced executions as owned Ferris rows. Stock CCXT acquires and routes the
//! frames; the venue's native members decide every value here, and a figure
//! the venue does not publish stays null instead of being derived.

use ccxt::value::get_value_k;

use crate::{
    models::{CcxtTrade, ForcedTradeKind, Liquidation, LiquidationPriceType},
    orderbook::{AmountUnit, BookPolicy},
};

use super::{catalog::CatalogMarket, venue::Venue, venues};

/// Rows a shared topic keeps for late joiners. Not history: the buffer lives
/// only as long as the topic has a viewer.
pub(super) const RETAINED_ROWS: usize = 100;

/// Catalog identity and amount semantics of one market.
#[derive(Debug, Clone)]
pub(crate) struct LiquidationMarket {
    market_id: Option<String>,
    exchange_market_id: String,
    symbol: String,
    quote: String,
    policy: BookPolicy,
}

impl LiquidationMarket {
    /// Amounts follow the same qualification as order books: a contract count
    /// is never relabelled a base quantity.
    pub(super) fn new(venue: Venue, market: &CatalogMarket, observed_at: u64) -> Self {
        Self {
            market_id: market
                .market
                .identity
                .as_ref()
                .map(|identity| identity.market_id.clone()),
            exchange_market_id: market
                .market
                .identity
                .as_ref()
                .map(|identity| identity.exchange_market_id.clone())
                .unwrap_or_default(),
            symbol: market.market.symbol.clone(),
            quote: market.market.quote.clone(),
            policy: super::book::policy(venue, market, observed_at),
        }
    }
}

/// A venue's own liquidation event, before catalog identity is attached.
pub(super) struct NativeLiquidation {
    pub exchange_market_id: String,
    /// Side of the forced order.
    pub side: &'static str,
    pub price: f64,
    pub price_type: LiquidationPriceType,
    pub amount: f64,
    pub timestamp: Option<u64>,
}

/// Positive finite number from a native string or number member.
pub(super) fn positive(value: &ccxt::Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.parse().ok())
        .filter(|number| number.is_finite() && *number > 0.0)
}

pub(super) fn millis(value: &ccxt::Value) -> Option<u64> {
    match value {
        ccxt::Value::Int(number) => u64::try_from(*number).ok().filter(|time| *time > 0),
        ccxt::Value::Float(number)
            if number.is_finite() && number.fract() == 0.0 && *number > 0.0 =>
        {
            Some(*number as u64)
        }
        ccxt::Value::Str(text) => text.parse().ok().filter(|time| *time > 0),
        _ => None,
    }
}

fn datetime(timestamp: Option<u64>) -> Option<String> {
    timestamp
        .and_then(|time| i64::try_from(time).ok())
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}

fn position_side(side: &str) -> Option<String> {
    match side {
        // A forced sell closes a long; a forced buy closes a short.
        "sell" => Some("long".into()),
        "buy" => Some("short".into()),
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
fn row(
    venue: Venue,
    market: Option<&LiquidationMarket>,
    exchange_market_id: String,
    kind: ForcedTradeKind,
    side: Option<String>,
    price: Option<f64>,
    price_type: LiquidationPriceType,
    amount: f64,
    supplied_notional: Option<f64>,
    timestamp: Option<u64>,
    id: Option<String>,
    info: serde_json::Value,
) -> Liquidation {
    let (amount_unit, amount_currency) = match market {
        Some(market) => {
            let (unit, currency) = market.policy.amount_unit();
            (unit, currency.map(str::to_string))
        }
        None => (AmountUnit::Unknown, None),
    };
    let notional = supplied_notional.or_else(|| {
        market
            .zip(price)
            .and_then(|(market, price)| market.policy.quote_notional(amount, price))
    });
    Liquidation {
        exchange: venue.public_id().to_string(),
        market_id: market.and_then(|market| market.market_id.clone()),
        exchange_market_id,
        symbol: market.map(|market| market.symbol.clone()),
        kind,
        position_side: match kind {
            ForcedTradeKind::Liquidation => side.as_deref().and_then(position_side),
            // Deleveraging reduces both counterparties; the print does not
            // say which of them was the bankrupt side.
            ForcedTradeKind::Deleverage => None,
        },
        side,
        price,
        price_type,
        amount,
        amount_unit,
        amount_currency,
        notional_currency: notional
            .and(market)
            .map(|market| market.quote.clone())
            .filter(|quote| !quote.is_empty()),
        notional,
        timestamp,
        datetime: datetime(timestamp),
        id,
        info,
    }
}

/// One stock liquidation structure. `None` when the venue row is not an
/// executed, well-formed liquidation; it is skipped, never zero-filled.
pub(super) fn from_stock(
    venue: Venue,
    stock: &ccxt::Value,
    resolve: impl FnOnce(&str) -> Option<LiquidationMarket>,
) -> Option<Liquidation> {
    let info = get_value_k(stock, "info");
    let native = match venue {
        Venue::Binance => venues::binance::stream::liquidation(&info),
        Venue::Bybit => venues::bybit::stream::liquidation(&info),
        _ => None,
    }?;
    let market = resolve(&native.exchange_market_id);
    Some(row(
        venue,
        market.as_ref(),
        native.exchange_market_id,
        ForcedTradeKind::Liquidation,
        Some(native.side.to_string()),
        Some(native.price),
        native.price_type,
        native.amount,
        None,
        native.timestamp,
        None,
        info.to_json(),
    ))
}

/// Forced prints among already converted trades of `market`'s feed.
pub(super) fn from_trades(
    venue: Venue,
    market: &LiquidationMarket,
    trades: &[CcxtTrade],
) -> Vec<Liquidation> {
    trades
        .iter()
        .filter_map(|trade| {
            let kind = trade.forced?;
            // A print without a positive price still happened: the row keeps
            // its size and any venue-supplied notional, with a null price.
            let price = trade
                .price
                .filter(|price| price.is_finite() && *price > 0.0);
            let amount = trade
                .amount
                .filter(|amount| amount.is_finite() && *amount > 0.0)?;
            let supplied = match venue {
                // Lighter publishes the print's USDC notional itself.
                Venue::Lighter => trade
                    .info
                    .get("usd_amount")
                    .and_then(|value| value.as_f64().or_else(|| value.as_str()?.parse().ok()))
                    .filter(|notional: &f64| notional.is_finite() && *notional >= 0.0),
                _ => None,
            };
            Some(row(
                venue,
                Some(market),
                market.exchange_market_id.clone(),
                kind,
                // Public prints report the taker side, and the liquidation
                // engine's order is the taker of a flagged print.
                trade.side.clone(),
                price,
                LiquidationPriceType::Fill,
                amount,
                supplied,
                trade.timestamp,
                trade.id.clone(),
                trade.info.clone(),
            ))
        })
        .collect()
}

#[cfg(test)]
mod tests;
