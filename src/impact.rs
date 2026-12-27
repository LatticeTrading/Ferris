//! What a market order costs against the mid price, for a few sizes in dollars.
//!
//! An order of `usd` dollars is `usd / mid` coins, the same number to buy and to
//! sell. It takes the best levels first, and its cost is how far its average
//! price lies from mid, in basis points and before fees. A size that does not
//! fit in the levels at hand has no cost: `None`, never a guess.
//!
//! [`routes`] serves it as `POST /v1/fetchImpact`.

use serde_json::{json, Value};

use crate::{
    exchanges::traits::ExchangeError,
    models::{CcxtOrderBook, FetchOrderBookParams},
    orderbook::AmountUnit,
    proxy_cache::now_ms,
};

mod routes;
pub use routes::router;

pub const SIZES_USD: [f64; 6] = [1_000.0, 5_000.0, 10_000.0, 25_000.0, 50_000.0, 100_000.0];

/// Basis points for each of [`SIZES_USD`]; `None` where the size does not fit.
pub type Costs = [Option<f64>; SIZES_USD.len()];

/// What markets are quoted in that is worth a dollar. In any other asset
/// [`SIZES_USD`] would mean something else.
const DOLLARS: [&str; 21] = [
    "USD", "USDT", "USDC", "USDT0", "USDE", "USDH", "USD1", "USDG", "USDS", "USDD", "USDP", "USDB",
    "USDF", "USDXL", "FDUSD", "TUSD", "BUSD", "PYUSD", "RLUSD", "DAI", "U",
];

/// Of the coins of an order, what may be left over and count as rounding.
const ROUNDING: f64 = 1e-9;

#[derive(Debug, Clone, PartialEq)]
pub struct Impact {
    pub mid: f64,
    pub buy_bps: Costs,
    pub sell_bps: Costs,
    /// When the book arrived, Unix ms.
    pub received_at: u64,
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum ImpactError {
    #[error(transparent)]
    Exchange(#[from] ExchangeError),
    #[error("Not quoted in a dollar asset")]
    NotDollars,
    #[error("Order book has no bids")]
    NoBids,
    #[error("Order book has no asks")]
    NoAsks,
    #[error("Order book is crossed")]
    Crossed,
    #[error("Order book is invalid")]
    Invalid,
    #[error("Not quoted at the moment")]
    NotQuoted,
}

impl ImpactError {
    /// What a client shows; the exchange's own words go to the log.
    fn reason(&self) -> String {
        match self {
            Self::Exchange(ExchangeError::BadSymbol(_)) => "Unknown market".into(),
            Self::Exchange(_) => "Order book unavailable".into(),
            own => own.to_string(),
        }
    }
}

/// The request for a book this module reads: in coins, however the exchange
/// counts, and as deep as `limit`.
pub fn book_request(symbol: &str, params: &Value, limit: Option<usize>) -> FetchOrderBookParams {
    let mut params = own_params(params);
    params["amountUnit"] = json!("base");
    FetchOrderBookParams {
        symbol: symbol.into(),
        limit,
        params,
    }
}

/// `params` without those that say how a book is to be shown. This module
/// chooses its own.
fn own_params(params: &Value) -> Value {
    let mut params = params.as_object().cloned().unwrap_or_default();
    for shown in [
        "amountUnit",
        "levels",
        "depth",
        "limit",
        "nSigFigs",
        "mantissa",
    ] {
        params.remove(shown);
    }
    Value::Object(params)
}

/// Whether `symbol`, as in `BTC/USDT:USDT`, is quoted in dollars.
fn quoted_in_dollars(symbol: &str) -> bool {
    symbol
        .split_once('/')
        .map(|(_, rest)| rest.split(':').next().unwrap_or(rest))
        .is_some_and(|quote| DOLLARS.contains(&quote))
}

/// Refuses levels that are no prices and amounts, or not sorted from the best.
fn check_side(levels: &[(f64, f64)], worse: fn(f64, f64) -> bool) -> Result<(), ImpactError> {
    let valid = levels.iter().all(|(price, amount)| {
        price.is_finite() && *price > 0.0 && amount.is_finite() && *amount >= 0.0
    });
    let sorted = levels
        .windows(2)
        .all(|pair| pair[1].0 == pair[0].0 || worse(pair[1].0, pair[0].0));
    (valid && sorted).then_some(()).ok_or(ImpactError::Invalid)
}

fn check(book: &CcxtOrderBook) -> Result<(), ImpactError> {
    // Contracts taken for coins would be wrong by their size.
    if book.metadata.amount_unit != AmountUnit::Base {
        return Err(ImpactError::Invalid);
    }
    check_side(&book.bids, |next, best| next < best)?;
    check_side(&book.asks, |next, best| next > best)
}

fn best(levels: &[(f64, f64)]) -> Option<f64> {
    let level = levels.iter().find(|(_, amount)| *amount > 0.0)?;
    Some(level.0)
}

/// Distance of an average price from mid. What would be better than mid costs
/// nothing.
fn bps(average: f64, mid: f64, buys: bool) -> f64 {
    let worse = if buys { average - mid } else { mid - average };
    (worse / mid * 10_000.0).max(0.0)
}

/// What taking `usd / mid` coins from `levels` costs.
fn walk(levels: &[(f64, f64)], mid: f64, usd: f64, buys: bool) -> Option<f64> {
    let coins = usd / mid;
    let mut left = coins;
    let mut paid = 0.0;
    for (price, amount) in levels {
        let taken = amount.min(left);
        paid += taken * price;
        left -= taken;
        if left <= coins * ROUNDING {
            return Some(bps(paid / (coins - left), mid, buys));
        }
    }
    None
}

/// Adds to `levels` what `wider` holds beyond them. Both start at the best
/// price, so the first coins of `wider` are those of `levels`.
fn append(levels: &mut Vec<(f64, f64)>, wider: &[(f64, f64)], worse: fn(f64, f64) -> f64) {
    let Some(&(last, _)) = levels.last() else {
        return;
    };
    let mut known: f64 = levels.iter().map(|(_, amount)| amount).sum();
    for (price, amount) in wider {
        let beyond = (amount - known).max(0.0);
        known = (known - amount).max(0.0);
        if beyond > 0.0 {
            levels.push((worse(*price, last), beyond));
        }
    }
}

/// Makes `book` reach further with a book of the same market whose levels are
/// wider. Each of those is named by its worse end, so a cost that reaches into
/// them is an upper limit; what fits in the finer levels stays exact.
pub fn widen(book: &mut CcxtOrderBook, wider: &CcxtOrderBook) -> Result<(), ImpactError> {
    check(book)?;
    check(wider)?;
    append(&mut book.bids, &wider.bids, f64::min);
    append(&mut book.asks, &wider.asks, f64::max);
    Ok(())
}

impl Impact {
    /// From a book in coins ([`book_request`]).
    pub fn of_book(book: &CcxtOrderBook) -> Result<Self, ImpactError> {
        if !book.symbol.as_deref().is_some_and(quoted_in_dollars) {
            return Err(ImpactError::NotDollars);
        }
        check(book)?;
        let bid = best(&book.bids).ok_or(ImpactError::NoBids)?;
        let ask = best(&book.asks).ok_or(ImpactError::NoAsks)?;
        // Its mid is nobody's price, and one side would seem to pay.
        if bid > ask {
            return Err(ImpactError::Crossed);
        }
        let mid = bid + (ask - bid) / 2.0;
        Ok(Self {
            mid,
            buy_bps: SIZES_USD.map(|usd| walk(&book.asks, mid, usd, true)),
            sell_bps: SIZES_USD.map(|usd| walk(&book.bids, mid, usd, false)),
            received_at: now_ms(),
        })
    }

    /// From quotes `(bid, ask)` for orders of up to so many dollars, smallest
    /// first. An order takes the quote of the next larger size. `tightest` gives
    /// the mid.
    pub fn of_quotes(
        tightest: (f64, f64),
        tiers: &[(f64, (f64, f64))],
        received_at: u64,
    ) -> Result<Self, ImpactError> {
        let quotes = tiers.iter().map(|(_, quote)| quote).chain([&tightest]);
        for (bid, ask) in quotes {
            if !(bid.is_finite() && ask.is_finite() && *bid > 0.0 && *ask > 0.0) {
                return Err(ImpactError::Invalid);
            }
            if bid > ask {
                return Err(ImpactError::Crossed);
            }
        }
        let (bid, ask) = tightest;
        let mid = bid + (ask - bid) / 2.0;
        let quote = |usd| tiers.iter().find(|(size, _)| *size >= usd);
        Ok(Self {
            mid,
            buy_bps: SIZES_USD.map(|usd| quote(usd).map(|(_, (_, ask))| bps(*ask, mid, true))),
            sell_bps: SIZES_USD.map(|usd| quote(usd).map(|(_, (bid, _))| bps(*bid, mid, false))),
            received_at,
        })
    }

    /// Whether every size fits, to buy and to sell.
    pub fn is_complete(&self) -> bool {
        self.buy_bps
            .iter()
            .chain(&self.sell_bps)
            .all(Option::is_some)
    }
}

#[cfg(test)]
mod tests;
