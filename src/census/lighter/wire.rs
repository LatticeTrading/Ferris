//! Lighter's messages, as far as the census reads them.

use std::{borrow::Cow, collections::HashMap};

use serde::Deserialize;

use super::book::{Book, Detail, Print, Trade};
use crate::census::MarginMode;

type Text<'a> = Cow<'a, str>;

/// A message of the socket.
#[derive(Deserialize)]
pub(super) struct Message<'a> {
    #[serde(borrow, rename = "type", default)]
    pub kind: Option<Text<'a>>,
    #[serde(borrow, default)]
    pub channel: Option<Text<'a>>,
    #[serde(borrow, default)]
    pub trades: Option<Vec<RawTrade<'a>>>,
    /// Beside `trades` on the channels of single markets.
    #[serde(borrow, default)]
    pub liquidation_trades: Option<Vec<RawTrade<'a>>>,
    #[serde(borrow, default)]
    pub market_stats: Option<HashMap<Text<'a>, Stats<'a>>>,
    #[serde(borrow, default)]
    pub positions: Option<HashMap<Text<'a>, RawPosition<'a>>>,
    #[serde(default)]
    pub error: Option<serde_json::Value>,
}

#[derive(Deserialize)]
pub(super) struct Stats<'a> {
    #[serde(borrow)]
    pub symbol: Text<'a>,
    pub market_id: u32,
    #[serde(borrow, default)]
    pub mark_price: Text<'a>,
    /// One side in dollars; `open_interest_usd` counts both.
    #[serde(borrow, default)]
    pub open_interest: Text<'a>,
}

#[derive(Deserialize)]
pub(super) struct RawTrade<'a> {
    trade_id: i64,
    market_id: u32,
    #[serde(borrow)]
    size: Text<'a>,
    ask_account_id: i64,
    bid_account_id: i64,
    is_maker_ask: bool,
    timestamp: i64,
    #[serde(borrow, default)]
    market_kind: Option<Text<'a>>,
    #[serde(borrow, rename = "type")]
    kind: Text<'a>,
    /// Left out where there is none.
    #[serde(borrow, default)]
    taker_position_size_before: Option<Text<'a>>,
    #[serde(borrow, default)]
    maker_position_size_before: Option<Text<'a>>,
}

#[derive(Deserialize)]
pub(super) struct RawPosition<'a> {
    market_id: u32,
    sign: i64,
    #[serde(borrow)]
    position: Text<'a>,
    #[serde(borrow, default)]
    avg_entry_price: Text<'a>,
    /// `0`: none.
    #[serde(borrow, default)]
    liquidation_price: Text<'a>,
    /// Percent.
    #[serde(borrow, default)]
    initial_margin_fraction: Text<'a>,
    #[serde(default)]
    margin_mode: Option<u8>,
}

#[derive(Deserialize)]
pub(super) struct Trades<'a> {
    /// `null` where there are none.
    #[serde(borrow, default)]
    pub trades: Option<Vec<RawTrade<'a>>>,
}

#[derive(Deserialize)]
pub(super) struct Accounts<'a> {
    #[serde(borrow)]
    pub accounts: Vec<RawAccount<'a>>,
}

#[derive(Deserialize)]
pub(super) struct RawAccount<'a> {
    pub index: i64,
    #[serde(borrow)]
    pub l1_address: Text<'a>,
    #[serde(borrow, default)]
    pub name: Text<'a>,
    #[serde(borrow, default)]
    pub total_asset_value: Text<'a>,
    #[serde(borrow, default)]
    pub positions: Vec<RawPosition<'a>>,
}

#[derive(Deserialize)]
pub(super) struct Markets {
    pub order_book_details: Vec<RawMarket>,
}

#[derive(Deserialize)]
pub(super) struct RawMarket {
    pub market_id: u32,
    pub supported_size_decimals: u32,
    pub status: String,
}

#[derive(Deserialize)]
pub(super) struct Ranking {
    pub entries: Vec<Ranked>,
}

#[derive(Deserialize)]
pub(super) struct Ranked {
    pub l1_address: String,
    pub pnl: f64,
}

/// A figure above zero.
pub(super) fn positive(text: &str) -> Option<f64> {
    let number: f64 = text.parse().ok()?;
    (number.is_finite() && number > 0.0).then_some(number)
}

/// The trades, oldest first. One that cannot be read counts in no market, or
/// its account would be wrong without anybody noticing.
pub(super) fn prints(book: &mut Book, trades: &[RawTrade]) -> Vec<Print> {
    let mut prints: Vec<_> = trades.iter().map(|trade| print(book, trade)).collect();
    prints.sort_unstable_by_key(|print| print.trade.id);
    prints
}

fn print(book: &mut Book, raw: &RawTrade) -> Print {
    let mut print = Print {
        trade: Trade {
            id: raw.trade_id,
            market: raw.market_id,
            size: 0,
            seller: raw.ask_account_id,
            buyer: raw.bid_account_id,
            maker_sells: raw.is_maker_ask,
            taker_before: 0,
            maker_before: 0,
        },
        at: raw.timestamp,
        is_perp: false,
        is_liquidation: raw.kind == "liquidation",
    };
    if raw
        .market_kind
        .as_deref()
        .is_some_and(|kind| kind != "perps")
    {
        return print;
    }
    // The size first: it has all digits, where a zero may have none.
    let mut size = |text: &str| book.scaled(raw.market_id, text);
    let before = |text: &Option<Text>| text.as_deref().unwrap_or("0").to_owned();
    let sizes = (
        size(&raw.size),
        size(&before(&raw.taker_position_size_before)),
        size(&before(&raw.maker_position_size_before)),
    );
    match sizes {
        (Some(size), Some(taker), Some(maker)) => {
            print.trade.size = size;
            print.trade.taker_before = taker;
            print.trade.maker_before = maker;
            print.is_perp = true;
        }
        _ => tracing::warn!(trade = raw.trade_id, "a Lighter trade could not be read"),
    }
    print
}

/// Those that can be read; the others are named in the log.
pub(super) fn positions<'a>(
    book: &mut Book,
    raw: impl Iterator<Item = &'a RawPosition<'a>>,
) -> Vec<(u32, Detail)> {
    let detail = |raw: &RawPosition| {
        let size = book.scaled(raw.market_id, &raw.position);
        let Some(size) = size else {
            tracing::warn!(
                market = raw.market_id,
                "a Lighter position could not be read"
            );
            return None;
        };
        let detail = Detail {
            size: if raw.sign < 0 { -size } else { size },
            entry_price: positive(&raw.avg_entry_price),
            liquidation_price: positive(&raw.liquidation_price),
            leverage: positive(&raw.initial_margin_fraction)
                .map(|percent| (10_000.0 / percent).round() / 100.0),
            margin_mode: match raw.margin_mode {
                Some(0) => Some(MarginMode::Cross),
                Some(1) => Some(MarginMode::Isolated),
                _ => None,
            },
        };
        Some((raw.market_id, detail))
    };
    raw.filter_map(detail).collect()
}
