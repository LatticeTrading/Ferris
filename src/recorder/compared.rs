//! What the books and the candles say about an exchange beside the others:
//! spread, depth, and how its volume moves with the largest one's.

use std::collections::HashMap;

use rusqlite::Connection;

use super::{
    figures::{ExchangeState, MarketFigures},
    hour_of,
    read::median,
    store::or_empty,
    DAY, MINUTE,
};
use crate::models::UnifiedMarketType;

/// Coins every exchange lists, by [`super::Market::coin`].
pub const MAJORS: [&str; 3] = ["BTC", "ETH", "SOL"];
/// An older comparison of volumes is not shown.
const TIMING_HOURS: i64 = 3;

/// Dollars resting near mid: the median of the books of the last 24 hours.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Depth {
    pub bids: f64,
    pub asks: f64,
    /// `false`: at least this much, because a book ended before the band did.
    pub complete: bool,
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Band {
    OnePercent,
    TenBasisPoints,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Compared {
    pub exchange: String,
    /// In the order of [`MAJORS`], each on its perpetual with the most open
    /// interest there.
    pub books: [Option<MajorBook>; 3],
    pub timing: Option<Timing>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MajorBook {
    /// Median of 24 hours, in basis points of mid.
    pub spread_bps: f64,
    /// Within 10 basis points of mid.
    pub depth: Depth,
}

/// Rank correlation of one-minute BTC volumes, -1 to 1.
#[derive(Debug, Clone, PartialEq)]
pub struct Timing {
    pub value: f64,
    pub against: String,
}

pub(super) fn depth(
    conn: &Connection,
    market: u32,
    band: Band,
    at: i64,
) -> rusqlite::Result<Option<Depth>> {
    let query = match band {
        Band::OnePercent => {
            "SELECT bids, asks, complete FROM book
             WHERE market = ?1 AND minute > ?2 AND minute <= ?3"
        }
        Band::TenBasisPoints => {
            "SELECT bids10, asks10, complete10 FROM book
             WHERE market = ?1 AND minute > ?2 AND minute <= ?3"
        }
    };
    let books: Vec<(f64, f64, bool)> = conn
        .prepare_cached(query)?
        .query_map((market, (at - DAY) / MINUTE, at / MINUTE), |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let side = |side: fn(&(f64, f64, bool)) -> f64| {
        let median = median(books.iter().map(side).collect())?;
        // A short book holds at least what it shows. One above the middle of
        // the list stays there, whatever it really holds.
        let mut sorted: Vec<f64> = books.iter().map(side).collect();
        sorted.sort_unstable_by(f64::total_cmp);
        let middle = sorted[sorted.len() / 2];
        let exact = |book: &(f64, f64, bool)| book.2 || side(book) > middle;
        Some((median, books.iter().all(exact)))
    };
    let (Some((bids, bids_exact)), Some((asks, asks_exact))) = (side(|b| b.0), side(|b| b.1))
    else {
        return Ok(None);
    };
    Ok(Some(Depth {
        bids,
        asks,
        complete: bids_exact && asks_exact,
    }))
}

fn major_book(conn: &Connection, market: u32, at: i64) -> rusqlite::Result<Option<MajorBook>> {
    let Some(depth) = depth(conn, market, Band::TenBasisPoints, at)? else {
        return Ok(None);
    };
    let spreads = conn
        .prepare_cached(
            "SELECT spread_bps FROM book WHERE market = ?1 AND minute > ?2 AND minute <= ?3",
        )?
        .query_map((market, (at - DAY) / MINUTE, at / MINUTE), |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(median(spreads).map(|spread_bps| MajorBook { spread_bps, depth }))
}

/// The perpetual of `coin` with the most open interest on `exchange`.
pub(super) fn main_market<'a>(
    rows: &'a [MarketFigures],
    exchange: &str,
    coin: &str,
) -> Option<&'a MarketFigures> {
    rows.iter()
        .filter(|row| {
            row.market.coin == coin
                && row.market.identity.exchange == exchange
                && row.market.identity.market_type == UnifiedMarketType::Perp
        })
        .max_by(|a, b| {
            let oi = |row: &MarketFigures| row.oi_usd.unwrap_or(0.0);
            oi(a).total_cmp(&oi(b))
        })
}

fn timings(conn: &Connection, at: i64) -> rusqlite::Result<HashMap<String, Timing>> {
    let mut query = conn.prepare_cached(
        "SELECT exchange, against, value FROM volume_timing
         WHERE hour > ?1 AND value NOT NULL ORDER BY hour",
    )?;
    let mut rows = query.query([hour_of(at) - TIMING_HOURS])?;
    let mut newest = HashMap::new();
    while let Some(row) = rows.next()? {
        let timing = Timing {
            against: row.get(1)?,
            value: row.get(2)?,
        };
        newest.insert(row.get(0)?, timing);
    }
    Ok(newest)
}

pub(super) fn work_out(
    conn: &Connection,
    rows: &[MarketFigures],
    states: &[ExchangeState],
    at: i64,
) -> rusqlite::Result<Vec<Compared>> {
    let mut timings = or_empty(timings(conn, at))?;
    states
        .iter()
        .map(|state| {
            let mut books = [None; 3];
            for (book, coin) in books.iter_mut().zip(MAJORS) {
                if let Some(row) = main_market(rows, &state.exchange, coin) {
                    *book = or_empty(major_book(conn, row.market.id, at))?;
                }
            }
            Ok(Compared {
                timing: timings.remove(&state.exchange),
                exchange: state.exchange.clone(),
                books,
            })
        })
        .collect()
}
