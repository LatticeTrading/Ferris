//! `liquidations`: what was closed by force in each bucket, in the quote.
//!
//! All of it is read from what [`crate::liquidation_history`] stored, also what
//! Bitfinex and Nado publish themselves: their pages hold every market, so one
//! market's past would cost all of theirs.

use super::{
    join::{floor, By, Point, Series, Wanted},
    offer::{about, Offer},
    HistoryError, Market,
};
use crate::{
    liquidation_history::{buckets, BITFINEX_SINCE, NADO_SINCE},
    recorder::{read::Span, Recorder},
};

pub(super) fn offer(exchange: &str) -> Result<Offer, String> {
    let name = about(exchange).0;
    let note = match exchange {
        "binance" => {
            "{exchange} publishes at most one liquidation per market and second: there were more"
        }
        "bybit" => "Valued at the price at which each position was bankrupt, not at its trades'",
        "bitfinex" => "The whole position, at the time it began to be closed",
        "nado" => "{exchange} publishes only how much was liquidated, not on which side",
        "lighterxyz" => return Err(format!("Ferris has no liquidation history of {name} yet")),
        _ => return Err(format!("{name} publishes no liquidations of all its users")),
    };
    Ok(Offer {
        note: Some(note),
        ..Offer::recorded()
    })
}

/// Since when an exchange publishes them, for the capabilities. The others are
/// recorded, and the answers say since when.
pub(super) fn published_since(exchange: &str) -> Option<i64> {
    match exchange {
        "bitfinex" => Some(BITFINEX_SINCE),
        "nado" => Some(NADO_SINCE),
        _ => None,
    }
}

pub(super) async fn series(
    recorder: &Recorder,
    market: &Market,
    step: i64,
    wanted: &Wanted,
) -> Result<Series, HistoryError> {
    if market.exchange == "binance" && market.is_inverse {
        return Err(HistoryError::Unsupported(
            "Binance's stream of liquidations has USD-M contracts only".into(),
        ));
    }
    let until = floor(wanted.until - 1, step) + step;
    let from = until - wanted.limit as i64 * step;
    let span = Span { from, until, step };
    let found = buckets(
        recorder,
        &market.exchange,
        &market.id,
        market.listed_at,
        span,
    )
    .await?;
    let by = match published_since(&market.exchange) {
        Some(_) => By::Venue,
        None => By::Recorder,
    };
    let point = |bucket: &crate::liquidation_history::Bucket| Point {
        time: bucket.time,
        values: [
            bucket.long,
            bucket.short,
            bucket.total,
            bucket.count.map(|count| count as f64),
        ],
        by,
    };
    Ok(Series {
        points: found.buckets.iter().map(point).collect(),
        older: found.since.filter(|since| *since < from).map(|_| from),
        available_from: found.since,
        fetched_at: found.read_until.unwrap_or(wanted.now),
        stale: found.stale,
        partial: found.partial,
    })
}
