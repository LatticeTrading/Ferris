//! What changed from one book to the next, for a client that holds the first:
//! the levels whose amount is another, a level that is gone with an amount of
//! zero, and the members beside the levels that differ. Applying them to the
//! first book's top `levels` gives exactly the second's.
//!
//! That works by price, so each side must hold every price once, from its best
//! outward, with something resting there. A book that does not (Lighter lists
//! orders, several to a price) has no changes to tell, and is sent whole.

use serde::Serialize;

use super::BookMetadata;
use crate::models::CcxtOrderBook;

type Level = (f64, f64);

/// The changes as the wire has them. A member that is absent is as it was; one
/// that became `null` is `null`.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct BookChanges<'a> {
    asks: Vec<Level>,
    bids: Vec<Level>,
    #[serde(skip_serializing_if = "Option::is_none")]
    datetime: Option<Option<&'a str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    timestamp: Option<Option<u64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    nonce: Option<Option<u64>>,
    /// All of it, when any of it changed.
    #[serde(flatten)]
    metadata: Option<&'a BookMetadata>,
}

impl<'a> BookChanges<'a> {
    /// From the top `levels` of `base` to those of `next`. `None` where `next`
    /// must be sent whole: a book that cannot be told by price, another
    /// symbol, or so many changes that the book itself is shorter.
    pub(crate) fn between(
        base: &CcxtOrderBook,
        next: &'a CcxtOrderBook,
        levels: usize,
    ) -> Option<Self> {
        if base.symbol != next.symbol {
            return None;
        }
        let (old_asks, new_asks) = (top(&base.asks, levels), top(&next.asks, levels));
        let (old_bids, new_bids) = (top(&base.bids, levels), top(&next.bids, levels));
        let asks = side(old_asks, new_asks, |price, than| price < than)?;
        let bids = side(old_bids, new_bids, |price, than| price > than)?;
        if asks.len() + bids.len() > new_asks.len() + new_bids.len() {
            return None;
        }
        Some(Self {
            asks,
            bids,
            datetime: (base.datetime != next.datetime).then_some(next.datetime.as_deref()),
            timestamp: (base.timestamp != next.timestamp).then_some(next.timestamp),
            nonce: (base.nonce != next.nonce).then_some(next.nonce),
            metadata: (base.metadata != next.metadata).then_some(&next.metadata),
        })
    }
}

/// The levels a viewer of `levels` a side sees.
pub(crate) fn top(side: &[Level], levels: usize) -> &[Level] {
    &side[..side.len().min(levels)]
}

/// One side's changes, from its best price outward. `better` says which of two
/// prices comes first.
fn side(base: &[Level], next: &[Level], better: fn(f64, f64) -> bool) -> Option<Vec<Level>> {
    let by_price = |levels: &[Level]| {
        levels.iter().all(|&(price, amount)| {
            price.is_finite() && price > 0.0 && amount.is_finite() && amount > 0.0
        }) && levels.windows(2).all(|pair| better(pair[0].0, pair[1].0))
    };
    if !by_price(base) || !by_price(next) {
        return None;
    }
    let mut changes = Vec::new();
    let (mut old, mut new) = (base.iter().peekable(), next.iter().peekable());
    loop {
        match (old.peek(), new.peek()) {
            (Some(was), Some(is)) if was.0 == is.0 => {
                if was.1 != is.1 {
                    changes.push(**is);
                }
                old.next();
                new.next();
            }
            (Some(was), Some(is)) if better(was.0, is.0) => {
                changes.push((was.0, 0.0));
                old.next();
            }
            (_, Some(is)) => {
                changes.push(**is);
                new.next();
            }
            (Some(was), None) => {
                changes.push((was.0, 0.0));
                old.next();
            }
            (None, None) => return Some(changes),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use super::*;

    fn book(bids: &[Level], asks: &[Level]) -> CcxtOrderBook {
        CcxtOrderBook {
            bids: bids.to_vec(),
            asks: asks.to_vec(),
            datetime: Some("2026-01-01T00:00:00.000Z".into()),
            timestamp: Some(1),
            nonce: Some(7),
            symbol: Some("BTC/USDT:USDT".into()),
            ..Default::default()
        }
    }

    fn wire(base: &CcxtOrderBook, next: &CcxtOrderBook, levels: usize) -> Option<Value> {
        BookChanges::between(base, next, levels)
            .map(|changes| serde_json::to_value(changes).unwrap())
    }

    #[test]
    fn only_the_levels_that_differ_are_told_and_a_gone_one_is_zero() {
        let base = book(
            &[(100.0, 1.0), (99.0, 2.0), (98.0, 3.0), (97.0, 4.0)],
            &[(101.0, 1.0), (102.0, 2.0), (103.0, 3.0)],
        );
        // A new best bid, one amount, one gone from the middle; asks lose
        // their best and gain a last.
        let mut next = book(
            &[(100.5, 9.0), (100.0, 1.0), (99.0, 2.5), (97.0, 4.0)],
            &[(102.0, 2.0), (103.0, 3.0), (104.0, 1.0)],
        );
        assert_eq!(
            wire(&base, &next, 200).unwrap(),
            json!({
                "bids": [[100.5, 9.0], [99.0, 2.5], [98.0, 0.0]],
                "asks": [[101.0, 0.0], [104.0, 1.0]],
            })
        );
        // Beside the levels: what differs, null where it became null.
        next.timestamp = Some(2);
        next.nonce = None;
        let told = wire(&base, &next, 200).unwrap();
        assert_eq!(told["timestamp"], 2);
        assert_eq!(told.get("nonce"), Some(&Value::Null));
        assert_eq!(told.get("datetime"), None);
        assert_eq!(told.get("amountUnit"), None);
        next.metadata.liquidity_timestamp = Some(5);
        let told = wire(&base, &next, 200).unwrap();
        assert_eq!(told["liquidityTimestamp"], 5);
        assert_eq!(told["amountUnit"], "unknown");
    }

    #[test]
    fn a_viewer_is_told_of_its_own_depth_alone() {
        let base = book(
            &[(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)],
            &[(101.0, 1.0), (102.0, 1.0), (103.0, 1.0)],
        );
        let next = book(
            &[(99.0, 2.0), (98.0, 3.0), (97.0, 1.0)],
            &[(101.0, 1.0), (102.0, 1.0), (103.0, 5.0)],
        );
        // The third bid came into a view of two; the third ask never was in it.
        assert_eq!(
            wire(&base, &next, 2).unwrap(),
            json!({"bids": [[100.0, 0.0], [98.0, 3.0]], "asks": []})
        );
    }

    #[test]
    fn a_side_that_empties_or_fills_is_told_by_its_levels() {
        let two = book(&[(100.0, 1.0)], &[(101.0, 1.0), (102.0, 1.0)]);
        let no_bids = book(&[], &[(101.0, 1.0), (102.0, 1.0)]);
        assert_eq!(
            wire(&two, &no_bids, 9).unwrap(),
            json!({"bids": [[100.0, 0.0]], "asks": []})
        );
        assert_eq!(
            wire(&no_bids, &two, 9).unwrap(),
            json!({"bids": [[100.0, 1.0]], "asks": []})
        );
    }

    #[test]
    fn a_book_that_changes_cannot_tell_is_sent_whole() {
        let sound = book(&[(100.0, 1.0), (99.0, 1.0)], &[(101.0, 1.0)]);
        for unsound in [
            // Two orders at a price, out of order, nothing resting, no price.
            book(&[(100.0, 1.0), (100.0, 2.0)], &[(101.0, 1.0)]),
            book(&[(99.0, 1.0), (100.0, 1.0)], &[(101.0, 1.0)]),
            book(&[(100.0, 1.0), (99.0, 0.0)], &[(101.0, 1.0)]),
            book(&[(100.0, 1.0)], &[(f64::NAN, 1.0)]),
        ] {
            assert!(wire(&sound, &unsound, 9).is_none(), "{unsound:?}");
            assert!(wire(&unsound, &sound, 9).is_none(), "{unsound:?}");
        }
        // Another market under the topic, and a book with nothing in common.
        let mut other = book(&sound.bids, &sound.asks);
        other.symbol = Some("ETH/USDT:USDT".into());
        assert!(wire(&sound, &other, 9).is_none());
        let jumped = book(&[(90.0, 1.0), (89.0, 1.0)], &[(91.0, 1.0)]);
        assert!(wire(&sound, &jumped, 9).is_none());
    }
}
