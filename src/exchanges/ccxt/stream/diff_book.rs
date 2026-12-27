//! One order book kept up to date from a snapshot and diffs that name removed
//! levels by position. Such a diff carries nothing that ties it to the book it
//! was made from, so anything that does not fit means the book is lost: the
//! caller must drop it, never repair it.
use std::cmp::Ordering;

use ccxt::Value;

/// Levels the venue sends per side.
pub(in crate::exchanges::ccxt) const DEPTH: usize = 20;

#[derive(Clone)]
pub(in crate::exchanges::ccxt) struct Level {
    price: f64,
    /// The level as the stock parser reads it.
    row: Value,
}

impl Level {
    pub fn new(price: &str, size: &str, row: Value) -> Result<Self, String> {
        let positive = |text: &str| {
            text.parse()
                .ok()
                .filter(|number: &f64| number.is_finite() && *number > 0.0)
                .ok_or_else(|| format!("invalid level {price} x {size}"))
        };
        positive(size)?;
        Ok(Self {
            price: positive(price)?,
            row,
        })
    }
}

/// Bids first, best price first.
type Sides<T> = [Vec<T>; 2];

pub(in crate::exchanges::ccxt) enum BookUpdate {
    Snapshot {
        time: i64,
        levels: Sides<Level>,
    },
    Diff {
        time: i64,
        /// Levels added or changed.
        levels: Sides<Level>,
        /// Positions of removed levels in the book before this diff.
        removed: Sides<usize>,
    },
}

pub(in crate::exchanges::ccxt) struct DiffBook {
    time: i64,
    sides: Sides<Level>,
    /// Whether a diff was applied since the snapshot.
    advanced: bool,
}

/// Order of two prices on a side: bids fall, asks rise.
fn order(side: usize, a: f64, b: f64) -> Ordering {
    if side == 0 {
        b.total_cmp(&a)
    } else {
        a.total_cmp(&b)
    }
}

impl DiffBook {
    pub fn new(time: i64, mut sides: Sides<Level>) -> Result<Self, String> {
        for (side, levels) in sides.iter_mut().enumerate() {
            if !levels
                .windows(2)
                .all(|pair| order(side, pair[0].price, pair[1].price).is_lt())
            {
                return Err("unsorted snapshot".into());
            }
            levels.truncate(DEPTH);
        }
        let book = Self {
            time,
            sides,
            advanced: false,
        };
        book.uncrossed()?;
        Ok(book)
    }

    /// Whether the book changed. After an error it must not be used again.
    pub fn apply(
        &mut self,
        time: i64,
        levels: Sides<Level>,
        removed: Sides<usize>,
    ) -> Result<bool, String> {
        if time <= self.time {
            // The venue sends the diffs that were under way when it took the
            // snapshot after it. They are part of it, and their positions
            // belong to an earlier book.
            return if self.advanced {
                Err(format!("diff of {time} after the book of {}", self.time))
            } else {
                Ok(false)
            };
        }
        for (side, (levels, removed)) in levels.into_iter().zip(removed).enumerate() {
            let book = &mut self.sides[side];
            if levels.len() > DEPTH || removed.len() > DEPTH {
                return Err("oversized diff".into());
            }
            if let Some(index) = removed.iter().find(|index| **index >= book.len()) {
                return Err(format!("no level {index} to remove from {}", book.len()));
            }
            let mut position = 0;
            book.retain(|_| {
                position += 1;
                !removed.contains(&(position - 1))
            });
            for level in levels {
                match book.binary_search_by(|held| order(side, held.price, level.price)) {
                    Ok(held) => book[held] = level,
                    Err(place) => book.insert(place, level),
                }
            }
            book.truncate(DEPTH);
        }
        self.uncrossed()?;
        self.time = time;
        self.advanced = true;
        Ok(true)
    }

    fn uncrossed(&self) -> Result<(), String> {
        match (self.sides[0].first(), self.sides[1].first()) {
            (Some(bid), Some(ask)) if bid.price >= ask.price => {
                Err(format!("crossed at {} / {}", bid.price, ask.price))
            }
            _ => Ok(()),
        }
    }

    pub fn time(&self) -> i64 {
        self.time
    }

    /// Bids and asks as `[[row, ...], [row, ...]]`.
    pub fn rows(&self) -> Value {
        let rows = |side: &Vec<Level>| {
            Value::from(
                side.iter()
                    .map(|level| level.row.clone())
                    .collect::<Vec<_>>(),
            )
        };
        Value::from(self.sides.iter().map(rows).collect::<Vec<_>>())
    }
}

#[cfg(test)]
mod tests;
