//! What the settlements of a market come to. No database and no clock.

use super::{interval_of, KEPT, SAME};
use crate::{
    market_history::{funding::YEAR, tidy},
    recorder::{DAY, HOUR, MINUTE},
};

pub(super) const WINDOWS: [i64; 3] = [7 * DAY, 30 * DAY, 90 * DAY];
/// With less of a past there is no telling where a rate stands in it.
const LEAST_FOR_PERCENTILE: i64 = 14 * DAY;

/// A stored settlement.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Settled {
    pub time: i64,
    /// Percent of the position.
    pub rate: f64,
    /// As stored: known of every sample, and not of every other.
    pub interval: Option<i64>,
    pub is_sampled: bool,
}

/// Whether a row is paid on top of the one before and for no time of its own:
/// Binance settles a stock's dividend a second after the regular rate.
fn is_extra(rows: &[Settled], place: usize) -> bool {
    place > 0 && rows[place].time - rows[place - 1].time < MINUTE
}

/// Since the settlement before, ms. `None` for what is paid on top.
fn interval(rows: &[Settled], place: usize) -> Option<i64> {
    if is_extra(rows, place) {
        return None;
    }
    let before = place.checked_sub(1).map(|before| rows[before].time);
    let row = &rows[place];
    match before.and_then(|before| interval_of(before, row.time)) {
        // The hole before a sample is not its interval.
        Some(since) => Some(match row.interval.filter(|_| row.is_sampled) {
            Some(every) => every.min(since),
            None => since,
        }),
        None => row.interval,
    }
}

/// Percent a year.
fn a_year(rate: f64, interval: i64) -> f64 {
    rate * YEAR as f64 / interval as f64
}

/// Whether settlements are missing before a row. The exchange's own come
/// whole, however their pace changes; samples lack the hours nobody recorded.
fn is_after_gap(rows: &[Settled], place: usize) -> bool {
    let Some(before) = place.checked_sub(1).map(|before| &rows[before]) else {
        return true;
    };
    let row = &rows[place];
    let every = [before, row]
        .iter()
        .filter(|row| row.is_sampled)
        .filter_map(|row| row.interval)
        .max();
    // One missing sample is a gap. What an exchange settled may come late.
    let longest = every.map_or(DAY + SAME, |every| every + every / 2);
    row.time - before.time > longest
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct Summary {
    pub first: i64,
    pub last: i64,
    /// Of the last regular settlement, as the interval and the percentile.
    pub last_rate: f64,
    pub interval: Option<i64>,
    /// Percent, over each of [`WINDOWS`].
    pub paid: [Option<f64>; 3],
    /// 0 to 100.
    pub percentile: Option<f64>,
    /// The last settlement is older than it should be.
    pub is_late: bool,
}

/// Of a market's settlements, oldest first. `None` without one.
pub(super) fn summary(rows: &[Settled], now: i64) -> Option<Summary> {
    let last = rows.last()?;
    let inside = |time: i64, window: i64| time > last.time - window + SAME;
    let rows = {
        // One more, for the interval of the first.
        let first = rows.partition_point(|row| !inside(row.time, KEPT));
        &rows[first.saturating_sub(1)..]
    };
    let since = usize::from(!inside(rows[0].time, KEPT) && rows.len() > 1);
    let regular = (0..rows.len()).rev().find(|place| !is_extra(rows, *place));
    let regular = regular.unwrap_or(0);
    let every = interval(rows, regular);
    let is_late = now - last.time > 2 * every.unwrap_or(DAY) + HOUR;

    let whole_from = (0..rows.len())
        .rev()
        .find(|place| is_after_gap(rows, *place))
        .unwrap_or(0);
    let paid = WINDOWS.map(|window| {
        let first = rows.partition_point(|row| !inside(row.time, window));
        // The window begins within the time the first payment in it was for.
        let covers = first > whole_from || {
            // The first one's own is not known: it was for as long as the next.
            let next = (first + 1..rows.len()).find(|place| !is_extra(rows, *place));
            let next = next.and_then(|place| interval(rows, place));
            let for_first = next.or(rows[first].interval).unwrap_or(HOUR);
            rows[first].time - for_first <= last.time - window + SAME
        };
        let is_known = first >= whole_from && covers && !is_late;
        is_known.then(|| tidy(rows[first..].iter().map(|row| row.rate).sum()))
    });

    let percentile = every
        .filter(|_| !is_late && last.time - rows[since].time >= LEAST_FOR_PERCENTILE - SAME)
        .map(|every| {
            let mark = tidy(a_year(rows[regular].rate, every));
            let rates = (since..rows.len())
                .filter_map(|place| Some(tidy(a_year(rows[place].rate, interval(rows, place)?))));
            let (below, all) = rates.fold((0, 0), |(below, all), rate| {
                (below + usize::from(rate <= mark), all + 1)
            });
            (below as f64 / all as f64 * 1_000.0).round() / 10.0
        });
    Some(Summary {
        first: rows[since].time,
        last: last.time,
        last_rate: rows[regular].rate,
        interval: every,
        paid,
        percentile,
        is_late,
    })
}

/// What was paid in each bucket for the time it was paid for, in percent a
/// year. An hour's settlement weighs an eighth of one for eight hours.
pub(super) fn means(
    rows: &[Settled],
    first_bucket: i64,
    width: i64,
    count: usize,
) -> Vec<Option<f64>> {
    let mut sums = vec![(0.0, 0); count];
    // Of the last regular row, if it counted.
    let mut bucket = None;
    for (place, row) in rows.iter().enumerate() {
        let every = match is_extra(rows, place) {
            true => 0,
            false => {
                let every = interval(rows, place);
                let place = (row.time - first_bucket).div_euclid(width);
                bucket = usize::try_from(place)
                    .ok()
                    .filter(|place| *place < count && every.is_some());
                every.unwrap_or(0)
            }
        };
        if let Some(bucket) = bucket {
            sums[bucket].0 += row.rate;
            sums[bucket].1 += every;
        }
    }
    sums.into_iter()
        .map(|(rate, time)| (time > 0).then(|| a_year(rate, time)))
        .collect()
}
