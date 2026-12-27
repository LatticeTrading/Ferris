//! What is far from a market's own last 30 days now, worked out once a minute
//! for `GET /v1/recorder/unusual`.
//!
//! Once an hour the hourly values say what is normal for a market: per measure
//! the median, and how far from it 95 of 100 hours stay. Each minute holds the
//! newest figures against that. When something began is only kept in memory;
//! after a start it is found again in the recorded minutes.

use std::{collections::BTreeMap, sync::Arc};

use parking_lot::RwLock;
use rusqlite::Connection;
use serde::Serialize;

use super::{
    figures::{change, MarketFigures},
    hour_of,
    live::Live,
    market::{Market, Unit},
    read::{read_hours, thinned, value, Span, MAX_AGE_MINUTES},
    Field, DAY, HOUR, MINUTE,
};

/// How far back what is normal is taken from.
const NORMAL_DAYS: i64 = 30;
/// Hours of a measure that must be known before it says what is normal.
pub const NEEDED_HOURS: usize = 7 * 24;
/// The hourly values read: a change needs the hour before as well.
const HOURS: usize = NORMAL_DAYS as usize * 24 + 1;
/// Markets with more open than this are looked at.
const MIN_OI_USD: f64 = 1e6;
/// Listed from this many times the usual large move.
pub const LISTED_FROM: f64 = 2.0;
/// It ends when it falls under this.
const ENDS_UNDER: f64 = 1.5;
/// So long without a value ends it too.
const FORGOTTEN_AFTER: i64 = HOUR;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Measure {
    /// Percent in an hour, of coins.
    #[serde(rename = "openInterest1h")]
    OpenInterest,
    /// Percent in an hour, of the mark price.
    #[serde(rename = "price1h")]
    Price,
    /// Percent a year.
    #[serde(rename = "funding")]
    Funding,
    /// Of the last 24 hours, in percent above its median.
    #[serde(rename = "volume24h")]
    Volume,
}

const MEASURES: [Measure; 4] = [
    Measure::OpenInterest,
    Measure::Price,
    Measure::Funding,
    Measure::Volume,
];

impl Measure {
    /// The least a usual large move is taken for. Without it any stir of a
    /// market that never moves would count.
    fn least(self) -> f64 {
        match self {
            Self::OpenInterest => 1.0,
            Self::Price => 0.5,
            Self::Funding => 5.0,
            Self::Volume => 25.0,
        }
    }
}

/// What is far from its usual, as of the last round.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Unusual {
    /// The most any market has of one measure, in whole days.
    pub history_days: usize,
    /// Markets that are looked at and have no measure known for long enough.
    pub learning: usize,
    /// The furthest first.
    pub rows: Vec<Deviation>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Deviation {
    pub market: Arc<Market>,
    pub measure: Measure,
    pub value: f64,
    /// The median.
    pub usual: f64,
    /// 95 of 100 hours are no further from it.
    pub usual_large: f64,
    /// How many times that it is away.
    pub times: f64,
    /// ms.
    pub since: i64,
    pub oi_usd: f64,
}

/// What is normal for one measure of one market.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Normal {
    usual: f64,
    large: f64,
    /// Of volume, the median it is given in percent above.
    above: Option<f64>,
}

impl Normal {
    /// `hours` are the known ones, in any order; they are used up.
    fn of(measure: Measure, hours: &mut [f32]) -> Option<Self> {
        if hours.len() < NEEDED_HOURS {
            return None;
        }
        let median = median(hours);
        let mut normal = match measure {
            Measure::Volume if median <= 0.0 => return None,
            Measure::Volume => Self {
                usual: 0.0,
                large: 0.0,
                above: Some(median),
            },
            _ => Self {
                usual: median,
                large: 0.0,
                above: None,
            },
        };
        for hour in hours.iter_mut() {
            *hour = (normal.value(f64::from(*hour)) - normal.usual).abs() as f32;
        }
        let place = (hours.len() * 95).div_ceil(100) - 1;
        let (_, large, _) = hours.select_nth_unstable_by(place, f32::total_cmp);
        normal.large = f64::from(*large).max(measure.least());
        Some(normal)
    }

    /// What is shown for a figure of the recorder.
    fn value(&self, figure: f64) -> f64 {
        self.above
            .map_or(figure, |median| (figure / median - 1.0) * 100.0)
    }

    fn times(&self, value: f64) -> f64 {
        (value - self.usual).abs() / self.large
    }
}

/// Reorders `values`, of which there is one at least.
fn median(values: &mut [f32]) -> f64 {
    let is_even = values.len().is_multiple_of(2);
    let middle = values.len() / 2;
    let (below, middle, _) = values.select_nth_unstable_by(middle, f32::total_cmp);
    let upper = f64::from(*middle);
    match below.iter().copied().max_by(f32::total_cmp) {
        Some(lower) if is_even => (f64::from(lower) + upper) / 2.0,
        _ => upper,
    }
}

/// What the hourly values say of one market, in the order of [`MEASURES`].
#[derive(Debug, Clone, Copy, Default)]
struct Learned {
    normals: [Option<Normal>; 4],
    /// Known of the measure with the most.
    hours: usize,
}

/// One measure of one market from round to round.
#[derive(Debug, Clone, Copy, Default)]
struct Watched {
    /// Since when it has been far from its usual, if it is.
    since: Option<i64>,
    /// The last round that had a value, ms.
    seen: i64,
}

/// What is kept from one round to the next.
#[derive(Default)]
pub(super) struct Scanner {
    /// The hour `learned` was worked out in.
    hour: Option<i64>,
    /// By market id, as is `watched`.
    learned: Vec<Learned>,
    watched: Vec<[Watched; 4]>,
}

impl Scanner {
    /// `markets` are the figures of the round at `at`, `volume` the stored
    /// volumes of the same instant.
    pub fn round(
        &mut self,
        live: &RwLock<Live>,
        conn: &Connection,
        at: i64,
        markets: &[MarketFigures],
        volume: &[f32],
    ) -> rusqlite::Result<Unusual> {
        let hour = hour_of(at);
        if self.hour != Some(hour) {
            self.learned = learn(live, conn, hour)?;
            self.watched.resize(self.learned.len(), Default::default());
            self.hour = Some(hour);
        }
        let hours = self.learned.iter().map(|learned| learned.hours).max();
        let mut unusual = Unusual {
            history_days: hours.unwrap_or(0) / 24,
            ..Unusual::default()
        };
        for row in markets {
            let Some(oi_usd) = row.oi_usd.filter(|oi| *oi > MIN_OI_USD) else {
                continue;
            };
            let id = row.market.id as usize;
            let learned = self.learned.get(id).zip(self.watched.get_mut(id));
            let Some((learned, watched)) =
                learned.filter(|(learned, _)| learned.normals.iter().any(Option::is_some))
            else {
                unusual.learning += 1;
                continue;
            };
            let figures = [
                row.oi_change[0],
                row.price_change[0],
                row.funding,
                value(volume, row.market.id),
            ];
            for (place, measure) in MEASURES.into_iter().enumerate() {
                let (Some(normal), Some(figure)) = (learned.normals[place], figures[place]) else {
                    continue;
                };
                let watched = &mut watched[place];
                let value = normal.value(figure);
                let times = normal.times(value);
                let is_new = at - watched.seen > FORGOTTEN_AFTER;
                let mut since = watched.since.filter(|_| !is_new && times >= ENDS_UNDER);
                if is_new && times >= ENDS_UNDER {
                    // After a start only the recorded minutes know it.
                    since = began(live, conn, &row.market, measure, &normal, at)?;
                }
                if times >= LISTED_FROM {
                    let since = *since.get_or_insert(at);
                    unusual.rows.push(Deviation {
                        market: row.market.clone(),
                        measure,
                        value,
                        usual: normal.usual,
                        usual_large: normal.large,
                        times,
                        since,
                        oi_usd,
                    });
                }
                *watched = Watched { since, seen: at };
            }
        }
        unusual.rows.sort_by(|a, b| b.times.total_cmp(&a.times));
        Ok(unusual)
    }
}

/// What is normal for every market, by id, from the hours up to `hour`.
fn learn(live: &RwLock<Live>, conn: &Connection, hour: i64) -> rusqlite::Result<Vec<Learned>> {
    let (markets, ids) = {
        let live = live.read();
        let markets: Vec<_> = live.markets.iter().cloned().collect();
        (markets, live.markets.len())
    };
    let first = hour + 1 - HOURS as i64;
    let read = |field| read_hours(conn, field, first..=hour, ids);
    let of = |id: u32| id as usize * HOURS..(id as usize + 1) * HOURS;
    let mut learned = vec![Learned::default(); ids];
    let mut known = Vec::with_capacity(HOURS);
    let mut take = |measure: Measure, id: u32, hours: &mut dyn Iterator<Item = f32>| {
        known.clear();
        known.extend(hours.filter(|value| value.is_finite()));
        let learned = &mut learned[id as usize];
        learned.hours = learned.hours.max(known.len());
        learned.normals[measure as usize] = Normal::of(measure, &mut known);
    };
    let moved = |pair: &[f32]| ((f64::from(pair[1]) / f64::from(pair[0]) - 1.0) * 100.0) as f32;

    // One list after the other: each takes 15 MB.
    let mark = read(Field::Mark)?;
    for market in &markets {
        let mut changes = mark[of(market.id)].windows(2).map(moved);
        take(Measure::Price, market.id, &mut changes);
    }
    let mut oi = read(Field::OpenInterest)?;
    for market in &markets {
        let range = of(market.id);
        let oi = &mut oi[range.clone()];
        for (hour, oi) in (first..).zip(oi.iter_mut()) {
            *oi = market.one_side(Field::OpenInterest, *oi, hour * HOUR);
        }
        match market.oi_unit {
            Some(Unit::Coins) => {}
            // What is proportional to coins, as the figures have it.
            Some(Unit::Dollars) => {
                for (oi, mark) in oi.iter_mut().zip(&mark[range]) {
                    *oi /= mark;
                }
            }
            None => continue,
        }
        take(
            Measure::OpenInterest,
            market.id,
            &mut oi.windows(2).map(moved),
        );
    }
    drop((mark, oi));
    for (field, measure) in [
        (Field::Funding, Measure::Funding),
        (Field::Volume, Measure::Volume),
    ] {
        let values = read(field)?;
        for market in &markets {
            let values = (first..).zip(&values[of(market.id)]).skip(1);
            let mut counted =
                values.map(|(hour, value)| market.one_side(field, *value, hour * HOUR));
            take(measure, market.id, &mut counted);
        }
    }
    Ok(learned)
}

/// Since when a measure has been far from its usual, by the recorded minutes
/// up to `at`: the first with [`LISTED_FROM`] times since it was last under
/// [`ENDS_UNDER`]. `None` if there is none.
fn began(
    live: &RwLock<Live>,
    conn: &Connection,
    market: &Market,
    measure: Measure,
    normal: &Normal,
    at: i64,
) -> rusqlite::Result<Option<i64>> {
    let mut since = None;
    let mut seen = at;
    for day in 0..NORMAL_DAYS {
        let until = at + MINUTE - day * DAY;
        let span = Span {
            from: until - DAY,
            until,
            step: MINUTE,
        };
        for (time, figure) in minutes(live, conn, market, measure, span)?
            .into_iter()
            .rev()
        {
            if seen - time > FORGOTTEN_AFTER {
                return Ok(since);
            }
            let times = normal.times(normal.value(figure));
            if times < ENDS_UNDER {
                return Ok(since);
            }
            if times >= LISTED_FROM {
                since = Some(time);
            }
            seen = time;
        }
        if seen - span.from > FORGOTTEN_AFTER {
            break;
        }
    }
    Ok(since)
}

/// A measure's figures in the minutes that have one, oldest first.
fn minutes(
    live: &RwLock<Live>,
    conn: &Connection,
    market: &Market,
    measure: Measure,
    span: Span,
) -> rusqlite::Result<Vec<(i64, f64)>> {
    let field = match measure {
        Measure::Funding => Field::Funding,
        Measure::Volume => Field::Volume,
        Measure::Price => Field::Mark,
        Measure::OpenInterest => Field::OpenInterest,
    };
    if matches!(measure, Measure::Funding | Measure::Volume) {
        let points = thinned(live, conn, market, field, span)?;
        return Ok(points.into_iter().collect());
    }
    let age = (MAX_AGE_MINUTES - 1) * MINUTE;
    let wider = Span {
        from: span.from - HOUR - age,
        ..span
    };
    let points = thinned(live, conn, market, field, wider)?;
    let mark = match market.oi_unit {
        Some(Unit::Dollars) if measure == Measure::OpenInterest => {
            Some(thinned(live, conn, market, Field::Mark, wider)?)
        }
        _ => None,
    };
    let at = |time: i64| {
        let last = |points: &BTreeMap<i64, f64>| {
            let (_, value) = points.range(time - age..=time).next_back()?;
            Some(*value)
        };
        let value = last(&points)?;
        match &mark {
            Some(mark) => Some(value / last(mark)?),
            None => Some(value),
        }
    };
    let times = points.range(span.from..).map(|(time, _)| *time);
    Ok(times
        .filter_map(|time| Some((time, change(at(time), at(time - HOUR))?)))
        .collect())
}
