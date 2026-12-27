//! The recorder's answers. Other modules call these and write no SQL for them.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use parking_lot::RwLock;
use rusqlite::Connection;

use super::{
    block, closes, day_of, hour_of,
    live::{stored_block, unpack, Live},
    market::{is_dollar, is_main_dollar, Market, Markets, Unit},
    oi_profile::{profile, Change},
    store::or_empty,
    Field, OiProfile, Recorder, StoreError, DAY, HOUR, MINUTE, MINUTES,
};

/// An instant is answered with the last value at most this old.
pub(super) const MAX_AGE_MINUTES: i64 = 10;

/// A stretch of the past, and how fine it is wanted.
#[derive(Debug, Clone, Copy)]
pub struct Span {
    /// ms, inclusive.
    pub from: i64,
    /// ms, exclusive.
    pub until: i64,
    /// Width of a bucket in ms: a minute at least. Buckets are counted from
    /// 1970, as those of candles are.
    pub step: i64,
}

/// In what amounts are wanted. Prices and funding are the same in all three.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum In {
    /// As the exchange gave them; [`Market::oi_unit`] and
    /// [`Market::volume_unit`] say what they count.
    Stored,
    /// Of the coin: PEPE on `1000PEPE`.
    Coins,
    /// At the coin's median price of the same bucket.
    Dollars,
}

/// The last value of a bucket. A bucket without one is left out. What an
/// exchange published of the time before recording are values at full marks:
/// one at 13:00 says how the bucket before ended.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Point {
    /// Start of the bucket, ms.
    pub time: i64,
    pub value: f64,
}

/// Of one market.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Closes {
    /// The days the exchange was asked for, from (inclusive) and until
    /// (exclusive), ms. One of them without a point had no candle.
    pub asked: Option<(i64, i64)>,
    pub points: Vec<Point>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct History {
    pub market: Arc<Market>,
    pub points: Vec<Point>,
}

/// What a total is of.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Of {
    All,
    Exchange(String),
    Coin(String),
}

impl Of {
    pub(super) fn key(&self) -> (u8, &str) {
        match self {
            Self::All => (0, ""),
            Self::Exchange(exchange) => (1, exchange),
            Self::Coin(coin) => (2, coin),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Total {
    /// The full hour it stands for, ms.
    pub time: i64,
    /// Open interest, one side, in dollars.
    pub oi_usd: Option<f64>,
    /// Volume of the 24 hours before, in dollars.
    pub volume_usd: Option<f64>,
    /// Percent a year, weighted by the open interest of the perpetuals that
    /// have both.
    pub funding: Option<f64>,
    /// Markets with open interest or volume in dollars.
    pub markets: u32,
}

/// How far the fetch of an exchange's own past got.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Backfill {
    /// The oldest value it brought, ms.
    pub oldest: Option<i64>,
    /// It has asked for everything since then, ms.
    pub reached: Option<i64>,
    /// The exchange has nothing older.
    pub done: bool,
}

impl Recorder {
    /// Every market ever recorded.
    pub fn markets(&self) -> Vec<Arc<Market>> {
        self.recorded().map_or_else(
            |_| Vec::new(),
            |recorded| recorded.live.read().markets.iter().cloned().collect(),
        )
    }

    /// A market by the catalog's id.
    pub fn market(&self, market_id: &str) -> Option<Arc<Market>> {
        let recorded = self.recorded().ok()?;
        let live = recorded.live.read();
        live.markets.find(market_id).cloned()
    }

    /// The markets of an exchange that had a value since then, ms.
    pub fn markets_since(&self, exchange: &str, since: i64) -> Vec<Arc<Market>> {
        let Ok(recorded) = self.recorded() else {
            return Vec::new();
        };
        let live = recorded.live.read();
        let of_exchange = live
            .markets
            .iter()
            .filter(|market| market.identity.exchange == exchange);
        of_exchange
            .filter(|market| live.markets.last_seen(market.id).max(market.first_seen) >= since)
            .cloned()
            .collect()
    }

    /// Whether the newest round is older than it should be.
    pub(crate) fn is_behind(&self, now: i64) -> bool {
        self.recorded().map_or(true, |recorded| {
            super::routes::is_stale(recorded.live.read().recorded_at, now)
        })
    }

    /// One market, one field. `None` for a market never recorded.
    pub async fn history(
        &self,
        market_id: &str,
        field: Field,
        unit: In,
        span: Span,
    ) -> Result<Option<History>, StoreError> {
        let recorded = self.recorded()?;
        let Some(market) = recorded.live.read().markets.find(market_id).cloned() else {
            return Ok(None);
        };
        let live = recorded.live.clone();
        recorded
            .readers
            .read(move |conn| {
                let histories = histories(&live, conn, vec![market], field, unit, span)?;
                Ok(histories.into_iter().next())
            })
            .await
    }

    /// One coin on every exchange, by the key of [`Market::coin`].
    pub async fn coin_history(
        &self,
        coin: &str,
        field: Field,
        unit: In,
        span: Span,
    ) -> Result<Vec<History>, StoreError> {
        let recorded = self.recorded()?;
        let markets = of_coin(&recorded.live.read().markets, coin);
        let live = recorded.live.clone();
        recorded
            .readers
            .read(move |conn| histories(&live, conn, markets, field, unit, span))
            .await
    }

    /// Every market of one exchange, as stored. It unpacks a block of each for
    /// every day of the span: for minutes of one day, not for months.
    pub async fn exchange_history(
        &self,
        exchange: &str,
        field: Field,
        span: Span,
    ) -> Result<Vec<History>, StoreError> {
        let recorded = self.recorded()?;
        let live = recorded.live.clone();
        let markets = live
            .read()
            .markets
            .iter()
            .filter(|market| market.identity.exchange == exchange)
            .cloned()
            .collect();
        recorded
            .readers
            .read(move |conn| histories(&live, conn, markets, field, In::Stored, span))
            .await
    }

    /// How much of a market's open interest was added and removed at each
    /// price, in `rows` price ranges. `until` is exclusive. `None` for a market
    /// never recorded.
    pub async fn oi_profile(
        &self,
        market_id: &str,
        from: i64,
        until: i64,
        rows: usize,
    ) -> Result<Option<OiProfile>, StoreError> {
        let recorded = self.recorded()?;
        let Some(market) = recorded.live.read().markets.find(market_id).cloned() else {
            return Ok(None);
        };
        let live = recorded.live.clone();
        let span = Span {
            from,
            until,
            step: MINUTE,
        };
        recorded
            .readers
            .read(move |conn| oi_profile(&live, conn, &market, span, rows).map(Some))
            .await
    }

    /// All markets at one instant, as stored: the last value at most 10
    /// minutes old. Cheap for the running day and for a full hour of any day.
    /// Any other minute unpacks a block of every market, about 0.2 s: never on
    /// a request.
    pub async fn instant(
        &self,
        field: Field,
        at: i64,
    ) -> Result<Vec<(Arc<Market>, f64)>, StoreError> {
        let recorded = self.recorded()?;
        let live = recorded.live.clone();
        recorded
            .readers
            .read(move |conn| {
                let values = instant(&live, conn, field, at)?;
                let live = live.read();
                Ok(live
                    .markets
                    .iter()
                    .filter_map(|market| Some((market.clone(), value(&values, market.id)?)))
                    .collect())
            })
            .await
    }

    /// The hourly totals of an exchange, a coin or everything recorded, oldest
    /// first. An hour nothing was recorded in is left out.
    pub async fn totals(&self, of: Of, from: i64, until: i64) -> Result<Vec<Total>, StoreError> {
        self.recorded()?
            .readers
            .read(move |conn| {
                let (kind, key) = of.key();
                conn.prepare_cached(
                    "SELECT hour, oi_usd, volume_usd, funding, markets FROM total
                     WHERE kind = ?1 AND key = ?2 AND hour >= ?3 AND hour < ?4 ORDER BY hour",
                )?
                .query_map((kind, key, ceil_hour(from), ceil_hour(until)), |row| {
                    Ok(Total {
                        time: row.get::<_, i64>(0)? * HOUR,
                        oi_usd: row.get(1)?,
                        volume_usd: row.get(2)?,
                        funding: row.get(3)?,
                        markets: row.get(4)?,
                    })
                })?
                .collect()
            })
            .await
    }

    /// Per market of `exchange`, by the catalog's id, how far the fetch of its
    /// past got.
    pub async fn backfills(
        &self,
        exchange: &str,
        field: Field,
    ) -> Result<HashMap<String, Backfill>, StoreError> {
        let recorded = self.recorded()?;
        let live = recorded.live.clone();
        let exchange = exchange.to_string();
        // What this server fetched itself, on one that only follows the rounds.
        let readers = self.store(self.runs(super::Job::Past))?.readers;
        readers
            .read(move |conn| {
                let mut query = conn.prepare_cached(
                    "SELECT market, oldest, reached, done FROM backfill WHERE field = ?1",
                )?;
                let mut rows = query.query([field as u8])?;
                let mut fetched = HashMap::new();
                while let Some(row) = rows.next()? {
                    let live = live.read();
                    let Some(market) = live.markets.get(row.get(0)?) else {
                        continue;
                    };
                    if market.identity.exchange == exchange {
                        fetched.insert(
                            market.identity.market_id.clone(),
                            Backfill {
                                oldest: row.get(1)?,
                                reached: row.get(2)?,
                                done: row.get(3)?,
                            },
                        );
                    }
                }
                Ok(fetched)
            })
            .await
    }

    /// Daily closes of `market_ids`, oldest first, each with its day's start
    /// in ms. A market never recorded is absent.
    pub async fn closes(
        &self,
        market_ids: Vec<String>,
        from: i64,
        until: i64,
    ) -> Result<HashMap<String, Closes>, StoreError> {
        let live = self.recorded()?.live.clone();
        self.store(self.runs(super::Job::Closes))?
            .read(move |conn| {
                let read = || {
                    let mut found = HashMap::new();
                    let mut query = conn.prepare_cached(
                        "SELECT day, close FROM daily_close
                         WHERE market = ?1 AND day >= ?2 AND day < ?3 ORDER BY day",
                    )?;
                    for market_id in market_ids {
                        let id = live.read().markets.find(&market_id).map(|market| market.id);
                        let Some(id) = id else { continue };
                        let asked = closes::asked(conn, id)?;
                        let asked = asked.map(|(first, until)| (first * DAY, until * DAY));
                        let points = query
                            .query_map((id, ceil_day(from), ceil_day(until)), |row| {
                                Ok(Point {
                                    time: row.get::<_, i64>(0)? * DAY,
                                    value: row.get(1)?,
                                })
                            })?
                            .collect::<rusqlite::Result<_>>()?;
                        found.insert(market_id, Closes { asked, points });
                    }
                    Ok(found)
                };
                or_empty(read())
            })
            .await
    }
}

fn ceil_hour(at: i64) -> i64 {
    hour_of(at + HOUR - 1)
}

fn ceil_day(at: i64) -> i64 {
    day_of(at + DAY - 1)
}

pub(super) fn value(values: &[f32], id: u32) -> Option<f64> {
    let value = *values.get(id as usize)?;
    (!value.is_nan()).then(|| value.into())
}

fn of_coin(markets: &Markets, coin: &str) -> Vec<Arc<Market>> {
    markets
        .iter()
        .filter(|market| market.coin == coin)
        .cloned()
        .collect()
}

/// Each contract counted once, by id; NaN where there is no value.
pub(super) fn instant(
    live: &RwLock<Live>,
    conn: &Connection,
    field: Field,
    at: i64,
) -> rusqlite::Result<Vec<f32>> {
    let mut both_until = Vec::new();
    for market in live.read().markets.iter() {
        if let Some(until) = market.both_until(field) {
            both_until.resize(both_until.len().max(market.id as usize + 1), i64::MIN);
            both_until[market.id as usize] = until;
        }
    }
    // By the time of the value itself, which may be some minutes before `at`.
    instant_of(live, conn, field, at, |id, time, value| {
        match both_until.get(id) {
            Some(until) if time < *until => value / 2.0,
            _ => value,
        }
    })
}

pub(super) fn stored_instant(
    live: &RwLock<Live>,
    conn: &Connection,
    field: Field,
    at: i64,
) -> rusqlite::Result<Vec<f32>> {
    instant_of(live, conn, field, at, |_, _, value| value)
}

/// `counted` gets a market's id, the time of its value and the value.
fn instant_of(
    live: &RwLock<Live>,
    conn: &Connection,
    field: Field,
    at: i64,
    counted: impl Fn(usize, i64, f32) -> f32,
) -> rusqlite::Result<Vec<f32>> {
    let mut values = vec![f32::NAN; live.read().markets.len()];
    let mut hourly = values.clone();
    if at % HOUR == 0 && read_hour(conn, field, hour_of(at), &mut hourly)? {
        // The running day may have got that minute later, from a fetch. What
        // the hour has of the minutes before stays the second choice.
        let last = (at.rem_euclid(DAY) / MINUTE) as usize;
        let window = last.saturating_sub(MAX_AGE_MINUTES as usize - 1)..=last;
        unpacked(live, day_of(at), field, window, &mut values, &counted);
        for (id, (value, hourly)) in values.iter_mut().zip(hourly).enumerate() {
            if value.is_nan() {
                *value = counted(id, at, hourly);
            }
        }
    } else {
        let last = at.div_euclid(MINUTE);
        let first = last - MAX_AGE_MINUTES + 1;
        let day = |minute: i64| minute.div_euclid(MINUTES as i64);
        for day in (day(first)..=day(last)).rev() {
            let start = day * MINUTES as i64;
            let minutes =
                (first - start).max(0) as usize..=(last - start).min(MINUTES as i64 - 1) as usize;
            if unpacked(live, day, field, minutes.clone(), &mut values, &counted) {
                continue;
            }
            // An hour nobody recorded has no blocks worth searching.
            if at % HOUR == 0 && day == day_of(at) {
                break;
            }
            let ids: Vec<u32> = live.read().markets.iter().map(|m| m.id).collect();
            for id in ids {
                let Some(found) = values.get_mut(id as usize).filter(|v| v.is_nan()) else {
                    continue;
                };
                if let Some(block) = stored_block(conn, id, field, day)? {
                    if let Some(minute) = minutes.clone().rev().find(|m| !block[*m].is_nan()) {
                        let time = (start + minute as i64) * MINUTE;
                        *found = counted(id as usize, time, block[minute]);
                    }
                }
            }
        }
    }
    Ok(values)
}

/// Takes a day that is still in memory; `false` if it is not.
fn unpacked(
    live: &RwLock<Live>,
    day: i64,
    field: Field,
    minutes: std::ops::RangeInclusive<usize>,
    values: &mut [f32],
    counted: impl Fn(usize, i64, f32) -> f32,
) -> bool {
    let live = live.read();
    let start = day * DAY;
    let Some(day) = live.days.get(&day) else {
        return false;
    };
    for minute in minutes.rev() {
        let time = start + minute as i64 * MINUTE;
        for (id, (found, stored)) in values.iter_mut().zip(day.slot(minute)).enumerate() {
            if found.is_nan() {
                *found = counted(id, time, stored[field as usize]);
            }
        }
    }
    true
}

pub(super) fn read_hour(
    conn: &Connection,
    field: Field,
    hour: i64,
    values: &mut [f32],
) -> rusqlite::Result<bool> {
    let mut query =
        conn.prepare_cached("SELECT data FROM hourly WHERE hour = ?1 AND field = ?2")?;
    let mut rows = query.query((hour, field as u8))?;
    let Some(row) = rows.next()? else {
        return Ok(false);
    };
    let data = row.get_ref(0)?.as_blob()?.chunks_exact(4);
    for (value, bytes) in values.iter_mut().zip(data) {
        *value = f32::from_le_bytes(bytes.try_into().expect("four bytes"));
    }
    Ok(true)
}

/// The hourly values of every market as stored: those of id 0 first, oldest
/// first, then those of id 1. NaN where there is none.
pub(super) fn read_hours(
    conn: &Connection,
    field: Field,
    hours: std::ops::RangeInclusive<i64>,
    ids: usize,
) -> rusqlite::Result<Vec<f32>> {
    let length = hours.clone().count();
    let mut values = vec![f32::NAN; length * ids];
    let mut of_hour = vec![f32::NAN; ids];
    for (place, hour) in hours.enumerate() {
        of_hour.fill(f32::NAN);
        if read_hour(conn, field, hour, &mut of_hour)? {
            let places = values.iter_mut().skip(place).step_by(length);
            for (value, found) in places.zip(&of_hour) {
                *value = *found;
            }
        }
    }
    Ok(values)
}

/// One market's stored values, the last of each bucket.
pub(super) fn thinned(
    live: &RwLock<Live>,
    conn: &Connection,
    market: &Market,
    field: Field,
    span: Span,
) -> rusqlite::Result<BTreeMap<i64, f64>> {
    let mut points = BTreeMap::new();
    if span.until <= span.from {
        return Ok(points);
    }
    let step = span.step.max(MINUTE);
    // A round's value was seen within its minute. All that is older than the
    // first round was fetched, and each such value is of the moment itself.
    // Minutes are answered as they are stored.
    let ends_bucket = |time: i64| step > MINUTE && time < market.first_seen;
    let last = span.until - i64::from(!ends_bucket(span.until));
    let days = day_of(span.from)..=day_of(last);
    let mut take = |day: i64, values: &block::Values| {
        for (time, value) in (day * DAY..).step_by(MINUTE as usize).zip(values) {
            let moment = time - i64::from(ends_bucket(time));
            if !value.is_nan() && (span.from..span.until).contains(&moment) {
                let value = market.one_side(field, *value, time);
                points.insert(moment.div_euclid(step) * step, value.into());
            }
        }
    };
    // Memory first: a day that is packed in between is then found below.
    let unpacked: Vec<_> = live
        .read()
        .days
        .range(days.clone())
        .map(|(day, values)| (*day, values.series(market.id, field)))
        .collect();
    let mut query = conn.prepare_cached(
        "SELECT day, data FROM block
         WHERE market = ?1 AND field = ?2 AND day BETWEEN ?3 AND ?4 ORDER BY day",
    )?;
    let mut rows = query.query((market.id, field as u8, days.start(), days.end()))?;
    while let Some(row) = rows.next()? {
        let day = row.get(0)?;
        if unpacked.iter().all(|(other, _)| *other != day) {
            take(day, &*unpack(row.get_ref(1)?.as_blob()?)?);
        }
    }
    for (day, values) in unpacked {
        take(day, &values);
    }
    Ok(points)
}

pub(super) fn histories(
    live: &RwLock<Live>,
    conn: &Connection,
    markets: Vec<Arc<Market>>,
    field: Field,
    unit: In,
    span: Span,
) -> rusqlite::Result<Vec<History>> {
    let stored = |market: &Market| match field {
        Field::OpenInterest => market.oi_unit,
        Field::Volume => market.volume_unit,
        _ => None,
    };
    let wanted = match unit {
        In::Stored => None,
        In::Coins => Some(Unit::Coins),
        In::Dollars => Some(Unit::Dollars),
    };
    // All of `markets` are one coin's.
    let needs_price = wanted.is_some()
        && markets
            .iter()
            .any(|market| stored(market).is_some_and(|unit| Some(unit) != wanted));
    let prices = match markets.first() {
        Some(market) if needs_price => coin_prices(live, conn, &market.coin, span)?,
        _ => BTreeMap::new(),
    };
    markets
        .into_iter()
        .map(|market| {
            let points = thinned(live, conn, &market, field, span)?
                .into_iter()
                .filter_map(|(time, value)| {
                    let value = match (stored(&market), wanted) {
                        (Some(Unit::Coins), Some(Unit::Coins)) => value * market.coin_units,
                        (Some(Unit::Coins), Some(Unit::Dollars)) => {
                            value * market.coin_units * prices.get(&time)?
                        }
                        (Some(Unit::Dollars), Some(Unit::Coins)) => value / prices.get(&time)?,
                        _ => value,
                    };
                    Some(Point { time, value })
                })
                .collect();
            Ok(History { market, points })
        })
        .collect()
}

pub(super) fn oi_profile(
    live: &RwLock<Live>,
    conn: &Connection,
    market: &Market,
    span: Span,
    rows: usize,
) -> rusqlite::Result<OiProfile> {
    let mut oi = thinned(live, conn, market, Field::OpenInterest, span)?;
    let marks = thinned(live, conn, market, Field::Mark, span)?;
    let units = market.coin_units;
    let change = match market.oi_unit {
        Some(Unit::Dollars) if market.identity.is_inverse() => Change::Dollars(units),
        Some(Unit::Dollars) => {
            // The exchange multiplied coins by its own price. At the median of
            // the coin's markets their difference would look like trading.
            oi.retain(|time, dollars| {
                let mark = marks.get(time).filter(|mark| **mark > 0.0);
                mark.map(|mark| *dollars /= mark).is_some()
            });
            Change::Coins(units)
        }
        _ => Change::Coins(units),
    };
    Ok(profile(&oi, &marks, change, rows))
}

/// A coin's price in dollars at the end of each bucket: the median of its
/// markets quoted in dollars.
fn coin_prices(
    live: &RwLock<Live>,
    conn: &Connection,
    coin: &str,
    span: Span,
) -> rusqlite::Result<BTreeMap<i64, f64>> {
    let mut markets = of_coin(&live.read().markets, coin);
    markets.retain(|market| is_dollar(&market.identity.quote));
    if markets.iter().any(|m| is_main_dollar(&m.identity.quote)) {
        markets.retain(|market| is_main_dollar(&market.identity.quote));
    }
    let mut prices: BTreeMap<i64, Vec<f64>> = BTreeMap::new();
    for market in markets {
        for (time, mark) in thinned(live, conn, &market, Field::Mark, span)? {
            prices
                .entry(time)
                .or_default()
                .push(mark / market.coin_units);
        }
    }
    Ok(prices
        .into_iter()
        .filter_map(|(time, prices)| Some((time, median(prices)?)))
        .filter(|(_, price)| *price > 0.0)
        .collect())
}

pub(super) fn median(mut values: Vec<f64>) -> Option<f64> {
    values.sort_unstable_by(f64::total_cmp);
    let middle = values.len() / 2;
    match values.len() {
        0 => None,
        n if n % 2 == 1 => Some(values[middle]),
        _ => Some((values[middle - 1] + values[middle]) / 2.0),
    }
}
