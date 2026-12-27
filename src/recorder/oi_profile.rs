//! `GET /v1/recorder/oi-profile`: how much of a market's open interest was
//! added and removed at each price, over a stretch of time.
//!
//! The stored minutes become steps of five minutes, because a minute's wobble
//! would count as adding and removing. The change over a step belongs to its
//! mean mark price. What a chart asks for is worked out at most once a minute.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

use axum::{
    extract::{rejection::QueryRejection, Query, State},
    response::Response,
};
use serde::Deserialize;
use serde_json::json;
use tokio::time::Instant;

use super::{
    block::six_digits,
    routes::{cached, RouteError, Routes, SOURCE},
    Recorder, StoreError, DAY, MINUTE,
};
use crate::proxy_cache::{self, now_ms, Downloads, Policy, RefreshError, Snapshot};

const STEP: i64 = 5 * MINUTE;
/// What happened over a longer time without a value belongs to no price.
const MAX_GAP: i64 = 10 * MINUTE;
const MAX_SPAN: i64 = 366 * DAY;
const DEFAULT_ROWS: usize = 60;
const MAX_CACHE_ENTRIES: usize = 200;
const POLICY: Policy = Policy {
    source: "the recorder's open interest by price",
    ttl: Duration::from_secs(60),
    failure_backoff: Duration::from_secs(5),
    max_stale: Duration::from_secs(600),
};
const COLUMNS: [&str; 4] = ["low", "high", "added", "removed"];

/// What was added and removed between two prices, in coins.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ProfileRow {
    /// Prices as the market is quoted.
    pub low: f64,
    pub high: f64,
    pub added: f64,
    pub removed: f64,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct OiProfile {
    /// The first open interest with a price beside it, ms.
    pub covered_from: Option<i64>,
    /// Steps over a gap or without a price. They are in no row.
    pub skipped: usize,
    /// Added less removed; `None` without a step.
    pub net: Option<f64>,
    /// Neighbouring ranges of one height, from the lowest price to the
    /// highest. Empty without a step.
    pub rows: Vec<ProfileRow>,
}

/// How the change over a step becomes coins.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Change {
    /// It is in the base already; a unit of it holds so many coins.
    Coins(f64),
    /// Of dollars, at the step's price: contracts worth a number of dollars.
    /// Their number of coins moves with the price while nobody trades.
    Dollars(f64),
}

/// `oi` and `marks` by the minute, ms.
pub(super) fn profile(
    oi: &BTreeMap<i64, f64>,
    marks: &BTreeMap<i64, f64>,
    change: Change,
    rows: usize,
) -> OiProfile {
    // An exchange's own past may have open interest long before its prices.
    let Some((priced_from, _)) = marks.first_key_value() else {
        return OiProfile::default();
    };
    let mut values = oi.range(priced_from..).map(|(time, value)| (*time, *value));
    let Some(first) = values.next() else {
        return OiProfile::default();
    };

    let mut steps = Vec::new();
    let mut skipped = 0;
    let mut close = |start: (i64, f64), end: (i64, f64)| {
        if start.0 == end.0 {
            return;
        }
        let (sum, count) = marks
            .range(start.0..=end.0)
            .fold((0.0, 0.0), |(sum, count), (_, mark)| {
                (sum + mark, count + 1.0)
            });
        if count == 0.0 {
            skipped += 1;
            return;
        }
        let price = sum / count;
        let coins = match change {
            Change::Coins(units) => (end.1 - start.1) * units,
            Change::Dollars(units) => (end.1 - start.1) * units / price,
        };
        steps.push((price, coins));
    };
    let mut gaps = 0;
    let (mut start, mut last) = (first, first);
    for value in values {
        if value.0 - last.0 > MAX_GAP {
            close(start, last);
            gaps += 1;
            start = value;
        } else if value.0.div_euclid(STEP) != last.0.div_euclid(STEP) {
            close(start, last);
            start = last;
        }
        last = value;
    }
    close(start, last);

    OiProfile {
        covered_from: Some(first.0),
        skipped: skipped + gaps,
        net: (!steps.is_empty()).then(|| steps.iter().map(|(_, coins)| coins).sum()),
        rows: by_price(&steps, rows),
    }
}

fn by_price(steps: &[(f64, f64)], count: usize) -> Vec<ProfileRow> {
    let prices = || steps.iter().map(|(price, _)| *price);
    let Some((mut low, mut high)) = prices()
        .min_by(f64::total_cmp)
        .zip(prices().max_by(f64::total_cmp))
    else {
        return Vec::new();
    };
    let mut count = count;
    if low == high {
        // One price has no height: a row of 0.1% around it.
        (low, high, count) = (low * 0.9995, high * 1.0005, 1);
    }
    let height = (high - low) / count as f64;
    let edge = |row: usize| {
        if row == count {
            high
        } else {
            low + height * row as f64
        }
    };
    let mut rows: Vec<_> = (0..count)
        .map(|row| ProfileRow {
            low: edge(row),
            high: edge(row + 1),
            added: 0.0,
            removed: 0.0,
        })
        .collect();
    for (price, coins) in steps {
        let row = (((price - low) / height) as usize).min(count - 1);
        if *coins > 0.0 {
            rows[row].added += coins;
        } else {
            rows[row].removed -= coins;
        }
    }
    rows
}

impl RefreshError for StoreError {
    fn retry_after(&self) -> Option<Duration> {
        None
    }

    fn is_definitive(&self) -> bool {
        false
    }

    fn internal(message: String) -> Self {
        Self::Io(message)
    }
}

type Slot = proxy_cache::Slot<Answer, StoreError>;

/// The stretch it is of ends with the time it was worked out, where none was
/// asked for.
struct Answer {
    from: i64,
    until: i64,
    profile: OiProfile,
}

/// Market, from, until as asked, rows.
type Key = (String, i64, Option<i64>, usize);

struct Entry {
    slot: Arc<Slot>,
    last_used: Instant,
}

pub(super) struct Profiles {
    entries: parking_lot::Mutex<HashMap<Key, Entry>>,
    /// A year unpacks 732 blocks: one of the three readers stays free.
    reads: Downloads,
}

impl Default for Profiles {
    fn default() -> Self {
        Self {
            entries: Default::default(),
            reads: Downloads::new(2, Duration::from_secs(20)),
        }
    }
}

impl Profiles {
    fn slot(&self, key: &Key) -> Arc<Slot> {
        let mut entries = self.entries.lock();
        let now = Instant::now();
        if let Some(entry) = entries.get_mut(key) {
            entry.last_used = now;
            return entry.slot.clone();
        }
        if entries.len() >= MAX_CACHE_ENTRIES {
            // A slot some request still holds stays, so its waiters keep
            // sharing one read.
            let idle = entries
                .iter()
                .filter(|(_, entry)| Arc::strong_count(&entry.slot) == 1)
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(key, _)| key.clone());
            if let Some(idle) = idle {
                entries.remove(&idle);
            }
        }
        let slot = Arc::<Slot>::default();
        entries.insert(
            key.clone(),
            Entry {
                slot: slot.clone(),
                last_used: now,
            },
        );
        slot
    }

    async fn read(&self, recorder: &Recorder, key: Key) -> Result<Snapshot<Answer>, StoreError> {
        let slot = self.slot(&key);
        proxy_cache::read_refreshed(&slot, &self.reads, POLICY, &key.0, || {
            let (recorder, (market_id, from, until, rows)) = (recorder.clone(), key.clone());
            async move {
                let now = now_ms() as i64;
                // Up to now is as far back as it can be, not refused: a chart
                // of weeks starts a year before its newest bar opened.
                let from = match until {
                    Some(_) => from,
                    None => from.max(now - MAX_SPAN),
                };
                let until = until.map_or(now, |until| until.min(now));
                let profile = recorder.oi_profile(&market_id, from, until, rows).await?;
                Ok(Answer {
                    from,
                    until,
                    profile: profile.unwrap_or_default(),
                })
            }
        })
        .await
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ProfileQuery {
    market_id: String,
    /// ms, inclusive.
    from: i64,
    /// ms, exclusive. Absent: now.
    to: Option<i64>,
    rows: Option<usize>,
}

pub(super) async fn get_profile(
    State(routes): State<Arc<Routes>>,
    query: Result<Query<ProfileQuery>, QueryRejection>,
) -> Result<Response, RouteError> {
    let figures = routes.recorder.figures().await?;
    let Query(query) = query.map_err(|error| RouteError::Validation(error.body_text()))?;
    let rows = query.rows.unwrap_or(DEFAULT_ROWS);
    if !(20..=120).contains(&rows) {
        return Err(RouteError::Validation("`rows` must be 20 to 120".into()));
    }
    let now = now_ms() as i64;
    let until = query.to.unwrap_or(now);
    if query.from < 0 || query.from >= until.min(now) {
        return Err(RouteError::Validation(
            "`from` must be a time in ms before `to` and before now".into(),
        ));
    }
    if query.to.is_some() && until - query.from > MAX_SPAN {
        return Err(RouteError::Validation(
            "`from` and `to` must be at most 366 days apart".into(),
        ));
    }
    let Some(market) = routes.recorder.market(&query.market_id) else {
        return Err(RouteError::NotRecorded(query.market_id));
    };

    let key = (query.market_id, query.from, query.to, rows);
    let answer = routes.profiles.read(&routes.recorder, key).await?;
    let profile = &answer.data.profile;
    let stale = answer.stale || routes.recorder.is_behind(now);
    let rows: Vec<_> = profile
        .rows
        .iter()
        .map(|row| {
            let (added, removed) = (six_digits(row.added), six_digits(row.removed));
            // Prices whole: a row may be lower than their sixth digit.
            [row.low, row.high, added, removed]
        })
        .collect();
    Ok(cached(
        json!({
            "source": SOURCE,
            "recordedAt": figures.recorded_at,
            "stale": stale,
            "marketId": market.identity.market_id,
            "coin": market.coin,
            "from": answer.data.from,
            "to": answer.data.until,
            "coveredFrom": profile.covered_from,
            "skippedSteps": profile.skipped,
            "net": profile.net.map(six_digits),
            "columns": COLUMNS,
            "rows": rows,
        }),
        stale,
    ))
}
