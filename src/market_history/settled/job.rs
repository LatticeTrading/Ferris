//! Fills the table. One task for each exchange that publishes what was
//! settled: first 90 days of every perpetual, the most traded first and the
//! last weeks of all of them before anything older, then each settlement as it
//! comes. How far each market got is in the database, so a restart goes on from
//! there.
//!
//! One more task looks, a few minutes after every full hour, at what the
//! recorder saw just before it, for the exchanges in [`SAMPLED`].

use std::{
    collections::{BTreeMap, HashMap},
    time::Duration,
};

use serde_json::Value;
use tokio::task::JoinHandle;

use super::{
    drop_guesses, interval_at, interval_of, stretches, write_own, write_samples, write_stretches,
    Fill, Rate, Sample, Stretch, KEPT, SCHEMA,
};
use crate::{
    exchanges::traits::MarketDataExchange,
    market_history::{
        funding::{self, BITFINEX_EVERY, NEAR, YEAR},
        join::{floor, Window},
        tidy,
        upstream::{Pace, Upstream},
        HistoryError, MarketHistory,
    },
    models::{FetchMarketStatsParams, MarketStatsFieldName, MarketStatsValue, UnifiedMarketType},
    proxy_cache::now_ms,
    recorder::{
        read::Span, six_digits, store::Keep, Field, Job, Recorder, Store, StoreError, DAY, HOUR,
        MINUTE,
    },
};

/// The exchanges that publish what was settled.
pub(super) const OWN: [&str; 9] = [
    "hyperliquid",
    "binance",
    "bybit",
    "aster",
    "kucoin",
    "extended",
    "lighterxyz",
    "apex",
    "phoenix",
];
/// They settle every hour, and asking every market as often would cost too
/// much. Once a day; the hours since come from the recorder.
const DAILY: [&str; 2] = ["hyperliquid", "lighterxyz"];
/// Bitfinex has a past too, but only as a snapshot a minute, a megabyte for
/// three days of one market.
pub(super) const SAMPLED: [&str; 6] = [
    "hyperliquid",
    "lighterxyz",
    "bitfinex",
    "nado",
    "variational",
    "txflow",
];

/// Of these, the markets settle at paces of their own, which change and which
/// only the running statistics say.
const LEARNED: [&str; 2] = ["variational", "txflow"];

/// Beyond what is shown: the settlement before the first gives its interval.
const FIRST_FILL: i64 = KEPT + DAY;
/// A window of settlements without one, and a market has nothing older.
const NOTHING_OLDER: i64 = 4 * DAY;
/// Exchanges publish a settlement within so long.
const PUBLISHED_AFTER: i64 = 2 * MINUTE;
/// What was asked for before is asked for again this far back, in case one
/// came later than that.
const OVERLAP: i64 = 90 * MINUTE;
const LIST_EVERY: i64 = 10 * MINUTE;
const RETRY: i64 = HOUR;
/// So many failures of a market in a row, and its past waits for a day.
const MAX_FAILURES: u32 = 5;
/// So many of an exchange in a row, and all of it waits.
const FAILURES: u32 = 5;
/// From so many markets on, one request for all is cheaper than one for each.
const MANY: usize = 20;
/// After the hour: a recorder that is followed is a minute behind.
const SAMPLED_AFTER: i64 = 3 * MINUTE;
/// Intervals are learned so long before the hour: after it they may be new ones.
const LEARNED_BEFORE: i64 = 5 * MINUTE;
/// Until an exchange that did not say them is asked again after the hour.
const LEARN_AGAIN: i64 = 5 * MINUTE;
const STATISTICS_TIMEOUT: Duration = Duration::from_secs(50);

/// The running job. [`Settlements::stop`] it before the recorder.
pub struct Settlements {
    tasks: Vec<JoinHandle<()>>,
}

impl Settlements {
    /// Starts nothing unless this process has to do [`Job::Funding`].
    pub async fn start(history: &MarketHistory) -> Self {
        let mut tasks = Vec::new();
        let recorder = &history.inner.recorder;
        if recorder.runs(Job::Funding) {
            match open(recorder).await {
                Ok(store) => {
                    let is_wanted = |exchange: &&&str| {
                        !(history.inner.is_off)(exchange)
                            && history.inner.registry.get(exchange).is_some()
                    };
                    for exchange in OWN.iter().filter(is_wanted) {
                        let keeper = Keeper::new(history, store.clone(), exchange);
                        tasks.push(tokio::spawn(keeper.run()));
                    }
                    let sampler = Sampler {
                        history: history.clone(),
                        store,
                        exchanges: SAMPLED.iter().filter(is_wanted).copied().collect(),
                        learned_at: HashMap::new(),
                    };
                    tasks.push(tokio::spawn(sampler.run()));
                }
                Err(error) => tracing::error!(%error, "settled funding is not stored"),
            }
        }
        Self { tasks }
    }

    pub async fn stop(self) {
        for task in &self.tasks {
            task.abort();
        }
        for task in self.tasks {
            let _ = task.await;
        }
    }
}

pub(super) async fn open(recorder: &Recorder) -> Result<Store, StoreError> {
    let store = recorder.store(true)?;
    store.create(SCHEMA).await?;
    // A restore asks the exchanges for their own again. What was sampled comes
    // back as it was, with the intervals of that time.
    let daily = Keep::Daily {
        column: "time",
        unit: 1,
    };
    store.keep("funding_settled", daily).await?;
    store.keep("funding_sampled", Keep::Whole).await?;
    store.keep("funding_interval", Keep::Whole).await?;
    let learned = LEARNED.iter().flat_map(|it| recorder.markets_since(it, 0));
    let learned: Vec<u32> = learned.map(|market| market.id).collect();
    let dropped = store.write(move |db| drop_guesses(db, &learned)).await?;
    if dropped > 0 {
        tracing::info!(dropped, "dropped settlements whose interval nobody knew");
    }
    Ok(store)
}

fn now() -> i64 {
    now_ms() as i64
}

async fn sleep_ms(ms: i64) {
    tokio::time::sleep(Duration::from_millis(ms.max(0) as u64)).await;
}

/// A perpetual and how far it got.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Entry {
    pub id: u32,
    pub market_id: String,
    pub native_id: String,
    /// Whether the answer for all markets has it: not Binance's COIN-M.
    pub is_linear: bool,
    pub fill: Option<Fill>,
    /// The exchange's own last settlement, and the time since the one before.
    pub last: Option<(i64, Option<i64>)>,
    pub failures: u32,
    /// Not to be asked for before that, ms.
    pub wait_until: i64,
    /// Nor its past before that. What is new does not wait for it.
    pub past_waits_until: i64,
}

impl Entry {
    /// When there should be something new, ms. `None` before the first fill.
    pub fn due(&self, is_daily: bool) -> Option<i64> {
        let until = self.fill?.until;
        let due = match self.last {
            _ if is_daily => until + DAY,
            Some((last, interval)) => {
                let interval = interval.unwrap_or(HOUR);
                let next = last + interval + PUBLISHED_AFTER;
                // It did not come when it should have: a halt, or it settles
                // less often now.
                if next > until {
                    next
                } else {
                    until + (interval / 2).max(30 * MINUTE)
                }
            }
            None => until + 8 * HOUR,
        };
        Some(due.max(self.wait_until))
    }

    /// When its past may be asked for. `None` once all of it is there.
    fn past_due(&self) -> Option<i64> {
        let is_done = self.fill.is_some_and(|fill| fill.done);
        (!is_done).then(|| self.wait_until.max(self.past_waits_until))
    }

    /// Notes that a request for it failed.
    pub fn failed(&mut self, now: i64) {
        self.failures += 1;
        self.wait_until = now + RETRY;
        if self.failures >= MAX_FAILURES {
            self.past_waits_until = now + DAY;
            // From here on its new settlements are asked for all the same.
            self.fill.get_or_insert(Fill {
                reached: now,
                until: now,
                done: false,
            });
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Step {
    /// Everything since then, for all markets at once.
    All(i64),
    /// What came since the last time, for one market.
    Newer(usize),
    /// One more stretch of the past.
    Older(usize),
}

/// What to do now, or when to look again. `entries` have the most traded
/// first; `page` is how long a stretch of the past is.
pub(super) fn next(
    entries: &[Entry],
    is_daily: bool,
    has_all: bool,
    page: i64,
    now: i64,
) -> Result<Step, i64> {
    let due = |entry: &Entry| entry.due(is_daily).filter(|due| *due <= now);
    if has_all {
        let waiting = entries.iter().filter(|e| e.is_linear && due(e).is_some());
        let since = waiting.clone().filter_map(|entry| Some(entry.fill?.until));
        let since = since.min().unwrap_or(0);
        if waiting.count() >= MANY && now - since < DAY {
            return Ok(Step::All(since));
        }
    }
    let newer = entries
        .iter()
        .enumerate()
        .filter_map(|(place, entry)| Some((due(entry)?, place)))
        .min();
    if let Some((_, place)) = newer {
        return Ok(Step::Newer(place));
    }
    // Everybody's first stretch, then everybody's second.
    let older = entries
        .iter()
        .enumerate()
        .filter(|(_, entry)| entry.past_due().is_some_and(|due| due <= now))
        .map(|(place, entry)| match entry.fill {
            None => (0, place),
            Some(fill) => ((fill.until - fill.reached) / page + 1, place),
        })
        .min();
    if let Some((_, place)) = older {
        return Ok(Step::Older(place));
    }
    let later = entries
        .iter()
        .flat_map(|entry| [entry.due(is_daily), entry.past_due()])
        .flatten();
    Err(later.min().unwrap_or(i64::MAX))
}

struct Keeper {
    history: MarketHistory,
    store: Store,
    exchange: &'static str,
    entries: Vec<Entry>,
    listed_at: i64,
    /// Failures in a row, of any market.
    failures: u32,
}

impl Keeper {
    fn new(history: &MarketHistory, store: Store, exchange: &'static str) -> Self {
        Self {
            history: history.clone(),
            store,
            exchange,
            entries: Vec::new(),
            listed_at: 0,
            failures: 0,
        }
    }

    fn is_daily(&self) -> bool {
        DAILY.contains(&self.exchange)
    }

    async fn run(mut self) {
        let mut was_whole = false;
        loop {
            if now() - self.listed_at >= LIST_EVERY {
                if let Err(error) = self.list().await {
                    tracing::error!(exchange = self.exchange, %error, "no list of settled funding");
                    sleep_ms(MINUTE).await;
                    continue;
                }
            }
            let has_all = matches!(self.exchange, "binance" | "aster");
            let page = 20 * DAY;
            let is_whole = !self.entries.is_empty()
                && self
                    .entries
                    .iter()
                    .all(|entry| entry.fill.is_some_and(|fill| fill.done));
            if is_whole && !was_whole {
                tracing::info!(
                    exchange = self.exchange,
                    markets = self.entries.len(),
                    "settled funding goes back 90 days"
                );
            }
            was_whole = is_whole;
            let step = match next(&self.entries, self.is_daily(), has_all, page, now()) {
                Ok(step) => step,
                Err(at) => {
                    let look = self.listed_at + LIST_EVERY;
                    sleep_ms((at.min(look) - now()).clamp(1_000, LIST_EVERY)).await;
                    continue;
                }
            };
            let place = match step {
                Step::All(_) => None,
                Step::Newer(place) | Step::Older(place) => Some(place),
            };
            let done = match step {
                Step::All(since) => self.all(since).await,
                Step::Newer(place) | Step::Older(place) => {
                    self.one(place, matches!(step, Step::Older(_))).await
                }
            };
            match done {
                Ok(()) => {
                    self.failures = 0;
                    if let Some(entry) = place.and_then(|place| self.entries.get_mut(place)) {
                        entry.failures = 0;
                    }
                }
                Err(error) => self.failed(place, error).await,
            }
        }
    }

    async fn failed(&mut self, place: Option<usize>, error: HistoryError) {
        if let HistoryError::RateLimited { retry_after, .. } = error {
            // Nobody's fault but the pace's: the same again, later.
            let wait = retry_after.unwrap_or(Duration::from_secs(60));
            tracing::warn!(
                exchange = self.exchange,
                ?wait,
                "settled funding has to wait"
            );
            tokio::time::sleep(wait).await;
            return;
        }
        self.failures += 1;
        let entry = place.and_then(|place| self.entries.get_mut(place));
        tracing::warn!(
            exchange = self.exchange,
            market = entry.as_ref().map(|entry| entry.native_id.as_str()),
            %error,
            "no settled funding"
        );
        if let Some(entry) = entry {
            entry.failed(now());
        }
        if self.failures >= FAILURES || place.is_none() {
            sleep_ms(10 * MINUTE).await;
        }
    }

    /// Takes the exchange's perpetuals from the recorder, which has them every
    /// minute, and what the database knows of those that are new here.
    async fn list(&mut self) -> Result<(), StoreError> {
        let recorder = &self.history.inner.recorder;
        let volumes: HashMap<u32, f64> = recorder
            .figures()
            .await?
            .markets
            .iter()
            .map(|row| (row.market.id, row.volume_24h_usd.unwrap_or(0.0)))
            .collect();
        let mut known: HashMap<u32, Entry> = self
            .entries
            .drain(..)
            .map(|entry| (entry.id, entry))
            .collect();
        let mut fresh = Vec::new();
        for market in recorder.markets_since(self.exchange, now() - DAY) {
            let ids = &market.identity;
            if ids.market_type != UnifiedMarketType::Perp {
                continue;
            }
            let entry = known.remove(&market.id).unwrap_or_else(|| {
                fresh.push(market.id);
                Entry {
                    id: market.id,
                    market_id: ids.market_id.clone(),
                    native_id: ids.native_id.clone(),
                    is_linear: ids.settle.as_ref() == Some(&ids.quote),
                    fill: None,
                    last: None,
                    failures: 0,
                    wait_until: 0,
                    past_waits_until: 0,
                }
            });
            self.entries.push(entry);
        }
        let volume = |entry: &Entry| volumes.get(&entry.id).copied().unwrap_or(0.0);
        self.entries.sort_by(|a, b| volume(b).total_cmp(&volume(a)));
        for (id, fill, last) in self.stored(fresh).await? {
            if let Some(entry) = self.entries.iter_mut().find(|entry| entry.id == id) {
                (entry.fill, entry.last) = (Some(fill), last);
            }
        }
        // An empty list is one the recorder has not made yet.
        self.listed_at = match self.entries.is_empty() {
            true => now() - LIST_EVERY + MINUTE,
            false => now(),
        };
        Ok(())
    }

    #[allow(clippy::type_complexity)]
    async fn stored(
        &self,
        ids: Vec<u32>,
    ) -> Result<Vec<(u32, Fill, Option<(i64, Option<i64>)>)>, StoreError> {
        self.store
            .read(move |db| {
                let mut fill = db.prepare_cached(
                    "SELECT reached, until, done FROM funding_fill WHERE market = ?1",
                )?;
                let mut last = db.prepare_cached(
                    "SELECT time FROM funding_settled WHERE market = ?1 AND sampled = 0
                     ORDER BY time DESC LIMIT 2",
                )?;
                let mut found = Vec::new();
                for id in ids {
                    let mut rows = fill.query([id])?;
                    let Some(row) = rows.next()? else {
                        continue;
                    };
                    let fill = Fill {
                        reached: row.get(0)?,
                        until: row.get(1)?,
                        done: row.get(2)?,
                    };
                    let times: Vec<i64> = last
                        .query_map([id], |row| row.get(0))?
                        .collect::<rusqlite::Result<_>>()?;
                    let last = times.first().map(|last| {
                        let before = times.get(1);
                        (*last, before.and_then(|before| interval_of(*before, *last)))
                    });
                    found.push((id, fill, last));
                }
                Ok(found)
            })
            .await
    }

    async fn one(&mut self, place: usize, is_older: bool) -> Result<(), HistoryError> {
        let entry = &self.entries[place];
        let market = self.history.market(self.exchange, &entry.market_id).await?;
        let feed = funding::feed(&market).ok_or_else(|| {
            HistoryError::Internal(format!("{} has no settled funding", self.exchange))
        })?;
        let now = now();
        // Less than an answer holds: a full one would mean asking again.
        let stretch = feed.page / 20 * 19;
        let (from, until) = match entry.fill {
            Some(fill) if is_older => {
                let oldest = fill.until.min(now) - FIRST_FILL;
                ((fill.reached - stretch).max(oldest), fill.reached)
            }
            Some(fill) => {
                let from = fill.until - OVERLAP;
                (from, (from + stretch).min(now + 1))
            }
            None => (now + 1 - stretch.min(FIRST_FILL), now + 1),
        };
        let pace = match is_older {
            true => Pace::Once,
            false => Pace::Background,
        };
        let upstream = self.history.inner.upstream.at(pace);
        let window = Window {
            from,
            until,
            step: feed.step,
            now,
        };
        let mut rows = (feed.fetch)(&upstream, &market, window).await?;
        rows.retain(|row| (from..until).contains(&row.time));
        rows.sort_by_key(|row| row.time);
        rows.dedup_by_key(|row| row.time);
        let rates: Vec<Rate> = rows
            .iter()
            .filter_map(|row| Some((row.time, (feed.read)(&row.values)[0]?)))
            .collect();
        let fill = match entry.fill {
            Some(fill) if !is_older => Fill { until, ..fill },
            fill => {
                let end = fill.map_or(until, |fill| fill.until);
                let is_silent = rates.is_empty() && until - from >= NOTHING_OLDER;
                let is_listed_later = market.listed_at.is_some_and(|listed| listed >= from);
                Fill {
                    reached: from,
                    until: end,
                    done: from <= end - FIRST_FILL || is_silent || is_listed_later,
                }
            }
        };
        self.keep(place, from, rates, fill).await
    }

    /// Stores what was read and remembers it.
    async fn keep(
        &mut self,
        place: usize,
        from: i64,
        rates: Vec<Rate>,
        fill: Fill,
    ) -> Result<(), HistoryError> {
        let entry = &mut self.entries[place];
        let last = newest(entry.last, &rates);
        let id = entry.id;
        self.store
            .write(move |db| write_own(db, id, from, &rates, fill))
            .await?;
        (entry.fill, entry.last) = (Some(fill), last);
        Ok(())
    }

    /// One answer for all linear markets that were read before.
    async fn all(&mut self, since: i64) -> Result<(), HistoryError> {
        let from = since - OVERLAP;
        let upstream = self.history.inner.upstream.at(Pace::Background);
        let until = now() + 1;
        let settled = settled_since(&upstream, self.exchange, from, until - 1).await?;
        let mut by_market: HashMap<String, Vec<Rate>> = HashMap::new();
        for (native_id, rate) in settled {
            by_market.entry(native_id).or_default().push(rate);
        }
        let mut kept = Vec::new();
        for entry in &mut self.entries {
            let Some(fill) = entry.fill.filter(|_| entry.is_linear) else {
                continue;
            };
            if fill.until < since {
                continue;
            }
            let mut rates = by_market.remove(&entry.native_id).unwrap_or_default();
            rates.sort_by_key(|(time, _)| *time);
            rates.dedup_by_key(|(time, _)| *time);
            let fill = Fill { until, ..fill };
            entry.last = newest(entry.last, &rates);
            entry.fill = Some(fill);
            kept.push((entry.id, rates, fill));
        }
        self.store
            .write(move |db| {
                kept.iter()
                    .try_for_each(|(id, rates, fill)| write_own(db, *id, from, rates, *fill))
            })
            .await?;
        Ok(())
    }
}

/// The newest settlement and its interval, with these, oldest first.
fn newest(last: Option<(i64, Option<i64>)>, rates: &[Rate]) -> Option<(i64, Option<i64>)> {
    let (time, _) = *rates.last()?;
    if last.is_some_and(|(last, _)| last >= time) {
        return last;
    }
    let before = match rates {
        [.., (before, _), _] => Some(*before),
        _ => last.map(|(last, _)| last),
    };
    Some((time, before.and_then(|before| interval_of(before, time))))
}

/// Every market's settlements in a span, on Binance USD-M and Aster.
async fn settled_since(
    upstream: &Upstream,
    exchange: &str,
    from: i64,
    last: i64,
) -> Result<Vec<(String, Rate)>, HistoryError> {
    let mut settled = Vec::new();
    let mut first = from;
    loop {
        let page = funding::of_all(upstream, exchange, first, last).await?;
        let newest = page.iter().map(|(_, (time, _))| *time).max();
        let is_last = page.len() < funding::OF_ALL;
        settled.extend(page);
        match newest {
            _ if is_last => return Ok(settled),
            // The page may have ended within that moment.
            Some(newest) if newest > first => first = newest,
            _ => {
                return Err(HistoryError::UpstreamData(format!(
                    "{exchange}: more settlements in a moment than one answer holds"
                )))
            }
        }
    }
}

struct Sampler {
    history: MarketHistory,
    store: Store,
    exchanges: Vec<&'static str>,
    /// When each of [`LEARNED`] last said how often its markets settle, ms.
    learned_at: HashMap<&'static str, i64>,
}

/// When the sampler has something to do again: a settlement to sample, or
/// intervals to learn before the next one, which were learned at `learned_at`.
fn next_look(now: i64, learned_at: Option<i64>) -> i64 {
    let sample = floor(now - SAMPLED_AFTER, HOUR) + HOUR + SAMPLED_AFTER;
    let learn = floor(now, HOUR) + HOUR - LEARNED_BEFORE;
    let learn = match learned_at {
        Some(at) if at >= learn => learn + HOUR,
        // Refused just now: once more before the hour is over.
        _ => learn.max(now + MINUTE),
    };
    sample.min(learn)
}

impl Sampler {
    async fn run(mut self) {
        loop {
            let learned = self.learned();
            for exchange in &learned {
                let is_near = floor(now(), HOUR) + HOUR - now() <= LEARNED_BEFORE;
                let at = self.learned_at.get(exchange).copied().unwrap_or(0);
                if is_near && now() - at > LEARNED_BEFORE {
                    self.learn(exchange).await;
                }
            }
            // What it has yet to bring would count as missing.
            if self.history.inner.recorder.is_behind(now()) {
                sleep_ms(MINUTE).await;
                continue;
            }
            let mut is_done = true;
            for exchange in self.exchanges.clone() {
                match self.sample(exchange, now()).await {
                    Ok(done) => is_done &= done,
                    Err(error) => {
                        tracing::error!(exchange, %error, "no rates at the last settlement")
                    }
                }
            }
            let now = now();
            let looks = learned
                .iter()
                .map(|exchange| next_look(now, self.learned_at.get(exchange).copied()));
            let mut next = looks
                .min()
                .unwrap_or_else(|| next_look(now, Some(now + HOUR)));
            if !is_done {
                next = next.min(now + LEARN_AGAIN);
            }
            sleep_ms((next - now).max(1_000)).await;
        }
    }

    fn learned(&self) -> Vec<&'static str> {
        let wanted = LEARNED.iter().filter(|it| self.exchanges.contains(it));
        wanted.copied().collect()
    }

    /// `false` if some settlements have to wait until the exchange says how
    /// often its markets settle.
    async fn sample(&mut self, exchange: &'static str, now: i64) -> Result<bool, StoreError> {
        let recorder = self.history.inner.recorder.clone();
        let mut last = floor(now - SAMPLED_AFTER, HOUR);
        let looked: Vec<i64> = self
            .store
            .read(move |db| {
                db.prepare_cached("SELECT until FROM funding_sampled WHERE exchange = ?1")?
                    .query_map([exchange], |row| row.get(0))?
                    .collect()
            })
            .await?;
        let since = match looked.first() {
            Some(until) => *until,
            None => {
                let markets = recorder.markets_since(exchange, 0);
                match markets.iter().map(|market| market.first_seen).min() {
                    Some(first) => floor(first, HOUR),
                    None => return Ok(true),
                }
            }
        };
        let mut since = since.max(floor(now - KEPT, HOUR));
        if since >= last {
            return Ok(true);
        }
        let mut is_done = true;
        let mut stretches = HashMap::new();
        if LEARNED.contains(&exchange) {
            stretches = self.stretches(exchange).await?;
            if told_until(&stretches) < last {
                self.learn(exchange).await;
                stretches = self.stretches(exchange).await?;
            }
            // Later ones are not given up: the next answer may tell.
            is_done = told_until(&stretches) >= last;
            last = last.min(told_until(&stretches));
        }
        while since < last {
            let until = (since + DAY).min(last);
            let span = Span {
                from: since + HOUR - NEAR,
                until,
                step: NEAR,
            };
            let histories = recorder
                .exchange_history(exchange, Field::Funding, span)
                .await?;
            let mut samples = Vec::new();
            for history in histories {
                if history.market.identity.market_type != UnifiedMarketType::Perp {
                    continue;
                }
                let market = history.market.id;
                let every = |time| match exchange {
                    "bitfinex" => Some(BITFINEX_EVERY),
                    "variational" | "txflow" => interval_at(stretches.get(&market)?, time),
                    _ => Some(HOUR),
                };
                samples.extend(history.points.iter().filter_map(|point| {
                    let time = point.time + NEAR;
                    let interval = every(time).filter(|every| time % every == 0)?;
                    let rate = six_digits(point.value) * interval as f64 / YEAR as f64;
                    Some(Sample {
                        market,
                        time,
                        rate: tidy(rate),
                        interval,
                    })
                }));
            }
            self.store
                .write(move |db| write_samples(db, exchange, until, &samples))
                .await?;
            since = until;
        }
        Ok(is_done)
    }

    /// What is known of how often each market settled.
    async fn stretches(&self, exchange: &str) -> Result<HashMap<u32, Vec<Stretch>>, StoreError> {
        let markets = self.history.inner.recorder.markets_since(exchange, 0);
        self.store
            .read(move |db| {
                let of = |id| Ok((id, stretches(db, id)?));
                markets.iter().map(|market| of(market.id)).collect()
            })
            .await
    }

    /// Asks how often markets settle now, and notes it.
    async fn learn(&mut self, exchange: &'static str) {
        let Some(adapter) = self.history.inner.registry.get(exchange) else {
            return;
        };
        let said = match intervals(&*adapter).await {
            Ok(said) => said,
            Err(error) => {
                tracing::warn!(exchange, error, "how often markets settle is not known");
                return;
            }
        };
        // Not before the answer: it may be of the time after a settlement.
        let at = now();
        let recorder = &self.history.inner.recorder;
        let said: Vec<_> = said
            .iter()
            .filter_map(|(market_id, every)| Some((recorder.market(market_id)?.id, *every)))
            .collect();
        match self
            .store
            .write(move |db| write_stretches(db, at, &said))
            .await
        {
            Ok(()) => {
                self.learned_at.insert(exchange, at);
            }
            Err(error) => tracing::error!(exchange, %error, "how often markets settle is lost"),
        }
    }
}

/// The last settlement that [`interval_at`] will say the same of whatever the
/// exchange answers from now on, ms.
fn told_until(stretches: &HashMap<u32, Vec<Stretch>>) -> i64 {
    let last = stretches
        .values()
        .flatten()
        .map(|stretch| stretch.last)
        .max();
    last.map_or(0, |last| floor(last + HOUR, HOUR))
}

async fn intervals(exchange: &dyn MarketDataExchange) -> Result<BTreeMap<String, i64>, String> {
    let source = exchange
        .market_stats_source()
        .ok_or("the exchange has no statistics")?;
    let answer = source.fetch_market_stats(FetchMarketStatsParams {
        params: Value::Null,
        open_interest_market_ids: Vec::new(),
        include_bulk: true,
    });
    let snapshot = tokio::time::timeout(STATISTICS_TIMEOUT, answer)
        .await
        .map_err(|_| "no answer in time")?
        .map_err(|error| error.to_string())?;
    Ok(snapshot
        .rows
        .iter()
        .filter_map(|row| {
            let field = row.fields.get(&MarketStatsFieldName::Funding)?;
            let Some(MarketStatsValue::Funding(funding)) = &field.value else {
                return None;
            };
            let every = funding.payment_interval_ms? as i64;
            let ids = row.market.identity.as_ref()?;
            if funding::has_calendar(&row.market.exchange, &ids.exchange_market_id) {
                return None;
            }
            let id = ids.market_id.clone();
            (every >= HOUR && every <= DAY && every % HOUR == 0).then_some((id, every))
        })
        .collect())
}
