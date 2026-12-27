//! Closes of daily candles, fetched through `fetch_ohlcv` and kept in the
//! recorder's table `daily_close`.
//!
//! A module says with [`DailyCloses::want`] which markets it needs and how far
//! back. One task per exchange fetches what is missing, one request at a time,
//! and the new day of each market ten minutes after midnight UTC. A market
//! nobody has wanted for a week is left alone. How far each one got is in the
//! database, so a restart asks for nothing twice.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

use parking_lot::Mutex;
use serde_json::{json, Value};
use tokio::{sync::Notify, task::JoinHandle, time::Instant};

use crate::{
    exchanges::{
        registry::ExchangeRegistry,
        traits::{ExchangeError, MarketDataExchange},
    },
    hyperliquid,
    models::{CapabilityState, FetchOhlcvParams},
    proxy_cache::now_ms,
    recorder::{read::Closes, Identity, Job, Recorder, StoreError, DAY, HOUR, MINUTE},
};

/// A day's candle is taken for final this long after it ended.
const FINAL_AFTER: i64 = 10 * MINUTE;
const FORGET_AFTER: i64 = 7 * DAY;
const TIMEOUT: Duration = Duration::from_secs(60);
/// How often an idle task looks for a new day or a market to try again.
const IDLE: Duration = Duration::from_secs(60);
/// So many failures in a row are the exchange's: it is left alone for a while.
const FAILURES: u32 = 5;
const PAUSE: Duration = Duration::from_secs(300);
const REFUSED_PAUSE: Duration = Duration::from_secs(60);

/// Start of the running day, or of the one before while that may still change:
/// closes until then can be had.
pub fn closed_until(now: i64) -> i64 {
    (now - FINAL_AFTER).div_euclid(DAY) * DAY
}

/// Time after a request for `rows` candles until the next: five a second, and
/// no more than a fifth of what the exchange allows.
fn pace(exchange: &str, rows: usize) -> Duration {
    Duration::from_millis(match exchange {
        // 2,400 weight a minute. A request costs 1, 2 from 100 candles on and 5
        // from 500 on.
        "binance" if rows >= 500 => 625,
        "binance" if rows >= 100 => 250,
        // 30 candle requests a minute.
        "bitfinex" => 10_000,
        // 60 requests a minute.
        "lighterxyz" => 5_000,
        // Not published.
        "phoenix" => 2_500,
        // 400 weight in 10 s, about 20 for a request.
        "nado" => 2_500,
        // Not published.
        "txflow" => 1_000,
        // 600 requests a minute.
        "apex" => 500,
        // 1,000 requests a minute.
        "extended" => 300,
        _ => 200,
    })
}

/// Candles in one answer, where fewer than a thousand.
fn page(exchange: &str) -> i64 {
    match exchange {
        "apex" | "kucoin" => 200,
        "lighterxyz" | "nado" => 500,
        _ => 1_000,
    }
}

/// How the exchange is asked for a market: symbol and parameters.
fn request(market: &Identity) -> (&str, Value) {
    match market.exchange.as_str() {
        // These know their own ids only.
        "phoenix" | "txflow" => (&market.native_id, json!({})),
        // Contracts settled in the coin are a catalog of their own.
        "binance" | "bybit" if market.settle.as_ref() == Some(&market.base) => {
            (&market.market_id, json!({"category": "inverse"}))
        }
        _ => (&market.market_id, json!({})),
    }
}

/// Where new wants go.
#[derive(Clone, Copy)]
enum Place {
    First,
    Queue,
    Last,
}

/// The rank of the first want behind all others.
const LAST: i64 = 1_000_000;

struct Want {
    days: i64,
    /// The lowest goes first.
    rank: i64,
    wanted_at: i64,
}

#[derive(Default)]
struct Queue {
    wants: HashMap<String, Want>,
    /// Markets whose fetch failed, and when to try again, ms.
    failed: HashMap<String, i64>,
    /// Of the last market put before all others.
    first: i64,
}

#[derive(Default)]
struct Lane {
    queue: Mutex<Queue>,
    wake: Notify,
}

/// Days of one market to ask for, ms.
#[derive(Debug, Clone, PartialEq)]
struct Load {
    market_id: String,
    from: i64,
    until: i64,
}

/// What is missing of the days from `from` until `until`. The newer part comes
/// first, so what is there never has a gap.
fn missing(asked: Option<(i64, i64)>, from: i64, until: i64) -> Option<(i64, i64)> {
    match asked {
        None => Some((from, until)),
        Some((_, reached)) if reached < until => Some((reached, until)),
        Some((first, _)) if first > from => Some((from, first)),
        Some(_) => None,
    }
}

/// A market's closes, and whether there is nothing more to wait for.
#[derive(Debug, Clone, Default)]
pub struct Known {
    pub closes: Closes,
    /// Everything was fetched, or the exchange refused and is asked again
    /// later.
    pub settled: bool,
}

struct Inner {
    recorder: Recorder,
    lanes: BTreeMap<String, Arc<Lane>>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

#[derive(Clone)]
pub struct DailyCloses {
    inner: Arc<Inner>,
}

impl DailyCloses {
    /// `is_off` says which exchanges the operator switched off:
    /// [`crate::sources::is_off`]. Fetches only where this process has to do
    /// [`Job::Closes`].
    pub async fn start(
        recorder: &Recorder,
        registry: &ExchangeRegistry,
        is_off: fn(&str) -> bool,
    ) -> Self {
        if recorder.runs(Job::Closes) {
            if let Err(error) = recorder.keep_closes().await {
                tracing::error!(%error, "no backup of the daily closes");
            }
        }
        let mut lanes = BTreeMap::new();
        let mut tasks = Vec::new();
        for exchange in registry.ids().into_iter().filter_map(|id| registry.get(id)) {
            let candles = exchange.capabilities().fetch_ohlcv.state;
            if candles == CapabilityState::Unsupported || is_off(exchange.id()) {
                continue;
            }
            let lane = Arc::<Lane>::default();
            lanes.insert(exchange.id().to_string(), lane.clone());
            if recorder.runs(Job::Closes) {
                let fetcher = Fetcher {
                    exchange,
                    recorder: recorder.clone(),
                    lane,
                    next_at: Instant::now(),
                };
                tasks.push(tokio::spawn(fetcher.run()));
            }
        }
        Self {
            inner: Arc::new(Inner {
                recorder: recorder.clone(),
                lanes,
                tasks: Mutex::new(tasks),
            }),
        }
    }

    /// Call it before the recorder stops.
    pub async fn stop(&self) {
        let tasks = std::mem::take(&mut *self.inner.tasks.lock());
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
    }

    pub fn recorder(&self) -> &Recorder {
        &self.inner.recorder
    }

    /// Whether the exchange publishes candles and is switched on.
    pub fn has(&self, exchange: &str) -> bool {
        self.inner.lanes.contains_key(exchange)
    }

    /// Asks for the last `days` closes of `market_ids`, the most urgent first.
    /// Cheap to repeat; a want lasts a week.
    pub fn want<'a>(
        &self,
        exchange: &str,
        market_ids: impl IntoIterator<Item = &'a str>,
        days: i64,
    ) {
        self.enqueue(exchange, market_ids, days, Place::Queue);
    }

    /// The same for what nobody waits for: behind all others.
    pub fn want_last<'a>(
        &self,
        exchange: &str,
        market_ids: impl IntoIterator<Item = &'a str>,
        days: i64,
    ) {
        self.enqueue(exchange, market_ids, days, Place::Last);
    }

    /// The same for one market somebody is looking at: before all others.
    pub fn want_first(&self, exchange: &str, market_id: &str, days: i64) {
        self.enqueue(exchange, [market_id], days, Place::First);
    }

    fn enqueue<'a>(
        &self,
        exchange: &str,
        market_ids: impl IntoIterator<Item = &'a str>,
        days: i64,
        place: Place,
    ) {
        let Some(lane) = self.inner.lanes.get(exchange) else {
            return;
        };
        if !self.inner.recorder.runs(Job::Closes) {
            return;
        }
        let now = now_ms() as i64;
        let mut queue = lane.queue.lock();
        for (at, market_id) in (0..).zip(market_ids) {
            let rank = match place {
                Place::First => {
                    queue.first -= 1;
                    queue.first
                }
                Place::Queue => at,
                Place::Last => LAST + at,
            };
            match queue.wants.get_mut(market_id) {
                Some(want) => {
                    want.days = want.days.max(days);
                    want.rank = want.rank.min(rank);
                    want.wanted_at = now;
                }
                None => {
                    let want = Want {
                        days,
                        rank,
                        wanted_at: now,
                    };
                    queue.wants.insert(market_id.to_string(), want);
                }
            }
        }
        drop(queue);
        lane.wake.notify_one();
    }

    /// The last `days` closes of `market_ids`, by market. One the recorder does
    /// not know is absent.
    pub async fn read(
        &self,
        exchange: &str,
        market_ids: Vec<String>,
        days: i64,
    ) -> Result<HashMap<String, Known>, StoreError> {
        let now = now_ms() as i64;
        let until = closed_until(now);
        let from = until - days * DAY;
        let closes = self.inner.recorder.closes(market_ids, from, until).await?;
        let lane = self.inner.lanes.get(exchange);
        let queue = lane.map(|lane| lane.queue.lock());
        Ok(closes
            .into_iter()
            .map(|(market_id, closes)| {
                let failed = queue
                    .as_ref()
                    .and_then(|queue| queue.failed.get(&market_id));
                let settled = missing(closes.asked, from, until).is_none()
                    || failed.is_some_and(|retry_at| *retry_at > now);
                (market_id, Known { closes, settled })
            })
            .collect())
    }
}

enum Failure {
    /// Asked too often: the same again after a pause.
    Refused,
    /// This market is tried again after so many ms.
    Failed(String, i64),
}

impl From<ExchangeError> for Failure {
    fn from(error: ExchangeError) -> Self {
        let wait = match &error {
            ExchangeError::UpstreamRateLimited(_) => return Self::Refused,
            ExchangeError::BadSymbol(_) | ExchangeError::UnsupportedFeature(_) => DAY,
            _ => HOUR,
        };
        Self::Failed(error.to_string(), wait)
    }
}

struct Fetcher {
    exchange: Arc<dyn MarketDataExchange>,
    recorder: Recorder,
    lane: Arc<Lane>,
    /// The next request goes out no earlier.
    next_at: Instant,
}

impl Fetcher {
    async fn run(mut self) {
        let mut in_a_row = 0;
        loop {
            let load = match self.next(now_ms() as i64).await {
                Ok(Some(load)) => load,
                Ok(None) => {
                    let _ = tokio::time::timeout(IDLE, self.lane.wake.notified()).await;
                    continue;
                }
                Err(error) => {
                    tracing::error!(exchange = self.exchange.id(), %error, "no daily closes");
                    tokio::time::sleep(PAUSE).await;
                    continue;
                }
            };
            match self.fetch(&load).await {
                Ok(closes) => {
                    in_a_row = 0;
                    let asked = (load.from, load.until);
                    let stored = self.recorder.record_closes(&load.market_id, asked, closes);
                    if let Err(error) = stored.await {
                        tracing::error!(exchange = self.exchange.id(), %error, "daily closes were not stored");
                        tokio::time::sleep(PAUSE).await;
                    }
                }
                Err(Failure::Refused) => {
                    tracing::warn!(exchange = self.exchange.id(), "daily closes were refused");
                    tokio::time::sleep(REFUSED_PAUSE).await;
                }
                Err(Failure::Failed(message, wait)) => {
                    let exchange = self.exchange.id();
                    let market = &load.market_id;
                    tracing::warn!(exchange, market, message, "no daily closes of a market");
                    let retry_at = now_ms() as i64 + wait;
                    self.lane
                        .queue
                        .lock()
                        .failed
                        .insert(load.market_id, retry_at);
                    in_a_row += 1;
                    if in_a_row >= FAILURES {
                        in_a_row = 0;
                        tokio::time::sleep(PAUSE).await;
                    }
                }
            }
        }
    }

    /// The first wanted market with days missing.
    async fn next(&self, now: i64) -> Result<Option<Load>, StoreError> {
        let until = closed_until(now);
        let mut wanted: Vec<(i64, String, i64)> = {
            let mut queue = self.lane.queue.lock();
            queue.failed.retain(|_, retry_at| *retry_at > now);
            queue
                .wants
                .retain(|_, want| want.wanted_at > now - FORGET_AFTER);
            let Queue { wants, failed, .. } = &*queue;
            wants
                .iter()
                .filter(|(market_id, _)| !failed.contains_key(*market_id))
                .map(|(market_id, want)| (want.rank, market_id.clone(), want.days))
                .collect()
        };
        if wanted.is_empty() {
            return Ok(None);
        }
        wanted.sort_unstable();
        let ids = wanted.iter().map(|(_, market_id, _)| market_id.clone());
        // Only how far each one got.
        let known = self.recorder.closes(ids.collect(), until, until).await?;
        Ok(wanted.into_iter().find_map(|(_, market_id, days)| {
            let asked = known.get(&market_id).and_then(|closes| closes.asked);
            let (from, until) = missing(asked, until - days * DAY, until)?;
            Some(Load {
                market_id,
                from,
                until,
            })
        }))
    }

    async fn fetch(&mut self, load: &Load) -> Result<Vec<(i64, f64)>, Failure> {
        let page = page(self.exchange.id());
        let market = self.recorder.market(&load.market_id);
        let market = market.ok_or_else(|| Failure::Failed("never recorded".into(), HOUR))?;
        let (symbol, params) = request(&market.identity);
        let mut closes = Vec::new();
        let mut from = load.from;
        while from < load.until {
            // Nado sends the newest candles and leaves out those before
            // `since`, so there a page has to reach today.
            let until = match self.exchange.id() {
                "nado" => now_ms() as i64 + DAY,
                _ => load.until,
            };
            let limit = ((until - from) / DAY).min(page);
            self.turn(limit as usize).await?;
            let answer = self.exchange.fetch_ohlcv(FetchOhlcvParams {
                symbol: symbol.into(),
                timeframe: Some("1d".into()),
                since: Some(from as u64),
                limit: Some(limit as usize),
                params: params.clone(),
            });
            let Ok(answer) = tokio::time::timeout(TIMEOUT, answer).await else {
                return Err(Failure::Failed("no answer in time".into(), HOUR));
            };
            let days = from..load.until.min(from + limit * DAY);
            let candles = answer?.into_iter();
            closes.extend(candles.filter_map(|(time, _, _, _, close, _)| {
                let time = time as i64;
                (days.contains(&time) && close.is_finite() && close > 0.0).then_some((time, close))
            }));
            from += limit * DAY;
        }
        Ok(closes)
    }

    /// Waits until a request for `rows` candles may go out.
    async fn turn(&mut self, rows: usize) -> Result<(), Failure> {
        tokio::time::sleep_until(self.next_at).await;
        self.next_at = Instant::now() + pace(self.exchange.id(), rows);
        if self.exchange.id() != "hyperliquid" {
            return Ok(());
        }
        let weight = hyperliquid::budget::weight("candleSnapshot", rows);
        loop {
            match hyperliquid::budget().ask_once("dailyCloses", weight) {
                Ok(spent) => {
                    spent.for_ccxt("candleSnapshot");
                    return Ok(());
                }
                Err(refused) => match refused.retry_after {
                    Some(wait) => tokio::time::sleep(wait).await,
                    None => {
                        let message = "HYPERLIQUID_WEIGHT is too small for daily candles";
                        return Err(Failure::Failed(message.into(), DAY));
                    }
                },
            }
        }
    }
}

#[cfg(test)]
mod tests;
