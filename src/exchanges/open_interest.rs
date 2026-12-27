//! Open interest of exchanges that answer for one market at a time.
//!
//! A [`Sweep`] asks for one market after the other, evenly paced, while at
//! least one [`Hold`] on it exists: a viewer of the statistics has one, and so
//! has the recorder. The largest markets come first and, where the plan says
//! so, are read every minute, the others every five. Which markets there are
//! comes with every statistics poll ([`Sweep::list`]). Each value keeps the
//! time it was received itself.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures_util::{stream::FuturesUnordered, StreamExt};
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::Value;
use tokio::{sync::Notify, task::AbortHandle, time::Instant};

use super::{budget::Ban, traits::ExchangeError};
use crate::models::OpenInterestValue;

/// Two rounds and a minute: one missed reading does not make a value stale.
pub const STALE_AFTER: Duration = Duration::from_secs(660);
/// Between the starts of two requests: 240 a minute.
const PACE: Duration = Duration::from_millis(250);
const LARGEST_EVERY: Duration = Duration::from_secs(60);
/// A full round. Whoever wants every market has to hold the sweep this long.
pub const EVERY: Duration = Duration::from_secs(300);
/// A market whose request failed is asked again after this.
const RETRY: Duration = Duration::from_secs(60);
/// Lets a slow exchange keep the pace.
const IN_FLIGHT: usize = 8;
/// After a refusal that doesn't say how long to wait.
const PAUSE: Duration = Duration::from_secs(60);
const LONGEST_PAUSE: Duration = Duration::from_secs(7 * 86_400);
/// A sweep that starts again drops what is older, as statistics do.
const FORGET_AFTER: Duration = Duration::from_secs(900);

pub struct Plan {
    /// Names the endpoint in fields and failures.
    pub source: &'static str,
    pub url: String,
    /// How many of the largest markets are read every minute.
    pub largest: usize,
    pub timeout: Duration,
}

pub struct Market {
    /// As the exchange writes it.
    pub id: String,
    /// Traded in 24 hours. Only compared within one list.
    pub volume: f64,
    /// Set for inverse contracts, whose open interest is a number of
    /// contracts. The others answer in coins.
    pub usd_per_contract: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Reading {
    /// `None` if the exchange answered with something that is no number.
    pub value: Option<OpenInterestValue>,
    pub exchange_timestamp: Option<u64>,
    pub received_at: Instant,
    /// The same moment in Unix milliseconds.
    pub received_timestamp: u64,
}

/// Clones share the sweep.
#[derive(Clone)]
pub struct Sweep {
    inner: Arc<Inner>,
}

struct Inner {
    client: reqwest::Client,
    plan: Plan,
    state: Mutex<State>,
    listed: Notify,
}

struct State {
    markets: HashMap<String, Entry>,
    holds: usize,
    worker: Option<AbortHandle>,
    /// No request before this, whoever holds the sweep.
    next_start: Instant,
    failure: Option<String>,
    /// Told when the exchange shuts this address out.
    ban: Option<Arc<Ban>>,
}

struct Entry {
    rank: usize,
    usd_per_contract: Option<f64>,
    /// Start of the last request that was answered or failed.
    asked: Option<Instant>,
    failed: bool,
    in_flight: bool,
    reading: Option<Reading>,
}

impl Entry {
    /// `None` sorts first: a market never asked for goes before every repeat.
    fn due(&self, largest: usize) -> Option<Instant> {
        let every = if self.rank < largest {
            LARGEST_EVERY
        } else {
            EVERY
        };
        let every = if self.failed { every.min(RETRY) } else { every };
        self.asked.map(|asked| asked + every)
    }
}

enum Next {
    Ask(String),
    /// Nothing to do before this; `None` until markets are listed.
    Wait(Option<Instant>),
}

enum Answer {
    Read(Option<f64>, Option<u64>),
    Refused {
        is_ban: bool,
        retry_after: Option<Duration>,
    },
    Failed(String),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Body {
    open_interest: Value,
    #[serde(default)]
    time: Option<u64>,
}

/// Keeps the sweep running. It stops when the last one is dropped.
#[must_use]
pub struct Hold {
    sweep: Sweep,
}

impl Drop for Hold {
    fn drop(&mut self) {
        let mut state = self.sweep.inner.state.lock();
        state.holds -= 1;
        if state.holds == 0 {
            if let Some(worker) = state.worker.take() {
                worker.abort();
            }
        }
    }
}

impl Sweep {
    pub fn new(plan: Plan) -> Result<Self, ExchangeError> {
        let client = reqwest::Client::builder()
            .user_agent("ferris-market-data-backend/open-interest")
            .timeout(plan.timeout)
            .build()
            .map_err(|error| ExchangeError::Internal(error.to_string()))?;
        Ok(Self {
            inner: Arc::new(Inner {
                client,
                plan,
                state: Mutex::new(State {
                    markets: HashMap::new(),
                    holds: 0,
                    worker: None,
                    next_start: Instant::now(),
                    failure: None,
                    ban: None,
                }),
                listed: Notify::new(),
            }),
        })
    }

    /// Tells `ban` when the exchange shuts this server's address out.
    pub fn report_bans(&self, ban: Arc<Ban>) {
        self.inner.state.lock().ban = Some(ban);
    }

    /// Needs a Tokio runtime. A sweep taken up again goes on with the markets
    /// that are due and keeps to a pause the exchange asked for.
    pub fn hold(&self) -> Hold {
        let mut state = self.inner.state.lock();
        state.holds += 1;
        if state.holds == 1 {
            for entry in state.markets.values_mut() {
                entry.in_flight = false;
                if entry
                    .reading
                    .as_ref()
                    .is_some_and(|reading| reading.received_at.elapsed() >= FORGET_AFTER)
                {
                    entry.reading = None;
                    entry.asked = None;
                }
            }
            let inner = self.inner.clone();
            state.worker = Some(tokio::spawn(run(inner)).abort_handle());
        }
        Hold {
            sweep: self.clone(),
        }
    }

    /// Replaces the list of markets. The readings of those that stay are kept.
    pub fn list(&self, mut markets: Vec<Market>) {
        markets
            .sort_unstable_by(|a, b| b.volume.total_cmp(&a.volume).then_with(|| a.id.cmp(&b.id)));
        let mut state = self.inner.state.lock();
        let mut known = std::mem::take(&mut state.markets);
        state.markets = markets
            .into_iter()
            .enumerate()
            .map(|(rank, market)| {
                let entry = match known.remove(&market.id) {
                    Some(entry) => Entry {
                        rank,
                        usd_per_contract: market.usd_per_contract,
                        ..entry
                    },
                    None => Entry {
                        rank,
                        usd_per_contract: market.usd_per_contract,
                        asked: None,
                        failed: false,
                        in_flight: false,
                        reading: None,
                    },
                };
                (market.id, entry)
            })
            .collect();
        drop(state);
        self.inner.listed.notify_one();
    }

    #[cfg(test)]
    pub(crate) fn is_held(&self) -> bool {
        self.inner.state.lock().holds > 0
    }

    pub fn source(&self) -> &'static str {
        self.inner.plan.source
    }

    /// The newest value of a market, `None` until it was read once.
    pub fn reading(&self, id: &str) -> Option<Reading> {
        self.inner.state.lock().markets.get(id)?.reading.clone()
    }

    /// Why the last request brought nothing, until one succeeds again.
    pub fn failure(&self) -> Option<String> {
        self.inner.state.lock().failure.clone()
    }
}

async fn run(inner: Arc<Inner>) {
    let mut flights = FuturesUnordered::new();
    loop {
        let wake = if flights.len() < IN_FLIGHT {
            match inner.next(Instant::now()) {
                Next::Ask(id) => {
                    let inner = &inner;
                    let started = Instant::now();
                    flights.push(async move {
                        let answer = inner.ask(&id).await;
                        (id, started, answer)
                    });
                    continue;
                }
                Next::Wait(at) => at,
            }
        } else {
            None
        };
        tokio::select! {
            Some((id, started, answer)) = flights.next() => inner.record(&id, started, answer),
            _ = inner.listed.notified() => {}
            _ = tokio::time::sleep_until(wake.unwrap_or_else(Instant::now)), if wake.is_some() => {}
        }
    }
}

impl Inner {
    fn next(&self, now: Instant) -> Next {
        let mut state = self.state.lock();
        let state = &mut *state;
        let largest = self.plan.largest;
        let Some((id, entry)) = state
            .markets
            .iter_mut()
            .filter(|(_, entry)| !entry.in_flight)
            .min_by_key(|(_, entry)| (entry.due(largest), entry.rank))
        else {
            return Next::Wait(None);
        };
        let at = entry
            .due(largest)
            .map_or(state.next_start, |due| due.max(state.next_start));
        if at > now {
            return Next::Wait(Some(at));
        }
        entry.in_flight = true;
        state.next_start = now + PACE;
        Next::Ask(id.clone())
    }

    async fn ask(&self, id: &str) -> Answer {
        let request = self.client.get(&self.plan.url).query(&[("symbol", id)]);
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => return Answer::Failed(error.to_string()),
        };
        let status = response.status();
        if matches!(status.as_u16(), 418 | 429) {
            let retry_after = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok()?.trim().parse().ok())
                .map(Duration::from_secs);
            return Answer::Refused {
                is_ban: status.as_u16() == 418,
                retry_after,
            };
        }
        if !status.is_success() {
            return Answer::Failed(format!("HTTP {status}"));
        }
        match response.json::<Body>().await {
            Ok(body) => Answer::Read(number(&body.open_interest), body.time),
            Err(error) => Answer::Failed(error.to_string()),
        }
    }

    fn record(&self, id: &str, started: Instant, answer: Answer) {
        let mut state = self.state.lock();
        let state = &mut *state;
        let now = Instant::now();
        let entry = state.markets.get_mut(id);
        match answer {
            Answer::Read(number, exchange_timestamp) => {
                // An answer that was under way when another was refused does
                // not end the pause.
                if state.next_start <= now + PACE {
                    state.failure = None;
                }
                if let Some(entry) = entry {
                    entry.in_flight = false;
                    entry.asked = Some(started);
                    entry.failed = false;
                    let value = number.map(|number| match entry.usd_per_contract {
                        Some(usd) => OpenInterestValue {
                            open_interest_amount: None,
                            open_interest_value: Some(number * usd),
                        },
                        None => OpenInterestValue {
                            open_interest_amount: Some(number),
                            open_interest_value: None,
                        },
                    });
                    entry.reading = Some(Reading {
                        value,
                        exchange_timestamp,
                        received_at: now,
                        received_timestamp: SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_millis() as u64,
                    });
                }
            }
            Answer::Refused {
                is_ban,
                retry_after,
            } => {
                if let Some(ban) = state.ban.as_ref().filter(|_| is_ban) {
                    ban.banned(retry_after);
                }
                let wait = retry_after.unwrap_or(PAUSE).min(LONGEST_PAUSE);
                // The market keeps its turn.
                if let Some(entry) = entry {
                    entry.in_flight = false;
                }
                state.next_start = state.next_start.max(now + wait);
                let seconds = wait.as_secs();
                tracing::warn!(
                    source = self.plan.source,
                    seconds,
                    "open interest sweep refused; waiting"
                );
                state.failure = Some(format!("refused for its rate; waiting {seconds} s"));
            }
            Answer::Failed(error) => {
                if let Some(entry) = entry {
                    entry.in_flight = false;
                    entry.asked = Some(started);
                    entry.failed = true;
                }
                state.failure = Some(format!("{id}: {error}"));
            }
        }
    }
}

/// A number or its text, not negative.
pub(crate) fn number(value: &Value) -> Option<f64> {
    signed(value).filter(|number| *number >= 0.0)
}

/// A number or its text.
pub(crate) fn signed(value: &Value) -> Option<f64> {
    match value {
        Value::String(text) => text.parse().ok(),
        value => value.as_f64(),
    }
    .filter(|number: &f64| number.is_finite())
}

#[cfg(test)]
mod tests;
