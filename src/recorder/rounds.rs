//! The minute rounds: one task per exchange asks for all its markets once a
//! minute and hands what it gets to the recorder.
//!
//! The exchanges start one after the other over the first 40 seconds of each
//! minute. Where a viewer's statistics poll has just brought the same figures,
//! those are taken. Two exchanges send theirs over a socket, which stays open.
//! Nothing here counts as a viewer. A round that fails leaves its minute empty.
//! While an exchange shuts this server's address out, only what viewers' polls
//! bring is recorded.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

use serde_json::{json, Value};
use tokio::{sync::broadcast::error::RecvError, task::JoinHandle, time::Instant};

use super::{Amount, Job, Recorder, Round, RoundRow, HOUR, MINUTE};
use crate::{
    exchanges::{
        budget::{refusal, Ban},
        open_interest::{Hold, Sweep},
        registry::ExchangeRegistry,
        traits::{ExchangeError, MarketDataExchange},
    },
    market_stats::{MarketStatsCoordinator, MarketStatsSourceSnapshot},
    models::{FetchMarketStatsParams, FetchMarketsParams, MarketStatsRow},
    proxy_cache::now_ms,
    realtime::{RealtimeReceiver, RealtimeUpdate, StatisticsUpdate},
    sources,
};

/// The rounds of a minute start within this time of it.
const SPREAD: i64 = 40_000;
/// Oldest observation of a viewer's poll that stands for a round.
const OBSERVED_AGE: Duration = Duration::from_secs(45);
/// Longer, and the round would run into the next one.
const ROUND_TIMEOUT: Duration = Duration::from_secs(50);
/// How long an exchange is asked half as often after it refused a request.
const SLOW_FOR: i64 = HOUR;
/// How often the markets of an exchange with a socket are listed again.
const LIST_EVERY: i64 = 10 * MINUTE;
const RESUBSCRIBE_AFTER: Duration = Duration::from_secs(30);

/// One statistics request.
struct Request {
    params: Value,
    /// What viewers ask for that contains the same markets.
    also: Vec<Value>,
    /// Minutes from one to the next.
    every: i64,
}

enum Source {
    Polled(Vec<Request>),
    /// `subscribe_market_stats` covers all five fields.
    Socket,
}

fn request(params: Value) -> Request {
    Request {
        params,
        also: Vec::new(),
        every: 1,
    }
}

/// Every exchange that is recorded, in the order of their rounds.
fn plan() -> Vec<(&'static str, Source)> {
    let polled = |params| Source::Polled(vec![request(params)]);
    // Viewers send an empty object or nothing at all.
    let native = || {
        Source::Polled(vec![Request {
            also: vec![Value::Null],
            ..request(json!({}))
        }])
    };
    vec![
        (
            "binance",
            Source::Polled(vec![
                request(json!({})),
                // Its open interest is read every five minutes as well.
                Request {
                    every: 5,
                    ..request(json!({"category": "inverse"}))
                },
            ]),
        ),
        (
            "bybit",
            Source::Polled(vec![
                request(json!({"category": "linear"})),
                request(json!({"category": "inverse"})),
            ]),
        ),
        ("hyperliquid", Source::Socket),
        ("aster", polled(json!({}))),
        (
            "kucoin",
            // Contracts of every kind come together; without a type the spot
            // market would come too.
            Source::Polled(vec![Request {
                also: vec![json!({})],
                ..request(json!({"type": "swap"}))
            }]),
        ),
        ("bitfinex", polled(json!({}))),
        ("lighterxyz", Source::Socket),
        ("extended", polled(json!({}))),
        ("apex", polled(json!({}))),
        ("nado", polled(json!({}))),
        ("variational", native()),
        ("phoenix", native()),
        ("txflow", native()),
    ]
}

/// The running rounds. [`Rounds::stop`] them before the recorder.
pub struct Rounds {
    tasks: Vec<JoinHandle<()>>,
}

impl Rounds {
    /// Starts nothing unless this process does the rounds.
    pub fn start(
        recorder: &Recorder,
        registry: &ExchangeRegistry,
        statistics: &MarketStatsCoordinator,
    ) -> Self {
        if !recorder.runs(Job::Rounds) {
            return Self { tasks: Vec::new() };
        }
        let planned: Vec<_> = plan()
            .into_iter()
            .filter(|(id, _)| !sources::is_off(id))
            .filter_map(|(id, source)| Some((id, registry.get(id)?, source)))
            .collect();
        let count = planned.len() as i64;
        let tasks = planned
            .into_iter()
            .zip(0..)
            .map(|((id, exchange, source), place)| {
                let offset = SPREAD * place / count;
                let recorder = recorder.clone();
                match source {
                    Source::Polled(requests) => tokio::spawn(poll(
                        Poller::new(exchange, statistics.clone(), requests, recorder.ban(id)),
                        recorder,
                        offset,
                    )),
                    Source::Socket => tokio::spawn(listen(exchange, recorder, offset)),
                }
            })
            .collect();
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

/// The next round `offset` ms into a minute: its slot, and how long until it.
pub(super) fn next_round(now: i64, offset: i64) -> (i64, Duration) {
    let slot = (now - offset).div_euclid(MINUTE) * MINUTE + MINUTE;
    let wait = slot + offset - now;
    (slot, Duration::from_millis(wait as u64))
}

/// What one round brought.
#[derive(Default)]
struct Outcome {
    rows: Vec<RoundRow>,
    failures: Vec<String>,
}

async fn store(recorder: &Recorder, exchange: &str, slot: i64, outcome: Outcome) {
    let Outcome { rows, failures } = outcome;
    if !rows.is_empty() {
        let round = Round {
            slot,
            exchange: exchange.to_string(),
            rows,
        };
        if let Err(error) = recorder.record(round).await {
            tracing::error!(exchange, %error, "a round was not stored");
        }
    }
    if !failures.is_empty() {
        let message = failures.join("; ");
        tracing::warn!(exchange, message, "a recorder round failed");
        // Fails only while the recorder stops.
        let _ = recorder.round_failed(exchange, message).await;
    }
}

async fn poll(mut poller: Poller, recorder: Recorder, offset: i64) {
    loop {
        let (slot, wait) = next_round(now_ms() as i64, offset);
        tokio::time::sleep(wait).await;
        let outcome = poller.round(slot).await;
        store(&recorder, poller.exchange.id(), slot, outcome).await;
    }
}

struct Polled {
    request: Request,
    /// The last answer. Between two of them the sweep's values join it.
    rows: Vec<RoundRow>,
    /// Where open interest is read one market at a time. It runs while held,
    /// and is held except during a ban.
    sweep: Option<(Sweep, Option<Hold>)>,
}

/// An exchange that is asked.
struct Poller {
    exchange: Arc<dyn MarketDataExchange>,
    statistics: MarketStatsCoordinator,
    requests: Vec<Polled>,
    /// It refused a request: asked half as often until then.
    slow_until: i64,
    /// It said how long not to ask.
    quiet_until: Instant,
    ban: Arc<Ban>,
}

impl Poller {
    fn new(
        exchange: Arc<dyn MarketDataExchange>,
        statistics: MarketStatsCoordinator,
        requests: Vec<Request>,
        ban: Arc<Ban>,
    ) -> Self {
        let requests = requests
            .into_iter()
            .map(|request| Polled {
                sweep: exchange
                    .market_stats_source()
                    .and_then(|source| source.open_interest_sweep(&request.params))
                    .map(|sweep| {
                        sweep.report_bans(ban.clone());
                        (sweep.clone(), Some(sweep.hold()))
                    }),
                rows: Vec::new(),
                request,
            })
            .collect();
        Self {
            exchange,
            statistics,
            requests,
            slow_until: i64::MIN,
            quiet_until: Instant::now(),
            ban,
        }
    }

    async fn round(&mut self, slot: i64) -> Outcome {
        let mut outcome = Outcome::default();
        let mut refused = false;
        let slow = slot < self.slow_until;
        for polled in &mut self.requests {
            let is_banned = self.ban.until().is_some();
            if let Some((sweep, hold)) = &mut polled.sweep {
                // A viewer's goes on.
                if is_banned {
                    *hold = None;
                } else if hold.is_none() {
                    *hold = Some(sweep.hold());
                }
            }
            let request = &polled.request;
            let mut answer = None;
            for params in std::iter::once(&request.params).chain(&request.also) {
                let observed = self
                    .statistics
                    .observed(&self.exchange, params, OBSERVED_AGE);
                if let Some(snapshot) = observed.await {
                    answer = Some(Ok(snapshot));
                    break;
                }
            }
            let may_ask = !is_banned && Instant::now() >= self.quiet_until;
            if answer.is_none()
                && may_ask
                && is_due(request.every, slow, polled.rows.is_empty(), slot)
            {
                answer = Some(fetch(&self.exchange, &request.params).await.map(Arc::new));
            }
            let answered = matches!(answer, Some(Ok(_)));
            let mut note = |message: &str| {
                let Some(refused) = refusal(message) else {
                    return false;
                };
                if refused.is_ban {
                    self.ban.banned(refused.retry_after);
                } else if let Some(wait) = refused.retry_after {
                    self.quiet_until = self.quiet_until.max(Instant::now() + wait);
                }
                true
            };
            match answer {
                Some(Ok(snapshot)) => {
                    polled.rows = snapshot
                        .rows
                        .iter()
                        .filter_map(RoundRow::from_stats)
                        .collect();
                    for failure in &snapshot.source_failures {
                        let is_refusal = note(&failure.message);
                        refused |= is_refusal;
                        // One market that did not answer is no failed round.
                        let of_sweep = polled
                            .sweep
                            .as_ref()
                            .is_some_and(|(sweep, _)| sweep.source() == failure.source);
                        if of_sweep && !is_refusal {
                            continue;
                        }
                        outcome
                            .failures
                            .push(format!("{}: {}", failure.source, failure.message));
                    }
                }
                Some(Err(error)) => {
                    refused |= note(&error.to_string())
                        || matches!(error, ExchangeError::UpstreamRateLimited(_));
                    outcome.failures.push(error.to_string());
                }
                None => {}
            }
            if let Some((sweep, _)) = &polled.sweep {
                for row in &mut polled.rows {
                    row.open_interest = sweep.reading(&row.identity.native_id).and_then(|r| {
                        let value = r.value?;
                        Some(Amount {
                            coins: value.open_interest_amount,
                            dollars: value.open_interest_value,
                            received_at: r.received_timestamp as i64,
                        })
                    });
                }
            } else if !answered {
                continue;
            }
            // The recorder leaves out what it has stored before, so between two
            // answers only new open interest counts.
            outcome.rows.extend(polled.rows.iter().cloned());
        }
        if let Some(until) = self.ban.until().filter(|_| outcome.failures.is_empty()) {
            let seconds = (until - Instant::now()).as_secs();
            let message = format!("shut this server out; not asked for {seconds} s");
            outcome.failures.push(message);
        }
        if refused {
            self.slow_until = slot + SLOW_FOR;
        }
        outcome
    }
}

/// `fresh`: nothing has been answered yet, so there is no rhythm to keep.
fn is_due(every: i64, slow: bool, fresh: bool, slot: i64) -> bool {
    let minute = slot / MINUTE;
    if slow {
        minute % (2 * every) == 0
    } else {
        fresh || minute % every == 0
    }
}

async fn fetch(
    exchange: &Arc<dyn MarketDataExchange>,
    params: &Value,
) -> Result<MarketStatsSourceSnapshot, ExchangeError> {
    let source = exchange
        .market_stats_source()
        .ok_or_else(|| ExchangeError::Internal("no statistics".into()))?;
    let answer = source.fetch_market_stats(FetchMarketStatsParams {
        params: params.clone(),
        open_interest_market_ids: Vec::new(),
        include_bulk: true,
    });
    tokio::time::timeout(ROUND_TIMEOUT, answer)
        .await
        .unwrap_or_else(|_| {
            let seconds = ROUND_TIMEOUT.as_secs();
            Err(ExchangeError::UpstreamConnection(format!(
                "no answer within {seconds} s"
            )))
        })
}

/// The newest values an exchange sent over its socket.
#[derive(Default)]
struct Newest {
    rows: Vec<MarketStatsRow>,
    places: HashMap<String, usize>,
}

impl Newest {
    /// Takes a new list of markets and keeps the values of those that stay.
    fn list(&mut self, markets: Vec<crate::models::UnifiedMarket>) {
        let mut known = std::mem::take(&mut self.places);
        let mut rows = std::mem::take(&mut self.rows);
        for market in markets {
            let Some(id) = market.identity.as_ref().map(|ids| ids.market_id.clone()) else {
                continue;
            };
            let fields = known.remove(&id).map_or_else(BTreeMap::new, |place| {
                std::mem::take(&mut rows[place].fields)
            });
            self.places.insert(id, self.rows.len());
            self.rows.push(MarketStatsRow { market, fields });
        }
    }

    fn update(&mut self, update: &StatisticsUpdate) {
        for row in &update.rows {
            if let Some(place) = self.places.get(&row.market_id) {
                let fields = &mut self.rows[*place].fields;
                for (name, field) in &row.fields {
                    fields.insert(*name, field.clone());
                }
            }
        }
    }
}

/// An exchange that sends its values by itself.
async fn listen(exchange: Arc<dyn MarketDataExchange>, recorder: Recorder, offset: i64) {
    let mut newest = Newest::default();
    let ban = recorder.ban(exchange.id());
    let mut listed_at = i64::MIN;
    let mut receiver: Option<RealtimeReceiver> = None;
    let mut subscribe_at = Instant::now();
    let mut trouble = None;
    loop {
        // Also at once after a start, so that the first values find a market.
        let now = now_ms() as i64;
        if listed_at.saturating_add(LIST_EVERY) <= now && ban.until().is_none() {
            let list = exchange.fetch_markets(FetchMarketsParams {
                params: json!({}),
                include_inactive: false,
            });
            match tokio::time::timeout(ROUND_TIMEOUT, list).await {
                Ok(Ok(catalog)) => {
                    newest.list(catalog.markets);
                    listed_at = now;
                }
                failed => {
                    // Try again with the next round.
                    let error = match failed {
                        Ok(Err(error)) => error.to_string(),
                        _ => "no answer in time".into(),
                    };
                    if let Some(refused) = refusal(&error).filter(|refused| refused.is_ban) {
                        ban.banned(refused.retry_after);
                    }
                    trouble = Some(format!("list of markets: {error}"));
                }
            }
        }
        let (slot, wait) = next_round(now_ms() as i64, offset);
        let round = Instant::now() + wait;
        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(round) => break,
                _ = tokio::time::sleep_until(subscribe_at), if receiver.is_none() => {
                    let subscribed = match exchange.market_stats_source() {
                        Some(source) => source.subscribe_market_stats().await,
                        None => Ok(None),
                    };
                    match subscribed {
                        Ok(Some(subscription)) => receiver = Some(subscription.receiver),
                        Ok(None) => trouble = Some("sends no statistics".into()),
                        Err(error) => trouble = Some(error.to_string()),
                    }
                    subscribe_at = Instant::now() + RESUBSCRIBE_AFTER;
                }
                update = next_update(&mut receiver), if receiver.is_some() => match update {
                    Ok(RealtimeUpdate::Statistics(update)) => {
                        newest.update(&update);
                        trouble = None;
                    }
                    Ok(RealtimeUpdate::Error(error)) => trouble = Some(error.to_string()),
                    // Later messages bring the values that were missed.
                    Ok(_) | Err(RecvError::Lagged(_)) => {}
                    Err(RecvError::Closed) => {
                        receiver = None;
                        trouble = Some("the socket was closed".into());
                    }
                },
            }
        }
        let outcome = Outcome {
            rows: newest
                .rows
                .iter()
                .filter_map(RoundRow::from_stats)
                .collect(),
            failures: trouble.iter().cloned().collect(),
        };
        store(&recorder, exchange.id(), slot, outcome).await;
    }
}

async fn next_update(receiver: &mut Option<RealtimeReceiver>) -> Result<RealtimeUpdate, RecvError> {
    match receiver {
        Some(receiver) => receiver.recv().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests;
