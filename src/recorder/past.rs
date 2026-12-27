//! The exchanges' own past: open interest, and prices where the same answer
//! has them, for the time before this server recorded and for its gaps.
//!
//! One task per exchange, slow and evenly paced, the largest markets first.
//! Each market is fetched backwards from now as far as the exchange keeps it
//! or [`sources`] says. After that, a market whose rounds had no open interest
//! for more than 10 minutes gets that gap fetched. How far each one got is in
//! the database, so a restart goes on from there. Values go into empty minutes
//! only, on 5-minute marks or full hours.

use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::Duration,
};

use futures_util::{stream::FuturesUnordered, StreamExt};
use serde_json::Value;
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant, MissedTickBehavior},
};

use super::{
    market::is_dollar, Field, Fill, Job, Recorder, Round, RoundRow, Store, StoreError, Unit, DAY,
    MINUTE,
};
use crate::{
    config::Config,
    exchanges::{
        budget::{refusal, Ban},
        registry::ExchangeRegistry,
        traits::MarketDataExchange,
    },
    models::{FetchMarketStatsParams, MarketStatsRow},
    proxy_cache::now_ms,
};

mod sources;
#[cfg(test)]
mod tests;

use sources::{Failure, Http, Sample, Source};

/// A shorter time without open interest is not fetched again.
const GAP: i64 = 10 * MINUTE;
const LIST_TIMEOUT: Duration = Duration::from_secs(50);
/// Until markets that failed are tried again, and a list that did.
const RETRY: Duration = Duration::from_secs(3_600);
const RETRY_LIST: Duration = Duration::from_secs(300);
/// So many failures in a row are the exchange's: the others wait too.
const FAILURES: u32 = 5;
/// The list of markets is taken anew this often. What is left to do is worked
/// out again with it.
const LIST_EVERY: Duration = Duration::from_secs(86_400);
/// This long without a value, and a market has nothing older.
const NOTHING_OLDER: i64 = 4 * DAY;

/// Gaps found but not fetched yet.
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS past_gap (
    market INTEGER NOT NULL,
    start INTEGER NOT NULL,   -- ms, inclusive
    until INTEGER NOT NULL,   -- ms, exclusive
    PRIMARY KEY (market, start)
) WITHOUT ROWID;
";

/// The running job. [`Past::stop`] it before the recorder.
pub struct Past {
    tasks: Vec<JoinHandle<()>>,
    idle: HashMap<&'static str, watch::Receiver<bool>>,
}

impl Past {
    /// Starts nothing unless this process has to do [`Job::Past`]. Call it
    /// before the rounds start, so that the gap before them is seen.
    pub fn start(recorder: &Recorder, registry: &ExchangeRegistry, config: &Config) -> Self {
        let mut tasks = Vec::new();
        let mut idle = HashMap::new();
        if recorder.runs(Job::Past) {
            for source in sources::all(config) {
                if crate::sources::is_off(source.id) {
                    continue;
                }
                let Some(exchange) = registry.get(source.id) else {
                    continue;
                };
                let fetcher = Fetcher::new(recorder.clone(), source);
                match fetcher.and_then(|fetcher| Ok((fetcher.newest()?, fetcher))) {
                    Ok((seen, fetcher)) => {
                        idle.insert(fetcher.source.id, fetcher.idle.subscribe());
                        tasks.push(tokio::spawn(fetcher.run(exchange, seen)));
                    }
                    Err(error) => tracing::error!(%error, "an exchange's past is not fetched"),
                }
            }
        }
        Self { tasks, idle }
    }

    /// Whether there is nothing to fetch from an exchange at the moment, for
    /// other work within the same limit. `None` if its past is not fetched
    /// here.
    pub fn idle(&self, exchange: &str) -> Option<watch::Receiver<bool>> {
        self.idle.get(exchange).cloned()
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

/// A market to fetch.
#[derive(Debug, Clone)]
struct Target {
    /// Its number in the recorder.
    id: u32,
    market_id: String,
    native_id: String,
    /// What its open interest is stored in.
    unit: Unit,
    /// Coins or dollars in a contract. Only read where the exchange counts
    /// contracts.
    contract_size: Option<f64>,
    /// Dollars traded in 24 hours.
    volume: f64,
}

/// What one flight does. Most sources take one market at a time.
#[derive(Debug, Clone)]
enum Task {
    Everything(Vec<Target>),
    Gap {
        targets: Vec<Target>,
        start: i64,
        until: i64,
    },
}

struct Fetcher {
    recorder: Recorder,
    store: Store,
    source: Source,
    http: Http,
    /// False until the first look at what there is to do.
    idle: watch::Sender<bool>,
}

impl Fetcher {
    fn new(recorder: Recorder, source: Source) -> Result<Self, StoreError> {
        let store = recorder.store(true)?;
        let ban = recorder.ban(source.id);
        let http = Http::new(&source, ban).map_err(|error| StoreError::Io(error.to_string()))?;
        Ok(Self {
            recorder,
            store,
            source,
            http,
            idle: watch::Sender::new(false),
        })
    }

    /// The last round with open interest, by market.
    fn newest(&self) -> Result<Vec<i64>, StoreError> {
        let recorded = self.recorder.recorded()?;
        let newest = recorded.live.read().open_interest_at.clone();
        Ok(newest)
    }

    /// `seen` is what [`Fetcher::newest`] said before this process recorded. A
    /// later round more than `GAP` away shows a gap.
    async fn run(self, exchange: Arc<dyn MarketDataExchange>, mut seen: Vec<i64>) {
        let ban = self.recorder.ban(self.source.id);
        loop {
            ban.over().await;
            match self.list(&*exchange).await {
                Ok(targets) => {
                    let day = tokio::time::timeout(LIST_EVERY, self.work(targets, &mut seen)).await;
                    if let Ok(Err(error)) = day {
                        tracing::error!(exchange = self.source.id, %error, "fetching the past stopped");
                        tokio::time::sleep(RETRY).await;
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        exchange = self.source.id,
                        error,
                        "no markets to fetch the past of"
                    );
                    tokio::time::sleep(RETRY_LIST).await;
                }
            }
        }
    }

    /// The exchange's markets, the largest first. Its answer is a round as
    /// well: without one the recorder does not know the markets.
    async fn list(&self, exchange: &dyn MarketDataExchange) -> Result<Vec<Target>, String> {
        let ban = self.recorder.ban(self.source.id);
        let mut rows = Vec::new();
        let mut sizes = Vec::new();
        for params in &self.source.lists {
            for row in statistics(exchange, params, &ban).await? {
                if let Some(recorded) = RoundRow::from_stats(&row) {
                    rows.push(recorded);
                    sizes.push(row.market.contract_size);
                }
            }
        }
        if rows.is_empty() {
            return Err("an empty list".into());
        }
        if !self.recorder.inner.follows {
            let round = Round {
                slot: now_ms() as i64 / MINUTE * MINUTE,
                exchange: self.source.id.into(),
                rows: rows.clone(),
            };
            self.recorder
                .record(round)
                .await
                .map_err(|e| e.to_string())?;
        }
        let mut targets: Vec<_> = rows
            .into_iter()
            .zip(sizes)
            .filter_map(|(row, contract_size)| {
                let market = self.recorder.market(&row.identity.market_id)?;
                let volume = row.volume.and_then(|volume| {
                    let coins = volume.coins.zip(row.mark);
                    volume
                        .dollars
                        .or_else(|| coins.map(|(coins, mark)| coins * mark.value))
                });
                let ids = &row.identity;
                let settles_in_coin = ids.settle.as_deref().is_some_and(|s| !is_dollar(s));
                Some(Target {
                    id: market.id,
                    unit: market.oi_unit.unwrap_or({
                        if is_dollar(&ids.quote) && settles_in_coin {
                            Unit::Dollars
                        } else {
                            Unit::Coins
                        }
                    }),
                    market_id: row.identity.market_id,
                    native_id: row.identity.native_id,
                    contract_size,
                    volume: volume.unwrap_or(0.0),
                })
            })
            .collect();
        targets.sort_by(|a, b| b.volume.total_cmp(&a.volume));
        Ok(targets)
    }

    /// Does what there is to do, and then watches for gaps. Ends only when the
    /// database fails.
    async fn work(&self, targets: Vec<Target>, seen: &mut Vec<i64>) -> Result<(), StoreError> {
        self.store.create(SCHEMA).await?;
        let mut queue = self.unfinished(&targets).await?;
        let mut busy = !queue.is_empty();
        if busy {
            tracing::info!(
                exchange = self.source.id,
                markets = targets.len(),
                "fetching the past"
            );
        }
        let mut failed: Vec<Task> = Vec::new();
        let mut in_a_row = 0;
        let mut retry_at = Instant::now();
        let mut check = tokio::time::interval(Duration::from_secs(60));
        check.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut flights = FuturesUnordered::new();
        loop {
            while flights.len() < self.source.flights {
                let Some(task) = queue.pop_front() else {
                    break;
                };
                flights.push(async move {
                    let outcome = self.fetch(&task).await;
                    (task, outcome)
                });
            }
            let is_idle = queue.is_empty() && flights.is_empty();
            self.idle.send_replace(is_idle);
            if busy && is_idle {
                busy = false;
                tracing::info!(
                    exchange = self.source.id,
                    failed = failed.len(),
                    "fetched the past"
                );
            }
            tokio::select! {
                Some((task, outcome)) = flights.next() => match outcome {
                    Ok(()) => in_a_row = 0,
                    Err(Failure::Rejected(message)) => {
                        tracing::warn!(
                            exchange = self.source.id,
                            market = task.name(),
                            message,
                            "no past for a market"
                        );
                    }
                    Err(Failure::Trouble(message)) => {
                        tracing::warn!(
                            exchange = self.source.id,
                            market = task.name(),
                            message,
                            "a market's past has to wait"
                        );
                        failed.push(task);
                        in_a_row += 1;
                        if in_a_row >= FAILURES {
                            failed.extend(queue.drain(..));
                        }
                        retry_at = Instant::now() + RETRY;
                    }
                },
                _ = check.tick() => {
                    let gaps = self.new_gaps(&targets, seen).await?;
                    busy |= !gaps.is_empty();
                    for gap in gaps.into_iter().rev() {
                        queue.push_front(gap);
                    }
                }
                _ = tokio::time::sleep_until(retry_at), if is_idle && !failed.is_empty() => {
                    in_a_row = 0;
                    busy = true;
                    queue.extend(failed.drain(..));
                }
            }
        }
    }

    /// Gaps an earlier process left, then the markets it had begun, then the
    /// others.
    async fn unfinished(&self, targets: &[Target]) -> Result<VecDeque<Task>, StoreError> {
        let gaps: Vec<(u32, i64, i64)> = self
            .store
            .read(|db| {
                db.prepare("SELECT market, start, until FROM past_gap")?
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
                    .collect()
            })
            .await?;
        let mut spans: Vec<_> = gaps
            .iter()
            .map(|(_, start, until)| (*start, *until))
            .collect();
        spans.sort_unstable();
        spans.dedup();
        let mut queue = VecDeque::new();
        for (start, until) in spans.into_iter().rev() {
            let of_span: Vec<_> = targets
                .iter()
                .filter(|target| gaps.contains(&(target.id, start, until)))
                .cloned()
                .collect();
            queue.extend(self.gap_tasks(&of_span, start, until));
        }

        let reached = self.reached().await?;
        let floor = self.source.floor(now_ms() as i64);
        let (mut begun, mut fresh) = (Vec::new(), Vec::new());
        for target in targets {
            match reached.get(&target.market_id) {
                Some((_, true)) => {}
                Some((reached, false)) if *reached <= floor => {}
                Some((reached, false)) => begun.push((*reached, target.clone())),
                None => fresh.push(target.clone()),
            }
        }
        // Markets of one request go back together.
        begun.sort_by_key(|(reached, _)| *reached);
        let begun: Vec<_> = begun.into_iter().map(|(_, target)| target).collect();
        for targets in [begun, fresh] {
            let batches = targets.chunks(self.source.batch);
            queue.extend(batches.map(|batch| Task::Everything(batch.to_vec())));
        }
        Ok(queue)
    }

    /// By market id: everything since then was asked for, and whether there is
    /// nothing older.
    async fn reached(&self) -> Result<HashMap<String, (i64, bool)>, StoreError> {
        let noted = self
            .recorder
            .backfills(self.source.id, Field::OpenInterest)
            .await?;
        Ok(noted
            .into_iter()
            .filter_map(|(id, noted)| Some((id, (noted.reached?, noted.done))))
            .collect())
    }

    fn gap_tasks(&self, targets: &[Target], start: i64, until: i64) -> Vec<Task> {
        targets
            .chunks(self.source.batch)
            .map(|batch| Task::Gap {
                targets: batch.to_vec(),
                start,
                until,
            })
            .collect()
    }

    /// Compares the newest rounds with those of the last look, and notes every
    /// gap between them before anything is asked.
    async fn new_gaps(
        &self,
        targets: &[Target],
        seen: &mut Vec<i64>,
    ) -> Result<Vec<Task>, StoreError> {
        let mut gaps: Vec<(i64, i64, Target)> = Vec::new();
        {
            let recorded = self.recorder.recorded()?;
            let live = recorded.live.read();
            seen.resize(live.open_interest_at.len().max(seen.len()), 0);
            for target in targets {
                let id = target.id as usize;
                let Some(newest) = live.open_interest_at.get(id).copied() else {
                    continue;
                };
                let before = seen[id];
                let start = before + MINUTE;
                // An hourly past has nothing for a gap between two full hours.
                let step = self.source.step(newest, now_ms() as i64);
                let has_mark = (newest - 1).div_euclid(step) * step >= start;
                if before > 0 && newest - before > GAP && has_mark {
                    gaps.push((start, newest, target.clone()));
                } else {
                    seen[id] = newest;
                }
            }
        }
        if gaps.is_empty() {
            return Ok(Vec::new());
        }
        let rows: Vec<_> = gaps
            .iter()
            .map(|(start, until, t)| (t.id, *start, *until))
            .collect();
        // A market not begun yet gets everything up to now with the rest.
        let noted = self
            .store
            .write(move |db| {
                let mut insert = db.prepare_cached(
                    "INSERT OR REPLACE INTO past_gap (market, start, until)
                     SELECT ?1, ?2, ?3 WHERE EXISTS (
                         SELECT 1 FROM backfill
                         WHERE market = ?1 AND field = ?4 AND reached IS NOT NULL)",
                )?;
                rows.iter()
                    .map(|(market, start, until)| {
                        let field = Field::OpenInterest as u8;
                        Ok(insert.execute((market, start, until, field))? > 0)
                    })
                    .collect::<rusqlite::Result<Vec<bool>>>()
            })
            .await?;
        // Not before: a gap that could not be noted is found again.
        for (_, until, target) in &gaps {
            seen[target.id as usize] = *until;
        }
        let mut spans: Vec<((i64, i64), Vec<Target>)> = Vec::new();
        for ((start, until, target), _) in gaps.into_iter().zip(noted).filter(|(_, noted)| *noted) {
            match spans.iter_mut().find(|(span, _)| *span == (start, until)) {
                Some((_, targets)) => targets.push(target),
                None => spans.push(((start, until), vec![target])),
            }
        }
        Ok(spans
            .into_iter()
            .flat_map(|((start, until), targets)| {
                tracing::info!(
                    exchange = self.source.id,
                    markets = targets.len(),
                    minutes = (until - start) / MINUTE,
                    "fetching a gap"
                );
                self.gap_tasks(&targets, start, until)
            })
            .collect())
    }

    async fn fetch(&self, task: &Task) -> Result<(), Failure> {
        match task {
            Task::Everything(targets) => {
                // Read again: an earlier try may have got further.
                let reached = self.reached().await?;
                let until = targets
                    .iter()
                    .map(|target| reached.get(&target.market_id).map(|(reached, _)| *reached))
                    .try_fold(i64::MIN, |newest, reached| Some(newest.max(reached?)));
                let until = until.unwrap_or_else(|| now_ms() as i64 + 1);
                self.walk(targets, None, until).await
            }
            Task::Gap {
                targets,
                start,
                until,
            } => {
                self.walk(targets, Some(*start), *until).await?;
                let ids: Vec<_> = targets.iter().map(|target| target.id).collect();
                let start = *start;
                self.store
                    .write(move |db| {
                        ids.iter().try_for_each(|id| {
                            db.execute(
                                "DELETE FROM past_gap WHERE market = ?1 AND start = ?2",
                                (id, start),
                            )
                            .map(|_| ())
                        })
                    })
                    .await?;
                Ok(())
            }
        }
    }

    /// Goes back from `until`, page by page, to the start of a gap. Without
    /// one, as far as there is something, and notes after each page how far it
    /// got.
    async fn walk(
        &self,
        targets: &[Target],
        gap: Option<i64>,
        mut until: i64,
    ) -> Result<(), Failure> {
        let mut empty_from = until;
        loop {
            let now = now_ms() as i64;
            let floor = self.source.floor(now).max(gap.unwrap_or(i64::MIN));
            if until <= floor {
                return Ok(());
            }
            let page = self
                .source
                .page(&self.http, targets, floor, until, now)
                .await?;
            // One that brought nothing new would be asked for again for ever.
            let reached = page.reached.min(until - 1);
            for (target, mut samples) in targets.iter().zip(page.samples) {
                samples.retain(|sample| (reached..until).contains(&sample.time));
                if !samples.is_empty() {
                    empty_from = reached;
                }
                self.fill(target, &samples).await?;
            }
            if gap.is_none() {
                let done = empty_from - reached >= NOTHING_OLDER;
                for target in targets {
                    self.recorder
                        .note_backfill(&target.market_id, Field::OpenInterest, reached, done)
                        .await?;
                }
                if done {
                    return Ok(());
                }
            }
            until = reached;
        }
    }

    async fn fill(&self, target: &Target, samples: &[Sample]) -> Result<(), StoreError> {
        type Pick = fn(&Sample) -> Option<f64>;
        let fields: [(Field, Option<Unit>, Pick); 3] = [
            (Field::OpenInterest, Some(target.unit), |s| s.open_interest),
            (Field::Mark, None, |s| s.mark),
            (Field::Index, None, |s| s.index),
        ];
        for (field, unit, pick) in fields {
            let points: Vec<_> = samples
                .iter()
                .filter_map(|sample| Some((sample.time, pick(sample)?)))
                .collect();
            if points.is_empty() {
                continue;
            }
            self.recorder
                .fill(Fill {
                    market_id: target.market_id.clone(),
                    field,
                    unit,
                    points,
                })
                .await?;
        }
        Ok(())
    }
}

impl Task {
    /// Of the first market, for the log.
    fn name(&self) -> &str {
        let (Self::Everything(targets) | Self::Gap { targets, .. }) = self;
        targets.first().map_or("", |target| &target.native_id)
    }
}

async fn statistics(
    exchange: &dyn MarketDataExchange,
    params: &Value,
    ban: &Ban,
) -> Result<Vec<MarketStatsRow>, String> {
    let source = exchange
        .market_stats_source()
        .ok_or("the exchange has no statistics")?;
    let answer = source.fetch_market_stats(FetchMarketStatsParams {
        params: params.clone(),
        open_interest_market_ids: Vec::new(),
        include_bulk: true,
    });
    let note = |message: &str| {
        if let Some(refused) = refusal(message).filter(|refused| refused.is_ban) {
            ban.banned(refused.retry_after);
        }
    };
    match tokio::time::timeout(LIST_TIMEOUT, answer).await {
        Ok(Ok(snapshot)) => {
            snapshot
                .source_failures
                .iter()
                .for_each(|failure| note(&failure.message));
            Ok(snapshot.rows)
        }
        Ok(Err(error)) => {
            let message = error.to_string();
            note(&message);
            Err(message)
        }
        Err(_) => Err("no answer in time".into()),
    }
}
