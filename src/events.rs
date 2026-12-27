//! What is dated: economic releases, the Fed's meetings, exchanges' notices,
//! networks' upgrades, votes, large mints and burns. `GET /v1/events`.
//!
//! Every source ([`sources`]) is read on its own timer from start to shutdown,
//! so that a new event is seen with nobody connected, and only with
//! `EVENTS=1`: production and the test server spend the same limits. Requests
//! are answered from memory. With a recorder ([`crate::recorder`]) the events
//! outlive a restart; without one the sources fill the list again.
//!
//! The Fed's next decision has the [`odds`] a prediction market trades at.
//!
//! # To hand in events from another module
//!
//! Who watches an exchange's status, or its deposits, polls by itself and tells
//! [`Events::hand_in`] after every poll, a poll without a change included:
//!
//! ```ignore
//! const STATUS: Source = Source {
//!     id: "kucoin",            // the app opens links on this source's sites
//!     part: "status",          // apart from its notices
//!     name: "KuCoin",
//!     url: "https://www.kucoin.com",
//!     every: Duration::from_secs(60),
//!     reach: Reach::Changes,   // each record happened just now
//! };
//! events.hand_in(STATUS, Ok(changes)).await;   // or Err: the source is stale
//! ```
//!
//! A change is a [`Record`] of the kind `status` or `transfer` with `at` as the
//! time it was seen, and an id of its own (`kucoin:status:1798345000000`): the
//! same id again is an update of the same event. Nothing happens while events
//! are switched off ([`Events::is_on`]).

use std::{sync::Arc, time::Duration};

use parking_lot::Mutex;
use tokio::task::JoinHandle;

use crate::{
    exchanges::registry::ExchangeRegistry,
    hyperliquid::{info::InfoError, outcomes::OutcomesService},
    proxy_cache::now_ms,
    recorder::{Recorder, Store, StoreError},
    sources as switched,
};

mod odds;
pub mod record;
mod routes;
pub mod sources;
mod store;
mod time;

pub use routes::router;

use record::{Kind, Record};
use sources::{bls::Figures, Reader, Source, SourceError};
use store::{Board, Changes};

/// Waits after failed reads: this, then twice as long each time, up to the
/// source's own interval or [`MOST_BACKOFF`].
const BACKOFF: Duration = Duration::from_secs(30);
const MOST_BACKOFF: Duration = Duration::from_secs(1_800);
const MINUTE_MS: u64 = 60_000;
/// Minutes after a release at which its figures are asked for.
const ASK_AFTER: [u64; 4] = [1, 3, 10, 30];
/// A schedule may move, so nobody sleeps through a whole day.
const LONGEST_SLEEP: Duration = Duration::from_secs(6 * 3600);
/// For the figures at the start: 25 questions a day are allowed.
const FIGURES_RETRY: Duration = Duration::from_secs(3600);

/// What is read.
#[derive(Default)]
pub struct Readers {
    pub readers: Vec<Box<dyn Reader>>,
    /// Fills the releases of the CPI and of the jobs report.
    pub figures: Option<Figures>,
    /// Has a market on the Fed's next decision.
    pub outcomes: Option<OutcomesService>,
}

struct Inner {
    on: bool,
    board: Mutex<Board>,
    odds: Mutex<Option<odds::Market>>,
    store: Option<Store>,
    /// Held while a change goes into memory and the database, so that both
    /// have the changes in one order.
    turn: tokio::sync::Mutex<()>,
    jobs: Mutex<Vec<JoinHandle<()>>>,
    recorder: Recorder,
    registry: Arc<ExchangeRegistry>,
}

#[derive(Clone)]
pub struct Events {
    inner: Arc<Inner>,
}

impl Events {
    /// Reads every source if `EVENTS=1`. The database is the recorder's, so
    /// end this before it.
    pub async fn from_env(
        recorder: &Recorder,
        registry: Arc<ExchangeRegistry>,
        outcomes: &OutcomesService,
    ) -> Result<Self, SourceError> {
        let on = std::env::var("EVENTS").unwrap_or_default();
        let readers = match on.trim() {
            "1" => Some(Readers {
                readers: sources::all()?,
                figures: Some(Figures::from_env()?),
                outcomes: Some(outcomes.clone()),
            }),
            "" | "0" => None,
            other => {
                let message = format!("invalid EVENTS value: {other}");
                return Err(SourceError::Setting(message));
            }
        };
        Ok(Self::start(readers, recorder, registry).await)
    }

    /// `None`: switched off.
    pub async fn start(
        readers: Option<Readers>,
        recorder: &Recorder,
        registry: Arc<ExchangeRegistry>,
    ) -> Self {
        let on = readers.is_some();
        let store = match recorder.store(true) {
            Ok(store) if on => Some(store),
            _ => None,
        };
        let mut board = Board::default();
        if let Some(store) = &store {
            let ready = async {
                if store.writes() {
                    store::create(store).await?;
                }
                let mut board = Board::load(store).await?;
                board.leave_out(switched::is_off);
                Ok::<_, StoreError>(board)
            };
            match ready.await {
                Ok(loaded) => board = loaded,
                Err(error) => tracing::error!(%error, "the events of earlier runs are not read"),
            }
        }
        let Readers {
            readers,
            figures,
            outcomes,
        } = readers.unwrap_or_default();
        let is_off = |source: &Source| switched::is_off(source.id);
        let readers = readers.into_iter().filter(|r| !is_off(&r.source()));
        let readers: Vec<_> = readers.collect();
        for reader in &readers {
            board.expect(reader.source());
        }
        let events = Self {
            inner: Arc::new(Inner {
                on,
                board: Mutex::new(board),
                odds: Mutex::default(),
                store: store.filter(Store::writes),
                turn: tokio::sync::Mutex::default(),
                jobs: Mutex::default(),
                recorder: recorder.clone(),
                registry,
            }),
        };
        let mut jobs: Vec<_> = readers
            .into_iter()
            .map(|reader| tokio::spawn(events.clone().follow(reader)))
            .collect();
        if let Some(figures) = figures.filter(|_| !switched::is_off("bls")) {
            jobs.push(tokio::spawn(events.clone().follow_figures(figures)));
        }
        if let Some(outcomes) = outcomes {
            jobs.push(tokio::spawn(events.clone().follow_odds(outcomes)));
        }
        *events.inner.jobs.lock() = jobs;
        events
    }

    /// Ends the timers. What was read is in the database by then.
    pub async fn stop(&self) {
        let _turn = self.inner.turn.lock().await;
        for job in self.inner.jobs.lock().drain(..) {
            job.abort();
        }
    }

    pub fn is_on(&self) -> bool {
        self.inner.on
    }

    /// Takes what a source said, or that it said nothing. See the module's
    /// head for who may call it.
    pub async fn hand_in(&self, source: Source, read: Result<Vec<Record>, SourceError>) {
        if self.is_on() && !switched::is_off(source.id) {
            self.change(|board, now| board.take(source, read, now))
                .await;
        }
    }

    async fn change(&self, change: impl FnOnce(&mut Board, u64) -> Changes) {
        let _turn = self.inner.turn.lock().await;
        let changes = change(&mut self.inner.board.lock(), now_ms());
        let Some(store) = self.inner.store.as_ref().filter(|_| !changes.is_empty()) else {
            return;
        };
        if let Err(error) = changes.write(store).await {
            tracing::error!(%error, "events are not stored");
        }
    }

    async fn follow(self, reader: Box<dyn Reader>) {
        let source = reader.source();
        let mut failures = 0;
        loop {
            let read = reader.read().await;
            let wait = match &read {
                Ok(_) => {
                    failures = 0;
                    source.every
                }
                Err(error) => {
                    let (id, part) = (source.id, source.part);
                    tracing::warn!(%error, source = id, part, "events not read");
                    let asked = match error {
                        SourceError::RateLimited { retry_after } => *retry_after,
                        _ => None,
                    };
                    let backoff = BACKOFF.saturating_mul(1 << failures.min(10));
                    failures += 1;
                    let most = source.every.min(MOST_BACKOFF).max(BACKOFF);
                    backoff.min(most).max(asked.unwrap_or_default())
                }
            };
            self.hand_in(source, read).await;
            tokio::time::sleep(wait).await;
        }
    }

    async fn follow_odds(self, outcomes: OutcomesService) {
        loop {
            match odds::read(&outcomes).await {
                Ok(market) => *self.inner.odds.lock() = market,
                Err(InfoError::SourceOff) => return,
                // The last ones are shown until they are too old.
                Err(error) => tracing::warn!(%error, "no odds of the Fed's decision"),
            }
            tokio::time::sleep(odds::EVERY).await;
        }
    }

    async fn follow_figures(self, figures: Figures) {
        // They belong to dates, which another job reads.
        while !self.has_releases() {
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        while !self.ask(&figures).await {
            tokio::time::sleep(FIGURES_RETRY).await;
        }
        let mut asked_at = now_ms();
        loop {
            let next = self.next_question(asked_at);
            let wait = Duration::from_millis(next.saturating_sub(now_ms()));
            if wait > LONGEST_SLEEP {
                tokio::time::sleep(LONGEST_SLEEP).await;
                continue;
            }
            tokio::time::sleep(wait).await;
            asked_at = next;
            self.ask(&figures).await;
        }
    }

    async fn ask(&self, figures: &Figures) -> bool {
        match figures.read().await {
            Ok(figures) => {
                self.change(|board, now| board.fill(figures, now)).await;
                true
            }
            Err(error) => {
                tracing::warn!(%error, "no figures from the BLS");
                false
            }
        }
    }

    fn has_releases(&self) -> bool {
        let board = self.inner.board.lock();
        let mut events = board.events();
        events.any(|event| event.record.source == "bls")
    }

    /// When the figures are worth asking for again: some minutes after the
    /// next release, or after one that has none yet.
    fn next_question(&self, asked_at: u64) -> u64 {
        let board = self.inner.board.lock();
        let releases = board.events().filter(|event| {
            let record = &event.record;
            let topic = record.topic.as_deref();
            let is_there = |values: &Vec<record::Figure>| values.iter().any(|f| f.actual.is_some());
            record.source == "bls"
                && record.kind == Kind::Release
                && matches!(topic, Some("cpi" | "jobs"))
                && !event.values.as_ref().is_some_and(is_there)
        });
        let times = releases.filter_map(|event| event.record.at).flat_map(|at| {
            let after = ASK_AFTER.map(|minutes| at + minutes * MINUTE_MS);
            after.into_iter().find(|time| *time > asked_at)
        });
        times.min().unwrap_or(u64::MAX)
    }
}
