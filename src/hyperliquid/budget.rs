//! What this process spends of Hyperliquid's limits, which count by IP address:
//! 1,200 weight a minute for requests, and 10 connections.
//!
//! - What a viewer waits for is counted with [`Budget::viewer`], never refused.
//! - Background work calls [`Budget::ask`] before each request and sends it only
//!   when that returns `Ok`. It leaves viewers a part of the weight, and the
//!   first minute after a start.
//! - Big one-time loads (a past that is fetched once) call [`Budget::ask_once`].
//!   They come last: they have a smaller share and stand back while other
//!   background work is waiting.
//!
//! Whoever gets a 429 reports it with [`Budget::rate_limited`]. Calls through
//! CCXT are counted and reported where they start (`venues/hyperliquid/spending.rs`),
//! so background work that sends its request through CCXT (`fetch_ohlcv`) hands
//! its entry over with [`Spent::for_ccxt`], or it would be counted twice.
//!
//! ```ignore
//! match budget().ask("census", weight("clearinghouseState", 0)) {
//!     Ok(_) => { /* send the request */ }
//!     Err(refused) => { /* wait for refused.retry_after */ }
//! }
//! ```

use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, LazyLock},
    time::Duration,
};

use parking_lot::Mutex;
use tokio::time::Instant;
use tracing::{info, warn};

const WINDOW: Duration = Duration::from_secs(60);
const DEFAULT_WEIGHT: u32 = 1_000;
const DEFAULT_CONNECTIONS: usize = 7;
/// Of the whole, in percent: how far background work may fill a minute. What
/// viewers ask for comes on top of it, a catalog load alone is about 300.
const BACKGROUND_PERCENT: u32 = 70;
/// Most that one-time loads may take of a minute; also never more than half of
/// the whole.
const ONCE_WEIGHT: u32 = 240;
const FIRST_PAUSE: Duration = Duration::from_secs(60);
const LONGEST_PAUSE: Duration = Duration::from_secs(600);
/// Beyond the time at which refused work may try again: how long one-time loads
/// leave it the room.
const HEAD_START: Duration = Duration::from_secs(5);
/// Sockets kept free for Ferris itself: the perpetuals' values ([`super::contexts`])
/// and the trades the census reads.
const OWN_SOCKETS: usize = 2;
const REPORT_EVERY: Duration = Duration::from_secs(600);

/// The one of this process.
pub fn budget() -> &'static Budget {
    static BUDGET: LazyLock<Budget> = LazyLock::new(|| Budget::new(Limits::default()));
    &BUDGET
}

/// Weight of an `info` request that brings `rows` rows. Hyperliquid charges
/// extra for the rows of some types.
pub fn weight(kind: &str, rows: usize) -> u32 {
    let base = match kind {
        "l2Book"
        | "allMids"
        | "clearinghouseState"
        | "orderStatus"
        | "spotClearinghouseState"
        | "exchangeStatus" => 2,
        "userRole" => 60,
        _ => 20,
    };
    let per = match kind {
        "candleSnapshot" => 60,
        "recentTrades"
        | "historicalOrders"
        | "userFills"
        | "userFillsByTime"
        | "fundingHistory"
        | "userFunding"
        | "nonUserFundingUpdates"
        | "twapHistory"
        | "userTwapSliceFills"
        | "userTwapSliceFillsByTime"
        | "delegatorHistory"
        | "delegatorRewards"
        | "validatorStats" => 20,
        _ => return base,
    };
    base + rows.div_ceil(per) as u32
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Weight this process may spend in 60 seconds.
    pub weight: u32,
    /// Connections it may hold, its own sockets included.
    pub connections: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            weight: DEFAULT_WEIGHT,
            connections: DEFAULT_CONNECTIONS,
        }
    }
}

impl Limits {
    pub fn from_env() -> anyhow::Result<Self> {
        Self::parse(|name| std::env::var(name).ok())
    }

    fn parse(setting: impl Fn(&str) -> Option<String>) -> anyhow::Result<Self> {
        let mut limits = Self::default();
        if let Some(value) = setting("HYPERLIQUID_WEIGHT") {
            limits.weight = value
                .trim()
                .parse()
                .ok()
                .filter(|weight| (1..=1_200).contains(weight))
                .ok_or_else(|| {
                    anyhow::anyhow!("HYPERLIQUID_WEIGHT must be 1 to 1200, not {value}")
                })?;
        }
        if let Some(value) = setting("HYPERLIQUID_CONNECTIONS") {
            limits.connections = value
                .trim()
                .parse()
                .ok()
                .filter(|connections| (OWN_SOCKETS + 1..=10).contains(connections))
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "HYPERLIQUID_CONNECTIONS must be {} to 10, not {value}",
                        OWN_SOCKETS + 1
                    )
                })?;
        }
        Ok(limits)
    }
}

/// Why background work may not send a request now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Refused {
    /// When to ask again; `None` if a request of this weight can never pass.
    pub retry_after: Option<Duration>,
}

/// A cheap handle; clones share the account.
#[derive(Clone)]
pub struct Budget {
    state: Arc<Mutex<State>>,
}

struct State {
    limits: Limits,
    /// Oldest first; older than [`WINDOW`] is dropped.
    recent: VecDeque<Entry>,
    next_id: u64,
    /// By kind of request since the start.
    totals: BTreeMap<&'static str, Spending>,
    /// Entries of background work that wait for the CCXT call they are for, by
    /// the kind of its request.
    handed_over: Vec<(&'static str, u64)>,
    reported_at: Instant,
    pause: Duration,
    paused_until: Option<Instant>,
    /// One-time loads stand back until then for refused background work.
    reserved_until: Option<Instant>,
    /// Own sockets in use beside that of [`super::contexts`].
    sockets: usize,
}

struct Entry {
    id: u64,
    at: Instant,
    kind: &'static str,
    weight: u32,
    requests: u32,
    once: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Spending {
    pub requests: u64,
    pub weight: u64,
}

/// One entry of the account. Drop it, or correct it once the reply shows what
/// the request really cost.
#[must_use = "correct the weight, or drop it on purpose"]
pub struct Spent {
    state: Arc<Mutex<State>>,
    id: u64,
}

impl Spent {
    /// The request goes through CCXT: its next call of `request` ("candleSnapshot")
    /// takes this entry instead of making one. Call it right before.
    pub fn for_ccxt(self, request: &'static str) {
        self.state.lock().handed_over.push((request, self.id));
    }

    pub fn correct(&self, weight: u32) {
        self.change(|entry| entry.weight = weight);
    }

    /// For an entry that stands for several requests of the same weight.
    pub(crate) fn correct_requests(&self, requests: u32) {
        self.change(|entry| {
            entry.weight = entry.weight / entry.requests.max(1) * requests;
            entry.requests = requests;
        });
    }

    fn change(&self, change: impl FnOnce(&mut Entry)) {
        let mut state = self.state.lock();
        let state = &mut *state;
        // Gone after a minute: too late to matter to the limit.
        let Some(entry) = state.recent.iter_mut().find(|entry| entry.id == self.id) else {
            return;
        };
        let (requests, weight) = (entry.requests, entry.weight);
        change(entry);
        let total = state.totals.get_mut(entry.kind).expect("counted entry");
        total.requests = total.requests - u64::from(requests) + u64::from(entry.requests);
        total.weight = total.weight - u64::from(weight) + u64::from(entry.weight);
    }
}

/// A place for an own socket, free again when dropped.
pub struct Socket {
    state: Arc<Mutex<State>>,
}

impl Drop for Socket {
    fn drop(&mut self) {
        self.state.lock().sockets -= 1;
    }
}

impl Budget {
    pub fn new(limits: Limits) -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                limits,
                recent: VecDeque::new(),
                next_id: 0,
                totals: BTreeMap::new(),
                handed_over: Vec::new(),
                reported_at: Instant::now(),
                pause: FIRST_PAUSE,
                paused_until: None,
                reserved_until: None,
                sockets: 0,
            })),
        }
    }

    /// Sets what this process may spend, when it starts. The one before it may
    /// have spent the whole of the same minute, so background work waits until
    /// that is over.
    pub fn start(&self, limits: Limits) {
        let mut state = self.state.lock();
        state.limits = limits;
        state.paused_until = Some(Instant::now() + WINDOW);
    }

    pub fn limits(&self) -> Limits {
        self.state.lock().limits
    }

    /// Count a request a viewer waits for. `kind` is its `type`.
    pub fn viewer(&self, kind: &'static str, weight: u32) -> Spent {
        self.viewer_requests(kind, weight, 1)
    }

    /// Ask for something a viewer waits for that nothing else paces. Refused
    /// only while this process has spent all it may.
    pub fn ask_for_viewer(&self, kind: &'static str, weight: u32) -> Result<Spent, Refused> {
        let mut state = self.state.lock();
        let now = Instant::now();
        state.forget(now);
        match state.room_after(state.limits.weight, weight, now, |_| true) {
            Some(refused) => Err(refused),
            None => Ok(self.spend(&mut state, kind, weight, 1, false)),
        }
    }

    /// Count a CCXT call: for a viewer, or for the background work that handed
    /// its entry over.
    pub(crate) fn ccxt(&self, kind: &'static str, weight: u32) -> Spent {
        let mut state = self.state.lock();
        state.forget(Instant::now());
        let waiting = state.handed_over.iter().position(|(of, _)| *of == kind);
        match waiting {
            Some(place) => Spent {
                state: Arc::clone(&self.state),
                id: state.handed_over.remove(place).1,
            },
            None => self.spend(&mut state, kind, weight, 1, false),
        }
    }

    /// Count `requests` alike, of `weight` each.
    pub(crate) fn viewer_requests(&self, kind: &'static str, weight: u32, requests: u32) -> Spent {
        self.spend(&mut self.state.lock(), kind, weight, requests, false)
    }

    /// Ask to send a request for background work, and count it if it may go.
    /// `kind` names the job, for [`Self::last_minute_of`].
    pub fn ask(&self, kind: &'static str, weight: u32) -> Result<Spent, Refused> {
        let mut state = self.state.lock();
        let now = Instant::now();
        state.forget(now);
        if let Some(refused) = state.refusal(weight, now) {
            if let Some(wait) = refused.retry_after {
                state.reserved_until = state.reserved_until.max(Some(now + wait + HEAD_START));
            }
            return Err(refused);
        }
        Ok(self.spend(&mut state, kind, weight, 1, false))
    }

    /// [`Self::ask`] for a big load that is made once. Keep its requests small:
    /// one heavier than 240, or than half of `HYPERLIQUID_WEIGHT`, never passes.
    pub fn ask_once(&self, kind: &'static str, weight: u32) -> Result<Spent, Refused> {
        let mut state = self.state.lock();
        let now = Instant::now();
        state.forget(now);
        let share = ONCE_WEIGHT.min(state.limits.weight / 2);
        let own = state.room_after(share, weight, now, |entry| entry.once);
        let all = state.refusal(weight, now);
        let reserved = state
            .reserved_until
            .filter(|until| *until > now)
            .map(|until| Refused {
                retry_after: Some(until - now),
            });
        let refused = [own, all, reserved].into_iter().flatten();
        // The longest wait, and "never" before any.
        match refused.max_by_key(|refused| refused.retry_after.unwrap_or(Duration::MAX)) {
            Some(refused) => Err(refused),
            None => Ok(self.spend(&mut state, kind, weight, 1, true)),
        }
    }

    /// Hyperliquid answered 429, to anybody. Background work stops for 60
    /// seconds, and twice as long each time it happens again soon after a
    /// pause, up to 10 minutes. A 429 during a pause starts that pause anew.
    pub fn rate_limited(&self) {
        let mut state = self.state.lock();
        let now = Instant::now();
        state.pause = match state.paused_until {
            Some(until) if now < until => state.pause,
            Some(until) if now - until < LONGEST_PAUSE => (state.pause * 2).min(LONGEST_PAUSE),
            _ => FIRST_PAUSE,
        };
        state.paused_until = Some(now + state.pause);
        warn!(
            pause_seconds = state.pause.as_secs(),
            "Hyperliquid refused a request for its rate; background requests stop"
        );
    }

    /// Weight spent in the last 60 seconds.
    pub fn last_minute(&self) -> u32 {
        self.sum(|_| true)
    }

    /// The same of one kind of request or one job.
    pub fn last_minute_of(&self, kind: &str) -> u32 {
        self.sum(|entry| entry.kind == kind)
    }

    /// By kind of request since the start.
    pub fn totals(&self) -> BTreeMap<&'static str, Spending> {
        self.state.lock().totals.clone()
    }

    /// Connections that viewers' streams may hold: at most `most`, and never
    /// one that Ferris's own sockets need.
    pub(crate) fn viewer_connections(&self, most: usize) -> usize {
        most.min(self.limits().connections - OWN_SOCKETS)
    }

    /// A place for an own socket beside that of [`super::contexts`]; `None`
    /// while all are taken. Hold it as long as the socket is open.
    pub fn socket(&self) -> Option<Socket> {
        let mut state = self.state.lock();
        let viewers = crate::exchanges::ccxt::Venue::Hyperliquid.live_connections();
        let own = state.limits.connections - viewers.min(state.limits.connections - OWN_SOCKETS);
        // One of them is always for the contexts.
        if state.sockets + 1 >= own {
            return None;
        }
        state.sockets += 1;
        Some(Socket {
            state: Arc::clone(&self.state),
        })
    }

    fn sum(&self, counts: impl Fn(&Entry) -> bool) -> u32 {
        let mut state = self.state.lock();
        state.forget(Instant::now());
        state.sum(counts)
    }

    fn spend(
        &self,
        state: &mut State,
        kind: &'static str,
        weight: u32,
        requests: u32,
        once: bool,
    ) -> Spent {
        let now = Instant::now();
        state.forget(now);
        let id = state.next_id;
        state.next_id += 1;
        let weight = weight * requests;
        state.recent.push_back(Entry {
            id,
            at: now,
            kind,
            weight,
            requests,
            once,
        });
        let total = state.totals.entry(kind).or_default();
        total.requests += u64::from(requests);
        total.weight += u64::from(weight);
        if now - state.reported_at >= REPORT_EVERY {
            state.reported_at = now;
            info!(
                last_minute = state.sum(|_| true),
                limit = state.limits.weight,
                requests_since_start = ?state
                    .totals
                    .iter()
                    .map(|(kind, total)| (*kind, total.requests))
                    .collect::<BTreeMap<_, _>>(),
                "Hyperliquid weight"
            );
        }
        Spent {
            state: Arc::clone(&self.state),
            id,
        }
    }
}

impl State {
    fn forget(&mut self, now: Instant) {
        while self
            .recent
            .front()
            .is_some_and(|entry| now - entry.at >= WINDOW)
        {
            self.recent.pop_front();
        }
        let oldest = self.recent.front().map_or(self.next_id, |entry| entry.id);
        self.handed_over.retain(|(_, id)| *id >= oldest);
    }

    fn sum(&self, counts: impl Fn(&Entry) -> bool) -> u32 {
        let recent = self.recent.iter().filter(|entry| counts(entry));
        recent.map(|entry| entry.weight).sum()
    }

    /// Why background work has to wait.
    fn refusal(&self, weight: u32, now: Instant) -> Option<Refused> {
        let limit = self.limits.weight * BACKGROUND_PERCENT / 100;
        let room = self.room_after(limit, weight, now, |_| true);
        let pause = self.paused_until.filter(|until| *until > now);
        match (room, pause) {
            (Some(Refused { retry_after: None }), _) | (_, None) => room,
            (room, Some(until)) => Some(Refused {
                retry_after: room
                    .and_then(|room| room.retry_after)
                    .max(Some(until - now)),
            }),
        }
    }

    /// `None` if `weight` more fits under `limit` beside the entries that count.
    fn room_after(
        &self,
        limit: u32,
        weight: u32,
        now: Instant,
        counts: impl Fn(&Entry) -> bool,
    ) -> Option<Refused> {
        if weight > limit {
            return Some(Refused { retry_after: None });
        }
        let mut spent = self.sum(&counts);
        if spent + weight <= limit {
            return None;
        }
        let mut entries = self.recent.iter().filter(|entry| counts(entry));
        let last = entries.find(|entry| {
            spent -= entry.weight;
            spent + weight <= limit
        });
        let last = last.expect("an empty minute has room");
        Some(Refused {
            retry_after: Some(last.at + WINDOW - now),
        })
    }
}

#[cfg(test)]
mod tests;
