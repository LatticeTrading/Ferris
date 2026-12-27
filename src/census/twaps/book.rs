//! The running TWAPs as far as they are known, and what to ask next about them.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Arc,
};

use serde::{Deserialize, Serialize};

use super::Answer;
use crate::{
    census::trades::{Address, Side, Trade},
    recorder::{HOUR, MINUTE},
};

/// So many dollars of slices in this time, and a wallet is asked about.
const LARGE: f64 = 1_000.0;
const WINDOW: i64 = 5 * MINUTE;
/// Until a wallet is asked again about slices its answer did not explain. It
/// doubles each time, up to the longest.
const PUZZLED: i64 = 10 * MINUTE;
const LONGEST_PUZZLED: i64 = 2 * HOUR;
/// A slice comes every 30 seconds. After this long without one the TWAP may
/// have ended; twice as long each time it had not.
const SILENCE: i64 = 3 * MINUTE;
const LONGEST_SILENCE: i64 = HOUR;
/// Two alike cannot be told apart by their trades.
const ALIKE_EVERY: i64 = 5 * MINUTE;
/// A TWAP trades every 30 seconds. More often than this in [`RECENT`] is two.
const CROWDED: usize = 6;
/// When time is up, or everything filled.
const ENDING_EVERY: i64 = MINUTE;
/// For what nobody noticed.
const REFRESH_EVERY: i64 = 2 * HOUR;
/// After a request that failed.
const AGAIN: i64 = MINUTE;
/// Slices younger than this may have come before the answer that has them.
const RECENT: i64 = 2 * MINUTE;
/// How long after its time a TWAP can still be running.
pub(super) const OVERTIME: i64 = 5 * MINUTE;
/// A shorter interruption hides no TWAP: whatever runs trades again soon.
const SHORT: i64 = 10 * MINUTE;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Request {
    /// What a wallet runs on the main exchange.
    Main(Address),
    /// What it runs on the builders' exchange.
    Builder(Address),
    /// Its slices since then, ms.
    Slices(Address, i64),
}

/// A trade of a TWAP.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Slice {
    pub time: i64,
    /// The trade's id.
    pub trade: u64,
    pub size: f64,
    pub price: f64,
}

/// What was filled of a TWAP up to a moment.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub(super) struct Filled {
    pub size: f64,
    pub notional: f64,
    /// Every slice before this is in it, ms.
    pub until: i64,
    /// The trades of that very moment which are.
    pub last: Vec<u64>,
}

impl Filled {
    fn from(start: i64) -> Self {
        Self {
            until: start,
            ..Self::default()
        }
    }

    /// A slice it has already is left out. They have to come in order.
    fn add(&mut self, slice: &Slice) {
        if slice.time < self.until {
            return;
        }
        if slice.time > self.until {
            self.until = slice.time;
            self.last.clear();
        }
        if !self.last.contains(&slice.trade) {
            self.last.push(slice.trade);
            self.size += slice.size;
            self.notional += slice.size * slice.price;
        }
    }
}

/// A TWAP as Hyperliquid describes it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct Order {
    pub id: u64,
    pub coin: String,
    pub side: Side,
    /// In the coin, as is what is filled.
    pub size: f64,
    pub reduce_only: bool,
    pub randomize: bool,
    pub started_at: i64,
    pub ends_at: i64,
    /// `None` until it was read.
    pub filled: Option<Filled>,
}

impl Order {
    pub fn filled_at(mut self, at: i64, (size, notional): (f64, f64)) -> Self {
        self.filled = Some(Filled {
            size,
            notional,
            // What traded in that very millisecond is in it.
            until: at + 1,
            last: Vec::new(),
        });
        self
    }

    fn is_alike(&self, other: &Self) -> bool {
        self.coin == other.coin && self.side == other.side
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct Twap {
    pub wallet: Address,
    #[serde(flatten)]
    pub order: Order,
    /// Dollars, of the last slice or the last mark.
    pub price: Option<f64>,
    pub last_slice_at: Option<i64>,
    /// How far its slices have been added up, for one whose total nobody tells.
    /// It becomes `order.filled` when all are in.
    #[serde(skip)]
    counting: Option<Filled>,
    /// Slices were missed, or never read. In the file for whoever follows it;
    /// after a restart all are.
    #[serde(default = "yes")]
    behind: bool,
    #[serde(skip)]
    recent: VecDeque<Slice>,
    /// How often in a row it was still running though it had been silent.
    #[serde(skip)]
    quiet: u32,
}

fn yes() -> bool {
    true
}

impl Twap {
    fn new(wallet: Address, order: Order) -> Self {
        Self {
            wallet,
            behind: order.filled.is_none(),
            order,
            price: None,
            last_slice_at: None,
            counting: None,
            recent: VecDeque::new(),
            quiet: 0,
        }
    }

    fn key(&self) -> Key {
        (self.wallet, is_builder(&self.order.coin))
    }

    /// What was filled, unless slices of it may be missing.
    pub fn filled(&self) -> Option<&Filled> {
        self.order.filled.as_ref().filter(|_| !self.behind)
    }

    /// What it trades in all, dollars.
    pub fn notional(&self) -> Option<f64> {
        Some(self.order.size * self.price?)
    }

    /// What is left of that; all of it while nobody knows.
    pub fn left(&self) -> f64 {
        let filled = self.order.filled.as_ref().map_or(0.0, |it| it.size);
        (self.order.size - filled).max(0.0) * self.price.unwrap_or(0.0)
    }

    /// `is_only`: no other of the wallet's could have traded this.
    fn traded(&mut self, slice: Slice, is_only: bool, now: i64) {
        self.price = Some(slice.price);
        self.last_slice_at = Some(slice.time);
        self.quiet = 0;
        while (self.recent.front()).is_some_and(|slice| slice.time < now - RECENT) {
            self.recent.pop_front();
        }
        self.recent.push_back(slice);
        if is_only && !self.behind {
            if let Some(filled) = &mut self.order.filled {
                filled.add(&slice);
            }
        }
    }

    /// Slices that came while the answer with `filled` was on its way.
    fn catch_up(&mut self, is_only: bool) {
        self.behind = false;
        if let (Some(filled), true) = (&mut self.order.filled, is_only) {
            self.recent.iter().for_each(|slice| filled.add(slice));
        }
    }

    /// It seems to trade for two.
    fn is_crowded(&self) -> bool {
        let times = self.recent.iter().map(|slice| slice.time);
        times.collect::<HashSet<_>>().len() > CROWDED
    }

    /// Where to go on adding up.
    fn counted_until(&self) -> i64 {
        let counted = self.counting.as_ref().or(self.order.filled.as_ref());
        counted.map_or(self.order.started_at, |it| it.until)
    }

    /// When to ask whether it still runs.
    fn check_at(&self, asked_at: i64) -> i64 {
        let is_full = (self.order.filled.as_ref())
            .is_some_and(|filled| filled.size >= self.order.size * (1.0 - 1e-9));
        let ending = if is_full {
            asked_at
        } else {
            self.order.ends_at
        };
        let ending = ending.max(asked_at + ENDING_EVERY);
        let silence = (SILENCE << self.quiet.min(5)).min(LONGEST_SILENCE);
        let silent = self.last_slice_at.unwrap_or(asked_at).max(asked_at) + silence;
        ending.min(silent)
    }
}

pub(super) fn is_builder(coin: &str) -> bool {
    coin.contains(':')
}

/// A wallet, and whether on the builders' exchange.
type Key = (Address, bool);

/// When a wallet was asked what it runs, on one of the exchanges.
#[derive(Debug, Default)]
struct Asked {
    at: Option<i64>,
    /// How often in a row the answer did not explain its slices.
    puzzled: u32,
    is_asking: bool,
    not_before: i64,
}

/// A wallet's slices of one market and side in the last minutes.
#[derive(Debug, Default)]
struct Group {
    slices: VecDeque<(i64, f64)>,
    dollars: f64,
    /// The first slice after a pause.
    began: i64,
}

impl Group {
    fn add(&mut self, time: i64, dollars: f64) {
        if self.slices.is_empty() {
            self.began = time;
        }
        self.slices.push_back((time, dollars));
        self.dollars += dollars;
    }

    fn forget(&mut self, now: i64) {
        while let Some((time, dollars)) = self.slices.front() {
            if *time >= now - WINDOW {
                return;
            }
            self.dollars -= dollars;
            self.slices.pop_front();
        }
        self.dollars = 0.0;
    }
}

/// What a restart begins with, and what another process may read.
#[derive(Debug, Default, Serialize, Deserialize)]
pub(super) struct Saved {
    /// ms.
    pub at: i64,
    pub watching_since: Option<i64>,
    /// The socket was up.
    pub is_watching: bool,
    pub twaps: Vec<Twap>,
}

pub(super) struct Book {
    twaps: Vec<Twap>,
    groups: HashMap<(Address, Arc<str>, Side), Group>,
    asked: HashMap<Key, Asked>,
    watching_since: Option<i64>,
    is_watching: bool,
    /// When the last trade of any kind came.
    seen_at: i64,
}

impl Book {
    pub fn new(saved: Saved, now: i64) -> Self {
        let is_short = now - saved.at < SHORT;
        let mut book = Self {
            twaps: saved.twaps,
            groups: HashMap::new(),
            asked: HashMap::new(),
            watching_since: saved.watching_since.filter(|_| is_short),
            is_watching: false,
            seen_at: saved.at,
        };
        book.missed();
        book
    }

    /// The socket went down, or came up again at `since`.
    pub fn watching(&mut self, since: Option<i64>) {
        self.is_watching = since.is_some();
        if let Some(since) = since {
            if self.watching_since.is_none() || since - self.seen_at >= SHORT {
                self.watching_since = Some(since);
            }
            self.missed();
        }
    }

    /// Trades were lost.
    pub fn missed(&mut self) {
        for twap in &mut self.twaps {
            twap.behind = true;
        }
    }

    pub fn trades(&mut self, trades: &[Trade], now: i64) {
        self.seen_at = now;
        for trade in trades.iter().filter(|trade| trade.is_twap) {
            let side = trade.taker_side();
            let slice = Slice {
                time: trade.time,
                trade: trade.id,
                size: trade.size,
                price: trade.price,
            };
            let taker = trade.taker();
            let is_its = |twap: &&mut Twap| {
                twap.wallet == taker && twap.order.side == side && *twap.order.coin == *trade.coin
            };
            let mut its: Vec<_> = self.twaps.iter_mut().filter(is_its).collect();
            let is_only = its.len() == 1;
            for twap in &mut its {
                twap.traded(slice, is_only, now);
            }
            if its.is_empty() {
                let key = (taker, trade.coin.clone(), side);
                let group = self.groups.entry(key).or_default();
                group.forget(now);
                group.add(trade.time, trade.notional());
            }
        }
    }

    /// The most urgent request that `has_room`, which is told whether the other
    /// exchange has none waiting. [`Self::answered`] or [`Self::failed`] has to
    /// follow.
    pub fn next(&mut self, now: i64, has_room: impl Fn(&Request, bool) -> bool) -> Option<Request> {
        let mut wanted: HashMap<Key, f64> = HashMap::new();
        let mut want = |key: Key, dollars: f64| {
            let most = wanted.entry(key).or_default();
            *most = most.max(dollars);
        };
        let asked = |key: &Key| self.asked.get(key);
        for ((wallet, coin, _), group) in &mut self.groups {
            group.forget(now);
            if group.dollars < LARGE {
                continue;
            }
            let key = (*wallet, is_builder(coin));
            // A TWAP begun after the last answer cannot have been in it.
            let is_due = asked(&key).is_none_or(|asked| {
                let pause = (PUZZLED << asked.puzzled.min(4)).min(LONGEST_PUZZLED);
                asked
                    .at
                    .is_none_or(|at| group.began > at || now >= at + pause)
            });
            if is_due {
                // What it trades in an hour at this pace.
                want(key, group.dollars * 12.0);
            }
        }
        let mut pages: HashMap<Address, (f64, i64)> = HashMap::new();
        for (place, twap) in self.twaps.iter().enumerate() {
            let key = twap.key();
            let at = asked(&key).and_then(|asked| asked.at);
            let has_twin = self.has_twin(place);
            let is_due = match at {
                None => true,
                Some(at) => {
                    let again = match (key.1, has_twin, twap.behind) {
                        (false, _, true) => at + 1,
                        (false, true, _) => at + ALIKE_EVERY,
                        (_, false, _) if twap.is_crowded() => at + PUZZLED,
                        _ => i64::MAX,
                    };
                    now >= twap.check_at(at).min(again).min(at + REFRESH_EVERY)
                }
            };
            if is_due {
                want(key, twap.left());
            }
            let is_old = has_twin && now >= twap.counted_until() + ALIKE_EVERY;
            if key.1 && at.is_some() && (twap.behind || is_old) {
                let (dollars, since) = pages.entry(key.0).or_insert((0.0, i64::MAX));
                *dollars = dollars.max(twap.left());
                *since = twap.counted_until().min(*since);
            }
        }
        let requests = wanted.into_iter().map(|((wallet, is_builder), dollars)| {
            let request = match is_builder {
                true => Request::Builder(wallet),
                false => Request::Main(wallet),
            };
            (dollars, request)
        });
        let pages = pages
            .into_iter()
            .map(|(wallet, (dollars, since))| (dollars, Request::Slices(wallet, since)));
        let is_free = |request: &Request| {
            asked(&request.key()).is_none_or(|it| !it.is_asking && now >= it.not_before)
        };
        let waiting: Vec<_> = requests
            .chain(pages)
            .filter(|(_, request)| is_free(request))
            .collect();
        let is_waiting = |of_builders| waiting.iter().any(|(_, it)| it.key().1 == of_builders);
        let is_alone = [!is_waiting(true), !is_waiting(false)];
        let (_, request) = waiting
            .into_iter()
            .filter(|(_, request)| has_room(request, is_alone[usize::from(request.key().1)]))
            .max_by(|a, b| a.0.total_cmp(&b.0))?;
        self.asked.entry(request.key()).or_default().is_asking = true;
        Some(request)
    }

    /// Whether its wallet runs another that trades the same way.
    fn has_twin(&self, place: usize) -> bool {
        let twap = &self.twaps[place];
        let mut others = self.twaps.iter().enumerate();
        others.any(|(other, it)| {
            other != place && it.wallet == twap.wallet && it.order.is_alike(&twap.order)
        })
    }

    /// Those of a wallet's that have one, by their ids.
    fn twins(&self, key: Key) -> HashSet<u64> {
        let its = (0..self.twaps.len()).filter(|place| self.twaps[*place].key() == key);
        its.filter(|place| self.has_twin(*place))
            .map(|place| self.twaps[place].order.id)
            .collect()
    }

    pub fn failed(&mut self, request: Request, now: i64) {
        let asked = self.asked.entry(request.key()).or_default();
        asked.is_asking = false;
        asked.not_before = now + AGAIN;
    }

    pub fn answered(&mut self, request: Request, answer: Answer, now: i64) {
        let key = request.key();
        self.asked.entry(key).or_default().is_asking = false;
        match answer {
            Answer::Running(orders) => self.running(key, orders, now),
            Answer::Slices(slices, is_all) => self.counted(key.0, slices, is_all),
        }
    }

    /// Everything a wallet runs there: what is not in it has ended.
    fn running(&mut self, key: Key, orders: Vec<Order>, now: i64) {
        let twins = self.twins(key);
        let is_its = |twap: &Twap| twap.key() == key;
        self.twaps
            .retain(|twap| !is_its(twap) || orders.iter().any(|order| order.id == twap.order.id));
        self.asked.entry(key).or_default().at = Some(now);
        for order in orders {
            let known = self.twaps.iter_mut().find(|twap| twap.order.id == order.id);
            match known {
                Some(twap) => {
                    if order.filled.is_some() {
                        twap.order.filled = order.filled;
                        twap.behind = false;
                    }
                    let last = twap.last_slice_at.unwrap_or(twap.order.started_at);
                    let was_silent = now - last >= SILENCE;
                    twap.quiet = if was_silent { twap.quiet + 1 } else { 0 };
                }
                None => self.twaps.push(Twap::new(key.0, order)),
            }
        }
        // Slices of two alike were counted for the one that was known, or for none.
        let twins_now = self.twins(key);
        for twap in self.twaps.iter_mut().filter(|_| key.1) {
            let id = twap.order.id;
            if twins.contains(&id) && !twins_now.contains(&id) {
                twap.behind = true;
            } else if twins_now.contains(&id) && !twins.contains(&id) {
                twap.behind = true;
                twap.counting = Some(Filled::from(twap.order.started_at));
            }
        }
        // Slices that are explained now are no longer a reason to ask.
        let mut is_puzzle = false;
        self.groups.retain(|(wallet, coin, side), group| {
            if (*wallet, is_builder(coin)) != key {
                return true;
            }
            let mut explained = false;
            for twap in &mut self.twaps {
                let order = &twap.order;
                if twap.wallet == *wallet && *order.coin == **coin && order.side == *side {
                    explained = true;
                    twap.last_slice_at = group.slices.back().map(|(time, _)| *time);
                }
            }
            is_puzzle |= !explained && group.dollars >= LARGE;
            !explained
        });
        let puzzled = &mut self.asked.entry(key).or_default().puzzled;
        *puzzled = if is_puzzle { *puzzled + 1 } else { 0 };
        for place in (0..self.twaps.len()).filter(|_| !key.1) {
            if self.twaps[place].key() == key {
                let is_only = !self.has_twin(place);
                self.twaps[place].catch_up(is_only);
            }
        }
    }

    /// A page of a wallet's slices on the builders' exchange.
    fn counted(&mut self, wallet: Address, slices: Vec<(u64, Slice)>, is_all: bool) {
        let last = slices.last().map(|(_, slice)| slice.time);
        for place in 0..self.twaps.len() {
            let is_only = !self.has_twin(place);
            let twap = &mut self.twaps[place];
            // What another one trades is no reason to count this one again.
            if twap.key() != (wallet, true) || (is_only && !twap.behind) {
                continue;
            }
            let mut filled = (twap.counting.take())
                .or_else(|| twap.order.filled.clone())
                .unwrap_or_else(|| Filled::from(twap.order.started_at));
            for (_, slice) in slices.iter().filter(|(id, _)| *id == twap.order.id) {
                filled.add(slice);
                twap.price = Some(slice.price);
                twap.last_slice_at = twap.last_slice_at.max(Some(slice.time));
            }
            // The next page begins where this one ends, whoever's slice that is.
            if let Some(last) = last.filter(|last| *last > filled.until) {
                filled.until = last;
                filled.last.clear();
            }
            if is_all {
                twap.order.filled = Some(filled);
                twap.catch_up(is_only);
            } else {
                twap.counting = Some(filled);
            }
        }
    }

    pub fn prices(&mut self, mark: impl Fn(&str) -> Option<f64>) {
        for twap in &mut self.twaps {
            twap.price = mark(&twap.order.coin).or(twap.price);
        }
    }

    pub fn tidy(&mut self, now: i64) {
        self.twaps
            .retain(|twap| now < twap.order.ends_at + OVERTIME);
        self.groups.retain(|_, group| {
            group.forget(now);
            !group.slices.is_empty()
        });
        let running: HashSet<Key> = (self.twaps.iter()).map(|twap| twap.key()).collect();
        self.asked.retain(|key, asked| {
            let is_fresh = asked.at.is_some_and(|at| now - at < LONGEST_PUZZLED);
            is_fresh || asked.is_asking || now < asked.not_before || running.contains(key)
        });
    }

    pub fn saved(&self, now: i64) -> Saved {
        Saved {
            at: now,
            watching_since: self.watching_since,
            is_watching: self.is_watching,
            twaps: self.twaps.clone(),
        }
    }
}

impl Request {
    /// Whom it is about, and whether of the builders' exchange.
    fn key(&self) -> Key {
        match *self {
            Self::Main(wallet) => (wallet, false),
            Self::Builder(wallet) | Self::Slices(wallet, _) => (wallet, true),
        }
    }
}
