//! What is known of Lighter's accounts: every position from the trades, the
//! largest accounts in more detail, and which trades were missed.
//!
//! A trade carries both sides' positions before it, so the newest trade of an
//! account in a market gives its position, whatever was seen before. Trade ids
//! count up by one over all markets, and that makes two things exact: whether a
//! row is newer than what is known, and whether trades are missing.

use std::collections::{HashMap, HashSet};

use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    census::{Account, ExactChange, Liquidation, MarginMode, Position},
    recorder::{DAY, HOUR, MINUTE},
};

/// Accounts on the socket. All the venue allows one address.
pub(super) const WATCHED: usize = 200;
/// An account on the socket gives its place up below this rank.
const KEPT_TO: usize = 250;
/// Accounts read at all. Those not on the socket are asked for in turn.
const READ: usize = 500;
const SWEEP_EVERY: i64 = HOUR;
/// Trades up to a reading have arrived by then.
const SETTLED_AFTER: i64 = MINUTE;
/// Longs or shorts may add up to this share of the open interest, which comes a
/// little earlier or later than the trades.
const MOST_SHARE: f64 = 1.01;
/// Accounts on the socket are asked for their address and value only.
const VALUE_EVERY: i64 = 3 * HOUR;
/// Trades in one answer, and answers one gap may take.
const PAGE: i64 = 100;
const MAX_PAGES: u32 = 10;

pub(super) fn day_of(at: i64) -> i64 {
    at.div_euclid(DAY)
}

/// Where an account stands in a market, after which trade.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Row {
    market: u32,
    /// In the market's smallest unit, negative for a short.
    size: i64,
    /// Of an account that was read: the last trade known at that time.
    trade: i64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Trade {
    pub id: i64,
    pub market: u32,
    pub size: i64,
    pub seller: i64,
    pub buyer: i64,
    pub maker_sells: bool,
    pub taker_before: i64,
    pub maker_before: i64,
}

/// One side of a trade.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Side {
    account: i64,
    before: i64,
    after: i64,
}

impl Trade {
    fn taker(&self) -> Side {
        match self.maker_sells {
            true => Side::new(self.buyer, self.taker_before, self.size),
            false => Side::new(self.seller, self.taker_before, -self.size),
        }
    }

    fn maker(&self) -> Side {
        match self.maker_sells {
            true => Side::new(self.seller, self.maker_before, -self.size),
            false => Side::new(self.buyer, self.maker_before, self.size),
        }
    }
}

impl Side {
    fn new(account: i64, before: i64, change: i64) -> Self {
        Self {
            account,
            before,
            after: before + change,
        }
    }
}

/// A trade of the socket or of REST.
#[derive(Debug, Clone, Copy)]
pub(super) struct Print {
    pub trade: Trade,
    /// Milliseconds.
    pub at: i64,
    /// `false` for spot and for what else shares the count of the ids.
    pub is_perp: bool,
    pub is_liquidation: bool,
}

/// What the venue says of a position beside its size.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub(super) struct Detail {
    /// The size it was said of.
    pub size: i64,
    pub entry_price: Option<f64>,
    /// `None`: the venue says there is none.
    pub liquidation_price: Option<f64>,
    pub leverage: Option<f64>,
    pub margin_mode: Option<MarginMode>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Known {
    address: Option<String>,
    name: Option<String>,
    value: Option<f64>,
    /// When REST was last asked for it.
    asked_at: i64,
    /// When all its positions were last known.
    read_at: i64,
}

#[derive(Debug, Clone, Default, PartialEq)]
struct Market {
    base: String,
    /// Digits of a size behind the point.
    decimals: Option<u32>,
    /// Trading. `None` until the list of markets says so.
    active: Option<bool>,
    mark: f64,
    /// One side, in dollars.
    open_interest: f64,
    is_new: bool,
}

/// Trades that were not seen: those between two ids.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Missing {
    /// The last trade before them. 0: everything before `to`.
    from: i64,
    /// The first one after them.
    to: i64,
    /// Everything is known up to then. 0 for the time before the census.
    since: i64,
    until: i64,
    /// Asked of REST so far.
    pages: u32,
    /// A day of the seed whose file could not be read when its turn came. It
    /// delays nothing: older days are read, and the seed ends without it.
    #[serde(default)]
    of_seed: bool,
}

impl Missing {
    fn is_past(&self) -> bool {
        self.since == 0
    }

    fn fits_rest(&self) -> bool {
        let left = PAGE * i64::from(MAX_PAGES.saturating_sub(self.pages));
        !self.is_past() && !self.of_seed && self.to - self.from - 1 <= left
    }
}

#[derive(Default)]
pub(super) struct Book {
    /// By account; an account's rows are in the order of their markets.
    rows: HashMap<i64, Vec<Row>>,
    details: HashMap<i64, HashMap<u32, Detail>>,
    known: HashMap<i64, Known>,
    markets: HashMap<u32, Market>,
    missing: Vec<Missing>,
    /// The newest trade of the socket, and its time.
    head: i64,
    head_at: i64,
    seed_days: i64,
    /// The first day of the seed.
    seed_from: i64,
    /// A daily file was read: before that the largest accounts are not known.
    has_past: bool,
    /// By rank.
    watched: Vec<i64>,
    swept: Vec<i64>,
    /// They were ranked with the whole seed. Until then each day brings larger
    /// ones, and nobody keeps a place.
    is_settled: bool,
    /// The watched ones whose positions arrive.
    live: HashSet<i64>,
    /// Thirty days, by address in lower case.
    profits: HashMap<String, f64>,
    pub profits_at: i64,
    changed: HashSet<i64>,
    /// Accounts of new changes, which the census has to know by their ids even
    /// if nothing is left of their positions.
    traded: HashSet<i64>,
    /// Accounts the census has positions of.
    shown: HashSet<i64>,
    drift: Drift,
}

/// How often a new trade spoke of another position than the one that was known,
/// while none were missing. Never, unless something is wrong here or there.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(super) struct Drift {
    pub compared: u64,
    pub wrong: u64,
    /// Account, market and trade of the last one.
    pub last: Option<(i64, u32, i64)>,
}

/// What a restart needs. Markets come again by themselves.
#[derive(Serialize, Deserialize)]
struct Memory {
    /// [`packed`].
    rows: String,
    details: HashMap<i64, HashMap<u32, Detail>>,
    known: HashMap<i64, Known>,
    decimals: HashMap<u32, u32>,
    missing: Vec<Missing>,
    head: i64,
    head_at: i64,
    seed_days: i64,
    seed_from: i64,
    has_past: bool,
    watched: Vec<i64>,
    swept: Vec<i64>,
    profits: HashMap<String, f64>,
    profits_at: i64,
}

/// While the seed runs there may be a million rows, most of them closed
/// positions: as JSON they would be many times larger.
fn packed(rows: &HashMap<i64, Vec<Row>>) -> std::io::Result<String> {
    let mut out = zstd::stream::write::Encoder::new(Vec::new(), 1)?;
    for (account, rows) in rows {
        for row in rows {
            let mut bytes = [0; 28];
            bytes[..8].copy_from_slice(&account.to_le_bytes());
            bytes[8..12].copy_from_slice(&row.market.to_le_bytes());
            bytes[12..20].copy_from_slice(&row.size.to_le_bytes());
            bytes[20..].copy_from_slice(&row.trade.to_le_bytes());
            std::io::Write::write_all(&mut out, &bytes)?;
        }
    }
    Ok(STANDARD.encode(out.finish()?))
}

fn unpacked(text: &str) -> anyhow::Result<HashMap<i64, Vec<Row>>> {
    let bytes = zstd::stream::decode_all(STANDARD.decode(text)?.as_slice())?;
    anyhow::ensure!(bytes.len() % 28 == 0, "torn rows");
    let mut rows: HashMap<i64, Vec<Row>> = HashMap::new();
    for row in bytes.chunks_exact(28) {
        let number = |from: usize| i64::from_le_bytes(row[from..from + 8].try_into().unwrap());
        rows.entry(number(0)).or_default().push(Row {
            market: u32::from_le_bytes(row[8..12].try_into().unwrap()),
            size: number(12),
            trade: number(20),
        });
    }
    Ok(rows)
}

impl Book {
    pub fn new(seed_days: i64) -> Self {
        Self {
            seed_days,
            ..Self::default()
        }
    }

    /// `shown` are the accounts the census still has positions of. The trades
    /// are read again if the memory holds fewer days of them than wanted, or if
    /// nothing was seen for longer than that.
    pub fn restore(
        seed_days: i64,
        memory: Value,
        shown: impl Iterator<Item = i64>,
        now: i64,
    ) -> anyhow::Result<Self> {
        let memory: Memory = serde_json::from_value(memory)?;
        let mut book = Self::new(seed_days);
        book.shown = shown.collect();
        book.known = memory.known;
        book.profits = memory.profits;
        book.profits_at = memory.profits_at;
        let market = |decimals| Market {
            decimals: Some(decimals),
            ..Market::default()
        };
        let decimals = memory.decimals.into_iter();
        book.markets = decimals.map(|(id, digits)| (id, market(digits))).collect();
        if memory.seed_days >= seed_days && now - memory.head_at < seed_days * DAY {
            book.rows = unpacked(&memory.rows)?;
            book.details = memory.details;
            book.missing = memory.missing;
            book.head = memory.head;
            book.head_at = memory.head_at;
            book.seed_days = memory.seed_days;
            book.seed_from = memory.seed_from;
            book.has_past = memory.has_past;
            book.watched = memory.watched;
            book.swept = memory.swept;
            book.is_settled = !book.is_seeding();
        }
        book.changed = book.shown.iter().chain(book.rows.keys()).copied().collect();
        Ok(book)
    }

    pub fn memory(&self) -> anyhow::Result<Value> {
        let decimals = self.markets.iter();
        Ok(serde_json::to_value(Memory {
            rows: packed(&self.rows)?,
            details: self.details.clone(),
            known: self.known.clone(),
            decimals: decimals
                .filter_map(|(id, market)| Some((*id, market.decimals?)))
                .collect(),
            missing: self.missing.clone(),
            head: self.head,
            head_at: self.head_at,
            seed_days: self.seed_days,
            seed_from: self.seed_from,
            has_past: self.has_past,
            watched: self.watched.clone(),
            swept: self.swept.clone(),
            profits: self.profits.clone(),
            profits_at: self.profits_at,
        })?)
    }

    // Trades.

    /// Takes one side of a trade, unless something newer is known.
    fn apply(&mut self, id: i64, market: u32, side: Side) {
        let rows = self.rows.entry(side.account).or_default();
        let row = Row {
            market,
            size: side.after,
            trade: id,
        };
        let before = match rows.binary_search_by_key(&market, |row| row.market) {
            Ok(place) if rows[place].trade >= id => return,
            Ok(place) => std::mem::replace(&mut rows[place], row).size,
            Err(place) => {
                rows.insert(place, row);
                0
            }
        };
        if before != side.after {
            self.changed.insert(side.account);
        }
        // On the socket the venue speaks of each change itself, in either order
        // with the trade.
        if self.live.contains(&side.account) {
            return;
        }
        let Some(details) = self.details.get_mut(&side.account) else {
            return;
        };
        if side.after.signum() != before.signum() {
            // What was read of a position ends with it.
            details.remove(&market);
        } else if let Some(detail) = details.get_mut(&market) {
            // The entry price is that of what is left: adding to it later makes
            // another one.
            if side.after.abs() < detail.size.abs() {
                detail.size = side.after;
            }
        }
    }

    /// Compares what a new trade says of a side with what is known of it. A
    /// position nobody knew is older than the seed and no mistake.
    fn check(&mut self, print: &Print, side: Side) {
        // What was read of an account can be ahead of the trades.
        let read_at = self.known.get(&side.account).map_or(0, |it| it.read_at);
        if self.live.contains(&side.account) || print.at - read_at < SETTLED_AFTER {
            return;
        }
        let Some(rows) = self.rows.get(&side.account) else {
            return;
        };
        let market = print.trade.market;
        let Ok(place) = rows.binary_search_by_key(&market, |row| row.market) else {
            return;
        };
        if rows[place].trade >= print.trade.id {
            return;
        }
        self.drift.compared += 1;
        if rows[place].size != side.before {
            self.drift.wrong += 1;
            self.drift.last = Some((side.account, market, print.trade.id));
        }
    }

    /// Takes trades of the socket or of REST, oldest first, and returns the
    /// changes made by those that `is_new` says were not seen before. Such a
    /// change counts even if the position is known from later on.
    fn prints(&mut self, prints: &[Print], is_new: impl Fn(i64) -> bool) -> Vec<ExactChange> {
        let mut changes = Vec::new();
        for print in prints.iter().filter(|print| print.is_perp) {
            let trade = &print.trade;
            let decimals = self.markets.get(&trade.market).and_then(|it| it.decimals);
            for (side, is_taker) in [(trade.maker(), false), (trade.taker(), true)] {
                if self.missing.is_empty() && is_new(trade.id) {
                    self.check(print, side);
                }
                self.apply(trade.id, trade.market, side);
                let Some(decimals) = decimals.filter(|_| is_new(trade.id)) else {
                    continue;
                };
                self.traded.insert(side.account);
                // The liquidated account is always the taker.
                let shrinks = side.after.abs() < side.before.abs();
                changes.push(ExactChange {
                    key: side.account.to_string(),
                    market: trade.market.to_string(),
                    from: unscaled(side.before, decimals),
                    to: unscaled(side.after, decimals),
                    at: print.at,
                    liquidated: print.is_liquidation && is_taker && shrinks,
                });
            }
        }
        changes
    }

    /// Trades of the socket, oldest first. A jump in their ids is remembered.
    pub fn live(&mut self, prints: &[Print]) -> Vec<ExactChange> {
        let last = self.head;
        for print in prints {
            let (id, at) = (print.trade.id, print.at);
            if id > self.head + 1 {
                match self.head {
                    0 => self.seed_from = day_of(at) - self.seed_days,
                    head => tracing::info!(
                        trades = id - head - 1,
                        "the census missed trades of Lighter"
                    ),
                }
                self.missing.push(Missing {
                    from: self.head,
                    to: id,
                    since: self.head_at,
                    until: at,
                    pages: 0,
                    of_seed: false,
                });
            }
            if id > self.head {
                self.head = id;
                self.head_at = self.head_at.max(at);
            }
        }
        self.prints(prints, |id| id > last)
    }

    /// The id after which REST is to be asked for trades.
    pub fn next_page(&self) -> Option<i64> {
        let gap = self.missing.iter().find(|gap| gap.fits_rest())?;
        Some(gap.from)
    }

    /// The answer to [`Self::next_page`], oldest first. Without one, or without
    /// a trade in it, the gap has one try less.
    pub fn page(&mut self, after: i64, prints: &[Print]) -> Vec<ExactChange> {
        if let Some(gap) = self.missing.iter_mut().find(|gap| gap.from == after) {
            gap.pages += 1;
        }
        let Some(last) = prints.last() else {
            return Vec::new();
        };
        let missing = self.missing.clone();
        let is_missing = |id| missing.iter().any(|gap| gap.from < id && id < gap.to);
        let changes = self.prints(prints, is_missing);
        self.seen(after + 1, last.trade.id, last.at, i64::MAX);
        changes
    }

    /// Nothing is missing any more from `first` to `last`. `since` is the time
    /// of the end, `until` that of the beginning.
    fn seen(&mut self, first: i64, last: i64, since: i64, until: i64) {
        for gap in std::mem::take(&mut self.missing) {
            if last <= gap.from || first >= gap.to {
                self.missing.push(gap);
                continue;
            }
            if first > gap.from + 1 {
                self.missing.push(Missing {
                    to: first,
                    until: gap.until.min(until),
                    ..gap.clone()
                });
            }
            if last < gap.to - 1 {
                self.missing.push(Missing {
                    from: last,
                    since: gap.since.max(since),
                    // Behind the newest file there is only what came since.
                    of_seed: gap.of_seed || (gap.is_past() && self.has_past),
                    ..gap
                });
            }
        }
        self.missing.sort_unstable_by_key(|gap| gap.from);
    }

    // Daily files.

    /// The newest day up to `newest` whose file holds missing trades. A gap
    /// that REST can fill needs none, and `put_off` says which have to wait.
    pub fn next_day(&self, newest: i64, put_off: impl Fn(i64) -> bool) -> Option<i64> {
        let gaps = self.missing.iter().filter(|gap| !gap.fits_rest());
        let days = gaps.filter_map(|gap| {
            let first = match gap.is_past() {
                true => self.seed_from,
                false => day_of(gap.since).max(self.seed_from),
            };
            let last = day_of(gap.until).min(newest);
            (first..=last).rev().find(|day| !put_off(*day))
        });
        days.max()
    }

    /// Whether a market's trades in the files are worth reading. The files
    /// count sizes in units the list of markets gives.
    pub fn followed(&self) -> HashSet<u32> {
        let markets = self.markets.iter();
        markets
            .filter(|(_, market)| market.active == Some(true) && market.decimals.is_some())
            .map(|(id, _)| *id)
            .collect()
    }

    /// Trades of a daily file.
    pub fn file(&mut self, trades: &[Trade]) {
        for trade in trades {
            self.apply(trade.id, trade.market, trade.maker());
            self.apply(trade.id, trade.market, trade.taker());
        }
    }

    /// The file of `day` was read to its end. It held these ids; `None` if the
    /// venue has no such file and never will.
    pub fn file_done(&mut self, day: i64, ids: Option<(i64, i64)>) {
        let (start, end) = (day * DAY, (day + 1) * DAY);
        let before = self.confirmed_at();
        match ids {
            Some((first, last)) => {
                self.seen(first, last, end, start - 1);
                self.has_past = true;
            }
            None => {
                for gap in &mut self.missing {
                    if gap.until < end {
                        gap.until = gap.until.min(start - 1);
                    }
                    if !gap.is_past() && gap.since >= start {
                        gap.since = gap.since.max(end);
                    }
                }
            }
        }
        // The day is whole, and the seed ends with its first day.
        let seed_from = self.seed_from * DAY;
        self.missing
            .retain(|gap| gap.until >= gap.since && gap.until >= seed_from);
        // Positions the census dropped, because nobody could say for too long
        // whether they still stood, stand again.
        if self.confirmed_at() != before {
            self.changed.extend(self.rows.keys());
        }
    }

    pub fn is_seeding(&self) -> bool {
        self.head == 0 || self.missing.iter().any(Missing::is_past)
    }

    /// Up to when every trade was seen, so that every position still stands.
    pub fn confirmed_at(&self) -> Option<i64> {
        let gaps = (self.missing.iter()).filter(|gap| !gap.is_past() && !gap.of_seed);
        let first = gaps.map(|gap| gap.since).min();
        self.has_past.then(|| first.unwrap_or(self.head_at))
    }

    /// Forgets closed positions that no older trade can open again.
    pub fn tidy(&mut self) {
        let first = self.missing.iter().map(|gap| gap.from).min();
        self.rows.retain(|_, rows| {
            rows.retain(|row| row.size != 0 || first.is_some_and(|first| first < row.trade));
            !rows.is_empty()
        });
        self.rows.shrink_to_fit();
    }

    // Markets.

    /// The list of markets: id, digits of a size, whether it trades.
    pub fn list(&mut self, markets: &[(u32, u32, bool)]) {
        let mut are_other = false;
        for (id, decimals, active) in markets {
            let market = self.markets.entry(*id).or_default();
            are_other |= market.active != Some(*active) || market.decimals != Some(*decimals);
            market.active = Some(*active);
            market.decimals = Some(*decimals);
        }
        if are_other {
            self.changed.extend(self.rows.keys());
        }
    }

    pub fn has_list(&self) -> bool {
        self.markets.values().any(|market| market.active.is_some())
    }

    pub fn stats(&mut self, id: u32, base: &str, mark: f64, open_interest: f64) {
        let market = self.markets.entry(id).or_default();
        if market.base != base {
            market.base = base.into();
        }
        market.is_new |= market.mark != mark || market.open_interest != open_interest;
        market.mark = mark;
        market.open_interest = open_interest;
    }

    /// Markets with new figures: id, base, mark, open interest.
    pub fn new_stats(&mut self) -> Vec<(u32, String, f64, f64)> {
        let mut news = Vec::new();
        for (id, market) in &mut self.markets {
            if std::mem::take(&mut market.is_new) {
                let (mark, open_interest) = (market.mark, market.open_interest);
                news.push((*id, market.base.clone(), mark, open_interest));
            }
        }
        news
    }

    /// The size in the market's smallest unit. The venue writes every size of a
    /// market with the same number of digits.
    pub fn scaled(&mut self, market: u32, text: &str) -> Option<i64> {
        let digits = text.split_once('.').map_or(0, |(_, digits)| digits.len());
        let market = self.markets.entry(market).or_default();
        let decimals = *market.decimals.get_or_insert(digits as u32);
        scaled(text, decimals)
    }

    // Accounts.

    /// What the venue says of an account's positions, all of them or some. It
    /// is as new as the trade `after`; a newer trade says more than it.
    pub fn reading(
        &mut self,
        account: i64,
        after: i64,
        at: i64,
        is_all: bool,
        positions: &[(u32, Detail)],
    ) {
        let rows = self.rows.entry(account).or_default();
        let details = self.details.entry(account).or_default();
        if is_all {
            for row in rows.iter_mut().filter(|row| row.trade <= after) {
                row.size = 0;
                row.trade = after;
            }
            details.clear();
        }
        for (market, detail) in positions {
            let row = Row {
                market: *market,
                size: detail.size,
                trade: after,
            };
            match rows.binary_search_by_key(market, |row| row.market) {
                Ok(place) if rows[place].trade <= after => rows[place] = row,
                Ok(_) => {}
                Err(place) if detail.size != 0 => rows.insert(place, row),
                Err(_) => {}
            }
            if detail.size == 0 {
                details.remove(market);
            } else {
                details.insert(*market, *detail);
            }
        }
        self.known.entry(account).or_default().read_at = at;
        self.changed.insert(account);
    }

    /// What REST says of an account on the socket. The socket's own word is
    /// newer, but it speaks only of a market whose position changed, while a
    /// liquidation price moves with everything the account holds.
    pub fn refresh(&mut self, account: i64, positions: &[(u32, Detail)]) {
        let Some(rows) = self.rows.get(&account) else {
            return;
        };
        let details = self.details.entry(account).or_default();
        for (market, detail) in positions.iter().filter(|(_, detail)| detail.size != 0) {
            let place = rows.binary_search_by_key(market, |row| row.market);
            if place.is_ok_and(|place| rows[place].size == detail.size) {
                details.insert(*market, *detail);
            }
        }
        self.changed.insert(account);
    }

    /// Since the last time it was asked for.
    pub fn take_drift(&mut self) -> Drift {
        std::mem::take(&mut self.drift)
    }

    /// Markets whose longs or shorts add up to more than there is, with their
    /// share of the open interest. The routes cap it, so nobody sees it there.
    /// Nothing can be said while trades are missing.
    pub fn too_much(&self) -> Vec<(String, f64)> {
        if !self.missing.is_empty() {
            return Vec::new();
        }
        let mut sides: HashMap<u32, (f64, f64)> = HashMap::new();
        for row in self.rows.values().flatten() {
            let (long, short) = sides.entry(row.market).or_default();
            let side = if row.size < 0 { short } else { long };
            *side += row.size.unsigned_abs() as f64;
        }
        let share = |(id, (long, short)): (u32, (f64, f64))| {
            let market = self.markets.get(&id)?;
            let worth = long.max(short) / 10_f64.powi(market.decimals? as i32) * market.mark;
            let share = worth / market.open_interest;
            let is_known = market.active == Some(true) && market.open_interest > 0.0;
            (is_known && share > MOST_SHARE).then(|| (market.base.clone(), share))
        };
        let mut markets: Vec<_> = sides.into_iter().filter_map(share).collect();
        markets.sort_unstable_by(|a, b| b.1.total_cmp(&a.1));
        markets
    }

    pub fn head(&self) -> i64 {
        self.head
    }

    /// REST was asked for an account at `at`; without an answer nothing but
    /// that is kept, so the next one has its turn.
    pub fn asked(&mut self, account: i64, at: i64) {
        self.known.entry(account).or_default().asked_at = at;
    }

    pub fn owner(&mut self, account: i64, address: String, name: String, value: Option<f64>) {
        let known = self.known.entry(account).or_default();
        known.address = Some(address.to_lowercase());
        known.name = Some(name).filter(|name| !name.trim().is_empty());
        known.value = value;
        self.changed.insert(account);
    }

    /// Thirty days' profit of all addresses it is known of.
    pub fn profits(&mut self, profits: HashMap<String, f64>, at: i64) {
        self.profits = profits;
        self.profits_at = at;
        self.changed.extend(&self.shown);
    }

    /// Ranks the accounts by the value of their positions, and says which are
    /// to be on the socket and which to be asked for.
    pub fn rank(&mut self) {
        if !self.has_past {
            return;
        }
        let markets = &self.markets;
        let value = |row: &Row| {
            let market = markets.get(&row.market)?;
            let size = unscaled(row.size, market.decimals?);
            (market.active != Some(false)).then_some(size.abs() * market.mark)
        };
        let accounts = self.rows.iter();
        let mut ranked: Vec<(i64, f64)> = accounts
            .map(|(id, rows)| (*id, rows.iter().filter_map(value).sum()))
            .filter(|(_, value)| *value > 0.0)
            .collect();
        ranked.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
        let ranked: Vec<i64> = ranked.into_iter().map(|(id, _)| id).take(READ).collect();
        // Without marks there is no order yet.
        if ranked.is_empty() {
            return;
        }

        let had: HashSet<i64> = self.watched.drain(..).collect();
        let kept_to = if self.is_settled { KEPT_TO } else { WATCHED };
        self.is_settled = !self.is_seeding();
        let kept = (ranked.iter().take(kept_to)).filter(|id| had.contains(id));
        let mut watched: HashSet<i64> = kept.copied().collect();
        for id in &ranked {
            if watched.len() >= WATCHED {
                break;
            }
            watched.insert(*id);
        }
        (self.watched, self.swept) = ranked.iter().partition(|id| watched.contains(id));

        // Nobody asks for the others any more, and a liquidation price moves.
        let read: HashSet<i64> = ranked.into_iter().collect();
        for account in self.details.keys().filter(|id| !read.contains(id)) {
            self.changed.insert(*account);
            if let Some(known) = self.known.get_mut(account) {
                known.value = None;
            }
        }
        self.details.retain(|id, _| read.contains(id));
    }

    /// Accounts that belong on the socket, largest first.
    pub fn watched(&self) -> &[i64] {
        &self.watched
    }

    /// Whether the positions of a watched account arrive.
    pub fn set_live(&mut self, account: i64, is_live: bool) {
        match is_live {
            true => self.live.insert(account),
            false => self.live.remove(&account),
        };
    }

    pub fn is_live(&self, account: i64) -> bool {
        self.live.contains(&account)
    }

    pub fn none_live(&mut self) {
        self.live.clear();
    }

    /// Nothing came for these accounts, so nothing changed until `at`.
    pub fn confirm_live(&mut self, at: i64) {
        for account in &self.live {
            self.known.entry(*account).or_default().read_at = at;
            self.changed.insert(*account);
        }
    }

    /// The account REST is to be asked for next: those never read first, the
    /// largest of them before, then whichever waited longest for its turn.
    pub fn next_account(&self, now: i64) -> Option<i64> {
        let asked_at = |id: &i64| self.known.get(id).map_or(0, |known| known.asked_at);
        let sweep = self.swept.iter().map(|id| (*id, SWEEP_EVERY));
        let watched = self.watched.iter().map(|id| (*id, VALUE_EVERY));
        let all = || watched.clone().chain(sweep.clone());
        if let Some((id, _)) = all().find(|(id, _)| asked_at(id) == 0) {
            return Some(id);
        }
        let waited = |id: &i64, every: i64| (now - asked_at(id)) as f64 / every as f64;
        let due = all().map(|(id, every)| (id, waited(&id, every)));
        let due = due.filter(|(_, waited)| *waited >= 1.0);
        due.max_by(|a, b| a.1.total_cmp(&b.1)).map(|(id, _)| id)
    }

    /// The seed is done, and every account that is read was read once.
    pub fn is_complete(&self) -> bool {
        let asked = |id| self.known.get(id).is_some_and(|known| known.asked_at > 0);
        !self.is_seeding()
            && !self.watched.is_empty()
            && self.watched.iter().all(|id| self.live.contains(id))
            && self.swept.iter().all(asked)
    }

    /// Accounts to give to the census anew: with the time of their reading.
    pub fn take_changed(&mut self) -> Vec<(Account, i64, Vec<Position>)> {
        let Some(confirmed_at) = self.confirmed_at() else {
            return Vec::new();
        };
        let mut given = Vec::new();
        let traded = std::mem::take(&mut self.traded);
        self.changed.extend(&traded);
        for id in std::mem::take(&mut self.changed) {
            let positions = self.positions(id);
            let is_news = match positions.is_empty() {
                true => self.shown.remove(&id) || traded.contains(&id),
                false => {
                    self.shown.insert(id);
                    true
                }
            };
            if !is_news {
                continue;
            }
            let known = self.known.get(&id).cloned().unwrap_or_default();
            let profit = known.address.as_ref().and_then(|it| self.profits.get(it));
            let account = Account {
                key: id.to_string(),
                id: Some(id),
                pnl_30d: profit.copied(),
                address: known.address,
                name: known.name,
                value: known.value,
            };
            given.push((account, known.read_at.max(confirmed_at), positions));
        }
        given
    }

    fn positions(&self, account: i64) -> Vec<Position> {
        let Some(rows) = self.rows.get(&account) else {
            return Vec::new();
        };
        let details = self.details.get(&account);
        let open = rows.iter().filter(|row| row.size != 0);
        let positions = open.filter_map(|row| {
            let market = self.markets.get(&row.market)?;
            if market.active == Some(false) {
                return None;
            }
            let detail = details.and_then(|details| details.get(&row.market));
            let detail = detail.filter(|it| it.size.signum() == row.size.signum());
            Some(Position {
                market: row.market.to_string(),
                size: unscaled(row.size, market.decimals?),
                // Reducing leaves it, adding does not.
                entry_price: detail
                    .filter(|it| row.size.abs() <= it.size.abs())
                    .and_then(|it| it.entry_price),
                liquidation: match detail.map(|it| it.liquidation_price) {
                    Some(Some(price)) => Liquidation::Price(price),
                    Some(None) => Liquidation::None,
                    None => Liquidation::NotRead,
                },
                leverage: detail.and_then(|it| it.leverage),
                margin_mode: detail.and_then(|it| it.margin_mode),
            })
        });
        positions.collect()
    }

    /// Accounts, rows with closed positions, and missing trades, for the log.
    pub fn counts(&self) -> (usize, usize, i64) {
        let missing = self.missing.iter().filter(|gap| !gap.is_past());
        (
            self.rows.len(),
            self.rows.values().map(Vec::len).sum(),
            missing.map(|gap| gap.to - gap.from - 1).sum(),
        )
    }
}

fn unscaled(size: i64, decimals: u32) -> f64 {
    size as f64 / 10_f64.powi(decimals as i32)
}

/// `None` if the text is no number, or has more digits than the market.
fn scaled(text: &str, decimals: u32) -> Option<i64> {
    let (is_negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (whole, part) = digits.split_once('.').unwrap_or((digits, ""));
    let used = part.get(..decimals as usize).unwrap_or(part);
    let is_plain = |text: &str| text.bytes().all(|byte| byte.is_ascii_digit());
    let rest_is_zero = part[used.len()..].bytes().all(|byte| byte == b'0');
    if whole.is_empty() || !is_plain(whole) || !is_plain(used) || !rest_is_zero {
        return None;
    }
    let unit = 10_i64.checked_pow(decimals)?;
    let part: i64 = match used {
        "" => 0,
        used => used.parse().ok()?,
    };
    let part = part * 10_i64.checked_pow(decimals - used.len() as u32)?;
    let size = whole
        .parse::<i64>()
        .ok()?
        .checked_mul(unit)?
        .checked_add(part)?;
    Some(if is_negative { -size } else { size })
}
