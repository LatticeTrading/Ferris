//! What the census knows, in memory and in its file: accounts, their
//! positions, the markets and what changed in the last 24 hours.

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};

use crate::recorder::{DAY, MINUTE};

/// Smallest change that is kept, in dollars.
pub(super) const MIN_CHANGE: f64 = 50_000.0;
/// Changes of one wallet and market within this time are one.
const MERGED_WITHIN: i64 = 10 * MINUTE;
const MAX_CHANGES: usize = 5_000;
/// Positions nobody confirmed for this long are dropped.
const MAX_AGE: i64 = DAY;
const STALE_AFTER: i64 = 30 * MINUTE;
/// Marks older than this are not current any more.
const MARKS_STALE_AFTER: i64 = 90_000;
/// Of the file. One of another version is not read.
const VERSION: u32 = 1;

/// One account of a venue. What is not known is `None`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Account {
    /// How the venue's census tells its accounts apart.
    pub key: String,
    pub address: Option<String>,
    /// Lighter's account index.
    pub id: Option<i64>,
    pub name: Option<String>,
    /// Dollars.
    pub value: Option<f64>,
    /// What it made in 30 days, in dollars.
    pub pnl_30d: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Liquidation {
    Price(f64),
    /// The venue says this position has none.
    None,
    /// Nobody asked the venue for it.
    NotRead,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MarginMode {
    Cross,
    Isolated,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Position {
    /// The venue's own id, as in [`super::Handle::market`].
    pub market: String,
    /// In the base asset, negative for a short.
    pub size: f64,
    pub entry_price: Option<f64>,
    pub liquidation: Liquidation,
    pub leverage: Option<f64>,
    pub margin_mode: Option<MarginMode>,
}

/// A change that is known to the trade.
#[derive(Debug, Clone, PartialEq)]
pub struct ExactChange {
    pub key: String,
    pub market: String,
    /// Sizes in the base asset, negative for a short.
    pub from: f64,
    pub to: f64,
    /// Milliseconds.
    pub at: i64,
    pub liquidated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct Reading {
    pub read_at: i64,
    pub positions: Vec<Position>,
    /// Places in `positions` of those whose liquidation price the mark has
    /// passed since: they may be gone, or have another price.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    passed: Vec<usize>,
}

/// How far a mark went since the positions were last looked through.
#[derive(Debug, Clone, Copy)]
struct Reached {
    low: f64,
    low_at: i64,
    high: f64,
    high_at: i64,
}

impl Reached {
    fn add(&mut self, mark: f64, at: i64) {
        if mark <= self.low {
            (self.low, self.low_at) = (mark, at);
        }
        if mark >= self.high {
            (self.high, self.high_at) = (mark, at);
        }
    }
}

/// Whether a mark liquidates the position, by the price that is known.
fn is_beyond(position: &Position, mark: f64) -> bool {
    match position.liquidation {
        Liquidation::Price(price) if position.size < 0.0 => mark >= price,
        Liquidation::Price(price) => mark <= price,
        _ => false,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct Entry {
    pub account: Account,
    /// Last time the venue said anything about it.
    touched_at: i64,
    pub reading: Option<Reading>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct Market {
    pub base: String,
    pub mark: f64,
    /// One side, in dollars.
    pub open_interest: f64,
    /// Longs and shorts, where they are not equal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sides: Option<(f64, f64)>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct Change {
    pub key: String,
    pub market: String,
    pub from: f64,
    pub to: f64,
    pub liquidated: bool,
    /// When it was noticed.
    pub mark: f64,
    /// It happened between the two.
    pub after: i64,
    pub before: i64,
}

impl Change {
    /// The size of the change in dollars.
    pub fn notional(&self) -> f64 {
        (self.to - self.from).abs() * self.mark
    }

    pub fn kind(&self) -> &'static str {
        match (self.from, self.to) {
            _ if self.liquidated => "liquidated",
            (0.0, _) => "open",
            (_, 0.0) => "close",
            (from, to) if (from < 0.0) != (to < 0.0) => "flip",
            (from, to) if to.abs() > from.abs() => "add",
            _ => "reduce",
        }
    }
}

/// A change that later ones may still join.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Open {
    /// `before` of its first part.
    since: i64,
    change: Change,
}

impl Open {
    /// Trades that were missed come late, after newer ones: time decides which
    /// end of the change `new` is.
    fn join(&mut self, new: Change) {
        let change = &mut self.change;
        if new.after < change.after {
            change.from = new.from;
            change.after = new.after;
        }
        if new.before >= change.before {
            change.to = new.to;
            change.mark = new.mark;
            change.before = new.before;
        }
        self.since = self.since.min(new.before);
    }
}

/// Longs and shorts of some positions, in dollars.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(super) struct Sides {
    pub long: f64,
    pub short: f64,
    /// Accounts, or positions where a side counts those.
    pub count: usize,
}

impl Sides {
    pub fn add(&mut self, value: f64) {
        if value < 0.0 {
            self.short -= value;
        } else {
            self.long += value;
        }
    }

    fn join(&mut self, other: Self) {
        self.long += other.long;
        self.short += other.short;
        self.count += 1;
    }
}

/// What the positions of a market, or of a venue, add up to.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(super) struct Tally {
    pub all: Sides,
    pub in_profit: Sides,
    /// Those with a liquidation price.
    pub mapped: Sides,
}

impl Tally {
    pub fn add(&mut self, liquidation: Liquidation, value: f64, in_profit: bool) {
        let mut sides = Sides::default();
        sides.add(value);
        self.all.join(sides);
        if in_profit {
            self.in_profit.join(sides);
        }
        if matches!(liquidation, Liquidation::Price(_)) {
            self.mapped.join(sides);
        }
    }
}

/// Everything about one venue.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct VenueState {
    pub source: String,
    pub source_url: String,
    /// When its census first started.
    since: i64,
    /// The first full pass is done.
    pub ready: bool,
    /// Every position still stood then, whenever it was read.
    confirmed_at: Option<i64>,
    last_read_at: Option<i64>,
    pub accounts: HashMap<String, Entry>,
    pub markets: BTreeMap<String, Market>,
    /// When the last mark came.
    #[serde(default)]
    marks_at: Option<i64>,
    /// How much older the marks of a file may be than its writer's.
    #[serde(skip)]
    pub lag: i64,
    /// By market, since [`Self::look_through`].
    #[serde(skip)]
    reached: HashMap<String, Reached>,
    /// Oldest first, all of [`MIN_CHANGE`] or more.
    changes: VecDeque<Change>,
    /// By account, then by market and whether it was a liquidation.
    open: HashMap<String, Vec<Open>>,
    /// The venue's own notes.
    pub memory: Option<serde_json::Value>,
}

impl VenueState {
    pub fn new(source: &str, source_url: &str, now: i64) -> Self {
        Self {
            source: source.into(),
            source_url: source_url.into(),
            since: now,
            ready: false,
            confirmed_at: None,
            last_read_at: None,
            accounts: HashMap::new(),
            markets: BTreeMap::new(),
            marks_at: None,
            lag: 0,
            reached: HashMap::new(),
            changes: VecDeque::new(),
            open: HashMap::new(),
            memory: None,
        }
    }

    /// When anything was read last; `None` before the first reading.
    pub fn fetched_at(&self) -> Option<i64> {
        self.last_read_at.max(self.confirmed_at)
    }

    pub fn is_stale(&self, now: i64) -> bool {
        let has_old_marks = !self.markets.is_empty()
            && (self.marks_at).is_none_or(|at| now - at > MARKS_STALE_AFTER + self.lag);
        has_old_marks || now - self.fetched_at().unwrap_or(self.since) >= STALE_AFTER
    }

    /// A market's figures of `at`.
    pub fn market(&mut self, id: &str, market: Market, at: i64) {
        let mark = market.mark;
        self.marks_at = self.marks_at.max(Some(at));
        if let Some(reached) = self.reached.get_mut(id) {
            reached.add(mark, at);
        } else {
            let reached = Reached {
                low: mark,
                low_at: at,
                high: mark,
                high_at: at,
            };
            self.reached.insert(id.into(), reached);
        }
        match self.markets.get_mut(id) {
            Some(known) => *known = market,
            None => {
                self.markets.insert(id.into(), market);
            }
        }
    }

    /// Notes which positions the marks since the last call have passed.
    pub fn look_through(&mut self) {
        if self.reached.is_empty() {
            return;
        }
        let reached = std::mem::take(&mut self.reached);
        let readings = self.accounts.values_mut();
        for reading in readings.filter_map(|entry| entry.reading.as_mut()) {
            for (place, position) in reading.positions.iter().enumerate() {
                if !matches!(position.liquidation, Liquidation::Price(_)) {
                    continue;
                }
                let Some(reached) = reached.get(&position.market) else {
                    continue;
                };
                let (mark, at) = match position.size < 0.0 {
                    true => (reached.high, reached.high_at),
                    false => (reached.low, reached.low_at),
                };
                if at >= reading.read_at
                    && is_beyond(position, mark)
                    && !reading.passed.contains(&place)
                {
                    reading.passed.push(place);
                }
            }
        }
    }

    /// Accounts with a position that a mark has passed since it was read.
    pub fn passed(&self) -> impl Iterator<Item = &str> {
        let is_passed = |entry: &Entry| {
            let reading = entry.reading.as_ref();
            reading.is_some_and(|reading| !reading.passed.is_empty())
        };
        let passed = self.accounts.iter().filter(move |(_, it)| is_passed(it));
        passed.map(|(key, _)| key.as_str())
    }

    /// The liquidation price of the position at `place`, as far as it still
    /// holds: once the mark has passed it, it is not known until the account is
    /// read again, wherever the mark goes.
    pub fn liquidation(&self, reading: &Reading, place: usize) -> Liquidation {
        let position = &reading.positions[place];
        let market = self.markets.get(&position.market);
        let is_passed = reading.passed.contains(&place)
            || market.is_some_and(|market| is_beyond(position, market.mark));
        match is_passed {
            true => Liquidation::NotRead,
            false => position.liquidation,
        }
    }

    /// When a position of `reading` was last known to stand.
    pub fn read_at(&self, reading: &Reading) -> i64 {
        reading.read_at.max(self.confirmed_at.unwrap_or(i64::MIN))
    }

    /// Dollars at the current mark, negative for a short.
    pub fn value(&self, position: &Position) -> Option<f64> {
        let market = self.markets.get(&position.market)?;
        Some(position.size * market.mark)
    }

    fn entry(&mut self, key: &str, at: i64) -> &mut Entry {
        if !self.accounts.contains_key(key) {
            let account = Account {
                key: key.into(),
                ..Account::default()
            };
            let entry = Entry {
                account,
                touched_at: at,
                reading: None,
            };
            self.accounts.insert(key.into(), entry);
        }
        self.accounts.get_mut(key).expect("just inserted")
    }

    pub fn account(&mut self, account: Account, now: i64) {
        let entry = self.entry(&account.key, now);
        entry.touched_at = now;
        entry.account = account;
    }

    /// `exact`: the changes come with the trades, so nothing is compared, and
    /// an account without positions is no reading to keep.
    pub fn positions(&mut self, key: &str, read_at: i64, positions: Vec<Position>, exact: bool) {
        self.last_read_at = self.last_read_at.max(Some(read_at));
        let entry = self.entry(key, read_at);
        if (entry.reading.as_ref()).is_some_and(|last| last.read_at > read_at) {
            return;
        }
        entry.touched_at = entry.touched_at.max(read_at);
        let mut new = Reading {
            read_at,
            positions,
            passed: Vec::new(),
        };
        if exact {
            // Given again for a trade in another market, a position has the
            // price it had.
            for old in entry.reading.iter() {
                let passed = old.passed.iter().map(|place| &old.positions[*place]);
                let is_same = |old: &Position| {
                    let same = |it: &Position| {
                        (&it.market, it.size, it.liquidation)
                            == (&old.market, old.size, old.liquidation)
                    };
                    new.positions.iter().position(same)
                };
                new.passed = passed.filter_map(is_same).collect();
            }
            entry.reading = (!new.positions.is_empty()).then_some(new);
            return;
        }
        let Some(last) = entry.reading.replace(new.clone()) else {
            return;
        };
        // Where one can be long and short at once, what is left of the two.
        let size = |reading: &Reading, market: &str| {
            let positions = reading.positions.iter();
            let of_market = positions.filter(|position| position.market == market);
            of_market.fold(0.0, |sum, position| sum + position.size)
        };
        let after = last.read_at;
        let markets: HashSet<&str> = (last.positions.iter())
            .chain(&new.positions)
            .map(|position| position.market.as_str())
            .collect();
        for market in markets {
            let (from, to) = (size(&last, market), size(&new, market));
            self.change(key, market, (from, to), false, (after, read_at));
        }
    }

    pub fn trade(&mut self, change: ExactChange) {
        self.last_read_at = self.last_read_at.max(Some(change.at));
        self.change(
            &change.key,
            &change.market,
            (change.from, change.to),
            change.liquidated,
            (change.at, change.at),
        );
    }

    fn change(
        &mut self,
        key: &str,
        market: &str,
        (from, to): (f64, f64),
        liquidated: bool,
        (after, before): (i64, i64),
    ) {
        if from == to {
            return;
        }
        // Without a mark its worth is not known.
        let Some(mark) = self.markets.get(market).map(|market| market.mark) else {
            return;
        };
        if !self.open.contains_key(key) {
            self.open.insert(key.into(), Vec::new());
        }
        let open = self.open.get_mut(key).expect("just inserted");
        let same = open
            .iter()
            .position(|open| open.change.market == market && open.change.liquidated == liquidated);
        let new = Change {
            key: key.into(),
            market: market.into(),
            from,
            to,
            liquidated,
            mark,
            after,
            before,
        };
        if let Some(place) = same {
            let age = before - open[place].since;
            if age.abs() < MERGED_WITHIN {
                open[place].join(new);
                return;
            }
            if age < 0 {
                // It came late, and what is open is another one.
                keep(&mut self.changes, new);
                return;
            }
            let ended = open.swap_remove(place);
            keep(&mut self.changes, ended.change);
        }
        open.push(Open {
            since: before,
            change: new,
        });
    }

    /// Changes of [`MIN_CHANGE`] or more in no order.
    pub fn changes(&self) -> impl Iterator<Item = &Change> {
        let open = self.open.values().flatten().map(|open| &open.change);
        (self.changes.iter()).chain(open.filter(|change| change.notional() >= MIN_CHANGE))
    }

    pub fn confirm(&mut self, at: i64) {
        self.confirmed_at = self.confirmed_at.max(Some(at));
    }

    pub fn forget(&mut self, key: &str) {
        if let Some(entry) = self.accounts.get_mut(key) {
            entry.reading = None;
            // A change may still need its name.
            entry.touched_at = i64::MIN;
        }
    }

    /// Drops what is too old.
    pub fn tidy(&mut self, now: i64) {
        let Self { open, changes, .. } = self;
        open.retain(|_, of_account| {
            of_account.retain(|open| {
                let is_open = now - open.since < MERGED_WITHIN;
                if !is_open {
                    keep(changes, open.change.clone());
                }
                is_open
            });
            !of_account.is_empty()
        });
        changes.retain(|change| now - change.before < DAY);
        while changes.len() > MAX_CHANGES {
            changes.pop_front();
        }

        let confirmed_at = self.confirmed_at.unwrap_or(i64::MIN);
        let named: HashSet<&str> = (self.changes.iter().map(|change| change.key.as_str()))
            .chain(self.open.keys().map(String::as_str))
            .collect();
        let too_old = now - MAX_AGE;
        self.accounts.retain(|key, entry| {
            entry
                .reading
                .take_if(|reading| reading.read_at.max(confirmed_at) < too_old);
            entry.reading.is_some() || entry.touched_at >= too_old || named.contains(key.as_str())
        });
    }

    /// Of every market that has a position, and of the venue as a whole, where
    /// each account counts once.
    pub fn tallies(&self) -> (HashMap<&str, Tally>, Tally) {
        let mut markets: HashMap<&str, Tally> = HashMap::new();
        let mut venue = Tally::default();
        for entry in self.accounts.values() {
            let Some(reading) = &entry.reading else {
                continue;
            };
            let in_profit = entry.account.pnl_30d.is_some_and(|pnl| pnl > 0.0);
            let mut account = Sides::default();
            for (place, position) in reading.positions.iter().enumerate() {
                let Some(value) = self.value(position) else {
                    continue;
                };
                account.add(value);
                let market = markets.entry(&position.market).or_default();
                market.add(self.liquidation(reading, place), value, in_profit);
            }
            if !reading.positions.is_empty() {
                venue.all.join(account);
                if in_profit {
                    venue.in_profit.join(account);
                }
            }
        }
        (markets, venue)
    }

    pub fn oldest_read_at(&self) -> Option<i64> {
        let readings = self.accounts.values().filter_map(|it| it.reading.as_ref());
        let held = readings.filter(|reading| !reading.positions.is_empty());
        held.map(|reading| self.read_at(reading)).min()
    }
}

fn keep(changes: &mut VecDeque<Change>, change: Change) {
    if change.notional() >= MIN_CHANGE {
        changes.push_back(change);
    }
}

/// What the process that runs the census spends of Hyperliquid's weight.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Weight {
    pub last_minute: u32,
    pub census: u32,
    pub limit: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(super) struct State {
    version: u32,
    pub venues: BTreeMap<String, VenueState>,
    /// When the file was written.
    pub weight: Option<Weight>,
    /// What other parts keep in the file, by their names.
    pub parts: BTreeMap<String, serde_json::Value>,
}

impl State {
    pub fn new() -> Self {
        Self {
            version: VERSION,
            ..Self::default()
        }
    }

    pub fn read(path: &Path) -> io::Result<Self> {
        Self::read_bytes(&std::fs::read(path)?)
    }

    pub fn read_bytes(bytes: &[u8]) -> io::Result<Self> {
        let state: Self = serde_json::from_slice(bytes)?;
        if state.version != VERSION {
            return Err(io::Error::other(format!(
                "its version is {}",
                state.version
            )));
        }
        Ok(state)
    }

    /// The file is either the old one or the new one, never a part of one. No
    /// two writes share the unfinished one: a process does one at a time.
    pub fn write(&self, path: &Path) -> io::Result<()> {
        let unfinished = beside(path, &format!(".{}.tmp", std::process::id()));
        let written = self.write_whole(&unfinished);
        let written = written.and_then(|()| std::fs::rename(&unfinished, path));
        if written.is_err() {
            let _ = std::fs::remove_file(&unfinished);
        }
        written
    }

    fn write_whole(&self, path: &Path) -> io::Result<()> {
        let mut file = BufWriter::new(std::fs::File::create(path)?);
        serde_json::to_writer(&mut file, self)?;
        file.flush()?;
        file.get_ref().sync_all()
    }
}

/// `path` with something after its name.
fn beside(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}

const UNREADABLE: &str = ".unreadable-";
/// Of the files set aside, the newest that stay.
const KEPT_UNREADABLE: usize = 2;

/// Gives a file that cannot be read another name, so that the next write does
/// not replace it: another version of the program may still read it.
pub(super) fn set_aside(path: &Path, now: i64) -> io::Result<PathBuf> {
    let mut names = (now..).map(|time| beside(path, &format!("{UNREADABLE}{time}")));
    let kept = names.find(|name| !name.exists()).expect("a free name");
    std::fs::rename(path, &kept)?;
    let name = |path: &Path| Some(path.file_name()?.to_str()?.to_owned());
    let prefix = name(path).map(|name| name + UNREADABLE);
    let folder = path.parent().filter(|it| !it.as_os_str().is_empty());
    let files = std::fs::read_dir(folder.unwrap_or(Path::new(".")))?.flatten();
    let mut all: Vec<(i64, PathBuf)> = files
        .filter_map(|file| {
            let file = file.path();
            let time = name(&file)?.strip_prefix(prefix.as_ref()?)?.parse();
            Some((time.ok()?, file))
        })
        .collect();
    all.sort();
    for (_, old) in all.iter().rev().skip(KEPT_UNREADABLE) {
        if let Err(error) = std::fs::remove_file(old) {
            tracing::warn!(path = %old.display(), %error, "an old census file stays");
        }
    }
    Ok(kept)
}
