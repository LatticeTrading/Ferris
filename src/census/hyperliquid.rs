//! Hyperliquid's part of the census: up to 5,000 wallets of the main exchange,
//! read one by one with `clearinghouseState`.
//!
//! **Who.** The wallets of HLP, whoever holds a position already, whoever traded
//! $250,000 or more today or yesterday, and the rest from the leaderboard: the
//! richest of those that traded this month. Account value alone finds little,
//! many of the richest hold nothing, so after the first reading the value of
//! the open positions decides.
//!
//! **How often.** 115 readings a minute, 230 of the address's 1,200 weight. The
//! 600 largest holders come round every 10 minutes, the next 1,600 every 40,
//! everybody else with what is left, at least 14 a minute. A wallet that traded
//! $100,000 or more since its last reading goes before these, but such take no
//! more than a quarter. First of all come the wallets with a position whose
//! liquidation price the mark has passed: it may be gone.
//!
//! Marks and open interest are the values of [`Contexts`]. The markets of
//! builder exchanges are left out: each costs another request per wallet.

use std::{collections::HashMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::{
    sync::broadcast::error::RecvError,
    task::JoinSet,
    time::{Instant, MissedTickBehavior},
};
use tracing::{debug, info, warn};

use super::{
    now,
    trades::{Address, Trade, Trades},
    Account, Handle, Liquidation, MarginMode, Position, Stop, Venue, JOB,
};
use crate::{
    hyperliquid::{
        budget::Budget,
        contexts::Snapshot,
        info::{number, unexpected, For, Info, InfoError, SOURCE},
        Contexts,
    },
    hyperliquid_stats::{HyperliquidStats, HyperliquidStatsError, Period, Trader, Vault},
    recorder::{DAY, MINUTE},
};

const STATE: &str = "clearinghouseState";
/// Hyperliquid's own market making vault. Its children hold the positions.
const HLP: &str = "0xdfc24b077bc1425ad1dea75bcb6f8158e10df303";
const MAX_WALLETS: usize = 5_000;
/// 115 a minute.
const READ_EVERY: Duration = Duration::from_millis(522);
/// Readings under way at once.
const MAX_READING: usize = 4;
/// How many of the largest holders are read how often.
const TIERS: [(usize, i64); 2] = [(600, 10 * MINUTE), (1_600, 40 * MINUTE)];
/// Nobody without a position is read again sooner.
const IDLE_EVERY: i64 = 10 * MINUTE;
/// Nobody at all.
const LEAST_PAUSE: i64 = MINUTE;
/// One that was read because a liquidation price was passed, and has such a
/// position still.
const PASSED_PAUSE: i64 = 10 * MINUTE;
/// Traded since the last reading, dollars.
const TRADED: f64 = 100_000.0;
/// Traded in a UTC day, dollars.
const ACTIVE: f64 = 250_000.0;
/// A wallet that failed this often no longer holds up the first pass.
const MAX_FAILURES: u32 = 3;
const FAILING_PAUSE: Duration = Duration::from_secs(30);

const RANK_EVERY: Duration = Duration::from_secs(60);
/// The ranking comes from Hyperliquid once an hour, what this census saw itself
/// joins it more often.
const LIST_EVERY: Duration = Duration::from_secs(3_600);
const CHOOSE_EVERY: Duration = Duration::from_secs(600);
const LIST_AGAIN_AFTER: Duration = Duration::from_secs(120);
/// As the names of `/v1/hyperliquid/names`.
const MAX_NAME_CHARS: usize = 40;

/// The census of Hyperliquid.
pub struct HyperliquidWallets {
    info: Info,
    contexts: Contexts,
    trades: Trades,
    stats: HyperliquidStats,
}

impl HyperliquidWallets {
    /// `base` is the REST address. `contexts` has to be held open by somebody.
    pub fn new(
        base: &str,
        budget: Budget,
        contexts: Contexts,
        trades: Trades,
        stats: HyperliquidStats,
    ) -> Result<Self, InfoError> {
        Ok(Self {
            info: Info::new(base, budget)?,
            contexts,
            trades,
            stats,
        })
    }

    async fn follow(&self, census: Handle, mut stop: Stop) {
        let mut wallets = Wallets::default();
        for restored in census.restore().accounts {
            if let Ok(address) = restored.account.key.parse() {
                wallets.restore(address, restored.value, restored.read_at);
            }
        }
        let mut trades = self.trades.subscribe();
        let mut marks = self.contexts.updates();
        marks.mark_changed();
        let mut listing = Listing::default();
        let mut work = JoinSet::new();
        let mut read = tokio::time::interval(READ_EVERY);
        let mut rank = tokio::time::interval(RANK_EVERY);
        let mut choose = tokio::time::interval(CHOOSE_EVERY);
        // Made up for, late readings would come too close together.
        for timer in [&mut read, &mut rank, &mut choose] {
            timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
        }
        let mut list_at = Instant::now();
        let mut quiet_until = Instant::now();
        let mut failing = 0;
        loop {
            tokio::select! {
                () = stop.stopped() => return,
                batch = trades.recv() => match batch {
                    Ok(batch) => batch.iter().for_each(|trade| wallets.traded(trade)),
                    Err(RecvError::Lagged(missed)) => debug!(missed, "trades came too fast"),
                    // Cannot happen while `self` has them.
                    Err(RecvError::Closed) => return,
                },
                Ok(()) = marks.changed() => {
                    if let Some(newest) = marks.borrow_and_update().as_ref() {
                        feed_markets(&census, newest);
                        wallets.passed(&census.passed());
                    }
                }
                _ = read.tick() => {
                    if Instant::now() < quiet_until || wallets.reading() >= MAX_READING {
                        continue;
                    }
                    if let Some(address) = wallets.next(now()) {
                        let info = self.info.clone();
                        work.spawn(async move { Done::Read(address, ask(&info, address).await) });
                    }
                }
                _ = rank.tick() => wallets.rank(),
                () = tokio::time::sleep_until(list_at) => {
                    list_at = Instant::now() + LIST_EVERY;
                    let stats = self.stats.clone();
                    work.spawn(async move { Done::Listed(Listing::read(&stats).await) });
                }
                _ = choose.tick() => choose_wallets(&mut wallets, &listing, &census),
                Some(done) = work.join_next() => match done {
                    Ok(Done::Read(address, answer)) => {
                        let found = match answer {
                            Err(InfoError::RateLimited { retry_after }) => {
                                let wait = retry_after.unwrap_or(FAILING_PAUSE);
                                quiet_until = quiet_until.max(Instant::now() + wait);
                                wallets.not_read(address);
                                continue;
                            }
                            Err(error) => {
                                debug!(%address, %error, "a wallet could not be read");
                                failing += 1;
                                if failing >= MAX_FAILURES {
                                    warn!(%error, "Hyperliquid's wallets cannot be read");
                                    failing = 0;
                                    quiet_until = Instant::now() + FAILING_PAUSE;
                                }
                                None
                            }
                            Ok(found) => {
                                failing = 0;
                                Some(found)
                            }
                        };
                        let value = found.as_ref().map(|found| found.value);
                        let read_at = now();
                        if !wallets.settle(address, value, read_at) {
                            continue;
                        }
                        if let Some(found) = found {
                            census.positions(&address.to_string(), read_at, found.positions);
                        }
                        if wallets.is_first_pass_over() {
                            info!(wallets = wallets.holders(), "every wallet was read once");
                            census.first_pass_done();
                        }
                    }
                    Ok(Done::Listed(Ok(new))) => {
                        listing = new;
                        choose_wallets(&mut wallets, &listing, &census);
                    }
                    Ok(Done::Listed(Err(error))) => {
                        warn!(%error, "no ranking of Hyperliquid's wallets");
                        list_at = Instant::now() + LIST_AGAIN_AFTER;
                    }
                    Err(error) => warn!(%error, "a job of Hyperliquid's census ended"),
                },
            }
        }
    }
}

#[async_trait]
impl Venue for HyperliquidWallets {
    fn id(&self) -> &'static str {
        SOURCE
    }

    fn source(&self) -> (&'static str, &'static str) {
        ("Hyperliquid", "https://app.hyperliquid.xyz/")
    }

    async fn run(self: Arc<Self>, census: Handle, stop: Stop) {
        tokio::join!(
            self.trades.run(stop.clone()),
            self.follow(census, stop.clone())
        );
    }
}

enum Done {
    Read(Address, Result<Found, InfoError>),
    Listed(Result<Listing, HyperliquidStatsError>),
}

/// The main exchange's marks and open interest, one side.
fn feed_markets(census: &Handle, newest: &Snapshot) {
    for (coin, context) in newest.iter().filter(|(coin, _)| !coin.contains(':')) {
        if let (Some(mark), Some(coins)) = (context.mark_price(), context.open_interest()) {
            census.market(coin, coin, mark, coins * mark);
        }
    }
}

/// What one reading brought.
#[derive(Debug, PartialEq)]
struct Found {
    positions: Vec<Position>,
    /// Of all of them, dollars.
    value: f64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Holdings {
    asset_positions: Vec<Holding>,
}

#[derive(Deserialize)]
struct Holding {
    position: Value,
}

async fn ask(info: &Info, address: Address) -> Result<Found, InfoError> {
    let user = json!({"user": address.to_string()});
    found(info.ask(For::Job(JOB), STATE, user).await?)
}

fn found(holdings: Holdings) -> Result<Found, InfoError> {
    let mut value = 0.0;
    let mut positions = Vec::with_capacity(holdings.asset_positions.len());
    for Holding { position } in holdings.asset_positions {
        let (Some(coin), Some(size)) = (position["coin"].as_str(), number(&position, "szi")) else {
            return Err(unexpected(STATE, "a position without coin or size"));
        };
        if size == 0.0 {
            continue;
        }
        value += number(&position, "positionValue").unwrap_or_default().abs();
        let leverage = &position["leverage"];
        positions.push(Position {
            market: coin.into(),
            size,
            entry_price: number(&position, "entryPx"),
            liquidation: match number(&position, "liquidationPx") {
                Some(price) => Liquidation::Price(price),
                None => Liquidation::None,
            },
            leverage: number(leverage, "value"),
            margin_mode: match leverage["type"].as_str() {
                Some("cross") => Some(MarginMode::Cross),
                Some("isolated") => Some(MarginMode::Isolated),
                _ => None,
            },
        });
    }
    Ok(Found { positions, value })
}

/// What Hyperliquid's own files say of a wallet.
#[derive(Debug, Clone, Default, PartialEq)]
struct Profile {
    name: Option<String>,
    value: Option<f64>,
    pnl_30d: Option<f64>,
}

/// Hyperliquid's files, as far as the census needs them.
#[derive(Default)]
struct Listing {
    /// Everybody who traded this month, and every open vault.
    profiles: HashMap<Address, Profile>,
    /// HLP's own wallets.
    hlp: Vec<Address>,
    /// Those who traded this month, the richest first.
    ranked: Vec<Address>,
}

impl Listing {
    async fn read(stats: &HyperliquidStats) -> Result<Self, HyperliquidStatsError> {
        let (traders, vaults) = tokio::join!(stats.ranking(), stats.all_vaults());
        let traders = traders?;
        let vaults = vaults
            .inspect_err(|error| warn!(%error, "the census goes on without the vaults"))
            .ok();
        let vaults = vaults.as_ref().map_or(&[][..], |table| table.rows());
        Ok(Self::new(traders.rows(), vaults))
    }

    fn new(traders: &[Trader], vaults: &[Vault]) -> Self {
        let name = |name: &Option<Box<str>>| {
            let name = name.as_deref()?;
            Some(name.chars().take(MAX_NAME_CHARS).collect::<String>())
        };
        let mut listing = Self::default();
        let mut values = Vec::new();
        for row in traders {
            let month = row.performance.of(Period::Month);
            let Ok(address) = row.address.parse() else {
                continue;
            };
            if month.volume.is_none_or(|volume| volume <= 0.0) {
                continue;
            }
            let profile = Profile {
                name: name(&row.name),
                value: row.account_value,
                pnl_30d: month.pnl,
            };
            values.push((address, row.account_value.unwrap_or_default()));
            listing.profiles.insert(address, profile);
        }
        values.sort_by(|a, b| b.1.total_cmp(&a.1));
        listing.ranked = values.into_iter().map(|(address, _)| address).collect();
        for row in vaults.iter().filter(|vault| !vault.closed) {
            let Ok(address) = row.address.parse() else {
                continue;
            };
            let profile = listing.profiles.entry(address).or_insert_with(|| Profile {
                name: None,
                value: row.tvl,
                pnl_30d: row.pnl.of(Period::Month),
            });
            profile.name = name(&row.name).or(profile.name.take());
            if row.is_child() && &*row.leader == HLP {
                listing.hlp.push(address);
            }
        }
        listing
    }
}

/// Decides anew who is followed, and says so to the census.
fn choose_wallets(wallets: &mut Wallets, listing: &Listing, census: &Handle) {
    if listing.ranked.is_empty() {
        // Nothing to replace anybody with yet.
        return;
    }
    for left in wallets.choose(listing) {
        census.forget(&left.to_string());
    }
    for address in wallets.known.keys() {
        let profile = listing.profiles.get(address).cloned().unwrap_or_default();
        let key = address.to_string();
        census.account(Account {
            address: Some(key.clone()),
            key,
            id: None,
            name: profile.name,
            value: profile.value,
            pnl_30d: profile.pnl_30d,
        });
    }
}

#[derive(Debug, Default)]
struct Wallet {
    /// Dollars of open positions at the last reading; `None` before the first.
    open: Option<f64>,
    /// How often it is read, by its place among the holders; `None` for one
    /// that waits its turn with the rest.
    every: Option<i64>,
    /// When it was last read, or could not be.
    tried_at: Option<i64>,
    is_reading: bool,
    failures: u32,
    /// Dollars since the last reading.
    traded: f64,
    /// The mark has passed a liquidation price since the last reading.
    is_passed: bool,
    /// It had when that reading was made.
    was_passed: bool,
    /// Place in the list it came from: the first pass goes by it.
    place: usize,
}

/// The wallets that are followed, and whose turn it is.
#[derive(Default)]
struct Wallets {
    known: HashMap<Address, Wallet>,
    /// Counts the readings, to give each kind its share.
    turn: usize,
    /// The ranking has come, so everybody to follow is known.
    chosen: bool,
    first_pass_over: bool,
    /// UTC day of `today`.
    day: i64,
    /// Dollars each wallet traded.
    today: HashMap<Address, f64>,
    /// The same of the day before, [`ACTIVE`] ones only.
    yesterday: HashMap<Address, f64>,
}

/// Why a wallet is read.
#[derive(Clone, Copy)]
enum Reason {
    /// May have been liquidated.
    Passed,
    /// Never read.
    New,
    /// Traded much since.
    Traded,
    /// A holder whose time has come.
    Due,
    /// Everybody else, the longest unread first.
    Idle,
}

impl Wallet {
    /// The larger the sooner; `None` if this is no reason to read it.
    fn urgency(&self, reason: Reason, now: i64) -> Option<f64> {
        let age = self.tried_at.map_or(i64::MAX, |at| now.saturating_sub(at));
        if self.is_reading || age < LEAST_PAUSE {
            return None;
        }
        match reason {
            Reason::Passed => {
                let is_again = self.was_passed && age < PASSED_PAUSE;
                (self.is_passed && !is_again).then(|| self.open.unwrap_or_default())
            }
            Reason::New => self.open.is_none().then(|| -(self.place as f64)),
            // What it traded over what it held: a market maker turns that over
            // all the time, others trade as much when they are gone. Beyond all
            // of it nothing more can be told, and who waits longest is first.
            Reason::Traded => {
                let open = self.open.filter(|_| self.traded >= TRADED)?;
                let waited = age as f64 / DAY as f64;
                Some((self.traded / open).min(1.0) + waited.min(1.0) / 100.0)
            }
            Reason::Due => {
                let late = age as f64 / self.every? as f64;
                (late >= 1.0).then_some(late)
            }
            Reason::Idle => (self.every.is_none() && age >= IDLE_EVERY).then_some(age as f64),
        }
    }
}

impl Wallets {
    fn restore(&mut self, address: Address, open: f64, read_at: i64) {
        let wallet = Wallet {
            open: Some(open),
            tried_at: Some(read_at),
            ..Wallet::default()
        };
        self.known.insert(address, wallet);
    }

    fn traded(&mut self, trade: &Trade) {
        // Builder exchanges are not read.
        if trade.coin.contains(':') {
            return;
        }
        let day = trade.time.div_euclid(DAY);
        if day > self.day {
            let mut before = std::mem::take(&mut self.today);
            before.retain(|_, volume| *volume >= ACTIVE);
            self.yesterday = if day == self.day + 1 {
                before
            } else {
                HashMap::new()
            };
            self.day = day;
        }
        let notional = trade.notional();
        for address in [trade.buyer, trade.seller] {
            *self.today.entry(address).or_default() += notional;
            if let Some(wallet) = self.known.get_mut(&address) {
                wallet.traded += notional;
            }
        }
    }

    /// Takes in who belongs to the census now, and returns who left it.
    fn choose(&mut self, listing: &Listing) -> Vec<Address> {
        let by_value = |mut wallets: Vec<(Address, f64)>| {
            wallets.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            wallets.into_iter().map(|(address, _)| address)
        };
        let holders = self.known.iter().filter_map(|(address, wallet)| {
            let open = wallet.open.filter(|open| *open > 0.0)?;
            Some((*address, open))
        });
        let holders = by_value(holders.collect());
        let mut active = self.yesterday.clone();
        for (address, volume) in self.today.iter().filter(|(_, volume)| **volume >= ACTIVE) {
            let most = active.entry(*address).or_default();
            *most = most.max(*volume);
        }
        let active = by_value(active.into_iter().collect());
        let mut places = HashMap::with_capacity(MAX_WALLETS);
        for address in (listing.hlp.iter().copied())
            .chain(holders)
            .chain(active)
            .chain(listing.ranked.iter().copied())
        {
            if places.len() == MAX_WALLETS {
                break;
            }
            let place = places.len();
            places.entry(address).or_insert(place);
        }

        let mut left = Vec::new();
        self.known.retain(|address, _| {
            let stays = places.contains_key(address);
            if !stays {
                left.push(*address);
            }
            stays
        });
        for (address, place) in places {
            self.known.entry(address).or_default().place = place;
        }
        self.chosen = true;
        debug!(
            followed = self.known.len(),
            left = left.len(),
            "wallets chosen"
        );
        left
    }

    /// Gives the largest holders their tiers.
    fn rank(&mut self) {
        let mut holders = Vec::new();
        for wallet in self.known.values_mut() {
            wallet.every = None;
            if let Some(open) = wallet.open.filter(|open| *open > 0.0) {
                holders.push((open, wallet));
            }
        }
        holders.sort_unstable_by(|a, b| b.0.total_cmp(&a.0));
        let mut holders = holders.into_iter();
        for (count, every) in TIERS {
            for (_, wallet) in holders.by_ref().take(count) {
                wallet.every = Some(every);
            }
        }
    }

    /// The wallet to read now. [`Self::settle`] or [`Self::not_read`] has to
    /// follow.
    fn next(&mut self, now: i64) -> Option<Address> {
        use Reason::{Due, Idle, New, Passed, Traded};
        // Of eight readings two follow trades, one goes to those without a
        // tier, and five to the tiers. Whoever has nobody leaves his to the others.
        let order = match self.turn % 8 {
            _ if !self.first_pass_over => [New, Traded, Due, Idle],
            0 | 4 => [Traded, Due, New, Idle],
            2 => [New, Idle, Due, Traded],
            _ => [Due, Traded, New, Idle],
        };
        let address = [Passed].into_iter().chain(order).find_map(|reason| {
            let waiting = self
                .known
                .iter()
                .filter_map(|(address, wallet)| Some((*address, wallet.urgency(reason, now)?)));
            let first = waiting.max_by(|a, b| a.1.total_cmp(&b.1));
            first.map(|(address, _)| address)
        })?;
        self.turn += 1;
        self.known.get_mut(&address)?.is_reading = true;
        Some(address)
    }

    /// `keys` are all with a position whose liquidation price was passed.
    fn passed(&mut self, keys: &[String]) {
        for wallet in self.known.values_mut() {
            wallet.is_passed = false;
        }
        for key in keys {
            let address = key.parse().ok();
            if let Some(wallet) = address.and_then(|address| self.known.get_mut(&address)) {
                wallet.is_passed = true;
            }
        }
    }

    fn reading(&self) -> usize {
        self.known.values().filter(|it| it.is_reading).count()
    }

    fn holders(&self) -> usize {
        let open = self.known.values().filter_map(|wallet| wallet.open);
        open.filter(|open| *open > 0.0).count()
    }

    /// The answer about a wallet: the dollars of its positions, or `None` if
    /// there was none. False if it is no longer followed.
    fn settle(&mut self, address: Address, open: Option<f64>, now: i64) -> bool {
        let Some(wallet) = self.known.get_mut(&address) else {
            return false;
        };
        wallet.is_reading = false;
        wallet.tried_at = Some(now);
        if open.is_some() {
            wallet.open = open;
            wallet.failures = 0;
            wallet.traded = 0.0;
            wallet.was_passed = std::mem::take(&mut wallet.is_passed);
        } else {
            wallet.failures += 1;
        }
        true
    }

    /// It was not asked after all.
    fn not_read(&mut self, address: Address) {
        if let Some(wallet) = self.known.get_mut(&address) {
            wallet.is_reading = false;
        }
    }

    /// True once: when nobody is left who was never read.
    fn is_first_pass_over(&mut self) -> bool {
        let is_new = |wallet: &Wallet| wallet.open.is_none() && wallet.failures < MAX_FAILURES;
        if self.first_pass_over || !self.chosen || self.known.values().any(is_new) {
            return false;
        }
        self.first_pass_over = true;
        true
    }
}

#[cfg(test)]
mod tests;
