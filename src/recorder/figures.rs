//! What is worked out once a minute from the newest values: every market in
//! dollars and its changes, each exchange's state, and the hourly totals.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use parking_lot::RwLock;
use rusqlite::Connection;

use super::{
    hour_of,
    live::Live,
    market::{is_dollar, is_main_dollar, Market, Markets, Unit},
    read::{instant, median, value, Of, Total},
    store::or_empty,
    Field, DAY, HOUR, MINUTE,
};
use crate::models::UnifiedMarketType;

/// The windows changes are given for.
pub const WINDOWS: [(&str, i64); 4] = [
    ("1h", HOUR),
    ("4h", 4 * HOUR),
    ("24h", DAY),
    ("7d", 7 * DAY),
];
/// Books are read for markets with at least this much open.
pub const DEPTH_MIN_OI_USD: f64 = 5e6;
const DEPTH_BOOKS: i64 = 24;

/// The state after the last round. One is made each minute.
#[derive(Debug, Clone, Default)]
pub struct Figures {
    /// The last round, ms.
    pub recorded_at: Option<i64>,
    /// The first round ever, ms.
    pub since: Option<i64>,
    /// Coins of the markets recorded in the last day.
    pub coins: usize,
    pub database_bytes: u64,
    pub last_backup_at: Option<i64>,
    pub exchanges: Vec<ExchangeState>,
    /// Every market with a value in the last 10 minutes.
    pub markets: Vec<MarketFigures>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExchangeState {
    pub exchange: String,
    /// Recorded in the last day.
    pub markets: usize,
    pub since: Option<i64>,
    pub last_at: Option<i64>,
    /// Minutes of the last 1,440 with a value.
    pub minutes_24h: usize,
    pub open_interest_since: Option<i64>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MarketFigures {
    pub market: Arc<Market>,
    /// One side, in coins (PEPE, not 1000PEPE).
    pub oi_coins: Option<f64>,
    pub oi_usd: Option<f64>,
    /// Dollars per coin, by this market's own mark price.
    pub price_usd: Option<f64>,
    pub volume_24h_usd: Option<f64>,
    /// Percent a year.
    pub funding: Option<f64>,
    /// Percent over each of [`WINDOWS`], in coins.
    pub oi_change: [Option<f64>; 4],
    pub price_change: [Option<f64>; 4],
    pub depth: Option<DepthFigures>,
}

/// Dollars resting within 1% of mid: the median of up to 24 hourly books.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DepthFigures {
    pub bids: f64,
    pub asks: f64,
    /// `false`: at least this much, because a book ended before 1%.
    pub complete: bool,
}

/// All markets at one instant, each list by id.
pub(super) struct Instant {
    oi: Vec<f32>,
    mark: Vec<f32>,
    funding: Vec<f32>,
    volume: Vec<f32>,
}

impl Instant {
    pub fn read(live: &RwLock<Live>, conn: &Connection, at: i64) -> rusqlite::Result<Self> {
        let read = |field| instant(live, conn, field, at);
        Ok(Self {
            oi: read(Field::OpenInterest)?,
            mark: read(Field::Mark)?,
            funding: read(Field::Funding)?,
            volume: read(Field::Volume)?,
        })
    }

    pub fn prices(&self, markets: &Markets) -> Prices {
        let mut quoted: HashMap<&str, [Vec<f64>; 2]> = HashMap::new();
        for market in markets.iter() {
            let quote = &market.identity.quote;
            if let Some(mark) = value(&self.mark, market.id).filter(|_| is_dollar(quote)) {
                quoted.entry(&market.coin).or_default()[usize::from(!is_main_dollar(quote))]
                    .push(mark / market.coin_units);
            }
        }
        Prices(
            quoted
                .into_iter()
                .filter_map(|(coin, [main, other])| {
                    let price = median(if main.is_empty() { other } else { main })?;
                    (price > 0.0).then(|| (coin.to_string(), price))
                })
                .collect(),
        )
    }

    /// A market's price per coin in dollars, by its own mark.
    pub fn own_price(&self, market: &Market, prices: &Prices) -> Option<f64> {
        let quote = &market.identity.quote;
        let quote_usd = if is_dollar(quote) {
            1.0
        } else {
            prices.of(quote)?
        };
        Some(value(&self.mark, market.id)? / market.coin_units * quote_usd)
    }

    /// Everything but changes and depth.
    fn figures(&self, market: &Arc<Market>, prices: &Prices) -> MarketFigures {
        let coin_price = prices.of(&market.coin);
        let coins_and_dollars = |amount: Option<f64>, unit| match (amount, unit) {
            (Some(amount), Some(Unit::Coins)) => {
                let coins = amount * market.coin_units;
                (Some(coins), coin_price.map(|price| coins * price))
            }
            (Some(amount), Some(Unit::Dollars)) => {
                (coin_price.map(|price| amount / price), Some(amount))
            }
            _ => (None, None),
        };
        let (oi_coins, oi_usd) = coins_and_dollars(value(&self.oi, market.id), market.oi_unit);
        let (_, volume_24h_usd) =
            coins_and_dollars(value(&self.volume, market.id), market.volume_unit);
        MarketFigures {
            market: market.clone(),
            oi_coins,
            oi_usd,
            price_usd: self.own_price(market, prices),
            volume_24h_usd,
            funding: value(&self.funding, market.id),
            oi_change: [None; 4],
            price_change: [None; 4],
            depth: None,
        }
    }

    pub fn markets(&self, markets: &Markets) -> Vec<MarketFigures> {
        let prices = self.prices(markets);
        markets
            .iter()
            .map(|market| self.figures(market, &prices))
            .filter(|row| {
                row.oi_coins.is_some()
                    || row.oi_usd.is_some()
                    || row.price_usd.is_some()
                    || row.volume_24h_usd.is_some()
                    || row.funding.is_some()
            })
            .collect()
    }

    /// Open interest in something proportional to coins. For one kept in
    /// dollars that takes the market's own price of the same moment.
    fn relative_coins(&self, market: &Market) -> Option<f64> {
        let oi = value(&self.oi, market.id)?;
        match market.oi_unit? {
            Unit::Coins => Some(oi),
            Unit::Dollars => Some(oi / value(&self.mark, market.id)?),
        }
    }
}

/// Dollars per coin, by [`Market::coin`].
pub(super) struct Prices(HashMap<String, f64>);

impl Prices {
    pub fn of(&self, coin: &str) -> Option<f64> {
        self.0.get(coin).copied()
    }
}

fn change(now: Option<f64>, then: Option<f64>) -> Option<f64> {
    let change = (now? / then? - 1.0) * 100.0;
    change.is_finite().then_some(change)
}

/// Sums of everything, each exchange and each coin.
pub(super) fn totals(at: i64, rows: &[MarketFigures]) -> Vec<(Of, Total)> {
    #[derive(Default)]
    struct Sum {
        total: Total,
        weight: f64,
        paid: f64,
    }
    let mut sums: BTreeMap<Of, Sum> = BTreeMap::new();
    for row in rows {
        if row.oi_usd.is_none() && row.volume_24h_usd.is_none() {
            continue;
        }
        let market = &row.market;
        for of in [
            Of::All,
            Of::Exchange(market.identity.exchange.clone()),
            Of::Coin(market.coin.clone()),
        ] {
            let sum = sums.entry(of).or_default();
            sum.total.markets += 1;
            for (total, value) in [
                (&mut sum.total.oi_usd, row.oi_usd),
                (&mut sum.total.volume_usd, row.volume_24h_usd),
            ] {
                if let Some(value) = value {
                    *total.get_or_insert(0.0) += value;
                }
            }
            if market.identity.market_type == UnifiedMarketType::Perp {
                if let (Some(oi), Some(funding)) = (row.oi_usd, row.funding) {
                    sum.weight += oi;
                    sum.paid += oi * funding;
                }
            }
        }
    }
    sums.into_iter()
        .map(|(of, sum)| {
            let funding = (sum.weight > 0.0).then(|| sum.paid / sum.weight);
            let time = at;
            (
                of,
                Total {
                    time,
                    funding,
                    ..sum.total
                },
            )
        })
        .collect()
}

/// `depth` is the database whose job reads the books.
pub(super) fn figures(
    live: &RwLock<Live>,
    conn: &Connection,
    depth: &Connection,
    now: i64,
) -> rusqlite::Result<Figures> {
    let at = now.div_euclid(MINUTE) * MINUTE;
    let current = Instant::read(live, conn, at)?;
    let mut rows = current.markets(&live.read().markets);

    for (window, (_, length)) in WINDOWS.into_iter().enumerate() {
        let mut then = at - length;
        if length > DAY {
            // Older than yesterday only full hours are at hand. The nearest.
            then = hour_of(then + HOUR / 2) * HOUR;
        }
        let past = Instant {
            oi: instant(live, conn, Field::OpenInterest, then)?,
            mark: instant(live, conn, Field::Mark, then)?,
            funding: Vec::new(),
            volume: Vec::new(),
        };
        for row in &mut rows {
            let market = &row.market;
            row.oi_change[window] =
                change(current.relative_coins(market), past.relative_coins(market));
            row.price_change[window] = change(
                value(&current.mark, market.id),
                value(&past.mark, market.id),
            );
        }
    }
    for row in &mut rows {
        if row.oi_usd.is_some_and(|oi| oi >= DEPTH_MIN_OI_USD) {
            row.depth = or_empty(median_depth(depth, row.market.id, hour_of(at)))?;
        }
    }

    let fetched = or_empty(oldest_fetched(conn))?;
    let last_backup_at =
        or_empty(conn.query_row("SELECT MAX(backed_up_at) FROM day", [], |row| row.get(0)))?;
    let live = live.read();
    let (exchanges, coins) = states(&live, &fetched, at);
    Ok(Figures {
        recorded_at: live.recorded_at,
        since: exchanges.iter().filter_map(|state| state.since).min(),
        coins,
        database_bytes: 0,
        last_backup_at,
        exchanges,
        markets: rows,
    })
}

fn oldest_fetched(conn: &Connection) -> rusqlite::Result<HashMap<u32, i64>> {
    conn.prepare_cached("SELECT market, oldest FROM backfill WHERE field = ?1 AND oldest NOT NULL")?
        .query_map([Field::OpenInterest as u8], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?
        .collect()
}

fn states(live: &Live, fetched: &HashMap<u32, i64>, at: i64) -> (Vec<ExchangeState>, usize) {
    let state = |exchange: &str| ExchangeState {
        exchange: exchange.to_string(),
        markets: 0,
        since: None,
        last_at: None,
        minutes_24h: live.minutes.get(exchange).map_or(0, |minutes| {
            let last = at / MINUTE;
            minutes.range(last - DAY / MINUTE + 1..=last).count()
        }),
        open_interest_since: None,
        error: live.errors.get(exchange).cloned(),
    };
    let mut exchanges: BTreeMap<&str, ExchangeState> = live
        .errors
        .keys()
        .map(|exchange| (exchange.as_str(), state(exchange)))
        .collect();
    let mut coins = HashSet::new();
    let min = |known: Option<i64>, other: i64| Some(known.map_or(other, |known| known.min(other)));
    for market in live.markets.iter() {
        let exchange = market.identity.exchange.as_str();
        let entry = exchanges.entry(exchange).or_insert_with(|| state(exchange));
        let last_seen = live.markets.last_seen(market.id);
        entry.since = min(entry.since, market.first_seen);
        entry.last_at = entry.last_at.max(Some(last_seen));
        if last_seen > at - DAY {
            entry.markets += 1;
            coins.insert(market.coin.as_str());
        }
        if market.oi_unit.is_some() {
            let oldest = fetched.get(&market.id).copied();
            let first = oldest.map_or(market.first_seen, |oldest| oldest.min(market.first_seen));
            entry.open_interest_since = min(entry.open_interest_since, first);
        }
    }
    (exchanges.into_values().collect(), coins.len())
}

fn median_depth(
    conn: &Connection,
    market: u32,
    hour: i64,
) -> rusqlite::Result<Option<DepthFigures>> {
    let books: Vec<(f64, f64, bool)> = conn
        .prepare_cached(
            "SELECT bids, asks, complete FROM depth WHERE market = ?1 AND hour > ?2 AND hour <= ?3",
        )?
        .query_map((market, hour - DEPTH_BOOKS, hour), |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let side = |side: fn(&(f64, f64, bool)) -> f64| {
        let median = median(books.iter().map(side).collect())?;
        // A short book holds at least what it shows. One above the middle of
        // the list stays there, whatever it really holds.
        let above = |value| books.iter().filter(|book| side(book) < value).count();
        let exact = |book: &(f64, f64, bool)| book.2 || above(side(book)) > books.len() / 2;
        Some((median, books.iter().all(exact)))
    };
    let (Some((bids, bids_exact)), Some((asks, asks_exact))) = (side(|b| b.0), side(|b| b.1))
    else {
        return Ok(None);
    };
    Ok(Some(DepthFigures {
        bids,
        asks,
        complete: bids_exact && asks_exact,
    }))
}
