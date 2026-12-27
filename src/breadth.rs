//! How many of an exchange's coins are above their average, and how many rose,
//! day by day, from the closes that [`DailyCloses`] keeps.
//!
//! A task per exchange asks for the closes of its coins' perpetuals behind what
//! viewers wait for, and notes which markets these are: once one is delisted
//! no catalog says any more that it was a coin's. So a market keeps its past
//! from the day recording started, and what was delisted before is missing.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use serde_json::json;
use tokio::task::JoinHandle;

use crate::{
    daily_closes::{closed_until, DailyCloses},
    exchanges::{registry::ExchangeRegistry, traits::MarketDataExchange},
    models::{AssetClass, FetchMarketsParams, UnifiedMarketType},
    proxy_cache::now_ms,
    recorder::{is_dollar, read::Point, store::Keep, Job, Market, Recorder, StoreError, DAY},
};

pub const EXCHANGES: [&str; 3] = ["binance", "bybit", "hyperliquid"];
/// Closes of a market. The longest average takes the first 200.
const DAYS: i64 = 1_000;
/// A day with fewer coins has no point.
const MIN_COINS: u32 = 30;
/// How often new listings are looked for, and a list that failed.
const LIST_EVERY: Duration = Duration::from_secs(3_600);
const RETRY: Duration = Duration::from_secs(300);

/// Perpetuals of coins, by their number in the recorder.
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS breadth_market (
    market INTEGER PRIMARY KEY
) WITHOUT ROWID;
";

/// The running job. [`Breadth::stop`] it before the recorder.
pub struct Breadth {
    tasks: Vec<JoinHandle<()>>,
}

impl Breadth {
    /// Asks for closes only where this process has to do [`Job::Closes`].
    pub fn start(registry: &ExchangeRegistry, closes: &DailyCloses) -> Self {
        let mut tasks = Vec::new();
        if closes.recorder().runs(Job::Closes) {
            let exchanges = EXCHANGES.into_iter().filter(|id| closes.has(id));
            for exchange in exchanges.filter_map(|id| registry.get(id)) {
                tasks.push(tokio::spawn(run(exchange, closes.clone())));
            }
        }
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

async fn run(exchange: Arc<dyn MarketDataExchange>, closes: DailyCloses) {
    loop {
        let wait = match ask(&*exchange, &closes).await {
            Ok(()) => LIST_EVERY,
            Err(error) => {
                tracing::warn!(exchange = exchange.id(), %error, "no markets for the breadth");
                RETRY
            }
        };
        tokio::time::sleep(wait).await;
    }
}

/// Notes the perpetuals of coins and asks for the closes of all that trade.
async fn ask(exchange: &dyn MarketDataExchange, closes: &DailyCloses) -> anyhow::Result<()> {
    let recorder = closes.recorder();
    // The first round names the markets.
    let figures = recorder.figures().await?;
    let catalog = exchange.fetch_markets(FetchMarketsParams {
        params: json!({}),
        include_inactive: false,
    });
    let (mut coins, mut others) = (Vec::new(), Vec::new());
    for market in catalog.await?.markets {
        let ids = market.identity.as_ref();
        let Some(known) = ids.and_then(|ids| recorder.market(&ids.market_id)) else {
            continue;
        };
        match market.asset_class {
            Some(AssetClass::Crypto) if is_dollar_perpetual(&known) => coins.push(known),
            // One the exchange files anew leaves the count.
            Some(_) => others.push(known.id),
            // It does not say this time.
            None => {}
        }
    }
    let ids: Vec<u32> = coins.iter().map(|market| market.id).collect();
    let store = recorder.store(true)?;
    store.create(SCHEMA).await?;
    store.keep("breadth_market", Keep::Whole).await?;
    store
        .write(move |db| {
            let mut insert = db.prepare("INSERT OR IGNORE INTO breadth_market VALUES (?1)")?;
            for market in ids {
                insert.execute([market])?;
            }
            let mut delete = db.prepare("DELETE FROM breadth_market WHERE market = ?1")?;
            for market in others {
                delete.execute([market])?;
            }
            Ok(())
        })
        .await?;

    // The largest first, as the job that compares markets wants them.
    let volumes: HashMap<u32, f64> = figures
        .markets
        .iter()
        .filter_map(|row| Some((row.market.id, row.volume_24h_usd?)))
        .collect();
    let volume = |market: &Market| volumes.get(&market.id).copied().unwrap_or(0.0);
    coins.sort_by(|a, b| volume(b).total_cmp(&volume(a)));
    let ids = coins.iter().map(|market| &*market.identity.market_id);
    closes.want_last(exchange.id(), ids, DAYS);
    Ok(())
}

/// Of a coin's markets settled in dollars. Those of Hyperliquid's builders
/// have their dex before the name.
fn is_dollar_perpetual(market: &Market) -> bool {
    let ids = &market.identity;
    ids.market_type == UnifiedMarketType::Perp
        && is_dollar(&ids.quote)
        && ids.settle.as_deref().is_none_or(is_dollar)
        && !(ids.exchange == "hyperliquid" && ids.native_id.contains(':'))
}

/// What is counted of a day's closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Measure {
    /// Closed above the average of so many closes, its own among them.
    Above(usize),
    /// Closed higher than the day before.
    Up,
}

/// A share of the coins that could be counted, by day.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Share {
    /// Start of the day in ms, and a fraction of 1.
    pub history: Vec<(i64, f64)>,
    /// Coins in the last point.
    pub coins: u32,
}

/// The closes of an exchange's coins: of each coin its markets, the one with
/// the longest past first.
pub struct Coins(Vec<Vec<Vec<Point>>>);

impl Coins {
    /// Reads them from the recorder's database.
    pub async fn read(recorder: &Recorder, exchange: &str) -> Result<Self, StoreError> {
        let counted: HashSet<u32> = recorder
            .store(recorder.runs(Job::Closes))?
            .read(|conn| {
                conn.prepare("SELECT market FROM breadth_market")?
                    .query_map([], |row| row.get(0))?
                    .collect()
            })
            .await?;
        let mut markets = recorder.markets();
        markets
            .retain(|market| market.identity.exchange == exchange && counted.contains(&market.id));
        let ids = markets.iter().map(|m| m.identity.market_id.clone());
        let until = closed_until(now_ms() as i64);
        let mut closes = recorder.closes(ids.collect(), 0, until).await?;
        let mut coins: BTreeMap<&str, Vec<Vec<Point>>> = BTreeMap::new();
        for market in &markets {
            let points = closes.remove(&market.identity.market_id);
            if let Some(points) = points.map(|closes| closes.points) {
                coins.entry(&market.coin).or_default().push(points);
            }
        }
        Ok(Self::new(coins.into_values().collect()))
    }

    pub fn new(mut coins: Vec<Vec<Vec<Point>>>) -> Self {
        for markets in &mut coins {
            markets.sort_by_key(|points| std::cmp::Reverse(points.len()));
        }
        Self(coins)
    }

    /// A coin counts once a day, by the first of its markets that has every
    /// close the measure needs.
    pub fn share(&self, measure: Measure) -> Share {
        // By day: coins that did, and coins counted.
        let mut days: BTreeMap<i64, (u32, u32)> = BTreeMap::new();
        for markets in &self.0 {
            let mut of_coin: BTreeMap<i64, bool> = BTreeMap::new();
            for points in markets {
                answers(points, measure, |day, did| {
                    of_coin.entry(day).or_insert(did);
                });
            }
            for (day, did) in of_coin {
                let (yes, all) = days.entry(day).or_default();
                *yes += u32::from(did);
                *all += 1;
            }
        }
        // The closes of a new day come in one by one, and those that are there
        // speak for nobody else.
        if let Some((&last, &(_, coins))) = days.last_key_value() {
            let before = days.get(&(last - DAY)).map_or(0, |(_, coins)| *coins);
            if f64::from(coins) < 0.9 * f64::from(before) {
                days.remove(&last);
            }
        }
        days.retain(|_, (_, coins)| *coins >= MIN_COINS);
        Share {
            coins: days.last_key_value().map_or(0, |(_, (_, coins))| *coins),
            history: days
                .into_iter()
                .map(|(day, (yes, coins))| (day, f64::from(yes) / f64::from(coins)))
                .collect(),
        }
    }
}

/// Calls `found` for every day of one market the measure can be told of: a
/// missing close leaves out all days that need it.
fn answers(points: &[Point], measure: Measure, mut found: impl FnMut(i64, bool)) {
    let needed = match measure {
        Measure::Above(days) => days,
        Measure::Up => 2,
    };
    let mut start = 0;
    let mut sum = 0.0;
    for (at, point) in points.iter().enumerate() {
        if at > 0 && point.time != points[at - 1].time + DAY {
            (start, sum) = (at, 0.0);
        }
        sum += point.value;
        if at - start == needed {
            sum -= points[start].value;
            start += 1;
        }
        if at + 1 - start < needed {
            continue;
        }
        let against = match measure {
            // What rounding leaves of a price that stands still is no rise.
            Measure::Above(days) => sum / days as f64 * (1.0 + 1e-9),
            Measure::Up => points[at - 1].value,
        };
        found(point.time, point.value > against);
    }
}

/// Whether the newest day that should be there by now is missing.
pub fn is_behind(share: &Share, now: i64) -> bool {
    // The closes of a day are in within hours, Hyperliquid's last.
    const PATIENCE: i64 = DAY / 4;
    let expected = closed_until(now - PATIENCE) - DAY;
    share.history.last().is_none_or(|(day, _)| *day < expected)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn closes(from: i64, values: impl IntoIterator<Item = f64>) -> Vec<Point> {
        let days = (from..).map(|day| day * DAY);
        days.zip(values)
            .map(|(time, value)| Point { time, value })
            .collect()
    }

    /// Coins of one market each.
    fn coins(all: impl IntoIterator<Item = Vec<Point>>) -> Coins {
        Coins::new(all.into_iter().map(|points| vec![points]).collect())
    }

    #[test]
    fn a_day_counts_the_coins_with_a_full_average() {
        // Thirty that rise, ten that fall, ten that stand still, and ten
        // listed on the 60th day.
        let rising = (0..30).map(|_| closes(0, (0..100).map(|day| 100.0 + f64::from(day))));
        let falling = (0..10).map(|_| closes(0, (0..100).map(|day| 200.0 - f64::from(day))));
        let still = (0..10).map(|_| closes(0, [0.1; 100]));
        let new = (0..10).map(|_| closes(60, (0..40).map(|day| 1.0 + f64::from(day))));
        let coins = coins(rising.chain(falling).chain(still).chain(new));

        let above = coins.share(Measure::Above(50));
        assert_eq!(above.history.len(), 51);
        assert_eq!(above.history[0], (49 * DAY, 0.6));
        assert_eq!(above.history[50], (99 * DAY, 0.6));
        assert_eq!(above.coins, 50);
        assert!(coins.share(Measure::Above(200)).history.is_empty());

        let up = coins.share(Measure::Up);
        assert_eq!(up.history[0], (DAY, 0.6));
        // Not yet on the first day of the new ones.
        assert_eq!(up.history[59], (60 * DAY, 0.6));
        assert_eq!(up.history[60], (61 * DAY, 40.0 / 60.0));
        assert_eq!(up.coins, 60);
    }

    #[test]
    fn the_average_is_of_the_last_closes_and_its_own_day() {
        // 1, 2, 3 and so on, and a last close of its own.
        let last_is = |last: f64| {
            let all = (0..30).map(|_| closes(0, (1..50).map(f64::from).chain([last])));
            coins(all).share(Measure::Above(50)).history
        };
        // 49 closes come to 1,225: the fiftieth is above the average from 25.
        assert_eq!(last_is(25.01), [(49 * DAY, 1.0)]);
        assert_eq!(last_is(25.0), [(49 * DAY, 0.0)]);
    }

    #[test]
    fn a_missing_close_costs_every_day_that_needs_it() {
        let holed = || {
            let mut points = closes(0, (0..120).map(f64::from));
            points.remove(60);
            points
        };
        let coins = coins((0..30).map(|_| holed()));
        let days = |measure| {
            let share = coins.share(measure);
            let days = share.history.into_iter().map(|(time, _)| time / DAY);
            days.collect::<Vec<_>>()
        };
        let full: Vec<_> = (49..60).chain(110..120).collect();
        assert_eq!(days(Measure::Above(50)), full);
        let pairs: Vec<_> = (1..60).chain(62..120).collect();
        assert_eq!(days(Measure::Up), pairs);
    }

    #[test]
    fn a_coin_counts_once_and_its_next_market_goes_on() {
        // Its first market falls and is delisted on the 40th day, the second
        // rises from the 20th on.
        let coin = || {
            let old = closes(0, (0..40).map(|day| 100.0 - f64::from(day)));
            let new = closes(20, (0..30).map(|day| 1.0 + f64::from(day)));
            vec![new, old]
        };
        let coins = Coins::new((0..30).map(|_| coin()).collect());
        let up = coins.share(Measure::Up);
        assert_eq!((up.history.len(), up.coins), (49, 30));
        assert_eq!(up.history[38], (39 * DAY, 0.0));
        assert_eq!(up.history[39], (40 * DAY, 1.0));
    }

    #[test]
    fn thin_days_and_a_day_half_loaded_have_no_point() {
        let of_days = |count: usize, days: usize| {
            (0..count).map(move |_| closes(0, (0..days).map(|day| day as f64)))
        };
        let share = coins(of_days(29, 10)).share(Measure::Up);
        assert_eq!(share, Share::default());

        // 35 of 40 have the last day, then 36.
        let last = |loaded| {
            let all = of_days(loaded, 10).chain(of_days(40 - loaded, 9));
            coins(all).share(Measure::Up).history.last().unwrap().0
        };
        assert_eq!((last(35), last(36)), (8 * DAY, 9 * DAY));
    }

    #[test]
    fn a_day_is_late_some_hours_after_it_ended() {
        let midnight = 20_000 * DAY;
        let share = |day: i64| Share {
            history: vec![(day, 0.5)],
            coins: 40,
        };
        let hour = DAY / 24;
        assert!(!is_behind(&share(midnight - 2 * DAY), midnight + hour));
        assert!(is_behind(&share(midnight - 2 * DAY), midnight + 7 * hour));
        assert!(!is_behind(&share(midnight - DAY), midnight + 7 * hour));
        assert!(is_behind(&Share::default(), midnight));
    }
}
