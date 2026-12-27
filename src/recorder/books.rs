//! The job `books`: what rests near the price, and whether an exchange's
//! volume moves with the others'.
//!
//! Every market with at least $5M open has its minute of the hour in which its
//! book is read, so the requests are spread evenly and a restart changes
//! nothing. BTC, ETH and SOL are read every 5 minutes on every exchange. Once
//! an hour the one-minute BTC volumes of the exchanges are compared.

use std::{collections::VecDeque, ops::RangeInclusive, sync::Arc, time::Duration};

use serde_json::{json, Value};
use tokio::{sync::broadcast::error::RecvError, task::JoinHandle};

use super::{
    compared::{main_market, MAJORS},
    figures::{Figures, MarketFigures, DEPTH_MIN_OI_USD},
    hour_of,
    market::{is_dollar, Market},
    rounds::next_round,
    Job, Keep, Recorder, StoreError, HOUR, MINUTE,
};
use crate::{
    exchanges::{
        budget::{refusal, Ban},
        registry::ExchangeRegistry,
        traits::ExchangeError,
        traits::MarketDataExchange,
    },
    hyperliquid::budget::{budget, weight},
    impact,
    models::{CcxtOrderBook, FetchOhlcvParams},
    orderbook::{AmountUnit, LiquidityKind},
    proxy_cache::now_ms,
    realtime::{RealtimeChannel, RealtimeService, RealtimeTopic, RealtimeUpdate},
    sources,
};

/// Exchanges with an order book, and how many levels a side they are asked for;
/// `None` where they send all they have.
const EXCHANGES: [(&str, Option<usize>); 12] = [
    ("binance", Some(1_000)),
    ("bybit", Some(5_000)),
    ("hyperliquid", Some(20)),
    ("aster", Some(1_000)),
    ("kucoin", Some(100)),
    ("bitfinex", Some(250)),
    ("lighterxyz", Some(10_000)),
    ("extended", Some(1_000)),
    ("apex", Some(200)),
    ("nado", Some(100)),
    ("phoenix", None),
    ("txflow", Some(200)),
];
/// Over REST these two end within 2 basis points of BTC's mid. Their live books
/// reach past 1%, and begin with a whole one.
const LIVE: [&str; 2] = ["lighterxyz", "txflow"];
const MAJORS_EVERY: i64 = 5;
const TIMEOUT: Duration = Duration::from_secs(20);
/// A market whose book did not come is tried in the next minutes too.
const TRIES: u8 = 3;
/// After an exchange refused a request for its rate.
const PAUSE: i64 = 10 * MINUTE;
/// Minutes that passed while the exchange was slow, or paused, are made up for.
const LATE: i64 = 15;
/// A minute's books start within this time of it.
const WITHIN: Duration = Duration::from_secs(45);
/// Relative, so that a price on the edge of two levels falls into the right one.
const ROUNDING: f64 = 1e-9;
/// Longest wait for a place in Hyperliquid's budget.
const BUDGET_PATIENCE: Duration = Duration::from_secs(60);
const CATALOG_PATIENCE: Duration = Duration::from_secs(3);
/// The lists of markets are loaded first.
const COMPARE_AFTER: Duration = Duration::from_secs(120);

/// Volumes are compared over so many whole minutes.
const TIMING_MINUTES: i64 = 200;
/// Fewer say nothing: short pieces of the same two exchanges differ widely.
const TIMING_LEAST: usize = 150;
/// The minute of the hour in which they are compared.
const TIMING_AT: i64 = 7 * MINUTE;

/// What one book showed.
#[derive(Debug, Clone, PartialEq)]
pub struct Book {
    pub market_id: String,
    /// ms.
    pub at: i64,
    /// Between the best prices, in basis points of mid.
    pub spread_bps: f64,
    pub one_percent: Resting,
    pub ten_bps: Resting,
}

/// Dollars within a band around mid.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Resting {
    pub bids: f64,
    pub asks: f64,
    /// Whether the book reached the end of the band on both sides.
    pub complete: bool,
}

/// The running job. [`Books::stop`] it before the recorder.
pub struct Books {
    tasks: Vec<JoinHandle<()>>,
}

impl Books {
    /// Starts nothing unless this process does the job.
    pub fn start(
        recorder: &Recorder,
        registry: &Arc<ExchangeRegistry>,
        realtime: &RealtimeService,
    ) -> Self {
        let mut tasks = Vec::new();
        if recorder.runs(Job::Books) {
            for ((id, levels), place) in EXCHANGES.into_iter().zip(0..) {
                let Some(exchange) = registry.get(id).filter(|_| !sources::is_off(id)) else {
                    continue;
                };
                let reader = Reader {
                    ban: recorder.ban(id),
                    recorder: recorder.clone(),
                    exchange,
                    live: LIVE.contains(&id).then(|| realtime.clone()),
                    levels,
                    place,
                };
                tasks.push(tokio::spawn(reader.run()));
            }
            tasks.push(tokio::spawn(compare_volumes(
                recorder.clone(),
                registry.clone(),
            )));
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

struct Reader {
    recorder: Recorder,
    ban: Arc<Ban>,
    exchange: Arc<dyn MarketDataExchange>,
    live: Option<RealtimeService>,
    levels: Option<usize>,
    /// Among the exchanges, so that they don't all start together.
    place: i64,
}

/// The minute of the hour of a market. Multiplying by the golden ratio spreads
/// any set of ids evenly.
fn minute_of(id: u32) -> i64 {
    (i64::from(id.wrapping_mul(2_654_435_769)) * 60) >> 32
}

/// Markets whose book is due in one of these minutes.
fn due<'a>(
    figures: &'a Figures,
    exchange: &str,
    place: i64,
    minutes: RangeInclusive<i64>,
) -> Vec<&'a MarketFigures> {
    let majors = MAJORS.map(|coin| main_market(&figures.markets, exchange, coin));
    let is_major = |row: &MarketFigures| {
        majors
            .iter()
            .flatten()
            .any(|major| major.market.id == row.market.id)
    };
    let others = figures.markets.iter().filter(|row| {
        row.market.identity.exchange == exchange
            && row.oi_usd.is_some_and(|oi| oi >= DEPTH_MIN_OI_USD)
            && minutes
                .clone()
                .any(|minute| minute.rem_euclid(60) == minute_of(row.market.id))
            && !is_major(row)
    });
    let majors_due = minutes
        .clone()
        .any(|minute| (minute - place).rem_euclid(MAJORS_EVERY) == 0);
    let majors = majors.iter().flatten().copied().filter(|_| majors_due);
    majors.chain(others).collect()
}

/// Dollars a unit of the market's quote is worth.
fn quote_usd(row: &MarketFigures, mid: f64) -> Option<f64> {
    if is_dollar(&row.market.identity.quote) {
        return Some(1.0);
    }
    Some(row.price_usd? * row.market.coin_units / mid)
}

impl Reader {
    async fn run(self) {
        let id = self.exchange.id();
        let mut again: Vec<(MarketFigures, u8)> = Vec::new();
        let mut paused_until = i64::MIN;
        let mut done: Option<i64> = None;
        loop {
            let (slot, wait) = next_round(now_ms() as i64, 3_000 + self.place * 500);
            tokio::time::sleep(wait).await;
            let Ok(figures) = self.recorder.figures().await else {
                return;
            };
            if slot < paused_until || self.ban.until().is_some() {
                continue;
            }
            let minute = slot / MINUTE;
            let first = done.map_or(minute, |done| (done + 1).max(minute - LATE));
            done = Some(minute);
            let mut markets: VecDeque<_> = again.drain(..).collect();
            for row in due(&figures, id, self.place, first..=minute) {
                if !markets
                    .iter()
                    .any(|(old, _)| old.market.id == row.market.id)
                {
                    markets.push_back((row.clone(), 1));
                }
            }
            let gap = WITHIN / (markets.len() as u32).max(1);
            let mut books = Vec::with_capacity(markets.len());
            while let Some((row, tries)) = markets.pop_front() {
                let started = tokio::time::Instant::now();
                match self.read(&row, slot).await {
                    Ok(book) => books.push(book),
                    Err(error) => {
                        let error = error.to_string();
                        let market = &row.market.identity.market_id;
                        if let Some(refused) = refusal(&error) {
                            if refused.is_ban {
                                self.ban.banned(refused.retry_after);
                            }
                            tracing::warn!(
                                exchange = id,
                                error,
                                "books wait: refused for the rate"
                            );
                            paused_until = slot + PAUSE;
                            again.push((row, tries));
                            again.extend(markets);
                            break;
                        }
                        tracing::debug!(market, error, tries, "a book was not read");
                        if tries < TRIES {
                            again.push((row, tries + 1));
                        }
                    }
                }
                tokio::time::sleep_until(started + gap).await;
            }
            if !books.is_empty() {
                if let Err(error) = self.recorder.record_books(books).await {
                    tracing::error!(exchange = id, %error, "books were not stored");
                }
            }
        }
    }

    async fn read(&self, row: &MarketFigures, at: i64) -> Result<Book, ExchangeError> {
        let market = &row.market;
        let mut book = self.fetch(market, None).await?;
        let mut whole = Whole::of(&book, self.levels);
        let mut widened = Vec::new();
        if self.exchange.id() == "hyperliquid" {
            // 20 levels of a tick each end long before 1%. With fewer digits
            // each is ten times as wide, and begins at the same best price.
            for figures in [4, 3] {
                let read = measure(&book, whole, &widened, row, at);
                if read.is_ok_and(|book| book.one_percent.complete) {
                    break;
                }
                let wider = self.fetch(market, Some(figures)).await?;
                whole = Whole::of(&wider, self.levels);
                widened.push(Widened {
                    bids: book.bids.len(),
                    asks: book.asks.len(),
                    figures,
                });
                impact::widen(&mut book, &wider)
                    .map_err(|error| ExchangeError::UpstreamData(error.to_string()))?;
            }
        }
        measure(&book, whole, &widened, row, at)
            .map_err(|error| ExchangeError::UpstreamData(error.into()))
    }

    async fn fetch(
        &self,
        market: &Market,
        figures: Option<u8>,
    ) -> Result<CcxtOrderBook, ExchangeError> {
        if let Some(live) = &self.live {
            return in_time(first_live(live, market, self.levels)).await;
        }
        let mut request = impact::book_request(handle(market), &profile(market), self.levels);
        if let Some(figures) = figures {
            request.params["nSigFigs"] = figures.into();
        }
        if self.exchange.id() == "hyperliquid" {
            ask_hyperliquid("l2Book", 0).await?;
        }
        let book = in_time(self.exchange.fetch_order_book(request.clone())).await?;
        if book.metadata.liquidity_kind != LiquidityKind::Unknown {
            return Ok(book);
        }
        // Whether Extended only quotes this market was read too long ago. This
        // request had it read again.
        tokio::time::sleep(CATALOG_PATIENCE).await;
        in_time(self.exchange.fetch_order_book(request)).await
    }
}

/// The first book of a live feed, which ends with this unless someone watches it.
async fn first_live(
    live: &RealtimeService,
    market: &Market,
    levels: Option<usize>,
) -> Result<CcxtOrderBook, ExchangeError> {
    let topic = RealtimeTopic {
        exchange: market.identity.exchange.clone(),
        symbol: handle(market).to_string(),
        params: json!({"amountUnit": "base", "limit": levels}),
    };
    let mut feed = live.subscribe(RealtimeChannel::OrderBook, topic).await?;
    loop {
        match feed.receiver.recv().await {
            Ok(RealtimeUpdate::OrderBook(book)) => return Ok(Arc::unwrap_or_clone(book)),
            Ok(RealtimeUpdate::Error(error)) => {
                return Err(ExchangeError::UpstreamConnection(error.to_string()));
            }
            Ok(_) | Err(RecvError::Lagged(_)) => {}
            Err(RecvError::Closed) => {
                return Err(ExchangeError::UpstreamConnection("the feed ended".into()));
            }
        }
    }
}

/// Contracts margined in their own coin have lists of their own.
fn profile(market: &Market) -> Value {
    let identity = &market.identity;
    if identity.settle.as_ref() != Some(&identity.base) {
        return json!({});
    }
    match identity.exchange.as_str() {
        "binance" => json!({"subType": "inverse"}),
        "bybit" => json!({"category": "inverse"}),
        _ => json!({}),
    }
}

/// What the exchange's adapter knows a market by.
fn handle(market: &Market) -> &str {
    let identity = &market.identity;
    match identity.exchange.as_str() {
        "phoenix" | "txflow" => &identity.symbol,
        _ => &identity.market_id,
    }
}

async fn in_time<T>(
    answer: impl std::future::Future<Output = Result<T, ExchangeError>>,
) -> Result<T, ExchangeError> {
    tokio::time::timeout(TIMEOUT, answer)
        .await
        .unwrap_or_else(|_| {
            let seconds = TIMEOUT.as_secs();
            let message = format!("no answer within {seconds} s");
            Err(ExchangeError::UpstreamConnection(message))
        })
}

/// Background work gives way to viewers.
async fn ask_hyperliquid(kind: &'static str, rows: usize) -> Result<(), ExchangeError> {
    let until = tokio::time::Instant::now() + BUDGET_PATIENCE;
    loop {
        match budget().ask("books", weight(kind, rows)) {
            Ok(spent) => {
                spent.for_ccxt(kind);
                return Ok(());
            }
            Err(refused) => {
                let wait = refused.retry_after.unwrap_or(BUDGET_PATIENCE);
                if tokio::time::Instant::now() + wait > until {
                    return Err(ExchangeError::Internal(
                        "no room in Hyperliquid's budget".into(),
                    ));
                }
                tokio::time::sleep(wait).await;
            }
        }
    }
}

/// Whether nothing lies beyond the last level of a side: the exchange gave
/// fewer levels than it was asked for.
#[derive(Debug, Clone, Copy, Default)]
struct Whole {
    bids: bool,
    asks: bool,
}

impl Whole {
    fn of(book: &CcxtOrderBook, levels: Option<usize>) -> Self {
        let is_whole = |side: &[(f64, f64)]| levels.is_some_and(|levels| side.len() < levels);
        Self {
            bids: is_whole(&book.bids),
            asks: is_whole(&book.asks),
        }
    }
}

/// From these levels on, each stands for all prices that round to its own at
/// so many significant digits: bids down, asks up.
#[derive(Debug, Clone, Copy)]
struct Widened {
    bids: usize,
    asks: usize,
    figures: u8,
}

/// How far apart prices of so many digits are.
fn step(price: f64, figures: u8) -> f64 {
    10_f64.powi(price.log10().floor() as i32 + 1 - i32::from(figures))
}

/// Dollars between the best price and `edge`, the levels being further from
/// the first. Of a wide level that `edge` cuts, the part before it counts, as
/// if its coins lay evenly. `figures` says how wide a level is.
fn resting(levels: &[(f64, f64)], edge: f64, figures: impl Fn(usize) -> Option<u8>) -> f64 {
    let is_bid = levels.first().is_some_and(|(best, _)| *best > edge);
    let inside = |price: f64| if is_bid { price >= edge } else { price <= edge };
    let mut resting = 0.0;
    let mut before = None;
    for (place, &(end, amount)) in levels.iter().enumerate() {
        if inside(end) {
            resting += end * amount;
            before = Some(end);
            continue;
        }
        // It starts where the level before ends, or later if nothing lies in
        // between.
        if let Some((figures, before)) = figures(place).zip(before) {
            let start = if is_bid {
                before.min(end + step(end * (1.0 + ROUNDING), figures))
            } else {
                before.max(end - step(end * (1.0 - ROUNDING), figures))
            };
            if inside(start) && start != end {
                resting += edge * amount * (edge - start) / (end - start);
            }
        }
        break;
    }
    resting
}

fn measure(
    book: &CcxtOrderBook,
    whole: Whole,
    widened: &[Widened],
    row: &MarketFigures,
    at: i64,
) -> Result<Book, &'static str> {
    if book.metadata.amount_unit != AmountUnit::Base {
        return Err("a book that does not count coins");
    }
    if book.metadata.liquidity_kind != LiquidityKind::OrderBook {
        return Err("a book of quotes, or perhaps one");
    }
    let best = |side: &[(f64, f64)]| Some(side.iter().find(|(_, amount)| *amount > 0.0)?.0);
    let (Some(bid), Some(ask)) = (best(&book.bids), best(&book.asks)) else {
        return Err("a book with an empty side");
    };
    if !(bid > 0.0 && ask >= bid && ask.is_finite()) {
        return Err("a crossed book");
    }
    let mid = bid + (ask - bid) / 2.0;
    let dollar = quote_usd(row, mid).ok_or("no price of the quote")?;
    let within = |part: f64| {
        let (low, high) = (mid * (1.0 - part), mid * (1.0 + part));
        let figures = |place: usize, first: fn(&Widened) -> usize| {
            let own = widened.iter().rev().find(|wide| first(wide) <= place);
            own.map(|wide| wide.figures)
        };
        let ends_beyond = |levels: &[(f64, f64)], beyond: &dyn Fn(f64) -> bool| {
            levels.last().is_some_and(|(price, _)| beyond(*price))
        };
        Resting {
            bids: resting(&book.bids, low, |place| figures(place, |wide| wide.bids)) * dollar,
            asks: resting(&book.asks, high, |place| figures(place, |wide| wide.asks)) * dollar,
            complete: (whole.bids || ends_beyond(&book.bids, &|price| price < low))
                && (whole.asks || ends_beyond(&book.asks, &|price| price > high)),
        }
    };
    Ok(Book {
        market_id: row.market.identity.market_id.clone(),
        at,
        spread_bps: (ask - bid) / mid * 10_000.0,
        one_percent: within(0.01),
        ten_bps: within(0.001),
    })
}

async fn compare_volumes(recorder: Recorder, registry: Arc<ExchangeRegistry>) {
    if let Ok(store) = recorder.store(true) {
        let daily = Keep::Daily {
            column: "hour",
            unit: HOUR,
        };
        if let Err(error) = store.keep("volume_timing", daily).await {
            tracing::error!(%error, "comparisons of volumes stay out of the backups");
        }
    }
    tokio::time::sleep(COMPARE_AFTER).await;
    let mut compared = last_comparison(&recorder).await;
    loop {
        let now = now_ms() as i64;
        let hour = hour_of(now - TIMING_AT);
        if compared.is_some_and(|last| last >= hour) {
            let next = (hour + 1) * HOUR + TIMING_AT;
            tokio::time::sleep(Duration::from_millis((next - now).max(1_000) as u64)).await;
            continue;
        }
        let Ok(figures) = recorder.figures().await else {
            return;
        };
        let volumes = volumes(&recorder, &registry, &figures, now).await;
        if volumes.len() < 2 {
            // Right after a first start there are no markets yet.
            tokio::time::sleep(Duration::from_secs(60)).await;
            continue;
        }
        if let Err(error) = store_timings(&recorder, hour, timings(&volumes)).await {
            tracing::error!(%error, "the comparison of volumes was not stored");
        }
        compared = Some(hour);
    }
}

async fn last_comparison(recorder: &Recorder) -> Option<i64> {
    let store = recorder.store(true).ok()?;
    let newest = "SELECT MAX(hour) FROM volume_timing";
    let read = store.read(move |db| db.query_row(newest, [], |row| row.get(0)));
    read.await.ok().flatten()
}

/// An exchange's volume of each minute, oldest first; `None` if it gave too few.
struct Volumes {
    exchange: String,
    /// Of BTC in 24 hours, to find the largest.
    day_usd: f64,
    minutes: Option<Vec<f64>>,
}

/// Of each exchange's main BTC market.
async fn volumes(
    recorder: &Recorder,
    registry: &ExchangeRegistry,
    figures: &Figures,
    now: i64,
) -> Vec<Volumes> {
    let mut volumes = Vec::new();
    let until = now.div_euclid(MINUTE) * MINUTE;
    let since = until - TIMING_MINUTES * MINUTE;
    for (id, _) in EXCHANGES {
        let Some(exchange) = registry.get(id).filter(|_| !sources::is_off(id)) else {
            continue;
        };
        let ban = recorder.ban(id);
        if ban.until().is_some() {
            continue;
        }
        let Some(row) = main_market(&figures.markets, id, MAJORS[0]) else {
            continue;
        };
        let request = FetchOhlcvParams {
            symbol: handle(&row.market).to_string(),
            timeframe: Some("1m".into()),
            since: Some(since as u64),
            limit: Some(TIMING_MINUTES as usize),
            params: json!({}),
        };
        let minutes = async {
            if id == "hyperliquid" {
                ask_hyperliquid("candleSnapshot", TIMING_MINUTES as usize).await?;
            }
            in_time(exchange.fetch_ohlcv(request)).await
        };
        let minutes = match minutes.await {
            Ok(candles) => {
                let traded = candles
                    .iter()
                    .filter_map(|candle| Some((candle.0 as i64, candle.5?)));
                by_minute(traded, since)
            }
            Err(error) => {
                if let Some(refused) = refusal(&error.to_string()).filter(|r| r.is_ban) {
                    ban.banned(refused.retry_after);
                }
                tracing::warn!(exchange = id, %error, "no candles to compare volumes by");
                None
            }
        };
        volumes.push(Volumes {
            exchange: id.to_string(),
            day_usd: row.volume_24h_usd.unwrap_or(0.0),
            minutes,
        });
    }
    volumes
}

/// One value a minute from `since` on. A minute without a candle had no trade,
/// between the first and the last there are.
fn by_minute(traded: impl Iterator<Item = (i64, f64)>, since: i64) -> Option<Vec<f64>> {
    let mut minutes = vec![None; TIMING_MINUTES as usize];
    for (time, volume) in traded {
        let minute = (time - since).div_euclid(MINUTE);
        if let Some(place) = usize::try_from(minute)
            .ok()
            .and_then(|m| minutes.get_mut(m))
        {
            *place = Some(volume);
        }
    }
    let first = minutes.iter().position(Option::is_some)?;
    let last = minutes.iter().rposition(Option::is_some)?;
    // Exchanges that leave out quiet minutes may end a little early too.
    if last + 1 - first < TIMING_LEAST {
        return None;
    }
    let filled = minutes.iter().enumerate().map(|(minute, volume)| {
        if (first..=last).contains(&minute) {
            volume.unwrap_or(0.0)
        } else {
            f64::NAN
        }
    });
    Some(filled.collect())
}

/// Each exchange against the largest one, and that one against the next.
fn timings(volumes: &[Volumes]) -> Vec<(String, String, Option<f64>)> {
    let mut largest: Vec<&Volumes> = volumes
        .iter()
        .filter(|volumes| volumes.minutes.is_some())
        .collect();
    largest.sort_by(|a, b| b.day_usd.total_cmp(&a.day_usd));
    volumes
        .iter()
        .filter_map(|own| {
            let other = largest
                .iter()
                .find(|other| other.exchange != own.exchange)?;
            let value = own
                .minutes
                .as_ref()
                .zip(other.minutes.as_ref())
                .and_then(|(own, other)| rank_correlation(own, other));
            Some((own.exchange.clone(), other.exchange.clone(), value))
        })
        .collect()
}

/// Spearman's: how closely the two rise and fall together, whatever their size.
fn rank_correlation(a: &[f64], b: &[f64]) -> Option<f64> {
    let both: Vec<(f64, f64)> = a
        .iter()
        .copied()
        .zip(b.iter().copied())
        .filter(|(a, b)| !a.is_nan() && !b.is_nan())
        .collect();
    if both.len() < TIMING_LEAST {
        return None;
    }
    let a = ranks(both.iter().map(|pair| pair.0).collect());
    let b = ranks(both.iter().map(|pair| pair.1).collect());
    // The mean rank is the same for both, ties or not.
    let mean = (both.len() as f64 - 1.0) / 2.0;
    let sum = |values: &mut dyn Iterator<Item = f64>| values.sum::<f64>();
    let spread = |ranks: &[f64]| sum(&mut ranks.iter().map(|rank| (rank - mean).powi(2)));
    let together = sum(&mut a.iter().zip(&b).map(|(a, b)| (a - mean) * (b - mean)));
    let value = together / (spread(&a) * spread(&b)).sqrt();
    // A volume that never changes has no timing.
    value.is_finite().then_some(value)
}

/// The place of each value among them, from 0; equal ones share the middle.
fn ranks(values: Vec<f64>) -> Vec<f64> {
    let mut order: Vec<usize> = (0..values.len()).collect();
    order.sort_unstable_by(|a, b| values[*a].total_cmp(&values[*b]));
    let mut ranks = vec![0.0; values.len()];
    let mut start = 0;
    while start < order.len() {
        let value = values[order[start]];
        let equal = order[start..]
            .iter()
            .take_while(|place| values[**place] == value)
            .count();
        let rank = start as f64 + (equal as f64 - 1.0) / 2.0;
        for place in &order[start..start + equal] {
            ranks[*place] = rank;
        }
        start += equal;
    }
    ranks
}

async fn store_timings(
    recorder: &Recorder,
    hour: i64,
    timings: Vec<(String, String, Option<f64>)>,
) -> Result<(), StoreError> {
    recorder
        .store(true)?
        .write(move |db| {
            let mut insert = db.prepare_cached(
                "INSERT OR REPLACE INTO volume_timing (exchange, hour, against, value)
                 VALUES (?1, ?2, ?3, ?4)",
            )?;
            for (exchange, against, value) in timings {
                insert.execute((exchange, hour, against, value))?;
            }
            Ok(())
        })
        .await
}

#[cfg(test)]
mod tests;
