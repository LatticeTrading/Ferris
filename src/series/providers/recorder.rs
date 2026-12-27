//! The past of open interest and funding over all exchanges, from the totals
//! the recorder keeps for every full hour ([`Recorder::totals`]).

use std::collections::{BTreeMap, BTreeSet};

use async_trait::async_trait;
use chrono::DateTime;
use parking_lot::Mutex;

use crate::{
    coins,
    market_history::about,
    recorder::{
        read::{Of, Total},
        Figures, MarketFigures, Recorder,
    },
    series::{
        Context, Deps, Fact, Loaded, Part, Point, Points, Provider, Rate, Refresh, SeriesError,
        SeriesInfo, Shape, Source, Step, Unit,
    },
};

const GROUP: &str = "Open interest and funding";
/// A coin is listed once this much of it was open, in dollars.
const MIN_OI_USD: f64 = 10e6;
const MOST_PARTS: usize = 20;

pub struct Recorded {
    recorder: Recorder,
    is_off: fn(&str) -> bool,
    /// Coins that had [`MIN_OI_USD`] open since the server started. One that
    /// falls below keeps its series, or a chart would lose its line.
    coins: Mutex<BTreeSet<String>>,
}

impl Recorded {
    pub fn new(deps: &Deps) -> Self {
        Self {
            recorder: deps.recorder.clone(),
            is_off: deps.config.is_off,
            coins: Mutex::default(),
        }
    }
}

/// `BTC`, or `CVX (stock)` and `PRL on Lighter` for a key that says which.
fn coin_name(coin: &str) -> String {
    if let Some(line) = coins::entry(coin) {
        return line.name().into();
    }
    match (coin.strip_suffix(".stock"), coin.split_once('@')) {
        (Some(ticker), _) => format!("{ticker} (stock)"),
        (_, Some((ticker, exchange))) => format!("{ticker} on {}", about(exchange).0),
        _ => coin.into(),
    }
}

/// Open interest now, added up by what `name` says, largest first.
fn parts<'a>(
    markets: impl Iterator<Item = &'a MarketFigures>,
    name: fn(&MarketFigures) -> String,
) -> Vec<Part> {
    let mut sums: BTreeMap<String, f64> = BTreeMap::new();
    for market in markets {
        if let Some(oi) = market.oi_usd {
            *sums.entry(name(market)).or_default() += oi;
        }
    }
    let mut parts: Vec<_> = sums
        .into_iter()
        .map(|(name, value)| Part { name, value })
        .collect();
    parts.sort_by(|a, b| b.value.total_cmp(&a.value));
    parts.truncate(MOST_PARTS);
    parts
}

fn exchange_of(market: &MarketFigures) -> String {
    about(&market.market.identity.exchange).0.into()
}

fn coin_of(market: &MarketFigures) -> String {
    market.market.coin.clone()
}

/// A total is of the instant its hour begins: nothing of it is still to come.
fn hourly(history: impl Iterator<Item = Point>) -> Points {
    Points {
        partial: false,
        ..Points::new(Step::Hour, Shape::Level, history)
    }
}

fn open_interest(totals: &[Total]) -> Points {
    hourly(totals.iter().filter_map(|t| Some((t.time, t.oi_usd?))))
}

/// `part` of `whole`, for the hours both have.
fn share(part: &[Total], whole: &[Total]) -> Points {
    let whole: BTreeMap<_, _> = whole.iter().map(|t| (t.time, t.oi_usd)).collect();
    hourly(part.iter().filter_map(|total| {
        let whole = whole.get(&total.time).copied().flatten();
        let whole = whole.filter(|whole| *whole > 0.0)?;
        Some((total.time, total.oi_usd? / whole))
    }))
}

fn since(figures: &Figures) -> Vec<Fact> {
    let day = figures.since.and_then(DateTime::from_timestamp_millis);
    let fact = day.map(|day| Fact {
        label: "Recorded since".into(),
        value: day.format("%-d %B %Y").to_string(),
    });
    fact.into_iter().collect()
}

#[async_trait]
impl Provider for Recorded {
    fn source(&self) -> Source {
        Source {
            id: "ferris",
            name: "Lattice",
            url: "https://latticeterminal.com",
            credit: "Data: Lattice",
            rate: Rate::Elsewhere,
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        // Off, or no round yet.
        let Some(figures) = self.recorder.latest_figures() else {
            return Vec::new();
        };
        let hourly = |info: SeriesInfo, dataset: String, key: &str, note: &str| SeriesInfo {
            step: Step::Hour,
            dataset,
            key: key.into(),
            note: Some(note.into()),
            ..info
        };
        let counted = "Perpetuals and futures in dollars, each contract counted once.";
        let mut rows = vec![hourly(
            SeriesInfo::of_market(
                "market.open-interest",
                "Open interest of all exchanges",
                GROUP,
                Unit::Usd,
            ),
            "all".into(),
            "open-interest",
            counted,
        )];
        let exchanges = figures.exchanges.iter().map(|state| &*state.exchange);
        for exchange in exchanges.filter(|exchange| !(self.is_off)(exchange)) {
            rows.push(hourly(
                SeriesInfo::of_market(
                    format!("exchange.{exchange}.open-interest"),
                    format!("{} open interest", about(exchange).0),
                    GROUP,
                    Unit::Usd,
                ),
                format!("exchange/{exchange}"),
                "open-interest",
                counted,
            ));
        }
        let mut coins = self.coins.lock();
        let large = figures.totals.coins.iter();
        let large = large.filter(|coin| coin.total.oi_usd.is_some_and(|oi| oi >= MIN_OI_USD));
        coins.extend(large.map(|coin| coin.key.clone()));
        for coin in coins.iter() {
            let name = coin_name(coin);
            for (measure, name, unit, note) in [
                (
                    "open-interest",
                    format!("{name} open interest"),
                    Unit::Usd,
                    counted,
                ),
                (
                    "open-interest-share",
                    format!("{name}, share of all open interest"),
                    Unit::Percent,
                    "Of the perpetuals and futures of every coin.",
                ),
                (
                    "funding",
                    format!("{name} funding"),
                    Unit::Yield,
                    "Percent a year on all exchanges, weighted by open interest.",
                ),
            ] {
                rows.push(SeriesInfo {
                    baseline: (measure == "funding").then_some(0.0),
                    ..hourly(
                        SeriesInfo::of_asset(coin, measure, name, GROUP, unit),
                        format!("coin/{coin}"),
                        measure,
                        note,
                    )
                });
            }
        }
        rows
    }

    /// A new hour is written within a minute of its start.
    fn refresh(&self, _: &str) -> Refresh {
        Refresh::AT_HAND
    }

    async fn load(&self, dataset: &str, _: &Context) -> Result<Loaded, SeriesError> {
        let figures = self.recorder.figures().await?;
        let totals = |of| self.recorder.totals(of, 0, i64::MAX - crate::recorder::DAY);
        let markets = figures.markets.iter();
        let series = match dataset.split_once('/') {
            None => {
                let mut all = open_interest(&totals(Of::All).await?);
                all.parts = parts(markets, exchange_of);
                vec![("open-interest", all)]
            }
            Some(("exchange", exchange)) => {
                let mut all = open_interest(&totals(Of::Exchange(exchange.into())).await?);
                let its = markets.filter(|row| row.market.identity.exchange == exchange);
                all.parts = parts(its, coin_of);
                vec![("open-interest", all)]
            }
            Some((_, coin)) => {
                let of_coin = totals(Of::Coin(coin.into())).await?;
                let mut oi = open_interest(&of_coin);
                oi.parts = parts(markets.filter(|row| row.market.coin == coin), exchange_of);
                let paid = of_coin.iter().filter_map(|t| Some((t.time, t.funding?)));
                vec![
                    ("open-interest", oi),
                    (
                        "open-interest-share",
                        share(&of_coin, &totals(Of::All).await?),
                    ),
                    ("funding", hourly(paid)),
                ]
            }
        };
        let series = series.into_iter().map(|(key, points)| {
            let points = Points {
                facts: since(&figures),
                ..points
            };
            (key.into(), points)
        });
        let now = crate::proxy_cache::now_ms() as i64;
        Ok(Loaded {
            series: series.collect(),
            fetched_at: figures.recorded_at.map(|at| at as u64),
            stale: self.recorder.is_behind(now),
        })
    }
}
