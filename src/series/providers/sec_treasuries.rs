//! Companies that hold coins, against the value of the coins: Strategy and
//! BitMine, the two with a perpetual on Hyperliquid. From what they file with
//! the SEC.
//!
//! https://www.sec.gov/search-filings/edgar-application-programming-interfaces
//!
//! `src/data/treasury_companies.csv` has what they held, owed and had issued, by
//! hand, with a link to each filing. After its last date the weekly reports are
//! read as they come. Debt changes by quarter and stays as the file has it, and
//! so do BitMine's shares and preferred stock.
//!
//! A report that cannot be read, or that moves the holdings by more than a
//! tenth, adds nothing, is logged as an error, and makes the series stale. The
//! next one that can be read says what is held, and sets that right. Strategy's
//! shares and preferred stock then lack the changes of the week between, so what
//! is worked out of them stays stale until the file has a row for it.
//!
//! The SEC lets anybody use its data, at 10 requests a second at most, and wants
//! to know whom to write to: without `FERRIS_CONTACT_EMAIL` it is not asked, and
//! the series end with the file.

use std::collections::HashMap;

use async_trait::async_trait;
use axum::http::header;
use chrono::NaiveDate;
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::json;

use crate::series::{
    off_the_workers, Context, Deps, Fact, Loaded, Part, Point, Points, Provider, Rate, Refresh,
    SeriesError, SeriesInfo, Shape, Source, Step, Unit,
};

mod filings;
#[cfg(test)]
mod tests;

use filings::Report;

const GROUP: &str = "Treasury companies";
const FILE: &str = include_str!("../../data/treasury_companies.csv");
const HOLDINGS: &str = "coin-holdings";
const NAV: &str = "nav-per-share";
const PRICE_TO_NAV: &str = "price-to-nav";
const PRICE_TO_COINS: &str = "price-to-coin-value";
/// A larger change of the holdings in one report is taken for a misreading.
const MOST_CHANGE: f64 = 0.1;
/// A report comes within days of the one it is about, and the next a week later.
const REPORTED_WITHIN: i64 = 5;
const PRICES: &str = "hyperliquid";

struct Company {
    /// Its ticker in lower case, also in the file.
    id: &'static str,
    name: &'static str,
    /// What it holds, or nearly all of it.
    coin: Coin,
    cik: u32,
    /// Its perpetual on Hyperliquid.
    symbol: &'static str,
    /// The item of the form 8-K its weekly report comes under.
    item: &'static str,
    /// The attachment the report is in: always, or when the filing itself only
    /// points to it.
    exhibit: &'static str,
    is_attached: bool,
    read: fn(&str, &State) -> Report,
}

#[derive(Clone, Copy, PartialEq)]
enum Coin {
    Btc,
    Eth,
}

impl Coin {
    const fn symbol(self) -> &'static str {
        match self {
            Self::Btc => "BTC/USDC:USDC",
            Self::Eth => "ETH/USDC:USDC",
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Btc => "bitcoin",
            Self::Eth => "ether",
        }
    }
}

const COMPANIES: [Company; 2] = [
    Company {
        id: "mstr",
        name: "Strategy",
        coin: Coin::Btc,
        cik: 1_050_446,
        symbol: "XYZ-MSTR/USDC:USDC",
        item: "8.01",
        exhibit: "mstr-ex99_1.htm",
        is_attached: false,
        read: filings::strategy,
    },
    Company {
        id: "bmnr",
        name: "BitMine",
        coin: Coin::Eth,
        cik: 1_829_311,
        symbol: "XYZ-BMNR/USDC:USDC",
        item: "7.01",
        exhibit: "ex99-1.htm",
        is_attached: true,
        read: filings::bitmine,
    },
];

/// A company on one day, each figure as last known. Money in millions.
#[derive(Debug, Clone, Default, PartialEq)]
struct State {
    date: NaiveDate,
    btc: Option<f64>,
    eth: Option<f64>,
    shares: Option<f64>,
    debt: Option<f64>,
    /// At its liquidation preference.
    preferred: Option<f64>,
    cash: Option<f64>,
    filing: String,
    /// The holdings are of this day, and not only carried along.
    has_holdings: bool,
    /// Shares sold or bought back in some week before are not counted.
    lacks_changes: bool,
}

impl State {
    fn time(&self) -> i64 {
        let day = self.date.and_time(Default::default()).and_utc();
        day.timestamp_millis()
    }

    fn held(&self, coin: Coin) -> Option<f64> {
        match coin {
            Coin::Btc => self.btc,
            Coin::Eth => self.eth,
        }
    }

    /// What the coins are worth at `prices`, in dollars.
    fn coins_usd(&self, prices: &Prices, day: i64) -> Option<f64> {
        let value = |held: Option<f64>, prices: &HashMap<i64, f64>| match held {
            Some(coins) if coins > 0.0 => Some(coins * prices.get(&day)?),
            _ => Some(0.0),
        };
        Some(value(self.btc, &prices.btc)? + value(self.eth, &prices.eth)?)
    }

    /// Dollars for the holders of its shares beside the coins: cash less debt
    /// and preferred stock.
    fn rest_usd(&self) -> Option<f64> {
        Some((self.cash? - self.debt? - self.preferred?) * 1e6)
    }
}

/// Daily closes by day.
#[derive(Default)]
struct Prices {
    btc: HashMap<i64, f64>,
    eth: HashMap<i64, f64>,
}

/// The rows of the file, each with what earlier ones said and it does not.
fn from_file(file: &str, company: &str) -> Vec<State> {
    let mut states: Vec<State> = Vec::new();
    for line in file.lines() {
        let mut cells = line.split(',');
        if cells.next() != Some(company) {
            continue;
        }
        let Some(Ok(date)) = cells
            .next()
            .map(|date| NaiveDate::parse_from_str(date, "%Y-%m-%d"))
        else {
            continue;
        };
        let last = states.last().cloned().unwrap_or_default();
        let mut next = |known| cells.next().and_then(|cell| cell.parse().ok()).or(known);
        let btc: Option<f64> = next(None);
        let eth: Option<f64> = next(None);
        states.push(State {
            date,
            has_holdings: btc.is_some() || eth.is_some(),
            btc: btc.or(last.btc),
            eth: eth.or(last.eth),
            shares: next(last.shares),
            debt: next(last.debt),
            preferred: next(last.preferred),
            cash: next(last.cash),
            filing: cells.next().unwrap_or_default().into(),
            lacks_changes: false,
        });
    }
    states
}

/// The newest filings, as columns.
#[derive(Deserialize)]
struct Submissions {
    filings: Filings,
}

#[derive(Deserialize)]
struct Filings {
    recent: Columns,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Columns {
    form: Vec<String>,
    /// `2026-12-21`, which sorts as text.
    filing_date: Vec<String>,
    accession_number: Vec<String>,
    primary_document: Vec<String>,
    items: Vec<String>,
}

pub struct SecTreasuries {
    data: reqwest::Url,
    archives: reqwest::Url,
    contact: Option<String>,
    /// The texts of the filings after the file, by address. They never change.
    texts: Mutex<HashMap<String, String>>,
}

impl SecTreasuries {
    pub fn new(deps: &Deps) -> Result<Self, SeriesError> {
        Ok(Self {
            data: deps.base_url("SEC_DATA_BASE_URL", "https://data.sec.gov")?,
            archives: deps.base_url("SEC_BASE_URL", "https://www.sec.gov")?,
            contact: deps.setting("FERRIS_CONTACT_EMAIL").map(Into::into),
            texts: Mutex::default(),
        })
    }

    async fn ask(
        &self,
        url: reqwest::Url,
        contact: &str,
        ctx: &Context,
    ) -> Result<Option<Vec<u8>>, SeriesError> {
        let agent = format!("Ferris market data {contact}");
        ctx.find(ctx.client().get(url).header(header::USER_AGENT, agent))
            .await
    }

    /// A document's text, asked for once. `None`: the filing has no such one.
    async fn text(
        &self,
        path: &str,
        contact: &str,
        ctx: &Context,
    ) -> Result<Option<String>, SeriesError> {
        if let Some(text) = self.texts.lock().get(path) {
            return Ok(Some(text.clone()));
        }
        let html = self.ask(under(&self.archives, path), contact, ctx).await?;
        let Some(html) = html else {
            return Ok(None);
        };
        let text = off_the_workers(move || filings::text(&String::from_utf8_lossy(&html))).await?;
        self.texts.lock().insert(path.into(), text.clone());
        Ok(Some(text))
    }

    /// Adds what was reported since the last of `states`. Whether the newest
    /// report is among them: `false` when it was refused.
    async fn go_on(
        &self,
        company: &Company,
        states: &mut Vec<State>,
        contact: &str,
        ctx: &Context,
    ) -> Result<bool, SeriesError> {
        let Some(last) = states.last() else {
            return Ok(true);
        };
        let since = last.date.to_string();
        let list = format!("submissions/CIK{:010}.json", company.cik);
        let list = self.ask(under(&self.data, &list), contact, ctx).await?;
        let list = list.ok_or_else(|| ctx.failed("HTTP 404"))?;
        let list: Submissions = off_the_workers(move || serde_json::from_slice(&list))
            .await?
            .map_err(|error| ctx.unexpected(error))?;
        let Columns {
            form,
            filing_date,
            accession_number,
            primary_document,
            items,
        } = list.filings.recent;
        let filings = form
            .iter()
            .zip(filing_date)
            .zip(accession_number)
            .zip(primary_document)
            .zip(items);
        let mut reports: Vec<(String, String, String)> = filings
            .filter(|((((form, filed), _), _), items)| {
                *form == "8-K"
                    && *filed > since
                    && items.split(',').any(|item| item == company.item)
            })
            .map(|((((_, filed), accession), document), _)| {
                let folder = format!(
                    "Archives/edgar/data/{}/{}",
                    company.cik,
                    accession.replace('-', "")
                );
                (filed, folder, document)
            })
            .collect();
        // The list has the newest first, also within a day.
        reports.reverse();
        reports.sort_by(|a, b| a.0.cmp(&b.0));

        let mut is_complete = true;
        // What a report said that was refused for saying it.
        let mut doubted = None;
        for (filed, folder, document) in reports {
            let attached = format!("{folder}/{}", company.exhibit);
            let mut path = match company.is_attached {
                true => attached.clone(),
                false => format!("{folder}/{document}"),
            };
            let mut text = self.text(&path, contact, ctx).await?;
            let points_on = |text: &String| text.contains("filed as Exhibit 99.1");
            if !company.is_attached && text.as_ref().is_some_and(points_on) {
                path = attached;
                text = self.text(&path, contact, ctx).await?;
            }
            // About something else: the weekly report has one.
            let Some(text) = text else { continue };
            let last = states.last().expect("there was one before");
            let why = match (company.read)(&text, last) {
                Report::Other => continue,
                // Of the day that is known, by hand perhaps because of this.
                Report::Unreadable(_) if filed_within(&filed, last) => continue,
                Report::Unreadable(why) => why,
                Report::State(state) => {
                    let now = state.held(company.coin);
                    let is_near = |known: Option<f64>| {
                        let change = known.zip(now).map(|(known, now)| (now / known - 1.0).abs());
                        change.is_some_and(|change| change <= MOST_CHANGE)
                    };
                    // Two that say the same are not both misread.
                    match is_near(last.held(company.coin)) || is_near(doubted) {
                        true => {
                            (is_complete, doubted) = (true, None);
                            states.push(State {
                                filing: under(&self.archives, &path).into(),
                                has_holdings: true,
                                ..state
                            });
                            continue;
                        }
                        false => {
                            doubted = now;
                            "the holdings changed by more than a tenth"
                        }
                    }
                }
            };
            is_complete = false;
            tracing::error!(
                company = company.name,
                filing = path,
                why,
                "a weekly report was not used"
            );
        }
        Ok(is_complete)
    }

    /// The company through time, and whether the newest report is missing.
    async fn states(&self, company: &Company, ctx: &Context) -> (Vec<State>, bool) {
        let mut states = from_file(FILE, company.id);
        let Some(contact) = &self.contact else {
            return (states, false);
        };
        let read = self.go_on(company, &mut states, contact, ctx).await;
        if let Err(error) = &read {
            tracing::warn!(%error, company = company.name, "its newest filings could not be read");
        }
        (states, !read.unwrap_or(false))
    }

    async fn value(&self, company: &Company, ctx: &Context) -> Result<Loaded, SeriesError> {
        let (states, stale) = self.states(company, ctx).await;
        // Before that a figure is missing.
        let known = states.iter().position(|state| {
            state.held(company.coin).is_some()
                && state.shares.is_some()
                && state.rest_usd().is_some()
        });
        let states = &states[known.unwrap_or(states.len())..];
        let (Some(first), Some(last)) = (states.first(), states.last()) else {
            return Err(SeriesError::Internal(format!(
                "nothing is known of {}",
                company.name
            )));
        };
        let since = first.time();
        let closes = |symbol| ctx.closes(PRICES, symbol, json!({}), since);
        let (btc, eth, stock) = tokio::try_join!(
            closes(Coin::Btc.symbol()),
            closes(Coin::Eth.symbol()),
            closes(company.symbol),
        )?;
        let days: Vec<i64> = btc.iter().map(|close| close.0).collect();
        let prices = Prices {
            btc: btc.into_iter().collect(),
            eth: eth.into_iter().collect(),
        };
        let value = Value {
            states,
            days: &days,
            prices: &prices,
            stock: &stock,
        };

        let facts = vec![
            Fact {
                label: "Shares".into(),
                value: format!("{:.1} million", last.shares.unwrap_or_default() / 1e6),
            },
            of_day(last),
        ];
        let points = |history: Vec<Point>| Points {
            facts: facts.clone(),
            url: Some(last.filing.clone()),
            ..Points::new(Step::Day, Shape::Level, history)
        };
        let nav = value.nav_per_share();
        let latest = nav.last().and_then(|day| last.coins_usd(&prices, day.0));
        let part = |name: &str, usd: Option<f64>| {
            Some(Part {
                name: name.into(),
                value: usd?,
            })
        };
        let parts = [
            part("Coins", latest),
            part("Cash", last.cash.map(|usd| usd * 1e6)),
            part("Debt", last.debt.map(|usd| usd * -1e6)),
            part("Preferred stock", last.preferred.map(|usd| usd * -1e6)),
        ];
        Ok(Loaded {
            series: [
                (PRICE_TO_NAV.into(), points(value.price_to(&nav))),
                (
                    PRICE_TO_COINS.into(),
                    points(value.price_to(&value.coins_per_share())),
                ),
                (
                    NAV.into(),
                    Points {
                        parts: parts.into_iter().flatten().collect(),
                        ..points(nav)
                    },
                ),
            ]
            .into(),
            stale: stale || last.lacks_changes,
            ..Loaded::default()
        })
    }
}

/// A company's figures by day.
struct Value<'a> {
    /// Not empty, and nothing missing.
    states: &'a [State],
    days: &'a [i64],
    prices: &'a Prices,
    stock: &'a [Point],
}

impl Value<'_> {
    fn per_share(&self, usd: impl Fn(&State, f64) -> Option<f64>) -> Vec<Point> {
        let value = |day: i64| {
            let known = self.states.partition_point(|state| state.time() <= day);
            let state = self.states.get(known.checked_sub(1)?)?;
            Some(usd(state, state.coins_usd(self.prices, day)?)? / state.shares?)
        };
        let days = self.days.iter();
        days.filter_map(|day| Some((*day, value(*day)?))).collect()
    }

    fn nav_per_share(&self) -> Vec<Point> {
        self.per_share(|state, coins| Some(coins + state.rest_usd()?))
    }

    fn coins_per_share(&self) -> Vec<Point> {
        self.per_share(|_, coins| Some(coins))
    }

    /// The share's price over `values`, where that is more than nothing.
    fn price_to(&self, values: &[Point]) -> Vec<Point> {
        let values: HashMap<i64, f64> = values.iter().copied().collect();
        let ratio = |(day, price): &Point| {
            let value = values.get(day).filter(|value| **value > 0.0)?;
            Some((*day, price / value))
        };
        self.stock.iter().filter_map(ratio).collect()
    }
}

fn of_day(state: &State) -> Fact {
    Fact {
        label: "Reported for".into(),
        value: state.date.format("%-d %b %Y").to_string(),
    }
}

/// Whether a report filed on `filed` can be the one `last` is from.
fn filed_within(filed: &str, last: &State) -> bool {
    let filed: Result<NaiveDate, _> = filed.parse();
    filed.is_ok_and(|filed| (filed - last.date).num_days() <= REPORTED_WITHIN)
}

fn under(base: &reqwest::Url, path: &str) -> reqwest::Url {
    let mut url = base.clone();
    url.path_segments_mut()
        .expect("the base URL was checked")
        .pop_if_empty()
        .extend(path.split('/'));
    url
}

#[async_trait]
impl Provider for SecTreasuries {
    fn source(&self) -> Source {
        Source {
            id: "sec",
            name: "SEC EDGAR",
            url: "https://www.sec.gov/search-filings",
            credit: "Data: SEC EDGAR",
            rate: Rate::PerMinute(120),
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        const NAV_IS: &str = "Net asset value is the coins and cash less debt and preferred stock.";
        const PRICES_ARE: &str =
            "Prices are the daily closes of Hyperliquid's perpetuals, also at weekends.";
        let mut series = Vec::new();
        for company in &COMPANIES {
            let (name, coin) = (company.name, company.coin.name());
            let info = |measure: &str, says: String, unit, note: String| SeriesInfo {
                dataset: format!("value/{}", company.id),
                key: measure.into(),
                note: Some(note),
                ..SeriesInfo::of_asset(company.id, measure, format!("{name} {says}"), GROUP, unit)
            };
            let but = match company.coin {
                Coin::Btc => "",
                Coin::Eth => " Its bitcoin, about 200, are not in this figure.",
            };
            series.push(SeriesInfo {
                dataset: format!("holdings/{}", company.id),
                step: Step::Week,
                ..info(
                    HOLDINGS,
                    format!("{coin} holdings"),
                    Unit::Coins,
                    format!("As reported each week, on the day the report is about.{but}"),
                )
            });
            series.push(info(
                NAV,
                "net asset value per share".into(),
                Unit::Price,
                format!(
                    "{NAV_IS} Shares, debt and the rest are as last reported. Stakes in other \
                     companies are left out, and so are shares that convertible notes may become. \
                     {PRICES_ARE}"
                ),
            ));
            series.push(SeriesInfo {
                baseline: Some(1.0),
                ..info(
                    PRICE_TO_NAV,
                    "price to net asset value".into(),
                    Unit::Ratio,
                    format!("At 1 the shares cost what is theirs. {NAV_IS} {PRICES_ARE}"),
                )
            });
            series.push(SeriesInfo {
                baseline: Some(1.0),
                ..info(
                    PRICE_TO_COINS,
                    "price to coin value".into(),
                    Unit::Ratio,
                    format!(
                        "All shares at their price over the coins alone, without debt, preferred \
                         stock and cash. Those can turn it round: see the price to net asset \
                         value. {PRICES_ARE}"
                    ),
                )
            });
        }
        series
    }

    fn refresh(&self, dataset: &str) -> Refresh {
        match dataset.starts_with("holdings/") {
            true => Refresh::WEEKLY,
            false => Refresh::daily(std::time::Duration::from_secs(900)),
        }
    }

    async fn load(&self, dataset: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        let unknown = || SeriesError::NotFound(dataset.into());
        let (kind, id) = dataset.split_once('/').ok_or_else(unknown)?;
        let company = COMPANIES.iter().find(|company| company.id == id);
        let company = company.ok_or_else(unknown)?;
        if kind == "value" {
            return self.value(company, ctx).await;
        }
        let (states, stale) = self.states(company, ctx).await;
        let reported = || states.iter().filter(|state| state.has_holdings);
        let history =
            reported().filter_map(|state| Some((state.time(), state.held(company.coin)?)));
        let last = reported().next_back();
        let points = Points {
            facts: last.map(of_day).into_iter().collect(),
            url: last.map(|state| state.filing.clone()),
            ..Points::new(Step::Week, Shape::Level, history)
        };
        Ok(Loaded {
            stale,
            ..Loaded::one(HOLDINGS, points)
        })
    }
}
