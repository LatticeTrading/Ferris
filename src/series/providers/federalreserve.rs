//! The Federal Reserve Board: its balance sheet (H.4.1) and the dollar against
//! the currencies the US trades in (H.10).
//!
//! https://www.federalreserve.gov/releases/h41/ and
//! https://www.federalreserve.gov/releases/h10/summary/
//!
//! What the Board publishes is in the public domain unless it says otherwise,
//! and it asks to be cited. FRED has the same figures, and forbids keeping them.
//!
//! The balance sheet's past comes with the program: `src/data/fed_assets.csv`,
//! every Wednesday from 2002 on in millions, made on 2026-12-27 from series
//! `RESPPMA_N.WW` of the Board's archive (128 MB of XML, which it retires in
//! 2027). Later weeks are read from their release, each page once.

use std::collections::BTreeMap;

use async_trait::async_trait;
use chrono::{Days, NaiveDate};
use parking_lot::Mutex;
use serde::Deserialize;

use super::newyorkfed::day;
use crate::series::{
    off_the_workers, Context, Deps, Loaded, Point, Points, Provider, Rate, Refresh, SeriesError,
    SeriesInfo, Shape, Source, Step, Unit,
};

const GROUP: &str = "US macro";
const ASSETS: &str = "us.fed-assets";
const DOLLAR: &str = "us.dollar-broad";
const ASSETS_CSV: &str = include_str!("../../data/fed_assets.csv");

pub struct FederalReserve {
    base: reqwest::Url,
    /// By release, `20261217`: a Wednesday and its total assets in dollars, or
    /// `None` for a page that could not be read.
    releases: Mutex<BTreeMap<String, Option<Point>>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Year {
    months: Vec<Month>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Month {
    /// `20261217`.
    dates: Vec<String>,
}

/// The texts of a page in order, without its tags.
fn cells(html: &str) -> impl Iterator<Item = String> + '_ {
    html.split('<').filter_map(|piece| {
        let (_, text) = piece.split_once('>')?;
        let text = text.replace("&#xa0;", " ").replace("&nbsp;", " ");
        let text = text.trim();
        (!text.is_empty()).then(|| text.to_string())
    })
}

/// The Wednesday and the total assets of a release: the first figure of the
/// row `Total assets`, under the first date of its table.
fn total_assets(html: &str, released: NaiveDate) -> Option<Point> {
    let mut table: Vec<String> = Vec::new();
    let mut cells = cells(html);
    loop {
        let cell = cells.next()?;
        if cell == "Total assets" {
            break;
        }
        if cell.starts_with("Consolidated Statement of Condition") {
            table.clear();
        }
        table.push(cell);
    }
    // The note on eliminations, `(0)`, comes first.
    let millions = cells.take(3).find_map(|cell| {
        let digits = cell.replace(',', "");
        (cell.contains(',')).then(|| digits.parse::<f64>().ok())?
    })?;
    let date = table.iter().find_map(|cell| {
        let date = cell.trim_start_matches("Wednesday").trim();
        NaiveDate::parse_from_str(date, "%b %d, %Y").ok()
    })?;
    // Published the day after, or some days later over a holiday.
    let late = released.signed_duration_since(date).num_days();
    let time = date.and_time(Default::default()).and_utc();
    (1..=10)
        .contains(&late)
        .then_some((time.timestamp_millis(), millions * 1e6))
}

/// Rows of `18-DEC-26` and `125.8799`; `ND` on a holiday.
fn dollar(html: &str) -> Vec<Point> {
    let mut points = Vec::new();
    let mut date = None;
    for cell in cells(html) {
        if let (Some(time), Ok(index)) = (date.take(), cell.parse()) {
            points.push((time, index));
        }
        date = NaiveDate::parse_from_str(&cell, "%d-%b-%y")
            .ok()
            .map(|date| {
                date.and_time(Default::default())
                    .and_utc()
                    .timestamp_millis()
            });
    }
    points
}

impl FederalReserve {
    pub fn new(deps: &Deps) -> Result<Self, SeriesError> {
        Ok(Self {
            base: deps.base_url("FEDERALRESERVE_BASE_URL", "https://www.federalreserve.gov")?,
            releases: Mutex::default(),
        })
    }

    fn page(&self, path: &str) -> reqwest::Url {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .expect("the base URL was checked")
            .pop_if_empty()
            .push("releases")
            .extend(path.split('/'));
        url
    }

    async fn release(&self, name: &str, ctx: &Context) -> Result<Option<Point>, SeriesError> {
        let Ok(released) = NaiveDate::parse_from_str(name, "%Y%m%d") else {
            return Ok(None);
        };
        // With a slash at the end, or it answers with a redirect.
        let html = ctx.get(self.page(&format!("h41/{name}/"))).await?;
        off_the_workers(move || total_assets(&String::from_utf8_lossy(&html), released)).await
    }

    async fn assets(&self, ctx: &Context) -> Result<Loaded, SeriesError> {
        let mut history: Vec<Point> = ASSETS_CSV
            .lines()
            .filter_map(|line| {
                let (date, millions) = line.split_once(',')?;
                Some((day(date)?, millions.parse::<f64>().ok()? * 1e6))
            })
            .collect();
        let past = history.last().map_or(0, |last| last.0);
        let past = chrono::DateTime::from_timestamp_millis(past).unwrap_or_default();
        // The release of the last week in the file comes after that week.
        let known = past.date_naive() + Days::new(6);
        let known = known.format("%Y%m%d").to_string();

        let years: Vec<Year> = ctx.json(self.page("h41/releaseDates.json")).await?;
        let mut names: Vec<String> = years
            .into_iter()
            .flat_map(|year| year.months)
            .flat_map(|month| month.dates)
            .filter(|name| *name > known)
            .collect();
        names.sort_unstable();
        for (at, name) in names.iter().enumerate() {
            let read = self.releases.lock().get(name).copied();
            let read = match read {
                Some(read) => read,
                None => {
                    let read = self.release(name, ctx).await?;
                    if read.is_none() {
                        tracing::error!(release = name, "no total assets in this H.4.1");
                        // The newest is tried again, and says that it is missing.
                        if at + 1 == names.len() {
                            return Err(ctx.unexpected(format!("no total assets in H.4.1 {name}")));
                        }
                    }
                    self.releases.lock().insert(name.clone(), read);
                    read
                }
            };
            history.extend(read);
        }
        Ok(Loaded::one(
            ASSETS,
            Points::new(Step::Week, Shape::Level, history),
        ))
    }
}

#[async_trait]
impl Provider for FederalReserve {
    fn source(&self) -> Source {
        Source {
            id: "federalreserve",
            name: "Federal Reserve",
            url: "https://www.federalreserve.gov",
            credit: "Data: Board of Governors of the Federal Reserve System",
            // One page for each week since the file was made, on the first load.
            rate: Rate::PerMinute(120),
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        vec![
            SeriesInfo {
                step: Step::Week,
                note: Some("What the Fed holds each Wednesday, published the day after.".into()),
                ..SeriesInfo::of_market(ASSETS, "Fed total assets", GROUP, Unit::Usd)
            },
            SeriesInfo {
                note: Some(
                    "The dollar against 26 currencies, weighted by trade. January 2006 is 100. \
                     Daily, published once a week."
                        .into(),
                ),
                ..SeriesInfo::of_market(DOLLAR, "Broad dollar index", GROUP, Unit::Index)
            },
        ]
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::WEEKLY
    }

    async fn load(&self, dataset: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        if dataset == ASSETS {
            return self.assets(ctx).await;
        }
        let html = ctx.get(self.page("h10/summary/jrxwtfb_nb.htm")).await?;
        let history = off_the_workers(move || dollar(&String::from_utf8_lossy(&html))).await?;
        Ok(Loaded::one(
            DOLLAR,
            Points::new(Step::Day, Shape::Level, history),
        ))
    }
}
