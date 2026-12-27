//! The Bureau of Labor Statistics: when consumer prices, the jobs report and
//! producer prices come out, and what they said. Everything it publishes is in
//! the public domain; it asks to be cited.
//!
//! - [`Calendar`] reads `/schedule/news_release/{cpi,empsit,ppi}.htm`, a table
//!   of month, date and New York time each, with the dates ahead and a few
//!   past ones. Older ones are on `/schedule/{year}/home.htm`, every release of
//!   a year, which is read once.
//! - [`Figures`] asks the API (<https://www.bls.gov/developers/>), version 1,
//!   which needs no key and takes 25 questions a day: once at the start, and
//!   some minutes after a release until it is there.

use std::{
    collections::{BTreeMap, HashMap},
    time::Duration,
};

use async_trait::async_trait;
use chrono::{Datelike, NaiveDate, Utc};
use reqwest::Url;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::Mutex;

use super::{
    base_url, client, endpoint, fetch, fetch_text, text, Reach, Reader, Source, SourceError,
};
use crate::{
    events::{
        record::{Figure, Importance, Kind, Record},
        time,
    },
    proxy_cache::now_ms,
};

const SOURCE: Source = Source {
    id: "bls",
    part: "",
    name: "U.S. Bureau of Labor Statistics",
    url: "https://www.bls.gov/schedule/news_release/cpi.htm",
    every: Duration::from_secs(6 * 3600),
    reach: Reach::Calendar,
};
const SITE: &str = "https://www.bls.gov";
const API: &str = "https://api.bls.gov";

struct Release {
    /// The name of its pages.
    page: &'static str,
    /// What the pages by year call it.
    name: &'static str,
    topic: &'static str,
    title: &'static str,
    importance: Importance,
}

const RELEASES: [Release; 3] = [
    Release {
        page: "cpi",
        name: "Consumer Price Index",
        topic: "cpi",
        title: "US CPI",
        importance: Importance::High,
    },
    Release {
        page: "empsit",
        name: "Employment Situation",
        topic: "jobs",
        title: "US jobs report",
        importance: Importance::High,
    },
    Release {
        page: "ppi",
        name: "Producer Price Index",
        topic: "ppi",
        title: "US PPI",
        importance: Importance::Medium,
    },
];

/// Years before the running one, as far as the route goes back.
const PAST_YEARS: i32 = 5;

pub struct Calendar {
    client: reqwest::Client,
    base: String,
    /// The past dates of the pages by year, once they were read. Dates ahead
    /// are not kept: they may be called off.
    past: Mutex<Option<Vec<Record>>>,
}

impl Calendar {
    pub fn from_env() -> Result<Self, SourceError> {
        Self::new(&base_url("BLS_BASE_URL", SITE))
    }

    pub fn new(base_url: &str) -> Result<Self, SourceError> {
        endpoint(base_url, &[])?;
        Ok(Self {
            client: client(SOURCE.id)?,
            base: base_url.to_string(),
            past: Mutex::default(),
        })
    }

    async fn past(&self) -> Result<Vec<Record>, SourceError> {
        let mut past = self.past.lock().await;
        if let Some(past) = &*past {
            return Ok(past.clone());
        }
        let mut records = Vec::new();
        let year = Utc::now().year();
        for year in year - PAST_YEARS..=year {
            let page = self
                .page(&["schedule", &year.to_string(), "home.htm"])
                .await?;
            records.extend(year_dates(&page)?);
        }
        let now = Some(now_ms());
        records.retain(|record| record.at < now);
        Ok(past.insert(records).clone())
    }

    async fn page(&self, path: &[&str]) -> Result<String, SourceError> {
        fetch_text(self.client.get(endpoint(&self.base, path)?)).await
    }
}

#[async_trait]
impl Reader for Calendar {
    fn source(&self) -> Source {
        SOURCE
    }

    async fn read(&self) -> Result<Vec<Record>, SourceError> {
        // Without the past the dates ahead are still worth having.
        let past = self.past().await.unwrap_or_else(|error| {
            tracing::warn!(%error, "no past dates from the BLS");
            Vec::new()
        });
        let by_id = |record: Record| (record.id.clone(), record);
        let mut records: BTreeMap<_, _> = past.into_iter().map(by_id).collect();
        for release in &RELEASES {
            let file = format!("{}.htm", release.page);
            let page = self.page(&["schedule", "news_release", &file]).await?;
            let dates = release_dates(release, &page)?;
            let now = Some(now_ms());
            if !dates.iter().any(|record| record.at > now) {
                let page = release.page;
                return Err(SourceError::Data(format!("no date ahead on {page}.htm")));
            }
            records.extend(dates.into_iter().map(by_id));
        }
        Ok(records.into_values().collect())
    }
}

/// A month and year, `December 2026`.
type Month = (i32, u32);

fn month(text: &str) -> Option<Month> {
    let (month, year) = text.split_once(' ')?;
    Some((year.trim().parse().ok()?, time::month(month)?))
}

fn release_dates(release: &Release, page: &str) -> Result<Vec<Record>, SourceError> {
    let table = text::between(page, "class=\"release-list\"", "</table>").next();
    let table = table.ok_or_else(|| SourceError::Data(format!("no table on {}", release.page)))?;
    let record = |cells: Vec<String>| {
        let [reference, date, clock] = &cells[..] else {
            return None;
        };
        let at = time::new_york(time::date(date)?, time::clock(clock)?)?;
        Some(record(release, month(reference)?, at))
    };
    text::rows(table)
        .map(|cells| {
            let row = cells.join(", ");
            record(cells).ok_or_else(|| SourceError::Data(format!("not a release: {row}")))
        })
        .collect()
}

/// The three releases on a page of a whole year.
fn year_dates(page: &str) -> Result<Vec<Record>, SourceError> {
    let tables = text::between(page, "class=\"release-list\"", "</table>");
    let mut records = Vec::new();
    for cells in tables.flat_map(text::rows) {
        // `Friday, January 05, 2024`, `08:30 AM`,
        // `Employment Situation for December 2023`
        let [day, clock, name] = &cells[..] else {
            continue;
        };
        let named = name.split_once(" for ");
        let release = named.and_then(|(name, reference)| {
            let release = RELEASES.iter().find(|release| release.name == name)?;
            Some((release, reference))
        });
        let Some((release, reference)) = release else {
            continue;
        };
        let at = || {
            let (_, date) = day.split_once(", ")?;
            time::new_york(time::date(date)?, time::clock(clock)?)
        };
        let record = month(reference).zip(at());
        let (month, at) = record
            .ok_or_else(|| SourceError::Data(format!("not a release: {day}, {clock}, {name}")))?;
        records.push(self::record(release, month, at));
    }
    match records.is_empty() {
        true => Err(SourceError::Data("no releases in a year".into())),
        false => Ok(records),
    }
}

fn event_id(topic: &str, (year, month): Month) -> String {
    format!("{}:{topic}:{year}-{month:02}", SOURCE.id)
}

fn record(release: &Release, reference: Month, at: u64) -> Record {
    let month = NaiveDate::from_ymd_opt(reference.0, reference.1, 1).unwrap_or_default();
    let title = format!("{}, {}", release.title, month.format("%B"));
    Record {
        topic: Some(release.topic.into()),
        importance: release.importance,
        at: Some(at),
        url: Some(format!("{SITE}/news.release/{}.nr0.htm", release.page)),
        ..Record::new(
            event_id(release.topic, reference),
            SOURCE.id,
            Kind::Release,
            title,
        )
    }
}

/// Consumer prices adjusted for the season and not, employees in thousands,
/// and the unemployment rate.
const CPI_ADJUSTED: &str = "CUSR0000SA0";
const CPI: &str = "CUUR0000SA0";
const PAYROLLS: &str = "CES0000000001";
const UNEMPLOYMENT: &str = "LNS14000000";
/// Years asked for: the route's five, and one before for the change over a
/// year. The API gives ten.
const YEARS: i32 = 6;

/// The past of the four series behind the CPI and the jobs report.
pub struct Figures {
    client: reqwest::Client,
    url: Url,
}

#[derive(Deserialize)]
struct Answer {
    status: String,
    #[serde(rename = "Results")]
    results: Option<Results>,
}

#[derive(Deserialize)]
struct Results {
    series: Vec<Series>,
}

#[derive(Deserialize)]
struct Series {
    #[serde(rename = "seriesID")]
    id: String,
    data: Vec<Point>,
}

#[derive(Deserialize)]
struct Point {
    year: String,
    /// `M11`; `M13` is a year's average.
    period: String,
    /// `-` for October 2025, which was never counted.
    value: String,
}

/// One series by month.
type Months = HashMap<Month, f64>;

impl Figures {
    pub fn from_env() -> Result<Self, SourceError> {
        Self::new(&base_url("BLS_API_BASE_URL", API))
    }

    pub fn new(base_url: &str) -> Result<Self, SourceError> {
        Ok(Self {
            client: client(SOURCE.id)?,
            url: endpoint(base_url, &["publicAPI", "v1", "timeseries", "data", ""])?,
        })
    }

    /// What every release of the CPI and the jobs report said, by its event,
    /// the next one's with what was before it.
    pub async fn read(&self) -> Result<Vec<(String, Vec<Figure>)>, SourceError> {
        let year = Utc::now().year();
        let body = json!({
            "seriesid": [CPI_ADJUSTED, CPI, PAYROLLS, UNEMPLOYMENT],
            "startyear": (year - YEARS).to_string(), "endyear": year.to_string(),
        });
        let answer: Answer = fetch(self.client.post(self.url.clone()).json(&body)).await?;
        // The daily limit is told here, with a 200.
        if answer.status != "REQUEST_SUCCEEDED" {
            return Err(SourceError::Request(answer.status));
        }
        let mut series: HashMap<String, Months> = HashMap::new();
        for one in answer.results.map(|r| r.series).unwrap_or_default() {
            let months = one.data.iter().filter_map(|point| {
                let month = point.period.strip_prefix('M')?.parse().ok()?;
                let month = (1..=12).contains(&month).then_some(month)?;
                Some(((point.year.parse().ok()?, month), point.value.parse().ok()?))
            });
            series.insert(one.id, months.collect());
        }
        let find = |id: &str| {
            let found = series.get(id).filter(|months| !months.is_empty());
            found.ok_or_else(|| SourceError::Data(format!("no figures of {id}")))
        };
        let (adjusted, plain) = (find(CPI_ADJUSTED)?, find(CPI)?);
        let (payrolls, unemployment) = (find(PAYROLLS)?, find(UNEMPLOYMENT)?);
        let mut figures = releases("cpi", plain, |month| {
            [
                ("CPI, month on month", "percent", change(adjusted, month, 1)),
                ("CPI, year on year", "percent", change(plain, month, 12)),
            ]
        });
        figures.extend(releases("jobs", unemployment, |month| {
            let added = payrolls.get(&month).zip(payrolls.get(&before(month, 1)));
            [
                (
                    "Payrolls, change",
                    "thousand",
                    added.map(|(now, then)| (now - then).round()),
                ),
                (
                    "Unemployment rate",
                    "percent",
                    unemployment.get(&month).copied(),
                ),
            ]
        }));
        Ok(figures)
    }
}

fn before((year, month): Month, months: i32) -> Month {
    let count = year * 12 + month as i32 - 1 - months;
    (count.div_euclid(12), count.rem_euclid(12) as u32 + 1)
}

/// In percent, with the two digits that tell 0.25 from 0.34.
fn change(index: &Months, month: Month, months: i32) -> Option<f64> {
    let ratio = index.get(&month)? / index.get(&before(month, months))?;
    Some(((ratio - 1.0) * 10_000.0).round() / 100.0)
}

/// The figures of each release from the first month in `published` to the one
/// after the last.
fn releases(
    topic: &str,
    published: &Months,
    figures: impl Fn(Month) -> [(&'static str, &'static str, Option<f64>); 2],
) -> Vec<(String, Vec<Figure>)> {
    let (Some(first), Some(last)) = (published.keys().min(), published.keys().max()) else {
        return Vec::new();
    };
    let mut releases = Vec::new();
    let mut month = *first;
    while month <= before(*last, -1) {
        let previous = figures(before(month, 1));
        let values = figures(month).into_iter().zip(previous);
        let values = values.map(|((name, unit, actual), (_, _, previous))| Figure {
            name: name.into(),
            unit: unit.into(),
            actual,
            previous,
            revised: false,
        });
        releases.push((event_id(topic, month), values.collect()));
        month = before(month, -1);
    }
    releases
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_years_page_has_the_dates_that_were_kept() {
        let page = include_str!("../../../tests/fixtures/events/bls_2025.htm");
        let dates = year_dates(page).unwrap();
        let dates: Vec<_> = dates.iter().map(|r| (&*r.id, r.at.unwrap())).collect();
        assert_eq!(
            dates,
            [
                // September's came in October and at the usual hour, October's
                // never.
                ("bls:cpi:2025-09", 1_761_309_000_000),
                ("bls:jobs:2025-09", 1_763_645_400_000),
                ("bls:cpi:2025-11", 1_766_064_600_000),
            ]
        );
        let odd = page.replace("October 24, 2025", "October");
        assert!(year_dates(&odd).is_err());
        assert!(year_dates("<html></html>").is_err());
    }
}
