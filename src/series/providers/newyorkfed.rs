//! The New York Fed's Markets API: the Fed's target range, the rates money is
//! lent at overnight, and what is parked at the Fed's reverse repo facility.
//!
//! https://markets.newyorkfed.org/static/docs/markets-api.html
//!
//! One reply has a rate's whole past. Its terms allow to copy and pass on what
//! it publishes, with its name and the notice every series here carries.

use async_trait::async_trait;
use chrono::NaiveDate;
use serde::Deserialize;

use super::treasury::difference;
use crate::{
    proxy_cache::now_ms,
    series::{
        Context, Deps, Loaded, Point, Points, Provider, Rate, Refresh, SeriesError, SeriesInfo,
        Shape, Source, Step, Unit,
    },
};

const GROUP: &str = "US macro";
const RATES: &str = "rates";
const TARGET: &str = "us.fed-target";
const EFFR: &str = "us.effr";
const SOFR: &str = "us.sofr";
const SOFR_EFFR: &str = "us.sofr-effr";
const REVERSE_REPO: &str = "us.reverse-repo";
/// The facility's first day. Before it there were only exercises.
const FACILITY_OPENED: &str = "2013-09-23";

pub struct NewYorkFed {
    base: reqwest::Url,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RefRates {
    ref_rates: Vec<RefRate>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RefRate {
    effective_date: String,
    percent_rate: Option<f64>,
    /// The target itself until December 2008, when it became a range.
    target_rate_from: Option<f64>,
    target_rate_to: Option<f64>,
}

#[derive(Deserialize)]
struct Repo {
    repo: Operations,
}

#[derive(Deserialize)]
struct Operations {
    operations: Vec<Operation>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Operation {
    operation_date: String,
    total_amt_accepted: Option<f64>,
}

/// `2026-12-24` as ms.
pub(super) fn day(date: &str) -> Option<i64> {
    let date = NaiveDate::parse_from_str(date, "%Y-%m-%d").ok()?;
    Some(
        date.and_time(Default::default())
            .and_utc()
            .timestamp_millis(),
    )
}

fn history(rates: &[RefRate], value: impl Fn(&RefRate) -> Option<f64>) -> Vec<Point> {
    rates
        .iter()
        .filter_map(|rate| Some((day(&rate.effective_date)?, value(rate)?)))
        .collect()
}

/// A day's value, final when it is published the next morning.
fn published(history: impl IntoIterator<Item = Point>) -> Points {
    Points {
        partial: false,
        ..Points::new(Step::Day, Shape::Level, history)
    }
}

impl NewYorkFed {
    pub fn new(deps: &Deps) -> Result<Self, SeriesError> {
        Ok(Self {
            base: deps.base_url("NEWYORKFED_BASE_URL", "https://markets.newyorkfed.org")?,
        })
    }

    /// A search under `/api` from `since` to today, with its other parameters.
    fn search(&self, path: &str, since: &str, query: &[(&str, &str)]) -> reqwest::Url {
        let today = chrono::DateTime::from_timestamp_millis(now_ms() as i64).unwrap_or_default();
        let mut url = self.base.clone();
        url.path_segments_mut()
            .expect("the base URL was checked")
            .pop_if_empty()
            .push("api")
            .extend(path.split('/'))
            .push("search.json");
        url.query_pairs_mut()
            .append_pair("startDate", since)
            .append_pair("endDate", &today.format("%Y-%m-%d").to_string())
            .extend_pairs(query);
        url
    }

    async fn rates(&self, ctx: &Context) -> Result<Loaded, SeriesError> {
        let rate = |path, since| ctx.json(self.search(path, since, &[("type", "rate")]));
        let (effr, sofr): (RefRates, RefRates) = tokio::try_join!(
            rate("rates/unsecured/effr", "2000-07-03"),
            rate("rates/secured/sofr", "2018-04-02"),
        )?;
        let (effr, sofr) = (effr.ref_rates, sofr.ref_rates);
        let upper = |rate: &RefRate| rate.target_rate_to.or(rate.target_rate_from);
        // Dates like these sort as text.
        let latest = effr.iter().max_by_key(|rate| &rate.effective_date);
        let text = latest.and_then(|rate| {
            Some(match (rate.target_rate_from?, rate.target_rate_to) {
                (from, Some(to)) => format!("{from:.2} to {to:.2}%"),
                (target, None) => format!("{target:.2}%"),
            })
        });
        let target = Points {
            text,
            ..published(history(&effr, upper))
        };
        let (effr, sofr) = (
            history(&effr, |rate| rate.percent_rate),
            history(&sofr, |rate| rate.percent_rate),
        );
        if effr.is_empty() || sofr.is_empty() {
            return Err(ctx.unexpected("no rates"));
        }
        let spread = difference(&sofr, &effr);
        let series = [
            (TARGET, target),
            (EFFR, published(effr)),
            (SOFR, published(sofr)),
            (SOFR_EFFR, published(spread)),
        ];
        Ok(Loaded {
            series: series.map(|(id, points)| (id.to_string(), points)).into(),
            ..Loaded::default()
        })
    }

    async fn reverse_repo(&self, ctx: &Context) -> Result<Loaded, SeriesError> {
        // Overnight only: the longer ones of 2014 and 2015 would count on the day
        // they began and be missing on the others.
        let query = [("operationTypes", "reverserepo"), ("term", "overnight")];
        let url = self.search("rp/results", FACILITY_OPENED, &query);
        let reply: Repo = ctx.json(url).await?;
        let mut days: Vec<Point> = Vec::new();
        let operations = reply.repo.operations.iter();
        for (day, usd) in
            operations.filter_map(|one| Some((day(&one.operation_date)?, one.total_amt_accepted?)))
        {
            // Some days have a small exercise beside the operation.
            match days.iter_mut().rev().take(3).find(|known| known.0 == day) {
                Some(known) => known.1 += usd,
                None => days.push((day, usd)),
            }
        }
        Ok(Loaded::one(REVERSE_REPO, published(days)))
    }
}

#[async_trait]
impl Provider for NewYorkFed {
    fn source(&self) -> Source {
        Source {
            id: "newyorkfed",
            name: "New York Fed",
            url: "https://www.newyorkfed.org",
            credit: "Data: New York Fed",
            rate: Rate::PerMinute(20),
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        let info = |id: &str, name: &str, unit, dataset: &str, says: &str| SeriesInfo {
            dataset: dataset.into(),
            note: Some(format!(
                "{says} Subject to the Terms of Use posted at newyorkfed.org. The New York Fed is \
                 not responsible for its publication here, does not sanction or endorse any \
                 particular republication, and has no liability for your use."
            )),
            ..SeriesInfo::of_market(id, name, GROUP, unit)
        };
        vec![
            info(
                TARGET,
                "Fed target rate, upper bound",
                Unit::Yield,
                RATES,
                "The upper end of the range the Fed aims for. A single target until December 2008.",
            ),
            info(
                EFFR,
                "Effective federal funds rate",
                Unit::Yield,
                RATES,
                "What banks paid each other overnight, published the next business day.",
            ),
            info(
                SOFR,
                "Secured overnight financing rate (SOFR)",
                Unit::Yield,
                RATES,
                "What borrowing overnight against Treasuries cost, published the next business day.",
            ),
            SeriesInfo {
                baseline: Some(0.0),
                ..info(
                    SOFR_EFFR,
                    "SOFR less effective federal funds rate",
                    Unit::Yield,
                    RATES,
                    "Above zero, borrowing against Treasuries costs more than borrowing without. \
                     Computed here.",
                )
            },
            info(
                REVERSE_REPO,
                "Fed overnight reverse repo",
                Unit::Usd,
                REVERSE_REPO,
                "Cash that money funds and others left with the Fed overnight.",
            ),
        ]
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::daily(std::time::Duration::from_secs(3600))
    }

    async fn load(&self, dataset: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        match dataset {
            RATES => self.rates(ctx).await,
            _ => self.reverse_repo(ctx).await,
        }
    }
}
