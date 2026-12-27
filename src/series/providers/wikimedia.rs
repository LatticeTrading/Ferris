//! Readers of a coin's article in the English Wikipedia, from Wikimedia's page
//! view API (<https://doc.wikimedia.org/generated-data-platform/aqs/analytics-api/>).
//!
//! One request has an article's whole past, a row a day since July 2015, up to
//! yesterday. A day that was not counted yet has no row. `user` leaves out
//! declared bots.
//!
//! Views are counted by title: those from before a page was renamed are of its
//! old name and are not here, and a redirect's are not added.
//!
//! Wikimedia allows 200 requests a minute to a client that says how to reach
//! its operator, else 10 (<https://www.mediawiki.org/wiki/Wikimedia_APIs/Rate_limits>),
//! so without `FERRIS_CONTACT_EMAIL` there are no such series.

use std::time::Duration;

use async_trait::async_trait;
use axum::http::header;
use chrono::{DateTime, NaiveDate};
use serde::Deserialize;

use crate::{
    coins,
    proxy_cache::now_ms,
    series::{
        Context, Deps, Loaded, Points, Provider, Rate, Refresh, SeriesError, SeriesInfo, Shape,
        Source, Step, Unit,
    },
};

/// The first day there is.
const START: &str = "2015070100";

pub struct Wikimedia {
    base: reqwest::Url,
    /// How the operator is reached. `None`: this source is left out.
    contact: Option<String>,
}

#[derive(Deserialize)]
struct Reply {
    items: Vec<Day>,
}

#[derive(Deserialize)]
struct Day {
    /// `2026122500`
    timestamp: String,
    views: f64,
}

impl Wikimedia {
    pub fn new(deps: &Deps) -> Result<Self, SeriesError> {
        let default = "https://wikimedia.org/api/rest_v1";
        Ok(Self {
            base: deps.base_url("WIKIMEDIA_BASE_URL", default)?,
            contact: deps.setting("FERRIS_CONTACT_EMAIL").map(String::from),
        })
    }
}

#[async_trait]
impl Provider for Wikimedia {
    fn source(&self) -> Source {
        Source {
            id: "wikimedia",
            name: "Wikimedia",
            url: "https://en.wikipedia.org",
            credit: "Data: Wikimedia Foundation, page views of Wikipedia",
            rate: Rate::PerMinute(60),
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        if self.contact.is_none() {
            return Vec::new();
        }
        let with_article = coins::all().iter().filter_map(|coin| {
            let title = coin.wikipedia.as_ref()?;
            Some(SeriesInfo {
                shape: Shape::Flow,
                note: Some(format!(
                    "Daily views of the English article \u{201c}{title}\u{201d}. News brings \
                     readers, and so does a price that moves."
                )),
                dataset: title.clone(),
                key: String::new(),
                ..SeriesInfo::of_asset(
                    &coin.coin,
                    "wikipedia-views",
                    format!("{} views on Wikipedia", coin.name()),
                    "Attention",
                    Unit::Count,
                )
            })
        });
        with_article.collect()
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::daily(Duration::from_secs(6 * 3600))
    }

    async fn load(&self, title: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        let contact = self.contact.as_deref().unwrap_or_default();
        let article = title.replace(' ', "_");
        let today = DateTime::from_timestamp_millis(now_ms() as i64).unwrap_or_default();
        let mut url = self.base.clone();
        if let Ok(mut path) = url.path_segments_mut() {
            path.pop_if_empty().extend([
                "metrics",
                "pageviews",
                "per-article",
                "en.wikipedia",
                "all-access",
                "user",
                &article,
                "daily",
                START,
                &today.format("%Y%m%d00").to_string(),
            ]);
        }
        let agent = format!("ferris-market-data-backend (https://latticeterminal.com; {contact})");
        let request = ctx.client().get(url).header(header::USER_AGENT, agent);
        let body = ctx.send(request).await?;
        let reply: Reply = serde_json::from_slice(&body).map_err(|error| ctx.unexpected(error))?;
        let history = reply
            .items
            .iter()
            .filter_map(|day| Some((start_of(&day.timestamp)?, day.views)));
        let points = Points {
            url: Some(format!("https://en.wikipedia.org/wiki/{article}")),
            ..Points::new(Step::Day, Shape::Flow, history)
        };
        Ok(Loaded::one("", points))
    }
}

fn start_of(stamp: &str) -> Option<i64> {
    let date = NaiveDate::parse_from_str(stamp.get(..8)?, "%Y%m%d").ok()?;
    Some(date.and_hms_opt(0, 0, 0)?.and_utc().timestamp_millis())
}
