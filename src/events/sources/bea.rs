//! The Bureau of Economic Analysis' release dates
//! (<https://www.bea.gov/news/schedule>): GDP, and Personal Income and Outlays
//! with the price index the Fed watches.
//!
//! One file, 12 KB, no key, times with their offset. On 27 December 2026 it
//! reached from January 2025 to December 2027.

use std::{collections::HashMap, time::Duration};

use async_trait::async_trait;
use chrono::DateTime;
use reqwest::Url;
use serde::Deserialize;
use serde_json::Value;

use super::{base_url, client, endpoint, fetch, Reach, Reader, Source, SourceError};
use crate::{
    events::record::{Importance, Kind, Record},
    proxy_cache::now_ms,
};

const SOURCE: Source = Source {
    id: "bea",
    part: "",
    name: "U.S. Bureau of Economic Analysis",
    url: "https://www.bea.gov/news/schedule",
    every: Duration::from_secs(6 * 3600),
    reach: Reach::Calendar,
};
const DEFAULT_BASE_URL: &str = "https://apps.bea.gov";

struct Release {
    /// Its name in the file.
    name: &'static str,
    topic: &'static str,
    title: &'static str,
    url: &'static str,
}

const RELEASES: [Release; 2] = [
    Release {
        name: "Gross Domestic Product",
        topic: "gdp",
        title: "US GDP",
        url: "https://www.bea.gov/data/gdp/gross-domestic-product",
    },
    Release {
        name: "Personal Income and Outlays",
        topic: "pce",
        title: "US personal income and PCE prices",
        url: "https://www.bea.gov/data/personal-consumption-expenditures-price-index",
    },
];

#[derive(Deserialize)]
struct Dates {
    release_dates: Vec<String>,
}

pub struct Bea {
    client: reqwest::Client,
    url: Url,
}

impl Bea {
    pub fn from_env() -> Result<Self, SourceError> {
        Self::new(&base_url("BEA_BASE_URL", DEFAULT_BASE_URL))
    }

    pub fn new(base_url: &str) -> Result<Self, SourceError> {
        Ok(Self {
            client: client(SOURCE.id)?,
            url: endpoint(base_url, &["API", "signup", "release_dates.json"])?,
        })
    }
}

#[async_trait]
impl Reader for Bea {
    fn source(&self) -> Source {
        SOURCE
    }

    async fn read(&self) -> Result<Vec<Record>, SourceError> {
        // Beside the releases stands when the file was made.
        let mut file: HashMap<String, Value> = fetch(self.client.get(self.url.clone())).await?;
        let mut records = Vec::new();
        for release in &RELEASES {
            let none = || SourceError::Data(format!("no dates of {}", release.name));
            let dates = file.remove(release.name).ok_or_else(none)?;
            let dates: Dates = serde_json::from_value(dates).map_err(|_| none())?;
            for text in dates.release_dates {
                let at = DateTime::parse_from_rfc3339(&text)
                    .ok()
                    .and_then(|at| u64::try_from(at.timestamp_millis()).ok())
                    .ok_or_else(|| SourceError::Data(format!("not a time: {text}")))?;
                let day = text.get(..10).unwrap_or(&text);
                let id = format!("{}:{}:{day}", SOURCE.id, release.topic);
                records.push(Record {
                    topic: Some(release.topic.into()),
                    importance: Importance::Medium,
                    at: Some(at),
                    url: Some(release.url.into()),
                    ..Record::new(id, SOURCE.id, Kind::Release, release.title.into())
                });
            }
            let now = Some(now_ms());
            let topic = |record: &&Record| record.topic.as_deref() == Some(release.topic);
            if !records.iter().filter(topic).any(|record| record.at > now) {
                return Err(none());
            }
        }
        Ok(records)
    }
}
