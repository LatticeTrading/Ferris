//! Ethereum's upgrades, from Forkcast (<https://forkcast.org>).
//!
//! `GET /api/upgrades.json`, no key: 9 KB, all upgrades since the Merge. It
//! changes a few times a year; `/llms.txt` beside it says what the members
//! mean. Its `projectedActivation` is Forkcast's own working estimate and never
//! an announced date, so such an event is tentative and says so.

use std::time::Duration;

use async_trait::async_trait;
use chrono::NaiveDate;
use reqwest::Url;
use serde::Deserialize;
use serde_json::Value;

use super::{base_url, client, endpoint, fetch, Reach, Reader, Source, SourceError};
use crate::events::record::{Importance, Kind, Precision, Record};

const SOURCE: Source = Source {
    id: "forkcast",
    part: "",
    name: "Forkcast",
    url: SITE,
    every: Duration::from_secs(6 * 3600),
    reach: Reach::Ahead,
};
const SITE: &str = "https://forkcast.org";

pub struct Forkcast {
    client: reqwest::Client,
    url: Url,
}

#[derive(Deserialize)]
struct Reply {
    upgrades: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Upgrade {
    id: String,
    name: String,
    status: String,
    tagline: Option<String>,
    /// Text for people: `Dec 3, 2025`, or `2027`.
    activation_date_label: Option<String>,
    /// `2027-01-26`; only of an upgrade that is still to come.
    projected_activation: Option<String>,
    /// `/upgrade/glamsterdam`; the oldest have none.
    url: Option<String>,
}

impl Forkcast {
    pub fn from_env() -> Result<Self, SourceError> {
        Self::new(&base_url("FORKCAST_BASE_URL", SITE))
    }

    pub fn new(base_url: &str) -> Result<Self, SourceError> {
        Ok(Self {
            client: client(SOURCE.id)?,
            url: endpoint(base_url, &["api", "upgrades.json"])?,
        })
    }
}

#[async_trait]
impl Reader for Forkcast {
    fn source(&self) -> Source {
        SOURCE
    }

    /// Every upgrade with a date, shipped ones included.
    async fn read(&self) -> Result<Vec<Record>, SourceError> {
        let reply: Reply = fetch(self.client.get(self.url.clone())).await?;
        let upgrades = reply.upgrades.into_iter();
        let records: Vec<_> = upgrades
            .filter_map(|upgrade| record(serde_json::from_value(upgrade).ok()?))
            .collect();
        if records.is_empty() {
            return Err(SourceError::Data("no upgrade with a date".into()));
        }
        Ok(records)
    }
}

/// `None` for an upgrade without a day.
fn record(upgrade: Upgrade) -> Option<Record> {
    let live = upgrade.status == "Live";
    let planning = upgrade.status == "Planning";
    let label = upgrade.activation_date_label;
    let day = if live {
        NaiveDate::parse_from_str(label.as_deref()?.trim(), "%b %d, %Y")
    } else {
        NaiveDate::parse_from_str(upgrade.projected_activation?.trim(), "%Y-%m-%d")
    };
    let midnight = day.ok()?.and_hms_opt(0, 0, 0)?.and_utc();
    let caution = match label {
        _ if live => None,
        Some(label) if planning => Some(format!(
            "Planned for {label}. The day is Forkcast's estimate, not an announced one."
        )),
        _ => Some("The date is Forkcast's estimate, not an announced one.".to_string()),
    };
    let detail: Vec<_> = caution.into_iter().chain(upgrade.tagline).collect();
    Some(Record {
        id: format!("{}:{}", SOURCE.id, upgrade.id),
        source: SOURCE.id.into(),
        topic: None,
        exchange: None,
        kind: Kind::Upgrade,
        importance: if planning {
            Importance::Low
        } else {
            Importance::High
        },
        title: upgrade.name,
        detail: (!detail.is_empty()).then(|| detail.join(" ")),
        at: Some(midnight.timestamp_millis().try_into().ok()?),
        until: None,
        precision: Precision::Day,
        tentative: !live,
        published_at: None,
        assets: vec!["ETH".to_string()],
        url: Some(format!("{SITE}{}", upgrade.url.unwrap_or_default())),
        amount_usd: None,
    })
}
