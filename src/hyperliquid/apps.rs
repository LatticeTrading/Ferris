//! `GET /v1/hyperliquid/apps`: the apps people trade on Hyperliquid through,
//! told by the builder code each puts on its orders.
//!
//! Hyperliquid publishes one file for each code and day, with every fill
//! (https://hyperliquid.gitbook.io/hyperliquid-docs/trading/builder-codes),
//! about two days later. The recorder's job `apps` ([`job`]) reads them once a
//! day and keeps the days' totals; the route ([`read`]) adds those up and asks
//! nobody.
//!
//! Hyperliquid lists no codes. Those of `data/hyperliquid_apps.json` come from
//! DefiLlama's open adapters (`factory/hyperliquid.ts` and the ones on their
//! own in `DefiLlama/dimension-adapters`, 2026-12-27): names and addresses, the
//! largest first. Of the large ones Hyperliquid's own `referral` gives a code
//! that fits the name, where it has one. An app may have several addresses.

use std::{sync::LazyLock, time::Duration};

use serde::Deserialize;

use super::info::SOURCE;
use crate::sources;

mod file;
pub mod job;
pub mod read;
#[cfg(test)]
mod tests;

pub use read::router;

const DEFAULT_STATS_URL: &str = "https://stats-data.hyperliquid.xyz/Mainnet";

/// `app` is [`KnownApp::id`], a day counts from 1970, amounts are US dollars.
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS app_day (
    day INTEGER NOT NULL,
    app TEXT NOT NULL,
    addresses INTEGER NOT NULL,     -- how many the app had when it was read
    volume REAL NOT NULL,
    builder_volume REAL NOT NULL,   -- of that, on the builders' exchanges
    fees REAL NOT NULL,             -- the app's own
    wallets INTEGER NOT NULL,
    PRIMARY KEY (day, app)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS app_read (
    day INTEGER PRIMARY KEY,        -- every app was asked for
    read_at INTEGER NOT NULL        -- ms
);
CREATE TABLE IF NOT EXISTS app_exchange (
    day INTEGER PRIMARY KEY,
    volume REAL NOT NULL            -- all of Hyperliquid, each trade once
);
";

#[derive(Debug, Clone, Deserialize)]
pub struct KnownApp {
    /// Lower case with dashes. It is part of the database.
    pub id: String,
    pub name: String,
    pub url: Option<String>,
    /// Lower case, as the files' addresses are.
    pub addresses: Vec<String>,
}

/// The largest first.
pub fn known() -> &'static [KnownApp] {
    static APPS: LazyLock<Vec<KnownApp>> = LazyLock::new(|| {
        serde_json::from_str(include_str!("../data/hyperliquid_apps.json"))
            .expect("the list of apps is part of the program")
    });
    &APPS
}

#[derive(Debug, Clone)]
pub struct AppsConfig {
    /// The folder with `builder_fills`.
    pub stats_url: String,
    /// Hyperliquid's REST address.
    pub base_url: String,
    pub apps: Vec<KnownApp>,
    /// How many days are fetched back from the newest.
    pub days: i64,
    /// Between two files.
    pub pause: Duration,
    /// The operator switched Hyperliquid off (`SOURCES_OFF`).
    pub off: bool,
}

impl AppsConfig {
    pub fn new(base_url: &str) -> Self {
        Self {
            stats_url: DEFAULT_STATS_URL.into(),
            base_url: base_url.into(),
            apps: known().to_vec(),
            days: 30,
            pause: Duration::from_secs(2),
            off: sources::is_off(SOURCE),
        }
    }

    pub fn from_env(base_url: &str) -> Self {
        let mut config = Self::new(base_url);
        if let Ok(url) = std::env::var("HYPERLIQUID_STATS_BASE_URL") {
            config.stats_url = url.trim().trim_end_matches('/').into();
        }
        config
    }
}
