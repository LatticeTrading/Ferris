//! The job `apps`. Every day at 08:00 UTC it reads the files of two days ago,
//! one after the other, and then those of the 30 days before that it lacks.
//! What failed is asked for again an hour later.
//!
//! A missing file is a 403, which says either "not published yet" or "no
//! trades". The files of a day all come within minutes, so once some app has
//! one, a missing one is a day without trades. Only an app that was large the
//! day before or after is given another day.

use std::{collections::HashMap, time::Duration};

use reqwest::StatusCode;
use serde::Deserialize;
use serde_json::{json, Value};

use super::{file::Traded, AppsConfig, KnownApp, SCHEMA};
use crate::{
    hyperliquid::{
        budget::Budget,
        info::{number, unexpected, For, Info, InfoError},
    },
    proxy_cache::now_ms,
    recorder::{Job, Keep, Recorder, Store, StoreError, DAY, HOUR},
};

const JOB: For = For::Job("hyperliquidApps");
/// Files come at about 07:30 UTC on the second day after theirs.
const PUBLISHED_AT: i64 = 8 * HOUR;
const PUBLISHED_AFTER: i64 = 2;
const RETRY: i64 = HOUR;
/// So many of the largest apps without a file, and the day is not published.
const PROBES: usize = 5;
/// So many failures in a row are not one file's.
const FAILURES: u32 = 5;
/// An app that traded as much the day before or after did not just stop.
const LARGE_USD: f64 = 1e6;
/// The largest seen is 17 MB.
const MAX_FILE_BYTES: usize = 128 * 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(120);

/// Starts the job if this process has to do it. It ends with the recorder.
pub fn start(recorder: &Recorder, config: AppsConfig, budget: Budget) -> Result<(), InfoError> {
    if !recorder.runs(Job::Apps) || config.off {
        return Ok(());
    }
    let Ok(store) = recorder.store(true) else {
        return Ok(());
    };
    let keeper = Keeper {
        client: reqwest::Client::builder()
            .user_agent("ferris-market-data-backend/hyperliquid")
            .timeout(TIMEOUT)
            .build()
            .map_err(|error| InfoError::Internal(error.to_string()))?,
        info: Info::new(&config.base_url, budget)?,
        config,
        store,
    };
    tokio::spawn(async move {
        match keeper.run().await {
            Err(StoreError::Stopped) | Ok(()) => {}
            Err(error) => tracing::error!(%error, "Hyperliquid's apps are not recorded"),
        }
    });
    Ok(())
}

/// The last day whose files should be out.
pub(super) fn newest_day(now: i64) -> i64 {
    (now - PUBLISHED_AT).div_euclid(DAY) - PUBLISHED_AFTER
}

/// Whether to believe that an app of this volume the day before or after had no
/// trades on `day`.
pub(super) fn is_quiet(neighbour_usd: f64, day: i64, now: i64) -> bool {
    neighbour_usd < LARGE_USD || newest_day(now) > day
}

/// How a day ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    /// Everything there is of it is stored.
    Whole,
    /// Something of it is to be asked for again.
    Lacking,
    /// Hyperliquid does not answer: the other days wait too.
    Trouble,
}

struct Keeper {
    client: reqwest::Client,
    info: Info,
    config: AppsConfig,
    store: Store,
}

impl Keeper {
    /// Ends only when the database fails.
    async fn run(&self) -> Result<(), StoreError> {
        self.store.create(SCHEMA).await?;
        // The files stay for a year at least, this for 15 days.
        self.store.keep("app_exchange", Keep::Whole).await?;
        loop {
            let newest = newest_day(now_ms() as i64);
            let is_whole = self.pass(newest).await?;
            let now = now_ms() as i64;
            // The first pass takes hours, and another day may have come.
            if newest_day(now) > newest {
                continue;
            }
            let next = (now - PUBLISHED_AT).div_euclid(DAY) * DAY + DAY + PUBLISHED_AT;
            let wait = match is_whole {
                true => next - now,
                false => RETRY.min(next - now),
            };
            tokio::time::sleep(Duration::from_millis(wait as u64)).await;
        }
    }

    /// Reads whatever is missing. False if something still is.
    async fn pass(&self, newest: i64) -> Result<bool, StoreError> {
        let mut is_whole = true;
        match self.exchange_volumes().await {
            Ok(days) => self.store_volumes(days).await?,
            Err(error) => {
                tracing::warn!(%error, "Hyperliquid's volume has to wait");
                is_whole = false;
            }
        }
        for day in (newest - self.config.days + 1..=newest).rev() {
            match self.day(day).await? {
                Outcome::Whole => {}
                Outcome::Lacking => is_whole = false,
                Outcome::Trouble => return Ok(false),
            }
        }
        Ok(is_whole)
    }

    async fn day(&self, day: i64) -> Result<Outcome, StoreError> {
        let stored = self.stored(day).await?;
        let missing: Vec<&KnownApp> = self
            .config
            .apps
            .iter()
            .filter(|app| stored.get(&app.id) != Some(&app.addresses.len()))
            .collect();
        let mut is_published = !stored.is_empty();
        let mut without: Vec<&KnownApp> = Vec::new();
        let mut outcome = Outcome::Whole;
        let mut failures = 0;
        for app in &missing {
            match self.app(app, day).await {
                Ok(Some(traded)) => {
                    failures = 0;
                    is_published = true;
                    self.store_app(day, app, &traded).await?;
                }
                Ok(None) => {
                    failures = 0;
                    without.push(app);
                    if !is_published && without.len() == PROBES {
                        break;
                    }
                }
                Err(error) => {
                    tracing::warn!(error, app = app.id, day, "an app's day has to wait");
                    outcome = Outcome::Lacking;
                    failures += 1;
                    if failures == FAILURES {
                        return Ok(Outcome::Trouble);
                    }
                }
            }
            tokio::time::sleep(self.config.pause).await;
        }
        if !is_published {
            return Ok(Outcome::Lacking);
        }
        let neighbours = self.neighbours(day).await?;
        let now = now_ms() as i64;
        for app in without {
            let neighbour = neighbours.get(&app.id).copied().unwrap_or(0.0);
            if is_quiet(neighbour, day, now) {
                self.store_app(day, app, &Traded::default()).await?;
            } else {
                outcome = Outcome::Lacking;
            }
        }
        if !missing.is_empty() {
            tracing::info!(
                day,
                apps = missing.len(),
                "read a day of Hyperliquid's apps"
            );
        }
        self.store_read(day, now).await?;
        Ok(outcome)
    }

    /// `None` when none of its addresses has a file.
    async fn app(&self, app: &KnownApp, day: i64) -> Result<Option<Traded>, String> {
        let mut files = Vec::new();
        for address in &app.addresses {
            files.extend(self.file(address, day).await?);
        }
        if files.is_empty() {
            return Ok(None);
        }
        tokio::task::spawn_blocking(move || {
            let mut traded = Traded::default();
            for file in &files {
                traded.add_compressed(file)?;
            }
            Ok(Some(traded))
        })
        .await
        .map_err(|error| error.to_string())?
    }

    async fn file(&self, address: &str, day: i64) -> Result<Option<Vec<u8>>, String> {
        let date = chrono::DateTime::from_timestamp_millis(day * DAY)
            .expect("a day of this century")
            .format("%Y%m%d");
        let url = format!(
            "{}/builder_fills/{address}/{date}.csv.lz4",
            self.config.stats_url
        );
        let failed = |error: reqwest::Error| error.without_url().to_string();
        let mut response = self.client.get(url).send().await.map_err(failed)?;
        match response.status() {
            StatusCode::FORBIDDEN | StatusCode::NOT_FOUND => return Ok(None),
            status if !status.is_success() => return Err(format!("HTTP {}", status.as_u16())),
            _ => {}
        }
        let mut file = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(failed)? {
            if file.len() + chunk.len() > MAX_FILE_BYTES {
                return Err(format!("more than {MAX_FILE_BYTES} bytes"));
            }
            file.extend_from_slice(&chunk);
        }
        Ok(Some(file))
    }

    /// What all of Hyperliquid traded on each of the last days, once a trade.
    /// It is part of what the fees of any wallet are worked out from.
    async fn exchange_volumes(&self) -> Result<Vec<(i64, f64)>, InfoError> {
        const KIND: &str = "userFees";
        const NOBODY: &str = "0x0000000000000000000000000000000000000000";
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Fees {
            daily_user_vlm: Vec<Value>,
        }
        let fees: Fees = self.info.ask(JOB, KIND, json!({"user": NOBODY})).await?;
        let today = (now_ms() as i64).div_euclid(DAY);
        let days: Vec<_> = fees
            .daily_user_vlm
            .iter()
            .filter_map(|row| Some((day_named(row["date"].as_str()?)?, number(row, "exchange")?)))
            .filter(|(day, _)| *day < today)
            .collect();
        if days.is_empty() {
            return Err(unexpected(KIND, "no day with a volume"));
        }
        Ok(days)
    }

    async fn store_volumes(&self, days: Vec<(i64, f64)>) -> Result<(), StoreError> {
        self.store
            .write(move |db| {
                let mut insert = db.prepare_cached(
                    "INSERT OR REPLACE INTO app_exchange (day, volume) VALUES (?1, ?2)",
                )?;
                for day in days {
                    insert.execute(day)?;
                }
                Ok(())
            })
            .await
    }

    async fn store_app(&self, day: i64, app: &KnownApp, traded: &Traded) -> Result<(), StoreError> {
        let (id, addresses) = (app.id.clone(), app.addresses.len());
        let (volume, builder_volume) = (traded.volume, traded.builder_volume);
        let (fees, wallets) = (traded.fees, traded.wallets());
        self.store
            .write(move |db| {
                db.prepare_cached(
                    "INSERT OR REPLACE INTO app_day
                     (day, app, addresses, volume, builder_volume, fees, wallets)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                )?
                .execute((
                    day,
                    id,
                    addresses as i64,
                    volume,
                    builder_volume,
                    fees,
                    wallets as i64,
                ))?;
                Ok(())
            })
            .await
    }

    async fn store_read(&self, day: i64, now: i64) -> Result<(), StoreError> {
        self.store
            .write(move |db| {
                db.execute(
                    "INSERT OR IGNORE INTO app_read (day, read_at) VALUES (?1, ?2)",
                    (day, now),
                )?;
                Ok(())
            })
            .await
    }

    /// Of each app, how many addresses its row of `day` was made of.
    async fn stored(&self, day: i64) -> Result<HashMap<String, usize>, StoreError> {
        self.store
            .read(move |db| {
                db.prepare_cached("SELECT app, addresses FROM app_day WHERE day = ?1")?
                    .query_map([day], |row| {
                        Ok((row.get(0)?, row.get::<_, i64>(1)? as usize))
                    })?
                    .collect()
            })
            .await
    }

    /// The larger volume of the day before and the day after, by app.
    async fn neighbours(&self, day: i64) -> Result<HashMap<String, f64>, StoreError> {
        self.store
            .read(move |db| {
                db.prepare_cached(
                    "SELECT app, max(volume) FROM app_day WHERE day IN (?1, ?2) GROUP BY app",
                )?
                .query_map([day - 1, day + 1], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect()
            })
            .await
    }
}

/// The day `2026-12-24` names.
fn day_named(date: &str) -> Option<i64> {
    let date: chrono::NaiveDate = date.parse().ok()?;
    let midnight = date.and_hms_opt(0, 0, 0)?.and_utc();
    Some(midnight.timestamp_millis().div_euclid(DAY))
}
