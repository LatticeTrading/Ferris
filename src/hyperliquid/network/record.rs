//! The job `network`: once a day, soon after midnight UTC, the HYPE the
//! Assistance Fund holds and the HYPE staked. Hyperliquid has neither's past.
//! On the first day it reads them at once.

use std::time::Duration;

use super::{super::info::For, NetworkService};
use crate::{
    proxy_cache::{now_ms, RefreshError},
    recorder::{Job, Keep, Recorder, Store, StoreError, DAY, MINUTE},
};

const JOB: For = For::Job("hyperliquidNetwork");
/// After midnight, when much else begins too.
const READ_AT: i64 = 3 * MINUTE;
const RETRY: Duration = Duration::from_secs(300);

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS hyperliquid_network (
    day INTEGER PRIMARY KEY,   -- days since 1970
    fund_hype REAL,            -- held by the Assistance Fund
    staked_hype REAL           -- with all validators
);
";

/// One day's figures, as they stood when it began.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Day {
    /// Its start, ms.
    pub time: i64,
    pub fund_hype: Option<f64>,
    pub staked_hype: Option<f64>,
}

/// Every day stored, oldest first.
pub async fn days(recorder: &Recorder) -> Result<Vec<Day>, StoreError> {
    let store = recorder.store(recorder.runs(Job::Network))?;
    store
        .read(|db| {
            db.prepare_cached(
                "SELECT day, fund_hype, staked_hype FROM hyperliquid_network ORDER BY day",
            )?
            .query_map([], |row| {
                Ok(Day {
                    time: row.get::<_, i64>(0)? * DAY,
                    fund_hype: row.get(1)?,
                    staked_hype: row.get(2)?,
                })
            })?
            .collect()
        })
        .await
}

/// Starts the job if this process has to do it. It ends with the recorder.
pub fn start(recorder: &Recorder, service: &NetworkService) {
    if !recorder.runs(Job::Network) || service.inner.config.off {
        return;
    }
    let Ok(store) = recorder.store(true) else {
        return;
    };
    let service = service.clone();
    tokio::spawn(async move {
        if let Err(error) = run(&service, &store).await {
            if !matches!(error, StoreError::Stopped) {
                tracing::error!(%error, "Hyperliquid's own figures are not recorded");
            }
        }
    });
}

/// Ends only when the database fails.
async fn run(service: &NetworkService, store: &Store) -> Result<(), StoreError> {
    store.create(SCHEMA).await?;
    let daily = Keep::Daily {
        column: "day",
        unit: DAY,
    };
    store.keep("hyperliquid_network", daily).await?;
    loop {
        let now = now_ms() as i64;
        let day = now.div_euclid(DAY);
        let wait = match read_missing(service, store, day).await? {
            None => {
                let next = (day + 1) * DAY + READ_AT;
                Duration::from_millis((next - now) as u64)
            }
            Some(wait) => wait,
        };
        tokio::time::sleep(wait).await;
    }
}

/// Reads what `day` has no value of yet. Returns when to try again if that did
/// not bring all of it.
async fn read_missing(
    service: &NetworkService,
    store: &Store,
    day: i64,
) -> Result<Option<Duration>, StoreError> {
    let (has_fund, has_staked): (bool, bool) = store
        .read(move |db| {
            db.query_row(
                "SELECT count(fund_hype), count(staked_hype) FROM hyperliquid_network
                 WHERE day = ?1",
                [day],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
        .await?;
    let mut fund = None;
    let mut staked = None;
    let mut wait: Option<Duration> = None;
    let mut failed = |error: super::InfoError| {
        tracing::warn!(%error, "one of Hyperliquid's own figures has to wait");
        wait = wait.max(Some(error.retry_after().unwrap_or(RETRY)));
    };
    if !has_fund {
        match service.fetch_fund(JOB).await {
            Ok(balance) => fund = Some(balance.hype),
            Err(error) => failed(error),
        }
    }
    if !has_staked {
        match service.fetch_staking(JOB).await {
            Ok(staking) => staked = Some(staking.hype),
            Err(error) => failed(error),
        }
    }
    if fund.or(staked).is_some() {
        store
            .write(move |db| {
                db.execute(
                    "INSERT INTO hyperliquid_network (day, fund_hype, staked_hype)
                     VALUES (?1, ?2, ?3)
                     ON CONFLICT (day) DO UPDATE SET
                         fund_hype = coalesce(fund_hype, excluded.fund_hype),
                         staked_hype = coalesce(staked_hype, excluded.staked_hype)",
                    (day, fund, staked),
                )
            })
            .await?;
    }
    Ok(wait)
}
