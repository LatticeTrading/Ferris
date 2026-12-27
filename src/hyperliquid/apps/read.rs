//! What the stored days add up to.

use std::collections::{BTreeSet, HashMap};

use axum::{
    extract::{rejection::QueryRejection, Query, State},
    http::header,
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{Deserialize, Serialize};

use super::{AppsConfig, KnownApp};
use crate::{
    hyperliquid::info::{InfoError, SITE_URL, SOURCE},
    proxy_cache::{self, now_ms},
    recorder::{Job, Recorder, RouteError, StoreError, DAY},
};

const PERIODS: [i64; 3] = [1, 7, 30];
const DEFAULT_PERIOD: i64 = 7;
/// Since the end of the newest day. They come two days and eight hours late.
const STALE_AFTER: i64 = 3 * DAY;
/// How long a browser may reuse a response without asking this server again.
const CLIENT_CACHE_CONTROL: &str = "public, max-age=300";

/// A day all apps were read for.
#[derive(Debug, Clone, Copy)]
pub(super) struct ReadDay {
    pub day: i64,
    pub exchange_volume: Option<f64>,
    /// ms.
    pub read_at: i64,
}

#[derive(Debug, Clone)]
pub(super) struct AppDay {
    pub day: i64,
    pub app: String,
    pub volume: f64,
    pub builder_volume: f64,
    pub fees: f64,
    pub wallets: f64,
}

/// Newest first.
type ReadDays = Vec<ReadDay>;

async fn stored(recorder: &Recorder, period: i64) -> Result<(ReadDays, Vec<AppDay>), StoreError> {
    let store = recorder.store(recorder.runs(Job::Apps))?;
    store
        .read(move |db| {
            let days: ReadDays = db
                .prepare_cached(
                    "SELECT day, volume, read_at FROM app_read LEFT JOIN app_exchange USING (day)
                     ORDER BY day DESC",
                )?
                .query_map([], |row| {
                    Ok(ReadDay {
                        day: row.get(0)?,
                        exchange_volume: row.get(1)?,
                        read_at: row.get(2)?,
                    })
                })?
                .collect::<rusqlite::Result<_>>()?;
            let last = days.first().map_or(0, |day| day.day);
            let rows = db
                .prepare_cached(
                    "SELECT day, app, volume, builder_volume, fees, wallets FROM app_day
                     WHERE day > ?1 AND day <= ?2",
                )?
                .query_map([last - 2 * period, last], |row| {
                    Ok(AppDay {
                        day: row.get(0)?,
                        app: row.get(1)?,
                        volume: row.get(2)?,
                        builder_volume: row.get(3)?,
                        fees: row.get(4)?,
                        wallets: row.get(5)?,
                    })
                })?
                .collect::<rusqlite::Result<_>>()?;
            Ok((days, rows))
        })
        .await
}

/// What one app traded on each day of all that were read, `[ms, dollars]`,
/// oldest first.
pub async fn volumes(recorder: &Recorder, app: &str) -> Result<Vec<(i64, f64)>, StoreError> {
    let app = app.to_string();
    let store = recorder.store(recorder.runs(Job::Apps))?;
    store
        .read(move |db| {
            db.prepare_cached(
                "SELECT day, volume FROM app_read JOIN app_day USING (day)
                 WHERE app = ?1 ORDER BY day",
            )?
            .query_map([app], |row| Ok((row.get::<_, i64>(0)? * DAY, row.get(1)?)))?
            .collect()
        })
        .await
}

/// The ids of the apps something was traded through on any day.
pub async fn traded(recorder: &Recorder) -> Result<BTreeSet<String>, StoreError> {
    let store = recorder.store(recorder.runs(Job::Apps))?;
    store
        .read(|db| {
            db.prepare_cached("SELECT DISTINCT app FROM app_day WHERE volume > 0")?
                .query_map([], |row| row.get(0))?
                .collect()
        })
        .await
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AppRow<'a> {
    pub id: &'a str,
    pub name: &'a str,
    pub url: Option<&'a str>,
    pub volume_usd: Option<f64>,
    pub previous_volume_usd: Option<f64>,
    /// Percent.
    pub share_percent: Option<f64>,
    pub fees_usd: Option<f64>,
    pub fee_bps: Option<f64>,
    pub wallets_per_day: Option<f64>,
    pub builder_dex_volume_usd: Option<f64>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AppsResponse<'a> {
    source: &'static str,
    source_url: &'static str,
    pub fetched_at: Option<i64>,
    pub stale: bool,
    days: i64,
    /// The start of the first day and the end of the last one, ms.
    pub from: Option<i64>,
    pub to: Option<i64>,
    pub days_stored: usize,
    pub exchange_volume_usd: Option<f64>,
    pub apps: Vec<AppRow<'a>>,
}

/// `None` unless there is a row for each of `days`.
fn sum(rows: &[&AppDay], days: &BTreeSet<i64>, value: impl Fn(&AppDay) -> f64) -> Option<f64> {
    let of_days = rows.iter().filter(|row| days.contains(&row.day));
    let (count, sum) = of_days.fold((0, 0.0), |(count, sum), row| (count + 1, sum + value(row)));
    (count > 0 && count == days.len()).then_some(sum)
}

/// The `period` days that end with the newest, and as many before them.
/// `days` come newest first.
pub(super) fn add_up<'a>(
    known: &'a [KnownApp],
    days: &[ReadDay],
    rows: &[AppDay],
    period: i64,
    now: i64,
) -> AppsResponse<'a> {
    let newest = days.first();
    let last = newest.map_or(0, |newest| newest.day);
    let within = |ends: i64| {
        let days = days
            .iter()
            .filter(move |day| (ends - period + 1..=ends).contains(&day.day));
        days.copied()
    };
    let current: BTreeSet<i64> = within(last).map(|day| day.day).collect();
    let mut before: BTreeSet<i64> = within(last - period).map(|day| day.day).collect();
    let is_whole = |days: &BTreeSet<i64>| days.len() as i64 == period;
    if !is_whole(&before) {
        before.clear();
    }
    // Each trade once, while an app's fills are one side of it.
    let exchange_volume = is_whole(&current)
        .then(|| {
            within(last)
                .map(|day| day.exchange_volume)
                .sum::<Option<f64>>()
        })
        .flatten();

    let mut by_app: HashMap<&str, Vec<&AppDay>> = HashMap::new();
    for row in rows {
        by_app.entry(&row.app).or_default().push(row);
    }
    let mut apps: Vec<_> = known
        .iter()
        .filter_map(|app| {
            let rows = by_app.get(app.id.as_str())?;
            let mut shown = rows
                .iter()
                .filter(|row| current.contains(&row.day) || before.contains(&row.day));
            if shown.all(|row| row.volume == 0.0) {
                return None;
            }
            let of_current = |value: fn(&AppDay) -> f64| sum(rows, &current, value);
            let volume = of_current(|row| row.volume);
            let fees = of_current(|row| row.fees);
            let traded = volume.filter(|volume| *volume > 0.0);
            Some(AppRow {
                id: &app.id,
                name: &app.name,
                url: app.url.as_deref(),
                volume_usd: volume,
                previous_volume_usd: sum(rows, &before, |row| row.volume),
                share_percent: volume
                    .zip(exchange_volume)
                    .map(|(volume, all)| volume / (2.0 * all) * 100.0)
                    .filter(|share| share.is_finite()),
                fees_usd: fees,
                fee_bps: fees
                    .zip(traded)
                    .map(|(fees, volume)| fees / volume * 10_000.0),
                wallets_per_day: of_current(|row| row.wallets)
                    .map(|wallets| wallets / current.len() as f64),
                builder_dex_volume_usd: of_current(|row| row.builder_volume),
            })
        })
        .collect();
    let volume = |app: &AppRow| app.volume_usd.unwrap_or(-1.0);
    apps.sort_by(|a, b| volume(b).total_cmp(&volume(a)));
    let to = newest.map(|newest| (newest.day + 1) * DAY);
    AppsResponse {
        source: SOURCE,
        source_url: SITE_URL,
        fetched_at: newest.map(|newest| newest.read_at),
        stale: to.is_some_and(|to| now - to > STALE_AFTER),
        days: period,
        from: current.first().map(|first| first * DAY),
        to,
        days_stored: days.len(),
        exchange_volume_usd: exchange_volume,
        apps,
    }
}

#[derive(Clone)]
struct Routes {
    recorder: Recorder,
    config: AppsConfig,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AppsQuery {
    days: Option<i64>,
}

async fn get_apps(
    State(routes): State<Routes>,
    query: Result<Query<AppsQuery>, QueryRejection>,
) -> Result<Response, RouteError> {
    if routes.config.off {
        return Ok(InfoError::SourceOff.into_response());
    }
    let Query(query) = query.map_err(|error| RouteError::Validation(error.body_text()))?;
    let period = query.days.unwrap_or(DEFAULT_PERIOD);
    if !PERIODS.contains(&period) {
        return Err(RouteError::Validation("`days` must be 1, 7 or 30".into()));
    }
    let (days, rows) = stored(&routes.recorder, period).await?;
    let body = add_up(&routes.config.apps, &days, &rows, period, now_ms() as i64);
    // While days are being fetched the next one is minutes away.
    let passing = body.stale || body.days_stored < period as usize;
    let mut response = Json(body).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        proxy_cache::cache_control(CLIENT_CACHE_CONTROL, passing),
    );
    Ok(response)
}

/// Routes carry their own state, so they merge into the main router as is.
pub fn router(recorder: Recorder, config: AppsConfig) -> Router {
    Router::new()
        .route("/v1/hyperliquid/apps", get(get_apps))
        .with_state(Routes { recorder, config })
}
