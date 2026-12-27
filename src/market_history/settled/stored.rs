//! `funding` of the exchanges whose settlements are samples at intervals that
//! change: read from the table, so that each has the interval of its time.

use super::super::{
    funding::values,
    join::{floor, By, Point, Series, Wanted},
    HistoryError, Market, MarketHistory,
};
use crate::recorder::{Job, HOUR, MINUTE};

/// After a settlement the job has stored it by then.
const STORED_AFTER: i64 = 10 * MINUTE;

/// A market's settlements before some time, the newest first.
#[derive(Default)]
struct Found {
    rows: Vec<(i64, f64, Option<i64>)>,
    /// The oldest of all.
    since: Option<i64>,
    /// Of the exchange, the job looked up to here.
    looked_until: Option<i64>,
}

impl MarketHistory {
    pub(in crate::market_history) async fn stored(
        &self,
        market: &Market,
        wanted: &Wanted,
    ) -> Result<Series, HistoryError> {
        let recorder = &self.inner.recorder;
        let mut found = Found::default();
        if let Some(known) = recorder.market(&market.id) {
            let (id, exchange) = (known.id, market.exchange.clone());
            // One more, to see whether there is any.
            let (until, limit) = (wanted.until, wanted.limit as i64 + 1);
            let store = recorder.store(recorder.runs(Job::Funding))?;
            found = store
                .read(move |db| {
                    let rows = db
                        .prepare_cached(
                            "SELECT time, rate, interval FROM funding_settled
                             WHERE market = ?1 AND time < ?2 ORDER BY time DESC LIMIT ?3",
                        )?
                        .query_map((id, until, limit), |row| {
                            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                        })?
                        .collect::<rusqlite::Result<_>>()?;
                    let since = db
                        .prepare_cached("SELECT MIN(time) FROM funding_settled WHERE market = ?1")?
                        .query_row([id], |row| row.get(0))?;
                    let looked_until = db
                        .prepare_cached(
                            "SELECT MAX(until) FROM funding_sampled WHERE exchange = ?1",
                        )?
                        .query_row([exchange], |row| row.get(0))?;
                    Ok(Found {
                        rows,
                        since,
                        looked_until,
                    })
                })
                .await?;
        }
        let has_older = found.rows.len() > wanted.limit;
        found.rows.truncate(wanted.limit);
        found.rows.reverse();
        let points: Vec<_> = (found.rows.into_iter())
            .map(|(time, rate, interval)| Point {
                time,
                values: values(rate, interval),
                by: By::Recorder,
            })
            .collect();
        let due = floor(wanted.now - STORED_AFTER, HOUR);
        Ok(Series {
            older: points.first().filter(|_| has_older).map(|point| point.time),
            points,
            available_from: found.since,
            fetched_at: found.looked_until.unwrap_or(wanted.now),
            stale: wanted.until > due && found.looked_until.is_none_or(|until| until < due),
            partial: false,
        })
    }
}
