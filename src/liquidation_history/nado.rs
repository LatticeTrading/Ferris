//! Nado: snapshots of what has been liquidated in each market since it began,
//! in dollars. A liquidation here is the difference between two of them: it has
//! a value and the time of the later one, but no side, price or size.
//!
//! Snapshots are read five minutes apart from the first start on, and an hour
//! apart before that, back to 2025-11-17. One request holds 20 of all markets.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use serde::Deserialize;
use serde_json::json;

use super::{
    answer, client,
    store::{cover, last_covered, save, Covered, Names, Row},
    Pace, SourceError,
};
use crate::{
    exchanges::ccxt::{CatalogScope, CcxtService, LiquidationMarkets, Venue},
    proxy_cache::now_ms,
    recorder::{Store, HOUR, MINUTE},
};

pub(super) const SOURCE: &str = "nado";
/// The part that is known to five minutes.
pub(super) const FINE_SOURCE: &str = "nado/5m";
pub(super) const FINE: i64 = 5 * MINUTE;
/// The archive refuses requests that come faster.
const PACE: Duration = Duration::from_secs(12);
const SNAPSHOTS: i64 = 20;
/// A snapshot is there this long after its time.
const SETTLED_AFTER: i64 = 30_000;
/// After a longer break the hours in between are enough.
const LONGEST_FINE_GAP: i64 = 12 * HOUR;
/// 2025-11-17, 18:00: an hour after the first snapshot.
pub(super) const BEGINNING: i64 = 1_763_402_400_000;

pub(super) async fn run(ccxt: CcxtService, store: Store, base: String) {
    let reader = match client() {
        Ok(client) => Reader {
            store,
            client,
            url: format!("{base}/v1"),
        },
        Err(error) => {
            tracing::error!(%error, "Nado's liquidations are not recorded");
            return;
        }
    };
    let mut pace = Pace::new(SOURCE, PACE);
    loop {
        let step = match markets(&ccxt).await {
            Ok(markets) => reader.step(&markets).await,
            Err(error) => Err(error),
        };
        if !pace.next(step).await {
            return;
        }
    }
}

async fn markets(ccxt: &CcxtService) -> Result<Arc<LiquidationMarkets>, SourceError> {
    let markets = ccxt.liquidation_markets(Venue::Nado, CatalogScope::Default);
    let markets = markets.await;
    markets.map_err(|error| SourceError::Upstream(error.to_string()))
}

pub(super) struct Reader {
    pub store: Store,
    pub client: reqwest::Client,
    pub url: String,
}

#[derive(Deserialize)]
pub(super) struct Answer {
    pub snapshots: Vec<Snapshot>,
}

#[derive(Deserialize)]
pub(super) struct Snapshot {
    /// Seconds.
    timestamp: i64,
    /// By product id, in dollars times 10^18.
    cumulative_liquidation_amounts: BTreeMap<String, String>,
}

/// Snapshots are asked for by the time before which they were taken, a full
/// number of steps: the last one before it is then the last of its step.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Request {
    until: i64,
    step: i64,
    count: i64,
}

impl Reader {
    pub async fn step(&self, markets: &LiquidationMarkets) -> Result<Duration, SourceError> {
        let known = self
            .store
            .read(|db| {
                let known = last_covered(db, SOURCE)?;
                Ok(known.zip(last_covered(db, FINE_SOURCE)?))
            })
            .await?;
        let now = now_ms() as i64;
        let last = (now - SETTLED_AFTER).div_euclid(FINE) * FINE;
        let Some((known, fine)) = known else {
            // The first hour in five minutes; the past goes on from its start.
            let since = now.div_euclid(HOUR) * HOUR;
            if last <= since {
                return Ok(Duration::from_millis((FINE + SETTLED_AFTER) as u64));
            }
            let span = Covered { since, until: last };
            let request = Request {
                until: last,
                step: FINE,
                count: (last - since) / FINE + 1,
            };
            self.fetch(
                markets,
                request,
                vec![(SOURCE, None, span), (FINE_SOURCE, None, span)],
            )
            .await?;
            return Ok(PACE);
        };
        if last > known.until {
            // Hours begin at a full one, or they would count what is known twice.
            let next_hour = (known.until + HOUR - 1).div_euclid(HOUR) * HOUR;
            let is_long = last - known.until > LONGEST_FINE_GAP;
            let (step, last) = match (is_long, next_hour == known.until) {
                (true, true) => (HOUR, last.div_euclid(HOUR) * HOUR),
                (true, false) => (FINE, next_hour),
                (false, _) => (FINE, last),
            };
            let until = (known.until + (SNAPSHOTS - 1) * step).min(last);
            let request = Request {
                until,
                step,
                count: (until - known.until) / step + 1,
            };
            let mut spans = vec![(SOURCE, None, Covered { until, ..known })];
            if step == FINE {
                // After hours without them, the fine ones begin anew.
                let since = match fine.until == known.until {
                    true => fine.since,
                    false => known.until,
                };
                spans.push((FINE_SOURCE, None, Covered { since, until }));
            }
            self.fetch(markets, request, spans).await?;
            return Ok(PACE);
        }
        if known.since > BEGINNING {
            let since = (known.since - (SNAPSHOTS - 1) * HOUR).max(BEGINNING);
            let request = Request {
                until: known.since,
                step: HOUR,
                count: (known.since - since) / HOUR + 1,
            };
            let moved = Covered { since, ..known };
            self.fetch(markets, request, vec![(SOURCE, Some(known.since), moved)])
                .await?;
            return Ok(PACE);
        }
        Ok(Duration::from_millis(
            (last + FINE + SETTLED_AFTER - now) as u64,
        ))
    }

    /// Stores the differences of one request and the stretches they belong to,
    /// each in place of the one that began at the time given with it.
    async fn fetch(
        &self,
        markets: &LiquidationMarkets,
        request: Request,
        spans: Vec<(&'static str, Option<i64>, Covered)>,
    ) -> Result<(), SourceError> {
        let body = json!({"market_snapshots": {"interval": {
            "count": request.count,
            "granularity": request.step / 1_000,
            "max_time": (request.until / 1_000 - 1).to_string(),
        }}});
        let answer: Answer = answer(self.client.post(&self.url).json(&body)).await?;
        let from = request.until - (request.count - 1) * request.step;
        let found = differences(&answer.snapshots, from, request.step, markets)
            .map_err(SourceError::Upstream)?;
        self.store
            .write(move |db| {
                save(db, &found)?;
                for (source, replaced, span) in spans {
                    if let Some(since) = replaced {
                        db.execute(
                            "DELETE FROM liquidation_span WHERE source = ?1 AND since = ?2",
                            (source, since),
                        )?;
                    }
                    cover(db, source, span)?;
                }
                Ok(())
            })
            .await?;
        Ok(())
    }
}

/// What each market lost from one snapshot to the next, from the last one
/// before `from` on.
pub(super) fn differences(
    snapshots: &[Snapshot],
    from: i64,
    step: i64,
    markets: &LiquidationMarkets,
) -> Result<Vec<Row>, String> {
    let mut sorted: Vec<_> = snapshots.iter().collect();
    sorted.sort_by_key(|snapshot| snapshot.timestamp);
    let earlier = sorted.partition_point(|snapshot| snapshot.timestamp * 1_000 < from);
    if earlier == 0 {
        return Err(format!("no snapshot from before {from}"));
    }
    sorted.drain(..earlier - 1);
    let mut found = Vec::new();
    for pair in sorted.windows(2) {
        let (before, after) = (pair[0], pair[1]);
        for (product, amount) in &after.cumulative_liquidation_amounts {
            let amount = dollars(amount)?;
            // A market that was not there yet began at zero.
            let earlier = before.cumulative_liquidation_amounts.get(product);
            let value = amount - earlier.map_or(Ok(0), |earlier| dollars(earlier))?;
            if value <= 0 {
                continue;
            }
            let names = markets.names(product);
            found.push(Row {
                market: Names {
                    exchange: SOURCE.into(),
                    native_id: product.clone(),
                    market_id: names.map(|(id, _)| id.to_string()),
                    symbol: names.map(|(_, symbol)| symbol.to_string()),
                    notional_currency: Some("USDT0".into()),
                    ..Names::default()
                },
                time: after.timestamp * 1_000,
                key: step,
                side: None,
                price: None,
                amount: None,
                notional: Some(value as f64 / 1e18),
            });
        }
    }
    Ok(found)
}

fn dollars(amount: &str) -> Result<i128, String> {
    amount
        .parse()
        .map_err(|_| format!("{amount} is no amount of liquidations"))
}
