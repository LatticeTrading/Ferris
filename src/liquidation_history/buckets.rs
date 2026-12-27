//! Liquidations added up, for `GET /v1/market-history`.

use std::collections::BTreeMap;

use super::{
    nado,
    routes::source,
    store::{covered, Covered},
};
use crate::{
    proxy_cache::now_ms,
    recorder::{read::Span, Job, Recorder, StoreError, HOUR},
};

/// What was closed in one stretch of time, in the quote.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Bucket {
    pub time: i64,
    /// `None` where the exchange does not tell the sides apart.
    pub long: Option<f64>,
    pub short: Option<f64>,
    /// `None` where nobody was reading, or where a price is missing.
    pub total: Option<f64>,
    pub count: Option<i64>,
}

pub(crate) struct Buckets {
    /// One for each step since the record begins, oldest first.
    pub buckets: Vec<Bucket>,
    /// Where the market's record begins.
    pub since: Option<i64>,
    pub read_until: Option<i64>,
    pub stale: bool,
    /// Whether some of the values may be too small.
    pub partial: bool,
}

#[derive(Default)]
struct Sum {
    long: f64,
    short: f64,
    total: f64,
    count: i64,
    /// Rows without a value.
    unknown: i64,
}

/// `listed_at` is when the market began to trade, where that is known.
pub(crate) async fn buckets(
    recorder: &Recorder,
    exchange: &str,
    market_id: &str,
    listed_at: Option<i64>,
    span: Span,
) -> Result<Buckets, StoreError> {
    let source = source(exchange).ok_or(StoreError::Off)?;
    let is_nado = source.id == nado::SOURCE;
    let is_fine = is_nado && span.step < HOUR;
    let sources = match is_fine {
        true => vec![nado::FINE_SOURCE],
        false => source.sources_of(Some(market_id)),
    };
    let (exchange, id) = (exchange.to_string(), market_id.to_string());
    let store = recorder.store(recorder.runs(Job::Liquidations))?;
    let (covered, asked_since, mut sums) = store
        .read(move |db| {
            let db = db.unchecked_transaction()?;
            let covered = covered(&db, &sources)?;
            let mut asked_since: Option<i64> = None;
            let mut sums: BTreeMap<i64, Sum> = BTreeMap::new();
            // Usually one: an exchange may have used two ids for a market.
            let markets: Vec<(i64, Option<i64>)> = db
                .prepare_cached(
                    "SELECT id, since FROM liquidation_market
                     WHERE exchange = ?1 AND market_id = ?2",
                )?
                .query_map((&exchange, &id), |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<_>>()?;
            let mut read = db.prepare_cached(
                "SELECT time / ?4 * ?4, SUM(IIF(side < 0, notional, 0)),
                     SUM(IIF(side > 0, notional, 0)), SUM(notional), COUNT(*),
                     COUNT(*) - COUNT(notional)
                 FROM liquidation
                 WHERE market = ?1 AND time >= ?2 AND time < ?3 AND (?5 IS NULL OR key = ?5)
                 GROUP BY 1",
            )?;
            for (market, since) in markets {
                asked_since = asked_since.or(since);
                // An hour's difference does not belong to its last minutes.
                let key = is_fine.then_some(nado::FINE);
                let rows =
                    read.query_map((market, span.from, span.until, span.step, key), |row| {
                        let sum = Sum {
                            long: row.get::<_, Option<f64>>(1)?.unwrap_or(0.0),
                            short: row.get::<_, Option<f64>>(2)?.unwrap_or(0.0),
                            total: row.get::<_, Option<f64>>(3)?.unwrap_or(0.0),
                            count: row.get(4)?,
                            unknown: row.get(5)?,
                        };
                        Ok((row.get::<_, i64>(0)?, sum))
                    })?;
                for row in rows {
                    let (time, sum) = row?;
                    let all = sums.entry(time).or_default();
                    all.long += sum.long;
                    all.short += sum.short;
                    all.total += sum.total;
                    all.count += sum.count;
                    all.unknown += sum.unknown;
                }
            }
            Ok((covered, asked_since, sums))
        })
        .await?;
    let now = now_ms() as i64;
    let read_until = covered.last().map(|span| span.until);
    let stale = read_until.is_none_or(|at| now - at >= source.stale_after);
    // Bybit's markets are asked for one by one: one that was not has no record.
    let begins = match source.id {
        "bybit" => asked_since,
        _ => listed_at.or(Some(0)),
    };
    let since = covered.first().zip(begins);
    let since = since.map(|(span, begins)| begins.max(span.since));
    let mut answer = Buckets {
        buckets: Vec::new(),
        since,
        read_until,
        stale,
        partial: source.undercounts,
    };
    let Some((since, read_until)) = since.zip(read_until) else {
        return Ok(answer);
    };
    let first = span.from.max(since.div_euclid(span.step) * span.step);
    for time in (first..span.until.min(now + 1)).step_by(span.step as usize) {
        let mut until = time + span.step;
        if !stale && until > read_until {
            // The running one, as far as it has been read.
            until = read_until;
        }
        let is_whole = until <= time || is_covered(&covered, time, until);
        let sum = sums.remove(&time);
        if !is_whole {
            answer.partial |= sum.is_some();
        }
        let sum = match (sum, is_whole) {
            (Some(sum), _) => Some(sum),
            // Not read yet, though nothing is wrong.
            (None, true) if until <= time => continue,
            (None, true) => Some(Sum::default()),
            (None, false) => None,
        };
        let known = sum.as_ref().filter(|sum| sum.unknown == 0);
        answer.buckets.push(Bucket {
            time,
            long: known.filter(|_| !is_nado).map(|sum| sum.long),
            short: known.filter(|_| !is_nado).map(|sum| sum.short),
            total: known.map(|sum| sum.total),
            count: sum.filter(|_| !is_nado).map(|sum| sum.count),
        });
    }
    Ok(answer)
}

fn is_covered(covered: &[Covered], from: i64, until: i64) -> bool {
    covered
        .iter()
        .any(|span| span.since <= from && span.until >= until)
}
