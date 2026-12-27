//! `longShortAccounts`, `longShortTopAccounts`, `longShortTopPositions`: the
//! share that is long, in percent.
//!
//! Both exchanges take snapshots on the mark: a row of 13:00 stands from the
//! first minute after 13:00, no longer changes, and is the same at every
//! interval (read four times within one bucket, 2026-12-27). So it says how
//! the bucket before it ended.

use futures_util::FutureExt;
use serde::Deserialize;
use serde_json::Value;

use super::{
    join::{Feed, Row, Rows, Window},
    offer::{about, Offer, Since},
    upstream::{Upstream, Verdict},
    HistoryError, Market, INTERVALS,
};
use crate::{
    exchanges::open_interest::number,
    models::HistoryMetric,
    recorder::{read::Span, Recorder, DAY, HOUR, MINUTE},
};

mod job;
mod kept;

pub use job::Ratios;
use kept::Kind;

const ALL: &[i64] = &[5 * MINUTE, 15 * MINUTE, HOUR, 4 * HOUR, DAY];
/// Binance refuses a start older than 30 days, also by the seconds that a
/// request waits for its turn.
const BINANCE_KEEPS: i64 = 30 * DAY - HOUR;

pub(super) fn offer(metric: HistoryMetric, exchange: &str) -> Result<Offer, String> {
    Ok(match (exchange, metric) {
        ("binance", _) => Offer::own(ALL, Since::Last(BINANCE_KEEPS)),
        // 2020-08-04, in the morning.
        ("bybit", HistoryMetric::LongShortAccounts) => Offer {
            recorded: false,
            ..Offer::own(ALL, Since::At(1_596_499_200_000))
        },
        ("bybit", _) => return Err("Bybit publishes the ratio of all accounts only".into()),
        _ => {
            let name = about(exchange).0;
            return Err(format!("{name} publishes no long/short ratio"));
        }
    })
}

pub(super) fn feed(metric: HistoryMetric, market: &Market, step: i64) -> Option<Feed> {
    let feed = |name, fetch| Feed {
        name,
        step,
        page: 480 * step,
        late: 0,
        runs: false,
        fetch,
        read: |values| *values,
    };
    match market.exchange.as_str() {
        "binance" => Some(match Kind::of(metric)? {
            Kind::Accounts => feed("longShortAccounts", |upstream, market, window| {
                binance(upstream, market, window, "globalLongShortAccountRatio")
            }),
            Kind::TopAccounts => feed("longShortTopAccounts", |upstream, market, window| {
                binance(upstream, market, window, "topLongShortAccountRatio")
            }),
            Kind::TopPositions => feed("longShortTopPositions", |upstream, market, window| {
                binance(upstream, market, window, "topLongShortPositionRatio")
            }),
        }),
        "bybit" => Some(feed("longShortAccounts", bybit)),
        _ => None,
    }
}

/// Percent, to the two digits the exchanges publish. On COIN-M their two
/// shares lack a little to 100, but their ratio is that of the two.
fn percent(long: &Value, short: &Value) -> Option<f64> {
    let (long, short) = (number(long)?, number(short)?);
    let all = long + short;
    (all > 0.0).then(|| (long / all * 10_000.0).round() / 100.0)
}

/// COIN-M counts all contracts of a pair together.
fn binance<'a>(
    upstream: &'a Upstream,
    market: &'a Market,
    window: Window,
    figure: &'static str,
) -> Rows<'a> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Item {
        #[serde(alias = "longPosition")]
        long_account: Value,
        #[serde(alias = "shortPosition")]
        short_account: Value,
        timestamp: i64,
    }
    async move {
        let Some((first, last)) = window.marks() else {
            return Ok(Vec::new());
        };
        let first = first.max(window.now - BINANCE_KEEPS);
        if first > last {
            return Ok(Vec::new());
        }
        let (url, name, id) = match market.is_inverse {
            true => {
                let pair = market.pair.as_ref().unwrap_or(&market.native_id);
                (&upstream.binance_inverse_url, "pair", pair)
            }
            false => (&upstream.binance_url, "symbol", &market.native_id),
        };
        let period = INTERVALS.iter().find(|(_, step)| *step == window.step);
        let request = upstream
            .client
            .get(format!("{url}/futures/data/{figure}"))
            .query(&[
                (name, id.as_str()),
                ("period", period.map_or("5m", |(name, _)| name)),
            ])
            .query(&[("limit", 500), ("startTime", first), ("endTime", last)]);
        let items: Vec<Item> = upstream
            .ask(&upstream.binance_data, request, |_| Verdict::Fine)
            .await?;
        Ok(items
            .iter()
            .map(|item| Row {
                time: item.timestamp - window.step,
                values: [
                    percent(&item.long_account, &item.short_account),
                    None,
                    None,
                    None,
                ],
            })
            .collect())
    }
    .boxed()
}

fn bybit<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Item {
        buy_ratio: Value,
        sell_ratio: Value,
        timestamp: Value,
    }
    #[derive(Default, Deserialize)]
    struct List {
        #[serde(default)]
        list: Vec<Item>,
    }
    async move {
        let Some((first, last)) = window.marks() else {
            return Ok(Vec::new());
        };
        let period = match window.step {
            HOUR => "1h",
            DAY => "1d",
            step if step == 4 * HOUR => "4h",
            step if step == 15 * MINUTE => "15min",
            _ => "5min",
        };
        let request = upstream
            .client
            .get(format!("{}/v5/market/account-ratio", upstream.bybit_url))
            .query(&[
                ("category", market.bybit_category()),
                ("symbol", &market.native_id),
                ("period", period),
            ])
            .query(&[("limit", 500), ("startTime", first), ("endTime", last)]);
        let list: List = upstream
            .ask_bybit(request)
            .await
            .map_err(|error| match error {
                // Its contracts in USDC have none.
                HistoryError::UpstreamRequest(message)
                    if message.contains("symbol not support") =>
                {
                    HistoryError::Unsupported(
                        "Bybit publishes no long/short ratio of this market".into(),
                    )
                }
                error => error,
            })?;
        Ok(list
            .list
            .iter()
            .filter_map(|item| {
                Some(Row {
                    time: number(&item.timestamp)? as i64 - window.step,
                    values: [percent(&item.buy_ratio, &item.sell_ratio), None, None, None],
                })
            })
            .collect())
    }
    .boxed()
}

/// What [`Ratios`] kept, the last value of each bucket.
pub(super) async fn recorded(
    metric: HistoryMetric,
    recorder: &Recorder,
    market: &Market,
    span: Span,
) -> Result<Vec<Row>, HistoryError> {
    let Some(kind) = Kind::of(metric) else {
        return Ok(Vec::new());
    };
    let shares = kept::read(recorder, &market.id, kind, span).await?;
    Ok(shares
        .into_iter()
        .map(|(time, share)| Row {
            time,
            values: [Some(share), None, None, None],
        })
        .collect())
}

/// The first time there is anything kept of, ms.
pub(super) async fn recorded_since(
    metric: HistoryMetric,
    recorder: &Recorder,
    market: &Market,
) -> Result<Option<i64>, HistoryError> {
    match Kind::of(metric) {
        Some(kind) => Ok(kept::oldest(recorder, &market.id, kind).await?),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests;
