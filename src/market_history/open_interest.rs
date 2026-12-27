//! `openInterest`: one side of it, in the base, and its value in the quote
//! where the exchange gives one.

use futures_util::FutureExt;
use serde::Deserialize;
use serde_json::Value;

use super::{
    join::{Feed, Row, Rows, Window},
    offer::{about, Offer, Since},
    upstream::{Upstream, Verdict},
    HistoryError, Market, Values,
};
use crate::{
    exchanges::open_interest::number,
    recorder::{
        read::{In, Span},
        Field, Recorder, Unit, DAY, HOUR, MINUTE,
    },
};

const ALL: &[i64] = &[5 * MINUTE, 15 * MINUTE, HOUR, 4 * HOUR, DAY];

pub(super) fn offer(exchange: &str) -> Result<Offer, String> {
    Ok(match exchange {
        // 2020-08-03: its first snapshot ends that day.
        "bybit" => Offer::own(ALL, Since::At(1_596_412_800_000)),
        _ => {
            let name = about(exchange).0;
            return Err(format!("Ferris has no open interest history of {name} yet"));
        }
    })
}

pub(super) fn feed(market: &Market, step: i64) -> Option<Feed> {
    let feed = |rows, fetch| Feed {
        name: "openInterest",
        step,
        page: rows * step,
        fetch,
        read: |values| *values,
    };
    match market.exchange.as_str() {
        "bybit" => Some(feed(200, bybit)),
        _ => None,
    }
}

/// Amount and value.
fn values(amount: Option<f64>, value: Option<f64>) -> Values {
    [amount, value, None, None]
}

/// Snapshots on the mark. `singleOpenInterest` counts one side and stands
/// beside `openInterest`, exactly twice as much, in the whole past since
/// August 2020 (BTCUSDT, ETHUSDT, SOLUSDT and BTCUSD day by day, 2026-12-27).
fn bybit<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Item {
        open_interest: Value,
        #[serde(default)]
        single_open_interest: Value,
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
        let interval = match window.step {
            HOUR => "1h",
            DAY => "1d",
            step if step == 4 * HOUR => "4h",
            step if step == 15 * MINUTE => "15min",
            _ => "5min",
        };
        let request = upstream
            .client
            .get(format!("{}/v5/market/open-interest", upstream.bybit_url))
            .query(&[
                ("category", market.bybit_category()),
                ("symbol", &market.native_id),
                ("intervalTime", interval),
            ])
            .query(&[("limit", 200), ("startTime", first), ("endTime", last)]);
        let list: List = upstream.ask_bybit(request).await?;
        Ok(list
            .list
            .iter()
            .filter_map(|item| {
                let contracts = number(&item.single_open_interest)
                    .or_else(|| Some(number(&item.open_interest)? / 2.0))?;
                let (amount, value) = market.amounts.base_and_quote(contracts);
                Some(Row {
                    time: number(&item.timestamp)? as i64 - window.step,
                    values: values(amount, value),
                })
            })
            .collect())
    }
    .boxed()
}

/// The recorder's, in the one unit it is stored in.
pub(super) async fn recorded(
    recorder: &Recorder,
    market: &Market,
    span: Span,
) -> Result<Vec<Row>, HistoryError> {
    let history = recorder
        .history(&market.id, Field::OpenInterest, In::Stored, span)
        .await?;
    let Some(history) = history else {
        return Ok(Vec::new());
    };
    let is_dollars = history.market.oi_unit == Some(Unit::Dollars);
    Ok(history
        .points
        .iter()
        .map(|point| Row {
            time: point.time,
            values: match is_dollars {
                true => values(None, Some(point.value)),
                false => values(Some(point.value), None),
            },
        })
        .collect())
}
