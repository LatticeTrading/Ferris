//! Bitfinex's `status/deriv` history: a snapshot of a contract about once a
//! minute since August 2019, 83 hours in an answer. Open interest, premium and
//! funding read the same pages, thinned to 5 minutes.

use std::collections::BTreeMap;

use futures_util::FutureExt;
use serde_json::Value;

use super::{
    join::{floor, Feed, Row, Rows, Window},
    upstream::{all, Order, Upstream, Verdict},
    Market, Values,
};
use crate::{
    exchanges::open_interest::{number, signed},
    recorder::{DAY, MINUTE},
};

const STEP: i64 = 5 * MINUTE;
const ROWS: usize = 5_000;

/// Rows hold the funding rate of the running 8 hours as a fraction, the open
/// interest, the mark price and the spot price.
pub(super) fn feed(read: fn(&Values) -> Values) -> Feed {
    Feed {
        name: "status",
        step: STEP,
        // Whole periods of funding.
        page: 3 * DAY,
        late: 0,
        runs: true,
        fetch,
        read,
    }
}

/// The columns are those of the live answer without the key before them.
fn snapshot(row: &[Value]) -> Option<Row> {
    let price = |cell: Option<&Value>| cell.and_then(number).filter(|price| *price > 0.0);
    Some(Row {
        time: row.first()?.as_i64()?,
        values: [
            row.get(11).and_then(signed),
            row.get(17).and_then(number),
            price(row.get(14)),
            price(row.get(3)),
        ],
    })
}

fn fetch<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    async move {
        let url = format!(
            "{}/v2/status/deriv/{}/hist",
            upstream.bitfinex_url, market.native_id
        );
        let snapshots = all(window.starts(), ROWS, Order::NewestFirst, |first, last| {
            let request = upstream
                .client
                .get(&url)
                .query(&[("limit", ROWS as i64), ("sort", -1)])
                .query(&[("start", first), ("end", last)]);
            async move {
                let rows: Vec<Vec<Value>> = upstream
                    .ask(&upstream.bitfinex, request, |_| Verdict::Fine)
                    .await?;
                Ok(rows.iter().filter_map(|row| snapshot(row)).collect())
            }
        })
        .await?;
        let mut newest: BTreeMap<i64, Row> = BTreeMap::new();
        for snapshot in snapshots {
            let kept = newest
                .entry(floor(snapshot.time, window.step))
                .or_insert(snapshot);
            if snapshot.time > kept.time {
                *kept = snapshot;
            }
        }
        Ok(newest
            .into_iter()
            .map(|(time, row)| Row { time, ..row })
            .collect())
    }
    .boxed()
}
