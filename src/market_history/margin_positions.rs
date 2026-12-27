//! `marginPositions`: longs and shorts open on margin, in the base.

use std::collections::BTreeMap;

use futures_util::FutureExt;

use super::{
    join::{floor, Feed, Row, Rows, Window},
    offer::{about, Offer, Own, Since},
    upstream::{Upstream, Verdict},
    HistoryError, Market,
};
use crate::{
    models::UnifiedMarketType,
    recorder::{DAY, HOUR, MINUTE},
};

const ROWS: i64 = 10_000;

pub(super) fn offer(exchange: &str) -> Result<Offer, String> {
    if exchange != "bitfinex" {
        let name = about(exchange).0;
        return Err(format!("{name} publishes no margin positions"));
    }
    Ok(Offer {
        products: &[UnifiedMarketType::Spot],
        own: Some(Own {
            steps: &[5 * MINUTE, 15 * MINUTE, HOUR, 4 * HOUR, DAY],
            // 2016-11-06, 21:12
            since: Since::At(1_478_466_720_000),
            // 2021-02-22, 17:00
            coarse: Some((HOUR, Since::At(1_614_013_200_000))),
        }),
        recorded: false,
        method: None,
        note: None,
    })
}

/// Bitfinex has a series of every minute and one of every hour. Longer
/// intervals are made of hours, it has no rows of a day.
pub(super) fn feed(step: i64) -> Feed {
    let (step, page) = match step < HOUR {
        true => (5 * MINUTE, 5 * DAY),
        false => (HOUR, 400 * DAY),
    };
    Feed {
        name: "marginPositions",
        step,
        page,
        late: 0,
        // The newest minute stands for the running five.
        runs: step < HOUR,
        fetch,
        read: |values| *values,
    }
}

/// The value at each mark, or the last one before it, by the start of the
/// bucket it ends: an hour's row equals that of the minute it is named after.
fn ends(rows: Vec<(i64, f64)>, step: i64) -> BTreeMap<i64, f64> {
    let mut newest: BTreeMap<i64, (i64, f64)> = BTreeMap::new();
    for (time, amount) in rows {
        let kept = newest
            .entry(floor(time - 1, step))
            .or_insert((time, amount));
        if time > kept.0 {
            *kept = (time, amount);
        }
    }
    let amounts = newest.into_iter();
    amounts
        .map(|(bucket, (_, amount))| (bucket, amount))
        .collect()
}

fn fetch<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    let side = move |side: &'static str| async move {
        let series = if window.step < HOUR { "1m" } else { "1h" };
        let request = upstream
            .client
            .get(format!(
                "{}/v2/stats1/pos.size:{series}:{}:{side}/hist",
                upstream.bitfinex_url, market.native_id
            ))
            .query(&[
                ("limit", ROWS),
                ("sort", -1),
                ("start", window.from + 1),
                ("end", window.until.min(window.now)),
            ]);
        let rows: Vec<(i64, Option<f64>)> = upstream
            .ask(&upstream.bitfinex, request, |_| Verdict::Fine)
            .await?;
        let rows = rows
            .into_iter()
            .filter_map(|(time, amount)| Some((time, amount.filter(|amount| *amount >= 0.0)?)));
        Ok::<_, HistoryError>(ends(rows.collect(), window.step))
    };
    async move {
        if window.from >= window.now {
            return Ok(Vec::new());
        }
        let (longs, shorts) = tokio::try_join!(side("long"), side("short"))?;
        let mut rows: BTreeMap<i64, Row> = BTreeMap::new();
        for (column, amounts) in [longs, shorts].into_iter().enumerate() {
            for (time, amount) in amounts {
                let row = rows.entry(time).or_insert(Row {
                    time,
                    values: [None; 4],
                });
                row.values[column] = Some(amount);
            }
        }
        Ok(rows.into_values().collect())
    }
    .boxed()
}
