//! Phoenix's `stats`: open interest in coins, mark and oracle price. Open
//! interest and premium read the same pages.

use chrono::{DateTime, SecondsFormat};
use futures_util::FutureExt;
use serde::Deserialize;
use serde_json::Value;

use super::{
    join::{Feed, Row, Rows, Window},
    upstream::{Upstream, Verdict},
    Market, Values,
};
use crate::{
    exchanges::open_interest::number,
    recorder::{DAY, HOUR, MINUTE},
};

/// Rows hold the open interest, the mark price and the oracle's.
pub(super) fn feed(step: i64, read: fn(&Values) -> Values) -> Feed {
    Feed {
        name: "stats",
        step,
        page: 1_000 * step,
        late: 0,
        runs: false,
        fetch,
        read,
    }
}

/// A row is the first snapshot from its time on, so it ends the bucket before.
/// A start within a bucket would give the first one after that start.
fn fetch<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    #[derive(Deserialize)]
    struct Item {
        open_interest: Value,
        #[serde(default)]
        mark_price: Value,
        #[serde(default)]
        spot_price: Value,
        timestamp: String,
    }
    #[derive(Deserialize)]
    struct Body {
        stats: Vec<Item>,
    }
    let text = |time| {
        DateTime::from_timestamp_millis(time)
            .map(|time| time.to_rfc3339_opts(SecondsFormat::Secs, true))
            .unwrap_or_default()
    };
    async move {
        let Some((first, last)) = window.marks() else {
            return Ok(Vec::new());
        };
        let timeframe = match window.step {
            HOUR => "1h",
            DAY => "1d",
            step if step == 4 * HOUR => "4h",
            step if step == 15 * MINUTE => "15m",
            _ => "5m",
        };
        let request = upstream
            .client
            .get(format!(
                "{}/v1/market/{}/stats",
                upstream.phoenix_url, market.native_id
            ))
            .query(&[
                ("timeframe", timeframe),
                ("limit", "10000"),
                ("start_time", &text(first)),
                ("end_time", &text(last)),
            ]);
        let body: Body = upstream
            .ask(&upstream.phoenix, request, |_| Verdict::Fine)
            .await?;
        let price = |value: &Value| number(value).filter(|price| *price > 0.0);
        Ok(body
            .stats
            .iter()
            .filter_map(|item| {
                let time = DateTime::parse_from_rfc3339(&item.timestamp).ok()?;
                Some(Row {
                    time: time.timestamp_millis() - window.step,
                    values: [
                        number(&item.open_interest),
                        price(&item.mark_price),
                        price(&item.spot_price),
                        None,
                    ],
                })
            })
            .collect())
    }
    .boxed()
}
