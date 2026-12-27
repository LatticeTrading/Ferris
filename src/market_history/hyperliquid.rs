//! Hyperliquid's `fundingHistory`: the rate settled each hour, and the premium
//! of the impact price over the oracle's, averaged over that hour. Funding and
//! premium read the same pages.

use futures_util::FutureExt;
use serde::Deserialize;
use serde_json::{json, Value};

use super::{
    join::{Feed, Row, Rows, Window},
    upstream::Upstream,
    Market, Values,
};
use crate::{exchanges::open_interest::signed, hyperliquid::budget::weight, recorder::HOUR};

/// Whole days, and no more than the 500 rows of an answer.
const ROWS: i64 = 480;

/// Rows hold the rate and the premium, both as fractions, at the settlement.
pub(super) fn feed(read: fn(&Values) -> Values) -> Feed {
    Feed {
        name: "fundingHistory",
        step: HOUR,
        page: ROWS * HOUR,
        late: HOUR,
        runs: false,
        fetch,
        read,
    }
}

fn fetch<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Item {
        funding_rate: Value,
        premium: Value,
        time: i64,
    }
    async move {
        let (first, last) = window.starts();
        let rows = ((last - first) / HOUR + 1).clamp(1, 500);
        let body = json!({
            "type": "fundingHistory",
            "coin": market.native_id,
            "startTime": first,
            "endTime": last,
        });
        let items: Vec<Item> = upstream
            .ask_hyperliquid(&body, weight("fundingHistory", rows as usize))
            .await?;
        Ok(items
            .iter()
            .map(|item| Row {
                time: item.time,
                values: [
                    signed(&item.funding_rate),
                    signed(&item.premium),
                    None,
                    None,
                ],
            })
            .collect())
    }
    .boxed()
}
