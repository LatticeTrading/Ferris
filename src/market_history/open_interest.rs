//! `openInterest`: one side of it, in the base, and its value in the quote
//! where the exchange gives one.

use std::collections::HashMap;

use futures_util::FutureExt;
use serde::Deserialize;
use serde_json::{json, Value};

use super::{
    bitfinex,
    join::{floor, Feed, Row, Rows, Window},
    offer::{about, Offer, Own, Since},
    phoenix, tidy,
    upstream::{Upstream, Verdict},
    HistoryError, Market, Values, INTERVALS,
};
use crate::{
    exchanges::open_interest::number,
    recorder::{
        read::{In, Span},
        six_digits, Field, Recorder, Unit, DAY, HOUR, MINUTE,
    },
};

const ALL: &[i64] = &[5 * MINUTE, 15 * MINUTE, HOUR, 4 * HOUR, DAY];

pub(super) fn offer(exchange: &str) -> Result<Offer, String> {
    Ok(match exchange {
        // It refuses a start older than 30 days.
        "binance" => Offer::own(ALL, Since::Last(30 * DAY - HOUR)),
        // 2020-08-03: its first snapshot ends that day.
        "bybit" => Offer::own(ALL, Since::At(1_596_412_800_000)),
        "kucoin" => {
            let mut offer = Offer::own(ALL, Since::Last(7 * DAY));
            offer.own = offer.own.map(|own| Own {
                coarse: Some((DAY, Since::Last(88 * DAY))),
                ..own
            });
            offer.note = Some("{exchange} does not say whether it counts one side or both");
            offer
        }
        // 2025-07-30
        "extended" => Offer::own(&[HOUR, 4 * HOUR, DAY], Since::At(1_753_833_600_000)),
        // 2019-08-22
        "bitfinex" => Offer::own(ALL, Since::At(1_566_432_000_000)),
        // Its first snapshot is of 2025-11-17, 15:29.
        "nado" => Offer::own(ALL, Since::At(NADO_BEGINS)),
        // 2025-11-18
        "phoenix" => Offer::own(ALL, Since::At(1_763_424_000_000)),
        "hyperliquid" | "lighterxyz" | "aster" | "apex" | "variational" | "txflow" => {
            Offer::recorded()
        }
        _ => {
            let name = about(exchange).0;
            return Err(format!("{name} publishes no open interest"));
        }
    })
}

/// `None` where only the recorder has the market.
pub(super) fn feed(market: &Market, step: i64) -> Option<Feed> {
    let feed = |rows, fetch| Feed {
        name: "openInterest",
        step,
        page: rows * step,
        late: 0,
        runs: false,
        fetch,
        read: |values| *values,
    };
    Some(match market.exchange.as_str() {
        // The history of COIN-M counts 4 to 13% more contracts than the live
        // figure of the same market (PERPETUAL of BTCUSD, ETHUSD, SOLUSD and
        // XRPUSD, 2026-12-27), and names dated contracts by their place in
        // line. The recorder has the live figure.
        "binance" if market.is_inverse => return None,
        "binance" => feed(480, binance),
        "bybit" => feed(200, bybit),
        "kucoin" => feed(200, kucoin),
        "extended" => Feed {
            step: if step == DAY { DAY } else { HOUR },
            page: 960 * if step == DAY { DAY } else { HOUR },
            runs: true,
            ..feed(0, extended)
        },
        "bitfinex" => bitfinex::feed(|row| values(row[1], None)),
        "nado" => feed(480, nado),
        "phoenix" => phoenix::feed(step, |row| values(row[0], None)),
        _ => return None,
    })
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

fn binance<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Item {
        sum_open_interest: Value,
        sum_open_interest_value: Value,
        timestamp: i64,
    }
    async move {
        let Some((first, last)) = window.marks() else {
            return Ok(Vec::new());
        };
        let first = first.max(window.now - 30 * DAY + HOUR);
        if first > last {
            return Ok(Vec::new());
        }
        let period = INTERVALS.iter().find(|(_, step)| *step == window.step);
        let request = upstream
            .client
            .get(format!(
                "{}/futures/data/openInterestHist",
                upstream.binance_url
            ))
            .query(&[
                ("symbol", market.native_id.as_str()),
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
                values: values(
                    number(&item.sum_open_interest),
                    number(&item.sum_open_interest_value),
                ),
            })
            .collect())
    }
    .boxed()
}

/// Lots, on the mark.
fn kucoin<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Item {
        open_interest: Value,
        ts: i64,
    }
    async move {
        let Some((first, last)) = window.marks() else {
            return Ok(Vec::new());
        };
        let interval = match window.step {
            HOUR => "1hour",
            DAY => "1day",
            step if step == 4 * HOUR => "4hour",
            step if step == 15 * MINUTE => "15min",
            _ => "5min",
        };
        let request = upstream
            .client
            .get(format!(
                "{}/api/ua/v1/market/open-interest",
                upstream.kucoin_url
            ))
            .query(&[
                ("symbol", market.native_id.as_str()),
                ("interval", interval),
            ])
            .query(&[("pageSize", 200), ("startAt", first), ("endAt", last)]);
        let items: Vec<Item> = upstream.ask_kucoin(request).await?;
        Ok(items
            .iter()
            .filter_map(|item| {
                let (amount, value) = market.amounts.base_and_quote(number(&item.open_interest)?);
                Some(Row {
                    time: item.ts - window.step,
                    values: values(amount, value),
                })
            })
            .collect())
    }
    .boxed()
}

/// Longs and shorts together. A row carries the start of its hour or day and
/// the last value in it; that of the running one still moves. Its value
/// divided by its amount is no price: it repeats for hours while the mark
/// price moves.
fn extended<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    #[derive(Deserialize)]
    struct Item {
        #[serde(rename = "I")]
        both_sides: Value,
        t: i64,
    }
    async move {
        let (first, last) = window.starts();
        let interval = if window.step == DAY { "P1D" } else { "PT1H" };
        let request = upstream
            .client
            .get(format!(
                "{}/info/{}/open-interests",
                upstream.extended_url, market.native_id
            ))
            .query(&[("interval", interval)])
            .query(&[("limit", 1_000), ("startTime", first), ("endTime", last)]);
        let items: Vec<Item> = upstream.ask_extended(request).await?;
        Ok(items
            .iter()
            .map(|item| Row {
                time: item.t,
                values: values(number(&item.both_sides).map(|both| both / 2.0), None),
            })
            .collect())
    }
    .boxed()
}

const NADO_BEGINS: i64 = 1_763_393_400_000;

/// The archive's last snapshot before each mark: longs and shorts together, in
/// dollars at the oracle price beside it.
fn nado<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    #[derive(Deserialize)]
    struct Snapshot {
        /// Seconds.
        timestamp: Value,
        #[serde(default)]
        open_interests: HashMap<String, String>,
        #[serde(default)]
        oracle_prices: HashMap<String, String>,
    }
    #[derive(Deserialize)]
    struct Body {
        snapshots: Vec<Snapshot>,
    }
    async move {
        let Some((first, last)) = window.marks() else {
            return Ok(Vec::new());
        };
        let first = first.max(NADO_BEGINS + window.step);
        let last = floor(last, window.step);
        let product: u32 = market.native_id.parse().map_err(|_| {
            HistoryError::Internal(format!("Nado: `{}` is no product", market.native_id))
        })?;
        if first > last {
            return Ok(Vec::new());
        }
        let body = json!({"market_snapshots": {
            "interval": {
                "count": (last - first) / window.step + 1,
                "granularity": window.step / 1_000,
                "max_time": last / 1_000,
            },
            "product_ids": [product],
        }});
        let request = upstream
            .client
            .post(format!("{}/v1", upstream.nado_url))
            .json(&body);
        let body: Body = upstream
            .ask(&upstream.nado, request, |_| Verdict::Fine)
            .await?;
        // Decimals are written as whole numbers of 10^-18.
        let decimal = |text: Option<&String>| -> Option<f64> {
            Some(text?.parse::<f64>().ok()? / 1e18).filter(|number| *number >= 0.0)
        };
        Ok(body
            .snapshots
            .iter()
            .filter_map(|snapshot| {
                let time = (number(&snapshot.timestamp)? * 1_000.0) as i64;
                let value = decimal(snapshot.open_interests.get(&market.native_id))? / 2.0;
                let price = decimal(snapshot.oracle_prices.get(&market.native_id));
                let price = price.filter(|price| *price > 0.0);
                Some(Row {
                    // One taken on the mark itself ends the bucket before too.
                    time: floor(time - 1, window.step),
                    values: values(price.map(|price| tidy(value / price)), Some(value)),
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
                true => values(None, Some(six_digits(point.value))),
                false => values(Some(six_digits(point.value)), None),
            },
        })
        .collect())
}
