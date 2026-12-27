//! `premium`: how far a contract's price is over its index, in percent, at the
//! end of each bucket.
//!
//! Where the exchange has candles of the mark and of the index price, the two
//! closes are divided, matched by their open time. That is the mark over index
//! of the statistics.

use std::collections::HashMap;

use futures_util::{future::try_join, FutureExt};
use serde_json::Value;

use super::{
    bitfinex, hyperliquid,
    join::{Feed, Row, Rows, Window},
    offer::{about, Offer, Since, PERPS},
    phoenix, tidy,
    upstream::{Lane, Upstream, Verdict},
    HistoryError, Market, Values, INTERVALS,
};
use crate::{
    exchanges::open_interest::number,
    recorder::{
        read::{In, Span},
        six_digits, Field, Recorder, DAY, HOUR, MINUTE,
    },
};

const ALL: &[i64] = &[5 * MINUTE, 15 * MINUTE, HOUR, 4 * HOUR, DAY];
const CANDLES: i64 = 1_000;
/// Longest stretch in one answer of Binance COIN-M.
const LONGEST_INVERSE: i64 = 200 * DAY;

pub(super) fn offer(exchange: &str) -> Result<Offer, String> {
    let candles = |since| Offer {
        recorded: false,
        method: Some("mark"),
        ..Offer::own(ALL, Since::At(since))
    };
    let recorded = || Offer {
        method: Some("mark"),
        ..Offer::recorded()
    };
    Ok(match exchange {
        // 2019-12-23
        "binance" => candles(1_577_059_200_000),
        // 2018-11-14
        "bybit" => candles(1_542_153_600_000),
        // 2021-08-27
        "aster" => Offer {
            recorded: true,
            ..candles(1_630_022_400_000)
        },
        // 2024-07-26
        "extended" => candles(1_721_952_000_000),
        // 2023-05-12
        "hyperliquid" => Offer {
            products: PERPS,
            recorded: false,
            method: Some("impact"),
            ..Offer::own(&[HOUR, 4 * HOUR, DAY], Since::At(1_683_849_600_000))
        },
        // 2019-08-22
        "bitfinex" => Offer {
            recorded: false,
            method: Some("markOverSpot"),
            ..Offer::own(ALL, Since::At(1_566_432_000_000))
        },
        // 2025-11-18
        "phoenix" => Offer {
            method: Some("markOverSpot"),
            ..Offer::own(ALL, Since::At(1_763_424_000_000))
        },
        "lighterxyz" | "apex" | "kucoin" | "nado" | "txflow" => recorded(),
        _ => {
            let name = about(exchange).0;
            return Err(format!("{name} publishes no index price"));
        }
    })
}

pub(super) fn feed(market: &Market, step: i64) -> Option<Feed> {
    let candles = |fetch| Feed {
        name: "premium",
        step,
        page: CANDLES * step,
        late: 0,
        runs: true,
        fetch,
        read: |values| *values,
    };
    Some(match market.exchange.as_str() {
        "binance" if market.is_inverse => Feed {
            page: (CANDLES * step).min(LONGEST_INVERSE),
            ..candles(binance)
        },
        "binance" => candles(binance),
        "aster" => Feed {
            runs: false,
            ..candles(aster)
        },
        "bybit" => candles(bybit),
        "extended" => candles(extended),
        "hyperliquid" => hyperliquid::feed(|row| one(row[1].map(|premium| premium * 100.0))),
        "bitfinex" => bitfinex::feed(|row| one(over(row[2], row[3]))),
        "phoenix" => phoenix::feed(step, |row| one(over(row[1], row[2]))),
        _ => return None,
    })
}

fn one(percent: Option<f64>) -> Values {
    [percent.map(tidy), None, None, None]
}

/// Percent.
fn over(mark: Option<f64>, index: Option<f64>) -> Option<f64> {
    let index = index.filter(|index| *index > 0.0)?;
    Some((mark.filter(|mark| *mark > 0.0)? / index - 1.0) * 100.0)
}

/// Open times and closes.
type Closes = Vec<(i64, f64)>;

fn premiums(mark: Closes, index: Closes) -> Vec<Row> {
    let index: HashMap<i64, f64> = index.into_iter().collect();
    mark.into_iter()
        .filter_map(|(time, mark)| {
            let percent = over(Some(mark), index.get(&time).copied())?;
            Some(Row {
                time,
                values: one(Some(percent)),
            })
        })
        .collect()
}

/// Rows of cells: the first is the time, the fifth the close.
fn closes(rows: &[Vec<Value>]) -> Closes {
    rows.iter()
        .filter_map(|row| Some((number(row.first()?)? as i64, number(row.get(4)?)?)))
        .collect()
}

/// Binance's API, and Aster's, which is made after it.
async fn klines(
    upstream: &Upstream,
    lane: &Lane,
    base: &str,
    market: &Market,
    window: Window,
) -> Result<Vec<Row>, HistoryError> {
    let (first, last) = window.starts();
    let interval = INTERVALS.iter().find(|(_, step)| *step == window.step);
    let interval = interval.map_or("5m", |(name, _)| name);
    let pair = market.pair.as_deref().unwrap_or(&market.perp);
    let ask = |path: &str, key: &str, name: &str| {
        let request = upstream
            .client
            .get(format!("{base}/{path}"))
            .query(&[(key, name), ("interval", interval)])
            .query(&[("limit", CANDLES), ("startTime", first), ("endTime", last)]);
        async move {
            let rows: Vec<Vec<Value>> = upstream.ask(lane, request, |_| Verdict::Fine).await?;
            Ok::<_, HistoryError>(closes(&rows))
        }
    };
    let (mark, index) = try_join(
        ask("markPriceKlines", "symbol", &market.native_id),
        ask("indexPriceKlines", "pair", pair),
    )
    .await?;
    Ok(premiums(mark, index))
}

fn binance<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    async move {
        let base = match market.is_inverse {
            true => format!("{}/dapi/v1", upstream.binance_inverse_url),
            false => format!("{}/fapi/v1", upstream.binance_url),
        };
        klines(upstream, &upstream.binance_candles, &base, market, window).await
    }
    .boxed()
}

/// Without the running candle: Aster serves copies of its answers, and the
/// closes of the two were up to a minute apart (6 bp, 2026-12-27).
fn aster<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    async move {
        let base = format!("{}/fapi/v1", upstream.aster_url);
        let mut rows = klines(upstream, &upstream.aster_candles, &base, market, window).await?;
        rows.retain(|row| row.time + window.step <= window.now);
        Ok(rows)
    }
    .boxed()
}

/// A dated future has no index candles of its own (an empty list): its
/// perpetual's are of the same index.
fn bybit<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    #[derive(Default, serde::Deserialize)]
    struct List {
        #[serde(default)]
        list: Vec<Vec<Value>>,
    }
    async move {
        let (first, last) = window.starts();
        let interval = match window.step {
            DAY => "D".to_string(),
            step => (step / MINUTE).to_string(),
        };
        let ask = |path: &str, symbol: &str| {
            let request = upstream
                .client
                .get(format!("{}/v5/market/{path}", upstream.bybit_url))
                .query(&[
                    ("category", market.bybit_category()),
                    ("symbol", symbol),
                    ("interval", &interval),
                ])
                .query(&[("limit", CANDLES), ("start", first), ("end", last)]);
            async move {
                let list: List = upstream.ask_bybit(request).await?;
                Ok::<_, HistoryError>(closes(&list.list))
            }
        };
        let (mark, index) = try_join(
            ask("mark-price-kline", &market.native_id),
            ask("index-price-kline", &market.perp),
        )
        .await?;
        Ok(premiums(mark, index))
    }
    .boxed()
}

fn extended<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    #[derive(serde::Deserialize)]
    struct Candle {
        #[serde(rename = "T")]
        time: i64,
        c: Value,
    }
    async move {
        let (_, last) = window.starts();
        let interval = match window.step {
            HOUR => "PT1H",
            DAY => "P1D",
            step if step == 4 * HOUR => "PT4H",
            step if step == 15 * MINUTE => "PT15M",
            _ => "PT5M",
        };
        let ask = |kind: &str| {
            let request = upstream
                .client
                .get(format!(
                    "{}/info/candles/{}/{kind}",
                    upstream.extended_url, market.native_id
                ))
                .query(&[("interval", interval)])
                .query(&[("limit", CANDLES), ("endTime", last)]);
            async move {
                let candles: Vec<Candle> = upstream.ask_extended(request).await?;
                let closes = candles
                    .iter()
                    .filter_map(|candle| Some((candle.time, number(&candle.c)?)));
                Ok::<_, HistoryError>(closes.collect::<Closes>())
            }
        };
        let (mark, index) = try_join(ask("mark-prices"), ask("index-prices")).await?;
        Ok(premiums(mark, index))
    }
    .boxed()
}

/// Of the last mark and the last index price in each bucket; they come in the
/// same round.
pub(super) async fn recorded(
    recorder: &Recorder,
    market: &Market,
    span: Span,
) -> Result<Vec<Row>, HistoryError> {
    let closes = |field| async move {
        let history = recorder
            .history(&market.id, field, In::Stored, span)
            .await?;
        let points = history.map(|history| history.points).unwrap_or_default();
        let points = points
            .iter()
            .map(|point| (point.time, six_digits(point.value)));
        Ok::<_, HistoryError>(points.collect::<Closes>())
    };
    let (mark, index) = try_join(closes(Field::Mark), closes(Field::Index)).await?;
    Ok(premiums(mark, index))
}
