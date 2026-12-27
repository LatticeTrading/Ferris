//! `funding`: every settlement, with the rate in percent of the position, the
//! time since the settlement before and the simple rate a year.

use std::{collections::BTreeMap, sync::Arc};

use futures_util::FutureExt;
use serde::Deserialize;
use serde_json::Value;

use super::{
    bitfinex, hyperliquid,
    join::{floor, By, Feed, Point, Row, Rows, Series, Wanted, Window, MAX_PAGES, NOTHING_OLDER},
    offer::{about, Offer, Since, PERPS},
    tidy,
    upstream::{all, Lane, Order, Upstream, Verdict},
    HistoryError, Market, MarketHistory, Values,
};
use crate::{
    exchanges::open_interest::signed,
    models::{FetchMarketStatsRequest, MarketStatsFieldName, MarketStatsValue},
    recorder::{
        read::{In, Span},
        six_digits, Field, DAY, HOUR, MINUTE,
    },
};

pub(super) const YEAR: i64 = 365 * DAY;
/// Bitfinex settles at 00:00, 08:00 and 16:00.
pub(super) const BITFINEX_EVERY: i64 = 8 * HOUR;
/// A recorded rate this long before a settlement still counts as the one at it.
pub(super) const NEAR: i64 = 10 * MINUTE;

pub(super) fn offer(exchange: &str) -> Result<Offer, String> {
    let own = |since| Offer {
        products: PERPS,
        recorded: false,
        ..Offer::own(&[], Since::At(since))
    };
    Ok(match exchange {
        // 2019-09-10
        "binance" => own(1_568_073_600_000),
        // 2018-11-14
        "bybit" => own(1_542_153_600_000),
        // 2023-05-12
        "hyperliquid" => own(1_683_849_600_000),
        // 2025-01-17
        "lighterxyz" => own(1_737_072_000_000),
        // 2021-08-27
        "aster" => own(1_630_022_400_000),
        // 2025-07-18
        "extended" => own(1_752_796_800_000),
        // 2024-07-22
        "apex" => own(1_721_606_400_000),
        // 2019-08-22
        "bitfinex" => own(1_566_432_000_000),
        // 2020-03-30
        "kucoin" => own(1_585_526_400_000),
        // 2025-11-18
        "phoenix" => own(1_763_424_000_000),
        "nado" | "variational" | "txflow" => Offer {
            products: PERPS,
            note: Some(
                "{exchange} publishes no settled rates; these are the rates Ferris recorded just before each settlement",
            ),
            ..Offer::recorded()
        },
        _ => return Err(format!("{} pays no funding", about(exchange).0)),
    })
}

/// Rows of the exchange's own hold the rate in percent at its settlement.
pub(super) fn feed(market: &Market) -> Option<Feed> {
    let feed = |page, fetch| Feed {
        name: "funding",
        // The shortest time between two settlements anywhere.
        step: HOUR,
        page,
        late: 0,
        fetch,
        read: |values| *values,
    };
    // As long as one answer lasts, at the pace the market settles now.
    let rows = |rows: i64| rows * market.settles_every.unwrap_or(HOUR);
    Some(match market.exchange.as_str() {
        "binance" => feed(4_000 * HOUR, binance),
        "aster" => feed(4_000 * HOUR, aster),
        "bybit" => feed(rows(200), bybit),
        "kucoin" => feed(rows(100), kucoin),
        "hyperliquid" => hyperliquid::feed(|row| percent(row[0])),
        "lighterxyz" => feed(720 * HOUR, lighter),
        "extended" => feed(1_000 * HOUR, extended),
        "apex" => feed(100 * HOUR, apex),
        "bitfinex" => bitfinex::feed(|row| percent(row[0])),
        "phoenix" => feed(2_000 * HOUR, phoenix),
        _ => return None,
    })
}

fn percent(fraction: Option<f64>) -> Values {
    [fraction.map(|rate| tidy(rate * 100.0)), None, None, None]
}

fn row(time: Option<i64>, fraction: &Value) -> Option<Row> {
    Some(Row {
        time: time?,
        values: percent(Some(signed(fraction)?)),
    })
}

fn integer(value: &Value) -> Option<i64> {
    signed(value).map(|number| number as i64)
}

/// Binance's API, and Aster's, which is made after it.
fn rates<'a>(
    upstream: &'a Upstream,
    lane: &'a Lane,
    url: String,
    market: &'a Market,
    window: Window,
) -> Rows<'a> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Item {
        funding_time: i64,
        funding_rate: Value,
    }
    async move {
        all(window.starts(), 1_000, Order::OldestFirst, |first, last| {
            let request = upstream
                .client
                .get(format!("{url}/fundingRate"))
                .query(&[("symbol", market.native_id.as_str())])
                .query(&[("limit", 1_000), ("startTime", first), ("endTime", last)]);
            async move {
                let items: Vec<Item> = upstream.ask(lane, request, |_| Verdict::Fine).await?;
                Ok(items
                    .iter()
                    .filter_map(|item| row(Some(item.funding_time), &item.funding_rate))
                    .collect())
            }
        })
        .await
    }
    .boxed()
}

/// Settlements in an answer for all markets.
pub(super) const OF_ALL: usize = 1_000;

/// Every market's settlements in a span, oldest first, on Binance USD-M and
/// Aster: the first [`OF_ALL`] of them.
pub(super) async fn of_all(
    upstream: &Upstream,
    exchange: &str,
    first: i64,
    last: i64,
) -> Result<Vec<(String, (i64, f64))>, HistoryError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Item {
        symbol: String,
        funding_time: i64,
        funding_rate: Value,
    }
    let (lane, url) = match exchange {
        "aster" => (&upstream.aster_funding, &upstream.aster_url),
        _ => (&upstream.binance_funding, &upstream.binance_url),
    };
    let request = upstream
        .client
        .get(format!("{url}/fapi/v1/fundingRate"))
        .query(&[
            ("limit", OF_ALL as i64),
            ("startTime", first),
            ("endTime", last),
        ]);
    let items: Vec<Item> = upstream.ask(lane, request, |_| Verdict::Fine).await?;
    Ok(items
        .into_iter()
        .filter_map(|item| {
            let rate = percent(signed(&item.funding_rate))[0]?;
            Some((item.symbol, (item.funding_time, rate)))
        })
        .collect())
}

fn binance<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    let url = match market.is_inverse {
        true => format!("{}/dapi/v1", upstream.binance_inverse_url),
        false => format!("{}/fapi/v1", upstream.binance_url),
    };
    rates(upstream, &upstream.binance_funding, url, market, window)
}

fn aster<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    let url = format!("{}/fapi/v1", upstream.aster_url);
    rates(upstream, &upstream.aster_funding, url, market, window)
}

fn bybit<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Item {
        funding_rate: Value,
        funding_rate_timestamp: Value,
    }
    #[derive(Default, Deserialize)]
    struct List {
        #[serde(default)]
        list: Vec<Item>,
    }
    async move {
        all(window.starts(), 200, Order::NewestFirst, |first, last| {
            let request = upstream
                .client
                .get(format!("{}/v5/market/funding/history", upstream.bybit_url))
                .query(&[
                    ("category", market.bybit_category()),
                    ("symbol", &market.native_id),
                ])
                .query(&[("limit", 200), ("startTime", first), ("endTime", last)]);
            async move {
                let list: List = upstream.ask_bybit(request).await?;
                Ok(list
                    .list
                    .iter()
                    .filter_map(|item| {
                        row(integer(&item.funding_rate_timestamp), &item.funding_rate)
                    })
                    .collect())
            }
        })
        .await
    }
    .boxed()
}

fn kucoin<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Item {
        funding_rate: Value,
        timepoint: i64,
    }
    async move {
        all(window.starts(), 100, Order::NewestFirst, |first, last| {
            let request = upstream
                .client
                .get(format!(
                    "{}/api/v1/contract/funding-rates",
                    upstream.kucoin_futures_url
                ))
                .query(&[("symbol", market.native_id.as_str())])
                .query(&[("from", first), ("to", last)]);
            async move {
                let items: Vec<Item> = upstream.ask_kucoin(request).await?;
                Ok(items
                    .iter()
                    .filter_map(|item| row(Some(item.timepoint), &item.funding_rate))
                    .collect())
            }
        })
        .await
    }
    .boxed()
}

/// Percent an hour, always positive, with who pays beside it. Seconds.
fn lighter<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    #[derive(Deserialize)]
    struct Item {
        timestamp: i64,
        rate: Value,
        direction: String,
    }
    #[derive(Deserialize)]
    struct Body {
        code: i64,
        #[serde(default)]
        message: String,
        #[serde(default)]
        fundings: Vec<Item>,
    }
    async move {
        let (first, last) = window.starts();
        let request = upstream
            .client
            .get(format!("{}/api/v1/fundings", upstream.lighter_url))
            .query(&[
                ("market_id", market.native_id.as_str()),
                ("resolution", "1h"),
            ])
            .query(&[
                ("start_timestamp", first / 1_000),
                ("end_timestamp", last / 1_000),
                ("count_back", 0),
            ]);
        let body: Body = upstream
            .ask(&upstream.lighter, request, |body: &Body| match body.code {
                200 => Verdict::Fine,
                code => Verdict::Failed(format!("{code}: {}", body.message)),
            })
            .await?;
        Ok(body
            .fundings
            .iter()
            .filter_map(|item| {
                let rate = signed(&item.rate)?;
                let rate = match item.direction.as_str() {
                    "long" => rate,
                    "short" => 0.0 - rate,
                    _ => return None,
                };
                Some(Row {
                    time: item.timestamp * 1_000,
                    values: [Some(rate), None, None, None],
                })
            })
            .collect())
    }
    .boxed()
}

fn extended<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    #[derive(Deserialize)]
    struct Item {
        f: Value,
        #[serde(rename = "T")]
        time: i64,
    }
    async move {
        let (first, last) = window.starts();
        let request = upstream
            .client
            .get(format!(
                "{}/info/{}/funding",
                upstream.extended_url, market.native_id
            ))
            .query(&[("limit", 10_000), ("startTime", first), ("endTime", last)]);
        let items: Vec<Item> = upstream.ask_extended(request).await?;
        Ok(items
            .iter()
            .filter_map(|item| row(Some(item.time), &item.f))
            .collect())
    }
    .boxed()
}

fn apex<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Item {
        rate: Value,
        funding_time: i64,
    }
    #[derive(Default, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Data {
        history_funds: Option<Vec<Item>>,
    }
    #[derive(Deserialize)]
    struct Body {
        #[serde(default)]
        data: Option<Data>,
        #[serde(default)]
        code: Value,
        #[serde(default)]
        msg: String,
    }
    async move {
        let symbol = market.pair.as_deref().unwrap_or(&market.native_id);
        all(window.starts(), 100, Order::NewestFirst, |first, last| {
            let request = upstream
                .client
                .get(format!("{}/v3/history-funding", upstream.apex_url))
                .query(&[("symbol", symbol)])
                .query(&[
                    ("limit", 100),
                    ("beginTimeInclusive", first),
                    ("endTimeExclusive", last + 1),
                ]);
            async move {
                let body: Body = upstream
                    .ask(&upstream.apex, request, |body: &Body| match body.data {
                        Some(_) => Verdict::Fine,
                        None => Verdict::Failed(format!("{}: {}", body.code, body.msg)),
                    })
                    .await?;
                let items = body.data.and_then(|data| data.history_funds);
                Ok(items
                    .unwrap_or_default()
                    .iter()
                    .filter_map(|item| row(Some(item.funding_time), &item.rate))
                    .collect())
            }
        })
        .await
    }
    .boxed()
}

/// Percent an hour. Seconds in the rows, milliseconds in the request.
fn phoenix<'a>(upstream: &'a Upstream, market: &'a Market, window: Window) -> Rows<'a> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Item {
        timestamp: i64,
        funding_rate_percentage: Value,
    }
    #[derive(Deserialize)]
    struct Body {
        rates: Vec<Item>,
    }
    async move {
        let (first, last) = window.starts();
        let request = upstream
            .client
            .get(format!(
                "{}/v1/funding/{}/rates",
                upstream.phoenix_url, market.native_id
            ))
            .query(&[("limit", 10_000), ("startTime", first), ("endTime", last)]);
        let body: Body = upstream
            .ask(&upstream.phoenix, request, |_| Verdict::Fine)
            .await?;
        Ok(body
            .rates
            .iter()
            .map(|item| Row {
                time: item.timestamp * 1_000,
                values: [signed(&item.funding_rate_percentage), None, None, None],
            })
            .collect())
    }
    .boxed()
}

/// Rates that were current in 5-minute buckets, as what was settled at the end
/// of each period.
pub(super) fn at_settlements(
    rates: &BTreeMap<i64, f64>,
    every: i64,
    now: i64,
) -> BTreeMap<i64, f64> {
    let mut settled = BTreeMap::new();
    for (time, rate) in rates {
        let settlement = floor(*time, every) + every;
        if settlement <= now {
            // In order: the last of a period stays.
            settled.insert(settlement, *rate);
        }
    }
    settled
}

/// Adds the interval since the settlement before and the rate a year.
fn with_intervals(rates: BTreeMap<i64, f64>, by: By) -> Vec<Point> {
    let mut before: Option<i64> = None;
    rates
        .into_iter()
        .map(|(time, rate)| {
            // Settlements come up to a second late.
            let interval = before.map(|before| floor(time - before + MINUTE / 2, MINUTE));
            // Nobody settles less than daily: longer is a hole.
            let interval = interval.filter(|interval| (1..=DAY).contains(interval));
            before = Some(time);
            Point {
                time,
                values: values(rate, interval),
                by,
            }
        })
        .collect()
}

fn values(rate: f64, interval: Option<i64>) -> Values {
    [
        Some(rate),
        interval.map(|interval| interval as f64),
        interval.map(|interval| tidy(rate * YEAR as f64 / interval as f64)),
        None,
    ]
}

impl MarketHistory {
    pub(super) async fn settlements(
        &self,
        market: &Arc<Market>,
        offer: &Offer,
        wanted: &Wanted,
    ) -> Result<Series, HistoryError> {
        let (Some(own), Some(feed)) = (&offer.own, feed(market)) else {
            return self.sampled(market, offer, wanted).await;
        };
        let begins = own.since.at(wanted.now).max(market.listed_at.unwrap_or(0));
        let mut series = Series {
            points: Vec::new(),
            older: None,
            available_from: market.listed_at.map(|_| begins),
            fetched_at: wanted.now,
            stale: false,
            partial: false,
        };
        if wanted.until <= begins {
            return Ok(series);
        }
        let mut rates = BTreeMap::new();
        let mut settled = BTreeMap::new();
        let last = (wanted.until - 1).div_euclid(feed.page);
        let mut from = (last + 1) * feed.page;
        for index in (last + 1 - MAX_PAGES..=last).rev() {
            let page = match self.page(market, &feed, index, wanted.now).await {
                Ok(page) => page,
                Err(error) if index == last => return Err(error),
                // The next request asks for it again.
                Err(_) => break,
            };
            if index == last {
                series.fetched_at = page.fetched_at as i64;
            }
            series.stale |= page.stale;
            from = index * feed.page;
            for row in &page.data.rows {
                if let Some(rate) = (feed.read)(&row.values)[0] {
                    rates.insert(row.time, rate);
                }
            }
            settled = match market.exchange.as_str() {
                "bitfinex" => at_settlements(&rates, BITFINEX_EVERY, wanted.now),
                _ => rates.clone(),
            };
            settled.retain(|time, _| *time < wanted.until);
            // One more than wanted, for the interval of the first.
            if settled.len() > wanted.limit || from <= begins {
                break;
            }
        }
        let first = settled.keys().next().copied();
        let ends_here = match first {
            Some(first) => first - from >= NOTHING_OLDER,
            None => wanted.until <= wanted.now && wanted.until - from >= NOTHING_OLDER,
        };
        let mut points = with_intervals(settled, By::Venue);
        let is_whole = points.len() <= wanted.limit && (from <= begins || ends_here);
        if is_whole {
            series.available_from = first.or(series.available_from);
        } else if points.len() > 1 {
            // Its interval is not known here; the next page has it whole.
            points.remove(0);
        }
        points.drain(..points.len().saturating_sub(wanted.limit));
        series.older = (!is_whole).then(|| points.first().map_or(from, |point: &Point| point.time));
        series.points = points;
        Ok(series)
    }

    /// From what the recorder saw just before each settlement.
    async fn sampled(
        &self,
        market: &Arc<Market>,
        offer: &Offer,
        wanted: &Wanted,
    ) -> Result<Series, HistoryError> {
        let recorder = &self.inner.recorder;
        let every = self.settles_every(&market.exchange, &market.id).await?;
        // The first settlement at or after `until`.
        let end = floor(wanted.until - 1, every) + every;
        let from = end - wanted.limit as i64 * every;
        let span = Span {
            from: from - NEAR,
            until: end - NEAR,
            step: NEAR,
        };
        let history = recorder
            .history(&market.id, Field::Funding, In::Stored, span)
            .await?;
        let since = self.recorded_since(market, offer).await?;
        let points = history.map(|history| history.points).unwrap_or_default();
        let points: Vec<_> = points
            .iter()
            .filter(|point| (point.time + NEAR).rem_euclid(every) == 0)
            .map(|point| Point {
                time: point.time + NEAR,
                values: values(
                    tidy(six_digits(point.value) * every as f64 / YEAR as f64),
                    Some(every),
                ),
                by: By::Recorder,
            })
            .filter(|point| point.time < wanted.until)
            .collect();
        Ok(Series {
            older: since.filter(|since| *since < from).map(|_| from),
            points,
            available_from: since,
            fetched_at: wanted.now,
            stale: end > wanted.now && recorder.is_behind(wanted.now),
            partial: false,
        })
    }

    /// Between two settlements at present, ms, from the statistics.
    pub(crate) async fn settles_every(
        &self,
        exchange: &str,
        market_id: &str,
    ) -> Result<i64, HistoryError> {
        if exchange == "nado" {
            return Ok(HOUR);
        }
        let request = FetchMarketStatsRequest {
            exchange: exchange.into(),
            market_ids: Some(vec![market_id.into()]),
            fields: Some(vec![MarketStatsFieldName::Funding]),
            params: Value::Null,
        };
        let snapshot = self.inner.statistics.snapshot(request).await;
        let snapshot =
            snapshot.map_err(|error| HistoryError::UpstreamRequest(error.to_string()))?;
        let field = snapshot
            .markets
            .first()
            .and_then(|row| row.fields.get(&MarketStatsFieldName::Funding));
        match field.and_then(|field| field.value.as_ref()) {
            Some(MarketStatsValue::Funding(funding)) => funding.payment_interval_ms,
            _ => None,
        }
        .map(|every| every as i64)
        .filter(|every| (NEAR..=DAY).contains(every))
        .ok_or_else(|| {
            HistoryError::UpstreamData(format!(
                "{} did not say how often this market settles",
                about(exchange).0
            ))
        })
    }
}
