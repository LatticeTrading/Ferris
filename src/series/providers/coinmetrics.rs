//! Coin Metrics' community data (<https://docs.coinmetrics.io/api/v4>, no key,
//! 10 requests in 6 seconds): coins moved to and from exchanges, and held there.
//!
//! One point for each finished UTC day, there about two hours after it. Every
//! row of the free data has the status `flash`, and days years back are
//! revised too, so a refresh reads the whole past again: 2 to 3 MB a coin.
//!
//! The licence is CC BY-NC 4.0: credit is due, and commercial use is not
//! allowed.

use std::collections::HashMap;

use async_trait::async_trait;
use chrono::NaiveDate;
use serde::Deserialize;

use crate::{
    coins,
    series::{
        Context, Deps, Loaded, Points, Provider, Rate, Refresh, SeriesError, SeriesInfo, Shape,
        Source, Step, Unit,
    },
};

const COINS: [&str; 2] = ["btc", "eth"];
const METRICS: &str = "FlowInExNtv,FlowOutExNtv,SplyExNtv,CapMVRVCur";
const PAGE_SIZE: &str = "10000";
/// 27 years of days each.
const MOST_PAGES: usize = 5;
const NOTE: &str = "Which addresses belong to exchanges is Coin Metrics' own list. \
    Moves to or from a wallet that is missing from it look like flows.";

const NETFLOW: &str = "exchange-netflow";
const INFLOW: &str = "exchange-inflow";
const OUTFLOW: &str = "exchange-outflow";
const SUPPLY: &str = "exchange-supply";
const MVRV: &str = "mvrv";

pub struct CoinMetrics {
    base: reqwest::Url,
}

#[derive(Deserialize)]
struct Page {
    data: Vec<Row>,
    next_page_token: Option<String>,
}

/// Numbers are text, and `null` before a metric begins.
#[derive(Deserialize)]
struct Row {
    /// `2026-12-25T00:00:00.000000000Z`, the start of the day.
    time: String,
    #[serde(rename = "FlowInExNtv")]
    inflow: Option<String>,
    #[serde(rename = "FlowOutExNtv")]
    outflow: Option<String>,
    #[serde(rename = "SplyExNtv")]
    supply: Option<String>,
    #[serde(rename = "CapMVRVCur")]
    mvrv: Option<String>,
    #[serde(rename = "FlowInExNtv-status")]
    status: Option<String>,
}

impl CoinMetrics {
    pub fn new(deps: &Deps) -> Result<Self, SeriesError> {
        let default = "https://community-api.coinmetrics.io/v4";
        Ok(Self {
            base: deps.base_url("COINMETRICS_BASE_URL", default)?,
        })
    }

    async fn rows(&self, coin: &str, ctx: &Context) -> Result<Vec<Row>, SeriesError> {
        let mut url = self.base.clone();
        if let Ok(mut path) = url.path_segments_mut() {
            path.pop_if_empty().extend(["timeseries", "asset-metrics"]);
        }
        url.query_pairs_mut()
            .append_pair("assets", coin)
            .append_pair("metrics", METRICS)
            .append_pair("frequency", "1d")
            .append_pair("page_size", PAGE_SIZE);
        let mut rows = Vec::new();
        let mut next = url.clone();
        for _ in 0..MOST_PAGES {
            let page: Page = ctx.json(next).await?;
            rows.extend(page.data);
            let Some(token) = page.next_page_token else {
                return Ok(rows);
            };
            next = url.clone();
            next.query_pairs_mut()
                .append_pair("next_page_token", &token);
        }
        Err(ctx.unexpected("too many pages"))
    }
}

#[async_trait]
impl Provider for CoinMetrics {
    fn source(&self) -> Source {
        Source {
            id: "coinmetrics",
            name: "Coin Metrics",
            url: "https://coinmetrics.io",
            credit: "Data: Coin Metrics, CC BY-NC 4.0",
            rate: Rate::PerMinute(10),
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        let mut series = Vec::new();
        for coin in COINS {
            let symbol = coin.to_uppercase();
            let name = coins::entry(&symbol).map_or(&*symbol, |line| line.name());
            let row = |measure: &str, name: String, shape| SeriesInfo {
                shape,
                dataset: coin.into(),
                key: measure.into(),
                note: Some(NOTE.into()),
                ..SeriesInfo::of_asset(coin, measure, name, "Exchange flows", Unit::Coins)
            };
            series.extend([
                SeriesInfo {
                    baseline: Some(0.0),
                    ..row(
                        NETFLOW,
                        format!("{name} net flow into exchanges"),
                        Shape::Flow,
                    )
                },
                row(INFLOW, format!("{name} sent to exchanges"), Shape::Flow),
                row(
                    OUTFLOW,
                    format!("{name} withdrawn from exchanges"),
                    Shape::Flow,
                ),
                row(SUPPLY, format!("{name} held on exchanges"), Shape::Level),
            ]);
            // Bitcoin's comes with its holders' cost from another source.
            if coin == "eth" {
                series.push(SeriesInfo {
                    baseline: Some(1.0),
                    dataset: coin.into(),
                    key: MVRV.into(),
                    note: Some(
                        "Market value over the value of every coin at the price it last \
                         moved at. Above 1, holders are in profit on average."
                            .into(),
                    ),
                    ..SeriesInfo::of_asset(
                        coin,
                        MVRV,
                        format!("{name} MVRV"),
                        "Holders",
                        Unit::Ratio,
                    )
                });
            }
        }
        series
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::daily(std::time::Duration::from_secs(6 * 3600))
    }

    async fn load(&self, coin: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        let rows = self.rows(coin, ctx).await?;
        let revisable = rows
            .last()
            .is_some_and(|row| row.status.as_deref() == Some("flash"));
        let points = |shape, value: fn(&Row) -> Option<f64>| Points {
            partial: revisable,
            ..Points::new(
                Step::Day,
                shape,
                rows.iter()
                    .filter_map(|row| Some((day(&row.time)?, value(row)?))),
            )
        };
        let series = [
            (
                NETFLOW,
                points(Shape::Flow, |row| {
                    Some(number(&row.inflow)? - number(&row.outflow)?)
                }),
            ),
            (INFLOW, points(Shape::Flow, |row| number(&row.inflow))),
            (OUTFLOW, points(Shape::Flow, |row| number(&row.outflow))),
            (SUPPLY, points(Shape::Level, |row| number(&row.supply))),
            (MVRV, points(Shape::Level, |row| number(&row.mvrv))),
        ];
        Ok(Loaded {
            series: HashMap::from(series.map(|(key, points)| (key.to_string(), points))),
            ..Loaded::default()
        })
    }
}

fn day(time: &str) -> Option<i64> {
    let date: NaiveDate = time.get(..10)?.parse().ok()?;
    Some(date.and_hms_opt(0, 0, 0)?.and_utc().timestamp_millis())
}

fn number(text: &Option<String>) -> Option<f64> {
    text.as_ref()?.parse().ok()
}
