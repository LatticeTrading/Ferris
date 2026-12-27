//! What bitcoin's holders paid (<https://charts.explore21.com/data>): one
//! finished UTC day a row, since 2011-08-18, for all coins and for those that
//! moved in the last 155 days.
//!
//! From 2027-01-01 the past needs a free key (`EXPLORE21_KEY`; 500 requests a
//! day). Without one only the newest day is there, and it is added to
//! `src/data/explore21_realized_price.csv`, the whole past until 2026-12-26.
//!
//! One named person runs the source on a Bitcoin node of his own. Licence:
//! CC BY 4.0, with a link to the chart.

use std::collections::HashMap;

use async_trait::async_trait;
use chrono::NaiveDate;

use crate::series::{
    off_the_workers, Context, Deps, Loaded, Point, Points, Provider, Rate, Refresh, SeriesError,
    SeriesInfo, Shape, Source, Step, Unit,
};

const SAVED: &str = include_str!("../../data/explore21_realized_price.csv");
const METRIC: &str = "bitcoin-realized-price";
const PAGE: &str = "https://charts.explore21.com/bitcoin-realized-price";
const KEY_HEADER: &str = "X-Developer-Key";

const REALIZED: &str = "realized-price";
const SHORT_TERM: &str = "short-term-cost";
const MVRV: &str = "mvrv";

pub struct Explore21 {
    base: reqwest::Url,
    key: Option<String>,
}

/// A day. What the source does not say is missing.
struct Row {
    date: NaiveDate,
    realized_price_usd: Option<f64>,
    sth_realized_price_usd: Option<f64>,
    btc_close_usd: Option<f64>,
}

impl Row {
    fn point(&self, value: Option<f64>) -> Option<Point> {
        let day = self.date.and_time(Default::default()).and_utc();
        Some((day.timestamp_millis(), value.filter(|value| *value > 0.0)?))
    }
}

/// `None` when a column is not where it was.
fn read(csv: &str) -> Option<Vec<Row>> {
    let mut lines = csv.lines();
    let columns = "date,realized_price_usd,sth_realized_price_usd,btc_close_usd";
    if lines.next()?.trim() != columns {
        return None;
    }
    let rows = lines.filter_map(|line| {
        let mut cells = line.trim().split(',');
        let date = cells.next()?.parse().ok()?;
        let mut figure = || cells.next().and_then(|cell| cell.parse().ok());
        Some(Row {
            date,
            realized_price_usd: figure(),
            sth_realized_price_usd: figure(),
            btc_close_usd: figure(),
        })
    });
    Some(rows.collect())
}

impl Explore21 {
    pub fn new(deps: &Deps) -> Result<Self, SeriesError> {
        Ok(Self {
            base: deps.base_url("EXPLORE21_BASE_URL", "https://data.explore21.com/v1")?,
            key: deps.setting("EXPLORE21_KEY").map(String::from),
        })
    }

    async fn rows(&self, ctx: &Context) -> Result<Vec<Row>, SeriesError> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .expect("the base URL was checked")
            .pop_if_empty()
            .extend(["metrics", METRIC])
            .extend(self.key.is_none().then_some("latest"));
        url.query_pairs_mut().append_pair("format", "csv");
        let mut request = ctx.client().get(url);
        if let Some(key) = &self.key {
            request = request.header(KEY_HEADER, key);
        }
        let csv = ctx.send(request).await?;
        let is_newest_day = self.key.is_none();
        let rows = off_the_workers(move || {
            let answer = read(&String::from_utf8_lossy(&csv))?;
            let mut rows = if is_newest_day {
                read(SAVED)?
            } else {
                Vec::new()
            };
            rows.extend(answer);
            Some(rows)
        });
        let rows = rows.await?;
        rows.ok_or_else(|| ctx.unexpected("the columns are not those there were"))
    }
}

#[async_trait]
impl Provider for Explore21 {
    fn source(&self) -> Source {
        Source {
            id: "explore21",
            name: "Explore21",
            url: "https://charts.explore21.com",
            credit: "Data: Explore21, CC BY 4.0",
            rate: Rate::PerMinute(20),
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        let row = |measure: &str, name: &str, unit, note: &str| SeriesInfo {
            dataset: METRIC.into(),
            key: measure.into(),
            note: Some(note.into()),
            ..SeriesInfo::of_asset("btc", measure, name, "Holders", unit)
        };
        vec![
            row(
                REALIZED,
                "Bitcoin realized price",
                Unit::Price,
                "What all holders paid on average: every coin at the price it last moved at.",
            ),
            row(
                SHORT_TERM,
                "Bitcoin short-term holders' cost",
                Unit::Price,
                "What coins that moved in the last 155 days cost on average. One person works \
                 this out on a node of his own, and no second source confirms it.",
            ),
            SeriesInfo {
                baseline: Some(1.0),
                ..row(
                    MVRV,
                    "Bitcoin MVRV",
                    Unit::Ratio,
                    "The day's closing price over the realized price. Above 1, holders are in \
                     profit on average.",
                )
            },
        ]
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::daily(std::time::Duration::from_secs(6 * 3600))
    }

    async fn load(&self, _: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        let rows = self.rows(ctx).await?;
        let points = |value: fn(&Row) -> Option<f64>| Points {
            url: Some(PAGE.into()),
            ..Points::new(
                Step::Day,
                Shape::Level,
                rows.iter().filter_map(|row| row.point(value(row))),
            )
        };
        let series = [
            (REALIZED, points(|row| row.realized_price_usd)),
            (SHORT_TERM, points(|row| row.sth_realized_price_usd)),
            (
                MVRV,
                points(|row| Some(row.btc_close_usd? / row.realized_price_usd?)),
            ),
        ];
        Ok(Loaded {
            series: HashMap::from(series.map(|(key, points)| (key.to_string(), points))),
            ..Loaded::default()
        })
    }
}
