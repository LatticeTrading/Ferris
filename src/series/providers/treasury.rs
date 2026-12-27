//! The US Treasury's yield curves, daily: nominal since 1990, real since 2003.
//!
//! https://home.treasury.gov/resource-center/data-chart-center/interest-rates/TextView?type=daily_treasury_yield_curve
//!
//! One CSV has a whole curve with its past (0.6 and 0.2 MB). They are one
//! dataset, because the breakeven is made of both. A work of the US government,
//! free to use; the source asks for nothing but its name.

use std::collections::HashMap;

use async_trait::async_trait;
use chrono::NaiveDate;

use crate::series::{
    off_the_workers, Context, Deps, Loaded, Point, Points, Provider, Rate, Refresh, SeriesError,
    SeriesInfo, Shape, Source, Step, Unit,
};

const GROUP: &str = "US macro";
const DATASET: &str = "yields";
const SPREAD_2Y_10Y: &str = "us.spread.2y-10y";
const SPREAD_3M_10Y: &str = "us.spread.3m-10y";
const BREAKEVEN: &str = "us.breakeven.10y";

/// The CSV's column in lower case, the end of the id, and the name.
type Maturity = (&'static str, &'static str, &'static str);

const NOMINAL: [Maturity; 14] = [
    ("1 mo", "1m", "1-month"),
    ("1.5 month", "6w", "6-week"),
    ("2 mo", "2m", "2-month"),
    ("3 mo", "3m", "3-month"),
    ("4 mo", "4m", "4-month"),
    ("6 mo", "6m", "6-month"),
    ("1 yr", "1y", "1-year"),
    ("2 yr", "2y", "2-year"),
    ("3 yr", "3y", "3-year"),
    ("5 yr", "5y", "5-year"),
    ("7 yr", "7y", "7-year"),
    ("10 yr", "10y", "10-year"),
    ("20 yr", "20y", "20-year"),
    ("30 yr", "30y", "30-year"),
];
const REAL: [Maturity; 5] = [
    ("5 yr", "5y", "5-year"),
    ("7 yr", "7y", "7-year"),
    ("10 yr", "10y", "10-year"),
    ("20 yr", "20y", "20-year"),
    ("30 yr", "30y", "30-year"),
];

pub struct Treasury {
    base: reqwest::Url,
}

impl Treasury {
    pub fn new(deps: &Deps) -> Result<Self, SeriesError> {
        Ok(Self {
            base: deps.base_url("TREASURY_BASE_URL", "https://home.treasury.gov")?,
        })
    }

    /// One curve with its past, by the end of the id.
    async fn curve(
        &self,
        kind: &str,
        maturities: &'static [Maturity],
        ctx: &Context,
    ) -> Result<HashMap<&'static str, Vec<Point>>, SeriesError> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .expect("the base URL was checked")
            .pop_if_empty()
            .extend([
                "resource-center",
                "data-chart-center",
                "interest-rates",
                "daily-treasury-rates.csv",
                "all",
                "all",
            ]);
        url.query_pairs_mut()
            .append_pair("type", kind)
            .append_pair("field_tdr_date_value", "all")
            .append_pair("page", "")
            .append_pair("_format", "csv");
        let csv = ctx.get(url).await?;
        let curve = off_the_workers(move || read(&String::from_utf8_lossy(&csv), maturities));
        curve
            .await?
            .ok_or_else(|| ctx.unexpected(format!("no curve in {kind}")))
    }
}

/// `None` when a maturity has no column or no value.
fn read(csv: &str, maturities: &[Maturity]) -> Option<HashMap<&'static str, Vec<Point>>> {
    let mut lines = csv.lines();
    let header: Vec<String> = lines
        .next()?
        .split(',')
        .map(|name| name.trim().trim_matches('"').to_lowercase())
        .collect();
    let mut columns = Vec::with_capacity(maturities.len());
    for (name, id, _) in maturities {
        columns.push((header.iter().position(|column| column == name)?, *id));
    }
    let mut curve: HashMap<_, Vec<Point>> = HashMap::new();
    for line in lines {
        let cells: Vec<&str> = line.split(',').map(str::trim).collect();
        let Ok(date) = NaiveDate::parse_from_str(cells[0], "%m/%d/%Y") else {
            continue;
        };
        let time = date.and_time(Default::default()).and_utc();
        // A maturity that was not sold then has an empty cell.
        for (at, id) in &columns {
            if let Some(percent) = cells.get(*at).and_then(|cell| cell.parse().ok()) {
                let points = curve.entry(*id).or_default();
                points.push((time.timestamp_millis(), percent));
            }
        }
    }
    (curve.len() == maturities.len()).then_some(curve)
}

/// `from` minus `less` on the days that have both, in hundredths as both are
/// published.
pub(super) fn difference(from: &[Point], less: &[Point]) -> Vec<Point> {
    let less: HashMap<i64, f64> = less.iter().copied().collect();
    from.iter()
        .filter_map(|(time, value)| {
            let points = (value - less.get(time)?) * 100.0;
            Some((*time, points.round() / 100.0))
        })
        .collect()
}

fn info(id: String, name: String) -> SeriesInfo {
    SeriesInfo {
        dataset: DATASET.into(),
        ..SeriesInfo::of_market(id, name, GROUP, Unit::Yield)
    }
}

#[async_trait]
impl Provider for Treasury {
    fn source(&self) -> Source {
        Source {
            id: "treasury",
            name: "US Treasury",
            url: "https://home.treasury.gov",
            credit: "Data: US Treasury",
            rate: Rate::PerMinute(10),
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        let spread = |id: &str, name: &str, note: &str| SeriesInfo {
            baseline: Some(0.0),
            note: Some(note.into()),
            ..info(id.into(), name.into())
        };
        let nominal = NOMINAL
            .iter()
            .map(|(_, id, name)| info(format!("us.yield.{id}"), format!("US {name} yield")));
        let real = REAL.iter().map(|(_, id, name)| SeriesInfo {
            note: Some("The yield above inflation, of inflation-protected Treasuries.".into()),
            ..info(
                format!("us.real-yield.{id}"),
                format!("US {name} real yield"),
            )
        });
        nominal
            .chain(real)
            .chain([
                spread(
                    SPREAD_2Y_10Y,
                    "US 2-year to 10-year spread",
                    "The 10-year yield less the 2-year one. Below zero the curve is inverted.",
                ),
                spread(
                    SPREAD_3M_10Y,
                    "US 3-month to 10-year spread",
                    "The 10-year yield less the 3-month one. Below zero the curve is inverted.",
                ),
                SeriesInfo {
                    note: Some(
                        "The 10-year yield less the 10-year real yield: the inflation at which \
                         both pay the same."
                            .into(),
                    ),
                    ..info(BREAKEVEN.into(), "US 10-year breakeven inflation".into())
                },
            ])
            .collect()
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::daily(std::time::Duration::from_secs(3600))
    }

    async fn load(&self, _: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        let (nominal, real) = tokio::try_join!(
            self.curve("daily_treasury_yield_curve", &NOMINAL, ctx),
            self.curve("daily_treasury_real_yield_curve", &REAL, ctx),
        )?;
        let computed = [
            (SPREAD_2Y_10Y, difference(&nominal["10y"], &nominal["2y"])),
            (SPREAD_3M_10Y, difference(&nominal["10y"], &nominal["3m"])),
            (BREAKEVEN, difference(&nominal["10y"], &real["10y"])),
        ];
        let nominal = nominal
            .into_iter()
            .map(|(id, points)| (format!("us.yield.{id}"), points));
        let real = real
            .into_iter()
            .map(|(id, points)| (format!("us.real-yield.{id}"), points));
        let computed = computed.map(|(id, points)| (id.to_string(), points));
        let series = nominal.chain(real).chain(computed).map(|(id, history)| {
            let points = Points {
                // Published once, after the day's trading.
                partial: false,
                ..Points::new(Step::Day, Shape::Level, history)
            };
            (id, points)
        });
        Ok(Loaded {
            series: series.collect(),
            ..Loaded::default()
        })
    }
}
