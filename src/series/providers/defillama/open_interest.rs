//! Open interest of the perpetual exchanges on chains, and each one's share.
//!
//! - `/overview/open-interest`: a figure a day per venue, by its display name.
//!   Options and prediction markets are among them.
//! - `/v2/metrics/open-interest`: which of those are perpetuals, and their
//!   slugs.
//!
//! Every venue counts each contract once. DefiLlama halves what an exchange
//! publishes for both sides; compared with the exchanges' own figures on
//! 2026-12-27, Hyperliquid's (11.18 billion both sides, 5.60 here), Aster's,
//! Extended's and Lighter's come out as Ferris's own do. Where a pool is on the
//! other side of every trade (GMX, Jupiter, Variational) longs and shorts are
//! contracts of their own and are added; Ferris's market totals take the larger
//! of the two for Variational. Grvt's, Antarctic's and Orderly's own convention
//! is not known.

use std::collections::{BTreeMap, HashMap};

use parking_lot::Mutex;
use serde::Deserialize;

use crate::{
    coins,
    defillama::{DefiLlamaService, Host},
    series::{Context, Loaded, Part, Point, Points, SeriesError, SeriesInfo, Shape, Step, Unit},
};

pub(super) const DATASET: &str = "perps/open-interest";
const GROUP: &str = "Perp DEXs";
const LISTED: usize = 20;
const MOST_PARTS: usize = 20;
const TOTAL: &str = "perp-dex.open-interest";
const NOTE: &str = "Each contract counted once. A venue counts from the day DefiLlama began \
                    with it: Hyperliquid on 24 December 2024.";

/// The largest on 2026-12-27, until a reply says.
const LARGEST: [(&str, &str); LISTED] = [
    ("hyperliquid-perps", "Hyperliquid Perps"),
    ("aster-perps", "Aster Perps"),
    ("variational", "Variational"),
    ("lighter-perps", "Lighter Perps"),
    ("grvt-perps", "Grvt Perps"),
    ("antarctic", "Antarctic"),
    ("phoenix-perp", "Phoenix Perp"),
    ("edgex-v2", "edgeX V2"),
    ("qfex", "QFEX"),
    ("ondo-perps", "Ondo Perps"),
    ("popdex-perps", "PopDEX Perps"),
    ("lighter-robinhood-perps", "Lighter Robinhood Perps"),
    ("derive-v3-perps", "Derive V3 Perps"),
    ("gmx-solana", "GMX Solana"),
    ("veranta", "Veranta"),
    ("contango-v2", "Contango V2"),
    ("azverse-perps", "AZverse Perps"),
    ("arcus-perps", "Arcus Perps"),
    ("jupiter-perpetual-exchange", "Jupiter Perpetual Exchange"),
    ("sodex-perps", "SoDEX Perps"),
];

/// The venues that are listed, largest first: slug and name.
pub(super) struct Venues(Mutex<Vec<(String, String)>>);

impl Default for Venues {
    fn default() -> Self {
        let largest = LARGEST.map(|(slug, name)| (slug.into(), name.into()));
        Self(Mutex::new(largest.into()))
    }
}

fn row(row: SeriesInfo, key: String) -> SeriesInfo {
    SeriesInfo {
        dataset: DATASET.into(),
        key,
        note: Some(NOTE.into()),
        ..row
    }
}

fn amount_name(venue: &str) -> String {
    format!("{venue} open interest")
}

/// Never "market share": it is of open interest, not of trading.
fn share_name(venue: &str) -> String {
    format!("{venue}, share of perp DEX open interest")
}

fn amount(slug: &str, name: &str) -> SeriesInfo {
    let id = format!("perp-dex.{slug}.open-interest");
    let info = SeriesInfo::of_market(id, amount_name(name), GROUP, Unit::Usd);
    row(info, format!("amount/{slug}"))
}

fn share(slug: &str, name: &str) -> SeriesInfo {
    let id = format!("perp-dex.{slug}.open-interest-share");
    let info = SeriesInfo::of_market(id, share_name(name), GROUP, Unit::Percent);
    row(info, format!("share/{slug}"))
}

/// A venue that is not among the largest. Whether there is such a one, the
/// dataset says.
pub(super) fn find(id: &str) -> Option<SeriesInfo> {
    let (slug, measure) = id.strip_prefix("perp-dex.")?.rsplit_once('.')?;
    match measure {
        "open-interest" => Some(amount(slug, slug)),
        "open-interest-share" => Some(share(slug, slug)),
        _ => None,
    }
}

/// The venues of the coins in the table.
fn of_coins() -> impl Iterator<Item = (&'static coins::Coin, &'static [String])> {
    coins::all().iter().filter_map(|coin| {
        let venues = &coin.llama.as_ref()?.perp_dexes[..];
        (!venues.is_empty()).then_some((coin, venues))
    })
}

#[derive(Deserialize)]
struct Metrics {
    protocols: Vec<Venue>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Venue {
    slug: String,
    name: String,
    display_name: Option<String>,
}

#[derive(Deserialize)]
struct Overview {
    #[serde(rename = "totalDataChartBreakdown")]
    days: Vec<(f64, HashMap<String, Option<f64>>)>,
}

/// A day and the dollars open at each venue, by its place among the venues.
type Day = (i64, BTreeMap<usize, f64>);

/// Only what is in `places`. A 0 is a venue that did not answer or is gone, and
/// is left out. So is the newest day while fewer venues have it than the day
/// before: without a large one, the others' shares would jump.
fn days(overview: Overview, places: &HashMap<String, usize>) -> Vec<Day> {
    let mut days: Vec<Day> = overview
        .days
        .into_iter()
        .map(|(time, venues)| {
            let known = venues.into_iter().filter_map(|(name, usd)| {
                Some((*places.get(&name)?, usd.filter(|usd| *usd > 0.0)?))
            });
            ((time * 1000.0) as i64, known.collect())
        })
        .collect();
    days.sort_by_key(|day| day.0);
    if let [.., before, last] = &days[..] {
        if last.1.len() < before.1.len() {
            days.pop();
        }
    }
    days
}

struct Totals<'a> {
    days: &'a [Day],
    sums: Vec<f64>,
}

impl Totals<'_> {
    /// Dollars open at any of `venues`, on the days one of them has.
    fn amount(&self, venues: &[usize]) -> Vec<Point> {
        let days = self.days.iter();
        let days = days.filter_map(|(time, open)| {
            let here = venues.iter().filter_map(|venue| open.get(venue));
            let usd: f64 = here.sum();
            (usd > 0.0).then_some((*time, usd))
        });
        days.collect()
    }

    fn share(&self, venues: &[usize]) -> Vec<Point> {
        let sums: HashMap<i64, f64> = self
            .days
            .iter()
            .zip(&self.sums)
            .map(|(day, sum)| (day.0, *sum))
            .collect();
        let amounts = self.amount(venues).into_iter();
        amounts
            .map(|(time, usd)| (time, usd / sums[&time]))
            .collect()
    }
}

fn level(history: Vec<Point>) -> Points {
    Points {
        url: Some("https://defillama.com/open-interest".into()),
        ..Points::new(Step::Day, Shape::Level, history)
    }
}

/// Every series of `days`, and the places of the venues, largest first now.
fn project(venues: &[Venue], days: &[Day]) -> (HashMap<String, Points>, Vec<usize>) {
    let sums = days.iter().map(|day| day.1.values().sum()).collect();
    let totals = Totals { days, sums };
    let now = days.last().map(|day| &day.1);
    let mut largest: Vec<(usize, f64)> = now
        .into_iter()
        .flatten()
        .map(|(venue, usd)| (*venue, *usd))
        .collect();
    largest.sort_by(|a, b| b.1.total_cmp(&a.1));
    let sum = totals.sums.last().copied().unwrap_or_default();
    let parts = |by: f64| -> Vec<Part> {
        let largest = largest.iter().take(MOST_PARTS);
        let parts = largest.map(|(venue, usd)| Part {
            name: venues[*venue].shown().into(),
            value: usd / by,
        });
        parts.collect()
    };
    let shares = parts(sum);

    let mut series = HashMap::new();
    let all: Vec<usize> = (0..venues.len()).collect();
    let total = Points {
        parts: parts(1.0),
        ..level(totals.amount(&all))
    };
    series.insert("total".to_string(), total);
    for (place, venue) in venues.iter().enumerate() {
        let (slug, name) = (&venue.slug, venue.shown());
        let amount = Points {
            name: Some(amount_name(name)),
            ..level(totals.amount(&[place]))
        };
        let share = Points {
            name: Some(share_name(name)),
            parts: shares.clone(),
            ..level(totals.share(&[place]))
        };
        series.insert(format!("amount/{slug}"), amount);
        series.insert(format!("share/{slug}"), share);
    }
    for (coin, slugs) in of_coins() {
        let its = venues.iter().enumerate();
        let its = its.filter(|(_, venue)| slugs.contains(&venue.slug));
        let its: Vec<usize> = its.map(|(place, _)| place).collect();
        let share = Points {
            parts: shares.clone(),
            ..level(totals.share(&its))
        };
        series.insert(format!("coin/{}", coin.coin), share);
    }
    (
        series,
        largest.into_iter().map(|(place, _)| place).collect(),
    )
}

impl Venue {
    fn shown(&self) -> &str {
        self.display_name.as_deref().unwrap_or(&self.name)
    }
}

impl Venues {
    pub fn series(&self) -> Vec<SeriesInfo> {
        let name = "Open interest of perp DEXs";
        let total = SeriesInfo::of_market(TOTAL, name, GROUP, Unit::Usd);
        let mut rows = vec![row(total, "total".into())];
        for (slug, name) in self.0.lock().iter() {
            rows.push(amount(slug, name));
            rows.push(share(slug, name));
        }
        rows.extend(of_coins().map(|(coin, _)| {
            let info = SeriesInfo::of_asset(
                &coin.coin,
                "perp-dex-share",
                share_name(coin.name()),
                GROUP,
                Unit::Percent,
            );
            row(info, format!("coin/{}", coin.coin))
        }));
        rows
    }

    pub async fn load(
        &self,
        defillama: &DefiLlamaService,
        ctx: &Context,
    ) -> Result<Loaded, SeriesError> {
        let metrics = ["v2", "metrics", "open-interest"];
        let venues = defillama
            .read(Host::Api, &metrics, &[], |metrics: Metrics| {
                metrics.protocols
            })
            .await?;
        if venues.is_empty() {
            return Err(ctx.unexpected("no perpetual exchange among those with open interest"));
        }
        let (venues, series, largest) = defillama
            .read(
                Host::Api,
                &["overview", "open-interest"],
                &[("excludeTotalDataChart", "true")],
                move |overview| {
                    let places = venues.iter().enumerate();
                    let places = places.map(|(at, venue)| (venue.shown().to_string(), at));
                    let days = days(overview, &places.collect());
                    let (series, largest) = project(&venues, &days);
                    (venues, series, largest)
                },
            )
            .await?;
        if !largest.is_empty() {
            let largest = largest.iter().take(LISTED).map(|at| &venues[*at]);
            let largest = largest.map(|venue| (venue.slug.clone(), venue.shown().to_string()));
            *self.0.lock() = largest.collect();
        }
        Ok(Loaded {
            series,
            ..Loaded::default()
        })
    }
}
