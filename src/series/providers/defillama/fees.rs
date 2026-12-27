//! What a protocol or a chain earns a day: `/summary/fees/{slug}`.

use std::collections::{BTreeMap, HashMap};

use serde::Deserialize;

use crate::{
    coins,
    defillama::{DefiLlamaService, Host},
    series::{Loaded, Part, Points, SeriesError, SeriesInfo, Shape, Step, Unit},
};

pub(super) struct Measure {
    /// In ids.
    pub id: &'static str,
    /// For DefiLlama's `dataType`.
    pub data_type: &'static str,
    /// After the protocol's name.
    words: &'static str,
    note: &'static str,
}

/// Fees and revenue are both there because they rank coins differently.
pub(super) const MEASURES: [Measure; 3] = [
    Measure {
        id: "fees",
        data_type: "dailyFees",
        words: "fees",
        note: "All that users pay, as DefiLlama counts it.",
    },
    Measure {
        id: "revenue",
        data_type: "dailyRevenue",
        words: "revenue",
        note: "Fees kept by the protocol, as DefiLlama counts them.",
    },
    Measure {
        id: "holders-revenue",
        data_type: "dailyHoldersRevenue",
        words: "revenue of token holders",
        note: "Revenue that goes to who holds the token, by buying it back or paying it out, as \
               DefiLlama counts it.",
    },
];

impl Measure {
    pub fn name(&self, protocol: &str) -> String {
        format!("{protocol} {}", self.words)
    }

    /// `row` as this measure of a protocol, shared by its coin and its slug.
    fn of(&self, slug: &str, row: SeriesInfo) -> SeriesInfo {
        SeriesInfo {
            shape: Shape::Flow,
            note: Some(self.note.into()),
            dataset: format!("{}/{slug}", self.id),
            key: String::new(),
            ..row
        }
    }

    pub fn of_protocol(&self, slug: &str, name: &str) -> SeriesInfo {
        let id = format!("protocol.{slug}.{}", self.id);
        let row = SeriesInfo::of_market(id, self.name(name), super::GROUP, Unit::Usd);
        self.of(slug, row)
    }
}

pub(super) fn measure(id: &str) -> Option<&'static Measure> {
    MEASURES.iter().find(|measure| measure.id == id)
}

/// Those of the coins in the table.
pub(super) fn series() -> Vec<SeriesInfo> {
    let mut rows = Vec::new();
    for coin in coins::all() {
        let Some(llama) = &coin.llama else { continue };
        let Some(slug) = &llama.fees else { continue };
        for measure in &MEASURES {
            if llama.without.iter().any(|without| without == measure.id) {
                continue;
            }
            let name = measure.name(coin.name());
            let row = SeriesInfo::of_asset(&coin.coin, measure.id, name, super::GROUP, Unit::Usd);
            rows.push(measure.of(slug, row));
        }
    }
    rows
}

/// Dollars of one day by chain and by product.
type ByChain = HashMap<String, HashMap<String, Option<f64>>>;

#[derive(Deserialize)]
struct Summary {
    #[serde(default)]
    name: Option<String>,
    #[serde(default, rename = "totalDataChart")]
    days: Vec<(f64, Option<f64>)>,
    #[serde(default, rename = "totalDataChartBreakdown")]
    breakdown: Vec<(f64, ByChain)>,
}

/// By product where there are several, else by chain.
fn parts(day: ByChain) -> Vec<Part> {
    let mut products: BTreeMap<String, f64> = BTreeMap::new();
    let mut chains: BTreeMap<String, f64> = BTreeMap::new();
    for (chain, versions) in day {
        for (product, usd) in versions {
            let usd = usd.unwrap_or(0.0);
            *products.entry(product).or_default() += usd;
            *chains.entry(chain.clone()).or_default() += usd;
        }
    }
    let shared = |sums: BTreeMap<String, f64>| {
        let sums = sums.into_iter().filter(|(_, usd)| *usd > 0.0);
        let parts = sums.map(|(name, value)| Part { name, value });
        Some(parts.collect::<Vec<_>>()).filter(|parts| parts.len() > 1)
    };
    shared(products)
        .or_else(|| shared(chains))
        .unwrap_or_default()
}

fn project(summary: Summary, measure: &Measure, slug: &str) -> Points {
    let ms = |seconds: f64| (seconds * 1000.0) as i64;
    let days = summary.days.into_iter();
    let days = days.filter_map(|(time, usd)| Some((ms(time), usd?)));
    let points = Points::new(Step::Day, Shape::Flow, days);
    let last = points.history().last().map(|point| point.0);
    let mut breakdown = summary.breakdown.into_iter().rev();
    let day = breakdown.find(|(time, _)| Some(ms(*time)) == last);
    Points {
        parts: day.map(|(_, day)| parts(day)).unwrap_or_default(),
        url: Some(format!("https://defillama.com/protocol/{slug}")),
        name: summary.name.map(|name| measure.name(&name)),
        ..points
    }
}

pub(super) async fn load(
    defillama: &DefiLlamaService,
    measure: &'static Measure,
    slug: &str,
) -> Result<Loaded, SeriesError> {
    let owned = slug.to_string();
    let points = defillama
        .read(
            Host::Api,
            &["summary", "fees", slug],
            &[("dataType", measure.data_type)],
            move |summary| project(summary, measure, &owned),
        )
        .await?;
    Ok(Loaded::one("", points))
}
