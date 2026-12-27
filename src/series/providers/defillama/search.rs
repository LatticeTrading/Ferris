//! Finds protocols by words. DefiLlama's list of protocols does not say which
//! of them earn something, so its overviews of fees are kept beside it.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use serde::Deserialize;

use super::{fees, tvl};
use crate::{
    defillama::{loose_f64, DefiLlamaService, Host, ProtocolIndex},
    proxy_cache::{self, Downloads, Policy},
    series::{SeriesError, SeriesInfo},
};

const POLICY: Policy = Policy {
    source: "DefiLlama's overviews",
    ttl: Duration::from_secs(6 * 3600),
    failure_backoff: Duration::from_secs(60),
    max_stale: Duration::from_secs(48 * 3600),
};

/// Which of [`fees::MEASURES`] a slug has.
type Earns = HashMap<String, [bool; fees::MEASURES.len()]>;

pub(super) struct Lists {
    earns: Arc<proxy_cache::Slot<Earns, SeriesError>>,
    downloads: Downloads,
}

impl Default for Lists {
    fn default() -> Self {
        Self {
            earns: Arc::default(),
            downloads: Downloads::new(1, Duration::from_secs(30)),
        }
    }
}

#[derive(Deserialize)]
struct Overview {
    protocols: Vec<Earner>,
}

#[derive(Deserialize)]
struct Earner {
    slug: String,
    #[serde(default, rename = "totalAllTime", deserialize_with = "loose_f64")]
    total: Option<f64>,
}

async fn read(defillama: DefiLlamaService) -> Result<Earns, SeriesError> {
    let mut earns = Earns::new();
    for (at, measure) in fees::MEASURES.iter().enumerate() {
        let query = [
            ("dataType", measure.data_type),
            ("excludeTotalDataChart", "true"),
            ("excludeTotalDataChartBreakdown", "true"),
        ];
        let slugs = defillama.read(
            Host::Api,
            &["overview", "fees"],
            &query,
            |overview: Overview| {
                let rows = overview.protocols.into_iter();
                let earning = rows.filter(|row| row.total.is_some_and(|total| total != 0.0));
                earning.map(|row| row.slug).collect::<Vec<_>>()
            },
        );
        for slug in slugs.await? {
            earns.entry(slug.to_lowercase()).or_default()[at] = true;
        }
    }
    Ok(earns)
}

/// `Aave` for the parent `aave`, which only its own reply names.
fn capitalized(slug: &str) -> String {
    let mut words = Vec::new();
    for word in slug.split('-') {
        let mut letters = word.chars();
        let first = letters.next().into_iter().flat_map(char::to_uppercase);
        words.push(first.chain(letters).collect::<String>());
    }
    words.join(" ")
}

struct Found<'a> {
    slug: &'a str,
    name: String,
    symbol: &'a str,
    has_tvl: bool,
    earns: [bool; fees::MEASURES.len()],
}

/// Every protocol, the one with the most value locked first, and each parent
/// before its first product.
fn protocols<'a>(index: &'a ProtocolIndex, earns: &Earns) -> Vec<Found<'a>> {
    let of = |slug: &str| earns.get(slug).copied().unwrap_or_default();
    let mut parents: HashMap<&str, (bool, [bool; fees::MEASURES.len()])> = HashMap::new();
    for row in &index.rows {
        if let Some(parent) = &row.parent_slug {
            let (has_tvl, earns) = parents.entry(parent).or_default();
            *has_tvl |= row.tvl.is_some();
            for (all, one) in earns.iter_mut().zip(of(&row.slug)) {
                *all |= one;
            }
        }
    }
    let mut seen = HashSet::new();
    let mut found = Vec::with_capacity(index.rows.len() + parents.len());
    for row in &index.rows {
        let symbol = row.symbol.as_deref().unwrap_or_default();
        if let Some(parent) = row.parent_slug.as_deref().filter(|slug| seen.insert(*slug)) {
            let (has_tvl, earns) = parents[parent];
            found.push(Found {
                slug: parent,
                name: capitalized(parent),
                symbol,
                has_tvl,
                earns,
            });
        }
        if seen.insert(&row.slug) {
            found.push(Found {
                slug: &row.slug,
                name: row.name.clone(),
                symbol,
                has_tvl: row.tvl.is_some(),
                earns: of(&row.slug),
            });
        }
    }
    found
}

impl Lists {
    /// The series of the protocols that `words` find by name, slug, token or
    /// measure.
    pub async fn find(
        &self,
        defillama: &DefiLlamaService,
        words: &[&str],
    ) -> Result<Vec<SeriesInfo>, SeriesError> {
        let earns = proxy_cache::read(&self.earns, &self.downloads, POLICY, "fees", || {
            read(defillama.clone())
        });
        // Without the overviews there is still value locked.
        let earns = async { tokio::time::timeout(Duration::from_secs(4), earns).await };
        let (index, earns) = tokio::join!(defillama.index(), earns);
        let earns = match earns {
            Ok(Ok(snapshot)) => snapshot.data,
            _ => Arc::default(),
        };
        let index = index?;
        let mut rows = Vec::new();
        for protocol in protocols(&index.data, &earns) {
            let texts = [
                protocol.name.to_lowercase(),
                protocol.slug.to_string(),
                protocol.symbol.to_lowercase(),
            ];
            let left: Vec<&str> = words
                .iter()
                .copied()
                .filter(|word| !texts.iter().any(|text| text.contains(word)))
                .collect();
            // "revenue" alone is no protocol.
            if left.len() == words.len() {
                continue;
            }
            let says = |series: &SeriesInfo| {
                let name = series.name.to_lowercase();
                let said = |word: &&str| name.contains(*word) || series.id.contains(*word);
                left.iter().all(said)
            };
            let value = protocol.has_tvl.then(|| tvl(protocol.slug, &protocol.name));
            let earned = fees::MEASURES.iter().zip(protocol.earns);
            let earned = earned
                .filter(|(_, has)| *has)
                .map(|(measure, _)| measure.of_protocol(protocol.slug, &protocol.name));
            rows.extend(value.into_iter().chain(earned).filter(says));
        }
        Ok(rows)
    }
}
