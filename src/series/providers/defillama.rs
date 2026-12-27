//! DefiLlama. Every request goes through [`crate::defillama`], whose budget is
//! the only one for it.
//!
//! `protocol.{slug}.…` takes any of its thousands of slugs, so those series are
//! found by a search and not listed. A slug may have dots: `pump.fun`.
//!
//! A dataset is named `{kind}/{what}`. One file per kind beyond value locked.

use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::Mutex;

use crate::{
    coins,
    defillama::{DefiLlamaError, DefiLlamaService},
    series::{
        Context, Deps, Loaded, Part, Points, Provider, Rate, Refresh, SeriesError, SeriesInfo,
        Shape, Source, Step, Unit,
    },
};

mod activity;
mod fees;
mod open_interest;
mod search;
mod stablecoins;

const GROUP: &str = "Protocols";

pub struct DefiLlama {
    service: DefiLlamaService,
    lists: search::Lists,
    venues: open_interest::Venues,
    /// Held while one of the two largest replies is read.
    large: Mutex<()>,
}

impl DefiLlama {
    pub fn new(deps: &Deps) -> Self {
        Self {
            service: deps.defillama.clone(),
            lists: search::Lists::default(),
            venues: open_interest::Venues::default(),
            large: Mutex::default(),
        }
    }

    async fn tvl(&self, slug: &str) -> Result<Loaded, SeriesError> {
        let protocol = self.service.protocol(slug).await?;
        let data = &protocol.data;
        let history = data.history.iter().map(|(time, usd)| (*time as i64, *usd));
        let points = Points {
            parts: data
                .chain_tvls
                .iter()
                .map(|(chain, usd)| Part {
                    name: chain.clone(),
                    value: *usd,
                })
                .collect(),
            url: Some(format!("https://defillama.com/protocol/{slug}")),
            name: Some(tvl_name(&data.info.name)),
            ..Points::new(Step::Day, Shape::Level, history)
        };
        Ok(Loaded {
            fetched_at: Some(protocol.fetched_at),
            stale: protocol.stale,
            ..Loaded::one("", points)
        })
    }
}

fn tvl_name(protocol: &str) -> String {
    format!("{protocol} value locked")
}

fn tvl(slug: &str, name: &str) -> SeriesInfo {
    SeriesInfo {
        dataset: format!("tvl/{slug}"),
        key: String::new(),
        ..SeriesInfo::of_market(
            format!("protocol.{slug}.tvl"),
            tvl_name(name),
            GROUP,
            Unit::Usd,
        )
    }
}

#[async_trait]
impl Provider for DefiLlama {
    fn source(&self) -> Source {
        Source {
            id: "defillama",
            name: "DefiLlama",
            url: "https://defillama.com",
            credit: "Data: DefiLlama",
            rate: Rate::Elsewhere,
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        let mut rows = stablecoins::series();
        rows.extend(activity::series());
        rows.extend(fees::series());
        rows.extend(self.venues.series());
        rows
    }

    async fn search(&self, words: &[&str]) -> Result<Vec<SeriesInfo>, SeriesError> {
        self.lists.find(&self.service, words).await
    }

    async fn find(&self, id: &str) -> Result<Option<SeriesInfo>, SeriesError> {
        if let Some(venue) = open_interest::find(id) {
            return Ok(Some(venue));
        }
        let named = id.strip_prefix("protocol.");
        let Some((slug, what)) = named.and_then(|named| named.rsplit_once('.')) else {
            return Ok(None);
        };
        let measure = fees::measure(what);
        if what != "tvl" && measure.is_none() {
            return Ok(None);
        }
        let list = self.service.index().await?;
        // A chain is on no list of protocols, but some coin's fees are its.
        let is_chain = |coin: &coins::Coin| {
            let fees = coin.llama.as_ref().and_then(|llama| llama.fees.as_deref());
            fees == Some(slug)
        };
        let is_known = list.data.slugs.contains(slug)
            || (measure.is_some() && coins::all().iter().any(is_chain));
        // A parent such as `aave` has no row. Its reply names it.
        let row = list.data.rows.iter().find(|row| row.slug == slug);
        let name = row.map_or(slug, |row| &row.name);
        Ok(is_known.then(|| match measure {
            Some(measure) => measure.of_protocol(slug, name),
            None => tvl(slug, name),
        }))
    }

    fn refresh(&self, dataset: &str) -> Refresh {
        match dataset.split_once('/') {
            // From the service's own cache.
            Some(("tvl", _)) => Refresh::AT_HAND,
            Some(("activity", _)) => Refresh::daily(Duration::from_secs(6 * 3600)),
            _ => Refresh::daily(Duration::from_secs(3600)),
        }
    }

    /// The two `activity` datasets are minutes of reading, one after the other,
    /// and each holds its place meanwhile. So there is room for them, for two
    /// small ones beside them, and one of those is never a refresh nobody waits
    /// for.
    fn at_once(&self) -> usize {
        4
    }

    async fn load(&self, dataset: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        match dataset.split_once('/') {
            _ if dataset == open_interest::DATASET => self.venues.load(&self.service, ctx).await,
            Some(("tvl", slug)) => self.tvl(slug).await,
            Some(("activity", section)) => {
                let _one_at_a_time = self.large.lock().await;
                activity::load(&self.service, section).await
            }
            Some(("stablecoins", which)) => stablecoins::load(&self.service, which).await,
            Some((what, slug)) => match fees::measure(what) {
                Some(measure) => fees::load(&self.service, measure, slug).await,
                None => Err(SeriesError::NotFound(dataset.into())),
            },
            None => Err(SeriesError::NotFound(dataset.into())),
        }
    }
}

impl From<DefiLlamaError> for SeriesError {
    fn from(error: DefiLlamaError) -> Self {
        let message = error.to_string();
        match error {
            DefiLlamaError::RateLimited { retry_after } => Self::RateLimited {
                source_name: "DefiLlama".into(),
                retry_after,
            },
            DefiLlamaError::ProtocolNotFound(slug) => Self::NotFound(slug),
            DefiLlamaError::Validation(_) => Self::Validation(message),
            DefiLlamaError::UpstreamRequest(_) => Self::UpstreamRequest(message),
            DefiLlamaError::UpstreamData(_) => Self::UpstreamData(message),
            DefiLlamaError::SourceOff | DefiLlamaError::Internal(_) => Self::Internal(message),
        }
    }
}
