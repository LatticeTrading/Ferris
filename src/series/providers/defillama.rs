//! DefiLlama. Every request goes through [`crate::defillama`], whose budget is
//! the only one for it.
//!
//! `protocol.{slug}.…` takes any of its thousands of slugs, so those series are
//! found by a search and not listed. A slug may have dots: `pump.fun`.
//!
//! A dataset is named `{kind}/{what}`. One file per kind beyond value locked.

use std::time::Duration;

use async_trait::async_trait;

use crate::{
    defillama::{DefiLlamaError, DefiLlamaService},
    series::{
        Context, Deps, Loaded, Part, Points, Provider, Rate, Refresh, SeriesError, SeriesInfo,
        Shape, Source, Step, Unit,
    },
};

mod stablecoins;

pub struct DefiLlama(DefiLlamaService);

impl DefiLlama {
    pub fn new(deps: &Deps) -> Self {
        Self(deps.defillama.clone())
    }

    async fn tvl(&self, slug: &str) -> Result<Loaded, SeriesError> {
        let protocol = self.0.protocol(slug).await?;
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
            "Protocols",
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
        stablecoins::series()
    }

    /// By name, slug or token, largest value locked first.
    async fn search(&self, words: &[&str]) -> Result<Vec<SeriesInfo>, SeriesError> {
        let list = self.0.index().await?;
        let finds = |series: &SeriesInfo, symbol: Option<&str>| {
            let texts = [
                series.name.to_lowercase(),
                series.id.clone(),
                symbol.unwrap_or_default().to_lowercase(),
            ];
            words
                .iter()
                .all(|word| texts.iter().any(|text| text.contains(word)))
        };
        let with_tvl = list.data.rows.iter().filter(|row| row.tvl.is_some());
        let found = with_tvl.filter_map(|row| {
            let series = tvl(&row.slug, &row.name);
            finds(&series, row.symbol.as_deref()).then_some(series)
        });
        Ok(found.collect())
    }

    async fn find(&self, id: &str) -> Result<Option<SeriesInfo>, SeriesError> {
        let named = id.strip_prefix("protocol.");
        let Some((slug, "tvl")) = named.and_then(|named| named.rsplit_once('.')) else {
            return Ok(None);
        };
        let list = self.0.index().await?;
        // A parent such as `aave` has no row. Its reply names it.
        let row = list.data.rows.iter().find(|row| row.slug == slug);
        let name = row.map_or(slug, |row| &row.name);
        let is_known = list.data.slugs.contains(slug);
        Ok(is_known.then(|| tvl(slug, name)))
    }

    fn refresh(&self, dataset: &str) -> Refresh {
        match dataset.split_once('/') {
            // From the service's own cache.
            Some(("tvl", _)) => Refresh::AT_HAND,
            _ => Refresh::daily(Duration::from_secs(3600)),
        }
    }

    async fn load(&self, dataset: &str, _: &Context) -> Result<Loaded, SeriesError> {
        match dataset.split_once('/') {
            Some(("tvl", slug)) => self.tvl(slug).await,
            Some(("stablecoins", which)) => stablecoins::load(&self.0, which).await,
            _ => Err(SeriesError::NotFound(dataset.into())),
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
