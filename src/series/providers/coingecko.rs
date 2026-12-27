//! CoinGecko's free API: `GET /coins/{id}/market_chart` on
//! https://api.coingecko.com/api/v3, no key, 365 days at most.
//!
//! It refuses the third or fourth of a few quick requests, so they are spread
//! out: one waits up to 15 seconds for each that is before it. Its terms ask
//! for "Data provided by CoinGecko" with a link beside the data.

use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;

use crate::{
    coins,
    series::{
        Context, Deps, Loaded, Point, Points, Provider, Rate, Refresh, SeriesError, SeriesInfo,
        Shape, Source, Step, Unit,
    },
};

/// The most the free plan gives.
const DAYS: &str = "365";

pub struct CoinGecko {
    base_url: reqwest::Url,
}

impl CoinGecko {
    pub fn new(deps: &Deps) -> Result<Self, SeriesError> {
        Ok(Self {
            base_url: deps.base_url("COINGECKO_BASE_URL", "https://api.coingecko.com/api/v3")?,
        })
    }

    fn url(&self, segments: &[&str], query: &[(&str, &str)]) -> reqwest::Url {
        let mut url = self.base_url.clone();
        url.path_segments_mut()
            .expect("checked at the start")
            .pop_if_empty()
            .extend(segments);
        url.query_pairs_mut().extend_pairs(query);
        url
    }

    /// Market caps at each midnight, and now.
    async fn market_cap(&self, id: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        #[derive(Deserialize)]
        struct Chart {
            market_caps: Vec<(f64, Option<f64>)>,
        }
        let query = [
            ("vs_currency", "usd"),
            ("days", DAYS),
            ("interval", "daily"),
        ];
        let url = self.url(&["coins", id, "market_chart"], &query);
        let chart: Chart = ctx.json(url).await?;
        let caps = chart.market_caps.into_iter();
        // It writes 0 for a supply it does not know.
        let known =
            caps.filter_map(|(time, usd)| Some((time as i64, usd.filter(|usd| *usd > 0.0)?)));
        let points = Points {
            url: Some(format!("https://www.coingecko.com/en/coins/{id}")),
            ..Points::new(Step::Day, Shape::Level, known.collect::<Vec<Point>>())
        };
        Ok(Loaded::one("", points))
    }
}

#[async_trait]
impl Provider for CoinGecko {
    fn source(&self) -> Source {
        Source {
            id: "coingecko",
            name: "CoinGecko",
            url: "https://www.coingecko.com",
            credit: "Data provided by CoinGecko",
            rate: Rate::Paced(4),
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        let coins = coins::all().iter();
        let caps = coins.filter_map(|coin| {
            let id = coin.gecko_id.as_deref()?;
            Some(SeriesInfo {
                dataset: format!("cap/{id}"),
                key: String::new(),
                note: Some("One year, the most the source gives.".into()),
                ..SeriesInfo::of_asset(
                    &coin.coin,
                    "market-cap",
                    format!("{} market cap", coin.name()),
                    "Market cap",
                    Unit::Usd,
                )
            })
        });
        caps.collect()
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::daily(Duration::from_secs(12 * 3600))
    }

    async fn load(&self, dataset: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        match dataset.split_once('/') {
            Some(("cap", id)) => self.market_cap(id, ctx).await,
            _ => Err(SeriesError::NotFound(dataset.into())),
        }
    }

    /// They queue for their turn, not for each other.
    fn at_once(&self) -> usize {
        16
    }
}
