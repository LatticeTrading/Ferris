//! alternative.me's Crypto Fear & Greed Index, from [`crate::fear_greed`].

use async_trait::async_trait;

use crate::{
    fear_greed::{FearGreedError, FearGreedService},
    series::{
        Context, Deps, Fact, Loaded, Points, Provider, Rate, Refresh, SeriesError, SeriesInfo,
        Shape, Source, Step, Unit,
    },
};

const ID: &str = "market.fear-greed";

pub struct FearGreed(FearGreedService);

impl FearGreed {
    pub fn new(deps: &Deps) -> Self {
        Self(deps.fear_greed.clone())
    }
}

#[async_trait]
impl Provider for FearGreed {
    fn source(&self) -> Source {
        Source {
            id: "alternative.me",
            name: "alternative.me",
            url: "https://alternative.me/crypto/fear-and-greed-index/",
            credit: "Data: alternative.me",
            rate: Rate::Elsewhere,
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        vec![SeriesInfo {
            baseline: Some(50.0),
            note: Some("0 is extreme fear, 100 extreme greed. One value a day.".into()),
            ..SeriesInfo::of_market(ID, "Crypto Fear & Greed Index", "Sentiment", Unit::Index)
        }]
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::AT_HAND
    }

    async fn load(&self, _: &str, _: &Context) -> Result<Loaded, SeriesError> {
        let index = self.0.index().await?;
        let readings = &index.data.readings;
        let history = readings
            .iter()
            .map(|r| (r.timestamp as i64, r.value.into()));
        let points = Points {
            // Published once, when its day begins.
            partial: false,
            facts: vec![Fact {
                label: "Reading".into(),
                value: index.data.latest().classification.clone(),
            }],
            ..Points::new(Step::Day, Shape::Level, history)
        };
        Ok(Loaded {
            fetched_at: Some(index.fetched_at),
            stale: index.stale,
            ..Loaded::one(ID, points)
        })
    }
}

impl From<FearGreedError> for SeriesError {
    fn from(error: FearGreedError) -> Self {
        let message = error.to_string();
        match error {
            FearGreedError::RateLimited { retry_after } => Self::RateLimited {
                source_name: "alternative.me".into(),
                retry_after,
            },
            FearGreedError::Validation(_) => Self::Validation(message),
            FearGreedError::UpstreamRequest(_) => Self::UpstreamRequest(message),
            FearGreedError::UpstreamData(_) => Self::UpstreamData(message),
            FearGreedError::Internal(_) => Self::Internal(message),
        }
    }
}
