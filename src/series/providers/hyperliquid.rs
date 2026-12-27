//! What Ferris itself recorded of Hyperliquid, from [`crate::hyperliquid`]. It
//! begins with the day the recorder did.

use async_trait::async_trait;

use crate::{
    hyperliquid::network::record::{self, Day},
    proxy_cache::now_ms,
    recorder::{Recorder, DAY},
    series::{
        Context, Deps, Loaded, Points, Provider, Rate, Refresh, SeriesError, SeriesInfo, Shape,
        Source, Step, Unit,
    },
};

const GROUP: &str = "Hyperliquid";
const NETWORK: &str = "network";
const FUND: &str = "assistance-fund";
const STAKED: &str = "staked";

pub struct Hyperliquid(Recorder);

impl Hyperliquid {
    pub fn new(deps: &Deps) -> Self {
        Self(deps.recorder.clone())
    }

    async fn network(&self) -> Result<Loaded, SeriesError> {
        let days = record::days(&self.0).await?;
        let points = |value: fn(&Day) -> Option<f64>| {
            let history = days.iter().filter_map(|day| Some((day.time, value(day)?)));
            Points {
                // Read once, when its day begins.
                partial: false,
                ..Points::new(Step::Day, Shape::Level, history)
            }
        };
        let is_old = |day: &Day| day.time <= now_ms() as i64 - 2 * DAY;
        Ok(Loaded {
            series: [
                (FUND.into(), points(|day| day.fund_hype)),
                (STAKED.into(), points(|day| day.staked_hype)),
            ]
            .into(),
            fetched_at: None,
            stale: days.last().is_none_or(is_old),
        })
    }
}

fn of_hype(measure: &str, name: &str, note: &str) -> SeriesInfo {
    SeriesInfo {
        note: Some(note.into()),
        dataset: NETWORK.into(),
        key: measure.into(),
        ..SeriesInfo::of_asset("HYPE", measure, name, GROUP, Unit::Coins)
    }
}

#[async_trait]
impl Provider for Hyperliquid {
    fn source(&self) -> Source {
        Source {
            id: "hyperliquid",
            name: "Hyperliquid",
            url: "https://app.hyperliquid.xyz",
            credit: "Data: Hyperliquid",
            rate: Rate::Elsewhere,
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        if !self.0.is_on() {
            return Vec::new();
        }
        vec![
            of_hype(
                FUND,
                "HYPE held by the Assistance Fund",
                "Bought with the trading fees. Recorded once a day since Ferris began to.",
            ),
            of_hype(
                STAKED,
                "HYPE staked",
                "With all validators. Recorded once a day since Ferris began to.",
            ),
        ]
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::AT_HAND
    }

    async fn load(&self, dataset: &str, _: &Context) -> Result<Loaded, SeriesError> {
        match dataset {
            NETWORK => self.network().await,
            _ => Err(SeriesError::NotFound(dataset.into())),
        }
    }
}
