//! What Ferris itself recorded of Hyperliquid, from [`crate::hyperliquid`]. It
//! begins with the day the recorder did, the apps' volumes 30 days before.
//!
//! `hyperliquid.app.{id}.volume` is one of 180 series, so those are found by a
//! search and not listed.

use async_trait::async_trait;

use crate::{
    hyperliquid::{
        apps::{self, KnownApp},
        network::record::{self, Day},
    },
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

fn volume(app: &KnownApp) -> SeriesInfo {
    let id = format!("hyperliquid.app.{}.volume", app.id);
    SeriesInfo {
        shape: Shape::Flow,
        note: Some("What was traded through the app's builder code, two days late.".into()),
        dataset: format!("app/{}", app.id),
        key: String::new(),
        ..SeriesInfo::of_market(
            id,
            format!("{} volume on Hyperliquid", app.name),
            GROUP,
            Unit::Usd,
        )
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

    /// The apps by name, the largest first.
    async fn search(&self, words: &[&str]) -> Result<Vec<SeriesInfo>, SeriesError> {
        if !self.0.is_on() {
            return Ok(Vec::new());
        }
        let traded = apps::read::traded(&self.0).await?;
        let apps = apps::known().iter().filter(|app| traded.contains(&app.id));
        let finds = |series: &SeriesInfo| {
            let name = series.name.to_lowercase();
            let mut words = words.iter();
            words.all(|word| name.contains(word) || series.id.contains(word))
        };
        Ok(apps.map(volume).filter(finds).collect())
    }

    async fn find(&self, id: &str) -> Result<Option<SeriesInfo>, SeriesError> {
        let named = id.strip_prefix("hyperliquid.app.");
        let named = named.and_then(|named| named.strip_suffix(".volume"));
        let app = apps::known().iter().find(|app| Some(&*app.id) == named);
        Ok(app.filter(|_| self.0.is_on()).map(volume))
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::AT_HAND
    }

    async fn load(&self, dataset: &str, _: &Context) -> Result<Loaded, SeriesError> {
        match dataset.split_once('/') {
            None if dataset == NETWORK => self.network().await,
            Some(("app", id)) => {
                let days = apps::read::volumes(&self.0, id).await?;
                let points = Points::new(Step::Day, Shape::Flow, days);
                Ok(Loaded::one("", points))
            }
            _ => Err(SeriesError::NotFound(dataset.into())),
        }
    }
}
