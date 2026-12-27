//! How many of an exchange's coins are above their average, and how many rose,
//! from the daily closes in the recorder's database ([`crate::breadth`]).

use std::time::Duration;

use async_trait::async_trait;

use crate::{
    breadth::{is_behind, Coins, Measure, EXCHANGES},
    market_history::about,
    proxy_cache::now_ms,
    recorder::Recorder,
    series::{
        off_the_workers, Context, Deps, Fact, Loaded, Points, Provider, Rate, Refresh, SeriesError,
        SeriesInfo, Shape, Source, Step, Unit,
    },
};

const GROUP: &str = "Market breadth";
const MEASURES: [(&str, Measure, &str, &str); 3] = [
    (
        "above-50d",
        Measure::Above(50),
        "coins above their 50-day average",
        "Share of its coins that closed above the average of their last 50 daily closes.",
    ),
    (
        "above-200d",
        Measure::Above(200),
        "coins above their 200-day average",
        "Share of its coins that closed above the average of their last 200 daily closes.",
    ),
    (
        "up",
        Measure::Up,
        "coins that rose",
        "Share of its coins that closed higher than the day before.",
    ),
];
const SURVIVORS: &str = "Coins listed today; those delisted before recording began are missing, \
                         which makes old values look too good.";

pub struct Breadth {
    recorder: Recorder,
    is_off: fn(&str) -> bool,
}

impl Breadth {
    pub fn new(deps: &Deps) -> Self {
        Self {
            recorder: deps.recorder.clone(),
            is_off: deps.config.is_off,
        }
    }
}

#[async_trait]
impl Provider for Breadth {
    fn source(&self) -> Source {
        Source {
            id: "ferris",
            name: "Lattice",
            url: "https://latticeterminal.com",
            credit: "Data: Lattice",
            rate: Rate::Elsewhere,
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        if !self.recorder.is_on() {
            return Vec::new();
        }
        let exchanges = EXCHANGES.iter().filter(|exchange| !(self.is_off)(exchange));
        exchanges
            .flat_map(|exchange| {
                MEASURES.map(|(id, _, name, note)| SeriesInfo {
                    dataset: exchange.to_string(),
                    key: id.into(),
                    // More than half of the coins.
                    baseline: Some(0.5),
                    note: Some(format!("{note} {SURVIVORS}")),
                    ..SeriesInfo::of_market(
                        format!("market.breadth-{id}.{exchange}"),
                        format!("{}, {name}", about(exchange).0),
                        GROUP,
                        Unit::Percent,
                    )
                })
            })
            .collect()
    }

    /// Closes come in once a day, and while they are loaded for the first time.
    fn refresh(&self, _: &str) -> Refresh {
        Refresh::daily(Duration::from_secs(300))
    }

    async fn load(&self, exchange: &str, _: &Context) -> Result<Loaded, SeriesError> {
        let coins = Coins::read(&self.recorder, exchange).await?;
        let shares =
            off_the_workers(move || MEASURES.map(|(id, measure, ..)| (id, coins.share(measure))))
                .await?;
        // A rise takes two closes. Without any, not one market is loaded yet.
        let [.., (_, up)] = &shares;
        if up.history.is_empty() {
            return Err(SeriesError::Loading(format!("daily closes of {exchange}")));
        }
        let stale = is_behind(up, now_ms() as i64);
        let series = shares
            .into_iter()
            .filter(|(_, share)| !share.history.is_empty());
        let series = series.map(|(id, share)| {
            let coins = Fact {
                label: "Coins counted".into(),
                value: share.coins.to_string(),
            };
            let points = Points {
                facts: vec![coins],
                ..Points::new(Step::Day, Shape::Level, share.history)
            };
            (id.into(), points)
        });
        Ok(Loaded {
            series: series.collect(),
            stale,
            ..Loaded::default()
        })
    }
}
