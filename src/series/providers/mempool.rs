//! Bitcoin's network, from [`crate::mempool_space`]. The series belong to BTC,
//! so they follow a chart that is linked to it.

use async_trait::async_trait;

use crate::{
    mempool_space::{MempoolSpaceError, MempoolSpaceService, Period},
    proxy_cache::now_ms,
    recorder::DAY,
    series::{
        Context, Deps, Loaded, Point, Points, Provider, Rate, Refresh, SeriesError, SeriesInfo,
        Shape, Source, Step, Unit,
    },
};

const GROUP: &str = "Bitcoin network";
const SATS: f64 = 1e8;

pub struct Mempool(MempoolSpaceService);

impl Mempool {
    pub fn new(deps: &Deps) -> Self {
        Self(deps.mempool_space.clone())
    }
}

/// A difficulty holds until the next one, so every day has one that is known.
/// `set` is oldest first.
fn each_day(set: &[Point], today: i64) -> Vec<Point> {
    let mut days = Vec::new();
    for (at, (time, difficulty)) in set.iter().enumerate() {
        let next = set.get(at + 1).map_or(today + 1, |next| next.0 / DAY);
        // A day it changes in ends with the new one.
        days.extend((time / DAY..next).map(|day| (day * DAY, *difficulty)));
    }
    days
}

#[async_trait]
impl Provider for Mempool {
    fn source(&self) -> Source {
        Source {
            id: "mempool.space",
            name: "mempool.space",
            url: "https://mempool.space",
            credit: "Data: mempool.space",
            rate: Rate::Elsewhere,
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        let row = |measure: &str, name: &str, unit, dataset: &str| SeriesInfo {
            dataset: dataset.into(),
            key: measure.into(),
            ..SeriesInfo::of_asset("BTC", measure, name, GROUP, unit)
        };
        let per_block = "The mean of a day's blocks.";
        vec![
            SeriesInfo {
                note: Some("Estimated from the blocks found that day.".into()),
                ..row("hashrate", "Bitcoin hashrate", Unit::Hashrate, "hashrate")
            },
            SeriesInfo {
                note: Some("Changes every 2,016 blocks, about two weeks.".into()),
                ..row("difficulty", "Bitcoin difficulty", Unit::Count, "hashrate")
            },
            SeriesInfo {
                note: Some(format!("{per_block} New coins and fees together.")),
                ..row(
                    "block-reward",
                    "Bitcoin miners' reward per block",
                    Unit::Coins,
                    "rewards",
                )
            },
            SeriesInfo {
                note: Some(per_block.into()),
                ..row("block-fees", "Bitcoin fees per block", Unit::Coins, "fees")
            },
        ]
    }

    /// All of it comes in one reply each time, and it moves by the day.
    fn refresh(&self, _: &str) -> Refresh {
        Refresh::daily(std::time::Duration::from_secs(3600))
    }

    async fn load(&self, dataset: &str, _: &Context) -> Result<Loaded, SeriesError> {
        let points = |history: Vec<Point>| Points::new(Step::Day, Shape::Level, history);
        let whole = |url: &str, points: Points| Points {
            url: Some(format!("https://mempool.space/graphs/mining/{url}")),
            ..points
        };
        let coins = |(time, sats): (u64, f64)| (time as i64, sats / SATS);
        let (series, fetched_at, stale) = match dataset {
            "hashrate" => {
                let past = self.0.hashrate(Period::All).await?;
                let hashrates = past.data.hashrates.iter();
                let hashrates = hashrates.map(|(time, rate)| (*time as i64, *rate));
                let set: Vec<_> = past.data.difficulties().collect();
                let difficulty = each_day(&set, now_ms() as i64 / DAY);
                let url = "hashrate-difficulty";
                (
                    vec![
                        ("hashrate", whole(url, points(hashrates.collect()))),
                        ("difficulty", whole(url, points(difficulty))),
                    ],
                    past.fetched_at,
                    past.stale,
                )
            }
            "rewards" => {
                let past = self.0.block_rewards(Period::All).await?;
                let history = past
                    .data
                    .points
                    .iter()
                    .map(|p| (p.timestamp, p.avg_rewards));
                let history = points(history.map(coins).collect());
                let series = vec![("block-reward", whole("block-rewards", history))];
                (series, past.fetched_at, past.stale)
            }
            "fees" => {
                let past = self.0.block_fees(Period::All).await?;
                let history = past.data.points.iter().map(|p| (p.timestamp, p.avg_fees));
                let history = points(history.map(coins).collect());
                let series = vec![("block-fees", whole("block-fees", history))];
                (series, past.fetched_at, past.stale)
            }
            _ => return Err(SeriesError::NotFound(dataset.into())),
        };
        let series = series.into_iter().map(|(key, points)| (key.into(), points));
        Ok(Loaded {
            series: series.collect(),
            fetched_at: Some(fetched_at),
            stale,
        })
    }
}

impl From<MempoolSpaceError> for SeriesError {
    fn from(error: MempoolSpaceError) -> Self {
        let message = error.to_string();
        match error {
            MempoolSpaceError::RateLimited { retry_after } => Self::RateLimited {
                source_name: "mempool.space".into(),
                retry_after,
            },
            MempoolSpaceError::PoolNotFound(_) => Self::NotFound(message),
            MempoolSpaceError::Validation(_) => Self::Validation(message),
            MempoolSpaceError::UpstreamRequest(_) => Self::UpstreamRequest(message),
            MempoolSpaceError::UpstreamData(_) => Self::UpstreamData(message),
            MempoolSpaceError::Internal(_) => Self::Internal(message),
        }
    }
}

#[test]
fn a_difficulty_holds_until_the_day_of_the_next() {
    let set = [(DAY + 5, 1.0), (4 * DAY + 5, 2.0)];
    let days = [
        (DAY, 1.0),
        (2 * DAY, 1.0),
        (3 * DAY, 1.0),
        (4 * DAY, 2.0),
        (5 * DAY, 2.0),
    ];
    assert_eq!(each_day(&set, 5), days);
}
