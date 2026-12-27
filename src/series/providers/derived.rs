//! Series computed from those of several sources. Each names its `inputs`, and
//! none reads another one of this file.

use async_trait::async_trait;

use crate::series::{
    Context, Fact, Loaded, Part, Point, Points, Provider, Rate, Refresh, SeriesError, SeriesInfo,
    Shape, Source, Step, Unit,
};

const NET_LIQUIDITY: &str = "us.net-liquidity";
const FED_ASSETS: &str = "us.fed-assets";
const TREASURY_ACCOUNT: &str = "us.treasury-account";
const REVERSE_REPO: &str = "us.reverse-repo";

pub struct Derived;

/// The last of `history` at or before `time`.
fn known_at(history: &[Point], time: i64) -> Option<f64> {
    let after = history.partition_point(|point| point.0 <= time);
    Some(history.get(after.checked_sub(1)?)?.1)
}

/// On every day one of the two daily figures is of, `assets` less both, each as
/// last known.
fn net_liquidity(assets: &[Point], account: &[Point], reverse_repo: &[Point]) -> Vec<Point> {
    let mut days: Vec<i64> = account
        .iter()
        .chain(reverse_repo)
        .map(|day| day.0)
        .collect();
    days.sort_unstable();
    days.dedup();
    days.into_iter()
        .filter_map(|day| {
            let less = known_at(account, day)? + known_at(reverse_repo, day)?;
            Some((day, known_at(assets, day)? - less))
        })
        .collect()
}

async fn load_net_liquidity(ctx: &Context) -> Result<Loaded, SeriesError> {
    let (assets, account, reverse_repo) = tokio::try_join!(
        ctx.series(FED_ASSETS),
        ctx.series(TREASURY_ACCOUNT),
        ctx.series(REVERSE_REPO),
    )?;
    let inputs = [
        ("Fed assets", &assets),
        ("Treasury account", &account),
        ("Reverse repo", &reverse_repo),
    ];
    let latest = inputs.map(|(name, series)| (name, series.history().last().copied()));
    let latest = latest
        .into_iter()
        .filter_map(|(name, last)| Some((name, last?)));
    let points = Points {
        // Next week's balance sheet changes the days since the last one.
        partial: true,
        parts: latest
            .clone()
            .map(|(name, (_, value))| Part {
                name: name.into(),
                value,
            })
            .collect(),
        facts: latest
            .filter_map(|(name, (time, _))| {
                let date = chrono::DateTime::from_timestamp_millis(time)?;
                Some(Fact {
                    label: format!("{name} of"),
                    value: date.format("%-d %b %Y").to_string(),
                })
            })
            .collect(),
        ..Points::new(
            Step::Day,
            Shape::Level,
            net_liquidity(assets.history(), account.history(), reverse_repo.history()),
        )
    };
    Ok(Loaded::one(NET_LIQUIDITY, points))
}

#[async_trait]
impl Provider for Derived {
    fn source(&self) -> Source {
        Source {
            id: "ferris",
            name: "Ferris",
            url: "",
            credit: "",
            rate: Rate::Elsewhere,
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        vec![SeriesInfo {
            note: Some(
                "Fed assets less the Treasury's account at the Fed and the overnight reverse repo, \
                 each as last published. They are of different days."
                    .into(),
            ),
            inputs: [FED_ASSETS, TREASURY_ACCOUNT, REVERSE_REPO]
                .map(String::from)
                .into(),
            ..SeriesInfo::of_market(NET_LIQUIDITY, "US net liquidity", "US macro", Unit::Usd)
        }]
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::AT_HAND
    }

    async fn load(&self, _: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        load_net_liquidity(ctx).await
    }
}
