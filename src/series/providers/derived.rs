//! Series computed from those of several sources. Each names its `inputs`, and
//! none reads another one of this file.

use async_trait::async_trait;

use crate::{
    coins,
    recorder::DAY,
    series::{
        Context, Fact, Loaded, Part, Point, Points, Provider, Rate, Refresh, SeriesError,
        SeriesInfo, Shape, Source, Step, Unit,
    },
};

const NET_LIQUIDITY: &str = "us.net-liquidity";
const FED_ASSETS: &str = "us.fed-assets";
const TREASURY_ACCOUNT: &str = "us.treasury-account";
const REVERSE_REPO: &str = "us.reverse-repo";

/// Id of a multiple, of what it is one, and in words.
const MULTIPLES: [(&str, &str, &str); 2] = [
    ("cap-to-fees", "fees", "market cap to fees"),
    ("cap-to-revenue", "revenue", "market cap to revenue"),
];
/// Full days a multiple adds up.
const EARNING_DAYS: usize = 30;

pub struct Derived;

/// The last of `history` at or before `time`.
pub(super) fn known_at(history: &[Point], time: i64) -> Option<f64> {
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

/// Market cap by what 365 days earn at the pace of the 30 full days before.
/// None of a day that lacks one of the 30, or when nothing was earned.
fn multiple(caps: &[Point], earned: &[Point]) -> Vec<Point> {
    let span = EARNING_DAYS as i64 * DAY;
    caps.iter()
        .filter_map(|(day, cap)| {
            let from = earned.partition_point(|point| point.0 < day - span);
            let until = earned.partition_point(|point| point.0 < *day);
            let month = &earned[from..until];
            let sum: f64 = month.iter().map(|point| point.1).sum();
            (month.len() == EARNING_DAYS && sum > 0.0)
                .then(|| (*day, cap / (sum * 365.0 / EARNING_DAYS as f64)))
        })
        .collect()
}

async fn load_multiple(
    id: &str,
    asset: &str,
    of: &str,
    ctx: &Context,
) -> Result<Loaded, SeriesError> {
    let (caps, earned) = (format!("{asset}.market-cap"), format!("{asset}.{of}"));
    let (caps, earned) = tokio::try_join!(ctx.series(&caps), ctx.series(&earned))?;
    let history = multiple(caps.history(), earned.history());
    if history.is_empty() {
        // Not a fault: it earned nothing in the year there are caps of.
        return Err(SeriesError::NotFound(id.into()));
    }
    Ok(Loaded::one(
        id,
        Points::new(Step::Day, Shape::Level, history),
    ))
}

/// Of every coin of the table that earns something.
fn multiples() -> impl Iterator<Item = SeriesInfo> {
    let earning = coins::all().iter().filter(|coin| {
        let llama = coin.llama.as_ref();
        llama.is_some_and(|llama| llama.fees.is_some())
    });
    earning.flat_map(|coin| {
        MULTIPLES.iter().map(|(measure, of, words)| {
            let name = format!("{} {words}", coin.name());
            let info = SeriesInfo::of_asset(&coin.coin, measure, name, "Multiples", Unit::Ratio);
            let asset = info.id.trim_end_matches(measure).to_string();
            SeriesInfo {
                inputs: vec![format!("{asset}market-cap"), format!("{asset}{of}")],
                note: Some(format!(
                    "Market cap by a year's {of} at the pace of the 30 full days before."
                )),
                ..info
            }
        })
    })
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
        let mut rows = vec![SeriesInfo {
            note: Some(
                "Fed assets less the Treasury's account at the Fed and the overnight reverse repo, \
                 each as last published. They are of different days."
                    .into(),
            ),
            inputs: [FED_ASSETS, TREASURY_ACCOUNT, REVERSE_REPO]
                .map(String::from)
                .into(),
            ..SeriesInfo::of_market(NET_LIQUIDITY, "US net liquidity", "US macro", Unit::Usd)
        }];
        rows.extend(multiples());
        rows
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::AT_HAND
    }

    async fn load(&self, dataset: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        if dataset == NET_LIQUIDITY {
            return load_net_liquidity(ctx).await;
        }
        let (asset, measure) = dataset.rsplit_once('.').unwrap_or_default();
        match MULTIPLES.iter().find(|(id, ..)| *id == measure) {
            Some((_, of, _)) => load_multiple(dataset, asset, of, ctx).await,
            None => Err(SeriesError::NotFound(dataset.into())),
        }
    }

    /// They cost nothing but wait for others.
    fn at_once(&self) -> usize {
        16
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_multiple_needs_thirty_full_days_that_earned_something() {
        let caps = |days: &[i64]| days.iter().map(|d| (d * DAY, 7_300.0)).collect::<Vec<_>>();
        let earned: Vec<Point> = (0..40).map(|day| (day * DAY, 2.0)).collect();
        // Days 0 to 29 stand before day 30; the day itself does not count.
        assert_eq!(multiple(&caps(&[29, 30]), &earned), [(30 * DAY, 10.0)]);
        // 41 lacks day 40.
        assert_eq!(multiple(&caps(&[40, 41]), &earned), [(40 * DAY, 10.0)]);
        let mut hole = earned.clone();
        hole.remove(20);
        assert_eq!(multiple(&caps(&[30, 40]), &hole), []);
        let nothing: Vec<Point> = (0..40).map(|day| (day * DAY, 0.0)).collect();
        assert_eq!(multiple(&caps(&[35]), &nothing), []);
    }
}
