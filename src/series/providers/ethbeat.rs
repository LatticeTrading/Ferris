//! ETHBEAT (<https://ethbeat.org>, before that L2BEAT): what chains
//! that settle on others secure, and how much they are used. API:
//! <https://api.ethbeat.org/openapi>, no key. Its limit is not published; over
//! it the answer is 429.
//!
//! With `range=max` both histories have a point a day. The last one of the
//! value secured is an extra: the time ETHBEAT has data until, within the
//! running day.

use std::time::Duration;

use async_trait::async_trait;
use serde::{de::DeserializeOwned, Deserialize};

use crate::{
    coins,
    series::{
        Context, Deps, Fact, Loaded, Part, Point, Points, Provider, Rate, Refresh, SeriesError,
        SeriesInfo, Shape, Source, Step, Unit,
    },
};

const GROUP: &str = "Layer 2s";
const TVS: &str = "tvs";
const ACTIVITY: &str = "activity";
const PROJECT: &str = "project";
const TVS_NOTE: &str = "The tokens on the chain, in dollars: brought over its own bridge \
    (canonical), over others (external), or made on it (native).";

/// The chain behind each id of the table of coins, whose own names are the
/// token's: UNI is of Uniswap, and its chain is Unichain.
const CHAINS: [(&str, &str); 23] = [
    ("aevo", "Aevo"),
    ("apex-omni", "ApeX Omni"),
    ("arbitrum", "Arbitrum"),
    ("celo", "Celo"),
    ("fraxtal", "Fraxtal"),
    ("gnosis", "Gnosis Chain"),
    ("immutablezkevm", "Immutable zkEVM"),
    ("lighter", "Lighter"),
    ("linea", "Linea"),
    ("mantapacific", "Manta Pacific"),
    ("mantle", "Mantle"),
    ("metis", "Metis"),
    ("optimism", "OP Mainnet"),
    ("plumenetwork", "Plume"),
    ("polygon-pos", "Polygon PoS"),
    ("roninnetwork", "Ronin"),
    ("scroll", "Scroll"),
    ("starknet", "Starknet"),
    ("taiko", "Taiko"),
    ("unichain", "Unichain"),
    ("worldchain", "World Chain"),
    ("xlayer", "X Layer"),
    ("zksync2", "ZKsync Era"),
];
/// ETHBEAT counts no transactions of these.
const WITHOUT_ACTIVITY: [&str; 1] = ["apex-omni"];

pub struct Ethbeat {
    base: reqwest::Url,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Secured {
    /// Seconds.
    timestamp: i64,
    total_tvs: f64,
    by_source: BySource,
}

#[derive(Deserialize)]
struct BySource {
    native: f64,
    canonical: f64,
    external: f64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Activity {
    /// Seconds.
    timestamp: i64,
    tx_count: f64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Project {
    slug: String,
    stage: Option<String>,
    #[serde(default)]
    is_under_review: bool,
    #[serde(default)]
    risks: Vec<Risk>,
}

#[derive(Deserialize)]
struct Risk {
    name: String,
    value: String,
    /// Of the exit window: the one for regular upgrades, where `value` is the
    /// one for emergencies.
    regular: Option<Regular>,
}

#[derive(Deserialize)]
struct Regular {
    value: String,
}

impl Ethbeat {
    pub fn new(deps: &Deps) -> Result<Self, SeriesError> {
        Ok(Self {
            base: deps.base_url("ETHBEAT_BASE_URL", "https://api.ethbeat.org/v1")?,
        })
    }

    async fn ask<T>(&self, path: &[&str], ctx: &Context) -> Result<T, SeriesError>
    where
        T: DeserializeOwned + Send + 'static,
    {
        let mut url = self.base.clone();
        if let Ok(mut segments) = url.path_segments_mut() {
            segments.pop_if_empty().extend(path);
        }
        // It refuses a parameter where there is no range.
        if path[0] != PROJECT {
            url.set_query(Some("range=max"));
        }
        ctx.json(url).await
    }

    /// Of one chain, or of all of them together.
    async fn secured(&self, chain: Option<&str>, ctx: &Context) -> Result<Points, SeriesError> {
        let path: Vec<_> = [TVS].into_iter().chain(chain).collect();
        let mut days: Vec<Secured> = self.ask(&path, ctx).await?;
        days.sort_by_key(|day| day.timestamp);
        days.dedup_by_key(|day| day.timestamp.div_euclid(86_400));
        let Some(latest) = days.last() else {
            return Err(ctx.unexpected("no days"));
        };
        let BySource {
            native,
            canonical,
            external,
        } = latest.by_source;
        let part = |(name, value): (&str, f64)| Part {
            name: name.into(),
            value,
        };
        let parts = [
            ("Native", native),
            ("Canonical", canonical),
            ("External", external),
        ];
        // The zeros are the days before the first token came.
        let history = days
            .iter()
            .skip_while(|day| day.total_tvs == 0.0)
            .map(|day| (day.timestamp * 1000, day.total_tvs));
        Ok(Points {
            // Taken once, as the day begins.
            partial: false,
            parts: parts.map(part).into(),
            url: Some("https://ethbeat.org/layer2s/tvs".into()),
            ..Points::new(Step::Day, Shape::Level, history)
        })
    }

    async fn activity(&self, chain: Option<&str>, ctx: &Context) -> Result<Points, SeriesError> {
        let path: Vec<_> = [ACTIVITY].into_iter().chain(chain).collect();
        let days: Vec<Activity> = self.ask(&path, ctx).await?;
        let history = days
            .iter()
            .map(|day| -> Point { (day.timestamp * 1000, day.tx_count) });
        Ok(Points {
            // ETHBEAT may still be counting the newest day.
            partial: true,
            url: Some("https://ethbeat.org/layer2s/activity".into()),
            ..Points::new(Step::Day, Shape::Flow, history)
        })
    }

    /// How far the chain can be trusted, as ETHBEAT judges it.
    async fn judged(
        &self,
        chain: &str,
        points: Points,
        ctx: &Context,
    ) -> Result<Points, SeriesError> {
        let project: Project = self.ask(&[PROJECT, chain], ctx).await?;
        let fact = |label: &str, value: &str| Fact {
            label: label.into(),
            value: value.into(),
        };
        let stage = project.stage.filter(|stage| stage != "Not applicable");
        let mut facts: Vec<_> = stage.iter().map(|stage| fact("Stage", stage)).collect();
        if project.is_under_review && stage.as_deref() != Some("Under review") {
            facts.push(fact("Assessment", "Under review"));
        }
        facts.extend(project.risks.iter().map(|risk| match &risk.regular {
            Some(regular) => fact(
                &risk.name,
                &format!("{}, for regular upgrades {}", risk.value, regular.value),
            ),
            None => fact(&risk.name, &risk.value),
        }));
        Ok(Points {
            facts,
            url: Some(format!(
                "https://ethbeat.org/layer2s/projects/{}",
                project.slug
            )),
            ..points
        })
    }
}

#[async_trait]
impl Provider for Ethbeat {
    fn source(&self) -> Source {
        Source {
            id: "ethbeat",
            name: "ETHBEAT",
            url: "https://ethbeat.org",
            credit: "Data: ETHBEAT",
            rate: Rate::PerMinute(20),
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        let secured = |info: SeriesInfo, dataset: String| SeriesInfo {
            note: Some(TVS_NOTE.into()),
            key: String::new(),
            dataset,
            ..info
        };
        let activity = |info: SeriesInfo, dataset: String| SeriesInfo {
            shape: Shape::Flow,
            key: String::new(),
            dataset,
            ..info
        };
        let mut series = vec![
            secured(
                SeriesInfo::of_market(
                    "l2.value-secured",
                    "Value secured by all layer 2s",
                    GROUP,
                    Unit::Usd,
                ),
                TVS.into(),
            ),
            activity(
                SeriesInfo::of_market(
                    "l2.transactions",
                    "Transactions on all layer 2s",
                    GROUP,
                    Unit::Count,
                ),
                ACTIVITY.into(),
            ),
        ];
        for coin in coins::all() {
            let Some(id) = coin.ethbeat.as_deref() else {
                continue;
            };
            let named = CHAINS.iter().find(|(chain, _)| *chain == id);
            let chain = named.map_or(coin.name(), |(_, name)| name);
            series.push(secured(
                SeriesInfo::of_asset(
                    &coin.coin,
                    "value-secured",
                    format!("{chain} value secured"),
                    GROUP,
                    Unit::Usd,
                ),
                format!("{TVS}/{id}"),
            ));
            if !WITHOUT_ACTIVITY.contains(&id) {
                series.push(activity(
                    SeriesInfo::of_asset(
                        &coin.coin,
                        "transactions",
                        format!("{chain} transactions"),
                        GROUP,
                        Unit::Count,
                    ),
                    format!("{ACTIVITY}/{id}"),
                ));
            }
        }
        series
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::daily(Duration::from_secs(6 * 3600))
    }

    async fn load(&self, dataset: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        let points = match dataset.split_once('/') {
            None if dataset == TVS => self.secured(None, ctx).await?,
            None => self.activity(None, ctx).await?,
            Some((ACTIVITY, chain)) => self.activity(Some(chain), ctx).await?,
            Some((_, chain)) => {
                let points = self.secured(Some(chain), ctx).await?;
                self.judged(chain, points, ctx).await?
            }
        };
        Ok(Loaded::one("", points))
    }
}
