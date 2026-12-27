//! `GET /v1/hyperliquid/network`: Hyperliquid as a business. The Assistance
//! Fund that buys HYPE with the trading fees, HYPE's supply and staking, the
//! listing auctions, and from DefiLlama the revenue.
//!
//! Every part is a request of its own to
//! https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api and is
//! cached for itself, so one that fails costs its figures and nothing else.
//! While somebody watches they spend about 30 of the address's 1,200 weight a
//! minute.
//!
//! [`record`] keeps the fund's balance and the staked HYPE of every day, which
//! nobody can ask for later.

use std::{collections::HashSet, sync::Arc, time::Duration};

use axum::{
    extract::{rejection::QueryRejection, Query, State},
    http::header,
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{de::IgnoredAny, Deserialize, Serialize};
use serde_json::{json, Value};

use super::{
    budget::Budget,
    info::{number, unexpected, For, Info, InfoError, SITE_URL, SOURCE},
};
use crate::{
    defillama::{DefiLlamaService, Revenue},
    proxy_cache::{self, now_ms, Downloads, Policy, RefreshError, Slot, Snapshot},
    sources,
};

pub mod record;

/// The fund's address, which nobody has a key for: what it buys is burned.
const FUND: &str = "0xfefefefefefefefefefefefefefefefefefefefe";
const HYPE: &str = "HYPE";
/// HYPE against USDC, the only market the fund buys on.
const HYPE_USDC: &str = "@107";
/// Whose auction state is asked for. It is the same for everybody.
const NOBODY: &str = "0x0000000000000000000000000000000000000000";
/// A stake counts in hundred-millionths of a HYPE.
const STAKE_UNITS: f64 = 1e8;
const DAY_MS: u64 = 86_400_000;
/// Fills of one reply at most, and the most replies a day may take: the busiest
/// day measured had 1,227 fills.
const FILLS: usize = 2_000;
const MOST_PAGES: usize = 10;

const DOWNLOADS: usize = 3;
/// Oldest copies served while Hyperliquid does not answer. An auction's price
/// falls by the minute.
const MAX_STALE: Duration = Duration::from_secs(6 * 3600);
const MAX_STALE_AUCTION: Duration = Duration::from_secs(600);
/// How long a browser may reuse a response without asking this server again.
const CLIENT_CACHE_CONTROL: &str = "public, max-age=60";

#[derive(Debug, Clone)]
pub struct NetworkConfig {
    /// Hyperliquid's REST address.
    pub base_url: String,
    pub ttl: Duration,
    pub auctions_ttl: Duration,
    /// Wait after a failed refresh before the same part is tried again.
    pub failure_backoff: Duration,
    /// The operator switched Hyperliquid off (`SOURCES_OFF`).
    pub off: bool,
}

impl NetworkConfig {
    pub fn new(base_url: &str) -> Self {
        Self {
            base_url: base_url.into(),
            ttl: Duration::from_secs(600),
            auctions_ttl: Duration::from_secs(120),
            failure_backoff: Duration::from_secs(30),
            off: sources::is_off(SOURCE),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Balance {
    hype: f64,
    /// What Hyperliquid counts it to have cost.
    cost_usd: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
struct Supply {
    circulating: Option<f64>,
    total: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Staking {
    /// With all validators, jailed ones too.
    hype: f64,
    /// The active validators' daily figure, weighted by stake.
    apr_percent: Option<f64>,
    validators: usize,
    active: usize,
    jailed: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
enum Kind {
    Perp,
    Spot,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Auction {
    kind: Kind,
    /// Milliseconds.
    started_at: u64,
    duration_ms: u64,
    start_hype: Option<f64>,
    /// The price when asked.
    current_hype: Option<f64>,
}

#[derive(Deserialize)]
struct Balances {
    balances: Vec<Value>,
}

fn project_fund(reply: Balances) -> Result<Balance, InfoError> {
    let held = reply.balances.iter().find(|held| held["coin"] == HYPE);
    held.and_then(|held| {
        Some(Balance {
            hype: number(held, "total")?,
            cost_usd: number(held, "entryNtl"),
        })
    })
    .ok_or_else(|| unexpected("spotClearinghouseState", "the fund holds no HYPE"))
}

/// The pairs' names, which nothing needs, and their values.
type SpotContexts = (IgnoredAny, Vec<Value>);

fn project_supply((_, contexts): SpotContexts) -> Result<Supply, InfoError> {
    let context = contexts.iter().find(|context| context["coin"] == HYPE_USDC);
    let supply = context.map(|context| Supply {
        circulating: number(context, "circulatingSupply"),
        total: number(context, "totalSupply"),
    });
    supply
        .filter(|supply| supply.circulating.or(supply.total).is_some())
        .ok_or_else(|| unexpected("spotMetaAndAssetCtxs", "no supply of HYPE"))
}

fn project_staking(validators: Vec<Value>) -> Result<Staking, InfoError> {
    let stakes: Option<Vec<f64>> = validators
        .iter()
        .map(|validator| number(validator, "stake"))
        .collect();
    let stakes = stakes.filter(|stakes| !stakes.is_empty()).ok_or_else(|| {
        unexpected(
            "validatorSummaries",
            "no validators, or one without a stake",
        )
    })?;
    let is = |validator: &Value, what: &str| validator[what] == true;
    let count = |what| validators.iter().filter(|v| is(v, what)).count();
    let (weight, earned) = validators
        .iter()
        .zip(&stakes)
        .filter(|(validator, _)| is(validator, "isActive"))
        .filter_map(|(validator, stake)| Some((stake, daily_apr(validator)?)))
        .fold((0.0, 0.0), |(weight, earned), (stake, apr)| {
            (weight + stake, earned + stake * apr)
        });
    Ok(Staking {
        hype: stakes.iter().sum::<f64>() / STAKE_UNITS,
        apr_percent: (weight > 0.0).then(|| earned / weight * 100.0),
        validators: validators.len(),
        active: count("isActive"),
        jailed: count("isJailed"),
    })
}

/// `stats` is a list of windows with their figures, `["day", {…}]`.
fn daily_apr(validator: &Value) -> Option<f64> {
    let stats = validator["stats"].as_array()?;
    let day = stats.iter().find(|window| window[0] == "day")?;
    number(&day[1], "predictedApr")
}

fn project_auction(kind: Kind, asked: &str, auction: &Value) -> Result<Auction, InfoError> {
    let ms = |name| Some((number(auction, name)? * 1000.0) as u64);
    ms("startTimeSeconds")
        .zip(ms("durationSeconds"))
        .map(|(started_at, duration_ms)| Auction {
            kind,
            started_at,
            duration_ms,
            start_hype: number(auction, "startGas"),
            current_hype: number(auction, "currentGas"),
        })
        .ok_or_else(|| unexpected(asked, "no auction"))
}

/// What the fund paid for the HYPE of these fills. `seen` are the ids counted
/// before: a page begins with the last millisecond of the one before it.
fn add_bought(fills: &[Value], seen: &mut HashSet<u64>) -> Option<f64> {
    let mut usd = 0.0;
    for fill in fills {
        let is_new = seen.insert(fill["tid"].as_u64()?);
        if is_new && fill["coin"] == HYPE_USDC && fill["side"] == "B" {
            usd += number(fill, "px")? * number(fill, "sz")?;
        }
    }
    Some(usd)
}

type InfoSlot<T> = Arc<Slot<T, InfoError>>;

struct Inner {
    info: Info,
    config: NetworkConfig,
    defillama: DefiLlamaService,
    downloads: Downloads,
    fund: InfoSlot<Balance>,
    bought: InfoSlot<f64>,
    supply: InfoSlot<Supply>,
    staking: InfoSlot<Staking>,
    perp_auction: InfoSlot<Auction>,
    spot_auction: InfoSlot<Auction>,
}

#[derive(Clone)]
pub struct NetworkService {
    inner: Arc<Inner>,
}

impl NetworkService {
    pub fn new(
        config: NetworkConfig,
        budget: Budget,
        defillama: DefiLlamaService,
    ) -> Result<Self, InfoError> {
        Ok(Self {
            inner: Arc::new(Inner {
                info: Info::new(&config.base_url, budget)?,
                config,
                defillama,
                downloads: Downloads::new(DOWNLOADS, Duration::from_secs(20)),
                fund: Arc::default(),
                bought: Arc::default(),
                supply: Arc::default(),
                staking: Arc::default(),
                perp_auction: Arc::default(),
                spot_auction: Arc::default(),
            }),
        })
    }

    async fn fetch_fund(&self, who: For) -> Result<Balance, InfoError> {
        let info = &self.inner.info;
        project_fund(
            info.ask(who, "spotClearinghouseState", json!({"user": FUND}))
                .await?,
        )
    }

    async fn fetch_staking(&self, who: For) -> Result<Staking, InfoError> {
        let info = &self.inner.info;
        project_staking(info.ask(who, "validatorSummaries", json!({})).await?)
    }

    /// Dollars the fund paid for HYPE in the last 24 hours.
    async fn fetch_bought(&self) -> Result<f64, InfoError> {
        const KIND: &str = "userFillsByTime";
        let mut since = now_ms() - DAY_MS;
        let mut seen = HashSet::new();
        let mut usd = 0.0;
        for _ in 0..MOST_PAGES {
            let body = json!({"user": FUND, "startTime": since, "aggregateByTime": true});
            let ask =
                self.inner
                    .info
                    .ask_rows(For::Viewer, KIND, body, FILLS, |fills: &Vec<Value>| {
                        fills.len()
                    });
            let fills = ask.await?;
            usd += add_bought(&fills, &mut seen)
                .ok_or_else(|| unexpected(KIND, "a fill without its figures"))?;
            if fills.len() < FILLS {
                return Ok(usd);
            }
            // Oldest first.
            let newest = fills.iter().filter_map(|fill| fill["time"].as_u64()).max();
            match newest.filter(|newest| *newest > since) {
                Some(newest) => since = newest,
                None => break,
            }
        }
        Err(unexpected(KIND, "a day has no end"))
    }

    async fn fetch_perp_auction(&self) -> Result<Auction, InfoError> {
        const KIND: &str = "perpDeployAuctionStatus";
        let auction: Value = self.inner.info.ask(For::Viewer, KIND, json!({})).await?;
        project_auction(Kind::Perp, KIND, &auction)
    }

    async fn fetch_spot_auction(&self) -> Result<Auction, InfoError> {
        const KIND: &str = "spotDeployState";
        let info = &self.inner.info;
        let state: Value = info.ask(For::Viewer, KIND, json!({"user": NOBODY})).await?;
        project_auction(Kind::Spot, KIND, &state["gasAuction"])
    }

    async fn fetch_supply(&self) -> Result<Supply, InfoError> {
        let info = &self.inner.info;
        project_supply(
            info.ask(For::Viewer, "spotMetaAndAssetCtxs", json!({}))
                .await?,
        )
    }

    /// A part from its cache, or read again. The app comes back only when the
    /// auctions are due, so it waits for the new ones.
    async fn part<T, F>(
        &self,
        slot: &InfoSlot<T>,
        name: &'static str,
        (ttl, max_stale): (Duration, Duration),
        fetch: impl FnOnce(Self) -> F,
    ) -> Result<Snapshot<T>, InfoError>
    where
        T: Send + Sync + 'static,
        F: std::future::Future<Output = Result<T, InfoError>> + Send + 'static,
    {
        let policy = Policy {
            source: "Hyperliquid network",
            ttl,
            failure_backoff: self.inner.config.failure_backoff,
            max_stale,
        };
        proxy_cache::read_refreshed(slot, &self.inner.downloads, policy, name, || {
            fetch(self.clone())
        })
        .await
    }

    async fn read(&self) -> Result<(NetworkResponse, bool), InfoError> {
        let inner = &self.inner;
        if inner.config.off {
            return Err(InfoError::SourceOff);
        }
        let figures = (inner.config.ttl, MAX_STALE);
        let auctions = (inner.config.auctions_ttl, MAX_STALE_AUCTION);
        let (fund, bought, supply, staking, perp, spot, revenue) = tokio::join!(
            self.part(&inner.fund, "fund", figures, |service| async move {
                service.fetch_fund(For::Viewer).await
            }),
            self.part(&inner.bought, "bought", figures, |service| async move {
                service.fetch_bought().await
            }),
            self.part(&inner.supply, "supply", figures, |service| async move {
                service.fetch_supply().await
            }),
            self.part(&inner.staking, "staking", figures, |service| async move {
                service.fetch_staking(For::Viewer).await
            }),
            self.part(
                &inner.perp_auction,
                "perp auction",
                auctions,
                |service| async move { service.fetch_perp_auction().await }
            ),
            self.part(
                &inner.spot_auction,
                "spot auction",
                auctions,
                |service| async move { service.fetch_spot_auction().await }
            ),
            inner.defillama.hyperliquid_revenue(),
        );
        let error = fund.as_ref().err().cloned();
        let mut taken = Taken::default();
        let fund = taken.take("assistanceFund", fund);
        let bought = taken.take("assistanceFund", bought);
        let supply = taken.take("supply", supply);
        let staking = taken.take("staking", staking);
        let revenue = taken.take("revenue", revenue);
        let perp = taken.take("auctions", perp);
        let spot = taken.take("auctions", spot);
        let Some(fetched_at) = taken.fetched_at else {
            return Err(error.unwrap_or_else(|| InfoError::internal("nothing was read".into())));
        };
        let passing = taken.stale || !taken.failed.is_empty();
        let auctions: Vec<_> = perp.into_iter().chain(spot).collect();
        let response = NetworkResponse {
            source: SOURCE,
            source_url: SITE_URL,
            fetched_at,
            stale: taken.stale,
            failed: taken.failed,
            assistance_fund: (fund.is_some() || bought.is_some()).then(|| AssistanceFund {
                hype: fund.map(|fund| fund.hype),
                cost_usd: fund.and_then(|fund| fund.cost_usd),
                bought_24h_usd: bought,
            }),
            supply,
            staking,
            revenue,
            auctions: (!auctions.is_empty()).then_some(auctions),
        };
        Ok((response, passing))
    }
}

/// What is said of all parts of a reply together.
#[derive(Default)]
struct Taken {
    /// Of the oldest part.
    fetched_at: Option<u64>,
    stale: bool,
    failed: Vec<&'static str>,
}

impl Taken {
    /// A part that failed is named, and logged by its slot.
    fn take<T: Clone, E>(&mut self, name: &'static str, part: Result<Snapshot<T>, E>) -> Option<T> {
        let Ok(part) = part else {
            if !self.failed.contains(&name) {
                self.failed.push(name);
            }
            return None;
        };
        let oldest = self.fetched_at.unwrap_or(u64::MAX);
        self.fetched_at = Some(oldest.min(part.fetched_at));
        self.stale |= part.stale;
        Some(T::clone(&part.data))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AssistanceFund {
    hype: Option<f64>,
    cost_usd: Option<f64>,
    bought_24h_usd: Option<f64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct NetworkResponse {
    source: &'static str,
    source_url: &'static str,
    fetched_at: u64,
    stale: bool,
    /// Members with something missing because a request failed.
    failed: Vec<&'static str>,
    assistance_fund: Option<AssistanceFund>,
    supply: Option<Supply>,
    staking: Option<Staking>,
    revenue: Option<Revenue>,
    auctions: Option<Vec<Auction>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NoQuery {}

async fn get_network(
    State(service): State<NetworkService>,
    query: Result<Query<NoQuery>, QueryRejection>,
) -> Result<Response, InfoError> {
    query.map_err(|error| InfoError::Validation(error.body_text()))?;
    // A reply with a hole is asked for again soon, like a stale one.
    let (body, passing) = service.read().await?;
    let mut response = Json(body).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        proxy_cache::cache_control(CLIENT_CACHE_CONTROL, passing),
    );
    Ok(response)
}

/// Routes carry their own state, so they merge into the main router as is.
pub fn router(service: NetworkService) -> Router {
    Router::new()
        .route("/v1/hyperliquid/network", get(get_network))
        .with_state(service)
}
