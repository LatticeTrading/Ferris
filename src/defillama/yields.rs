//! `GET /v1/defillama/yields`: what lending, staking and saving pay, to hold
//! against a perpetual's funding.
//!
//! `/pools` on DefiLlama's yields host has every pool there is, near 19,000.
//! The lists below say which are kept, about ninety; they want a look now and
//! then. `/lendBorrow` adds what borrowing costs and how much is supplied. It
//! is undocumented and may close, so the rates are served without it, and the
//! reply says that it is missing.
//!
//! Left out are Morpho's isolated markets: their rate is one of the
//! collateral, and their cost of borrowing one of another coin.

use super::*;

const PAGE_URL: &str = "https://defillama.com/yields";
const DOLLAR: &str = "USD";
/// What a rate can be of.
const ASSETS: [&str; 5] = ["ETH", "BTC", "SOL", "HYPE", DOLLAR];

/// Lending markets, with these coins only and no smaller than this.
const LENDERS: [&str; 9] = [
    "aave-v3",
    "aave-v4",
    "sparklend",
    "compound-v3",
    FLUID,
    "kamino-lend",
    JUPITER,
    "venus-core-pool",
    "hyperliquid-earn",
];
const FLUID: &str = "fluid-lending";
const JUPITER: &str = "jupiter-lend";
const LENT: [(&str, &str); 10] = [
    ("USDC", DOLLAR),
    ("USDT", DOLLAR),
    ("USDT0", DOLLAR),
    ("USD₮0", DOLLAR),
    ("WETH", "ETH"),
    ("ETH", "ETH"),
    ("WBTC", "BTC"),
    ("CBBTC", "BTC"),
    ("BTCB", "BTC"),
    ("UBTC", "BTC"),
];
const MIN_LENDING_USD: f64 = 25e6;
/// Aave's staked deposits, which can be taken to cover bad debt.
const UMBRELLA: &str = "Umbrella";

/// Project, token, chain and coin.
type Listed = (&'static str, &'static str, &'static str, &'static str);

/// The token that stands for the staked coin.
const STAKED: [Listed; 18] = [
    ("lido", "STETH", "Ethereum", "ETH"),
    ("binance-staked-eth", "WBETH", "Ethereum", "ETH"),
    ("ether.fi-stake", "WEETH", "Ethereum", "ETH"),
    ("rocket-pool", "RETH", "Ethereum", "ETH"),
    ("coinbase-wrapped-staked-eth", "CBETH", "Ethereum", "ETH"),
    ("stakewise-v3", "OSETH", "Ethereum", "ETH"),
    ("kelp", "RSETH", "Ethereum", "ETH"),
    ("renzo", "EZETH", "Ethereum", "ETH"),
    ("meth-protocol", "METH", "Ethereum", "ETH"),
    ("liquid-collective", "LSETH", "Ethereum", "ETH"),
    ("frax-ether", "SFRXETH", "Ethereum", "ETH"),
    ("stader", "ETHX", "Ethereum", "ETH"),
    ("jito-liquid-staking", "JITOSOL", "Solana", "SOL"),
    ("binance-staked-sol", "BNSOL", "Solana", "SOL"),
    ("jupiter-staked-sol", "JUPSOL", "Solana", "SOL"),
    ("marinade-liquid-staking", "MSOL", "Solana", "SOL"),
    ("kinetiq-khype", "KHYPE", "Hyperliquid L1", "HYPE"),
    ("sthype", "STHYPE", "Hyperliquid L1", "HYPE"),
];

/// Tokens and deposits that pay their holder, the largest pool of each.
const SAVINGS: [Listed; 14] = [
    ("sky-lending", "SUSDS", "Ethereum", DOLLAR),
    ("sky-lending", "SDAI", "Ethereum", DOLLAR),
    ("ethena-usde", "SUSDE", "Ethereum", DOLLAR),
    ("aave-v3", "SGHO", "Ethereum", DOLLAR),
    ("maple", "USDC", "Ethereum", DOLLAR),
    ("maple", "USDT", "Ethereum", DOLLAR),
    ("spark-savings", "USDC", "Ethereum", DOLLAR),
    ("spark-savings", "USDT", "Ethereum", DOLLAR),
    ("spark-savings", "ETH", "Ethereum", "ETH"),
    ("usd-ai", "SUSDAI", "Arbitrum", DOLLAR),
    ("falcon-finance", "SUSDF", "Ethereum", DOLLAR),
    ("ondo-yield-assets", "USDY", "Ethereum", DOLLAR),
    ("blackrock-buidl", "BUIDL", "Ethereum", DOLLAR),
    ("circle-usyc", "USYC", "BSC", DOLLAR),
];
const MIN_SAVINGS_USD: f64 = 30e6;

/// Morpho names a vault by its share token only (`STEAKUSDC`), which says what
/// is lent.
const MORPHO: &str = "morpho-blue";
const VAULTS: [(&str, &str); 4] = [
    ("USDC", DOLLAR),
    ("USDT", DOLLAR),
    ("ETH", "ETH"),
    ("BTC", "BTC"),
];
const MIN_VAULT_USD: f64 = 40e6;

#[derive(Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
enum Kind {
    Staking,
    Lending,
    Savings,
    Vault,
}

/// A pool on one of the lists. Rates are percent a year, compounded.
struct Pool {
    id: String,
    asset: &'static str,
    kind: Kind,
    project: String,
    chain: String,
    symbol: String,
    /// Which of a project's markets it is, where it has several.
    pool_meta: Option<String>,
    apy: Option<f64>,
    apy_reward: Option<f64>,
    apy_mean_30d: Option<f64>,
    /// On most lending markets only what is left to borrow.
    tvl: f64,
}

/// What `/lendBorrow` adds to a pool.
struct Loan {
    /// What borrowing the coin that is supplied costs.
    apy: Option<f64>,
    supplied: Option<f64>,
}

type Loans = HashMap<String, Loan>;

#[derive(Default)]
pub(super) struct Slots {
    pools: Arc<Slot<Vec<Pool>>>,
    loans: Arc<Slot<Loans>>,
}

#[derive(Deserialize)]
struct UpstreamPools {
    data: Vec<UpstreamPool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpstreamPool {
    pool: String,
    #[serde(default, deserialize_with = "loose_string")]
    chain: Option<String>,
    #[serde(default, deserialize_with = "loose_string")]
    project: Option<String>,
    #[serde(default, deserialize_with = "loose_string")]
    symbol: Option<String>,
    #[serde(default, deserialize_with = "loose_string")]
    pool_meta: Option<String>,
    #[serde(default, deserialize_with = "loose_string")]
    exposure: Option<String>,
    #[serde(default, deserialize_with = "loose_f64")]
    tvl_usd: Option<f64>,
    #[serde(default, deserialize_with = "loose_f64")]
    apy: Option<f64>,
    #[serde(default, deserialize_with = "loose_f64")]
    apy_reward: Option<f64>,
    #[serde(default, rename = "apyMean30d", deserialize_with = "loose_f64")]
    apy_mean_30d: Option<f64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpstreamLoan {
    pool: String,
    #[serde(default, deserialize_with = "loose_f64")]
    apy_base_borrow: Option<f64>,
    #[serde(default, deserialize_with = "loose_f64")]
    total_supply_usd: Option<f64>,
    #[serde(default)]
    borrowable: Option<bool>,
    /// The coin borrowed, where it is not the one supplied.
    #[serde(default, deserialize_with = "loose_string")]
    minted_coin: Option<String>,
}

fn on_list(list: &[Listed], project: &str, symbol: &str, chain: &str) -> Option<&'static str> {
    list.iter()
        .find(|row| (row.0, row.1, row.2) == (project, symbol, chain))
        .map(|row| row.3)
}

/// Which list `row` is on, and what it is a rate of.
fn classify(row: &UpstreamPool) -> Option<(Kind, &'static str)> {
    if row.exposure.as_deref() != Some("single") {
        return None;
    }
    let (project, symbol) = (row.project.as_deref()?, row.symbol.as_deref()?);
    let chain = row.chain.as_deref()?;
    let (tvl, pays) = (row.tvl_usd?, row.apy.is_some_and(|apy| apy > 0.0));
    if let Some(asset) = on_list(&STAKED, project, symbol, chain) {
        return Some((Kind::Staking, asset));
    }
    if let Some(asset) = on_list(&SAVINGS, project, symbol, chain) {
        return (pays && tvl >= MIN_SAVINGS_USD).then_some((Kind::Savings, asset));
    }
    if project == MORPHO {
        let (_, asset) = VAULTS.iter().find(|(coin, _)| symbol.contains(coin))?;
        return (pays && tvl >= MIN_VAULT_USD).then_some((Kind::Vault, asset));
    }
    // Its size and whether it can be borrowed are for `listed` to say.
    let (_, asset) = LENT.iter().find(|(coin, _)| *coin == symbol)?;
    (LENDERS.contains(&project) && row.pool_meta.as_deref() != Some(UMBRELLA))
        .then_some((Kind::Lending, asset))
}

fn project_pools(upstream: UpstreamPools) -> Result<Vec<Pool>, DefiLlamaError> {
    let mut pools: Vec<Pool> = upstream
        .data
        .into_iter()
        .filter_map(|row| {
            let (kind, asset) = classify(&row)?;
            Some(Pool {
                id: row.pool,
                asset,
                kind,
                project: row.project?,
                chain: row.chain?,
                symbol: row.symbol?,
                pool_meta: row.pool_meta,
                apy: row.apy,
                apy_reward: row.apy_reward,
                apy_mean_30d: row.apy_mean_30d,
                tvl: row.tvl_usd?,
            })
        })
        .collect();
    if pools.is_empty() {
        return Err(empty("the yields"));
    }
    pools.sort_by(|a, b| b.tvl.total_cmp(&a.tvl));
    let mut seen = HashSet::new();
    pools.retain(|pool| {
        pool.kind != Kind::Savings
            || seen.insert((
                pool.project.clone(),
                pool.symbol.clone(),
                pool.chain.clone(),
            ))
    });
    Ok(pools)
}

fn project_loans(rows: Vec<UpstreamLoan>) -> Result<Loans, DefiLlamaError> {
    if rows.is_empty() {
        return Err(empty("the borrow rates"));
    }
    Ok(rows
        .into_iter()
        .map(|row| {
            let same_coin = row.borrowable != Some(false) && row.minted_coin.is_none();
            let loan = Loan {
                apy: row.apy_base_borrow.filter(|_| same_coin),
                supplied: row.total_supply_usd,
            };
            (row.pool, loan)
        })
        .collect())
}

/// A rate compounded every hour of a year, restated without: as funding is.
fn apr(apy: f64) -> Option<f64> {
    const HOURS: f64 = 365.0 * 24.0;
    let apr = ((apy / 100.0).ln_1p() / HOURS).exp_m1() * HOURS * 100.0;
    apr.is_finite().then_some(apr)
}

/// What `pool` holds, and its loan, when it belongs in the reply. `loans` is
/// `None` when they could not be read.
fn listed<'a>(pool: &'a Pool, loans: Option<&'a Loans>) -> Option<(Option<f64>, Option<&'a Loan>)> {
    let loan = loans.and_then(|loans| loans.get(&pool.id));
    match pool.kind {
        Kind::Staking | Kind::Savings => Some((Some(pool.tvl), None)),
        // One that has a loan is an isolated market.
        Kind::Vault => loan.is_none().then_some((Some(pool.tvl), None)),
        Kind::Lending => {
            let supplied = loan.and_then(|loan| loan.supplied);
            if supplied.unwrap_or(pool.tvl) < MIN_LENDING_USD {
                return None;
            }
            let has_rate = pool.apy.is_some_and(|apy| apy > 0.0)
                || loan.is_some_and(|loan| loan.apy.is_some());
            // These two give deposits as their TVL. Elsewhere it is what is
            // left to borrow, which is no size.
            let whole = pool.project == FLUID
                || (pool.project == JUPITER && pool.pool_meta.as_deref() == Some("Earn"));
            has_rate.then_some((supplied.or(whole.then_some(pool.tvl)), loan))
        }
    }
}

impl DefiLlamaService {
    /// The pools, and the loans when they could be read.
    async fn yields(
        &self,
    ) -> Result<(Snapshot<Vec<Pool>>, Option<Snapshot<Loans>>), DefiLlamaError> {
        self.ensure_on()?;
        let (slots, ttl) = (&self.inner.yields, self.inner.config.yields_ttl);
        let (pools, loans) = tokio::join!(
            self.part(
                &slots.pools,
                ttl,
                "yields",
                (Host::Yields, &["pools"], &[]),
                project_pools,
            ),
            self.part(
                &slots.loans,
                ttl,
                "yields: borrowing",
                (Host::Yields, &["lendBorrow"], &[]),
                project_loans,
            ),
        );
        Ok((pools?, loans.ok()))
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct YieldsQuery {
    /// One of [`ASSETS`]. Case-insensitive.
    asset: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct YieldsResponse<'a> {
    source: &'static str,
    source_url: &'static str,
    /// When the older of the two replies was read.
    fetched_at: u64,
    stale: bool,
    /// `borrow` when the borrow rates and sizes could not be read.
    failed: Vec<&'static str>,
    yields: Vec<YieldRow<'a>>,
}

/// Rates in percent a year: `apy` compounded, `apr` not.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct YieldRow<'a> {
    id: &'a str,
    asset: &'static str,
    kind: Kind,
    project: &'a str,
    chain: &'a str,
    symbol: &'a str,
    pool_meta: Option<&'a str>,
    apy: Option<f64>,
    apy_reward: Option<f64>,
    apr: Option<f64>,
    #[serde(rename = "apyMean30d")]
    apy_mean_30d: Option<f64>,
    borrow_apy: Option<f64>,
    borrow_apr: Option<f64>,
    size_usd: Option<f64>,
}

pub(super) async fn list_yields(
    State(service): State<DefiLlamaService>,
    query: Result<Query<YieldsQuery>, QueryRejection>,
) -> Result<Response, DefiLlamaError> {
    let Query(query) = query.map_err(|error| DefiLlamaError::Validation(error.body_text()))?;
    let asset = query.asset.map(|asset| asset.trim().to_uppercase());
    if let Some(asset) = &asset {
        if !ASSETS.contains(&asset.as_str()) {
            return Err(DefiLlamaError::Validation(format!(
                "asset must be one of {}",
                ASSETS.join(", ")
            )));
        }
    }

    let (pools, loans) = service.yields().await?;
    let known = loans.as_ref().map(|loans| &*loans.data);
    let mut yields: Vec<YieldRow> = pools
        .data
        .iter()
        .filter(|pool| asset.as_deref().is_none_or(|asset| asset == pool.asset))
        .filter_map(|pool| {
            let (size_usd, loan) = listed(pool, known)?;
            let borrow_apy = loan.and_then(|loan| loan.apy);
            Some(YieldRow {
                id: &pool.id,
                asset: pool.asset,
                kind: pool.kind,
                project: &pool.project,
                chain: &pool.chain,
                symbol: &pool.symbol,
                pool_meta: pool.pool_meta.as_deref(),
                apy: pool.apy,
                apy_reward: pool.apy_reward,
                apr: pool.apy.and_then(apr),
                apy_mean_30d: pool.apy_mean_30d,
                borrow_apy,
                borrow_apr: borrow_apy.and_then(apr),
                size_usd,
            })
        })
        .collect();
    let rate = |row: &YieldRow| row.apr.unwrap_or(f64::NEG_INFINITY);
    yields.sort_by(|a, b| rate(b).total_cmp(&rate(a)));

    let (fetched_at, stale) = loans
        .as_ref()
        .map_or((pools.fetched_at, pools.stale), |loans| {
            (
                pools.fetched_at.min(loans.fetched_at),
                pools.stale || loans.stale,
            )
        });
    let failed = match loans {
        Some(_) => Vec::new(),
        None => vec!["borrow"],
    };
    // A reply with a hole is asked for again soon, like a stale one.
    let passing = stale || !failed.is_empty();
    let body = YieldsResponse {
        source: SOURCE,
        source_url: PAGE_URL,
        fetched_at,
        stale,
        failed,
        yields,
    };
    Ok(cacheable(body, passing))
}
