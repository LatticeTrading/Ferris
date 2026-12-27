//! `GET /v1/defillama/chains`: every chain with its value locked, DEX volume,
//! fees and dollar stablecoins.
//!
//! Four replies of DefiLlama, each cached for itself, so one that fails costs
//! its columns and nothing else:
//! - `/v2/chains`: value locked. It decides which chains there are.
//! - `/overview/dexs` and `/overview/fees`: what each protocol did per chain,
//!   added up here. A row marked `doublecounted` repeats what another row
//!   has, and `off_chain` is no chain.
//! - `/stablecoins` on its own host: what each stablecoin has on each chain.
//!   `/stablecoinchains` looks like the shortcut, but leaves bridged coins out.

use super::*;

const PAGE_URL: &str = "https://defillama.com/chains";
const DEFAULT_LIMIT: usize = 200;
const MAX_LIMIT: usize = 500;
/// Without the daily charts, which are most of either overview.
const NO_CHARTS: [(&str, &str); 2] = [
    ("excludeTotalDataChart", "true"),
    ("excludeTotalDataChartBreakdown", "true"),
];

/// Second names in the list of chains, worth nothing there: they are `BSC`
/// and `OP Mainnet`.
const SECOND_NAMES: [&str; 2] = ["Binance", "Optimism"];
/// What the overviews file under no chain.
const OFF_CHAIN: &str = "off_chain";
/// Chains the overviews call by another name (first) than the list does
/// (second), beyond capitals and punctuation. Read off the protocols that are
/// on one chain only, 2026-12-27.
const RENAMED: [(&str, &str); 60] = [
    ("ace", "Endurance"),
    ("anubi", "Anubis"),
    ("avax", "Avalanche"),
    ("babylon", "Babylon Genesis"),
    ("besc", "BESC Hyperchain"),
    ("bfc", "Bifrost Network"),
    ("bitkub", "KUB"),
    ("bot", "BOT Chain"),
    ("btr", "Bitlayer"),
    ("camp", "Camp Network"),
    ("chz", "Chiliz"),
    ("cosmos", "CosmosHub"),
    ("elrond", "MultiversX"),
    ("eos", "Vaulta"),
    ("era", "ZKsync Era"),
    ("ethpow", "EthereumPoW"),
    ("etlk", "Etherlink"),
    ("etn", "Electroneum"),
    ("fuel", "Fuel Ignition"),
    ("grx", "GRX Chain"),
    ("hsk", "HSK Chain"),
    ("hydradx", "Hydration"),
    ("hyperliquid", "Hyperliquid L1"),
    ("imx", "Immutable zkEVM"),
    ("klaytn", "Kaia"),
    ("krown", "Krown Network"),
    ("lightlink_phoenix", "LightLink"),
    ("move", "Movement"),
    ("neox", "Neo X Mainnet"),
    ("new", "AB"),
    ("oas", "Oasys"),
    ("occ", "EDU Chain"),
    ("optimism", "OP Mainnet"),
    ("orai", "Oraichain"),
    ("persistence", "Persistence One"),
    ("proton", "XPR Network"),
    ("pulse", "PulseChain"),
    ("q", "Q Protocol"),
    ("qiev3", "QIE"),
    ("radixdlt", "Radix"),
    ("rbn", "Redbelly"),
    ("reya", "ReyaChain"),
    ("ripple", "XRPL"),
    ("rls", "Rayls"),
    ("robinhood", "Robinhood Chain"),
    ("rsk", "Rootstock"),
    ("strato", "Strato Chain"),
    ("sty", "Data Network"),
    ("sxr", "SX Rollup"),
    ("terra", "Terra Classic"),
    ("tomochain", "Viction"),
    ("unit0", "Unit Zero"),
    ("vinu", "VinuChain"),
    ("wan", "Wanchain"),
    ("wc", "World Chain"),
    ("wemix", "WEMIX3.0"),
    ("xdai", "Gnosis"),
    ("xp", "Xphere"),
    ("zeta", "ZetaChain"),
    ("zklink", "zkLink Nova"),
];

/// What a chain is matched by across the replies: its listed name without
/// capitals and punctuation (`X Layer` and `xlayer`, `EDU Chain` and
/// `Edu_chain`).
fn key(name: &str) -> String {
    name.chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

/// The [`key`] of the chain an overview calls `name`.
fn overview_key(name: &str) -> String {
    let listed = RENAMED.iter().find(|(renamed, _)| *renamed == name);
    key(listed.map_or(name, |(_, listed)| listed))
}

/// One chain of the list, without what the other replies know of it.
struct Chain {
    key: String,
    name: String,
    symbol: Option<String>,
    gecko_id: Option<String>,
    tvl: Option<f64>,
}

/// US dollars by [`key`].
type ByChain = HashMap<String, f64>;

#[derive(Default)]
struct DexVolume {
    day: ByChain,
    month: ByChain,
}

#[derive(Default)]
struct Fees {
    apps: ByChain,
    /// Paid to the chains themselves for their transactions.
    chains: ByChain,
}

#[derive(Default)]
struct Supply {
    now: f64,
    /// Now and a week ago, of the coins known at both times.
    compared: (f64, f64),
}

type Stablecoins = HashMap<String, Supply>;

#[derive(Default)]
pub(super) struct Slots {
    chains: Arc<Slot<Vec<Chain>>>,
    dexs: Arc<Slot<DexVolume>>,
    fees: Arc<Slot<Fees>>,
    stablecoins: Arc<Slot<Stablecoins>>,
}

#[derive(Deserialize)]
struct UpstreamChain {
    name: String,
    #[serde(default, rename = "tokenSymbol", deserialize_with = "loose_string")]
    symbol: Option<String>,
    #[serde(default, deserialize_with = "loose_string")]
    gecko_id: Option<String>,
    #[serde(default, deserialize_with = "loose_f64")]
    tvl: Option<f64>,
}

#[derive(Deserialize)]
struct Overview<Row> {
    protocols: Vec<Row>,
}

/// Dollars by chain and by the protocol's versions there.
type Breakdown = Option<HashMap<String, HashMap<String, UpstreamAmount>>>;

#[derive(Deserialize)]
struct UpstreamDex {
    #[serde(default)]
    doublecounted: Option<bool>,
    #[serde(default)]
    breakdown24h: Breakdown,
    #[serde(default)]
    breakdown30d: Breakdown,
}

#[derive(Deserialize)]
struct UpstreamFees {
    #[serde(default)]
    doublecounted: Option<bool>,
    #[serde(default, rename = "protocolType", deserialize_with = "loose_string")]
    protocol_type: Option<String>,
    #[serde(default)]
    breakdown24h: Breakdown,
}

#[derive(Deserialize)]
struct UpstreamStablecoins {
    #[serde(rename = "peggedAssets")]
    assets: Vec<UpstreamStablecoin>,
}

#[derive(Deserialize)]
struct UpstreamStablecoin {
    #[serde(default, rename = "chainCirculating")]
    chains: Option<HashMap<String, UpstreamSupply>>,
}

#[derive(Deserialize)]
struct UpstreamSupply {
    #[serde(default)]
    current: Option<UpstreamPegged>,
    #[serde(default, rename = "circulatingPrevWeek")]
    week_ago: Option<UpstreamPegged>,
}

/// A coin of another currency has its amount in that currency under another
/// name (`peggedEUR`), and is not counted.
#[derive(Deserialize)]
struct UpstreamPegged {
    #[serde(default, rename = "peggedUSD", deserialize_with = "loose_f64")]
    usd: Option<f64>,
}

fn empty(what: &str) -> DefiLlamaError {
    DefiLlamaError::UpstreamData(format!("no usable row in {what}"))
}

fn project_chains(rows: Vec<UpstreamChain>) -> Result<Vec<Chain>, DefiLlamaError> {
    let mut chains: Vec<Chain> = rows
        .into_iter()
        .filter(|row| !SECOND_NAMES.contains(&row.name.as_str()))
        .map(|row| Chain {
            key: key(&row.name),
            name: row.name,
            symbol: row.symbol.filter(|symbol| symbol != "-"),
            gecko_id: row.gecko_id,
            tvl: row.tvl,
        })
        .collect();
    if chains.iter().all(|chain| chain.tvl.is_none()) {
        return Err(empty("the list of chains"));
    }
    chains.sort_by(|a, b| {
        let tvl = |chain: &Chain| chain.tvl.unwrap_or(f64::NEG_INFINITY);
        tvl(b).total_cmp(&tvl(a))
    });
    Ok(chains)
}

fn add(sums: &mut ByChain, breakdown: Breakdown) {
    for (chain, versions) in breakdown.unwrap_or_default() {
        if chain == OFF_CHAIN {
            continue;
        }
        let mut amounts = versions.into_values().filter_map(|amount| amount.0);
        // Nothing but holes is no figure, and must not become a 0.
        if let Some(first) = amounts.next() {
            *sums.entry(overview_key(&chain)).or_default() += amounts.fold(first, |a, b| a + b);
        }
    }
}

fn project_dexs(overview: Overview<UpstreamDex>) -> Result<DexVolume, DefiLlamaError> {
    let mut volume = DexVolume::default();
    for row in overview.protocols {
        if row.doublecounted != Some(true) {
            add(&mut volume.day, row.breakdown24h);
            add(&mut volume.month, row.breakdown30d);
        }
    }
    if volume.day.is_empty() {
        return Err(empty("the DEX volumes"));
    }
    Ok(volume)
}

fn project_fees(overview: Overview<UpstreamFees>) -> Result<Fees, DefiLlamaError> {
    let mut fees = Fees::default();
    for row in overview.protocols {
        if row.doublecounted != Some(true) {
            let sums = match row.protocol_type.as_deref() {
                Some("chain") => &mut fees.chains,
                _ => &mut fees.apps,
            };
            add(sums, row.breakdown24h);
        }
    }
    if fees.apps.is_empty() {
        return Err(empty("the fees"));
    }
    Ok(fees)
}

fn project_stablecoins(upstream: UpstreamStablecoins) -> Result<Stablecoins, DefiLlamaError> {
    let mut chains = Stablecoins::new();
    for (chain, supply) in upstream
        .assets
        .into_iter()
        .filter_map(|asset| asset.chains)
        .flatten()
    {
        let Some(now) = supply.current.and_then(|amount| amount.usd) else {
            continue;
        };
        let sum = chains.entry(key(&chain)).or_default();
        sum.now += now;
        if let Some(week_ago) = supply.week_ago.and_then(|amount| amount.usd) {
            sum.compared.0 += now;
            sum.compared.1 += week_ago;
        }
    }
    if chains.is_empty() {
        return Err(empty("the stablecoins"));
    }
    Ok(chains)
}

impl Supply {
    fn change_7d(&self) -> Option<f64> {
        let (now, week_ago) = self.compared;
        (week_ago > 0.0).then(|| (now / week_ago - 1.0) * 100.0)
    }
}

/// The four replies as last read. Only the list of chains is needed.
struct Parts {
    chains: Snapshot<Vec<Chain>>,
    dexs: Option<Snapshot<DexVolume>>,
    fees: Option<Snapshot<Fees>>,
    stablecoins: Option<Snapshot<Stablecoins>>,
}

impl DefiLlamaService {
    async fn chain_part<U, T>(
        &self,
        slot: &Arc<Slot<T>>,
        name: &'static str,
        (host, path, query): (Host, &'static [&'static str], &'static [(&str, &str)]),
        project: fn(U) -> Result<T, DefiLlamaError>,
    ) -> Result<Snapshot<T>, DefiLlamaError>
    where
        U: DeserializeOwned + 'static,
        T: Send + Sync + 'static,
    {
        let inner = &self.inner;
        let policy = self.policy(inner.config.chains_ttl);
        proxy_cache::read(slot, &inner.downloads, policy, name, || {
            let service = self.clone();
            async move {
                let (status, body) = service.get(host, path, query).await?;
                ensure_success(status)?;
                parse(body, project).await?
            }
        })
        .await
    }

    async fn chains(&self) -> Result<Parts, DefiLlamaError> {
        self.ensure_on()?;
        let slots = &self.inner.chains;
        let (chains, dexs, fees, stablecoins) = tokio::join!(
            self.chain_part(
                &slots.chains,
                "chains",
                (Host::Api, &["v2", "chains"], &[]),
                project_chains,
            ),
            self.chain_part(
                &slots.dexs,
                "chains: DEX volume",
                (Host::Api, &["overview", "dexs"], &NO_CHARTS),
                project_dexs,
            ),
            self.chain_part(
                &slots.fees,
                "chains: fees",
                (Host::Api, &["overview", "fees"], &NO_CHARTS),
                project_fees,
            ),
            self.chain_part(
                &slots.stablecoins,
                "chains: stablecoins",
                (
                    Host::Stablecoins,
                    &["stablecoins"],
                    &[("includePrices", "true")],
                ),
                project_stablecoins,
            ),
        );
        // A part that failed is named in the reply, and logged by its slot.
        Ok(Parts {
            chains: chains?,
            dexs: dexs.ok(),
            fees: fees.ok(),
            stablecoins: stablecoins.ok(),
        })
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ChainsQuery {
    limit: Option<usize>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ChainsResponse<'a> {
    source: &'static str,
    source_url: &'static str,
    /// When the oldest of the four replies was read.
    fetched_at: u64,
    stale: bool,
    /// Every chain, before `limit`.
    total: usize,
    /// Parts that could not be read. Their columns are `null` throughout.
    failed: Vec<&'static str>,
    chains: Vec<ChainRow<'a>>,
}

/// US dollars, but for the change in percent.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ChainRow<'a> {
    name: &'a str,
    symbol: Option<&'a str>,
    gecko_id: Option<&'a str>,
    tvl: Option<f64>,
    #[serde(rename = "dexVolume24h")]
    dex_volume_24h: Option<f64>,
    #[serde(rename = "dexVolume30d")]
    dex_volume_30d: Option<f64>,
    #[serde(rename = "appFees24h")]
    app_fees_24h: Option<f64>,
    #[serde(rename = "chainFees24h")]
    chain_fees_24h: Option<f64>,
    stablecoins: Option<f64>,
    #[serde(rename = "stablecoinsChange7d")]
    stablecoins_change_7d: Option<f64>,
}

pub(super) async fn list_chains(
    State(service): State<DefiLlamaService>,
    query: Result<Query<ChainsQuery>, QueryRejection>,
) -> Result<Response, DefiLlamaError> {
    let Query(query) = query.map_err(|error| DefiLlamaError::Validation(error.body_text()))?;
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(DefiLlamaError::Validation(format!(
            "limit must be between 1 and {MAX_LIMIT}"
        )));
    }

    let Parts {
        chains,
        dexs,
        fees,
        stablecoins,
    } = service.chains().await?;
    let read = [
        (
            "dexVolume",
            dexs.as_ref().map(|part| (part.fetched_at, part.stale)),
        ),
        (
            "fees",
            fees.as_ref().map(|part| (part.fetched_at, part.stale)),
        ),
        (
            "stablecoins",
            stablecoins
                .as_ref()
                .map(|part| (part.fetched_at, part.stale)),
        ),
    ];
    let failed: Vec<&str> = read
        .iter()
        .filter(|(_, part)| part.is_none())
        .map(|(name, _)| *name)
        .collect();
    let (fetched_at, stale) = read
        .iter()
        .filter_map(|(_, part)| *part)
        .fold((chains.fetched_at, chains.stale), |(at, stale), part| {
            (at.min(part.0), stale || part.1)
        });

    let (dexs, fees, stablecoins) = (
        dexs.as_ref().map(|part| &*part.data),
        fees.as_ref().map(|part| &*part.data),
        stablecoins.as_ref().map(|part| &*part.data),
    );
    let of = |sums: Option<&ByChain>, chain: &Chain| sums?.get(&chain.key).copied();
    let rows = chains.data.iter().take(limit).map(|chain| {
        let supply = stablecoins.and_then(|chains| chains.get(&chain.key));
        ChainRow {
            name: &chain.name,
            symbol: chain.symbol.as_deref(),
            gecko_id: chain.gecko_id.as_deref(),
            tvl: chain.tvl,
            dex_volume_24h: of(dexs.map(|volume| &volume.day), chain),
            dex_volume_30d: of(dexs.map(|volume| &volume.month), chain),
            app_fees_24h: of(fees.map(|fees| &fees.apps), chain),
            chain_fees_24h: of(fees.map(|fees| &fees.chains), chain),
            stablecoins: supply.map(|supply| supply.now),
            stablecoins_change_7d: supply.and_then(Supply::change_7d),
        }
    });
    // A reply with a hole is asked for again soon, like a stale one.
    let passing = stale || !failed.is_empty();
    let body = ChainsResponse {
        source: SOURCE,
        source_url: PAGE_URL,
        fetched_at,
        stale,
        total: chains.data.len(),
        failed,
        chains: rows.collect(),
    };
    Ok(cacheable(body, passing))
}
