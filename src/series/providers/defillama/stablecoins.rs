//! Dollar stablecoins: all of them, the two largest, and those on one chain.
//!
//! - `/stablecoincharts/{all or chain}`: the past, a point a day.
//! - `/stablecoins`: what each coin has on each chain now, for the parts.
//!
//! Coins of another currency count in it, under another name (`peggedEUR`),
//! and are never added.

use std::collections::{BTreeMap, HashMap};

use serde::Deserialize;

use crate::{
    defillama::{loose_f64, DefiLlamaService, Host},
    series::{Loaded, Part, Points, SeriesError, SeriesInfo, Shape, Step, Unit},
};

const GROUP: &str = "Stablecoins";
const PAGE: &str = "https://defillama.com/stablecoins";
/// Id here, name, and DefiLlama's id of the coin.
const COINS: [(&str, &str, &str); 2] = [("usdt", "USDT", "1"), ("usdc", "USDC", "2")];
/// Id here, and DefiLlama's name.
const CHAINS: [(&str, &str); 7] = [
    ("ethereum", "Ethereum"),
    ("tron", "Tron"),
    ("solana", "Solana"),
    ("bsc", "BSC"),
    ("base", "Base"),
    ("arbitrum", "Arbitrum"),
    ("hyperliquid", "Hyperliquid L1"),
];
const MOST_PARTS: usize = 20;

pub(super) fn series() -> Vec<SeriesInfo> {
    let row = |id: String, name: String, dataset: &str, note: &str| SeriesInfo {
        dataset: format!("stablecoins/{dataset}"),
        key: String::new(),
        note: Some(note.into()),
        ..SeriesInfo::of_market(id, name, GROUP, Unit::Usd)
    };
    let mut rows = vec![row(
        "stablecoins.supply".into(),
        "Stablecoin supply".into(),
        "all",
        "Coins that follow the dollar, at their price.",
    )];
    rows.extend(COINS.iter().map(|(id, name, _)| {
        row(
            format!("stablecoins.{id}.supply"),
            format!("{name} supply"),
            id,
            "On all chains, at its price.",
        )
    }));
    rows.extend(CHAINS.iter().map(|(id, name)| {
        row(
            format!("stablecoins.chain.{id}.supply"),
            format!("Stablecoins on {name}"),
            name,
            "Coins that follow the dollar. DefiLlama's past leaves out some that came over a \
             bridge; the parts, as of now, have them.",
        )
    }));
    rows
}

#[derive(Deserialize)]
struct Day {
    #[serde(default, deserialize_with = "loose_f64")]
    date: Option<f64>,
    #[serde(default, rename = "totalCirculatingUSD")]
    circulating: Option<Pegged>,
}

#[derive(Deserialize)]
struct Pegged {
    #[serde(default, rename = "peggedUSD", deserialize_with = "loose_f64")]
    usd: Option<f64>,
}

#[derive(Deserialize)]
struct Listed {
    #[serde(rename = "peggedAssets")]
    coins: Vec<Coin>,
}

#[derive(Deserialize)]
struct Coin {
    id: String,
    symbol: String,
    #[serde(default, rename = "chainCirculating")]
    chains: HashMap<String, OnChain>,
}

#[derive(Deserialize)]
struct OnChain {
    #[serde(default)]
    current: Option<Pegged>,
}

/// What is out now: by chain for one coin, else by coin.
fn parts(coins: Vec<Coin>, which: &str) -> Vec<Part> {
    let one = COINS.iter().find(|(id, ..)| *id == which);
    let mut sums: BTreeMap<String, f64> = BTreeMap::new();
    for coin in coins {
        if one.is_some_and(|(.., id)| *id != coin.id) {
            continue;
        }
        for (chain, supply) in coin.chains {
            let Some(usd) = supply.current.and_then(|current| current.usd) else {
                continue;
            };
            let name = match one {
                Some(_) => chain,
                None if which == "all" || which == chain => coin.symbol.clone(),
                None => continue,
            };
            *sums.entry(name).or_default() += usd;
        }
    }
    let mut parts: Vec<_> = sums
        .into_iter()
        .filter(|(_, value)| *value > 0.0)
        .map(|(name, value)| Part { name, value })
        .collect();
    parts.sort_by(|a, b| b.value.total_cmp(&a.value));
    parts.truncate(MOST_PARTS);
    parts
}

pub(super) async fn load(defillama: &DefiLlamaService, which: &str) -> Result<Loaded, SeriesError> {
    let coin = COINS.iter().find(|(id, ..)| *id == which);
    let query: Vec<_> = coin.iter().map(|(.., id)| ("stablecoin", *id)).collect();
    let chart = if coin.is_some() { "all" } else { which };
    let segments = ["stablecoincharts", chart];
    let past = defillama.read(Host::Stablecoins, &segments, &query, |days: Vec<Day>| {
        let points = days.into_iter().filter_map(|day| {
            let time = (day.date? * 1000.0) as i64;
            Some((time, day.circulating?.usd?))
        });
        points.collect::<Vec<_>>()
    });
    let wanted = which.to_string();
    let list = defillama.read(
        Host::Stablecoins,
        &["stablecoins"],
        &[],
        move |list: Listed| parts(list.coins, &wanted),
    );
    let (past, parts) = tokio::join!(past, list);
    let points = Points {
        parts: parts.unwrap_or_else(|error| {
            tracing::warn!(%error, "no parts of the stablecoins");
            Vec::new()
        }),
        url: Some(PAGE.into()),
        ..Points::new(Step::Day, Shape::Level, past?)
    };
    Ok(Loaded::one("", points))
}
