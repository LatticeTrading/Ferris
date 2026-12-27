//! From a coin to its contracts, and which other tokens a pool may hold.
//!
//! CoinGecko's list has the contracts of every token on every chain. A coin
//! that lives on a chain of its own has none there; what it is traded as
//! elsewhere stands in [`NATIVES`]. Everything is named by CoinGecko's ids, so
//! that no address is written here.

use std::{
    collections::{HashMap, HashSet},
    fmt,
};

use serde::{
    de::{IgnoredAny, MapAccess, Visitor},
    Deserialize, Deserializer,
};

use super::DexPoolsError;

/// A coin's pools are read on at most so many chains, a request for each.
const MAX_LOOKUPS: usize = 5;

/// Chains by GeckoTerminal's id and CoinGecko's, the one with the most trading
/// on decentralized exchanges first (DefiLlama, 30 days, 2026-12-27).
/// HyperCore's order books are no pools.
const NETWORKS: [(&str, &str); 38] = [
    ("eth", "ethereum"),
    ("solana", "solana"),
    ("base", "base"),
    ("bsc", "binance-smart-chain"),
    ("robinhood", "robinhood"),
    ("hyperevm", "hyperevm"),
    ("near", "near-protocol"),
    ("arbitrum", "arbitrum-one"),
    ("polygon_pos", "polygon-pos"),
    ("tron", "tron"),
    ("avax", "avalanche"),
    ("monad", "monad"),
    ("x-layer", "x-layer"),
    ("arc", "arc"),
    ("starknet-alpha", "starknet"),
    ("sui-network", "sui"),
    ("ink", "ink"),
    ("optimism", "optimistic-ethereum"),
    ("unichain", "unichain"),
    ("sei-evm", "sei-v2"),
    ("flare", "flare-network"),
    ("ton", "the-open-network"),
    ("plasma", "plasma"),
    ("xdai", "xdai"),
    ("aptos", "aptos"),
    ("mantle", "mantle"),
    ("celo", "celo"),
    ("pulsechain", "pulsechain"),
    ("sonic", "sonic"),
    ("berachain", "berachain"),
    ("cro", "cronos"),
    ("linea", "linea"),
    ("megaeth", "megaeth"),
    ("hedera-hashgraph", "hedera-hashgraph"),
    ("ronin", "ronin"),
    ("katana", "katana"),
    ("world-chain", "world-chain"),
    ("abstract", "abstract"),
];

/// What a coin is on a chain that is not its own.
#[derive(Clone, Copy)]
enum StandIn {
    /// The token CoinGecko lists as this.
    Token(&'static str),
    /// The same, found by searching for a pair: among the busiest pools of the
    /// token itself most have invented liquidity.
    Search(&'static str, &'static str),
    /// The chain's own coin without a wrapper, as Uniswap's fourth version
    /// trades it.
    Bare,
}
use StandIn::{Bare, Search, Token};

/// Coins with a chain of their own, by CoinGecko's id: where they trade in
/// pools, and as what.
const NATIVES: [(&str, &[(&str, StandIn)]); 25] = [
    (
        "bitcoin",
        &[
            ("eth", Token("wrapped-bitcoin")),
            ("base", Token("coinbase-wrapped-btc")),
            ("bsc", Token("binance-bitcoin")),
            ("hyperevm", Token("unit-bitcoin")),
            ("eth", Token("coinbase-wrapped-btc")),
        ],
    ),
    (
        "ethereum",
        &[
            ("eth", Token("weth")),
            ("eth", Bare),
            ("base", Token("l2-standard-bridged-weth-base")),
            ("arbitrum", Token("arbitrum-bridged-weth-arbitrum-one")),
            ("robinhood", Token("robinhood-wrapped-eth-robinhood-chain")),
        ],
    ),
    (
        "solana",
        &[
            ("solana", Search("SOL USDC", "wrapped-solana")),
            ("solana", Token("wrapped-solana")),
        ],
    ),
    ("hyperliquid", &[("hyperevm", Token("wrapped-hype"))]),
    ("binancecoin", &[("bsc", Token("wbnb"))]),
    (
        "ripple",
        &[
            ("flare", Token("flare-bridged-xrp-flare")),
            ("base", Token("coinbase-wrapped-xrp")),
        ],
    ),
    (
        "dogecoin",
        &[
            ("base", Token("coinbase-wrapped-doge")),
            ("bsc", Token("binance-peg-dogecoin")),
        ],
    ),
    (
        "zcash",
        &[
            ("solana", Token("omnibridge-bridged-zcash-solana")),
            ("near", Token("near-intents-bridged-zec")),
            ("bsc", Token("binance-peg-zcash-token")),
        ],
    ),
    ("cardano", &[("base", Token("coinbase-wrapped-ada"))]),
    ("litecoin", &[("base", Token("coinbase-wrapped-ltc"))]),
    ("tron", &[("tron", Token("wrapped-tron"))]),
    ("avalanche-2", &[("avax", Token("wrapped-avax"))]),
    ("near", &[("near", Token("wrapped-near"))]),
    ("bittensor", &[("eth", Token("wrapped-tao"))]),
    (
        "hedera-hashgraph",
        &[("hedera-hashgraph", Token("wrapped-hbar"))],
    ),
    (
        "polygon-ecosystem-token",
        &[
            ("polygon_pos", Token("wmatic")),
            ("eth", Token("polygon-ecosystem-token")),
        ],
    ),
    (
        "monad",
        &[
            ("monad", Token("wrapped-monad")),
            ("solana", Token("wrapped-monad")),
        ],
    ),
    ("sei-network", &[("sei-evm", Token("wrapped-sei"))]),
    ("plasma", &[("plasma", Token("wrapped-xpl"))]),
    ("sonic-3", &[("sonic", Token("wrapped-sonic"))]),
    ("berachain-bera", &[("berachain", Token("wrapped-bera"))]),
    ("flare-networks", &[("flare", Token("wrapped-flare"))]),
    (
        "mantle",
        &[
            ("mantle", Token("wrapped-mantle")),
            ("eth", Token("mantle")),
        ],
    ),
    ("crypto-com-chain", &[("cro", Token("wrapped-cro"))]),
    ("sui", &[("sui-network", Token("sui"))]),
];

/// Dollars, and the staked and further forms of the coins in [`NATIVES`]. The
/// other token of a pool has to be one of these or of those: anybody can fill
/// a pool with a token of his own and call it a billion dollars.
const TRUSTED: [&str; 65] = [
    // Dollars.
    "tether",
    "usd-coin",
    "usdt0",
    "dai",
    "usds",
    "susds",
    "ethena-usde",
    "ethena-staked-usde",
    "usd1-wlfi",
    "united-stables",
    "global-dollar",
    "paypal-usd",
    "first-digital-usd",
    "ripple-usd",
    "usdh-2",
    "crvusd",
    "frax-usd",
    "usdai",
    "gho",
    "binance-bridged-usdt-bnb-smart-chain",
    "binance-bridged-usdc-bnb-smart-chain",
    "usd-coin-ethereum-bridged",
    "bridged-usdc-polygon-pos-bridge",
    "bridged-usd-coin-optimism",
    "bridged-usdt",
    "usd-coin-avalanche-bridged-usdc-e",
    "l2-standard-bridged-usdt-base",
    "polygon-pos-bridged-dai-polygon-pos",
    "makerdao-arbitrum-bridged-dai-arbitrum-one",
    "l2-standard-bridged-dai-base",
    "near-intents-bridged-usdt",
    "near-intents-bridged-usdc",
    // Ether.
    "l2-standard-bridged-weth-optimism",
    "polygon-pos-bridged-weth-polygon-pos",
    "avalanche-bridged-weth-avalanche",
    "binance-peg-weth",
    "unichain-bridged-weth-unichain",
    "ink-bridged-weth-ink",
    "unit-ethereum",
    "near-intents-bridged-eth",
    "staked-ether",
    "wrapped-steth",
    "superbridge-bridged-wsteth-base",
    "arbitrum-bridged-wsteth-arbitrum",
    "wrapped-eeth",
    "arbitrum-bridged-wrapped-eeth",
    "coinbase-wrapped-staked-eth",
    "rocket-pool-eth",
    "wrapped-beacon-eth",
    "renzo-restaked-eth",
    "kelp-dao-restaked-eth",
    // Bitcoin.
    "arbitrum-bridged-wbtc-arbitrum-one",
    "polygon-bridged-wbtc-polygon-pos",
    "tbtc",
    "lombard-staked-btc",
    // Solana, Hyperliquid, BNB, Avalanche.
    "jito-staked-sol",
    "msol",
    "jupiter-staked-sol",
    "blazestake-staked-sol",
    "binance-staked-sol",
    "kinetic-staked-hype",
    "staked-hype",
    "looped-hype",
    "synclub-staked-bnb",
    "benqi-liquid-staked-avax",
];

/// How a chain's own coin is written where a contract is expected.
const BARE: [&str; 2] = [
    "0x0000000000000000000000000000000000000000",
    "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
];

/// One request for a coin's pools.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct Lookup {
    /// GeckoTerminal's id of the chain.
    pub network: &'static str,
    /// The coin's contract there.
    pub address: String,
    /// Search for these words instead of listing the contract's pools.
    pub search: Option<&'static str>,
}

impl Lookup {
    /// The contract as GeckoTerminal writes it in a path.
    pub fn token(&self) -> String {
        match self.address.contains("::") {
            true => comparable(&self.address),
            false => self.address.clone(),
        }
    }
}

/// An address to compare: hexadecimal is written in either case, and by some
/// without its leading zeros.
fn comparable(address: &str) -> String {
    let Some(hex) = address.strip_prefix("0x") else {
        return address.to_string();
    };
    let (account, module) = match hex.find("::") {
        Some(at) => hex.split_at(at),
        None => (hex, ""),
    };
    let account = account.trim_start_matches('0').to_ascii_lowercase();
    format!("0x{account}{module}")
}

/// Whether two ways to write an address mean the same one.
pub(super) fn is_same(one: &str, other: &str) -> bool {
    one == other || comparable(one) == comparable(other)
}

/// A token's contracts by chain, on the chains of [`NETWORKS`] and in the
/// order of the reply: the chain it is at home on comes first.
#[derive(Default)]
struct Platforms(Vec<(&'static str, String)>);

impl<'de> Deserialize<'de> for Platforms {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Ordered;
        impl<'de> Visitor<'de> for Ordered {
            type Value = Platforms;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("contracts by chain")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Platforms, A::Error> {
                let mut platforms = Vec::new();
                while let Some(platform) = map.next_key::<String>()? {
                    let network = NETWORKS.iter().find(|(_, gecko)| *gecko == platform);
                    let Some((network, _)) = network else {
                        map.next_value::<IgnoredAny>()?;
                        continue;
                    };
                    let address = map.next_value::<Option<String>>()?;
                    if let Some(address) = address.filter(|address| !address.is_empty()) {
                        platforms.push((*network, address));
                    }
                }
                Ok(Platforms(platforms))
            }
        }
        deserializer.deserialize_map(Ordered)
    }
}

#[derive(Deserialize)]
pub(super) struct ListRow {
    id: String,
    #[serde(default)]
    platforms: Platforms,
}

/// What CoinGecko's list says of the chains here.
pub(super) struct Contracts {
    /// By CoinGecko's id.
    coins: HashMap<String, Vec<(&'static str, String)>>,
    trusted: HashSet<(&'static str, String)>,
}

impl Contracts {
    pub fn project(rows: Vec<ListRow>) -> Result<Self, DexPoolsError> {
        let coins: HashMap<_, _> = rows
            .into_iter()
            .filter(|row| !row.platforms.0.is_empty())
            .map(|row| (row.id, row.platforms.0))
            .collect();
        // Without them hardly a pool would be left, and it would look as if
        // there were none.
        for needed in ["tether", "usd-coin", "weth", "wrapped-solana"] {
            if !coins.contains_key(needed) {
                return Err(DexPoolsError::UpstreamData(format!(
                    "the list of coins lacks {needed}"
                )));
            }
        }
        let stand_ins = NATIVES.iter().flat_map(|(_, places)| *places);
        let stand_ins = stand_ins.filter_map(|(_, stand_in)| match stand_in {
            Token(id) | Search(_, id) => Some(id),
            Bare => None,
        });
        let trusted = TRUSTED
            .iter()
            .chain(stand_ins)
            .filter_map(|id| coins.get(*id))
            .flatten()
            .map(|(network, address)| (*network, comparable(address)))
            .collect();
        Ok(Self { coins, trusted })
    }

    fn on(&self, id: &str, network: &str) -> Option<String> {
        let platforms = self.coins.get(id)?.iter();
        let mut there = platforms.filter(|(chain, _)| *chain == network);
        there.next().map(|(_, address)| address.clone())
    }

    /// Where the pools of a coin are asked for: its home first, then the chains
    /// with the most trading.
    pub fn lookups(&self, gecko_id: &str) -> Vec<Lookup> {
        if let Some((_, places)) = NATIVES.iter().find(|(id, _)| *id == gecko_id) {
            let lookups = places.iter().filter_map(|(network, stand_in)| {
                let (address, search) = match stand_in {
                    Token(id) => (self.on(id, network)?, None),
                    Search(words, id) => (self.on(id, network)?, Some(*words)),
                    Bare => (BARE[0].to_string(), None),
                };
                Some(Lookup {
                    network,
                    address,
                    search,
                })
            });
            return lookups.take(MAX_LOOKUPS).collect();
        }
        let Some(platforms) = self.coins.get(gecko_id) else {
            return Vec::new();
        };
        let mut lookups: Vec<_> = platforms
            .iter()
            .map(|(network, address)| Lookup {
                network,
                address: address.clone(),
                search: None,
            })
            .collect();
        lookups[1..].sort_by_key(|lookup| {
            let place = NETWORKS.iter().position(|(id, _)| *id == lookup.network);
            place.unwrap_or(NETWORKS.len())
        });
        lookups.truncate(MAX_LOOKUPS);
        lookups
    }

    /// Whether a pool with this token beside the coin can be believed.
    pub fn trusts(&self, network: &'static str, address: &str) -> bool {
        BARE.iter().any(|bare| is_same(bare, address))
            || self.trusted.contains(&(network, comparable(address)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn contracts(more: &[Value]) -> Contracts {
        let mut rows = vec![
            json!({"id": "tether", "platforms": {"ethereum": "0xdAC17F958D2ee523a2206206994597C13D831ec7"}}),
            json!({"id": "usd-coin", "platforms": {"sui": "0xdba3::usdc::USDC", "solana": "EPjF"}}),
            json!({"id": "weth", "platforms": {"ethereum": "0xc02a"}}),
            json!({"id": "wrapped-solana", "platforms": {"solana": "So11"}}),
        ];
        rows.extend_from_slice(more);
        let rows = serde_json::from_str(&json!(rows).to_string()).unwrap();
        Contracts::project(rows).unwrap()
    }

    #[test]
    fn a_coin_is_looked_up_at_home_first_and_then_where_most_is_traded() {
        // As text: a map of `serde_json` would sort the chains.
        let row = r#"[{"id": "pendle", "platforms": {
            "arbitrum-one": "0xa", "sonic": "0xb", "berachain": "0xc", "base": "0xd",
            "chain-nobody-knows": "0xe", "avalanche": "", "ethereum": "0xf",
            "binance-smart-chain": "0x1", "optimistic-ethereum": null}}]"#;
        let mut rows: Vec<ListRow> = serde_json::from_str(row).unwrap();
        let base = contracts(&[]);
        let platforms = std::mem::take(&mut rows[0].platforms.0);
        let mut coins = base.coins;
        coins.insert("pendle".into(), platforms);
        let contracts = Contracts { coins, ..base };
        let networks = |id| -> Vec<_> {
            let lookups = contracts.lookups(id);
            lookups.iter().map(|lookup| lookup.network).collect()
        };
        assert_eq!(
            networks("pendle"),
            ["arbitrum", "eth", "base", "bsc", "sonic"]
        );
        assert!(networks("nobody").is_empty());
        // A stand-in the list does not have is left out.
        assert_eq!(networks("ethereum"), ["eth", "eth"]);
        assert_eq!(contracts.lookups("solana")[0].search, Some("SOL USDC"));
        assert_eq!(contracts.lookups("solana")[1].address, "So11");
    }

    #[test]
    fn an_address_is_the_same_in_either_case_and_without_zeros() {
        assert!(is_same("0xABCdef", "0xabcdef"));
        assert!(is_same("0x0002::sui::SUI", "0x2::sui::SUI"));
        assert!(!is_same("0x2::sui::SUI", "0x2::sui::sui"));
        assert!(!is_same("So11", "so11"));
        let contracts = contracts(&[]);
        assert!(contracts.trusts("eth", "0xdac17f958d2ee523a2206206994597c13d831ec7"));
        assert!(!contracts.trusts("base", "0xdac17f958d2ee523a2206206994597c13d831ec7"));
        assert!(contracts.trusts("eth", BARE[0]));
        assert!(contracts.trusts("solana", "EPjF"));
    }

    #[test]
    fn a_list_without_the_dollars_is_refused() {
        let rows = serde_json::from_str(r#"[{"id": "weth", "platforms": {"ethereum": "0xc"}}]"#);
        assert!(Contracts::project(rows.unwrap()).is_err());
    }

    #[test]
    fn the_tables_name_chains_that_are_listed() {
        for (coin, places) in NATIVES {
            assert!(places.len() <= MAX_LOOKUPS, "{coin}");
            for (network, _) in places {
                assert!(NETWORKS.iter().any(|(id, _)| id == network), "{network}");
            }
        }
    }
}
