//! Which coins can be moved to and from an exchange, by network, from the four
//! that say so without a key.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::Http;
use crate::events::sources::SourceError;

/// Whether deposits and withdrawals work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(super) struct Works {
    pub deposit: bool,
    pub withdraw: bool,
}

/// By coin and network.
pub(super) type Flags = BTreeMap<(String, String), Works>;

/// A coin that cannot be moved both ways.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(super) struct Halt {
    pub asset: String,
    pub network: String,
    #[serde(flatten)]
    pub works: Works,
}

/// Coins whose transfers stopped or went on together.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Moved {
    pub network: String,
    pub coins: Vec<String>,
    /// Which of the two changed.
    pub deposit: bool,
    pub withdraw: bool,
    pub resumed: bool,
}

/// All coins of an exchange, as two reads in a row had them.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(from = "Kept", into = "Kept")]
pub(super) struct Coins {
    known: Flags,
    /// What only the last read said.
    seen: Flags,
}

/// JSON has no pairs as keys.
#[derive(Clone, Serialize, Deserialize)]
struct Kept(Vec<(String, String, bool, bool)>);

impl From<Kept> for Coins {
    fn from(kept: Kept) -> Self {
        let rows = kept.0.into_iter();
        let known = rows.map(|(coin, network, deposit, withdraw)| {
            ((coin, network), Works { deposit, withdraw })
        });
        Self {
            known: known.collect(),
            seen: Flags::new(),
        }
    }
}

impl From<Coins> for Kept {
    fn from(coins: Coins) -> Self {
        let rows = coins.known.into_iter();
        let rows =
            rows.map(|((coin, network), works)| (coin, network, works.deposit, works.withdraw));
        Self(rows.collect())
    }
}

impl Clone for Coins {
    fn clone(&self) -> Self {
        Self {
            known: self.known.clone(),
            seen: self.seen.clone(),
        }
    }
}

impl Coins {
    /// Takes a read. Answers what changed, and whether what is known did: a
    /// coin that is new to the list changed nothing.
    pub fn read(&mut self, flags: Flags) -> (Vec<Moved>, bool) {
        let count = self.known.len();
        self.known.retain(|key, _| flags.contains_key(key));
        let mut is_new = self.known.len() != count;
        let seen = std::mem::take(&mut self.seen);
        let mut groups: BTreeMap<(String, bool, bool, bool), Vec<String>> = BTreeMap::new();
        for (key, works) in flags {
            let Some(known) = self.known.get_mut(&key) else {
                self.known.insert(key, works);
                is_new = true;
                continue;
            };
            if *known == works {
                continue;
            }
            if seen.get(&key) != Some(&works) {
                self.seen.insert(key, works);
                continue;
            }
            let before = std::mem::replace(known, works);
            is_new = true;
            for resumed in [false, true] {
                let deposit = before.deposit != works.deposit && works.deposit == resumed;
                let withdraw = before.withdraw != works.withdraw && works.withdraw == resumed;
                if deposit || withdraw {
                    let group = (key.1.clone(), resumed, deposit, withdraw);
                    groups.entry(group).or_default().push(key.0.clone());
                }
            }
        }
        let moved = groups.into_iter().map(|(group, coins)| {
            let (network, resumed, deposit, withdraw) = group;
            Moved {
                network,
                coins,
                deposit,
                withdraw,
                resumed,
            }
        });
        (moved.collect(), is_new)
    }

    pub fn is_settled(&self) -> bool {
        self.seen.is_empty()
    }

    pub fn halted(&self, traded: &BTreeSet<String>) -> Vec<Halt> {
        let known = self.known.iter();
        let halted = known.filter(|((coin, _), works)| {
            !(works.deposit && works.withdraw) && traded.contains(coin)
        });
        let halted = halted.map(|((coin, network), works)| Halt {
            asset: coin.clone(),
            network: network.clone(),
            works: *works,
        });
        halted.collect()
    }
}

pub(super) async fn read(http: &Http, exchange: &str) -> Result<Flags, SourceError> {
    match exchange {
        "kucoin" => kucoin(http).await,
        "bitfinex" => bitfinex(http).await,
        "apex" => apex(http).await,
        "nado" => nado(http).await,
        other => Err(SourceError::Data(format!("{other} does not publish it"))),
    }
}

async fn kucoin(http: &Http) -> Result<Flags, SourceError> {
    #[derive(Deserialize)]
    struct Reply {
        code: String,
        data: Vec<Currency>,
    }
    #[derive(Deserialize)]
    struct Currency {
        currency: String,
        /// Null for a coin without any.
        chains: Option<Vec<Chain>>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Chain {
        chain_name: String,
        is_deposit_enabled: bool,
        is_withdraw_enabled: bool,
    }
    let reply: Reply = http.get("https://api.kucoin.com/api/v3/currencies").await?;
    if reply.code != "200000" {
        return Err(SourceError::Data(format!("code {}", reply.code)));
    }
    let mut flags = Flags::new();
    for currency in reply.data {
        for chain in currency.chains.unwrap_or_default() {
            let works = Works {
                deposit: chain.is_deposit_enabled,
                withdraw: chain.is_withdraw_enabled,
            };
            flags.insert((currency.currency.clone(), chain.chain_name), works);
        }
    }
    Ok(flags)
}

/// Says it of its methods. One serves several coins, and a coin has several.
async fn bitfinex(http: &Http) -> Result<Flags, SourceError> {
    type Lists = (
        Vec<Vec<Value>>,
        Vec<(String, Vec<String>)>,
        Vec<(String, String)>,
    );
    let url = "https://api-pub.bitfinex.com/v2/conf/\
        pub:info:tx:status,pub:map:tx:method,pub:map:currency:sym";
    let (methods, coins, names): Lists = http.get(url).await?;
    let coins: HashMap<String, Vec<String>> = coins.into_iter().collect();
    let names: HashMap<String, String> = names.into_iter().collect();
    let mut flags = Flags::new();
    for method in methods {
        let (Some(name), Some(deposit), Some(withdraw)) = (
            method.first().and_then(Value::as_str),
            method.get(1).and_then(Value::as_i64),
            method.get(2).and_then(Value::as_i64),
        ) else {
            return Err(SourceError::Data(format!(
                "a method without a state: {method:?}"
            )));
        };
        let works = Works {
            deposit: deposit == 1,
            withdraw: withdraw == 1,
        };
        for code in coins.get(name).into_iter().flatten() {
            // `UST` is Tether there, and `USDt` its name.
            let coin = names.get(code).unwrap_or(code).to_uppercase();
            flags.insert((coin, name.to_string()), works);
        }
    }
    Ok(flags)
}

async fn apex(http: &Http) -> Result<Flags, SourceError> {
    #[derive(Deserialize)]
    struct Reply {
        data: Data,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Data {
        spot_config: Spot,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Spot {
        multi_chain: MultiChain,
    }
    #[derive(Deserialize)]
    struct MultiChain {
        chains: Vec<Chain>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Chain {
        chain: String,
        stop_deposit: bool,
        stop_withdraw: bool,
        tokens: Vec<Token>,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Token {
        token: String,
        deposit_disable: bool,
        withdraw_enable: bool,
    }
    let reply: Reply = http
        .get("https://omni.apex.exchange/api/v3/symbols")
        .await?;
    let mut flags = Flags::new();
    for chain in reply.data.spot_config.multi_chain.chains {
        for token in chain.tokens {
            let works = Works {
                deposit: !chain.stop_deposit && !token.deposit_disable,
                withdraw: !chain.stop_withdraw && token.withdraw_enable,
            };
            flags.insert((token.token, chain.chain.clone()), works);
        }
    }
    Ok(flags)
}

async fn nado(http: &Http) -> Result<Flags, SourceError> {
    #[derive(Deserialize)]
    struct Asset {
        symbol: String,
        market_type: Option<String>,
        can_deposit: bool,
        can_withdraw: bool,
    }
    let assets: Vec<Asset> = http.get("https://gateway.prod.nado.xyz/v2/assets").await?;
    // A perpetual is nothing one could move, and says false to both.
    let assets = assets
        .into_iter()
        .filter(|asset| asset.market_type.as_deref() != Some("perp"));
    let flags = assets.map(|asset| {
        let works = Works {
            deposit: asset.can_deposit,
            withdraw: asset.can_withdraw,
        };
        // The network it runs on. It names none.
        ((asset.symbol, "Ink".to_string()), works)
    });
    Ok(flags.collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn flags(rows: &[(&str, &str, bool, bool)]) -> Flags {
        let rows = rows.iter();
        rows.map(|(coin, network, deposit, withdraw)| {
            let works = Works {
                deposit: *deposit,
                withdraw: *withdraw,
            };
            ((coin.to_string(), network.to_string()), works)
        })
        .collect()
    }

    #[test]
    fn a_coin_moves_after_two_reads_and_a_new_one_never() {
        let mut coins = Coins::default();
        let open = flags(&[
            ("USDT", "TON", true, true),
            ("TON", "TON", true, true),
            ("OLD", "ERC20", false, false),
        ]);
        assert_eq!(coins.read(open.clone()), (vec![], true));
        assert_eq!(coins.read(open.clone()), (vec![], false));

        let closed = flags(&[
            ("USDT", "TON", true, false),
            ("TON", "TON", true, false),
            ("OLD", "ERC20", false, false),
            // Listed today, and not open yet.
            ("NEW", "TON", true, false),
        ]);
        let (changes, _) = coins.read(closed.clone());
        assert!(changes.is_empty() && !coins.is_settled());
        let traded = BTreeSet::from(["USDT".to_string(), "NEW".into()]);
        assert_eq!(coins.halted(&traded).len(), 1);
        let kept = serde_json::to_string(&coins).unwrap();
        let (changes, is_new) = coins.read(closed.clone());
        let stopped = Moved {
            network: "TON".into(),
            coins: vec!["TON".into(), "USDT".into()],
            deposit: false,
            withdraw: true,
            resumed: false,
        };
        assert_eq!((&changes[..], is_new), (&[stopped][..], true));
        assert!(coins.is_settled());
        assert_eq!(coins.halted(&traded).len(), 2);

        // After a restart it takes two reads again.
        let mut coins: Coins = serde_json::from_str(&kept).unwrap();
        assert!(coins.read(closed.clone()).0.is_empty());
        assert_eq!(coins.read(closed).0.len(), 1);
        // A slip, and a list without a coin.
        assert!(coins.read(open).0.is_empty());
        let (changes, is_new) = coins.read(flags(&[("USDT", "TON", true, false)]));
        assert_eq!((changes, is_new), (vec![], true));
        assert!(coins.is_settled());
    }
}
