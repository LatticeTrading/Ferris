//! What is kept of a page of GeckoTerminal's pools.

use chrono::DateTime;
use serde::{Deserialize, Serialize};

use super::contracts::{is_same, Contracts, Lookup};

pub(super) const SITE_URL: &str = "https://www.geckoterminal.com";

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Pool {
    pub chain: &'static str,
    pub address: String,
    pub dex: Option<String>,
    /// The asked coin first.
    pub pair: String,
    /// `None` where the pool's name does not tell it.
    pub fee_percent: Option<f64>,
    /// Of the asked coin, whichever side it is on.
    pub price_usd: Option<f64>,
    /// Both sides.
    pub liquidity_usd: Option<f64>,
    pub volume24h: Option<f64>,
    pub created_at: Option<i64>,
    pub url: String,
}

#[derive(Deserialize)]
pub(super) struct Page {
    data: Vec<Row>,
}

#[derive(Deserialize)]
struct Row {
    attributes: Attributes,
    relationships: Relationships,
}

/// Numbers come as text.
#[derive(Deserialize)]
struct Attributes {
    address: String,
    name: String,
    base_token_price_usd: Option<String>,
    quote_token_price_usd: Option<String>,
    reserve_in_usd: Option<String>,
    volume_usd: Option<Volume>,
    pool_created_at: Option<String>,
}

#[derive(Deserialize)]
struct Volume {
    h24: Option<String>,
}

#[derive(Deserialize)]
struct Relationships {
    base_token: Related,
    quote_token: Related,
    dex: Option<Related>,
}

#[derive(Deserialize)]
struct Related {
    data: Named,
}

#[derive(Deserialize)]
struct Named {
    id: String,
}

fn number(text: &Option<String>) -> Option<f64> {
    let number: f64 = text.as_ref()?.trim().parse().ok()?;
    (number.is_finite() && number >= 0.0).then_some(number)
}

/// `USDC / WHYPE 0.05%` to its tokens and the fee.
fn read_name(name: &str) -> (Vec<&str>, Option<f64>) {
    let fee = |text: &str| text.strip_suffix('%')?.parse().ok();
    let (tokens, fee) = match name.rsplit_once(' ') {
        Some((tokens, last)) if last.ends_with('%') => (tokens, fee(last)),
        _ => (name, None),
    };
    (tokens.split(" / ").map(str::trim).collect(), fee)
}

impl Row {
    /// `None` for a pool that is not the coin's, or with a token that anybody
    /// may have made. Of a pool of three GeckoTerminal does not say the third,
    /// and it has claimed 6 billion dollars for one of crvUSD, WETH and CRV.
    fn read(self, lookup: &Lookup, contracts: &Contracts) -> Option<Pool> {
        let network = lookup.network;
        let address = |token: &Related| {
            let id = token.data.id.strip_prefix(network)?;
            Some(id.strip_prefix('_')?.to_string())
        };
        let base = address(&self.relationships.base_token)?;
        let quote = address(&self.relationships.quote_token)?;
        let row = self.attributes;
        let is_base = is_same(&base, &lookup.address);
        let is_quote = is_same(&quote, &lookup.address);
        let (other, price) = match (is_base, is_quote) {
            (true, false) => (&quote, &row.base_token_price_usd),
            (false, true) => (&base, &row.quote_token_price_usd),
            _ => return None,
        };
        let (tokens, fee_percent) = read_name(&row.name);
        let [first, second] = tokens[..] else {
            return None;
        };
        if !contracts.trusts(network, other) {
            return None;
        }
        let pair = match is_base {
            true => format!("{first}/{second}"),
            false => format!("{second}/{first}"),
        };
        let created_at = row.pool_created_at.as_deref();
        let created_at = created_at.and_then(|at| DateTime::parse_from_rfc3339(at).ok());
        Some(Pool {
            chain: network,
            dex: self.relationships.dex.map(|dex| dex.data.id),
            pair,
            fee_percent,
            price_usd: number(price).filter(|price| *price > 0.0),
            liquidity_usd: number(&row.reserve_in_usd),
            volume24h: row.volume_usd.and_then(|volume| number(&volume.h24)),
            created_at: created_at.map(|at| at.timestamp_millis()),
            url: format!("{SITE_URL}/{network}/pools/{}", row.address),
            address: row.address,
        })
    }
}

impl Page {
    pub fn project(self, lookup: &Lookup, contracts: &Contracts) -> Vec<Pool> {
        let rows = self.data.into_iter();
        rows.filter_map(|row| row.read(lookup, contracts)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_gives_its_tokens_and_a_fee_only_when_it_says_one() {
        assert_eq!(
            read_name("USDC / WHYPE 0.05%"),
            (vec!["USDC", "WHYPE"], Some(0.05))
        );
        assert_eq!(read_name("AAVE / WETH"), (vec!["AAVE", "WETH"], None));
        assert_eq!(read_name("USDT / WBTC / WETH").0.len(), 3);
        assert_eq!(read_name("100% / SOL"), (vec!["100%", "SOL"], None));
    }
}
