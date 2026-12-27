//! Large mints and burns of USDC and USDT on Ethereum, from the chain's logs
//! through PublicNode (<https://www.publicnode.com>, JSON-RPC, no key).
//!
//! Most `Mint` and `Burn` logs of USDC are no issuance: Circle's bridge between
//! chains destroys a transfer on one and makes it on the other. Only the
//! issuers' own addresses count ([`FLOWS`]), and what one of them does within
//! an hour is one event, because large amounts come in slices.
//!
//! The node keeps about 10,000 blocks (33 hours) of logs, so what happened
//! while Ferris was off for longer stays unknown.

use std::{collections::BTreeMap, time::Duration};

use async_trait::async_trait;
use reqwest::Url;
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};
use tokio::sync::Mutex;

use super::{base_url, client, endpoint, fetch, Reach, Reader, Source, SourceError};
use crate::events::record::{Importance, Kind, Precision, Record};

const SOURCE: Source = Source {
    id: "ethereum",
    part: "",
    name: "Ethereum, through PublicNode",
    url: "https://www.publicnode.com",
    every: Duration::from_secs(60),
    reach: Reach::Past,
};
const DEFAULT_RPC_URL: &str = "https://ethereum-rpc.publicnode.com";

const USDC: &str = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48";
const USDT: &str = "0xdac17f958d2ee523a2206206994597c13d831ec7";

/// One way an issuer changes the supply.
struct Flow {
    token: &'static str,
    /// Hash of the log's signature. A mistyped one finds nothing and is no
    /// error, so these are copied from logs that were read.
    topic: &'static str,
    /// The address that does it, the log's first indexed member; `None` where
    /// the log names none because only the issuer can.
    by: Option<&'static str>,
    coin: &'static str,
    issuer: &'static str,
    verb: &'static str,
    caution: Option<&'static str>,
}

/// Circle's two addresses made and destroyed every USDC amount over $50M that
/// was seen from 18 to 27 December 2026. Its bridge's
/// (`0xfd78ee919681417d192449715b2594ab58f5d002`) made at most $10M at once.
const FLOWS: [Flow; 4] = [
    // Mint(address,address,uint256)
    Flow {
        token: USDC,
        topic: "0xab8530f87dc9b59234c4623bf917212bb2536d647574c8e7e5da92c2ede0c9f8",
        by: Some("0x5b6122c109b78c6755486966148c1d70a50a47d7"),
        coin: "USDC",
        issuer: "Circle",
        verb: "issued",
        caution: None,
    },
    // Burn(address,uint256)
    Flow {
        token: USDC,
        topic: "0xcc16f5dbb4873280815c1ee09dbd06736cffcc184412cf7a71a0fdb75d397ca5",
        by: Some("0x55fe002aeff02f77364de339a1292923a15844b8"),
        coin: "USDC",
        issuer: "Circle",
        verb: "burned",
        caution: None,
    },
    // Issue(uint256), which comes without a Transfer
    Flow {
        token: USDT,
        topic: "0xcb8241adb0c3fdb35b70c24ce35c5eb0c17af7431c99f827d44a445ca624176a",
        by: None,
        coin: "USDT",
        issuer: "Tether",
        verb: "authorised",
        caution: Some("Stock for later sale, not yet in the market."),
    },
    // Redeem(uint256)
    Flow {
        token: USDT,
        topic: "0x702d5967f45f6513a38ffc42d6ba9bf230bd40e8f53b16363c7eb4fd2deb9a44",
        by: None,
        coin: "USDT",
        issuer: "Tether",
        verb: "burned",
        caution: None,
    },
];

/// Both tokens count in millionths of a dollar.
const UNITS: u128 = 1_000_000;
/// The least an hour's sum has to be for an event.
const LEAST: u128 = 50_000_000 * UNITS;
/// Newer blocks are left for the next read: they may still be replaced.
const UNSETTLED_BLOCKS: u64 = 10;
/// How far back the first read goes, about a day.
const PAST_BLOCKS: u64 = 7_200;
/// Asked for at once; about 1 MB, nearly all of it the bridge's.
const CHUNK_BLOCKS: u64 = 2_000;
const HOUR_MS: u64 = 3_600_000;
/// How long an hour's sum is kept.
const KEPT_MS: u64 = 48 * HOUR_MS;

pub struct Stablecoins {
    client: reqwest::Client,
    url: Url,
    seen: Mutex<Seen>,
}

#[derive(Default)]
struct Seen {
    /// The first block that was not read yet.
    next: u64,
    /// The hour the first read began within. Its sum would be too low, so it
    /// is not taken.
    cut_hour: Option<u64>,
    /// By the start of the hour and the place in [`FLOWS`].
    hours: BTreeMap<(u64, usize), Sum>,
}

/// What one flow came to in one hour.
struct Sum {
    units: u128,
    slices: u32,
    /// Time of the first slice.
    at: u64,
    largest: u128,
    /// Transaction of the largest slice.
    transaction: String,
}

struct Slice {
    flow: usize,
    units: u128,
    at: u64,
    transaction: String,
}

#[derive(Deserialize)]
struct Reply<T> {
    result: Option<T>,
    error: Option<Value>,
}

/// Numbers are hexadecimal text.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Log {
    address: String,
    topics: Vec<String>,
    data: String,
    block_timestamp: String,
    transaction_hash: String,
}

impl Stablecoins {
    pub fn from_env() -> Result<Self, SourceError> {
        Self::new(&base_url("ETHEREUM_RPC_URL", DEFAULT_RPC_URL))
    }

    pub fn new(rpc_url: &str) -> Result<Self, SourceError> {
        Ok(Self {
            client: client(SOURCE.id)?,
            url: endpoint(rpc_url, &[])?,
            seen: Mutex::default(),
        })
    }

    async fn ask<T: DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<T, SourceError> {
        let body = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
        let reply: Reply<T> = fetch(self.client.post(self.url.clone()).json(&body)).await?;
        match (reply.result, reply.error) {
            (_, Some(error)) => Err(SourceError::Request(error.to_string())),
            (Some(result), None) => Ok(result),
            (None, None) => Err(SourceError::Data(format!("{method} has no result"))),
        }
    }
}

#[async_trait]
impl Reader for Stablecoins {
    fn source(&self) -> Source {
        SOURCE
    }

    /// Reads the blocks since the last read and returns every large hour of
    /// the last two days. The running hour's event grows with it. What was
    /// read before an error is kept, and the next read goes on from there.
    async fn read(&self) -> Result<Vec<Record>, SourceError> {
        let mut seen = self.seen.lock().await;
        let head: String = self.ask("eth_blockNumber", json!([])).await?;
        let settled = hex(&head)?.saturating_sub(UNSETTLED_BLOCKS);
        let oldest = settled.saturating_sub(PAST_BLOCKS);
        if seen.next < oldest {
            seen.next = oldest;
            seen.cut_hour = None;
        }
        while seen.next <= settled {
            let last = settled.min(seen.next + CHUNK_BLOCKS - 1);
            let filter = json!({
                "address": [USDT, USDC],
                "topics": [FLOWS.map(|flow| flow.topic)],
                "fromBlock": format!("{:#x}", seen.next),
                "toBlock": format!("{last:#x}"),
            });
            let logs: Vec<Log> = self.ask("eth_getLogs", json!([filter])).await?;
            seen.add(&logs)?;
            seen.next = last + 1;
        }
        Ok(seen.records())
    }
}

impl Seen {
    /// Adds all of `logs`, oldest first, or none of them.
    fn add(&mut self, logs: &[Log]) -> Result<(), SourceError> {
        let Some(first) = logs.first() else {
            return Ok(());
        };
        let cut_hour = hour_of(first.at()?);
        let slices = logs.iter().filter_map(|log| log.slice().transpose());
        let slices: Vec<_> = slices.collect::<Result<_, _>>()?;
        let cut_hour = *self.cut_hour.get_or_insert(cut_hour);
        for slice in slices {
            let hour = hour_of(slice.at);
            if hour == cut_hour {
                continue;
            }
            let sum = self.hours.entry((hour, slice.flow)).or_insert(Sum {
                units: 0,
                slices: 0,
                at: slice.at,
                largest: 0,
                transaction: String::new(),
            });
            sum.units += slice.units;
            sum.slices += 1;
            if slice.units > sum.largest {
                sum.largest = slice.units;
                sum.transaction = slice.transaction;
            }
        }
        if let Some((&(newest, _), _)) = self.hours.last_key_value() {
            self.hours = self.hours.split_off(&(newest.saturating_sub(KEPT_MS), 0));
        }
        Ok(())
    }

    fn records(&self) -> Vec<Record> {
        let large = self.hours.iter().filter(|(_, sum)| sum.units >= LEAST);
        large
            .map(|(&(hour, flow), sum)| record(hour, &FLOWS[flow], sum))
            .collect()
    }
}

impl Log {
    fn at(&self) -> Result<u64, SourceError> {
        Ok(hex(&self.block_timestamp)? * 1000)
    }

    /// `None` for what no issuer did.
    fn slice(&self) -> Result<Option<Slice>, SourceError> {
        // An indexed address is padded to 32 bytes.
        let by = self.topics.get(1).and_then(|topic| topic.get(26..));
        let flow = FLOWS.iter().position(|flow| {
            flow.token.eq_ignore_ascii_case(&self.address)
                && self.topics.first().is_some_and(|topic| topic == flow.topic)
                && flow.by.is_none_or(|issuer| by == Some(&issuer[2..]))
        });
        let Some(flow) = flow else {
            return Ok(None);
        };
        let units = u128::from_str_radix(digits(&self.data)?, 16);
        Ok(Some(Slice {
            flow,
            units: units.map_err(|_| not_hex(&self.data))?,
            at: self.at()?,
            transaction: self.transaction_hash.clone(),
        }))
    }
}

fn hour_of(ms: u64) -> u64 {
    ms - ms % HOUR_MS
}

fn hex(text: &str) -> Result<u64, SourceError> {
    u64::from_str_radix(digits(text)?, 16).map_err(|_| not_hex(text))
}

fn digits(text: &str) -> Result<&str, SourceError> {
    text.strip_prefix("0x").ok_or_else(|| not_hex(text))
}

fn not_hex(text: &str) -> SourceError {
    SourceError::Data(format!("not a hexadecimal number: {text}"))
}

fn record(hour: u64, flow: &Flow, sum: &Sum) -> Record {
    let Flow {
        coin, issuer, verb, ..
    } = flow;
    let amount_usd = sum.units as f64 / UNITS as f64;
    let mut detail = match sum.slices {
        1 => String::new(),
        slices => format!("In {slices} transactions within an hour. "),
    };
    if let Some(caution) = flow.caution {
        detail = detail + caution + " ";
    }
    detail += "Only Ethereum is covered, not Tron or other chains.";
    Record {
        id: format!("{}:{coin}:{verb}:{hour}", SOURCE.id).to_lowercase(),
        source: SOURCE.id.into(),
        topic: None,
        exchange: None,
        kind: Kind::Stablecoin,
        importance: Importance::Low,
        title: format!("{issuer} {verb} {} {coin} on Ethereum", dollars(amount_usd)),
        detail: Some(detail),
        at: Some(sum.at),
        until: None,
        precision: Precision::Minute,
        tentative: false,
        published_at: Some(sum.at),
        assets: vec![coin.to_string()],
        url: Some(format!("https://etherscan.io/tx/{}", sum.transaction)),
        amount_usd: Some(amount_usd),
    }
}

/// `$53.2M`, `$250M`, `$2.5B`.
fn dollars(amount: f64) -> String {
    let (figure, unit) = if amount >= 999.95e6 {
        (format!("{:.2}", amount / 1e9), "B")
    } else {
        (format!("{:.1}", amount / 1e6), "M")
    };
    let figure = figure.trim_end_matches('0').trim_end_matches('.');
    format!("${figure}{unit}")
}
