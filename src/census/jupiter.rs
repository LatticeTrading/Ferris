//! Every open position on Jupiter Perps, read from the program's accounts on
//! Solana: SOL, BTC and ETH, longs and shorts alike against one pool.
//!
//! Upstream: any Solana RPC address (`SOLANA_RPC_URL`), by default the public
//! one, which allows 40 calls of a method in 10 seconds and 100 MB in 30, and
//! guarantees nothing (https://solana.com/docs/references/clusters). As
//! observed on 2026-12-27:
//!
//! - A position's account stays when the position is closed: 5,023 of 901,516
//!   were open, and no filter tells them apart. So a sweep asks for the size
//!   of all (41 MB compressed, 216 MB of JSON, read while it arrives) and then
//!   for the open ones whole, 100 at a time.
//! - The pool's custody accounts hold what is needed beside that: how much is
//!   open on either side, what borrowing has cost so far, and the fees. They
//!   and the prices are one small request, repeated every 40 seconds.
//!
//! No liquidation price is on chain. It is worked out as Jupiter's program
//! does it ([`liquidation_price`]; the layouts and the formula are from
//! https://github.com/julianfssen/jupiter-perps-anchor-idl-parsing): 145
//! positions of every market and side were within 0.02% of what
//! `perps-api.jup.ag/v1/positions` said.

use std::{
    collections::{HashMap, HashSet},
    io::BufReader,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine};
use reqwest::{header, StatusCode};
use serde::{
    de::{DeserializeOwned, IgnoredAny, SeqAccess, Visitor},
    Deserialize, Deserializer,
};
use serde_json::{json, Value};
use tokio::{sync::mpsc, time::Instant};

use super::{now, Account, Handle, Liquidation, MarginMode, Position, Stop, Venue};
use crate::hyperliquid_stats::Arriving;

const PROGRAM: &str = "PERPHjGBqRHArX4DySjwM6UJHiR3sWAatqfdBS2qQJu";
/// The first 8 bytes of every position's account.
const POSITION_KIND: &str = "VZMoMoKgZQb";
/// Where a position's size is in its account, and nothing in base64.
const SIZE_AT: usize = 161;
const NO_SIZE: &str = "AAAAAAAAAAA=";
/// Coins one can trade: their custody accounts and price feeds.
const MARKETS: [(&str, &str, &str); 3] = [
    (
        "SOL",
        "7xS2gz2bTp3fwCC7knJvUWTEU9Tycczu6VhJYKgi1wdz",
        "FYq2BWQ1V5P1WFBqr3qB2Kb5yHVvSv7upzKodgQE5zXh",
    ),
    (
        "BTC",
        "5Pv3gM9JrFFH883SWAhvJC9RPYmo8UNxuFtv5bMMALkm",
        "hUqAT1KQ7eW1i6Csp9CXYtpPfSAvi835V7wKi5fRfmC",
    ),
    (
        "ETH",
        "AQCGyheWPLeo6Qp9WpYS9m3Qj479t7R636N9ey1rEjEn",
        "AFZnHPzy4mvVCffrVwhewHbFc93uTHvDSFrVH7GtfXF1",
    ),
];
/// What else can back a position: USDC and USDT.
const STABLES: [&str; 2] = [
    "G18jKKXQwBbrHeiK3C9MRXhkHsLHf7XgCSisykV46EZa",
    "4vkNeXiYEUizLdrpdPS1eC2mccyM4NUPRtERrk6ZETkk",
];
const CLOCK: &str = "SysvarC1ock11111111111111111111111111111111";

/// Most accounts one request may name.
const BATCH: usize = 100;
/// Largest sweep accepted, about four times the largest observed.
const MAX_SWEEP_BYTES: usize = 1024 * 1024 * 1024;
const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;
const CHUNKS_AHEAD: usize = 16;
const SWEEP_TIMEOUT: Duration = Duration::from_secs(180);
const TIMEOUT: Duration = Duration::from_secs(20);
/// A small request is tried this often, so that a sweep isn't lost to it.
const TRIES: usize = 3;
const TRY_AGAIN: Duration = Duration::from_secs(5);
const LONGEST_WAIT: Duration = Duration::from_secs(30);
/// A price older than this, by Solana's clock, is none.
const MAX_PRICE_AGE: i64 = 60;
/// How far the positions read may be from what the pool counts, as a part of
/// it. More is no trading meanwhile but a layout that has changed.
const MAX_GAP: f64 = 0.1;

const USD: f64 = 1e6;
const BPS: u128 = 10_000;
/// One in the rates of the program.
const RATE: u128 = 1_000_000_000;
const HOURS_A_YEAR: u128 = 8_760;

#[derive(Debug, Clone)]
pub struct JupiterConfig {
    /// A Solana RPC address that answers `getProgramAccounts`.
    pub rpc_url: String,
    /// From the start of one sweep to the start of the next: less than the 30
    /// minutes after which a census without a reading counts as stale.
    pub sweep_every: Duration,
    /// How often marks and open interest are read, also while a sweep runs: one
    /// failure must not make them count as stale, which they do at 90 seconds.
    pub marks_every: Duration,
    /// Between two small requests of a sweep.
    pub pause: Duration,
    /// After a failed sweep; doubled with every further one, up to
    /// `sweep_every`.
    pub failure_backoff: Duration,
}

impl Default for JupiterConfig {
    fn default() -> Self {
        Self {
            rpc_url: "https://api.mainnet-beta.solana.com".into(),
            sweep_every: Duration::from_secs(28 * 60),
            marks_every: Duration::from_secs(40),
            pause: Duration::from_millis(300),
            failure_backoff: Duration::from_secs(300),
        }
    }
}

impl JupiterConfig {
    pub fn from_env() -> anyhow::Result<Self> {
        let mut config = Self::default();
        if let Ok(url) = std::env::var("SOLANA_RPC_URL") {
            let url = url.trim();
            anyhow::ensure!(
                reqwest::Url::parse(url).is_ok(),
                "SOLANA_RPC_URL is not an address"
            );
            config.rpc_url = url.into();
        }
        Ok(config)
    }
}

#[derive(Debug, thiserror::Error)]
enum RpcError {
    #[error("Solana's RPC is rate limiting requests")]
    Limited(Option<Duration>),
    #[error("Solana's RPC failed: {0}")]
    Request(String),
    #[error("Solana's RPC returned unexpected data: {0}")]
    Data(String),
}

/// An address may hold a key, so it stays out of the log.
fn failed(error: reqwest::Error) -> RpcError {
    RpcError::Request(error.without_url().to_string())
}

fn unexpected(why: impl std::fmt::Display) -> RpcError {
    RpcError::Data(why.to_string())
}

pub struct Jupiter {
    config: JupiterConfig,
    client: reqwest::Client,
}

#[async_trait]
impl Venue for Jupiter {
    fn id(&self) -> &'static str {
        "jupiter"
    }

    fn source(&self) -> (&'static str, &'static str) {
        ("Jupiter", "https://jup.ag/perps")
    }

    async fn run(self: Arc<Self>, census: Handle, mut stop: Stop) {
        tokio::select! {
            () = stop.stopped() => {}
            () = self.follow(&census) => {}
        }
    }
}

/// What the last sweep found, as far as the next one needs it.
struct Held {
    read_at: i64,
    owners: HashSet<String>,
    /// Average entry of the shorts, in the order of [`MARKETS`].
    short_entries: [Option<f64>; 3],
}

impl Held {
    fn new<'a>(
        read_at: i64,
        owners: HashSet<String>,
        positions: impl Iterator<Item = &'a Position>,
    ) -> Self {
        // Dollars at entry, and coins.
        let mut shorts = [(0.0, 0.0); 3];
        for position in positions.filter(|position| position.size < 0.0) {
            let market = MARKETS.iter().position(|(id, ..)| *id == position.market);
            if let (Some(market), Some(entry)) = (market, position.entry_price) {
                shorts[market].0 -= position.size * entry;
                shorts[market].1 -= position.size;
            }
        }
        Self {
            read_at,
            owners,
            short_entries: shorts.map(|(usd, coins)| (coins > 0.0).then(|| usd / coins)),
        }
    }

    fn restored(census: &Handle) -> Option<Self> {
        let accounts = census.restore().accounts;
        let read_at = accounts.iter().map(|account| account.read_at).max()?;
        let holding = || accounts.iter().filter(|it| !it.positions.is_empty());
        let owners = holding().map(|it| it.account.key.clone()).collect();
        let positions = holding().flat_map(|it| &it.positions);
        Some(Self::new(read_at, owners, positions))
    }
}

impl Jupiter {
    pub fn new(config: JupiterConfig) -> anyhow::Result<Self> {
        let client = reqwest::Client::builder()
            .user_agent("ferris-market-data-backend/jupiter")
            .build()?;
        Ok(Self { config, client })
    }

    async fn follow(&self, census: &Handle) {
        let mut held = Held::restored(census);
        // A restart is no reason to load everything again.
        let mut sweep_at = Instant::now();
        if let Some(held) = &held {
            let age = Duration::from_millis((now() - held.read_at).max(0) as u64);
            sweep_at += self.config.sweep_every.saturating_sub(age);
        }
        let mut backoff = self.config.failure_backoff;
        loop {
            let started = Instant::now();
            if started >= sweep_at {
                let marks = async {
                    loop {
                        tokio::time::sleep(self.config.marks_every).await;
                        self.read_marks(census, held.as_ref()).await;
                    }
                };
                let swept = tokio::select! {
                    swept = self.sweep(census, held.as_ref()) => swept,
                    never = marks => never,
                };
                match swept {
                    Ok(found) => {
                        held = Some(found);
                        backoff = self.config.failure_backoff;
                        sweep_at = started + self.config.sweep_every;
                    }
                    Err(error) => {
                        tracing::warn!(%error, "Jupiter's positions were not read");
                        sweep_at = Instant::now() + backoff;
                        backoff = (backoff * 2).min(self.config.sweep_every);
                    }
                }
            } else {
                self.read_marks(census, held.as_ref()).await;
            }
            let marks_at = Instant::now() + self.config.marks_every;
            tokio::time::sleep_until(marks_at.min(sweep_at)).await;
        }
    }

    /// Before the first sweep there is nothing they are of.
    async fn read_marks(&self, census: &Handle, held: Option<&Held>) {
        let Some(held) = held else {
            return;
        };
        match self.pool().await {
            Ok(pool) => pool.feed(census, held),
            Err(error) => tracing::warn!(%error, "Jupiter's marks were not read"),
        }
    }

    /// Reads every position and feeds the census, or changes nothing.
    async fn sweep(&self, census: &Handle, last: Option<&Held>) -> Result<Held, RpcError> {
        let keys = self.open_accounts().await?;
        let mut open = Vec::with_capacity(keys.len());
        for batch in keys.chunks(BATCH) {
            let accounts = self.accounts(batch).await?;
            // One without a size was closed since.
            let read = accounts.iter().flatten().filter_map(|it| OnChain::read(it));
            open.extend(read.filter(|position| position.size > 0));
            tokio::time::sleep(self.config.pause).await;
        }
        let pool = self.pool().await?;
        pool.check(&open)?;
        let read_at = now();

        let mut owners: HashMap<String, Vec<Position>> = HashMap::new();
        for position in &open {
            let owner = base58(&position.owner);
            owners
                .entry(owner)
                .or_default()
                .push(pool.position(position));
        }
        let held = Held::new(
            read_at,
            owners.keys().cloned().collect(),
            owners.values().flatten(),
        );
        pool.feed(census, &held);
        for (owner, positions) in owners {
            // Every position is read, so who is new held nothing last time.
            if let Some(last) = last.filter(|last| !last.owners.contains(&owner)) {
                census.positions(&owner, last.read_at, Vec::new());
            }
            census.account(Account {
                key: owner.clone(),
                address: Some(owner.clone()),
                ..Account::default()
            });
            census.positions(&owner, read_at, positions);
        }
        for owner in last.iter().flat_map(|last| &last.owners) {
            if !held.owners.contains(owner) {
                census.positions(owner, read_at, Vec::new());
            }
        }
        census.first_pass_done();
        Ok(held)
    }

    /// The accounts of all positions that have a size.
    async fn open_accounts(&self) -> Result<Vec<String>, RpcError> {
        let options = json!({
            "encoding": "base64",
            "commitment": "confirmed",
            "dataSlice": {"offset": SIZE_AT, "length": 8},
            "filters": [{"memcmp": {"offset": 0, "bytes": POSITION_KIND}}],
        });
        let request = self.request("getProgramAccounts", json!([PROGRAM, options]));
        let mut response = answered(request.timeout(SWEEP_TIMEOUT)).await?;

        let (chunks, arriving) = mpsc::channel(CHUNKS_AHEAD);
        let parser = tokio::task::spawn_blocking(move || {
            serde_json::from_reader(BufReader::new(Arriving::new(arriving)))
        });
        let mut length = 0;
        while let Some(chunk) = response.chunk().await.map_err(failed)? {
            length += chunk.len();
            if length > MAX_SWEEP_BYTES {
                return Err(unexpected("the sweep is too large"));
            }
            if chunks.send(chunk).await.is_err() {
                // The parser gave up, and says why below.
                break;
            }
        }
        drop(chunks);
        let reply: Reply<OpenAccounts> = parser.await.map_err(unexpected)?.map_err(unexpected)?;
        let OpenAccounts(open) = reply.result()?;
        if open.is_empty() {
            return Err(unexpected("no position is open"));
        }
        Ok(open)
    }

    /// Of each key what its account holds, `None` where there is none.
    async fn accounts<K: serde::Serialize>(
        &self,
        keys: &[K],
    ) -> Result<Vec<Option<Vec<u8>>>, RpcError> {
        #[derive(Deserialize)]
        struct Accounts {
            value: Vec<Option<Data>>,
        }
        #[derive(Deserialize)]
        struct Data {
            data: (String, IgnoredAny),
        }

        let options = json!({"encoding": "base64", "commitment": "confirmed"});
        let params = json!([keys, options]);
        let mut tries = 1;
        let accounts: Accounts = loop {
            let error = match self.ask("getMultipleAccounts", &params).await {
                Ok(accounts) => break accounts,
                Err(error) => error,
            };
            if tries == TRIES {
                return Err(error);
            }
            tries += 1;
            let wait = match error {
                RpcError::Limited(Some(wait)) => wait.min(LONGEST_WAIT),
                _ => TRY_AGAIN,
            };
            tokio::time::sleep(wait).await;
        };
        if accounts.value.len() != keys.len() {
            return Err(unexpected("not as many accounts as asked for"));
        }
        let decoded = accounts.value.into_iter().map(|account| {
            let decoded = account.map(|account| STANDARD.decode(account.data.0));
            decoded.transpose().map_err(unexpected)
        });
        decoded.collect()
    }

    async fn ask<T: DeserializeOwned>(&self, method: &str, params: &Value) -> Result<T, RpcError> {
        let request = self.request(method, params.clone());
        let mut response = answered(request.timeout(TIMEOUT)).await?;
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(failed)? {
            if bytes.len() + chunk.len() > MAX_BODY_BYTES {
                return Err(unexpected("the reply is too large"));
            }
            bytes.extend_from_slice(&chunk);
        }
        let reply: Reply<T> = serde_json::from_slice(&bytes).map_err(unexpected)?;
        reply.result()
    }

    fn request(&self, method: &str, params: Value) -> reqwest::RequestBuilder {
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        self.client.post(&self.config.rpc_url).json(&body)
    }

    async fn pool(&self) -> Result<Pool, RpcError> {
        let custodies = MARKETS.iter().map(|(_, custody, _)| *custody);
        let feeds = MARKETS.iter().map(|(_, _, feed)| *feed);
        let keys: Vec<&str> = (custodies.chain(STABLES))
            .chain(feeds)
            .chain([CLOCK])
            .collect();
        let accounts = self.accounts(&keys).await?;
        Pool::read(&accounts).ok_or_else(|| unexpected("the pool's accounts cannot be read"))
    }
}

async fn answered(request: reqwest::RequestBuilder) -> Result<reqwest::Response, RpcError> {
    let response = request.send().await.map_err(failed)?;
    let status = response.status();
    if status == StatusCode::TOO_MANY_REQUESTS {
        let wait = response.headers().get(header::RETRY_AFTER);
        let seconds = wait.and_then(|value| value.to_str().ok()?.trim().parse().ok());
        return Err(RpcError::Limited(seconds.map(Duration::from_secs)));
    }
    if !status.is_success() {
        return Err(RpcError::Request(format!("HTTP {}", status.as_u16())));
    }
    Ok(response)
}

#[derive(Deserialize)]
struct Reply<T> {
    result: Option<T>,
    error: Option<Refusal>,
}

#[derive(Deserialize)]
struct Refusal {
    message: String,
}

impl<T> Reply<T> {
    fn result(self) -> Result<T, RpcError> {
        match (self.result, self.error) {
            (Some(result), _) => Ok(result),
            (None, Some(error)) => Err(RpcError::Request(error.message)),
            (None, None) => Err(unexpected("the reply has no result")),
        }
    }
}

/// The keys of the accounts with a size, out of a list of all.
struct OpenAccounts(Vec<String>);

impl<'de> Deserialize<'de> for OpenAccounts {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Row {
            pubkey: String,
            account: Slice,
        }
        #[derive(Deserialize)]
        struct Slice {
            data: (IsOpen, IgnoredAny),
        }
        struct IsOpen(bool);

        impl<'de> Deserialize<'de> for IsOpen {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                struct Text;
                impl Visitor<'_> for Text {
                    type Value = IsOpen;
                    fn expecting(&self, to: &mut std::fmt::Formatter) -> std::fmt::Result {
                        to.write_str("an account's data")
                    }
                    fn visit_str<E>(self, data: &str) -> Result<IsOpen, E> {
                        Ok(IsOpen(data != NO_SIZE))
                    }
                }
                deserializer.deserialize_str(Text)
            }
        }

        struct Rows;
        impl<'de> Visitor<'de> for Rows {
            type Value = OpenAccounts;
            fn expecting(&self, to: &mut std::fmt::Formatter) -> std::fmt::Result {
                to.write_str("a list of accounts")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut rows: A) -> Result<OpenAccounts, A::Error> {
                let mut open = Vec::new();
                while let Some(row) = rows.next_element::<Row>()? {
                    if row.account.data.0 .0 {
                        open.push(row.pubkey);
                    }
                }
                Ok(OpenAccounts(open))
            }
        }
        deserializer.deserialize_seq(Rows)
    }
}

fn bytes_at<const N: usize>(account: &[u8], at: usize) -> Option<[u8; N]> {
    account.get(at..at + N)?.try_into().ok()
}

fn u64_at(account: &[u8], at: usize) -> Option<u64> {
    bytes_at(account, at).map(u64::from_le_bytes)
}

fn i64_at(account: &[u8], at: usize) -> Option<i64> {
    bytes_at(account, at).map(i64::from_le_bytes)
}

fn u128_at(account: &[u8], at: usize) -> Option<u128> {
    bytes_at(account, at).map(u128::from_le_bytes)
}

/// How Solana writes an address.
fn base58(bytes: &[u8; 32]) -> String {
    const DIGITS: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
    // Least significant first.
    let mut digits: Vec<u8> = Vec::with_capacity(44);
    for byte in bytes {
        let mut carry = u32::from(*byte);
        for digit in &mut digits {
            carry += u32::from(*digit) << 8;
            *digit = (carry % 58) as u8;
            carry /= 58;
        }
        while carry > 0 {
            digits.push((carry % 58) as u8);
            carry /= 58;
        }
    }
    let zeros = bytes.iter().take_while(|byte| **byte == 0).count();
    (std::iter::repeat_n(0, zeros).chain(digits.into_iter().rev()))
        .map(|digit| DIGITS[usize::from(digit)] as char)
        .collect()
}

/// A position as its account has it. Dollars and prices are in millionths.
#[derive(Debug, Clone)]
struct OnChain {
    owner: [u8; 32],
    /// In [`MARKETS`].
    market: usize,
    /// In [`Pool::custodies`]; `None` for one nobody here knows.
    collateral: Option<usize>,
    short: bool,
    entry: u64,
    /// At entry.
    size: u64,
    margin: u64,
    /// Where the interest of the collateral stood when it was last paid.
    interest_paid: u128,
    /// What the pool set aside for it, in the smallest unit of the coin.
    locked: u64,
}

impl OnChain {
    /// `None` for one in no market of [`MARKETS`] too.
    fn read(account: &[u8]) -> Option<Self> {
        let custody = |at| -> Option<Option<usize>> {
            let key = base58(&bytes_at(account, at)?);
            let markets = MARKETS.iter().map(|(_, custody, _)| *custody);
            Some(markets.chain(STABLES).position(|known| known == key))
        };
        Some(Self {
            owner: bytes_at(account, 8)?,
            market: custody(72)?.filter(|market| *market < MARKETS.len())?,
            collateral: custody(104)?,
            short: match account.get(152)? {
                1 => false,
                2 => true,
                _ => return None,
            },
            entry: u64_at(account, 153).filter(|price| *price > 0)?,
            size: u64_at(account, SIZE_AT)?,
            margin: u64_at(account, 169)?,
            interest_paid: u128_at(account, 185)?,
            locked: u64_at(account, 201)?,
        })
    }
}

/// What the pool says of one of its tokens.
#[derive(Debug, Clone)]
struct Custody {
    decimals: u8,
    impact_scalar: u64,
    max_leverage_bps: u64,
    owned: u64,
    locked: u64,
    /// Dollars at entry, in millionths.
    shorts: u64,
    interest: u128,
    interest_at: i64,
    /// Of a fixed rate; 0 where [`Self::curve`] applies.
    hourly_dbps: u64,
    close_fee_bps: u64,
    /// Yearly rate in basis points at no use, at all of it and at the target,
    /// and the target.
    curve: [u64; 4],
    lent: u128,
    lent_interest: u128,
}

impl Custody {
    fn read(account: &[u8]) -> Option<Self> {
        let number = |at| u64_at(account, at);
        // What the formulas divide by.
        let positive = |at| number(at).filter(|number| *number > 0);
        Some(Self {
            decimals: *account.get(104)?,
            // Of a stable, nothing is traded.
            impact_scalar: number(151)?,
            max_leverage_bps: positive(175)?,
            owned: number(222)?,
            locked: number(230)?,
            shorts: number(246)?,
            interest: u128_at(account, 262)?,
            interest_at: i64_at(account, 278)?,
            hourly_dbps: number(286)?,
            close_fee_bps: number(304)?,
            curve: [number(352)?, number(360)?, number(368)?, positive(376)?],
            lent: u128_at(account, 1004)?,
            lent_interest: u128_at(account, 1020)?,
        })
    }

    /// What borrowing one costs an hour, in [`RATE`].
    fn hourly_rate(&self) -> u128 {
        let lent = self.lent.saturating_sub(self.lent_interest).div_ceil(RATE);
        let owned = u128::from(self.owned) + lent;
        let locked = u128::from(self.locked) + lent;
        if owned == 0 {
            return 0;
        }
        if self.hourly_dbps > 0 {
            let hourly = u128::from(self.hourly_dbps) * RATE / 100_000;
            return (locked * hourly).div_ceil(owned);
        }
        let [least, most, at_target, target] = self.curve.map(u128::from);
        let used = locked * RATE / owned;
        let yearly_bps = if used <= target {
            least + (at_target.saturating_sub(least) * used).div_ceil(target)
        } else {
            let above = most.saturating_sub(at_target) * (used - target);
            at_target + above.div_ceil(RATE.saturating_sub(target).max(1))
        };
        yearly_bps * RATE / BPS / HOURS_A_YEAR
    }

    /// Where the interest stands at `at`, in seconds: the program adds it up
    /// only when somebody trades.
    fn interest_at(&self, at: i64) -> u128 {
        let since = (at - self.interest_at).max(0) as u128;
        self.interest + (self.hourly_rate() * since).div_ceil(3_600)
    }
}

/// The price at which what is left of the margin is the least the program
/// allows, after the borrow fee so far and the fee for closing. `market` is
/// the custody of the coin traded, `collateral` that of what backs it.
///
/// A long whose margin outlasts any fall has a price of 0 or less.
fn liquidation_price(position: &OnChain, market: &Custody, collateral: &Custody, at: i64) -> f64 {
    let size = u128::from(position.size);
    let interest = (collateral.interest_at(at)).saturating_sub(position.interest_paid);
    let borrowed = (interest * size).div_ceil(RATE);
    let impact_bps = (size * BPS).div_ceil(u128::from(market.impact_scalar).max(1));
    let closing = size * (u128::from(market.close_fee_bps) + impact_bps) / BPS;
    let least = size * BPS / u128::from(market.max_leverage_bps);
    let left = position.margin as f64 - (least + closing + borrowed) as f64;
    let entry = position.entry as f64 / USD;
    let away = left / position.size as f64 * entry;
    if position.short {
        entry + away
    } else {
        entry - away
    }
}

/// The pool at one moment.
struct Pool {
    /// Of [`MARKETS`], then of [`STABLES`].
    custodies: Vec<Custody>,
    marks: [f64; 3],
    /// Solana's clock, in seconds.
    at: i64,
}

impl Pool {
    /// From the accounts in the order [`Jupiter::pool`] asks for them.
    fn read(accounts: &[Option<Vec<u8>>]) -> Option<Self> {
        let account = |index: usize| accounts.get(index)?.as_deref();
        let feeds = MARKETS.len() + STABLES.len();
        let at = i64_at(account(feeds + MARKETS.len())?, 32)?;
        let mut marks = [0.0; 3];
        for (index, mark) in marks.iter_mut().enumerate() {
            let feed = account(feeds + index)?;
            if at - i64_at(feed, 177)? > MAX_PRICE_AGE {
                return None;
            }
            let exponent = i8::from_le_bytes(bytes_at(feed, 176)?);
            *mark = u64_at(feed, 168)? as f64 * 10f64.powi(exponent.into());
            if *mark <= 0.0 {
                return None;
            }
        }
        let custodies = (0..feeds).map(|index| Custody::read(account(index)?));
        Some(Self {
            custodies: custodies.collect::<Option<_>>()?,
            marks,
            at,
        })
    }

    /// Coins the pool has set aside for the longs. That is their size but for
    /// the spread at opening: the two were 0.01% apart in every market.
    fn long_coins(&self, market: usize, locked: u64) -> f64 {
        locked as f64 / 10f64.powi(self.custodies[market].decimals.into())
    }

    /// Whether the positions add up to what the pool counts.
    fn check(&self, open: &[OnChain]) -> Result<(), RpcError> {
        let (mut read, mut counted) = (0.0, 0.0);
        for (market, custody) in self.custodies.iter().take(MARKETS.len()).enumerate() {
            let longs = self.long_coins(market, custody.locked) * self.marks[market];
            counted += longs + custody.shorts as f64 / USD;
        }
        for position in open {
            read += if position.short {
                position.size as f64 / USD
            } else {
                self.long_coins(position.market, position.locked) * self.marks[position.market]
            };
        }
        if (read - counted).abs() > MAX_GAP * counted {
            return Err(unexpected(format!(
                "the positions add up to ${read:.0}, the pool counts ${counted:.0}"
            )));
        }
        Ok(())
    }

    fn position(&self, position: &OnChain) -> Position {
        let entry = position.entry as f64 / USD;
        let coins = position.size as f64 / position.entry as f64;
        let collateral = position.collateral.map(|index| &self.custodies[index]);
        let liquidation = match collateral {
            None => Liquidation::NotRead,
            Some(collateral) => {
                let market = &self.custodies[position.market];
                match liquidation_price(position, market, collateral, self.at) {
                    price if price > 0.0 => Liquidation::Price(price),
                    _ => Liquidation::None,
                }
            }
        };
        let leverage = position.size as f64 / position.margin as f64;
        Position {
            market: MARKETS[position.market].0.into(),
            size: if position.short { -coins } else { coins },
            entry_price: Some(entry),
            liquidation,
            leverage: (position.margin > 0).then(|| (leverage * 100.0).round() / 100.0),
            margin_mode: Some(MarginMode::Isolated),
        }
    }

    /// Marks and open interest. The pool counts its shorts in dollars at
    /// entry, so their average entry comes from the positions read: its own
    /// was 2.4% off on SOL.
    fn feed(&self, census: &Handle, held: &Held) {
        for (market, (id, ..)) in MARKETS.iter().enumerate() {
            let (custody, mark) = (&self.custodies[market], self.marks[market]);
            let long = self.long_coins(market, custody.locked) * mark;
            let entry = held.short_entries[market];
            let short = entry.map_or(0.0, |entry| custody.shorts as f64 / USD / entry * mark);
            census.market_sides(id, id, mark, long, short);
        }
    }
}

#[cfg(test)]
mod tests;
