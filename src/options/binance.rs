//! Binance: https://developers.binance.com/docs/derivatives/option/market-data
//!
//! Marks and quotes come for all contracts at once, the index by coin and open
//! interest by coin and expiry. Checked against live replies on 2026-12-27,
//! with contracts of 100 XRP and 1,000 DOGE:
//!
//! - prices are for a contract, greeks for a coin;
//! - volume counts contracts, open interest coins;
//! - volume is that of the 24 hours before the last trade, not before now.
//!
//! There is no forward, so it is read from calls and puts of the same strike.

use std::{collections::HashMap, sync::Arc, time::Duration};

use futures_util::{stream, StreamExt};
use serde::Deserialize;

use super::{
    chain::{Chain, Contract, Underlying, YEAR_MS},
    math::{self, Greeks},
    upstream::{Known, Loose, Slot, Slots, Upstream},
    Answer, OptionsConfig, OptionsError, Venue, CHAIN_MAX_STALE, LIST_MAX_STALE,
};
use crate::{
    coins,
    models::AssetClass,
    proxy_cache::{self, now_ms, Downloads, Policy, Snapshot},
};

const DAY_MS: u64 = 86_400_000;
/// Strikes nearest the index that say what the forward is.
const PARITY_STRIKES: usize = 5;
/// Requests for open interest that run at once.
const EXPIRIES_AT_ONCE: usize = 4;
/// Open interest goes with its own time, so an old one is still worth showing.
const OPEN_INTEREST_MAX_STALE: Duration = Duration::from_secs(3_600);
/// How soon the expiries are read again when one failed.
const INCOMPLETE_TTL: Duration = Duration::from_secs(30);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Info {
    option_contracts: Vec<Pair>,
    option_symbols: Vec<Symbol>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Pair {
    base_asset: String,
    quote_asset: String,
    settle_asset: String,
    /// `BTCUSDT`
    underlying: String,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Symbol {
    symbol: String,
    side: String,
    strike_price: Loose,
    expiry_date: Loose,
    /// Coins in a contract.
    unit: Loose,
    underlying: String,
    underlying_type: String,
}

/// What the list says of a contract.
#[derive(Debug, Clone)]
pub(super) struct Listed {
    underlying: Arc<Underlying>,
    /// Its index, `BTCUSDT`.
    index: Arc<str>,
    expiry: u64,
    strike: f64,
    is_call: bool,
    unit: f64,
}

pub(super) fn listed(info: Info) -> HashMap<String, Listed> {
    let pairs: HashMap<&str, &Pair> = info
        .option_contracts
        .iter()
        .map(|pair| (pair.underlying.as_str(), pair))
        .collect();
    let mut chains: HashMap<&str, (Arc<Underlying>, Arc<str>)> = HashMap::new();
    let mut list = HashMap::with_capacity(info.option_symbols.len());
    for symbol in &info.option_symbols {
        let Some(pair) = pairs.get(symbol.underlying.as_str()) else {
            continue;
        };
        let is_call = match symbol.side.as_str() {
            "CALL" => true,
            "PUT" => false,
            _ => continue,
        };
        let (Some(expiry), Some(strike), Some(unit)) = (
            symbol.expiry_date.time(),
            symbol.strike_price.positive(),
            symbol.unit.positive(),
        ) else {
            continue;
        };
        let (underlying, index) = chains.entry(&pair.underlying).or_insert_with(|| {
            let class = match symbol.underlying_type.as_str() {
                "CRYPTO" => Some(AssetClass::Crypto),
                "COMMODITY" => Some(AssetClass::Commodity),
                _ => None,
            };
            let base = &pair.base_asset;
            let underlying = Underlying {
                id: base.clone(),
                coin: coins::of(Venue::Binance.id(), &pair.underlying, base, class).coin,
                settle: pair.settle_asset.clone(),
                quote: pair.quote_asset.clone(),
            };
            (Arc::new(underlying), pair.underlying.as_str().into())
        });
        let contract = Listed {
            underlying: underlying.clone(),
            index: index.clone(),
            expiry,
            strike,
            is_call,
            unit,
        };
        list.insert(symbol.symbol.clone(), contract);
    }
    list
}

fn underlyings(list: &HashMap<String, Listed>) -> Vec<Underlying> {
    let mut all: Vec<_> = list.values().map(|c| (*c.underlying).clone()).collect();
    super::sort(&mut all);
    all.dedup();
    all
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct Mark {
    symbol: String,
    mark_price: Loose,
    #[serde(rename = "markIV")]
    mark_iv: Loose,
    #[serde(rename = "bidIV")]
    bid_iv: Loose,
    #[serde(rename = "askIV")]
    ask_iv: Loose,
    delta: Loose,
    gamma: Loose,
    vega: Loose,
    theta: Loose,
    risk_free_interest: Loose,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct Ticker {
    symbol: String,
    bid_price: Loose,
    ask_price: Loose,
    /// Of the 24 hours before the last trade.
    volume: Loose,
    /// The first trade it counts.
    open_time: Loose,
    /// The last trade. Missing if there never was one.
    close_time: Loose,
}

/// A contract without its open interest and forward, and the yearly rate its
/// price is discounted with.
#[derive(Debug, Clone)]
struct Quoted {
    contract: Contract,
    rate: f64,
}

/// All that is quoted on one underlying.
#[derive(Debug)]
pub(super) struct Quotes {
    underlying: Arc<Underlying>,
    index: Arc<str>,
    contracts: Vec<Quoted>,
}

/// By the id of the underlying.
pub(super) fn quotes(
    marks: &[Mark],
    tickers: &[Ticker],
    list: &HashMap<String, Listed>,
    now: u64,
) -> HashMap<String, Quotes> {
    let tickers: HashMap<&str, &Ticker> = tickers
        .iter()
        .map(|ticker| (ticker.symbol.as_str(), ticker))
        .collect();
    let mut chains: HashMap<String, Quotes> = HashMap::new();
    for mark in marks {
        let Some(listed) = list.get(&mark.symbol).filter(|c| c.expiry > now) else {
            continue;
        };
        let ticker = tickers.get(mark.symbol.as_str());
        // It writes 0.0000006 where no volatility gives the price.
        let percent = |fraction: Loose| {
            let percent = fraction.positive()? * 100.0;
            (percent >= 0.01).then_some(percent)
        };
        let dollars = |price: Loose| price.positive().map(|price| price / listed.unit);
        let bid = ticker.and_then(|ticker| dollars(ticker.bid_price));
        let ask = ticker.and_then(|ticker| dollars(ticker.ask_price));
        let volume = ticker.and_then(|ticker| {
            let is_of_today = |time: Option<u64>| time.is_some_and(|time| time + DAY_MS > now);
            if !is_of_today(ticker.close_time.time()) {
                return Some(0.0);
            }
            // How much of it is older than a day, nobody says.
            let volume = ticker.volume.0? * listed.unit;
            is_of_today(ticker.open_time.time()).then_some(volume)
        });
        let contract = Contract {
            id: mark.symbol.clone(),
            expiry: listed.expiry,
            strike: listed.strike,
            is_call: listed.is_call,
            forward: None,
            mark_iv: percent(mark.mark_iv),
            bid_iv: bid.and_then(|_| percent(mark.bid_iv)),
            ask_iv: ask.and_then(|_| percent(mark.ask_iv)),
            mark: dollars(mark.mark_price),
            bid,
            ask,
            open_interest: None,
            volume,
            greeks: Greeks {
                delta: mark.delta.0,
                gamma: mark.gamma.0,
                vega: mark.vega.0,
                theta: mark.theta.0,
            },
        };
        let quotes = chains
            .entry(listed.underlying.id.clone())
            .or_insert_with(|| Quotes {
                underlying: listed.underlying.clone(),
                index: listed.index.clone(),
                contracts: Vec::new(),
            });
        quotes.contracts.push(Quoted {
            contract,
            rate: mark.risk_free_interest.0.unwrap_or(0.0),
        });
    }
    chains
}

/// What a call costs more than the put of its strike is the forward less the
/// strike, discounted.
fn forward(contracts: &[&Quoted], index: Option<f64>, now: u64) -> Option<f64> {
    let puts: HashMap<u64, f64> = contracts
        .iter()
        .filter(|quoted| !quoted.contract.is_call)
        .filter_map(|quoted| Some((quoted.contract.strike.to_bits(), quoted.contract.mark?)))
        .collect();
    let mut pairs: Vec<(f64, f64)> = contracts
        .iter()
        .filter(|quoted| quoted.contract.is_call)
        .filter_map(|quoted| {
            let Contract { strike, expiry, .. } = quoted.contract;
            let years = (expiry - now) as f64 / YEAR_MS;
            let ahead = quoted.contract.mark? - puts.get(&strike.to_bits())?;
            let forward = strike + ahead * (quoted.rate * years).exp();
            // Without an index, where call and put cost the same is near it.
            let distance = index.map_or(ahead, |index| strike - index).abs();
            Some((distance, forward))
        })
        .collect();
    pairs.sort_by(|a, b| a.0.total_cmp(&b.0));
    pairs.truncate(PARITY_STRIKES);
    math::median(pairs.into_iter().map(|(_, forward)| forward).collect())
}

/// Coins open in each contract.
pub(super) struct OpenInterest {
    pub coins: HashMap<String, f64>,
    /// When the oldest of them was counted. `None` if there are none.
    pub at: Option<u64>,
    /// An expiry could not be read.
    pub is_incomplete: bool,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct Open {
    symbol: String,
    /// In coins, though everything else that is counted is in contracts.
    sum_open_interest: Loose,
    timestamp: Loose,
}

impl OpenInterest {
    pub fn project(rows: &[Open], is_incomplete: bool) -> Self {
        Self {
            coins: rows
                .iter()
                .filter_map(|row| Some((row.symbol.clone(), row.sum_open_interest.0?)))
                .collect(),
            at: rows.iter().filter_map(|row| row.timestamp.time()).min(),
            is_incomplete,
        }
    }
}

pub(super) fn chain(
    quotes: &Quotes,
    index: Option<f64>,
    open_interest: Option<&OpenInterest>,
    now: u64,
) -> Chain {
    let mut expiries: HashMap<u64, Vec<&Quoted>> = HashMap::new();
    for quoted in &quotes.contracts {
        expiries
            .entry(quoted.contract.expiry)
            .or_default()
            .push(quoted);
    }
    let mut contracts = Vec::with_capacity(quotes.contracts.len());
    for of_expiry in expiries.into_values() {
        let forward = forward(&of_expiry, index, now);
        contracts.extend(of_expiry.into_iter().map(|quoted| Contract {
            forward,
            open_interest:
                open_interest.and_then(|open| open.coins.get(&quoted.contract.id).copied()),
            ..quoted.contract.clone()
        }));
    }
    Chain::new((*quotes.underlying).clone(), index, contracts, now)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Index {
    index_price: Loose,
}

#[derive(Default)]
struct Coin {
    index: Arc<Slot<f64>>,
    open_interest: Arc<Slot<OpenInterest>>,
}

/// Quotes with the time their request left, which volatilities count from.
type Market = (u64, HashMap<String, Quotes>);

pub(super) struct Binance {
    upstream: Upstream,
    config: OptionsConfig,
    list: Arc<Slot<Vec<Underlying>>>,
    listed: Known<Listed>,
    market: Arc<Slot<Market>>,
    coins: Slots<Coin>,
    downloads: Downloads,
    /// Apart, so that no quote waits for a place while one of these hangs.
    indexes: Downloads,
    open_interests: Downloads,
}

impl Binance {
    pub fn new(config: &OptionsConfig) -> Result<Self, OptionsError> {
        Ok(Self {
            upstream: Upstream::new("Binance", &config.binance_base_url, config)?,
            config: config.clone(),
            list: Arc::default(),
            listed: Known::default(),
            market: Arc::default(),
            coins: Slots::default(),
            downloads: Downloads::new(4, config.request_timeout),
            indexes: Downloads::new(4, config.request_timeout),
            open_interests: Downloads::new(4, config.request_timeout),
        })
    }

    async fn read_list(&self) -> Result<Arc<HashMap<String, Listed>>, OptionsError> {
        let info: Info = self.upstream.get("/eapi/v1/exchangeInfo", &[]).await?;
        let list = listed(info);
        if list.is_empty() {
            return Err(self.upstream.unexpected("no options are listed"));
        }
        Ok(self.listed.set(list))
    }

    pub async fn underlyings(self: &Arc<Self>) -> Result<Snapshot<Vec<Underlying>>, OptionsError> {
        let policy = self.config.list_policy("Binance's list of options");
        let read = proxy_cache::read(&self.list, &self.downloads, policy, "list", || {
            let binance = self.clone();
            async move { Ok(underlyings(&*binance.read_list().await?)) }
        });
        self.upstream.soon(&self.list, LIST_MAX_STALE, read).await
    }

    async fn market(self: &Arc<Self>) -> Result<Snapshot<Market>, OptionsError> {
        let policy = self.config.chain_policy("Binance options");
        proxy_cache::read_refreshed(&self.market, &self.downloads, policy, "market", || {
            let binance = self.clone();
            async move {
                let now = now_ms();
                let upstream = &binance.upstream;
                let (marks, tickers): (Vec<Mark>, Vec<Ticker>) = tokio::try_join!(
                    upstream.get("/eapi/v1/mark", &[]),
                    upstream.get("/eapi/v1/ticker", &[]),
                )?;
                let names = marks.iter().map(|mark| mark.symbol.as_str());
                let list = match binance.listed.of(names) {
                    Some(list) => list,
                    None => binance.read_list().await?,
                };
                let quotes = quotes(&marks, &tickers, &list, now);
                if quotes.is_empty() {
                    return Err(upstream.unexpected("no options"));
                }
                Ok((now, quotes))
            }
        })
        .await
    }

    /// `None` if Binance has no such chain.
    pub async fn chain(self: &Arc<Self>, id: &str) -> Result<Option<Answer>, OptionsError> {
        let market = self.market().await?;
        let (now, quotes) = &*market.data;
        let Some(quotes) = quotes.get(id) else {
            return Ok(None);
        };
        let coin = self.coins.get(id, || Coin {
            index: Arc::default(),
            open_interest: Arc::new(Slot::with_validity(|open| {
                if open.is_incomplete {
                    INCOMPLETE_TTL
                } else {
                    Duration::MAX
                }
            })),
        });
        // A reply does without either: what they are for is `null` then.
        let (index, open_interest) = tokio::join!(
            self.index(&coin, &quotes.index),
            self.open_interest(&coin, id, quotes),
        );
        // The strikes nearest an old index may no longer be near the price.
        let is_index_stale = index.as_ref().is_ok_and(|index| index.stale);
        let index = index.ok().map(|index| *index.data);
        let open_interest = open_interest.ok().map(|open| open.data);
        Ok(Some(Answer {
            chain: Arc::new(chain(quotes, index, open_interest.as_deref(), *now)),
            fetched_at: market.fetched_at,
            stale: market.stale || is_index_stale,
            open_interest_at: open_interest.and_then(|open| open.at),
        }))
    }

    async fn index(
        self: &Arc<Self>,
        coin: &Coin,
        index: &Arc<str>,
    ) -> Result<Snapshot<f64>, OptionsError> {
        let policy = self.config.chain_policy("Binance's index");
        let read = proxy_cache::read_refreshed(&coin.index, &self.indexes, policy, index, || {
            let (binance, index) = (self.clone(), index.clone());
            async move {
                let query = [("underlying", &*index)];
                let reply: Index = binance.upstream.get("/eapi/v1/index", &query).await?;
                let price = reply.index_price.positive();
                price.ok_or_else(|| binance.upstream.unexpected("no index price"))
            }
        });
        self.upstream.soon(&coin.index, CHAIN_MAX_STALE, read).await
    }

    async fn open_interest(
        self: &Arc<Self>,
        coin: &Coin,
        id: &str,
        quotes: &Quotes,
    ) -> Result<Snapshot<OpenInterest>, OptionsError> {
        let policy = Policy {
            source: "Binance's open interest of options",
            ttl: self.config.open_interest_ttl,
            max_stale: OPEN_INTEREST_MAX_STALE,
            ..self.config.chain_policy("")
        };
        let (slot, places) = (&coin.open_interest, &self.open_interests);
        let read = proxy_cache::read_refreshed(slot, places, policy, id, || {
            // `270129` in `BTC-270129-50000-C`.
            let names = quotes.contracts.iter();
            let mut dates: Vec<String> = names
                .filter_map(|quoted| quoted.contract.id.split('-').nth(1))
                .map(String::from)
                .collect();
            dates.sort_unstable();
            dates.dedup();
            let (binance, id) = (self.clone(), id.to_string());
            async move { binance.fetch_open_interest(&id, dates).await }
        });
        self.upstream
            .soon(slot, OPEN_INTEREST_MAX_STALE, read)
            .await
    }

    async fn fetch_open_interest(
        &self,
        coin: &str,
        dates: Vec<String>,
    ) -> Result<OpenInterest, OptionsError> {
        let (mut rows, mut failure) = (Vec::new(), None);
        let mut replies = stream::iter(dates)
            .map(|date| async move {
                let query = [("underlyingAsset", coin), ("expiration", &*date)];
                self.upstream
                    .get::<Vec<Open>>("/eapi/v1/openInterest", &query)
                    .await
            })
            .buffer_unordered(EXPIRIES_AT_ONCE);
        while let Some(reply) = replies.next().await {
            match reply {
                Ok(more) => rows.extend(more),
                Err(error @ OptionsError::RateLimited { .. }) => return Err(error),
                // Its answer for an expiry it has no figures of.
                Err(OptionsError::UpstreamStatus { status: 400, .. }) => {}
                Err(error) => failure = Some(error),
            }
        }
        match failure {
            Some(error) if rows.is_empty() => Err(error),
            failure => {
                if let Some(error) = &failure {
                    tracing::warn!(%error, coin, "open interest of an expiry is missing");
                }
                Ok(OpenInterest::project(&rows, failure.is_some()))
            }
        }
    }
}
