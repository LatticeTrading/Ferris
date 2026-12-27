//! Bybit: https://bybit-exchange.github.io/docs/v5/market/tickers
//!
//! One reply has all options of a coin, with volatilities as fractions and
//! greeks. When a contract expires is only in the list of instruments: options
//! on coins do at 08:00 UTC, those on stocks when New York closes.

use std::{collections::HashMap, sync::Arc};

use serde::{de::DeserializeOwned, Deserialize};

use super::{
    chain::{Chain, Contract, Underlying},
    math::Greeks,
    upstream::{Known, Loose, Slot, Slots, Upstream},
    Answer, OptionsConfig, OptionsError, Venue, LIST_MAX_STALE,
};
use crate::{
    coins,
    models::AssetClass,
    proxy_cache::{self, now_ms, Downloads, Snapshot},
};

/// Of the account's limit and of the address's.
const TOO_MANY_REQUESTS: [i64; 2] = [10_006, 10_018];
/// The most instruments a page can have.
const PAGE: &str = "1000";
const MAX_PAGES: usize = 10;

#[derive(Deserialize)]
struct Reply<T> {
    #[serde(rename = "retCode")]
    code: i64,
    #[serde(rename = "retMsg", default)]
    message: String,
    result: Option<T>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct List<T> {
    pub list: Vec<T>,
    next_page_cursor: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct BaseCoin {
    base_coin: String,
    quote_coin: String,
    settle_coin: String,
    /// 0 for coins, 2 for what trades like a stock.
    underlying_type: Option<u8>,
    /// 1 if something is listed.
    has_symbol: Option<u8>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct Ticker {
    symbol: String,
    bid1_price: Loose,
    ask1_price: Loose,
    mark_price: Loose,
    bid1_iv: Loose,
    ask1_iv: Loose,
    mark_iv: Loose,
    index_price: Loose,
    underlying_price: Loose,
    open_interest: Loose,
    #[serde(rename = "volume24h")]
    volume: Loose,
    delta: Loose,
    gamma: Loose,
    vega: Loose,
    theta: Loose,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct Instrument {
    symbol: String,
    delivery_time: Loose,
}

pub(super) fn underlyings(coins: Vec<BaseCoin>) -> Vec<Underlying> {
    let mut list: Vec<_> = coins
        .into_iter()
        .filter(|coin| coin.has_symbol != Some(0))
        .map(|coin| {
            let class = match coin.underlying_type {
                Some(0) => Some(AssetClass::Crypto),
                Some(2) => Some(AssetClass::Stock),
                _ => None,
            };
            let base = &coin.base_coin;
            Underlying {
                coin: coins::of(Venue::Bybit.id(), base, base, class).coin,
                id: coin.base_coin,
                settle: coin.settle_coin,
                quote: coin.quote_coin,
            }
        })
        .collect();
    super::sort(&mut list);
    list
}

/// `29JAN27` in `BTC-29JAN27-50000-C-USDT`.
fn date(symbol: &str) -> Option<&str> {
    symbol.split('-').nth(1)
}

/// When the contracts of each date expire.
pub(super) fn deliveries(instruments: &[Instrument]) -> HashMap<String, u64> {
    let times = instruments.iter().filter_map(|instrument| {
        let date = date(&instrument.symbol)?;
        Some((date.to_string(), instrument.delivery_time.time()?))
    });
    times.collect()
}

fn contract(row: &Ticker, deliveries: &HashMap<String, u64>) -> Option<Contract> {
    let mut parts = row.symbol.split('-').skip(1);
    let expiry = *deliveries.get(parts.next()?)?;
    let strike = parts.next()?.parse().ok()?;
    let is_call = match parts.next()? {
        "C" => true,
        "P" => false,
        _ => return None,
    };
    let percent = |fraction: Loose| fraction.positive().map(|value| value * 100.0);
    Some(Contract {
        id: row.symbol.clone(),
        expiry,
        strike,
        is_call,
        forward: row.underlying_price.positive(),
        mark_iv: percent(row.mark_iv),
        bid_iv: percent(row.bid1_iv),
        ask_iv: percent(row.ask1_iv),
        mark: row.mark_price.positive(),
        bid: row.bid1_price.positive(),
        ask: row.ask1_price.positive(),
        open_interest: row.open_interest.0,
        volume: row.volume.0,
        greeks: Greeks {
            delta: row.delta.0,
            gamma: row.gamma.0,
            vega: row.vega.0,
            theta: row.theta.0,
        },
    })
}

pub(super) fn project(
    underlying: Underlying,
    rows: &[Ticker],
    deliveries: &HashMap<String, u64>,
    now: u64,
) -> Chain {
    let index = rows.iter().find_map(|row| row.index_price.positive());
    let contracts = rows.iter().filter_map(|row| contract(row, deliveries));
    Chain::new(underlying, index, contracts.collect(), now)
}

#[derive(Default)]
struct Coin {
    chain: Arc<Slot<Arc<Chain>>>,
    /// By date.
    deliveries: Known<u64>,
}

pub(super) struct Bybit {
    upstream: Upstream,
    config: OptionsConfig,
    list: Arc<Slot<Vec<Underlying>>>,
    coins: Slots<Coin>,
    downloads: Downloads,
}

impl Bybit {
    pub fn new(config: &OptionsConfig) -> Result<Self, OptionsError> {
        Ok(Self {
            upstream: Upstream::new("Bybit", &config.bybit_base_url, config)?,
            config: config.clone(),
            list: Arc::default(),
            coins: Slots::default(),
            downloads: Downloads::new(3, config.request_timeout),
        })
    }

    async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, &str)],
    ) -> Result<List<T>, OptionsError> {
        let reply: Reply<List<T>> = self.upstream.get(path, query).await?;
        match (reply.code, reply.result) {
            (0, Some(list)) => Ok(list),
            (code, _) if TOO_MANY_REQUESTS.contains(&code) => Err(self.upstream.refused(None)),
            (code, _) => Err(self
                .upstream
                .unexpected(format!("{} ({code})", reply.message))),
        }
    }

    pub async fn underlyings(self: &Arc<Self>) -> Result<Snapshot<Vec<Underlying>>, OptionsError> {
        let policy = self.config.list_policy("Bybit's list of options");
        let read = proxy_cache::read(&self.list, &self.downloads, policy, "list", || {
            let bybit = self.clone();
            async move {
                let coins: List<BaseCoin> = bybit.get("/v5/market/option-base-coins", &[]).await?;
                let list = underlyings(coins.list);
                if list.is_empty() {
                    return Err(bybit.upstream.unexpected("no coins"));
                }
                Ok(list)
            }
        });
        self.upstream.soon(&self.list, LIST_MAX_STALE, read).await
    }

    /// `None` if Bybit has no such chain.
    pub async fn chain(self: &Arc<Self>, id: &str) -> Result<Option<Answer>, OptionsError> {
        let list = self.underlyings().await?;
        let Some(underlying) = list.data.iter().find(|one| one.id == id) else {
            return Ok(None);
        };
        let coin = self.coins.get(id, Coin::default);
        let policy = self.config.chain_policy("Bybit options");
        let read = proxy_cache::read_refreshed(&coin.chain, &self.downloads, policy, id, || {
            let (bybit, coin, underlying) = (self.clone(), coin.clone(), underlying.clone());
            async move { bybit.fetch(&coin, underlying).await.map(Arc::new) }
        });
        let chain = read.await?;
        Ok(Some(Answer {
            chain: Arc::clone(&chain.data),
            fetched_at: chain.fetched_at,
            stale: chain.stale,
            open_interest_at: Some(chain.fetched_at),
        }))
    }

    async fn fetch(&self, coin: &Coin, underlying: Underlying) -> Result<Chain, OptionsError> {
        let now = now_ms();
        let query = [("category", "option"), ("baseCoin", &*underlying.id)];
        let tickers: List<Ticker> = self.get("/v5/market/tickers", &query).await?;
        let dates = tickers.list.iter().filter_map(|row| date(&row.symbol));
        let known = match coin.deliveries.of(dates) {
            Some(known) => known,
            None => coin
                .deliveries
                .set(deliveries(&self.instruments(&underlying.id).await?)),
        };
        let chain = project(underlying, &tickers.list, &known, now);
        if chain.contracts.is_empty() {
            return Err(self.upstream.unexpected("no options"));
        }
        Ok(chain)
    }

    async fn instruments(&self, coin: &str) -> Result<Vec<Instrument>, OptionsError> {
        let (mut all, mut cursor) = (Vec::new(), String::new());
        for _ in 0..MAX_PAGES {
            let query = [
                ("category", "option"),
                ("baseCoin", coin),
                ("limit", PAGE),
                ("cursor", &cursor),
            ];
            let page: List<Instrument> = self.get("/v5/market/instruments-info", &query).await?;
            all.extend(page.list);
            cursor = page.next_page_cursor.unwrap_or_default();
            if cursor.is_empty() {
                return Ok(all);
            }
        }
        Err(self.upstream.unexpected("the instruments do not end"))
    }
}
