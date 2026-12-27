//! Deribit: https://docs.deribit.com/#public-get_book_summary_by_currency
//!
//! One reply has all options of a currency. It has no greeks and no volatility
//! for bid and ask, so those are computed. Prices of the BTC and ETH chains are
//! in coins, each worth what its own row says. The USDC chains are priced in
//! dollars and come together under one currency.

use std::{collections::HashMap, sync::Arc};

use chrono::NaiveDate;
use serde::Deserialize;

use super::{
    chain::{Chain, Contract, Underlying, YEAR_MS},
    math,
    upstream::{Loose, Slot, Slots, Upstream},
    Answer, OptionsConfig, OptionsError, Venue, LIST_MAX_STALE,
};
use crate::{
    coins,
    models::AssetClass,
    proxy_cache::{self, now_ms, Downloads, Snapshot},
};

/// Deribit reports open interest this late, by its own documentation.
const OPEN_INTEREST_DELAY_MS: u64 = 8 * 3_600_000;
/// All expire at this hour, UTC.
const EXPIRY_HOUR: u32 = 8;
const USDC: &str = "USDC";
/// The chains that settle in their coin. The others are read from Deribit.
const COIN_SETTLED: [&str; 2] = ["BTC", "ETH"];

#[derive(Deserialize)]
pub(super) struct Reply<T> {
    pub result: T,
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub(super) struct Summary {
    instrument_name: String,
    bid_price: Loose,
    ask_price: Loose,
    mark_price: Loose,
    mark_iv: Loose,
    underlying_price: Loose,
    estimated_delivery_price: Loose,
    open_interest: Loose,
    volume: Loose,
}

/// `BTC_USDC-29DEC26-0d74-P`
struct Name<'a> {
    underlying: &'a str,
    expiry: u64,
    strike: f64,
    is_call: bool,
}

impl<'a> Name<'a> {
    fn read(name: &'a str) -> Option<Self> {
        let mut parts = name.split('-');
        let (underlying, date) = (parts.next()?, parts.next()?);
        let (strike, side) = (parts.next()?, parts.next()?);
        let date = NaiveDate::parse_from_str(date, "%d%b%y").ok()?;
        let expiry = date.and_hms_opt(EXPIRY_HOUR, 0, 0)?.and_utc();
        Some(Self {
            underlying,
            expiry: expiry.timestamp_millis().try_into().ok()?,
            // A `d` is the decimal point.
            strike: strike.replace('d', ".").parse().ok()?,
            is_call: match side {
                "C" => true,
                "P" => false,
                _ => return None,
            },
        })
    }
}

fn underlying(id: &str) -> Underlying {
    let (base, settle, quote) = match id.split_once('_') {
        Some((base, settle)) => (base, settle, settle),
        None => (id, id, "USD"),
    };
    Underlying {
        id: id.into(),
        coin: coins::of(Venue::Deribit.id(), id, base, Some(AssetClass::Crypto)).coin,
        settle: settle.into(),
        quote: quote.into(),
    }
}

fn contract(row: &Summary, name: &Name, now: u64) -> Contract {
    let forward = row.underlying_price.positive();
    let years = name.expiry.saturating_sub(now) as f64 / YEAR_MS;
    let dollars = |price: Loose| {
        let price = price.positive()?;
        match COIN_SETTLED.contains(&name.underlying) {
            true => Some(price * forward?),
            false => Some(price),
        }
    };
    let volatility = |price: Option<f64>| {
        math::implied_volatility(price?, forward?, name.strike, years, name.is_call)
            .map(|volatility| volatility * 100.0)
    };
    let mark_iv = row.mark_iv.positive();
    let (bid, ask) = (dollars(row.bid_price), dollars(row.ask_price));
    let greeks = forward.zip(mark_iv).map(|(forward, volatility)| {
        math::greeks(
            forward,
            name.strike,
            years,
            volatility / 100.0,
            name.is_call,
        )
    });
    Contract {
        id: row.instrument_name.clone(),
        expiry: name.expiry,
        strike: name.strike,
        is_call: name.is_call,
        forward,
        mark_iv,
        bid_iv: volatility(bid),
        ask_iv: volatility(ask),
        mark: dollars(row.mark_price),
        bid,
        ask,
        open_interest: row.open_interest.0,
        volume: row.volume.0,
        greeks: greeks.unwrap_or_default(),
    }
}

/// The chains in a reply, by their ids.
pub(super) fn project(rows: &[Summary], now: u64) -> HashMap<String, Arc<Chain>> {
    type Rows = (Option<(u64, f64)>, Vec<Contract>);
    let mut chains: HashMap<&str, Rows> = HashMap::new();
    for row in rows {
        let Some(name) = Name::read(&row.instrument_name).filter(|name| name.expiry > now) else {
            continue;
        };
        let (index, contracts) = chains.entry(name.underlying).or_default();
        // The index, but for options that are about to expire the average they
        // settle at. So the row that expires last has it.
        if let Some(price) = row.estimated_delivery_price.positive() {
            if index.is_none_or(|(expiry, _)| name.expiry > expiry) {
                *index = Some((name.expiry, price));
            }
        }
        contracts.push(contract(row, &name, now));
    }
    chains
        .into_iter()
        .map(|(id, (index, contracts))| {
            let index = index.map(|(_, price)| price);
            let chain = Chain::new(underlying(id), index, contracts, now);
            (id.to_string(), Arc::new(chain))
        })
        .collect()
}

pub(super) struct Deribit {
    pub upstream: Upstream,
    pub config: OptionsConfig,
    /// Of a currency, not of an underlying: USDC has seven.
    currencies: Slots<Slot<HashMap<String, Arc<Chain>>>>,
    downloads: Downloads,
    /// Made of the largest reply, so it is kept for itself.
    list: Arc<Slot<Vec<Underlying>>>,
    /// The list waits for a chain, so it has a place of its own.
    lists: Downloads,
}

impl Deribit {
    pub fn new(config: &OptionsConfig) -> Result<Self, OptionsError> {
        Ok(Self {
            upstream: Upstream::new("Deribit", &config.deribit_base_url, config)?,
            config: config.clone(),
            currencies: Slots::default(),
            downloads: Downloads::new(2, config.request_timeout),
            list: Arc::default(),
            lists: Downloads::new(1, config.request_timeout),
        })
    }

    async fn currency(
        self: &Arc<Self>,
        currency: &'static str,
    ) -> Result<Snapshot<HashMap<String, Arc<Chain>>>, OptionsError> {
        let slot = self.currencies.get(currency, Slot::default);
        let policy = self.config.chain_policy("Deribit options");
        proxy_cache::read_refreshed(&slot, &self.downloads, policy, currency, || {
            let deribit = self.clone();
            async move {
                let now = now_ms();
                let reply: Reply<Vec<Summary>> = deribit
                    .upstream
                    .get(
                        "/public/get_book_summary_by_currency",
                        &[("currency", currency), ("kind", "option")],
                    )
                    .await?;
                let chains = project(&reply.result, now);
                if chains.is_empty() {
                    return Err(deribit.upstream.unexpected("no options"));
                }
                Ok(chains)
            }
        })
        .await
    }

    pub async fn underlyings(self: &Arc<Self>) -> Result<Snapshot<Vec<Underlying>>, OptionsError> {
        let policy = self.config.list_policy("Deribit's list of options");
        let read = proxy_cache::read(&self.list, &self.lists, policy, "list", || {
            let deribit = self.clone();
            async move {
                let chains = deribit.currency(USDC).await?;
                let mut dollars: Vec<_> = chains.data.keys().map(String::as_str).collect();
                dollars.sort_unstable();
                let ids = COIN_SETTLED.into_iter().chain(dollars);
                Ok(ids.map(underlying).collect())
            }
        });
        self.upstream.soon(&self.list, LIST_MAX_STALE, read).await
    }

    /// `None` if Deribit has no such chain.
    pub async fn chain(self: &Arc<Self>, id: &str) -> Result<Option<Answer>, OptionsError> {
        let currency = match COIN_SETTLED.into_iter().find(|coin| *coin == id) {
            Some(coin) => coin,
            None if id.ends_with("_USDC") => USDC,
            None => return Ok(None),
        };
        let chains = self.currency(currency).await?;
        Ok(chains.data.get(id).map(|chain| Answer {
            chain: chain.clone(),
            fetched_at: chains.fetched_at,
            stale: chains.stale,
            open_interest_at: Some(chains.fetched_at - OPEN_INTEREST_DELAY_MS),
        }))
    }
}
