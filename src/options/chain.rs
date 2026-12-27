//! The one shape every venue's options take: percent, dollars per coin, coins.

use serde::Serialize;

use super::math::{self, decimals, digits, Greeks};

const DAY_MS: f64 = 86_400_000.0;
pub(super) const YEAR_MS: f64 = 365.0 * DAY_MS;

/// What a chain is of.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(super) struct Underlying {
    pub id: String,
    pub coin: String,
    pub settle: String,
    pub quote: String,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct Contract {
    /// The venue's own name.
    pub id: String,
    /// Milliseconds since the epoch.
    pub expiry: u64,
    pub strike: f64,
    pub is_call: bool,
    /// What the coin costs at the expiry, as this row has it.
    pub forward: Option<f64>,
    /// Volatilities in percent.
    pub mark_iv: Option<f64>,
    pub bid_iv: Option<f64>,
    pub ask_iv: Option<f64>,
    /// Prices in dollars per coin.
    pub mark: Option<f64>,
    pub bid: Option<f64>,
    pub ask: Option<f64>,
    /// In coins, as the volume.
    pub open_interest: Option<f64>,
    pub volume: Option<f64>,
    pub greeks: Greeks,
}

pub(super) const COLUMNS: [&str; 16] = [
    "id",
    "expiry",
    "strike",
    "type",
    "markIv",
    "bidIv",
    "askIv",
    "mark",
    "bid",
    "ask",
    "openInterest",
    "volume24h",
    "delta",
    "gamma",
    "vega",
    "theta",
];

impl Contract {
    /// Its values in the order of [`COLUMNS`].
    pub fn row(&self) -> impl Serialize + '_ {
        let percent = |value: Option<f64>| value.map(|value| decimals(value, 2));
        let dollars = |value: Option<f64>| value.map(|value| digits(value, 7));
        let coins = |value: Option<f64>| value.map(|value| digits(value, 9));
        let greek = |value: Option<f64>| value.map(|value| digits(value, 5));
        (
            &self.id,
            self.expiry,
            self.strike,
            if self.is_call { "C" } else { "P" },
            percent(self.mark_iv),
            percent(self.bid_iv),
            percent(self.ask_iv),
            dollars(self.mark),
            dollars(self.bid),
            dollars(self.ask),
            coins(self.open_interest),
            coins(self.volume),
            greek(self.greeks.delta),
            greek(self.greeks.gamma),
            greek(self.greeks.vega),
            greek(self.greeks.theta),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Expiry {
    pub expiry: u64,
    pub days: f64,
    pub forward: Option<f64>,
    pub atm_iv: Option<f64>,
    pub call25_iv: Option<f64>,
    pub put25_iv: Option<f64>,
    pub risk_reversal25: Option<f64>,
    pub butterfly25: Option<f64>,
    pub range1_sd: Option<[f64; 2]>,
    pub max_pain: Option<f64>,
    pub call_open_interest: Option<f64>,
    pub put_open_interest: Option<f64>,
    pub volume24h: Option<f64>,
}

pub(super) struct Chain {
    pub underlying: Underlying,
    pub index_price: Option<f64>,
    /// Soonest first.
    pub expiries: Vec<Expiry>,
    /// By expiry, strike, then calls before puts.
    pub contracts: Vec<Contract>,
}

impl Chain {
    /// Expired contracts are dropped. `now` is when `contracts` were read.
    pub fn new(
        underlying: Underlying,
        index_price: Option<f64>,
        mut contracts: Vec<Contract>,
        now: u64,
    ) -> Self {
        contracts.retain(|contract| contract.expiry > now);
        contracts.sort_by(|a, b| {
            (a.expiry.cmp(&b.expiry))
                .then(a.strike.total_cmp(&b.strike))
                .then(b.is_call.cmp(&a.is_call))
        });
        Self {
            underlying,
            index_price,
            expiries: contracts
                .chunk_by(|a, b| a.expiry == b.expiry)
                .map(|contracts| Expiry::of(contracts, now))
                .collect(),
            contracts,
        }
    }
}

/// `None` if none of them is known, which is not the same as nothing.
fn total(values: impl Iterator<Item = Option<f64>>) -> Option<f64> {
    values
        .flatten()
        .reduce(|sum, value| sum + value)
        .map(|sum| digits(sum, 9))
}

/// `None` if one of them is not known: the others would pass for all.
fn whole_total(values: impl Iterator<Item = Option<f64>>) -> Option<f64> {
    values.sum::<Option<f64>>().map(|sum| digits(sum, 9))
}

impl Expiry {
    /// `contracts` are those of one expiry, sorted.
    fn of(contracts: &[Contract], now: u64) -> Self {
        let expiry = contracts[0].expiry;
        let left = (expiry - now) as f64;
        let years = left / YEAR_MS;
        let forward = math::median(contracts.iter().filter_map(|c| c.forward).collect());

        let mut volatilities = Vec::new();
        let mut open = Vec::new();
        for pair in contracts.chunk_by(|a, b| a.strike == b.strike) {
            let strike = pair[0].strike;
            let calls = pair.iter().filter(|c| c.is_call);
            let puts = pair.iter().filter(|c| !c.is_call);
            let coins = |side: &mut dyn Iterator<Item = &Contract>| -> f64 {
                side.filter_map(|c| c.open_interest).sum()
            };
            open.push((strike, coins(&mut calls.clone()), coins(&mut puts.clone())));
            let outside = forward.and_then(|forward| {
                if strike >= forward {
                    calls.clone().next()
                } else {
                    puts.clone().next()
                }
            });
            if let Some(volatility) = outside.and_then(|c| c.mark_iv) {
                volatilities.push((strike, volatility / 100.0));
            }
        }
        let smile = forward.map_or_else(Default::default, |forward| {
            math::smile(&volatilities, forward, years)
        });
        let wings = smile.call25.zip(smile.put25);
        let percent = |value: f64| decimals(value * 100.0, 2);
        let side = |is_call: bool| {
            let side = contracts.iter().filter(move |c| c.is_call == is_call);
            total(side.map(|c| c.open_interest))
        };
        Self {
            expiry,
            days: decimals(left / DAY_MS, 2),
            forward: forward.map(|forward| digits(forward, 7)),
            atm_iv: smile.atm.map(percent),
            call25_iv: smile.call25.map(percent),
            put25_iv: smile.put25.map(percent),
            risk_reversal25: wings.map(|(call, put)| percent(call - put)),
            butterfly25: wings
                .zip(smile.atm)
                .map(|((call, put), atm)| percent((call + put) / 2.0 - atm)),
            range1_sd: forward.zip(smile.atm).map(|(forward, atm)| {
                let deviation = atm * years.sqrt();
                [-deviation, deviation].map(|by| digits(forward * by.exp(), 5))
            }),
            max_pain: math::max_pain(&open),
            call_open_interest: side(true),
            put_open_interest: side(false),
            volume24h: whole_total(contracts.iter().map(|c| c.volume)),
        }
    }
}
