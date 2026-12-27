//! Open interest, volume and funding added up over exchanges and over coins.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

use super::{
    figures::{change, ExchangeState, MarketFigures},
    market::Market,
    read::{Of, Total},
    DAY,
};
use crate::{models::UnifiedMarketType, sources};

/// Everything recorded, by exchange and by coin, after the last round.
#[derive(Debug, Clone, Default)]
pub struct MarketTotals {
    pub all: Total,
    /// Percent over 24 hours, in dollars.
    pub oi_change_24h: Option<f64>,
    /// Largest open interest first, as are the coins.
    pub exchanges: Vec<Group>,
    pub coins: Vec<Group>,
    /// Exchanges without a value for 10 minutes. No sum has them.
    pub silent: Vec<String>,
}

/// The markets of one exchange or of one coin.
#[derive(Debug, Clone)]
pub struct Group {
    pub key: String,
    pub total: Total,
    /// Percent over 24 hours, in dollars, so the price is part of it.
    pub oi_change_24h: Option<f64>,
    /// The exchanges behind `total.funding`, heaviest first.
    pub funding: Vec<Funding>,
    /// Exchanges with one of its markets.
    pub exchanges: usize,
    /// The market with the most open interest.
    pub largest: Option<Arc<Market>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Funding {
    pub exchange: String,
    /// Its part of the open interest that funding was weighted by, percent.
    pub weight: f64,
    /// Percent a year, weighted over its markets.
    pub apr: f64,
}

fn exchange_of(row: &MarketFigures) -> &str {
    &row.market.identity.exchange
}

fn coin_of(row: &MarketFigures) -> &str {
    &row.market.coin
}

/// Markets that have an amount in dollars, by key.
fn grouped<'a>(
    rows: &'a [MarketFigures],
    key: impl Fn(&'a MarketFigures) -> &'a str,
) -> BTreeMap<&'a str, Vec<&'a MarketFigures>> {
    let mut groups: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for row in rows {
        if row.oi_usd.or(row.volume_24h_usd).is_some() {
            groups.entry(key(row)).or_default().push(row);
        }
    }
    groups
}

/// `None` if no row has the value: unknown is not zero.
fn sum<'a>(
    rows: impl IntoIterator<Item = &'a MarketFigures>,
    value: impl Fn(&MarketFigures) -> Option<f64>,
) -> Option<f64> {
    rows.into_iter()
        .filter_map(value)
        .fold(None, |sum, value| Some(sum.unwrap_or(0.0) + value))
}

/// Open interest and funding of a perpetual that has both. A dated future pays
/// no funding.
fn weighted(row: &MarketFigures) -> Option<(f64, f64)> {
    let is_perp = row.market.identity.market_type == UnifiedMarketType::Perp;
    row.oi_usd.zip(row.funding).filter(|_| is_perp)
}

/// The open interest behind the funding of `rows`, and that funding.
fn funding(rows: &[&MarketFigures]) -> Option<(f64, f64)> {
    let (weight, paid) = rows
        .iter()
        .filter_map(|row| weighted(row))
        .fold((0.0, 0.0), |(weight, paid), (oi, apr)| {
            (weight + oi, paid + oi * apr)
        });
    (weight > 0.0).then(|| (weight, paid / weight))
}

fn total(at: i64, rows: &[&MarketFigures]) -> Total {
    Total {
        time: at,
        oi_usd: sum(rows.iter().copied(), |row| row.oi_usd),
        volume_usd: sum(rows.iter().copied(), |row| row.volume_24h_usd),
        funding: funding(rows).map(|(_, apr)| apr),
        markets: rows.len() as u32,
    }
}

/// The sums that are kept for every full hour.
pub(super) fn hourly(at: i64, rows: &[MarketFigures]) -> Vec<(Of, Total)> {
    let of = |groups: BTreeMap<&str, Vec<&MarketFigures>>, of: fn(String) -> Of| {
        groups
            .into_iter()
            .map(move |(key, rows)| (of(key.into()), total(at, &rows)))
            .collect::<Vec<_>>()
    };
    let all = grouped(rows, |_| "").into_values();
    all.map(|rows| (Of::All, total(at, &rows)))
        .chain(of(grouped(rows, exchange_of), Of::Exchange))
        .chain(of(grouped(rows, coin_of), Of::Coin))
        .collect()
}

/// `day_ago` are all markets as they stood 24 hours before `at`.
pub(super) fn work_out(
    at: i64,
    rows: &[MarketFigures],
    day_ago: &[MarketFigures],
    states: &[ExchangeState],
) -> MarketTotals {
    // An exchange that was not recorded then, or is silent now, would pass for
    // a change of the whole market. A market listed since is one.
    let with_oi = |rows: &[MarketFigures]| -> BTreeSet<String> {
        rows.iter()
            .filter(|row| row.oi_usd.is_some())
            .map(|row| exchange_of(row).to_string())
            .collect()
    };
    let (now, then) = (with_oi(rows), with_oi(day_ago));
    let compared: BTreeSet<&str> = states
        .iter()
        .filter(|state| state.since.is_some_and(|since| since <= at - DAY))
        .map(|state| state.exchange.as_str())
        .filter(|exchange| now.contains(*exchange) && then.contains(*exchange))
        .collect();
    let compared_oi = |rows: &[&MarketFigures]| {
        let rows = rows.iter().copied();
        sum(
            rows.filter(|row| compared.contains(exchange_of(row))),
            |row| row.oi_usd,
        )
    };

    let groups = |key: fn(&MarketFigures) -> &str| {
        let before: HashMap<&str, Option<f64>> = grouped(day_ago, key)
            .into_iter()
            .map(|(key, rows)| (key, compared_oi(&rows)))
            .collect();
        let mut groups: Vec<Group> = grouped(rows, key)
            .into_iter()
            .map(|(key, rows)| {
                let mut by_exchange: BTreeMap<&str, Vec<&MarketFigures>> = BTreeMap::new();
                for row in &rows {
                    by_exchange.entry(exchange_of(row)).or_default().push(row);
                }
                Group {
                    key: key.to_string(),
                    total: total(at, &rows),
                    oi_change_24h: change(compared_oi(&rows), before.get(key).copied().flatten()),
                    exchanges: by_exchange.len(),
                    funding: members(by_exchange),
                    largest: rows
                        .iter()
                        .filter(|row| row.oi_usd.is_some())
                        .max_by(|a, b| a.oi_usd.unwrap_or(0.0).total_cmp(&b.oi_usd.unwrap_or(0.0)))
                        .map(|row| row.market.clone()),
                }
            })
            .collect();
        let oi = |group: &Group| group.total.oi_usd.unwrap_or(-1.0);
        groups.sort_by(|a, b| oi(b).total_cmp(&oi(a)));
        groups
    };

    let valued: Vec<_> = grouped(rows, |_| "").into_values().flatten().collect();
    let valued_before: Vec<_> = day_ago.iter().collect();
    MarketTotals {
        all: total(at, &valued),
        oi_change_24h: change(compared_oi(&valued), compared_oi(&valued_before)),
        exchanges: groups(exchange_of),
        coins: groups(coin_of),
        silent: states
            .iter()
            .map(|state| &state.exchange)
            .filter(|exchange| !sources::is_off(exchange))
            .filter(|exchange| rows.iter().all(|row| exchange_of(row) != *exchange))
            .cloned()
            .collect(),
    }
}

fn members(by_exchange: BTreeMap<&str, Vec<&MarketFigures>>) -> Vec<Funding> {
    let mut members: Vec<Funding> = by_exchange
        .into_iter()
        .filter_map(|(exchange, rows)| {
            let (weight, apr) = funding(&rows)?;
            Some(Funding {
                exchange: exchange.to_string(),
                weight,
                apr,
            })
        })
        .collect();
    let all: f64 = members.iter().map(|member| member.weight).sum();
    for member in &mut members {
        member.weight *= 100.0 / all;
    }
    members.sort_by(|a, b| b.weight.total_cmp(&a.weight));
    members
}
