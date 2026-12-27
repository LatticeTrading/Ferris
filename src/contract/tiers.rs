//! Tables of leverage: up to what size a position may have which leverage, and
//! what share of its value must remain as margin.
//!
//! The maintenance margin of a position of value `N` in a tier is
//! `N × maintenanceRate − deduction`. Hyperliquid and Bybit charge each part
//! of a position the rate of its own tier, which the deduction accounts for.
//! The others charge the whole position the rate of the tier it is in, so
//! theirs is 0.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    exchanges::open_interest::number,
    market_history::{tidy, HistoryError},
};

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Tier {
    pub from: f64,
    /// `None` when it has no end.
    pub to: Option<f64>,
    pub max_leverage: f64,
    /// Fractions of the position's value.
    pub initial_rate: f64,
    pub maintenance_rate: f64,
    pub deduction: f64,
}

type Table = Result<Option<Vec<Tier>>, HistoryError>;

fn malformed(exchange: &str) -> HistoryError {
    HistoryError::UpstreamData(format!("{exchange}: its table of leverage has changed"))
}

/// The table if each tier begins where the one before ends and every rate is
/// one.
fn whole(exchange: &str, tiers: Option<Vec<Tier>>) -> Table {
    let is_rate = |rate: f64| rate > 0.0 && rate <= 1.0;
    let tiers = tiers.ok_or_else(|| malformed(exchange))?;
    let mut end = Some(0.0);
    for tier in &tiers {
        let is_whole = end == Some(tier.from)
            && tier.to.is_none_or(|to| to > tier.from)
            && is_rate(tier.initial_rate)
            && is_rate(tier.maintenance_rate)
            && tier.max_leverage >= 1.0
            && tier.deduction >= 0.0;
        if !is_whole {
            return Err(malformed(exchange));
        }
        end = tier.to;
    }
    match tiers.is_empty() {
        true => Err(malformed(exchange)),
        false => Ok(Some(tiers)),
    }
}

/// A tier of an exchange that charges the whole position one rate.
fn flat(from: f64, to: Option<f64>, initial: f64, maintenance: f64) -> Tier {
    Tier {
        from,
        to,
        max_leverage: tidy(1.0 / initial),
        initial_rate: tidy(initial),
        maintenance_rate: tidy(maintenance),
        deduction: 0.0,
    }
}

/// `id` is the market's `marginTableId`. Tables of a single tier are not
/// listed: their id is the leverage. The maintenance rate is half the initial
/// one (<https://hyperliquid.gitbook.io/hyperliquid-docs/trading/margin-tiers>).
pub(super) fn hyperliquid(meta: &Value, coin: &str) -> Table {
    const NAME: &str = "Hyperliquid";
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Row {
        lower_bound: Value,
        max_leverage: f64,
    }
    let list = |name: &str| meta[name].as_array().map(Vec::as_slice).unwrap_or_default();
    let market = list("universe").iter().find(|row| row["name"] == coin);
    let id = market.and_then(|row| row["marginTableId"].as_u64());
    let id = id.ok_or_else(|| malformed(NAME))?;
    let listed = list("marginTables").iter().find(|table| table[0] == id);
    let rows: Vec<(f64, f64)> = match listed {
        Some(table) => Vec::<Row>::deserialize(&table[1]["marginTiers"])
            .map_err(|_| malformed(NAME))?
            .iter()
            .filter_map(|row| Some((number(&row.lower_bound)?, row.max_leverage)))
            .collect(),
        None if (1..50).contains(&id) => vec![(0.0, id as f64)],
        None => return Err(malformed(NAME)),
    };
    let mut tiers: Vec<Tier> = Vec::with_capacity(rows.len());
    for (at, (from, leverage)) in rows.iter().enumerate() {
        let to = rows.get(at + 1).map(|(from, _)| *from);
        let mut tier = flat(*from, to, 1.0 / leverage, 0.5 / leverage);
        if let Some(before) = tiers.last() {
            let rise = tier.maintenance_rate - before.maintenance_rate;
            tier.deduction = tidy(before.deduction + from * rise);
        }
        tiers.push(tier);
    }
    whole(NAME, Some(tiers))
}

/// Rows of `/v5/market/risk-limit`, the lowest first. Their limits are in the
/// quote, on inverse contracts in the coin.
pub(super) fn bybit(rows: &[Value]) -> Table {
    let mut from = 0.0;
    let tiers = rows.iter().map(|row| {
        let to = number(&row["riskLimitValue"])?;
        let tier = Tier {
            from,
            to: Some(to),
            max_leverage: number(&row["maxLeverage"])?,
            initial_rate: number(&row["initialMargin"])?,
            maintenance_rate: number(&row["maintenanceMargin"])?,
            // Empty in the first tier.
            deduction: match row["mmDeduction"].as_str() {
                Some("") => 0.0,
                _ => number(&row["mmDeduction"])?,
            },
        };
        from = to;
        Some(tier)
    });
    whole("Bybit", tiers.collect())
}

/// Rows of `/api/v1/contracts/risk-limit`, for isolated margin. Their limits
/// are in the quote, on inverse contracts in the coin.
pub(super) fn kucoin(rows: &[Value]) -> Table {
    let tiers = rows.iter().map(|row| {
        Some(Tier {
            from: number(&row["minRiskLimit"])?,
            to: Some(number(&row["maxRiskLimit"])?),
            max_leverage: number(&row["maxLeverage"])?,
            initial_rate: number(&row["initialMargin"])?,
            maintenance_rate: number(&row["maintainMargin"])?,
            deduction: 0.0,
        })
    });
    whole("KuCoin", tiers.collect())
}

/// The maintenance rate is half the initial one. Past the end of the schedule,
/// which nobody can reach with an order, all of the position's value is needed
/// (<https://docs.extended.exchange/markets/crypto-markets/margin-schedule>).
pub(super) fn extended(info: &Value) -> Table {
    /// The upper bound of what lies past the end.
    const NO_BOUND: f64 = 1e9;
    let rows = info["tradingConfig"]["riskFactorConfig"].as_array();
    let rows = rows.map(Vec::as_slice).unwrap_or_default();
    let mut from = 0.0;
    let tiers = rows.iter().map(|row| {
        let initial = number(&row["riskFactor"])?;
        let to = number(&row["upperBound"]).filter(|to| *to > 0.0)?;
        let (to, maintenance) = match to < NO_BOUND {
            true => (Some(to), initial / 2.0),
            false => (None, 1.0),
        };
        let mut tier = flat(from, to, initial, maintenance);
        // As Extended writes it: 16.6x for 6%.
        tier.max_leverage = tidy((10.0 / initial + 1e-6).floor() / 10.0);
        from = to.unwrap_or(from);
        Some(tier)
    });
    whole("Extended", tiers.collect())
}

/// One tier. The fractions are in hundredths of a percent.
pub(super) fn lighter(info: &Value) -> Table {
    let rate = |name: &str| Some(number(&info[name])? / 10_000.0);
    let tier = rate("min_initial_margin_fraction")
        .zip(rate("maintenance_margin_fraction"))
        .map(|(initial, maintenance)| flat(0.0, None, initial, maintenance));
    whole("Lighter", tier.map(|tier| vec![tier]))
}

/// Three lists side by side: where a tier begins, and its two rates. The
/// `incremental…` fields beside them describe another, steeper table that the
/// exchange does not show.
pub(super) fn apex(info: &Value) -> Table {
    let config = &info["riskLimitConfig"];
    let list =
        |name: &str| -> Option<Vec<f64>> { config[name].as_array()?.iter().map(number).collect() };
    let tiers = || {
        let (steps, initial) = (list("positionSteps")?, list("imrSteps")?);
        let maintenance = list("mmrSteps")?;
        if steps.len() != initial.len() || steps.len() != maintenance.len() {
            return None;
        }
        let tier = |at: usize| {
            flat(
                steps[at],
                steps.get(at + 1).copied(),
                initial[at],
                maintenance[at],
            )
        };
        let mut tiers: Vec<_> = (0..steps.len()).map(tier).collect();
        for tier in &mut tiers {
            // Its rates are rounded: 0.01111 is 90x.
            tier.max_leverage = tidy((tier.max_leverage * 10.0).round() / 10.0);
        }
        Some(tiers)
    };
    whole("Apex", tiers())
}

/// The first tier, as sizes in the base. The rates rise with every
/// `_size_incr` beyond `_size_thres`, but Bitfinex does not say how, so the
/// table ends there.
pub(super) fn bitfinex(info: &Value, scaling: &Value, pair: &str) -> Table {
    let of_pair = |name: &str| {
        let own = number(&scaling[format!("{pair}_{name}")]);
        own.or_else(|| number(&scaling[format!("base_{name}")]))
    };
    let tier = || {
        let (initial, maintenance) = (number(&info[8])?, number(&info[9])?);
        let to = match of_pair("step")? {
            0.0 => None,
            _ => Some(of_pair("size_thres")?),
        };
        Some(vec![flat(0.0, to, initial, maintenance)])
    };
    whole("Bitfinex", tier())
}

/// One tier. A weight is the share of a long position's value that counts as
/// collateral, times 10^18; a short's is as far above 1
/// (<https://docs.nado.xyz/core/subaccounts-and-health>).
pub(super) fn nado(info: &Value) -> Table {
    let rate = |name: &str| Some(1.0 - number(&info[name])? / 1e18);
    let tier = rate("long_weight_initial_x18")
        .zip(rate("long_weight_maintenance_x18"))
        .map(|(initial, maintenance)| flat(0.0, None, initial, maintenance));
    whole("Nado", tier.map(|tier| vec![tier]))
}

/// Sizes in the base. The maintenance rate is a share of the initial one.
/// Behind the last real tier come some that are one lot wide, to fill the
/// table up: the largest position ends before them.
pub(super) fn phoenix(market: &Value) -> Table {
    let tiers = || {
        let lot = 0.1_f64.powi(market["baseLotsDecimals"].as_i64()?.try_into().ok()?);
        let share = number(&market["riskFactors"]["maintenanceBps"])? / 10_000.0;
        let mut tiers = Vec::new();
        let mut before = 0.0;
        for row in market["leverageTiers"].as_array()? {
            let (lots, leverage) = (
                number(&row["maxSizeBaseLots"])?,
                number(&row["maxLeverage"])?,
            );
            if !tiers.is_empty() && lots - before <= 1.0 {
                break;
            }
            let (from, to) = (tidy(before * lot), tidy(lots * lot));
            tiers.push(flat(from, Some(to), 1.0 / leverage, share / leverage));
            before = lots;
        }
        Some(tiers)
    };
    whole("Phoenix", tiers())
}

/// Sizes in the base. A tier begins one step above the end of the one before.
pub(super) fn txflow(rows: &[Value]) -> Table {
    let mut from = 0.0;
    let tiers = rows.iter().map(|row| {
        let to = number(&row["maxSize"])?;
        let initial = 1.0 / number(&row["maxLeverage"])?;
        let tier = flat(from, Some(to), initial, number(&row["mmr"])?);
        from = to;
        Some(tier)
    });
    whole("TxFlow", tiers.collect())
}
