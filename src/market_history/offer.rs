//! What each exchange has of each metric, for the route and for
//! `GET /v1/capabilities`.

use std::collections::BTreeMap;

use super::{
    funding, liquidations, long_short, margin_positions, open_interest, premium, Market, INTERVALS,
};
use crate::{
    models::{CapabilityState, HistoryCapability, HistoryMetric, UnifiedMarketType},
    proxy_cache::now_ms,
    recorder::{Recorder, DAY, HOUR},
    sources,
};

pub(super) const PERPS: &[UnifiedMarketType] = &[UnifiedMarketType::Perp];
pub(super) const CONTRACTS: &[UnifiedMarketType] =
    &[UnifiedMarketType::Perp, UnifiedMarketType::Future];

/// The oldest an exchange keeps.
#[derive(Debug, Clone, Copy)]
pub(super) enum Since {
    /// ms.
    At(i64),
    /// The last so many ms.
    Last(i64),
}

impl Since {
    pub fn at(self, now: i64) -> i64 {
        match self {
            Self::At(time) => time,
            Self::Last(length) => now - length,
        }
    }

    pub fn is_sliding(self) -> bool {
        matches!(self, Self::Last(_))
    }
}

/// The exchange's own past.
pub(super) struct Own {
    /// Intervals it can fill, ms. Empty for settlements.
    pub steps: &'static [i64],
    pub since: Since,
    /// Of intervals this long and longer, ms, where it differs.
    pub coarse: Option<(i64, Since)>,
}

impl Own {
    pub fn since(&self, step: i64) -> Since {
        let coarse = self.coarse.filter(|(from, _)| step >= *from);
        coarse.map_or(self.since, |(_, since)| since)
    }

    /// The oldest of any interval, ms.
    fn oldest(&self, now: i64) -> i64 {
        let coarse = self.coarse.map_or(i64::MAX, |(_, since)| since.at(now));
        coarse.min(self.since.at(now))
    }
}

pub(super) struct Offer {
    pub products: &'static [UnifiedMarketType],
    pub own: Option<Own>,
    /// Whether the recorder adds what the exchange lacks.
    pub recorded: bool,
    pub method: Option<&'static str>,
    /// For the answer. `{exchange}` becomes its name.
    pub note: Option<&'static str>,
}

impl Offer {
    pub fn own(steps: &'static [i64], since: Since) -> Self {
        Self {
            products: CONTRACTS,
            own: Some(Own {
                steps,
                since,
                coarse: None,
            }),
            recorded: true,
            method: None,
            note: None,
        }
    }

    /// Only what the recorder has.
    pub fn recorded() -> Self {
        Self {
            products: CONTRACTS,
            own: None,
            recorded: true,
            method: None,
            note: None,
        }
    }

    pub fn too_fine(&self, market: &Market, step: i64) -> String {
        let name = |step| {
            let found = INTERVALS.iter().find(|(_, length)| *length == step);
            found.map_or("", |(name, _)| name)
        };
        let steps = self.own.as_ref().map_or(&[][..], |own| own.steps);
        let steps: Vec<_> = steps.iter().map(|step| name(*step)).collect();
        format!(
            "{} publishes this at {}, not at {}",
            about(&market.exchange).0,
            steps.join(", "),
            name(step)
        )
    }
}

/// An exchange's name and address.
pub(crate) fn about(exchange: &str) -> (&'static str, &'static str) {
    match exchange {
        "binance" => ("Binance", "https://www.binance.com"),
        "bybit" => ("Bybit", "https://www.bybit.com"),
        "hyperliquid" => ("Hyperliquid", "https://app.hyperliquid.xyz"),
        "lighterxyz" => ("Lighter", "https://lighter.xyz"),
        "aster" => ("Aster", "https://www.asterdex.com"),
        "extended" => ("Extended", "https://extended.exchange"),
        "apex" => ("Apex", "https://omni.apex.exchange"),
        "bitfinex" => ("Bitfinex", "https://www.bitfinex.com"),
        "kucoin" => ("KuCoin", "https://www.kucoin.com"),
        "nado" => ("Nado", "https://www.nado.xyz"),
        "phoenix" => ("Phoenix", "https://www.phoenix.trade"),
        "variational" => ("Variational", "https://variational.io"),
        "txflow" => ("TxFlow", "https://txflow.com"),
        _ => ("This exchange", ""),
    }
}

/// `Err` is why there is none, in a sentence.
pub(super) fn of(
    metric: HistoryMetric,
    exchange: &str,
    is_off: fn(&str) -> bool,
) -> Result<Offer, String> {
    use HistoryMetric::*;
    if is_off(exchange) {
        let name = about(exchange).0;
        return Err(format!("{name} is switched off on this server"));
    }
    let mut offer = match metric {
        OpenInterest => open_interest::offer(exchange),
        LongShortAccounts | LongShortTopAccounts | LongShortTopPositions => {
            long_short::offer(metric, exchange)
        }
        MarginPositions => margin_positions::offer(exchange),
        Liquidations => liquidations::offer(exchange),
        Funding => funding::offer(exchange),
        Premium => premium::offer(exchange),
    }?;
    if !matches!(exchange, "binance" | "bybit" | "kucoin") && offer.products == CONTRACTS {
        // The others list no dated futures.
        offer.products = PERPS;
    }
    Ok(offer)
}

/// Why a product has no such figure.
pub(super) fn not_for(metric: HistoryMetric, product: UnifiedMarketType) -> String {
    use HistoryMetric::*;
    let figure = match metric {
        Funding => "funding",
        OpenInterest => "open interest history",
        Premium => "premium over an index",
        LongShortAccounts | LongShortTopAccounts | LongShortTopPositions => "long/short ratio",
        MarginPositions => "margin positions",
        Liquidations => "liquidation history",
    };
    let markets = match product {
        UnifiedMarketType::Spot => "Spot markets",
        UnifiedMarketType::Perp => "Perpetuals",
        UnifiedMarketType::Future => "Dated futures",
        UnifiedMarketType::Option => "Options",
    };
    format!("{markets} have no {figure} here")
}

/// One exchange's `history` in `GET /v1/capabilities`.
pub(crate) fn capabilities(
    exchange: &str,
    recorder: Option<&Recorder>,
) -> BTreeMap<HistoryMetric, HistoryCapability> {
    let recorder = recorder.filter(|recorder| recorder.is_on());
    let recorded_since = recorder.and_then(|recorder| {
        let markets = recorder.markets().into_iter();
        let of_exchange = markets.filter(|market| market.identity.exchange == exchange);
        of_exchange.map(|market| market.first_seen).min()
    });
    HistoryMetric::ALL
        .into_iter()
        .map(|metric| {
            let offer = of(metric, exchange, sources::is_off);
            let capability = match offer {
                Ok(offer) => describe(metric, exchange, &offer, recorder.is_some(), recorded_since),
                Err(reason) => unsupported(reason),
            };
            (metric, capability)
        })
        .collect()
}

fn unsupported(reason: String) -> HistoryCapability {
    HistoryCapability {
        state: CapabilityState::Unsupported,
        reason: Some(reason),
        from: None,
        intervals: Vec::new(),
        products: Vec::new(),
    }
}

fn describe(
    metric: HistoryMetric,
    exchange: &str,
    offer: &Offer,
    records: bool,
    recorded_since: Option<i64>,
) -> HistoryCapability {
    let name = about(exchange).0;
    let records = records && offer.recorded;
    if offer.own.is_none() && !records {
        return unsupported(format!(
            "{name} publishes no past of this, and the recorder is switched off"
        ));
    }
    // From the next full hour: two answers to the same question are the same.
    let now = (now_ms() as i64 / HOUR + 1) * HOUR;
    let own_from = offer.own.as_ref().map(|own| own.oldest(now));
    let recorded_from = match metric {
        HistoryMetric::Liquidations => liquidations::published_since(exchange),
        _ => recorded_since.filter(|_| records),
    };
    let from = [own_from, recorded_from].into_iter().flatten().min();
    let is_whole = offer.own.as_ref().is_some_and(|own| {
        !own.since.is_sliding()
            && (metric == HistoryMetric::Funding || own.steps.len() == INTERVALS.len())
    });
    let reason = match &offer.own {
        _ if is_whole => None,
        None if metric == HistoryMetric::Liquidations && recorded_from.is_some() => {
            Some(format!("{name}'s own, fetched and kept by Ferris"))
        }
        None => Some("recorded by Ferris".to_string()),
        Some(Own { since, .. }) if since.is_sliding() => Some(match records {
            true => format!("{name} keeps a short past; what is older is recorded by Ferris"),
            false => format!("{name} keeps a short past"),
        }),
        Some(_) => Some(match records {
            true => format!("finer intervals than {name}'s own are recorded by Ferris"),
            false => format!("{name} publishes no finer intervals"),
        }),
    };
    let intervals = INTERVALS
        .iter()
        .filter(|(_, step)| {
            let own = offer.own.as_ref();
            metric != HistoryMetric::Funding
                && (records || own.is_some_and(|own| own.steps.contains(step)))
        })
        .map(|(name, _)| name.to_string())
        .collect();
    HistoryCapability {
        state: match is_whole {
            true => CapabilityState::Supported,
            false => CapabilityState::Partial,
        },
        reason,
        from,
        intervals,
        products: offer.products.to_vec(),
    }
}
