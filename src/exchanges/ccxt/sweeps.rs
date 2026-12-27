//! Which venues and products have their open interest read by a sweep.

use std::time::Duration;

use super::venue::{CatalogScope, Venue};
use crate::{
    config::Config,
    exchanges::{
        open_interest::{Plan, Sweep},
        traits::ExchangeError,
    },
    models::UnifiedMarketType,
};

#[derive(Clone)]
pub(super) struct Sweeps {
    binance_linear: Sweep,
    binance_inverse: Sweep,
    aster: Sweep,
}

impl Sweeps {
    pub fn new(config: &Config) -> Result<Self, ExchangeError> {
        let sweep = |source, base: &str, path, largest| {
            Sweep::new(Plan {
                source,
                url: format!("{base}{path}"),
                largest,
                timeout: Duration::from_millis(config.request_timeout_ms),
            })
        };
        let binance = config.binance_base_url.trim_end_matches('/');
        // A custom gateway serves all products, as for the stock calls.
        let inverse = if binance == "https://fapi.binance.com" {
            "https://dapi.binance.com"
        } else {
            binance
        };
        Ok(Self {
            // 91% of the volume is in the 80 largest.
            binance_linear: sweep(
                "binance:fapi/v1/openInterest",
                binance,
                "/fapi/v1/openInterest",
                80,
            )?,
            binance_inverse: sweep(
                "binance:dapi/v1/openInterest",
                inverse,
                "/dapi/v1/openInterest",
                0,
            )?,
            aster: sweep(
                "aster:fapi/v1/openInterest",
                config.aster_base_url.trim_end_matches('/'),
                "/fapi/v1/openInterest",
                0,
            )?,
        })
    }

    pub fn get(&self, venue: Venue, scope: CatalogScope) -> Option<&Sweep> {
        match (venue, scope) {
            (Venue::Binance, CatalogScope::Default | CatalogScope::Linear) => {
                Some(&self.binance_linear)
            }
            (Venue::Binance, CatalogScope::Inverse) => Some(&self.binance_inverse),
            (Venue::Aster, _) => Some(&self.aster),
            _ => None,
        }
    }
}

/// Whether the open interest of these markets comes from a sweep.
pub(super) fn covers(venue: Venue, product: UnifiedMarketType) -> bool {
    match venue {
        Venue::Binance => matches!(product, UnifiedMarketType::Perp | UnifiedMarketType::Future),
        Venue::Aster => product == UnifiedMarketType::Perp,
        _ => false,
    }
}
