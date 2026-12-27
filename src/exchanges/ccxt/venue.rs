use ccxt::exchange::ThrottleHandle;
use serde_json::{json, Value};

use crate::{config::Config, exchanges::traits::ExchangeError};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Venue {
    Binance,
    Bybit,
    Hyperliquid,
    Lighter,
    Aster,
    Extended,
    Apex,
    Bitfinex,
    Kucoin,
    Nado,
}

impl Venue {
    pub const ALL: [Self; 10] = [
        Self::Binance,
        Self::Bybit,
        Self::Hyperliquid,
        Self::Lighter,
        Self::Aster,
        Self::Extended,
        Self::Apex,
        Self::Bitfinex,
        Self::Kucoin,
        Self::Nado,
    ];

    pub fn public_id(self) -> &'static str {
        match self {
            Self::Binance => "binance",
            Self::Bybit => "bybit",
            Self::Hyperliquid => "hyperliquid",
            Self::Lighter => "lighterxyz",
            Self::Aster => "aster",
            Self::Extended => "extended",
            Self::Apex => "apex",
            Self::Bitfinex => "bitfinex",
            Self::Kucoin => "kucoin",
            Self::Nado => "nado",
        }
    }

    pub fn ccxt_id(self) -> &'static str {
        match self {
            Self::Lighter => "lighter",
            other => other.public_id(),
        }
    }

    pub fn from_public_id(id: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|venue| venue.public_id() == id)
    }

    pub(super) fn data_scope(self, scope: CatalogScope) -> CatalogScope {
        if scope == CatalogScope::Default {
            super::venues::dispatch!(self, exchange => exchange::DATA_SCOPE)
        } else {
            scope
        }
    }

    /// Upstream connections the venue's streams for viewers are built to use.
    pub(crate) fn live_connections(self) -> usize {
        super::venues::dispatch!(self, exchange => exchange::stream::LIVE_OWNERS)
    }

    /// Acquisition profiles loaded at start, in this order.
    pub(super) fn prewarm(self) -> &'static [CatalogScope] {
        super::venues::dispatch!(self, exchange => exchange::PREWARM)
    }

    pub(super) fn scope(self, scope: CatalogScope) -> Result<CatalogScope, ExchangeError> {
        super::venues::dispatch!(self, exchange => exchange::scope(scope))
    }
}

/// Acquisition profiles, not client display filters. Aster and Lighter stock
/// loadMarkets always load spot and swap together and therefore share one profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum CatalogScope {
    #[default]
    Default,
    Spot,
    Linear,
    Inverse,
    Option,
}

/// Only owned configuration crosses into an owner. No caller can inject a
/// mutable CCXT object, a transport implementation, or a raw dispatch command.
#[derive(Clone)]
pub(super) struct ProviderConfig {
    value: Value,
    catalog_ttl: std::time::Duration,
    /// The stock rate limiter of loads and statistics polls. Every provider made
    /// from this configuration, or from a clone of it, draws from this budget.
    throttle: ThrottleHandle,
    /// That of trades, candles and books, whose callers would otherwise wait
    /// until the cost of a load is worked off. Where stock's pace is all that an
    /// exchange allows, `configure` widens it to leave room for both.
    snapshots: ThrottleHandle,
}

impl ProviderConfig {
    pub(super) fn new(venue: Venue, config: &Config) -> Result<Self, ExchangeError> {
        let timeout = i64::try_from(config.request_timeout_ms)
            .ok()
            .filter(|timeout| *timeout > 0)
            .ok_or_else(|| ExchangeError::Internal("invalid CCXT request timeout".into()))?;
        let api = super::venues::dispatch!(venue, exchange => exchange::api(config))?;
        let mut value = json!({
            "timeout": timeout,
            "enableRateLimit": true,
            "urls": {"api": api},
            "options": {"defaultType": "swap", "defaultSubType": "linear"}
        });
        super::venues::dispatch!(venue, exchange => exchange::configure(config, &mut value))?;
        let catalog_ttl =
            super::venues::dispatch!(venue, exchange => exchange::catalog_ttl(config));
        if catalog_ttl.is_zero() {
            return Err(ExchangeError::Internal("invalid CCXT catalog TTL".into()));
        }
        Ok(Self {
            value,
            catalog_ttl,
            throttle: Default::default(),
            snapshots: Default::default(),
        })
    }

    pub(super) fn snapshot_throttle(&self) -> &ThrottleHandle {
        &self.snapshots
    }

    /// The one limit stock applies to a whole HTTP call, connecting included.
    pub(super) fn request_timeout(&self) -> std::time::Duration {
        let millis = self.value["timeout"].as_u64();
        std::time::Duration::from_millis(millis.expect("validated CCXT request timeout"))
    }

    /// Age at which a request starts a reload of this venue's metadata.
    pub(super) fn catalog_ttl(&self) -> std::time::Duration {
        self.catalog_ttl
    }

    pub(super) fn for_scope(&self, venue: Venue, scope: CatalogScope) -> ccxt::Value {
        use CatalogScope::*;
        let mut value = self.value.clone();
        let types = super::venues::dispatch!(venue, exchange => exchange::market_types(scope));
        if let Some(types) = types {
            if !value["options"]["fetchMarkets"].is_object() {
                value["options"]["fetchMarkets"] = json!({});
            }
            value["options"]["fetchMarkets"]["types"] = json!(types);
        }
        if scope == Spot {
            value["options"]["defaultType"] = json!("spot");
        } else if scope == Option {
            value["options"]["defaultType"] = json!("option");
        }
        if scope == Inverse {
            value["options"]["defaultSubType"] = json!("inverse");
        } else if matches!(scope, Spot | Option) {
            // A linear default takes precedence over Binance's spot/option type.
            value["options"]["defaultSubType"] = json!(null);
        }
        ccxt::Value::from_json(&value)
    }
}

mod provider;
pub(super) use provider::{exchange_error, rate_limited, Provider};

#[cfg(test)]
mod tests;
