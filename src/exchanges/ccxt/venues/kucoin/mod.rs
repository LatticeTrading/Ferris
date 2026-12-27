//! KuCoin spot and contract markets.
//!
//! Stock `KucoinCore` owns transport and every parser; these are Ferris
//! policies. One `load_markets` acquires spot and all contracts together
//! (linear/inverse perpetuals and dated futures), so the acquisition scope
//! cannot separate contract subtypes.
use ccxt::types::Market;
use serde_json::{json, Value as JsonValue};

use crate::{
    config::Config,
    exchanges::{
        ccxt::{
            convert::{json_string, IdentityParts, TradingMetadata},
            venue::{CatalogScope, Venue},
        },
        traits::ExchangeError,
    },
    models::{AssetClass, Fees, UnifiedMarket, UnifiedMarketType},
};

pub(in crate::exchanges::ccxt) mod rest;
pub(in crate::exchanges::ccxt) mod statistics;
pub(in crate::exchanges::ccxt) mod stream;

pub(in crate::exchanges::ccxt) fn capabilities() -> crate::models::ExchangeDataCapabilities {
    super::super::capabilities::for_venue(
        statistics::PROFILE.products,
        true,
        true,
        true,
        crate::models::RealtimeMode::Polling,
    )
}

pub(in crate::exchanges::ccxt) fn api(config: &Config) -> Result<JsonValue, ExchangeError> {
    let spot = config.kucoin_rest_base_url.trim_end_matches('/');
    let futures = config.kucoin_futures_rest_base_url.trim_end_matches('/');
    // The `ws` values are stable owner identities, not the connected URL: the
    // public socket URL is minted per session by a REST bullet negotiation.
    Ok(json!({
        "public": spot,
        "private": spot,
        "futuresPublic": futures,
        "futuresPrivate": futures,
        "uta": spot,
        "utaV2": spot,
        "utaPrivate": spot,
        "ws": {
            "spot": config.kucoin_ws_url,
            "futures": config.kucoin_futures_ws_url,
            "private": config.kucoin_ws_url
        }
    }))
}

pub(in crate::exchanges::ccxt) fn configure(
    _config: &Config,
    value: &mut JsonValue,
) -> Result<(), ExchangeError> {
    // Ferris does not use ticker-embedded fees or the currencies catalog. Skip
    // both so one catalog load stays a symbols/contracts request.
    value["options"]["fetchMarkets"] = json!({"fetchTickersFees": false});
    // `load_markets` keys currencies off `has.fetchCurrencies`, not the option.
    value["has"] = json!({"fetchCurrencies": false});
    // 4.5.92 reports the actual buffered length and checks it BEFORE appending
    // the incoming delta. Zero requests the seed on the first delta (the old
    // 4.5.85 Dict-handle workaround used one and now waits for a second delta).
    // Stock still owns the snapshot and delta replay.
    value["options"]["watchOrderBook"] = json!({"snapshotDelay": 0});
    // Stock (7.5) spends the whole budget of 4,000 per 30 seconds. Snapshots
    // share it with metadata loads and statistics polls.
    value["rateLimit"] = json!(7.75);
    Ok(())
}

pub(in crate::exchanges::ccxt) fn scope(
    scope: CatalogScope,
) -> Result<CatalogScope, ExchangeError> {
    match scope {
        CatalogScope::Default
        | CatalogScope::Spot
        | CatalogScope::Linear
        | CatalogScope::Inverse => Ok(scope),
        _ => Err(super::scope_error(Venue::Kucoin, scope)),
    }
}

pub(in crate::exchanges::ccxt) fn market_types(
    scope: CatalogScope,
) -> Option<&'static [&'static str]> {
    match scope {
        CatalogScope::Spot => Some(&["spot"]),
        // `fetch_contract_markets` ignores this list and returns every
        // contract; subtype selection happens on the loaded catalog.
        CatalogScope::Linear | CatalogScope::Inverse => Some(&["swap"]),
        CatalogScope::Default => Some(&["spot", "swap"]),
        CatalogScope::Option => None,
    }
}

pub(in crate::exchanges::ccxt) fn identity(
    market: &Market,
    _product: UnifiedMarketType,
    info: &JsonValue,
    parts: &mut IdentityParts,
) -> Result<(), ExchangeError> {
    if market.contract {
        // Native settlement asset id (e.g. USDT, USD, BTC) for inverse display.
        parts.settlement_asset_id = json_string(info, "settleCurrency");
        if market.swap {
            parts.contract_type = Some("PERPETUAL".into());
        }
    }
    Ok(())
}

/// `assetClass`, which only contracts carry.
pub(in crate::exchanges::ccxt) fn asset_class(
    _market: &Market,
    info: &JsonValue,
) -> Option<AssetClass> {
    match json_string(info, "assetClass")?.as_str() {
        "CRYPTO" => Some(AssetClass::Crypto),
        "STOCK" => Some(AssetClass::Stock),
        "COMMODITY" | "METAL" => Some(AssetClass::Commodity),
        _ => None,
    }
}

pub(in crate::exchanges::ccxt) fn aliases(
    _source: &Market,
    converted: &UnifiedMarket,
    aliases: &mut Vec<String>,
) {
    // Base-only aliases are convenient but ambiguous across spot and perp; the
    // shared resolver rejects collisions. Bare BASE/QUOTE display pairs are
    // ambiguous too and require a native id or product selector.
    if converted.market_type == UnifiedMarketType::Perp && converted.quote == "USDT" {
        aliases.push(converted.base.clone());
    }
}

pub(in crate::exchanges::ccxt) use super::coin_override as symbol_override;
pub(in crate::exchanges::ccxt) use super::defaults::{
    catalog_default, catalog_ttl, category, display_quote, raw_symbol, RATE_LIMIT_PAUSES,
};

/// <https://www.kucoin.com/support/48142946141635>, read on 2026-12-27. The
/// contracts' own rates are in the exchange's list. Of a spot market it gives
/// the class, A to C as 1 to 3, each 10 more than the one before; stock has
/// class A's rates for all.
pub(in crate::exchanges::ccxt) fn trading_metadata(
    market: &Market,
    info: &JsonValue,
) -> TradingMetadata {
    let defaults = super::defaults::trading_metadata(market, info);
    TradingMetadata {
        fees: if market.contract {
            defaults.fees
        } else {
            match info["feeCategory"].as_u64() {
                Some(class @ 1..=3) => Fees::bps(10.0, 10.0).times(class as f64),
                _ => Fees::default(),
            }
        },
        ..defaults
    }
}

/// KuCoin spot and perpetual display pairs share `BASE/QUOTE`, so a bare
/// display pair is ambiguous; distinct native ids and CCXT settlement symbols
/// resolve exactly, and a product selector disambiguates the rest.
pub(in crate::exchanges::ccxt) fn data_default() -> (Option<UnifiedMarketType>, Option<&'static str>)
{
    (None, None)
}

pub(in crate::exchanges::ccxt) const DATA_SCOPE: CatalogScope = CatalogScope::Default;
pub(in crate::exchanges::ccxt) const PREWARM: &[CatalogScope] =
    &[CatalogScope::Default, CatalogScope::Linear];
