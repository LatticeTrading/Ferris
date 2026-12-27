//! Hyperliquid provider configuration and catalog identity policy.

use ccxt::types::Market;
use serde_json::{json, Value as JsonValue};

use crate::{
    config::Config,
    exchanges::{
        ccxt::{
            catalog::CatalogMarket,
            convert::{json_string, IdentityParts, TradingMetadata},
            venue::{CatalogScope, Venue},
        },
        traits::ExchangeError,
    },
    models::{AssetClass, Fees, UnifiedMarket, UnifiedMarketType},
};

use super::scope_error;

pub(in crate::exchanges::ccxt) mod categories;
mod l2;
pub(in crate::exchanges::ccxt) mod live;
pub(in crate::exchanges::ccxt) mod rest;
pub(in crate::exchanges::ccxt) mod spending;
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
    Ok(json!({
        "public": config.hyperliquid_base_url,
        "private": config.hyperliquid_base_url
    }))
}

/// Stock's `fetchMarkets.hip3.limit` defaults to 10 and silently drops every
/// deployer DEX after the tenth. The discovered `perpDexs` list is finite and
/// the stock loop stops at its length, so the bound is raised to `u32::MAX`:
/// every discovered deployer is loaded, and positional `baseId` offsets are
/// untouched because stock derives them from the full discovered list order.
const HIP3_DEX_LIMIT: i64 = u32::MAX as i64;

pub(in crate::exchanges::ccxt) fn configure(
    config: &Config,
    value: &mut JsonValue,
) -> Result<(), ExchangeError> {
    // HIP3 market parsing needs the stock currency cache for collateral names.
    value["has"] = json!({"fetchCurrencies": true});
    value["options"]["fetchMarkets"]["hip3"]["limit"] = json!(HIP3_DEX_LIMIT);
    // Stock paces these at costs of 2, 4 and 10, as if they had the per-minute
    // budget to themselves. Metadata loads and statistics polls run beside them.
    // What candles and trades cost by their rows, `spending` adds.
    let by_rows = spending::BASE;
    value["api"]["public"]["post"]["info"]["byType"] =
        json!({"l2Book": 3, "candleSnapshot": by_rows, "recentTrades": by_rows});
    let ws = crate::hyperliquid::ws_url(&config.hyperliquid_base_url)?;
    value["urls"]["api"]["ws"] = json!({"public": ws, "private": ws});
    Ok(())
}

/// Loading this catalog costs one default-weight `info` request per deployer
/// DEX (see `HIP3_DEX_LIMIT`) against a small per-IP budget that snapshots and
/// statistics share. It is therefore reused for minutes; listings and
/// delistings are observed at this cadence, not every 30 seconds.
pub(in crate::exchanges::ccxt) fn catalog_ttl(config: &Config) -> std::time::Duration {
    std::time::Duration::from_millis(config.hyperliquid_catalog_ttl_ms)
}

pub(in crate::exchanges::ccxt) fn scope(
    scope: CatalogScope,
) -> Result<CatalogScope, ExchangeError> {
    match scope {
        // One load serves every product. A profile each would repeat the
        // requests on the shared budget.
        CatalogScope::Default | CatalogScope::Spot | CatalogScope::Linear => {
            Ok(CatalogScope::Default)
        }
        _ => Err(scope_error(Venue::Hyperliquid, scope)),
    }
}

pub(in crate::exchanges::ccxt) fn market_types(
    scope: CatalogScope,
) -> Option<&'static [&'static str]> {
    (scope == CatalogScope::Default).then_some(&["swap", "spot", "hip3"])
}

pub(in crate::exchanges::ccxt) fn identity(
    _market: &Market,
    product: UnifiedMarketType,
    info: &JsonValue,
    parts: &mut IdentityParts,
) -> Result<(), ExchangeError> {
    match product {
        UnifiedMarketType::Perp => {
            parts.native_id = json_string(info, "name").ok_or_else(|| {
                ExchangeError::UpstreamData("Hyperliquid perpetual has no native name".into())
            })?;
            let dex = json_string(info, "dex").unwrap_or_default();
            if !dex.is_empty() && json_string(info, "collateralTokenName").is_none() {
                return Err(ExchangeError::UpstreamData(
                    "HIP3 collateral metadata is not qualified".into(),
                ));
            }
            parts.dex = Some(dex);
        }
        UnifiedMarketType::Spot => {
            let index = hyperliquid_spot_index(info).ok_or_else(|| {
                ExchangeError::UpstreamData("Hyperliquid spot market has no native index".into())
            })?;
            parts.native_id = format!("@{index}");
        }
        _ => {}
    }
    Ok(())
}

/// The native upstream coin handle for a loaded market.
///
/// Perpetuals (native and HIP3 deployer-prefixed) use the catalog native name
/// (`info.name`, e.g. `BTC` or `xyz:XYZ100`); spot uses the stock market id.
/// These are the exact strings stock itself sends for `l2Book` (the `l2` feed
/// takes the same ones), `candleSnapshot`, `recentTrades` and the Pro subscription `coin`, so request
/// construction never re-derives a handle from display text and two deployers
/// listing the same asset stay isolated.
pub(in crate::exchanges::ccxt) fn native_coin(
    market: &CatalogMarket,
) -> Result<&str, ExchangeError> {
    if market.market.market_type == UnifiedMarketType::Perp {
        let native = market
            .market
            .identity
            .as_ref()
            .map(|identity| identity.exchange_market_id.as_str())
            .filter(|native| !native.is_empty())
            .ok_or_else(|| {
                ExchangeError::UpstreamData("Hyperliquid perpetual has no native name".into())
            })?;
        // Stock builds `l2Book`/`candleSnapshot` coins from `baseName`, so a
        // loaded perpetual whose raw metadata lacks it, or disagrees with the
        // catalog native name, is not one identity. Neither string is safe.
        if market.raw.get("baseName").and_then(JsonValue::as_str) != Some(native) {
            return Err(ExchangeError::UpstreamData(
                "Hyperliquid native name disagrees with stock baseName".into(),
            ));
        }
        return Ok(native);
    }
    market
        .raw
        .get("id")
        .and_then(JsonValue::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| ExchangeError::UpstreamData("Hyperliquid market has no stock id".into()))
}

/// The exchange's own perpetuals are coins. Its metadata says nothing of
/// builder markets, which [`categories`] file, nor of spot tokens.
pub(in crate::exchanges::ccxt) fn asset_class(
    market: &Market,
    info: &JsonValue,
) -> Option<AssetClass> {
    (market.swap && json_string(info, "dex").is_none()).then_some(AssetClass::Crypto)
}

pub(in crate::exchanges::ccxt) fn raw_symbol(market: &Market, info: &JsonValue) -> String {
    json_string(info, "name").unwrap_or_else(|| market.id.clone())
}

pub(in crate::exchanges::ccxt) fn aliases(
    _source: &Market,
    converted: &UnifiedMarket,
    aliases: &mut Vec<String>,
) {
    aliases.push(converted.base.clone());
}

pub(in crate::exchanges::ccxt) use super::coin_override as symbol_override;

fn hyperliquid_spot_index(raw_info: &JsonValue) -> Option<String> {
    match raw_info.get("index") {
        Some(JsonValue::Number(number)) => number.as_u64().map(|value| value.to_string()),
        Some(JsonValue::String(value)) => value.parse::<u64>().ok().map(|index| index.to_string()),
        _ => None,
    }
}

pub(in crate::exchanges::ccxt) use super::defaults::{
    catalog_default, category, data_default, display_quote, PREWARM, RATE_LIMIT_PAUSES,
};

/// <https://hyperliquid.gitbook.io/hyperliquid-docs/trading/fees>, read on
/// 2026-12-27.
pub(in crate::exchanges::ccxt) fn trading_metadata(
    market: &Market,
    info: &JsonValue,
) -> TradingMetadata {
    let defaults = super::defaults::trading_metadata(market, info);
    TradingMetadata {
        fees: if market.swap && json_string(info, "dex").is_some() {
            builder_fees(defaults.fees, info)
        } else if market.spot
            && [&market.base, &market.quote]
                .iter()
                .all(|coin| is_quote(coin))
        {
            defaults.fees.times(0.2)
        } else {
            // 4.5 / 1.5, and 7 / 4 for spot.
            defaults.fees
        },
        ..defaults
    }
}

/// Assets that spot markets are quoted in. Pairs of two of them cost a fifth.
/// `USDT` is stock's name for USDT0.
fn is_quote(coin: &str) -> bool {
    matches!(coin, "USDC" | "USDE" | "USDT" | "USDH")
}

/// The base rates, times what the market's deployer takes on top, and a tenth
/// of that in growth mode. Unknown without the deployer's scale. The discount
/// for aligned quote assets is left out, so this is an upper limit.
fn builder_fees(base: Fees, info: &JsonValue) -> Fees {
    let scale = json_string(info, "deployerFeeScale").and_then(|scale| scale.parse::<f64>().ok());
    let Some(scale) = scale.filter(|scale| scale.is_finite() && *scale >= 0.0) else {
        return Fees::default();
    };
    let deployer = if scale < 1.0 {
        1.0 + scale
    } else {
        2.0 * scale
    };
    let growth = if json_string(info, "growthMode").as_deref() == Some("enabled") {
        0.1
    } else {
        1.0
    };
    base.times(deployer * growth)
}

pub(in crate::exchanges::ccxt) const DATA_SCOPE: CatalogScope = CatalogScope::Default;
