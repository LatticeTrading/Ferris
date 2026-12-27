//! Aster provider configuration and catalog identity policy.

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

mod book;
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
    Ok({
        let base = config.aster_base_url.trim_end_matches('/');
        let mut urls = json!({
            "fapiPublic": format!("{base}/fapi"),
            "fapiPrivate": format!("{base}/fapi")
        });
        if base != "https://fapi.asterdex.com" {
            urls["sapiPublic"] = json!(format!("{base}/api"));
        }
        urls
    })
}

pub(in crate::exchanges::ccxt) fn scope(
    scope: CatalogScope,
) -> Result<CatalogScope, ExchangeError> {
    match scope {
        CatalogScope::Default | CatalogScope::Spot | CatalogScope::Linear => {
            Ok(CatalogScope::Default)
        }
        _ => Err(scope_error(Venue::Aster, scope)),
    }
}

pub(in crate::exchanges::ccxt) fn identity(
    market: &Market,
    _product: UnifiedMarketType,
    info: &JsonValue,
    parts: &mut IdentityParts,
) -> Result<(), ExchangeError> {
    if market.contract {
        parts.settle = json_string(info, "marginAsset").or(parts.settle.take());
        parts.settlement_asset_id = parts.settle.clone();
    }
    Ok(())
}

pub(in crate::exchanges::ccxt) fn category(market: &Market) -> Option<String> {
    Some(if market.spot { "spot" } else { "futures" }.to_string())
}

/// `underlyingSubType`: a list of what a market is and of campaigns it is in.
/// `underlyingType` is `COIN` for stocks as well.
pub(in crate::exchanges::ccxt) fn asset_class(
    _market: &Market,
    info: &JsonValue,
) -> Option<AssetClass> {
    let kinds = info.get("underlyingSubType")?.as_array()?;
    let any = |names: &[&str]| {
        let mut kinds = kinds.iter().filter_map(JsonValue::as_str);
        kinds.any(|kind| names.contains(&kind))
    };
    if any(&["STOCK", "ETF"]) {
        // A company that is not listed yet, such as OpenAI.
        Some(if any(&["pre-launch"]) {
            AssetClass::PreIpo
        } else {
            AssetClass::Stock
        })
    } else if any(&["Commodities"]) {
        Some(AssetClass::Commodity)
    } else {
        any(&["Top", "Meme", "AI"]).then_some(AssetClass::Crypto)
    }
}

pub(in crate::exchanges::ccxt) fn aliases(
    _source: &Market,
    converted: &UnifiedMarket,
    aliases: &mut Vec<String>,
) {
    if converted.market_type == UnifiedMarketType::Perp && converted.quote == "USDT" {
        aliases.push(converted.base.clone());
    }
}

pub(in crate::exchanges::ccxt) fn catalog_default(entry: &CatalogMarket) -> bool {
    entry.market.market_type == UnifiedMarketType::Perp
}

pub(in crate::exchanges::ccxt) fn data_default() -> (Option<UnifiedMarketType>, Option<&'static str>)
{
    (Some(UnifiedMarketType::Perp), None)
}

pub(in crate::exchanges::ccxt) use super::coin_override as symbol_override;

pub(in crate::exchanges::ccxt) use super::defaults::{
    catalog_ttl, configure, display_quote, market_types, raw_symbol, PREWARM, RATE_LIMIT_PAUSES,
};

/// "Group B" of <https://docs.asterdex.com/trading/perpetuals/fees-and-specs/fees>,
/// read on 2026-12-27. The exchange's API does not name it.
const GROUP_B: [&str; 17] = [
    "AEONUSDT",
    "ASTEROIDUSDT",
    "AVLUSDT",
    "BAYUSDT",
    "BASECATUSDT",
    "CARDSUSDT",
    "CATEUSDT",
    "DELTAUSDT",
    "FONEUSDT",
    "MEMEUSDT",
    "MARSCOINUSDT",
    "NESUSDT",
    "OUSDT",
    "OKBUSDT",
    "PREDICTUSDT",
    "PUNDIAIUSDT",
    "RTXUSDT",
];

pub(in crate::exchanges::ccxt) fn trading_metadata(
    market: &Market,
    info: &JsonValue,
) -> TradingMetadata {
    let real_world = info["underlyingSubType"].as_array().is_some_and(|kinds| {
        kinds
            .iter()
            .any(|kind| matches!(kind.as_str(), Some("STOCK" | "Commodities" | "ETF")))
    });
    TradingMetadata {
        // Stock has one old rate for every market.
        fees: if !market.contract {
            // <https://docs.asterdex.com/trading/spot/spot-fee-structure>, read
            // on 2026-12-27.
            Fees::bps(4.0, 0.5)
        } else if GROUP_B.contains(&market.id.as_str()) {
            Fees::bps(10.0, 0.0)
        } else if real_world {
            Fees::bps(1.25, 0.0)
        } else {
            Fees::bps(4.0, 0.0)
        },
        ..super::defaults::trading_metadata(market, info)
    }
}

pub(in crate::exchanges::ccxt) const DATA_SCOPE: CatalogScope = CatalogScope::Default;
