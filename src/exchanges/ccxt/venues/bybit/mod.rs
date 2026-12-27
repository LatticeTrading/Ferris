//! Bybit provider configuration and catalog identity policy.

use std::time::Duration;

use ccxt::types::Market;
use serde_json::{json, Value as JsonValue};

use crate::{
    config::Config,
    exchanges::{
        ccxt::{
            catalog::CatalogMarket,
            convert::{json_bool, json_string, IdentityParts, TradingMetadata},
            venue::CatalogScope,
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
    Ok(json!({
        "spot": config.bybit_base_url,
        "futures": config.bybit_base_url,
        "v2": config.bybit_base_url,
        "public": config.bybit_base_url,
        "private": config.bybit_base_url
    }))
}

/// Stock reads one page of 500 options per coin unless told to follow the
/// cursor; BTC and ETH have more. It then also returns options that do not
/// trade yet, which the catalog marks inactive.
pub(in crate::exchanges::ccxt) fn configure(
    _config: &Config,
    value: &mut JsonValue,
) -> Result<(), ExchangeError> {
    value["options"]["fetchMarkets"]["loadAllOptions"] = json!(true);
    Ok(())
}

pub(in crate::exchanges::ccxt) fn scope(
    scope: CatalogScope,
) -> Result<CatalogScope, ExchangeError> {
    Ok(scope)
}

pub(in crate::exchanges::ccxt) fn market_types(
    scope: CatalogScope,
) -> Option<&'static [&'static str]> {
    match scope {
        CatalogScope::Spot => Some(&["spot"]),
        CatalogScope::Linear => Some(&["linear"]),
        CatalogScope::Inverse => Some(&["inverse"]),
        CatalogScope::Option => Some(&["option"]),
        CatalogScope::Default => Some(&["linear", "inverse", "spot"]),
    }
}

pub(in crate::exchanges::ccxt) fn identity(
    market: &Market,
    _product: UnifiedMarketType,
    info: &JsonValue,
    parts: &mut IdentityParts,
) -> Result<(), ExchangeError> {
    parts.category = category(market);
    if market.contract {
        parts.settle = json_string(info, "settleCoin").or(parts.settle.take());
        parts.settlement_asset_id = parts.settle.clone();
    }
    Ok(())
}

pub(in crate::exchanges::ccxt) fn category(market: &Market) -> Option<String> {
    Some(
        if market.option {
            "option"
        } else if market.spot {
            "spot"
        } else if market.linear == Some(true) {
            "linear"
        } else {
            "inverse"
        }
        .to_string(),
    )
}

/// `symbolType`. It is empty for most coins; `innovation` and `adventure` are
/// risk zones for coins. Options do not carry it.
pub(in crate::exchanges::ccxt) fn asset_class(
    _market: &Market,
    info: &JsonValue,
) -> Option<AssetClass> {
    match info.get("symbolType")?.as_str()? {
        "" | "innovation" | "adventure" => Some(AssetClass::Crypto),
        "stock" | "ETF" | "xstocks" => Some(AssetClass::Stock),
        "commodity" => Some(AssetClass::Commodity),
        "forex" => Some(AssetClass::Fx),
        _ => None,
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
    entry.market.market_type != UnifiedMarketType::Option
}

pub(in crate::exchanges::ccxt) fn data_default() -> (Option<UnifiedMarketType>, Option<&'static str>)
{
    (None, Some("linear"))
}

pub(in crate::exchanges::ccxt) use super::coin_override as symbol_override;

pub(in crate::exchanges::ccxt) use super::defaults::{catalog_ttl, display_quote, raw_symbol};

pub(in crate::exchanges::ccxt) fn trading_metadata(
    market: &Market,
    info: &JsonValue,
) -> TradingMetadata {
    // The exchange's list has no rates, and stock fills in old ones. All pages
    // were read on 2026-12-27.
    let kind = json_string(info, "symbolType");
    let fees = if market.option {
        // <https://www.bybit.com/en/fee/options> is a share of the underlying's
        // price, not of the trade's value.
        Fees::default()
    } else if !market.contract {
        // <https://www.bybit.com/en/fee/spot>
        match kind.as_deref() {
            None if FIAT.contains(&market.quote.as_str()) => Fees::bps(20.0, 15.0),
            None => Fees::bps(10.0, 10.0),
            Some("adventure" | "xstocks") => Fees::bps(20.0, 20.0),
            Some(_) => Fees::default(),
        }
    } else {
        // <https://www.bybit.com/en/fee/futures>. `/v5/market/fee-group-info`
        // files these four under "TradFi", also before they are listed.
        match kind.as_deref() {
            Some("stock" | "ETF" | "commodity" | "forex") => Fees::bps(2.75, 0.0),
            _ if json_bool(info, "isPreListing") == Some(true) => Fees::bps(10.0, 4.0),
            Some("innovation") => Fees::bps(11.0, 4.0),
            None => Fees::bps(5.5, 2.0),
            Some(_) => Fees::default(),
        }
    };
    TradingMetadata {
        fees,
        ..super::defaults::trading_metadata(market, info)
    }
}

/// Government currencies that spot markets are quoted in.
const FIAT: [&str; 6] = ["AED", "BRL", "EUR", "PLN", "TRY", "USD"];

/// Bybit's refusals (10006) are short: in production the calls sent right after
/// one succeeded. A blocked address gets HTTP 403, which is not repeated.
pub(in crate::exchanges::ccxt) const RATE_LIMIT_PAUSES: &[Duration] =
    &[Duration::from_millis(500); 4];

pub(in crate::exchanges::ccxt) const DATA_SCOPE: CatalogScope = CatalogScope::Linear;
pub(in crate::exchanges::ccxt) const PREWARM: &[CatalogScope] = &[
    CatalogScope::Default,
    CatalogScope::Linear,
    CatalogScope::Inverse,
];
