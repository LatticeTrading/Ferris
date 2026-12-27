//! Extended provider configuration and catalog identity policy.

use ccxt::types::Market;
use serde_json::{json, Value as JsonValue};

use crate::{
    config::Config,
    exchanges::{
        ccxt::{
            convert::{json_bool, json_string, IdentityParts, TradingMetadata},
            venue::{CatalogScope, Venue},
        },
        traits::ExchangeError,
    },
    models::{AssetClass, Fees, UnifiedMarket, UnifiedMarketType},
};

use super::scope_error;

pub(in crate::exchanges::ccxt) mod rest;
pub(in crate::exchanges::ccxt) mod statistics;
pub(in crate::exchanges::ccxt) mod stream;

/// Stock per-channel streams deliver trades, order books and candles (verified
/// live on 2026-12-09); the earlier 403 on the WebSocket upgrade no longer occurs.
pub(in crate::exchanges::ccxt) fn capabilities() -> crate::models::ExchangeDataCapabilities {
    let mut capabilities = super::super::capabilities::for_venue(
        statistics::PROFILE.products,
        true,
        true,
        true,
        crate::models::RealtimeMode::Polling,
    );
    let orderbook = capabilities.realtime.orderbook;
    capabilities.realtime.orderbook = orderbook.disclosed(
        crate::models::CapabilityState::Supported,
        "Indicative for RFQ markets (`info.isRfq`); every book reports `liquidityKind`",
    );
    capabilities
}

/// Extended public prints carry `tT`: `TRADE`, `LIQUIDATION` or `DELEVERAGE`
/// (REST `/info/markets/{market}/trades` and the `publicTrades` stream alike).
pub(in crate::exchanges::ccxt) fn forced_trade(
    info: &ccxt::Value,
) -> Option<crate::models::ForcedTradeKind> {
    match ccxt::value::get_value_k(info, "tT").as_str()? {
        "LIQUIDATION" => Some(crate::models::ForcedTradeKind::Liquidation),
        "DELEVERAGE" => Some(crate::models::ForcedTradeKind::Deleverage),
        _ => None,
    }
}

pub(in crate::exchanges::ccxt) fn api(config: &Config) -> Result<JsonValue, ExchangeError> {
    Ok({
        // Ferris config includes /api/v1; stock signing adds /api/{version}.
        let base = config.extended_rest_base_url.trim_end_matches('/');
        let base = base.strip_suffix("/api/v1").ok_or_else(|| {
            ExchangeError::Internal(
                "EXTENDED_REST_BASE_URL must end in /api/v1 for stock CCXT signing".into(),
            )
        })?;
        json!({"rest": base, "ws": config.extended_ws_url})
    })
}

pub(in crate::exchanges::ccxt) fn scope(
    scope: CatalogScope,
) -> Result<CatalogScope, ExchangeError> {
    match scope {
        CatalogScope::Default | CatalogScope::Linear => Ok(CatalogScope::Default),
        _ => Err(scope_error(Venue::Extended, scope)),
    }
}

pub(in crate::exchanges::ccxt) fn identity(
    _market: &Market,
    product: UnifiedMarketType,
    info: &JsonValue,
    parts: &mut IdentityParts,
) -> Result<(), ExchangeError> {
    parts.settle = json_string(info, "collateralAssetName").or(parts.settle.take());
    parts.settlement_asset_id = info
        .pointer("/l2Config/collateralId")
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    if product == UnifiedMarketType::Perp {
        parts.contract_type = Some("PERPETUAL".into());
    }
    Ok(())
}

/// `category` tells coins from everything else (`RWA`), whose `subCategory` then
/// says what it is. Coins delisted long ago still have their old categories.
pub(in crate::exchanges::ccxt) fn asset_class(
    _market: &Market,
    info: &JsonValue,
) -> Option<AssetClass> {
    match asset_kind(info)? {
        Kind::Crypto => Some(AssetClass::Crypto),
        Kind::RealWorld => match json_string(info, "subCategory")?.as_str() {
            "Equity" => Some(AssetClass::Stock),
            "Commodity" => Some(AssetClass::Commodity),
            "FX" => Some(AssetClass::Fx),
            "Pre-market" => Some(AssetClass::PreIpo),
            "ETF/Index" => fund_or_index(info),
            _ => None,
        },
    }
}

enum Kind {
    Crypto,
    RealWorld,
}

fn asset_kind(info: &JsonValue) -> Option<Kind> {
    match json_string(info, "category")?.as_str() {
        "Crypto" | "L1" | "L2" | "Infra" => Some(Kind::Crypto),
        "RWA" => Some(Kind::RealWorld),
        _ => None,
    }
}

/// Extended files ETFs and indexes together. The description names most ETFs,
/// and an index carries its number (`SPX500m`, `JP225`), which no ETF's ticker
/// does. What shows neither stays unknown.
fn fund_or_index(info: &JsonValue) -> Option<AssetClass> {
    if json_string(info, "description")?.contains("ETF") {
        return Some(AssetClass::Stock);
    }
    let name = json_string(info, "assetName")?;
    // Not the number of the markets that trade around the clock on weekdays.
    let ticker = name.strip_suffix("_24_5").unwrap_or(&name);
    ticker
        .contains(|c: char| c.is_ascii_digit())
        .then_some(AssetClass::Index)
}

pub(in crate::exchanges::ccxt) fn display_quote(info: &JsonValue, quote: &str) -> String {
    // Native collateral is USD; stock CCXT remaps it to USDC. Keep the familiar
    // display pair while identity() above retains native settlement metadata.
    json_string(info, "collateralAssetName").unwrap_or_else(|| quote.to_string())
}

pub(in crate::exchanges::ccxt) fn category(_market: &Market) -> Option<String> {
    Some("perpetual".to_string())
}

pub(in crate::exchanges::ccxt) fn aliases(
    _source: &Market,
    converted: &UnifiedMarket,
    aliases: &mut Vec<String>,
) {
    let (base, quote) = (&converted.base, &converted.quote);
    aliases.push(base.clone());
    aliases.push(format!("{base}-{quote}"));
    aliases.push(format!("{base}/{quote}:{quote}"));
}

pub(in crate::exchanges::ccxt) use super::coin_override as symbol_override;

pub(in crate::exchanges::ccxt) fn rest_core(
    config: Option<ccxt::Value>,
) -> ccxt::exchanges::extended::ExtendedCore {
    let mut core = ccxt::exchanges::extended::ExtendedCore::new(config);
    // Extended rejects a missing User-Agent; 4.5.85 ignores its config key.
    core.exchange.userAgent = ccxt::Value::from("Ferris/1.0");
    core
}

pub(in crate::exchanges::ccxt) use super::defaults::{
    catalog_default, catalog_ttl, configure, data_default, market_types, raw_symbol, PREWARM,
    RATE_LIMIT_PAUSES,
};

/// <https://docs.extended.exchange/trading/trading-fees-and-rebates>, read on
/// 2026-12-27. Stock still has the rates before that.
pub(in crate::exchanges::ccxt) fn trading_metadata(
    market: &Market,
    info: &JsonValue,
) -> TradingMetadata {
    let taker = if market.spot {
        Some(5.5)
    } else {
        match asset_kind(info) {
            Some(Kind::Crypto) => Some(3.5),
            Some(Kind::RealWorld) => Some(1.5),
            None => None,
        }
    };
    // Market makers fill every order there, also one that rested.
    let maker = if json_bool(info, "isRfq") == Some(true) {
        taker
    } else {
        taker.map(|_| 0.0)
    };
    TradingMetadata {
        fees: Fees {
            taker_bps: taker,
            maker_bps: maker,
        },
        ..super::defaults::trading_metadata(market, info)
    }
}

pub(in crate::exchanges::ccxt) const DATA_SCOPE: CatalogScope = CatalogScope::Default;
