//! Binance provider configuration and catalog identity policy.

use std::sync::Arc;

use ccxt::{exchange::Exchange, types::Market, value::get_value_k, Value};
use serde_json::{json, Value as JsonValue};

use crate::{
    config::Config,
    exchanges::{
        ccxt::{
            catalog::CatalogMarket,
            convert::{json_string, IdentityParts},
            venue::CatalogScope,
        },
        traits::ExchangeError,
    },
    models::{AssetClass, UnifiedMarket, UnifiedMarketType},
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
    Ok({
        let base = config.binance_base_url.trim_end_matches('/');
        let mut urls = json!({
            "fapiPublic": format!("{base}/fapi/v1"),
            "fapiPrivate": format!("{base}/fapi/v1"),
            "fapiPublicV2": format!("{base}/fapi/v2"),
            "fapiPrivateV2": format!("{base}/fapi/v2"),
            "fapiPublicV3": format!("{base}/fapi/v3"),
            "fapiPrivateV3": format!("{base}/fapi/v3")
        });
        // A custom gateway serves all public products. With the default
        // USD-M host, leave the other stock product hosts intact.
        if base != "https://fapi.binance.com" {
            urls["dapiPublic"] = json!(format!("{base}/dapi/v1"));
            urls["eapiPublic"] = json!(format!("{base}/eapi/v1"));
            urls["public"] = json!(format!("{base}/api/v3"));
        }
        urls
    })
}

pub(in crate::exchanges::ccxt) fn configure(
    _config: &Config,
    value: &mut JsonValue,
) -> Result<(), ExchangeError> {
    value["options"]["fetchCurrencies"] = json!(false);
    Ok(())
}

pub(in crate::exchanges::ccxt) fn scope(
    scope: CatalogScope,
) -> Result<CatalogScope, ExchangeError> {
    match scope {
        CatalogScope::Default => Ok(CatalogScope::Linear),
        _ => Ok(scope),
    }
}

pub(in crate::exchanges::ccxt) fn market_types(
    scope: CatalogScope,
) -> Option<&'static [&'static str]> {
    match scope {
        CatalogScope::Spot => Some(&["spot"]),
        CatalogScope::Linear => Some(&["linear"]),
        CatalogScope::Inverse => Some(&["inverse"]),
        CatalogScope::Option => Some(&["option"]),
        CatalogScope::Default => None,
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

/// `underlyingType`, which only the futures metadata carries. Stocks are filed
/// by their market: `EQUITY`, `HK_EQUITY`, `KR_EQUITY` and so on.
pub(in crate::exchanges::ccxt) fn asset_class(
    _market: &Market,
    info: &JsonValue,
) -> Option<AssetClass> {
    match json_string(info, "underlyingType")?.as_str() {
        "COIN" => Some(AssetClass::Crypto),
        "INDEX" => Some(AssetClass::Index),
        "COMMODITY" => Some(AssetClass::Commodity),
        "FX" => Some(AssetClass::Fx),
        "PREMARKET" => Some(AssetClass::PreIpo),
        kind if kind == "EQUITY" || kind.ends_with("_EQUITY") => Some(AssetClass::Stock),
        _ => None,
    }
}

/// Stock knows a perpetual by the type `PERPETUAL` or by the delivery date of
/// contracts without one, so a `TRADIFI_PERPETUAL` that got a date because it
/// will be delisted turns into a dated future, with another symbol. Make such
/// markets perpetuals again, for every later call too. False if there are none.
pub(in crate::exchanges::ccxt) fn retype_perpetuals(exchange: &mut Exchange) -> bool {
    let dated: Vec<_> = exchange
        .markets
        .as_map()
        .into_iter()
        .flatten()
        .filter(|(_, market)| {
            get_value_k(market, "future").as_bool() == Some(true)
                && get_value_k(&get_value_k(market, "info"), "contractType")
                    .as_str()
                    .is_some_and(|kind| kind.ends_with("PERPETUAL"))
        })
        .map(|(symbol, market)| (symbol.clone(), market.clone()))
        .collect();
    let Value::Dict(markets) = &mut exchange.markets else {
        return false;
    };
    let any = !dated.is_empty();
    for (dated_symbol, mut market) in dated {
        // `FLEX/USDT:USDT-261229` is `FLEX/USDT:USDT`.
        let symbol = dated_symbol
            .rsplit_once('-')
            .map_or(dated_symbol.as_str(), |(symbol, _)| symbol);
        for (key, value) in [
            ("symbol", Value::from(symbol)),
            ("type", Value::from("swap")),
            ("swap", Value::Bool(true)),
            ("future", Value::Bool(false)),
            ("expiry", Value::Null),
            ("expiryDatetime", Value::Null),
        ] {
            ccxt::set_value(&mut market, &Value::from(key), value);
        }
        let markets = Arc::make_mut(markets);
        markets.shift_remove(&dated_symbol);
        markets.insert(symbol.to_string(), market.clone());
        let id = get_value_k(&market, "id");
        ccxt::set_value(&mut exchange.markets_by_id, &id, Value::from(vec![market]));
    }
    any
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
    entry.linear == Some(true) && entry.market.market_type != UnifiedMarketType::Option
}

pub(in crate::exchanges::ccxt) fn data_default() -> (Option<UnifiedMarketType>, Option<&'static str>)
{
    (None, Some("linear"))
}

pub(in crate::exchanges::ccxt) use super::coin_override as symbol_override;

pub(in crate::exchanges::ccxt) use super::defaults::{
    catalog_ttl, category, display_quote, raw_symbol, trading_metadata, RATE_LIMIT_PAUSES,
};

pub(in crate::exchanges::ccxt) const DATA_SCOPE: CatalogScope = CatalogScope::Default;
pub(in crate::exchanges::ccxt) const PREWARM: &[CatalogScope] = &[
    CatalogScope::Linear,
    CatalogScope::Spot,
    CatalogScope::Inverse,
];
