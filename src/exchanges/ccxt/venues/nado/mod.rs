//! Nado public spot and linear perpetual markets. All wire acquisition and
//! parsing stays in the pinned CCXT provider.
use ccxt::types::Market;
use serde_json::{json, Value as JsonValue};

use crate::{
    config::Config,
    exchanges::{
        ccxt::{
            convert::{json_string, IdentityParts},
            venue::{CatalogScope, Venue},
        },
        traits::ExchangeError,
    },
    models::{UnifiedMarket, UnifiedMarketType},
};

pub(in crate::exchanges::ccxt) mod rest;
pub(in crate::exchanges::ccxt) mod statistics;
pub(in crate::exchanges::ccxt) mod stream;

pub(in crate::exchanges::ccxt) fn capabilities() -> crate::models::ExchangeDataCapabilities {
    let mut capabilities = super::super::capabilities::for_venue(
        statistics::PROFILE.products,
        true,
        false,
        true,
        crate::models::RealtimeMode::Polling,
    );
    capabilities.realtime.trades = crate::models::RealtimeCapability::unsupported(
        crate::models::CapabilityReason::UpstreamTransportUnavailable,
        "Nado production websocket transport requires unsupported permessage-deflate",
    );
    capabilities.realtime.orderbook = crate::models::RealtimeCapability::unsupported(
        crate::models::CapabilityReason::AdapterNotImplemented,
        "Nado live books require snapshot/delta synchronization absent from the pinned CCXT adapter",
    );
    capabilities.realtime.ohlcv = crate::models::RealtimeCapability::unsupported(
        crate::models::CapabilityReason::UpstreamTransportUnavailable,
        "Nado production websocket transport requires unsupported permessage-deflate",
    );
    capabilities
}

pub(in crate::exchanges::ccxt) fn api(config: &Config) -> Result<JsonValue, ExchangeError> {
    let gateway = config.nado_gateway_base_url.trim_end_matches('/');
    let archive = config.nado_archive_base_url.trim_end_matches('/');
    Ok(json!({
        "gateway": format!("{gateway}/v1"),
        "gatewayV2": format!("{gateway}/v2"),
        "archive": format!("{archive}/v1"),
        "archiveV2": format!("{archive}/v2"),
        "ws": {"subscriptions": config.nado_ws_url}
    }))
}

pub(in crate::exchanges::ccxt) fn configure(
    _: &Config,
    value: &mut JsonValue,
) -> Result<(), ExchangeError> {
    // fetch_markets already acquires assets, pairs and symbols. The separate
    // currencies load repeats assets and is not used by Ferris.
    value["has"] = json!({"fetchCurrencies": false});
    // Stock (25) spends the whole budget of 400 per 10 seconds. Snapshots share
    // it with metadata loads and statistics polls.
    value["rateLimit"] = json!(26);
    Ok(())
}

pub(in crate::exchanges::ccxt) fn scope(
    scope: CatalogScope,
) -> Result<CatalogScope, ExchangeError> {
    match scope {
        // Stock loads both families regardless of the selector.
        CatalogScope::Default | CatalogScope::Spot | CatalogScope::Linear => {
            Ok(CatalogScope::Default)
        }
        _ => Err(super::scope_error(Venue::Nado, scope)),
    }
}

pub(in crate::exchanges::ccxt) fn identity(
    market: &Market,
    _: UnifiedMarketType,
    _: &JsonValue,
    parts: &mut IdentityParts,
) -> Result<(), ExchangeError> {
    if market.id.parse::<u32>().is_err() {
        return Err(ExchangeError::UpstreamData(
            "invalid Nado product id".into(),
        ));
    }
    if market.contract {
        parts.settlement_asset_id = json_string(&market.raw.to_json(), "settleId");
        parts.contract_type = Some("PERPETUAL".into());
    }
    Ok(())
}

pub(in crate::exchanges::ccxt) fn raw_symbol(market: &Market, info: &JsonValue) -> String {
    json_string(info, "ticker_id").unwrap_or_else(|| market.id.clone())
}

pub(in crate::exchanges::ccxt) fn aliases(
    source: &Market,
    _: &UnifiedMarket,
    aliases: &mut Vec<String>,
) {
    if let Some(ticker) = json_string(&source.raw.to_json()["info"], "ticker_id") {
        aliases.push(ticker);
    }
}

pub(in crate::exchanges::ccxt) use super::coin_override as symbol_override;
/// The rates in the exchange's list are those of the entry tier, also where a
/// market has its own, as currencies do (<https://docs.nado.xyz/core/fees-and-rebates>
/// and <https://docs.nado.xyz/market-parameters/fx-perpetuals>, read on 2026-12-27).
pub(in crate::exchanges::ccxt) use super::defaults::trading_metadata;
pub(in crate::exchanges::ccxt) use super::defaults::{
    asset_class, catalog_default, catalog_ttl, category, data_default, display_quote, market_types,
    PREWARM, RATE_LIMIT_PAUSES,
};
pub(in crate::exchanges::ccxt) const DATA_SCOPE: CatalogScope = CatalogScope::Default;
