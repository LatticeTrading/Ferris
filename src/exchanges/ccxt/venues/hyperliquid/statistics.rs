//! Hyperliquid statistics: native field semantics over the catalog's own load.
//!
//! Stock `fetchTickers` repeats `fetchMarkets` request for request, and a
//! market's `info` already holds its live context (mark, oracle, funding, open
//! interest, volume). So the values are read from the loaded catalog, under the
//! receipt of the load that brought them, and nothing is asked twice.

use ccxt::{value::get_value_k, Value};
use serde_json::{json, Map, Value as JsonValue};
use tokio::time::Instant;

use crate::{
    exchanges::ccxt::{
        catalog::CatalogMarket,
        owner::CatalogSnapshot,
        statistics::{
            acquisition::Acquired,
            fields::{
                funding_field, invalid_pair, missing_pair, not_requested_pair, observed,
                price_field, volume_field,
            },
            scalars::{exchange_time, nonneg_number},
            Receipt,
        },
        statistics_profile::Profile,
        venue::{CatalogScope, Provider},
    },
    models::{
        FetchMarketStatsParams, FundingKind, FundingRateUnit, MarketStatsField,
        MarketStatsFieldName, MarketStatsSourceFailure, MarketStatsValue, OpenInterestValue,
        UnifiedMarketType,
    },
};

const HYPERLIQUID_LOAD: &str = "hyperliquid:ccxt:loadMarkets";

pub(in crate::exchanges::ccxt) async fn acquire(
    _provider: &mut Provider,
    _scope: CatalogScope,
    snapshot: &CatalogSnapshot,
    params: &FetchMarketStatsParams,
    acquired: &mut Acquired,
    _failures: &mut Vec<MarketStatsSourceFailure>,
) {
    if params.include_bulk {
        let rows = snapshot
            .catalog
            .entries()
            .iter()
            .map(|entry| {
                let ticker = json!({"symbol": entry.ccxt_symbol, "info": entry.raw["info"]});
                (entry.ccxt_symbol.clone(), Value::from_json(&ticker))
            })
            .collect();
        acquired.rows.insert(HYPERLIQUID_LOAD, Ok(rows));
        acquired.receipts.insert(
            HYPERLIQUID_LOAD,
            Receipt {
                at: snapshot.received_at,
                wall: snapshot.timestamp,
            },
        );
        acquired.any_bulk_ok = true;
    }
}

pub(in crate::exchanges::ccxt) fn observe(
    entry: &CatalogMarket,
    name: MarketStatsFieldName,
    data: &Acquired,
) -> (MarketStatsField, Option<Instant>) {
    let base = entry.market.base.as_str();
    let quote = entry.market.quote.as_str();
    let source = HYPERLIQUID_LOAD;
    let ticker = data.row(source, entry);
    match name {
        MarketStatsFieldName::Funding => funding_field(
            source,
            ticker.row,
            ticker.error,
            ticker.receipt,
            "funding",
            FundingRateUnit::DecimalFraction,
            FundingKind::CurrentUnclassified,
            Some(3_600_000),
            None,
        ),
        MarketStatsFieldName::MarkPrice => price_field(
            source,
            ticker.row,
            ticker.error,
            ticker.receipt,
            "markPx",
            base,
            quote,
        ),
        MarketStatsFieldName::IndexPrice => price_field(
            source,
            ticker.row,
            ticker.error,
            ticker.receipt,
            "oraclePx",
            base,
            quote,
        ),
        MarketStatsFieldName::Volume24h => volume_field(
            source,
            ticker.row,
            ticker.error,
            ticker.receipt,
            "\u{0}base-not-provided",
            "dayNtlVlm",
        ),
        MarketStatsFieldName::OpenInterest => {
            let Some(row) = ticker.row else {
                return missing_pair(source, ticker.error);
            };
            let info = get_value_k(row, "info");
            match nonneg_number(&get_value_k(&info, "openInterest")) {
                Err(()) => invalid_pair(source, ticker.receipt),
                Ok(None) => missing_pair(source, ticker.error),
                Ok(Some(amount)) => (
                    observed(
                        source,
                        MarketStatsValue::OpenInterest(OpenInterestValue {
                            open_interest_amount: Some(amount),
                            open_interest_value: None,
                        }),
                        exchange_time(&info),
                        ticker.receipt,
                    ),
                    ticker.receipt.map(|receipt| receipt.at),
                ),
            }
        }
        MarketStatsFieldName::PriceChange24h => {
            crate::exchanges::ccxt::statistics::fields::change_field(
                source,
                ticker.row,
                ticker.error,
                ticker.receipt,
                &crate::exchanges::ccxt::statistics::fields::ChangeKeys {
                    open: Some("prevDayPx"),
                    ..Default::default()
                },
                false,
            )
        }
        MarketStatsFieldName::LastPrice | MarketStatsFieldName::LastSettledFunding => {
            not_requested_pair()
        }
    }
}

use crate::models::UnifiedMarketType::{Perp, Spot};

pub(in crate::exchanges::ccxt) const PROFILE: Profile = Profile {
    catalog_source: HYPERLIQUID_LOAD,
    products: &[Spot, Perp],
    unsupported: &[
        (
            MarketStatsFieldName::LastSettledFunding,
            "last-settlement-not-provided",
        ),
        (
            MarketStatsFieldName::LastPrice,
            "stock-ticker-last-is-midpoint",
        ),
    ],
    unsupported_products: &[],
    funding_kinds: &[FundingKind::CurrentUnclassified],
    hourly: true,
    percent: false,
    selected_open_interest: None,
    expire_funding_at_payment: false,
    live: None,
    live_perp_fields: &[],
    limitations: &[
        "price-change-24h-open-price-only",
        "volume-quote-only",
        "open-interest-amount-is-base",
        "stock-ticker-last-is-midpoint",
    ],
};

pub(in crate::exchanges::ccxt) fn catalog_products(
    _scope: CatalogScope,
) -> &'static [UnifiedMarketType] {
    &[Perp, Spot]
}

pub(in crate::exchanges::ccxt) fn normalize(
    _scope: CatalogScope,
    product: Option<UnifiedMarketType>,
    selectors: &Map<String, JsonValue>,
) -> JsonValue {
    let selects = |name| {
        ["category", "subType"]
            .iter()
            .any(|key| selectors.get(*key).and_then(JsonValue::as_str) == Some(name))
    };
    let mut params = json!({});
    if let Some(dex) = selectors.get("dex") {
        params["dex"] = dex.clone();
    }
    if product == Some(Spot) || selects("spot") {
        params["type"] = json!("spot");
    } else if product == Some(Perp) || selects("linear") {
        params["type"] = json!("swap");
    }
    params
}

pub(in crate::exchanges::ccxt) fn acquisition_params(_params: &JsonValue) -> JsonValue {
    // Product and DEX selection are projections of the one shared load.
    json!({})
}

pub(in crate::exchanges::ccxt) fn selection_matches(
    product: UnifiedMarketType,
    category: Option<&str>,
    dex: Option<&str>,
    _native_id: &str,
    params: &JsonValue,
) -> bool {
    let requested = params.get("type").and_then(JsonValue::as_str);
    category.is_none()
        && match product {
            UnifiedMarketType::Perp => requested != Some("spot"),
            _ => requested != Some("swap"),
        }
        && match (product, params.get("dex").and_then(JsonValue::as_str)) {
            (UnifiedMarketType::Perp, Some(requested)) => dex == Some(requested),
            (UnifiedMarketType::Perp, None) => dex.is_some(),
            (UnifiedMarketType::Spot, None) => dex.is_none(),
            _ => false,
        }
}

#[cfg(test)]
mod tests;
