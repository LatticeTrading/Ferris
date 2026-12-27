//! Hyperliquid statistics: acquisition and native field semantics.
//!
//! Perpetuals come from the one socket of `crate::hyperliquid::contexts`, see
//! `live.rs`, and cost no request. Spot has a request of its own, made only
//! while a topic selects spot. Neither loads the catalog.

use std::collections::HashMap;

use ccxt::{value::get_value_k, Value};
use serde_json::{json, Map, Value as JsonValue};
use tokio::time::Instant;

use crate::{
    exchanges::{
        ccxt::{
            catalog::CatalogMarket,
            owner::CatalogSnapshot,
            statistics::{
                acquisition::{run_call, Acquired},
                failure,
                fields::{
                    funding_field, invalid_pair, missing_pair, not_requested_pair, observed,
                    price_field, volume_field,
                },
                scalars::{exchange_time, nonneg_number},
                Receipt,
            },
            statistics_profile::{LiveStatisticsPolicy, Profile},
            venue::{CatalogScope, Provider, Venue},
        },
        traits::ExchangeError,
    },
    models::{
        FetchMarketStatsParams, FundingKind, FundingRateUnit, MarketStatsField,
        MarketStatsFieldName, MarketStatsSourceFailure, MarketStatsValue, OpenInterestValue,
        UnifiedMarketType,
    },
};

const HYPERLIQUID_LOAD: &str = "hyperliquid:ccxt:loadMarkets";
/// Source of the perpetuals' fields.
pub(super) const CONTEXTS: &str = "hyperliquid:ws/allDexsAssetCtxs";
const SPOT_CONTEXTS: &str = "hyperliquid:info/spotMetaAndAssetCtxs";

/// What [`CONTEXTS`] brings; the polls leave these out.
pub(super) const LIVE_FIELDS: &[MarketStatsFieldName] = &[
    MarketStatsFieldName::Funding,
    MarketStatsFieldName::MarkPrice,
    MarketStatsFieldName::IndexPrice,
    MarketStatsFieldName::Volume24h,
    MarketStatsFieldName::OpenInterest,
    MarketStatsFieldName::PriceChange24h,
];

pub(in crate::exchanges::ccxt) async fn acquire(
    provider: &mut Provider,
    _scope: CatalogScope,
    _snapshot: &CatalogSnapshot,
    params: &FetchMarketStatsParams,
    acquired: &mut Acquired,
    failures: &mut Vec<MarketStatsSourceFailure>,
) {
    if !params.include_bulk {
        return;
    }
    if params.params.get("type").and_then(JsonValue::as_str) == Some("swap") {
        // Nothing to ask for, so nothing failed.
        acquired.any_bulk_ok = true;
        return;
    }
    let request = Value::from_json(&json!({"type": "spotMetaAndAssetCtxs"}));
    let reply = run_call(
        provider,
        Venue::Hyperliquid,
        "public_post_info",
        vec![request],
    )
    .await;
    let rows = reply.and_then(|reply| spot_rows(&reply));
    match &rows {
        Ok(_) => {
            acquired.any_bulk_ok = true;
            acquired.receipts.insert(SPOT_CONTEXTS, Receipt::now());
        }
        Err(error) => failures.push(failure(SPOT_CONTEXTS, error)),
    }
    acquired.rows.insert(SPOT_CONTEXTS, rows);
}

/// By `exchangeMarketId`. The list of values is longer than the list of markets
/// and in another order, so they are joined by the name both give.
fn spot_rows(reply: &Value) -> Result<HashMap<String, Value>, ExchangeError> {
    let invalid = || ExchangeError::UpstreamData("unexpected spotMetaAndAssetCtxs reply".into());
    let parts = reply.as_array().ok_or_else(invalid)?;
    let [meta, contexts] = parts.as_slice() else {
        return Err(invalid());
    };
    let markets = get_value_k(meta, "universe");
    let markets = markets.as_array().ok_or_else(invalid)?;
    let contexts: HashMap<String, &Value> = contexts
        .as_array()
        .ok_or_else(invalid)?
        .iter()
        .filter_map(|context| Some((text(context, "coin")?, context)))
        .collect();
    Ok(markets
        .iter()
        .filter_map(|market| {
            let context = contexts.get(&text(market, "name")?)?;
            let index = get_value_k(market, "index").as_i64()?;
            let mut row = ccxt::Params::none().into_value_object();
            ccxt::set_value(&mut row, &Value::from("info"), (*context).clone());
            Some((format!("@{index}"), row))
        })
        .collect())
}

fn text(row: &Value, key: &str) -> Option<String> {
    get_value_k(row, key).as_str().map(str::to_string)
}

pub(in crate::exchanges::ccxt) fn observe(
    entry: &CatalogMarket,
    name: MarketStatsFieldName,
    data: &Acquired,
) -> (MarketStatsField, Option<Instant>) {
    let base = entry.market.base.as_str();
    let quote = entry.market.quote.as_str();
    let source = match entry.market.market_type {
        Spot => SPOT_CONTEXTS,
        _ => CONTEXTS,
    };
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
    live: Some(&LiveStatisticsPolicy {
        feed: None,
        scope: CatalogScope::Default,
        source: CONTEXTS,
        failure_products: &[Perp],
        failure_fields: LIVE_FIELDS,
    }),
    live_perp_fields: LIVE_FIELDS,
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

/// DEX selection is a projection. The product is not: only spot costs a request.
pub(in crate::exchanges::ccxt) fn acquisition_params(params: &JsonValue) -> JsonValue {
    acquisition(params, None)
}

/// `{}` stands for both products. A topic without `marketIds` or a type means
/// perpetuals.
pub(in crate::exchanges::ccxt) fn acquisition(
    params: &JsonValue,
    market_ids: Option<&[String]>,
) -> JsonValue {
    let kind = params.get("type").and_then(JsonValue::as_str);
    let spot = |id: &String| {
        // `[exchange, product, category, dex, native]`, validated with the topic.
        let id = serde_json::from_str::<JsonValue>(id);
        id.is_ok_and(|id| id[1] == "spot")
    };
    match (kind, market_ids) {
        (Some("spot"), _) => json!({"type": "spot"}),
        (None, Some(ids)) if ids.iter().all(spot) => json!({"type": "spot"}),
        (None, Some(ids)) if ids.iter().any(spot) => json!({}),
        _ => json!({"type": "swap"}),
    }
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
