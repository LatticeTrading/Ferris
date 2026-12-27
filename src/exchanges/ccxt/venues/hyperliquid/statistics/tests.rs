use std::collections::BTreeMap;

use super::*;
use crate::{
    exchanges::ccxt::{
        statistics::{
            build_fields,
            test_support::{entry, sources, ticker},
        },
        venue::Venue,
    },
    models::MarketStatsFieldState,
};

/// What a message of the socket turns into.
fn live_fields(
    catalog: &CatalogMarket,
    ticker: &Value,
) -> BTreeMap<MarketStatsFieldName, MarketStatsField> {
    let source = sources(Some(ticker), catalog, CONTEXTS);
    let observe = |name: &MarketStatsFieldName| (*name, observe(catalog, *name, &source).0);
    LIVE_FIELDS.iter().map(observe).collect()
}

#[test]
fn polls_leave_out_what_the_socket_brings() {
    let perp = json!({});
    let perp = entry("SOL", "USDC", UnifiedMarketType::Perp, Some(false), perp);
    let (fields, receipts) = build_fields(Venue::Hyperliquid, &perp, &Acquired::default(), true);
    for name in LIVE_FIELDS {
        assert_eq!(fields[name].reason.as_deref(), Some("not-requested"));
    }
    assert!(receipts.is_empty());
    assert_eq!(
        fields[&MarketStatsFieldName::LastPrice].state,
        MarketStatsFieldState::Unsupported
    );
}

#[test]
fn spot_values_are_joined_by_name_not_by_position() {
    let reply = Value::from_json(&json!([
        {"tokens": [], "universe": [
            {"name": "PURR/USDC", "index": 0}, {"name": "@7", "index": 7}, {"name": "@9", "index": 9}
        ]},
        [
            {"coin": "@7", "dayNtlVlm": "70"},
            {"coin": "@8", "dayNtlVlm": "80"},
            {"coin": "PURR/USDC", "dayNtlVlm": "10"}
        ]
    ]));
    let rows = spot_rows(&reply).unwrap();
    let volume = |id: &str| {
        rows.get(id)
            .map(|row| row.to_json()["info"]["dayNtlVlm"].clone())
    };
    assert_eq!(volume("@0"), Some(json!("10")));
    assert_eq!(volume("@7"), Some(json!("70")));
    assert_eq!(volume("@9"), None, "no values, no row");
    assert!(spot_rows(&Value::from_json(&json!({"status": "err"}))).is_err());
}

#[test]
fn hyperliquid_keeps_quote_only_volume_and_its_kind_of_funding() {
    let info = serde_json::json!({
        "funding": "0.0000198",
        "markPx": "108.04",
        "oraclePx": "108.01",
        "dayNtlVlm": "299643445.12560016",
        "openInterest": "10764.48",
        "midPx": "108.02"
    });
    let value = ticker(info);
    let catalog = entry(
        "SOL",
        "USDC",
        UnifiedMarketType::Perp,
        Some(false),
        serde_json::json!({}),
    );
    let fields = live_fields(&catalog, &value);
    let MarketStatsValue::Volume24h(volume) = fields[&MarketStatsFieldName::Volume24h]
        .value
        .as_ref()
        .unwrap()
    else {
        panic!("volume variant");
    };
    assert_eq!(volume.base_volume, None);
    assert_eq!(volume.quote_volume, Some(299_643_445.12560016));
    let MarketStatsValue::OpenInterest(oi) = fields[&MarketStatsFieldName::OpenInterest]
        .value
        .as_ref()
        .unwrap()
    else {
        panic!("oi variant");
    };
    assert_eq!(oi.open_interest_amount, Some(10764.48));
    assert_eq!(oi.open_interest_value, None);
    let MarketStatsValue::Funding(funding) = fields[&MarketStatsFieldName::Funding]
        .value
        .as_ref()
        .unwrap()
    else {
        panic!("funding variant");
    };
    assert_eq!(funding.kind, FundingKind::CurrentUnclassified);
    assert_eq!(funding.next_payment_timestamp, None);
}

#[test]
fn builder_markets_use_the_same_source() {
    let mut catalog = entry(
        "XYZ:BTC",
        "USDC",
        UnifiedMarketType::Perp,
        Some(false),
        serde_json::json!({}),
    );
    catalog.market.identity.as_mut().unwrap().dex = Some("xyz".into());
    let value = ticker(serde_json::json!({
        "markPx": "123.45",
        "oraclePx": "123.40",
        "funding": "0.001",
        "dayNtlVlm": "1000",
        "openInterest": "10"
    }));
    let fields = live_fields(&catalog, &value);
    let MarketStatsValue::Price(price) = fields[&MarketStatsFieldName::MarkPrice]
        .value
        .as_ref()
        .unwrap()
    else {
        panic!("price variant");
    };
    assert_eq!(price.amount, "123.45");
}
