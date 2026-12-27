use ccxt::Value;

use super::{
    build_fields,
    scalars::{decimal_string, positive_integer, unified_number},
    test_support::{entry, sources},
    NOT_REQUESTED,
};
use crate::{
    exchanges::ccxt::venue::Venue,
    models::{
        MarketStatsFieldName, MarketStatsFieldState, MarketStatsValue, PriceChange24hValue,
        UnifiedMarketType,
    },
};

fn change(
    venue: Venue,
    product: UnifiedMarketType,
    source: &'static str,
    info: serde_json::Value,
) -> crate::models::MarketStatsField {
    let catalog = entry("BTC", "USDT", product, Some(false), serde_json::json!({}));
    let row = super::test_support::ticker(info);
    let data = sources(Some(&row), &catalog, source);
    let (mut fields, receipts) = build_fields(venue, &catalog, &data, true);
    let field = fields
        .remove(&MarketStatsFieldName::PriceChange24h)
        .expect("every row carries the field");
    assert_eq!(
        receipts.contains_key(&MarketStatsFieldName::PriceChange24h),
        field.received_timestamp.is_some()
    );
    field
}

fn members(field: &crate::models::MarketStatsField) -> [Option<f64>; 5] {
    let Some(MarketStatsValue::PriceChange24h(PriceChange24hValue {
        change_percent,
        high_price,
        low_price,
        open_price,
        previous_close_price,
    })) = &field.value
    else {
        panic!("price change variant: {field:?}");
    };
    [
        *change_percent,
        *high_price,
        *low_price,
        *open_price,
        *previous_close_price,
    ]
}

/// Rows are mainnet BTC observations captured 2026-12-09 from each venue's
/// bulk ticker endpoint, reduced to the members the field reads.
#[test]
fn price_change_24h_reads_each_venues_native_members_without_deriving_any() {
    use serde_json::json;
    use UnifiedMarketType::{Option as OptionProduct, Perp, Spot};
    for (venue, product, source, info, expected) in [
        (
            Venue::Binance,
            Perp,
            "binance:ccxt:fetchTickers",
            json!({"closeTime":1796853448212u64,"highPrice":"51104.40","lastPrice":"49940.30",
                "lowPrice":"46815.10","openPrice":"47422.70","priceChange":"2517.60",
                "priceChangePercent":"5.309"}),
            [
                Some(5.309),
                Some(51104.4),
                Some(46815.1),
                Some(47422.7),
                None,
            ],
        ),
        (
            Venue::Binance,
            Spot,
            "binance:ccxt:fetchTickers",
            json!({"priceChangePercent":"5.351","prevClosePrice":"47424.69000000",
                "openPrice":"47424.70000000","highPrice":"51100.24000000",
                "lowPrice":"46830.64000000","closeTime":1796853454009u64}),
            [
                Some(5.351),
                Some(51100.24),
                Some(46830.64),
                Some(47424.7),
                Some(47424.69),
            ],
        ),
        (
            Venue::Aster,
            Perp,
            "aster:ccxt:fetchTickers",
            json!({"priceChangePercent":"-5.445","openPrice":"47396.4","highPrice":"51057.0",
                "lowPrice":"46818.8","closeTime":1796853488150u64}),
            [
                Some(-5.445),
                Some(51057.0),
                Some(46818.8),
                Some(47396.4),
                None,
            ],
        ),
        (
            // Bybit publishes a fraction; scaling is exact decimal arithmetic.
            Venue::Bybit,
            Perp,
            "bybit:ccxt:fetchTickers",
            json!({"lastPrice":"49943.40","prevPrice24h":"47400.00","price24hPcnt":"0.053658",
                "highPrice24h":"51100.00","lowPrice24h":"46814.90"}),
            [
                Some(5.3658),
                Some(51100.0),
                Some(46814.9),
                Some(47400.0),
                None,
            ],
        ),
        (
            // Option `change24h` has no qualified basis and is never read.
            Venue::Bybit,
            OptionProduct,
            "bybit:ccxt:fetchTickers",
            json!({"lastPrice":"5145","highPrice24h":"7045","lowPrice24h":"5145",
                "change24h":"-0.28591257"}),
            [None, Some(7045.0), Some(5145.0), None, None],
        ),
        (
            // No percentage, high or low upstream: the midpoint-based stock
            // `percentage` is not published, only the venue's own reference.
            Venue::Hyperliquid,
            Spot,
            "hyperliquid:info/spotMetaAndAssetCtxs",
            json!({"prevDayPx":"47431.0","markPx":"49937.0","midPx":"49933.5"}),
            [None, None, None, Some(47431.0), None],
        ),
        (
            Venue::Lighter,
            Perp,
            "lighterxyz:ccxt:fetchTickers",
            json!({"last_trade_price":49975.9,"daily_price_low":46820.9,
                "daily_price_high":51059.7,"daily_price_change":5.11226666330098}),
            [
                Some(5.11226666330098),
                Some(51059.7),
                Some(46820.9),
                None,
                None,
            ],
        ),
        (
            Venue::Extended,
            Perp,
            "extended:ccxt:fetchTickers",
            json!({"dailyPriceChange":"2576","dailyPriceChangePercentage":"0.0544",
                "dailyLow":"46797","dailyHigh":"51052","lastPrice":"49961"}),
            [Some(5.44), Some(51052.0), Some(46797.0), None, None],
        ),
        (
            // Stock passes this fraction through as `percentage` unscaled.
            Venue::Apex,
            Perp,
            "apex:ccxt:fetchTickers",
            json!({"highPrice24h":"51009.7","lastPrice":"49975","lowPrice24h":"46821.5",
                "price24hPcnt":"0.053513644556407"}),
            [
                Some(5.3513644556407),
                Some(51009.7),
                Some(46821.5),
                None,
                None,
            ],
        ),
        (
            Venue::Bitfinex,
            Perp,
            "bitfinex:ccxt:fetchTickers",
            json!([
                "tBTCF0:USTF0",
                50008,
                12.67594081,
                50020,
                9.33162922,
                2510,
                0.05283877,
                50013,
                1873.69998625,
                51117,
                46845
            ]),
            [Some(5.283877), Some(51117.0), Some(46845.0), None, None],
        ),
        (
            Venue::Kucoin,
            Spot,
            "kucoin:ccxt:fetchTickers(spot)",
            json!({"changeRate":"0.0541","changePrice":"2567.4","open":"47428.1",
                "high":"51101.1","low":"46841.6","last":"49995.5"}),
            [
                Some(5.41),
                Some(51101.1),
                Some(46841.6),
                Some(47428.1),
                None,
            ],
        ),
        (
            Venue::Kucoin,
            Perp,
            "kucoin:ccxt:fetchTickers(contract)",
            json!({"lastTradePrice":49970.3,"lowPrice":46820.0,"highPrice":51070.3,
                "priceChgPct":-0.0519,"priceChg":-2463.4}),
            [Some(-5.19), Some(51070.3), Some(46820.0), None, None],
        ),
        (
            Venue::Nado,
            Perp,
            "nado:ccxt:fetchTickers",
            json!({"last_price":49956.0,"price_change_percent_24h":5.312294737152858}),
            [Some(5.312294737152858), None, None, None, None],
        ),
    ] {
        let field = change(venue, product, source, info);
        assert_eq!(
            field.state,
            MarketStatsFieldState::Available,
            "{venue:?}: {field:?}"
        );
        assert_eq!(members(&field), expected, "{venue:?} {product:?}");
        assert_eq!(field.source.as_deref(), Some(source));
        assert_eq!(field.received_timestamp, Some(5));
    }
    // Binance futures `closeTime` is the exchange time; Bybit has none.
    let binance = change(
        Venue::Binance,
        Perp,
        "binance:ccxt:fetchTickers",
        json!({"priceChangePercent":"0","closeTime":1796853448212u64}),
    );
    assert_eq!(binance.exchange_timestamp, Some(1_796_853_448_212));
    assert_eq!(members(&binance), [Some(0.0), None, None, None, None]);
}

#[test]
fn price_change_24h_is_unsupported_invalid_or_missing_rather_than_guessed() {
    use serde_json::json;
    use UnifiedMarketType::{Option as OptionProduct, Perp};
    // Binance option tickers span an irregular window (not rolling 24h) and
    // report the change as a fraction: structurally unsupported.
    let option = change(
        Venue::Binance,
        OptionProduct,
        "binance:ccxt:fetchTickers",
        json!({"priceChangePercent":"-0.25","open":"20","high":"20","low":"15"}),
    );
    assert_eq!(option.state, MarketStatsFieldState::Unsupported);
    assert_eq!(
        option.reason.as_deref(),
        Some("option-ticker-window-is-not-rolling-24h")
    );
    assert_eq!(option.value, None);

    for bad in [
        json!({"price24hPcnt":"NaN","highPrice24h":"1"}),
        json!({"price24hPcnt":"0.01","highPrice24h":"-1"}),
        json!({"price24hPcnt":"0.01","lowPrice24h":"Infinity"}),
        json!({"price24hPcnt":{}, "prevPrice24h":"1"}),
        json!({"price24hPcnt":"1e-3"}),
    ] {
        let field = change(Venue::Bybit, Perp, "bybit:ccxt:fetchTickers", bad.clone());
        assert_eq!(field.state, MarketStatsFieldState::Unavailable, "{bad}");
        assert_eq!(field.reason.as_deref(), Some("invalid-upstream-value"));
        assert_eq!(field.value, None);
        assert_eq!(field.received_timestamp, Some(5));
    }
    // A zero price is "no trade in the window": null, never a published price.
    let quiet = change(
        Venue::Bybit,
        Perp,
        "bybit:ccxt:fetchTickers",
        json!({"price24hPcnt":"0","highPrice24h":"0","lowPrice24h":"0","prevPrice24h":"12.5"}),
    );
    assert_eq!(members(&quiet), [Some(0.0), None, None, Some(12.5), None]);
    // No qualified member at all is a missing observation without a receipt.
    for absent in [
        json!({"lastPrice":"1"}),
        json!({"highPrice24h":"0", "price24hPcnt":null}),
    ] {
        let field = change(Venue::Bybit, Perp, "bybit:ccxt:fetchTickers", absent);
        assert_eq!(field.state, MarketStatsFieldState::Unavailable);
        assert_eq!(field.reason.as_deref(), Some("missing-upstream-row"));
        assert_eq!(field.received_timestamp, None);
    }
}

#[test]
fn lexical_and_decimal_validation() {
    assert_eq!(decimal_string("0.0000"), Some("0.0000"));
    assert_eq!(decimal_string("-0.001034"), Some("-0.001034"));
    assert_eq!(decimal_string("1e-8"), None);
    assert_eq!(decimal_string(""), None);
    assert_eq!(decimal_string(".5"), None);
    assert_eq!(decimal_string("1."), None);
    assert_eq!(unified_number(&Value::Float(f64::NAN)), None);
    assert_eq!(unified_number(&Value::Float(f64::INFINITY)), None);
    assert_eq!(
        unified_number(&Value::from_json(&serde_json::json!("1.5"))),
        Some(1.5)
    );
    assert_eq!(positive_integer(&Value::Int(0)), None);
    assert_eq!(
        positive_integer(&Value::from_json(&serde_json::json!("1672387200000"))),
        Some(1_672_387_200_000)
    );
}

#[test]
fn not_requested_fields_carry_no_receipt() {
    let catalog = entry(
        "BTC",
        "USDT",
        UnifiedMarketType::Perp,
        Some(false),
        serde_json::json!({}),
    );
    let src = sources(None, &catalog, "binance:ccxt:fetchTickers");
    let (fields, receipts) = build_fields(Venue::Binance, &catalog, &src, false);
    for name in [
        MarketStatsFieldName::LastPrice,
        MarketStatsFieldName::Volume24h,
        MarketStatsFieldName::Funding,
        MarketStatsFieldName::OpenInterest,
    ] {
        assert_eq!(fields[&name].reason.as_deref(), Some(NOT_REQUESTED));
        assert_eq!(fields[&name].received_timestamp, None);
        assert!(!receipts.contains_key(&name));
    }
    assert_eq!(
        fields[&MarketStatsFieldName::LastSettledFunding].state,
        MarketStatsFieldState::Unsupported
    );
}
