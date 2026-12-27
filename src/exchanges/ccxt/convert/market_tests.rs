//! Catalog conversion regressions. Fixtures are loaded stock market shapes, not
//! new exchange support. Nonfinite stock Values are injected before conversion.
use std::collections::BTreeSet;

use ccxt::{runtime::TICK_SIZE, types::Market};
use serde_json::{json, Value as JsonValue};

use super::convert_market;
use crate::exchanges::{ccxt::venue::Venue, traits::ExchangeError};

fn fixture(venue: Venue) -> JsonValue {
    let fixtures: JsonValue =
        serde_json::from_str(include_str!("market_tests/markets.json")).unwrap();
    fixtures[venue.public_id()].clone()
}

fn market(raw: JsonValue) -> Market {
    Market::from_value(ccxt::Value::from_json(&raw))
}

#[test]
fn existing_alias_sets_and_native_metadata_are_unchanged() {
    for (venue, names, native, settle, asset_id, category, dex, contract_type, raw_symbol) in [
        (
            Venue::Binance,
            vec!["BTC/USDT", "BTC/USDT:USDT", "BTCUSDT", "BTC"],
            "BTCUSDT",
            "USDT",
            Some("USDT"),
            None,
            None,
            Some("PERPETUAL"),
            "BTCUSDT",
        ),
        (
            Venue::Bybit,
            vec!["BTC/USDT", "BTC/USDT:USDT", "BTCUSDT", "BTC"],
            "BTCUSDT",
            "USDT",
            Some("USDT"),
            Some("linear"),
            None,
            Some("LinearPerpetual"),
            "BTCUSDT",
        ),
        (
            Venue::Aster,
            vec!["BTC/USDT", "BTC/USDT:USDT", "BTCUSDT", "BTC"],
            "BTCUSDT",
            "USDT",
            Some("USDT"),
            None,
            None,
            Some("PERPETUAL"),
            "BTCUSDT",
        ),
        (
            Venue::Hyperliquid,
            vec!["BTC/USDC", "BTC/USDC:USDC", "0", "BTC"],
            "BTC",
            "USDC",
            None,
            None,
            Some(""),
            None,
            "BTC",
        ),
        (
            Venue::Extended,
            vec!["BTC/USD", "BTC/USDC:USDC", "BTC-USD", "BTC", "BTC/USD:USD"],
            "BTC-USD",
            "USD",
            Some("0x123"),
            None,
            None,
            Some("PERPETUAL"),
            "BTC-USD",
        ),
        (
            Venue::Lighter,
            vec!["BTC/USDC", "BTC/USDC:USDC", "7", "BTC", "BTC/USD"],
            "7",
            "USDC",
            Some("3"),
            None,
            None,
            None,
            "BTC",
        ),
        (
            Venue::Bitfinex,
            vec!["BTC/USDT", "BTC/USDT:USDT", "tBTCF0:USTF0", "BTCF0:USTF0"],
            "tBTCF0:USTF0",
            "USDT",
            Some("USTF0"),
            None,
            None,
            Some("PERPETUAL"),
            "tBTCF0:USTF0",
        ),
        (
            Venue::Nado,
            vec!["BTC/USDT0", "BTC/USDT0:USDT0", "2", "BTC-PERP_USDT0"],
            "2",
            "USDT0",
            Some("0"),
            None,
            None,
            Some("PERPETUAL"),
            "BTC-PERP_USDT0",
        ),
        (
            Venue::Kucoin,
            vec!["BTC/USDT", "BTC/USDT:USDT", "XBTUSDTM", "BTC"],
            "XBTUSDTM",
            "USDT",
            Some("USDT"),
            None,
            None,
            Some("PERPETUAL"),
            "XBTUSDTM",
        ),
    ] {
        let mut raw = fixture(venue);
        // Even when present, id2 must NOT become a new public alias by default.
        raw["id2"] = json!("secondary-only");
        let source = market(raw.clone());
        let (entry, aliases) = convert_market(venue, &source, TICK_SIZE).unwrap();
        let identity = entry.market.identity.as_ref().unwrap();
        assert_eq!(identity.exchange_market_id, native, "{venue:?}");
        assert_eq!(identity.settle.as_deref(), Some(settle));
        assert_eq!(identity.settlement_asset_id.as_deref(), asset_id);
        assert_eq!(identity.category.as_deref(), category);
        assert_eq!(identity.dex.as_deref(), dex);
        assert_eq!(identity.contract_type.as_deref(), contract_type);
        assert_eq!(entry.market.info.raw_symbol.as_deref(), Some(raw_symbol));
        assert_eq!(
            entry.market.info.exchange_symbol.as_deref(),
            Some(source.id.as_str())
        );
        let mut expected: BTreeSet<String> = names.into_iter().map(str::to_string).collect();
        expected.insert(identity.market_id.clone());
        assert_eq!(
            aliases.into_iter().collect::<BTreeSet<_>>(),
            expected,
            "{venue:?}"
        );
        assert_eq!(entry.raw, raw);
        // The completed row owns both projections independently of stock data.
        drop(source);
        assert_eq!(entry.raw["id2"], "secondary-only");
    }
}

#[test]
fn venues_say_what_a_market_is_priced_on() {
    use crate::models::AssetClass::*;
    let classes = |venue, info: JsonValue| {
        let mut raw = fixture(venue);
        let given = info.as_object().unwrap().clone();
        // No coin of the table, which would answer for a venue that is silent.
        raw["base"] = json!("NOCOIN");
        raw["info"].as_object_mut().unwrap().extend(given);
        let (entry, _) = convert_market(venue, &market(raw), TICK_SIZE).unwrap();
        entry.market.asset_class
    };
    for (venue, key, cases) in [
        (
            Venue::Binance,
            "underlyingType",
            vec![
                (json!("COIN"), Some(Crypto)),
                (json!("EQUITY"), Some(Stock)),
                (json!("KR_EQUITY"), Some(Stock)),
                (json!("COMMODITY"), Some(Commodity)),
                (json!("INDEX"), Some(Index)),
                (json!("FX"), Some(Fx)),
                (json!("PREMARKET"), Some(PreIpo)),
                (json!("ART"), None),
                (json!(null), None),
            ],
        ),
        (
            Venue::Bybit,
            "symbolType",
            vec![
                (json!(""), Some(Crypto)),
                (json!("innovation"), Some(Crypto)),
                (json!("stock"), Some(Stock)),
                (json!("ETF"), Some(Stock)),
                (json!("xstocks"), Some(Stock)),
                (json!("commodity"), Some(Commodity)),
                (json!("forex"), Some(Fx)),
                (json!("art"), None),
                (json!(null), None),
            ],
        ),
        (
            Venue::Kucoin,
            "assetClass",
            vec![
                (json!("CRYPTO"), Some(Crypto)),
                (json!("STOCK"), Some(Stock)),
                (json!("METAL"), Some(Commodity)),
                (json!("COMMODITY"), Some(Commodity)),
                (json!(null), None),
            ],
        ),
    ] {
        for (value, expected) in cases {
            assert_eq!(classes(venue, json!({ key: value })), expected, "{value}");
        }
    }
    for (category, sub, name, description, expected) in [
        ("Crypto", "Commodity", "PAXG", "PAX Gold", Some(Crypto)),
        ("Crypto", "Pre-market", "PREDICT", "Predict", Some(Crypto)),
        ("L2", "L2", "MATIC", "Polygon", Some(Crypto)),
        ("RWA", "Equity", "TSLA_24_5", "Tesla", Some(Stock)),
        ("RWA", "Commodity", "XAU", "Gold", Some(Commodity)),
        ("RWA", "FX", "EUR", "Euro", Some(Fx)),
        ("RWA", "Pre-market", "OPENAI", "OpenAI", Some(PreIpo)),
        ("RWA", "ETF/Index", "JP225", "Nikkei 225", Some(Index)),
        ("RWA", "ETF/Index", "SPX500m", "S&P 500", Some(Index)),
        (
            "RWA",
            "ETF/Index",
            "EWY_24_5",
            "MSCI South Korea ETF",
            Some(Stock),
        ),
        ("RWA", "ETF/Index", "KORU_24_5", "Direxion Bull 3X", None),
        ("RWA", "TradFi", "PLACE_JPY", "PLACE_JPY", None),
    ] {
        let info = json!({"category": category, "subCategory": sub, "assetName": name,
            "description": description});
        assert_eq!(classes(Venue::Extended, info), expected, "{name}");
    }
    for (kinds, expected) in [
        (json!(["STOCK"]), Some(Stock)),
        (json!(["USD1-RWA", "STOCK"]), Some(Stock)),
        (json!(["ETF", "Semiconductor"]), Some(Stock)),
        (json!(["pre-launch", "STOCK", "AOS2"]), Some(PreIpo)),
        (json!(["Commodities", "AOS2"]), Some(Commodity)),
        (json!(["Top"]), Some(Crypto)),
        (json!(["Meme"]), Some(Crypto)),
        (json!(["AI"]), Some(Crypto)),
        (json!(["pre-launch"]), None),
        (json!([]), None),
    ] {
        let info = json!({"underlyingType": "COIN", "underlyingSubType": kinds});
        assert_eq!(classes(Venue::Aster, info), expected, "{kinds}");
    }
    // The others do not say, whatever their metadata happens to hold.
    for venue in [Venue::Lighter, Venue::Apex, Venue::Nado] {
        assert_eq!(
            classes(venue, json!({"underlyingType": "COIN"})),
            None,
            "{venue:?}"
        );
    }
}

#[test]
fn the_table_of_coins_answers_where_a_venue_is_silent() {
    use crate::models::AssetClass::Crypto;
    let class = |venue, base: &str, change: fn(&mut JsonValue)| {
        let mut raw = fixture(venue);
        raw["base"] = json!(base);
        change(&mut raw);
        let (entry, _) = convert_market(venue, &market(raw), TICK_SIZE).unwrap();
        entry.market.asset_class
    };
    for venue in [Venue::Aster, Venue::Lighter, Venue::Apex, Venue::Bitfinex] {
        assert_eq!(class(venue, "BTC", |_| ()), Some(Crypto), "{venue:?}");
        assert_eq!(class(venue, "1000PEPE", |_| ()), Some(Crypto), "{venue:?}");
        let stock = Some(crate::models::AssetClass::Stock);
        assert_eq!(class(venue, "TSLA", |_| ()), stock, "{venue:?}");
        for unknown in ["STX", "CVX", "NOSUCH"] {
            assert_eq!(class(venue, unknown, |_| ()), None, "{venue:?} {unknown}");
        }
    }
    // What the venue says goes first.
    let stock = |raw: &mut JsonValue| raw["info"]["underlyingType"] = json!("EQUITY");
    assert_eq!(
        class(Venue::Binance, "MET", stock),
        Some(crate::models::AssetClass::Stock)
    );
    // A builder market waits for its exchange's own filing.
    let builder = |raw: &mut JsonValue| {
        raw["info"]["name"] = json!("xyz:BTC");
        raw["info"]["dex"] = json!("xyz");
        raw["info"]["collateralTokenName"] = json!("USDC");
    };
    assert_eq!(class(Venue::Hyperliquid, "XYZ-BTC", builder), None);
}

#[test]
fn native_settlement_metadata_does_not_rename_unified_display_assets() {
    for (venue, key) in [
        (Venue::Binance, "marginAsset"),
        (Venue::Bybit, "settleCoin"),
        (Venue::Aster, "marginAsset"),
    ] {
        for (native, expected) in [
            (json!(" NATIVE-USDT "), "NATIVE-USDT"),
            (json!(null), "USDT"),
            (json!("  "), "USDT"),
        ] {
            let mut raw = fixture(venue);
            raw["info"][key] = native;
            let (entry, aliases) = convert_market(venue, &market(raw), TICK_SIZE).unwrap();
            let identity = entry.market.identity.as_ref().unwrap();
            assert_eq!(identity.settle.as_deref(), Some(expected));
            assert_eq!(identity.settlement_asset_id.as_deref(), Some(expected));
            assert_eq!(entry.market.quote, "USDT");
            assert_eq!(entry.market.symbol, "BTC/USDT");
            assert!(aliases.contains(&"BTC".to_string()));
            assert!(!aliases.contains(&"BTC/NATIVE-USDT".to_string()));
        }
    }
}

#[test]
fn original_info_name_remains_a_shared_alias() {
    for venue in Venue::ALL {
        let mut raw = fixture(venue);
        raw["info"]["name"] = json!("  native-name  ");
        let (_, aliases) = convert_market(venue, &market(raw), TICK_SIZE).unwrap();
        assert!(aliases.contains(&"native-name".to_string()), "{venue:?}");
        assert!(!aliases.contains(&"  native-name  ".to_string()));
    }
}

#[test]
fn active_flags_keep_historical_semantics_for_every_venue_and_product() {
    for venue in Venue::ALL {
        for spot in [false, true] {
            for (active, prelisting, info_active, expected) in [
                (true, json!(null), json!(null), true),
                (false, json!(false), json!(true), false),
                (true, json!(true), json!(true), false),
                (true, json!(false), json!(false), false),
                (true, json!(false), json!(true), true),
                (true, json!("true"), json!("false"), true),
                (true, json!(1), json!(0), true),
            ] {
                let mut raw = fixture(venue);
                if spot {
                    raw["type"] = json!("spot");
                    raw["spot"] = json!(true);
                    raw["swap"] = json!(false);
                    raw["contract"] = json!(false);
                    raw["info"]["index"] = json!(42); // Hyperliquid spot identity
                }
                raw["active"] = json!(active);
                raw["info"]["isPreListing"] = prelisting;
                raw["info"]["active"] = info_active;
                // Only Apex qualifies isPrelaunch; the older venues retain
                // their historical behavior even when the flag is present.
                raw["info"]["isPrelaunch"] = json!(venue != Venue::Apex);
                raw["info"]["enableTrade"] = json!(false);
                raw["info"]["enableDisplay"] = json!(false);
                raw["info"]["enableOpenPosition"] = json!(false);
                let (entry, _) = convert_market(venue, &market(raw), TICK_SIZE).unwrap();
                assert_eq!(entry.market.active, expected, "{venue:?}, spot={spot}");
            }
        }
        for info in [None, Some(JsonValue::Null)] {
            let mut source = market(fixture(venue));
            // Only the trading policy is under test; some identity policies need info.
            let mut raw = fixture(venue);
            raw.as_object_mut().unwrap().remove("info");
            if let Some(info) = info {
                raw["info"] = info;
            }
            source.raw = ccxt::Value::from_json(&raw);
            let metadata = crate::exchanges::ccxt::venues::dispatch!(venue, exchange =>
                exchange::trading_metadata(&source, raw.get("info").unwrap_or(&JsonValue::Null)));
            assert!(metadata.active);
        }
    }
}

#[test]
fn contract_size_preserves_stock_number_semantics_without_derivation() {
    // Apex explicitly suppresses stock's minOrderSize-derived multiplier.
    for venue in Venue::ALL.into_iter().filter(|venue| *venue != Venue::Apex) {
        for (value, expected) in [
            (None, None),
            (Some(json!(null)), None),
            (Some(json!(0)), Some(0.0)),
            (Some(json!(0.25)), Some(0.25)),
            (Some(json!("2.5")), None),
            (Some(json!("NaN")), None),
            (Some(json!(false)), None),
            (Some(json!({})), None),
        ] {
            let mut raw = fixture(venue);
            raw.as_object_mut().unwrap().remove("contractSize");
            if let Some(value) = value {
                raw["contractSize"] = value;
            }
            raw["limits"]["amount"]["min"] = json!(3.0);
            raw["info"]["minOrderSize"] = json!(7.0);
            let (entry, _) = convert_market(venue, &market(raw), TICK_SIZE).unwrap();
            assert_eq!(entry.market.contract_size, expected, "{venue:?}");
            assert_eq!(entry.market.min_order_size, Some(3.0));
        }
        for invalid in [-1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut source = market(fixture(venue));
            ccxt::value::set_value(
                &mut source.raw,
                &ccxt::Value::from("contractSize"),
                ccxt::Value::Float(invalid),
            );
            assert!(
                matches!(convert_market(venue, &source, TICK_SIZE),
                Err(ExchangeError::UpstreamData(message)) if message == "invalid contract size"),
                "{venue:?}, {invalid}"
            );
        }
    }
}

#[test]
fn minimum_size_and_precision_validation_remain_shared() {
    use ccxt::runtime::{DECIMAL_PLACES, SIGNIFICANT_DIGITS};
    for venue in Venue::ALL {
        for (min, expected) in [
            (json!(null), None),
            (json!(0), Some(0.0)),
            (json!("0.5"), Some(0.5)),
            (json!("invalid"), None),
        ] {
            let mut raw = fixture(venue);
            raw["limits"]["amount"]["min"] = min;
            let (entry, _) = convert_market(venue, &market(raw), TICK_SIZE).unwrap();
            assert_eq!(entry.market.min_order_size, expected);
        }
        for invalid in [-1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut source = market(fixture(venue));
            source.limits.amount.min = Some(invalid);
            assert!(matches!(convert_market(venue, &source, TICK_SIZE),
                Err(ExchangeError::UpstreamData(message)) if message == "invalid minimum order size"));
        }
        for (precision, mode, expected) in [
            (None, TICK_SIZE, None),
            (Some(0.0), TICK_SIZE, None),
            (Some(-1.0), TICK_SIZE, None),
            (Some(f64::NAN), TICK_SIZE, None),
            (Some(f64::INFINITY), TICK_SIZE, None),
            (Some(0.25), TICK_SIZE, Some(0.25)),
            (Some(0.0), DECIMAL_PLACES, Some(1.0)),
            (Some(2.0), DECIMAL_PLACES, Some(0.01)),
            (Some(-1.0), DECIMAL_PLACES, Some(10.0)),
            (Some(2.5), DECIMAL_PLACES, None),
            (Some(309.0), DECIMAL_PLACES, None),
            (Some(-309.0), DECIMAL_PLACES, None),
            (Some(3.0), SIGNIFICANT_DIGITS, None),
            (Some(0.1), -1, None),
        ] {
            let mut source = market(fixture(venue));
            source.precision.price = precision;
            let (entry, _) = convert_market(venue, &source, mode).unwrap();
            assert_eq!(
                entry.market.tick_size, expected,
                "{venue:?}, {precision:?}, {mode}"
            );
        }
    }
}

#[test]
fn every_venue_rejects_missing_or_invalid_core_identity_and_product() {
    for venue in Venue::ALL {
        for field in ["id", "symbol", "base", "quote"] {
            for invalid in [
                None,
                Some(json!(null)),
                Some(json!("")),
                Some(json!(" BTC")),
                Some(json!("BTC ")),
            ] {
                let mut raw = fixture(venue);
                raw.as_object_mut().unwrap().remove(field);
                if let Some(invalid) = invalid {
                    raw[field] = invalid;
                }
                assert!(
                    matches!(
                        convert_market(venue, &market(raw), TICK_SIZE),
                        Err(ExchangeError::UpstreamData(_))
                    ),
                    "{venue:?}, {field}"
                );
            }
        }
        for product in ["unknown", "spot", "future", "option"] {
            let mut raw = fixture(venue);
            raw["type"] = json!(product);
            assert!(
                matches!(
                    convert_market(venue, &market(raw), TICK_SIZE),
                    Err(ExchangeError::UpstreamData(_))
                ),
                "{venue:?}, {product}"
            );
        }
    }
}

#[test]
fn apex_native_ids_and_prelaunch_policy_do_not_invent_contract_multipliers() {
    for (prelaunch, active) in [(false, true), (true, false)] {
        let mut raw = fixture(Venue::Apex);
        raw["info"]["isPrelaunch"] = json!(prelaunch);
        raw["info"]["enableOpenPosition"] = json!(false);
        raw["info"]["enableDisplay"] = json!(false);
        let (entry, aliases) = convert_market(Venue::Apex, &market(raw), TICK_SIZE).unwrap();
        assert_eq!(entry.market.active, active);
        assert_eq!(entry.market.contract_size, None);
        assert_eq!(entry.market.min_order_size, Some(0.001));
        let identity = entry.market.identity.as_ref().unwrap();
        assert_eq!(identity.exchange_market_id, "BTCUSDT");
        assert_eq!(identity.settlement_asset_id.as_deref(), Some("USDT"));
        for alias in ["BTC", "BTCUSDT", "BTC-USDT", "BTC/USDT", "BTC/USDT:USDT"] {
            assert!(aliases.contains(&alias.to_string()), "{alias}");
        }
    }
    for id in [json!(null), json!("")] {
        let mut raw = fixture(Venue::Apex);
        raw["id2"] = id;
        assert!(convert_market(Venue::Apex, &market(raw), TICK_SIZE).is_err());
    }
}

/// Name, venue, changes to its fixture, and taker and maker in basis points.
type FeeCase = (&'static str, Venue, fn(&mut JsonValue), Option<(f64, f64)>);

#[test]
fn fees_are_the_exchanges_own() {
    fn spot(raw: &mut JsonValue) {
        raw["type"] = json!("spot");
        raw["spot"] = json!(true);
        raw["swap"] = json!(false);
        raw["contract"] = json!(false);
        raw["info"]["index"] = json!(42);
    }
    fn builder(raw: &mut JsonValue, scale: JsonValue, growth: JsonValue) {
        raw["info"]["dex"] = json!("xyz");
        raw["info"]["collateralTokenName"] = json!("USDC");
        raw["info"]["deployerFeeScale"] = scale;
        raw["info"]["growthMode"] = growth;
        (raw["taker"], raw["maker"]) = (json!(0.00045), json!(0.00015));
    }
    fn pair(raw: &mut JsonValue, base: &str, quote: &str) {
        spot(raw);
        (raw["base"], raw["quote"]) = (json!(base), json!(quote));
    }
    fn option(raw: &mut JsonValue) {
        raw["type"] = json!("option");
        raw["option"] = json!(true);
        raw["swap"] = json!(false);
    }
    let cases: Vec<FeeCase> = vec![
        ("stock's own", Venue::Nado, |_| {}, Some((6.0, 1.0))),
        ("binance", Venue::Binance, |_| {}, Some((5.0, 2.0))),
        (
            "binance stock",
            Venue::Binance,
            |raw| raw["info"]["contractType"] = json!("TRADIFI_PERPETUAL"),
            Some((4.0, 0.0)),
        ),
        (
            "binance in USDC",
            Venue::Binance,
            |raw| raw["quote"] = json!("USDC"),
            Some((4.0, 0.0)),
        ),
        (
            "binance dated in USDC",
            Venue::Binance,
            |raw| {
                raw["type"] = json!("future");
                (raw["swap"], raw["future"]) = (json!(false), json!(true));
                raw["quote"] = json!("USDC");
            },
            Some((5.0, 2.0)),
        ),
        (
            "binance in coins",
            Venue::Binance,
            |raw| (raw["linear"], raw["inverse"]) = (json!(false), json!(true)),
            Some((5.0, 2.0)),
        ),
        ("binance option", Venue::Binance, option, None),
        ("binance spot", Venue::Binance, spot, Some((10.0, 10.0))),
        (
            "binance spot in USDC",
            Venue::Binance,
            |raw| pair(raw, "BTC", "USDC"),
            Some((9.5, 10.0)),
        ),
        (
            "binance free spot",
            Venue::Binance,
            |raw| pair(raw, "USDC", "USDT"),
            Some((0.0, 0.0)),
        ),
        (
            "binance spot with a promotion of its own",
            Venue::Binance,
            |raw| pair(raw, "BTC", "U"),
            None,
        ),
        (
            "extended",
            Venue::Extended,
            |raw| raw["info"]["category"] = json!("L1"),
            Some((3.5, 0.0)),
        ),
        (
            "extended stock",
            Venue::Extended,
            |raw| raw["info"]["category"] = json!("RWA"),
            Some((1.5, 0.0)),
        ),
        (
            "extended without a resting order",
            Venue::Extended,
            |raw| {
                raw["info"]["category"] = json!("RWA");
                raw["info"]["isRfq"] = json!(true);
            },
            Some((1.5, 1.5)),
        ),
        ("extended spot", Venue::Extended, spot, Some((5.5, 0.0))),
        (
            "extended of a new kind",
            Venue::Extended,
            |raw| raw["info"]["category"] = json!("Weather"),
            None,
        ),
        ("kucoin", Venue::Kucoin, |_| {}, Some((6.0, 1.0))),
        (
            "kucoin class A",
            Venue::Kucoin,
            |raw| {
                spot(raw);
                raw["info"]["feeCategory"] = json!(1);
            },
            Some((10.0, 10.0)),
        ),
        (
            "kucoin class C",
            Venue::Kucoin,
            |raw| {
                spot(raw);
                raw["info"]["feeCategory"] = json!(3);
            },
            Some((30.0, 30.0)),
        ),
        ("kucoin of no class", Venue::Kucoin, spot, None),
        (
            "free is not unknown",
            Venue::Lighter,
            |raw| (raw["taker"], raw["maker"]) = (json!(0), json!(0)),
            Some((0.0, 0.0)),
        ),
        (
            "unknown is not free",
            Venue::Kucoin,
            |raw| (raw["taker"], raw["maker"]) = (json!(null), json!(null)),
            None,
        ),
        ("apex", Venue::Apex, |_| {}, Some((5.0, 2.0))),
        ("bybit", Venue::Bybit, |_| {}, Some((5.5, 2.0))),
        (
            "bybit innovation",
            Venue::Bybit,
            |raw| raw["info"]["symbolType"] = json!("innovation"),
            Some((11.0, 4.0)),
        ),
        (
            "bybit before listing",
            Venue::Bybit,
            |raw| raw["info"]["isPreListing"] = json!(true),
            Some((10.0, 4.0)),
        ),
        (
            "bybit currency",
            Venue::Bybit,
            |raw| raw["info"]["symbolType"] = json!("forex"),
            Some((2.75, 0.0)),
        ),
        (
            "bybit stock before listing",
            Venue::Bybit,
            |raw| {
                raw["info"]["symbolType"] = json!("stock");
                raw["info"]["isPreListing"] = json!(true);
            },
            Some((2.75, 0.0)),
        ),
        (
            "bybit of a new kind",
            Venue::Bybit,
            |raw| raw["info"]["symbolType"] = json!("weather"),
            None,
        ),
        ("bybit spot", Venue::Bybit, spot, Some((10.0, 10.0))),
        (
            "bybit spot in euros",
            Venue::Bybit,
            |raw| pair(raw, "BTC", "EUR"),
            Some((20.0, 15.0)),
        ),
        (
            "bybit stock token",
            Venue::Bybit,
            |raw| {
                spot(raw);
                raw["info"]["symbolType"] = json!("xstocks");
            },
            Some((20.0, 20.0)),
        ),
        ("bybit option", Venue::Bybit, option, None),
        ("aster", Venue::Aster, |_| {}, Some((4.0, 0.0))),
        (
            "aster group B",
            Venue::Aster,
            |raw| raw["id"] = json!("OUSDT"),
            Some((10.0, 0.0)),
        ),
        (
            "aster stock",
            Venue::Aster,
            |raw| raw["info"]["underlyingSubType"] = json!(["pre-launch", "STOCK"]),
            Some((1.25, 0.0)),
        ),
        (
            "aster coin",
            Venue::Aster,
            |raw| raw["info"]["underlyingSubType"] = json!(["Top"]),
            Some((4.0, 0.0)),
        ),
        ("aster spot", Venue::Aster, spot, Some((4.0, 0.5))),
        ("hyperliquid", Venue::Hyperliquid, |_| {}, Some((6.0, 1.0))),
        (
            "hyperliquid spot between dollars",
            Venue::Hyperliquid,
            |raw| pair(raw, "USDT", "USDC"),
            Some((1.2, 0.2)),
        ),
        (
            "hyperliquid spot",
            Venue::Hyperliquid,
            |raw| pair(raw, "HYPE", "USDC"),
            Some((6.0, 1.0)),
        ),
        (
            "builder in growth mode",
            Venue::Hyperliquid,
            |raw| builder(raw, json!("1.0"), json!("enabled")),
            Some((0.9, 0.3)),
        ),
        (
            "builder",
            Venue::Hyperliquid,
            |raw| builder(raw, json!("1.5"), json!(null)),
            Some((13.5, 4.5)),
        ),
        (
            "builder that takes less",
            Venue::Hyperliquid,
            |raw| builder(raw, json!("0.5"), json!(null)),
            Some((6.75, 2.25)),
        ),
        (
            "builder of an unknown scale",
            Venue::Hyperliquid,
            |raw| builder(raw, json!(null), json!("enabled")),
            None,
        ),
    ];
    for (name, venue, change, expected) in cases {
        let mut raw = fixture(venue);
        (raw["taker"], raw["maker"]) = (json!(0.0006), json!(0.0001));
        change(&mut raw);
        let (entry, _) = convert_market(venue, &market(raw), TICK_SIZE).unwrap();
        let fees = entry.market.fees.unwrap();
        assert_eq!(fees.taker_bps.zip(fees.maker_bps), expected, "{name}");
        assert_eq!(fees.taker_bps.is_some(), fees.maker_bps.is_some());
    }
}

mod policy;
