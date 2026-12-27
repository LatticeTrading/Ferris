//! What each exchange's table of leverage becomes, from answers recorded on
//! 2026-12-27.

use serde_json::{json, Value};

use super::{
    tiers::{self, Tier},
    Facts, Fund, Unit,
};
use crate::market_history::{HistoryError, Listing};

/// From, to, leverage, initial rate, maintenance rate, deduction.
type Row = (f64, Option<f64>, f64, f64, f64, f64);

fn rows(table: Result<Option<Vec<Tier>>, HistoryError>) -> Vec<Row> {
    let row = |tier: Tier| {
        (
            tier.from,
            tier.to,
            tier.max_leverage,
            tier.initial_rate,
            tier.maintenance_rate,
            tier.deduction,
        )
    };
    table.unwrap().unwrap().into_iter().map(row).collect()
}

fn list(rows: Value) -> Vec<Value> {
    rows.as_array().unwrap().clone()
}

#[test]
fn hyperliquid_reads_listed_tables_and_ids_that_are_the_leverage() {
    let meta = json!({
        "universe": [
            {"name": "BTC", "maxLeverage": 40, "marginTableId": 56},
            {"name": "WIF", "maxLeverage": 5, "marginTableId": 5},
            {"name": "ODD", "maxLeverage": 5, "marginTableId": 77}
        ],
        "marginTables": [
            [50, {"description": "", "marginTiers": [{"lowerBound": "0.0", "maxLeverage": 50}]}],
            [56, {"description": "tiered 40x", "marginTiers": [
                {"lowerBound": "0.0", "maxLeverage": 40},
                {"lowerBound": "150000000.0", "maxLeverage": 20}
            ]}]
        ]
    });
    assert_eq!(
        rows(tiers::hyperliquid(&meta, "BTC")),
        [
            (0.0, Some(150e6), 40.0, 0.025, 0.0125, 0.0),
            (150e6, None, 20.0, 0.05, 0.025, 1_875_000.0),
        ]
    );
    assert_eq!(
        rows(tiers::hyperliquid(&meta, "WIF")),
        [(0.0, None, 5.0, 0.2, 0.1, 0.0)]
    );
    // A table that is not there is not a leverage of 77x.
    assert!(tiers::hyperliquid(&meta, "ODD").is_err());
    assert!(tiers::hyperliquid(&meta, "GONE").is_err());
}

#[test]
fn bybit_gives_its_own_deductions() {
    let table = json!([
        {"id": 1, "symbol": "BTCUSDT", "riskLimitValue": "300000", "maintenanceMargin": "0.0033",
         "initialMargin": "0.0066", "maxLeverage": "150.00", "mmDeduction": ""},
        {"id": 2, "symbol": "BTCUSDT", "riskLimitValue": "2000000", "maintenanceMargin": "0.005",
         "initialMargin": "0.01", "maxLeverage": "100.00", "mmDeduction": "510"}
    ]);
    assert_eq!(
        rows(tiers::bybit(&list(table))),
        [
            (0.0, Some(300_000.0), 150.0, 0.0066, 0.0033, 0.0),
            (300_000.0, Some(2e6), 100.0, 0.01, 0.005, 510.0),
        ]
    );
}

#[test]
fn kucoin_charges_the_whole_position_one_rate() {
    let table = json!([
        {"level": 1, "minRiskLimit": 0, "maxRiskLimit": 250000, "maxLeverage": 125,
         "initialMargin": 0.008, "maintainMargin": 0.004},
        {"level": 2, "minRiskLimit": 250000, "maxRiskLimit": 600000, "maxLeverage": 100,
         "initialMargin": 0.01, "maintainMargin": 0.005}
    ]);
    assert_eq!(
        rows(tiers::kucoin(&list(table))),
        [
            (0.0, Some(250_000.0), 125.0, 0.008, 0.004, 0.0),
            (250_000.0, Some(600_000.0), 100.0, 0.01, 0.005, 0.0),
        ]
    );
}

#[test]
fn extended_needs_half_the_initial_margin_and_ends_with_its_last_tier() {
    let info = |rows: Value| json!({"tradingConfig": {"riskFactorConfig": rows}});
    let row = |to: &str, rate: &str| json!({"upperBound": to, "riskFactor": rate});
    let table = info(json!([
        row("4000000", "0.02"),
        row("12000000", "0.06"),
        row("200000000", "1"),
        row("1000000000", "1")
    ]));
    assert_eq!(
        rows(tiers::extended(&table)),
        [
            (0.0, Some(4e6), 50.0, 0.02, 0.01, 0.0),
            // Written as on Extended's own page, not 16.67.
            (4e6, Some(12e6), 16.6, 0.06, 0.03, 0.0),
            (12e6, Some(200e6), 1.0, 1.0, 0.5, 0.0),
        ]
    );
    // A schedule that ends at 25%.
    let short = info(json!([row("50000000", "0.25"), row("1000000000", "1")]));
    assert_eq!(
        rows(tiers::extended(&short)),
        [(0.0, Some(50e6), 4.0, 0.25, 0.125, 0.0)]
    );
    // Five markets have no such row.
    let whole = info(json!([row("50000", "0.5"), row("1500000", "1")]));
    assert_eq!(rows(tiers::extended(&whole))[1].1, Some(1.5e6));
    let nothing = info(json!([row("1000000000", "1")]));
    assert!(tiers::extended(&nothing).is_err());
}

#[test]
fn apex_reads_its_lists_and_not_the_increments() {
    let info = json!({
        "initialMarginRate": "0.01000", "maintenanceMarginRate": "0.005",
        "incrementalPositionValue": "100000", "incrementalMaintenanceMarginRate": "0.01",
        "riskLimitConfig": {
            "positionSteps": ["0", "100000", "15000000"],
            "imrSteps": ["0.01000", "0.01111", "1.00000"],
            "mmrSteps": ["0.005", "0.0056", "0.5"]
        }
    });
    assert_eq!(
        rows(tiers::apex(&info)),
        [
            (0.0, Some(100_000.0), 100.0, 0.01, 0.005, 0.0),
            (100_000.0, Some(15e6), 90.0, 0.01111, 0.0056, 0.0),
            (15e6, None, 1.0, 1.0, 0.5, 0.0),
        ]
    );
    let mut uneven = info;
    uneven["riskLimitConfig"]["mmrSteps"] = json!(["0.005"]);
    assert!(tiers::apex(&uneven).is_err());
}

#[test]
fn bitfinex_ends_where_its_rates_begin_to_rise() {
    let info = json!([
        1562164542332_i64,
        null,
        null,
        "0.00004",
        "100.0",
        null,
        null,
        null,
        0.01,
        0.005
    ]);
    let scaling = json!({
        "base_size_thres": 0, "base_step": 0,
        "BTCF0:USTF0_size_thres": 150, "BTCF0:USTF0_size_incr": 75, "BTCF0:USTF0_step": 0.005
    });
    let table = |pair| rows(tiers::bitfinex(&info, &scaling, pair));
    assert_eq!(
        table("BTCF0:USTF0"),
        [(0.0, Some(150.0), 100.0, 0.01, 0.005, 0.0)]
    );
    // A pair without a threshold of its own.
    assert_eq!(table("NEWF0:USTF0")[0].1, None);
    assert!(tiers::bitfinex(&info, &Value::Null, "BTCF0:USTF0").is_err());
}

#[test]
fn nado_and_lighter_have_one_tier() {
    let nado = json!({
        "long_weight_initial_x18": "980000000000000000",
        "long_weight_maintenance_x18": "990000000000000000"
    });
    assert_eq!(
        rows(tiers::nado(&nado)),
        [(0.0, None, 50.0, 0.02, 0.01, 0.0)]
    );
    let lighter = json!({"min_initial_margin_fraction": 200, "maintenance_margin_fraction": 120});
    assert_eq!(
        rows(tiers::lighter(&lighter)),
        [(0.0, None, 50.0, 0.02, 0.012, 0.0)]
    );
    assert!(tiers::lighter(&json!({"min_initial_margin_fraction": 200})).is_err());
}

#[test]
fn phoenix_leaves_out_the_tiers_that_fill_its_table() {
    let tier = |leverage: f64, lots: i64| json!({"maxLeverage": leverage, "maxSizeBaseLots": lots});
    let market = json!({
        "baseLotsDecimals": 4, "riskFactors": {"maintenanceBps": 5000},
        "leverageTiers": [
            tier(40.0, 10_658_936), tier(1.0, 10_658_937),
            tier(1.0, 10_658_938), tier(1.0, 10_658_939)
        ]
    });
    assert_eq!(
        rows(tiers::phoenix(&market)),
        [(0.0, Some(1_065.893_6), 40.0, 0.025, 0.0125, 0.0)]
    );
    // Of 1,000 lots each, behind a second tier that is a real one.
    let market = json!({
        "baseLotsDecimals": 0, "riskFactors": {"maintenanceBps": 5000},
        "leverageTiers": [
            tier(10.0, 1_000_000), tier(5.0, 1_010_000),
            tier(1.0, 1_010_099), tier(1.0, 1_011_099)
        ]
    });
    assert_eq!(
        rows(tiers::phoenix(&market)),
        [
            (0.0, Some(1e6), 10.0, 0.1, 0.05, 0.0),
            (1e6, Some(1.01e6), 5.0, 0.2, 0.1, 0.0)
        ]
    );
}

const NOW: u64 = 1_798_368_000_000;
const MINUTE: u64 = 60_000;

fn listing(exchange: &str, is_inverse: bool, age: u64) -> Listing {
    let market = json!({
        "exchange": exchange, "symbol": "BTC/USD", "base": "BTC", "quote": "USD",
        "type": "perp", "assetClass": "crypto", "expiry": null, "active": true,
        "tickSize": 0.5, "minOrderSize": 1.0, "contractSize": 1.0, "info": {}
    });
    Listing {
        market: serde_json::from_value(market).unwrap(),
        info: Value::Null,
        is_inverse,
        perp: "BTC".into(),
        listed_at: None,
        fetched_at: NOW - age,
    }
}

#[test]
fn a_contract_counts_dollars_where_its_margin_is_in_the_coin() {
    let unit = |is_inverse| Facts::of("bybit", &listing("bybit", is_inverse, 0), NOW);
    assert_eq!(unit(true).contract_unit, Some(Unit::Quote));
    assert_eq!(unit(false).contract_unit, Some(Unit::Base));
    let mut unknown = listing("bybit", true, 0);
    unknown.market.contract_size = None;
    assert_eq!(Facts::of("bybit", &unknown, NOW).contract_unit, None);
}

#[test]
fn hyperliquids_price_step_follows_the_price() {
    let step = |exchange| Facts::of(exchange, &listing(exchange, false, 0), NOW).tick_size;
    assert_eq!((step("hyperliquid"), step("lighterxyz")), (None, Some(0.5)));
}

#[test]
fn an_answer_is_as_old_as_its_catalog() {
    let of = |age| Facts::of("lighterxyz", &listing("lighterxyz", false, age), NOW).read;
    assert_eq!(
        (of(9 * MINUTE).oldest(), of(9 * MINUTE).is_stale()),
        (NOW - 9 * MINUTE, false)
    );
    assert_eq!(
        (of(11 * MINUTE).oldest(), of(11 * MINUTE).is_stale()),
        (NOW - 11 * MINUTE, true)
    );
}

#[test]
fn a_part_is_kept_for_six_hours_and_a_failure_is_not() {
    let facts = |after: u64| {
        let mut facts = Facts::of("bybit", &listing("bybit", false, 0), NOW);
        facts.read.at = NOW + after;
        facts.failed = vec!["insuranceFund", "index"];
        facts
    };
    let mut first = facts(0);
    first.failed = vec!["index"];
    first.insurance_fund = Fund::of(vec![super::Balance {
        asset: "USDT".into(),
        amount: 1.0,
    }]);
    // The second takes it from the first, the third from the second.
    let mut second = facts(300 * MINUTE);
    second.keep(&first);
    assert_eq!(second.failed, ["index"]);
    assert_eq!(second.insurance_fund, first.insurance_fund);
    assert_eq!((second.read.oldest(), second.read.is_stale()), (NOW, true));
    let mut third = facts(360 * MINUTE);
    third.keep(&second);
    assert_eq!(third.insurance_fund, first.insurance_fund);
    let mut last = facts(361 * MINUTE);
    last.keep(&third);
    assert_eq!((last.insurance_fund, last.failed.len()), (None, 2));
}

/// A wrong table would show people a wrong liquidation price.
#[test]
fn a_table_that_does_not_hang_together_is_an_error() {
    let tier = |from: i64, to: i64, rate: f64| {
        json!({"minRiskLimit": from, "maxRiskLimit": to, "maxLeverage": 10,
               "initialMargin": 0.1, "maintainMargin": rate})
    };
    for table in [
        json!([]),
        json!([tier(5, 10, 0.05)]),
        json!([tier(0, 10, 0.05), tier(20, 30, 0.06)]),
        json!([tier(0, 0, 0.05)]),
        json!([tier(0, 10, 0.0)]),
        // Percent instead of a fraction.
        json!([tier(0, 10, 5.0)]),
        json!([{"minRiskLimit": 0, "maxRiskLimit": 10}]),
    ] {
        assert!(tiers::kucoin(&list(table.clone())).is_err(), "{table}");
    }
}
