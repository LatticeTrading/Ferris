use ccxt::types::Market;
use serde_json::{json, Value};

use super::*;
use crate::exchanges::ccxt::{catalog::Catalog, convert::convert_trades};

fn market(
    venue: Venue,
    id: &str,
    symbol: &str,
    base: &str,
    quote: &str,
    inverse: bool,
) -> LiquidationMarket {
    let raw = json!({
        "id": id, "symbol": symbol, "base": base, "quote": quote,
        "settle": if inverse { base } else { quote },
        "type": "swap", "spot": false, "swap": true, "future": false, "option": false,
        "active": true, "contract": true, "linear": !inverse, "inverse": inverse,
        "contractSize": 1, "precision": {"amount": 0.001, "price": 0.1},
        "limits": {"amount": {"min": 0.001}},
        "info": {"symbol": id, "contractType": "PERPETUAL", "settleCoin": quote, "marginAsset": quote}
    });
    let catalog = Catalog::from_markets(
        venue,
        vec![Market::from_value(ccxt::Value::from_json(&raw))],
        ccxt::runtime::TICK_SIZE,
    )
    .unwrap();
    LiquidationMarket::new(venue, &catalog.entries()[0], 1)
}

fn unified(
    symbol: &str,
    kind: Option<&str>,
    side: &str,
    price: f64,
    amount: f64,
    info: Value,
) -> Value {
    json!({
        "info": info, "id": info.get("trade_id").or(info.get("i")).map(|id| id.to_string()),
        "timestamp": info.get("timestamp").or(info.get("T")),
        "datetime": null, "symbol": symbol, "order": null, "type": kind, "side": side,
        "takerOrMaker": null, "price": price, "amount": amount, "cost": price * amount, "fee": null,
    })
}

/// Lighter mainnet prints: a liquidation from a `subscribed/trade` snapshot,
/// one from a live `update/trade` frame (where the same row is also listed
/// under `liquidation_trades`), and a deleverage print.
#[test]
fn lighter_flagged_prints_become_rows_with_the_venues_own_notional() {
    let long = json!({"trade_id": 43042850387u64, "type": "liquidation", "market_id": 46,
        "size": "57.0", "price": "0.18771", "usd_amount": "10.699470", "is_maker_ask": false,
        "timestamp": 1_796_844_544_915u64, "taker_position_size_before": "57.0",
        "taker_position_sign_changed": true});
    let short = json!({"trade_id": 43043337497u64, "type": "liquidation", "market_id": 46,
        "size": "0.06", "price": "64.1501", "usd_amount": "3.849006", "is_maker_ask": true,
        "timestamp": 1_796_856_361_584u64, "taker_position_size_before": "-0.06",
        "taker_position_sign_changed": true});
    let mut ordinary = short.clone();
    ordinary["type"] = json!("trade");
    // ARM, 2026-11-11: the venue reports price `0.00` and the notional in
    // `usd_amount`.
    let deleverage = json!({"trade_id": 39442994891u64, "type": "deleverage", "market_id": 46,
        "size": "1.1498", "price": "0.00", "usd_amount": "229.651739", "ask_id": 0, "bid_id": 0,
        "is_maker_ask": true, "timestamp": 1_794_376_861_197u64,
        "taker_position_size_before": "-1.1498", "maker_position_size_before": "0.0000"});
    // Stock derives the taker side from `is_maker_ask`.
    let rows = json!([
        unified(
            "LDO/USDC:USDC",
            Some("liquidation"),
            "sell",
            0.18771,
            57.0,
            long
        ),
        unified(
            "LDO/USDC:USDC",
            Some("liquidation"),
            "buy",
            64.1501,
            0.06,
            short
        ),
        unified(
            "LDO/USDC:USDC",
            Some("trade"),
            "buy",
            64.1501,
            0.06,
            ordinary
        ),
        unified("LDO/USDC:USDC", None, "buy", 0.0, 1.1498, deleverage),
    ]);
    let trades = convert_trades(
        Venue::Lighter,
        ccxt::Value::from_json(&rows),
        "LDO/USDC:USDC",
    )
    .unwrap();
    let market = market(Venue::Lighter, "46", "LDO/USDC:USDC", "LDO", "USDC", false);
    let rows = from_trades(Venue::Lighter, &market, &trades);
    assert_eq!(rows.len(), 3, "the ordinary print is not a row");
    let encoded = serde_json::to_value(&rows).unwrap();
    assert_eq!(
        encoded[0],
        json!({
            "exchange": "lighterxyz", "marketId": "[\"lighterxyz\",\"perp\",null,null,\"46\"]",
            "exchangeMarketId": "46", "symbol": "LDO/USDC", "kind": "liquidation",
            // The taker sold a position that was +57.0 before the print.
            "side": "sell", "positionSide": "long",
            "price": 0.18771, "priceType": "fill",
            "amount": 57.0, "amountUnit": "base", "amountCurrency": "LDO",
            // `usd_amount`, not a recomputed product.
            "notional": 10.69947, "notionalCurrency": "USDC",
            "timestamp": 1_796_844_544_915u64, "datetime": "2026-12-09T19:29:04.915Z",
            "id": "43042850387", "info": trades[0].info,
        })
    );
    assert_eq!(encoded[1]["side"], "buy");
    assert_eq!(encoded[1]["positionSide"], "short");
    assert_eq!(encoded[1]["notional"], 3.849006);
    // A deleverage print reduces both counterparties: no position side. Its
    // price is not published, so it is null rather than zero or derived, and
    // the notional is the venue's own.
    assert_eq!(encoded[2]["kind"], "deleverage");
    assert_eq!(encoded[2]["side"], "buy");
    assert_eq!(encoded[2]["positionSide"], Value::Null);
    assert_eq!(encoded[2]["price"], Value::Null);
    assert_eq!(encoded[2]["amount"], 1.1498);
    assert_eq!(encoded[2]["notional"], 229.651739);
    assert_eq!(encoded[2]["id"], "39442994891");
}

#[test]
fn extended_flagged_prints_use_the_print_price_and_a_base_notional() {
    let print = |kind: &str, id: u64| {
        json!({"i": id, "m": "BTC-USD", "S": "SELL", "tT": kind,
            "T": 1_796_853_930_009u64, "p": "49961", "q": "0.00165"})
    };
    let rows = json!([
        unified(
            "BTC/USDC:USDC",
            None,
            "sell",
            49961.0,
            0.00165,
            print("LIQUIDATION", 1)
        ),
        unified(
            "BTC/USDC:USDC",
            None,
            "sell",
            49961.0,
            0.00165,
            print("TRADE", 2)
        ),
        unified(
            "BTC/USDC:USDC",
            None,
            "sell",
            49961.0,
            0.00165,
            print("DELEVERAGE", 3)
        ),
    ]);
    let trades = convert_trades(
        Venue::Extended,
        ccxt::Value::from_json(&rows),
        "BTC/USDC:USDC",
    )
    .unwrap();
    let market = market(
        Venue::Extended,
        "BTC-USD",
        "BTC/USDC:USDC",
        "BTC",
        "USDC",
        false,
    );
    let rows = from_trades(Venue::Extended, &market, &trades);
    assert_eq!(
        rows.iter()
            .map(|row| (row.kind, row.id.as_deref(), row.position_side.as_deref()))
            .collect::<Vec<_>>(),
        vec![
            (ForcedTradeKind::Liquidation, Some("1"), Some("long")),
            (ForcedTradeKind::Deleverage, Some("3"), None),
        ]
    );
    assert_eq!(rows[0].price, Some(49961.0));
    assert_eq!(rows[0].price_type, LiquidationPriceType::Fill);
    assert_eq!(rows[0].amount_unit, AmountUnit::Base);
    assert_eq!(rows[0].notional, Some(49961.0 * 0.00165));
    assert_eq!(rows[0].exchange_market_id, "BTC-USD");
}

#[test]
fn stock_rows_follow_native_semantics_and_never_convert_an_unverified_contract() {
    // Bybit `S` is the position side and `p` the bankruptcy price.
    let stock =
        |info: Value| ccxt::Value::from_json(&json!({"info": info, "symbol": "x", "contracts": 1}));
    let linear = market(
        Venue::Bybit,
        "1000PEPEUSDT",
        "1000PEPE/USDT:USDT",
        "1000PEPE",
        "USDT",
        false,
    );
    let row = from_stock(
        Venue::Bybit,
        &stock(json!({"T": 1_796_854_881_763u64, "s": "1000PEPEUSDT", "S": "Buy", "v": "6900", "p": "0.0035940"})),
        |id| (id == "1000PEPEUSDT").then(|| linear.clone()),
    )
    .unwrap();
    assert_eq!(row.side.as_deref(), Some("sell"));
    assert_eq!(row.position_side.as_deref(), Some("long"));
    assert_eq!(row.price_type, LiquidationPriceType::Bankruptcy);
    assert_eq!((row.amount, row.amount_unit), (6900.0, AmountUnit::Base));
    assert_eq!(row.notional, Some(6900.0 * 0.003594));

    // Inverse sizes are contracts whose face value is not verified: the count
    // is published as contracts and no notional is derived from it.
    let inverse = market(Venue::Bybit, "BTCUSD", "BTC/USD:BTC", "BTC", "USD", true);
    let row = from_stock(
        Venue::Bybit,
        &stock(json!({"T": 1_796_854_881_763u64, "s": "BTCUSD", "S": "Sell", "v": "1500", "p": "50000"})),
        |_| Some(inverse.clone()),
    )
    .unwrap();
    assert_eq!(row.amount_unit, AmountUnit::Contracts);
    assert_eq!(row.amount_currency, None);
    assert_eq!((row.notional, row.notional_currency), (None, None));
    assert_eq!(row.position_side.as_deref(), Some("short"));

    // Malformed, unfilled or unknown-side rows are skipped, never zero-filled.
    for bad in [
        json!({"T": 1, "s": "BTCUSD", "S": "Sell", "v": "0", "p": "50000"}),
        json!({"T": 1, "s": "BTCUSD", "S": "Sell", "v": "NaN", "p": "50000"}),
        json!({"T": 1, "s": "BTCUSD", "S": "Sell", "v": "1", "p": "-1"}),
        json!({"T": 1, "s": "BTCUSD", "S": "Flat", "v": "1", "p": "1"}),
        json!({"T": 1, "S": "Sell", "v": "1", "p": "1"}),
    ] {
        assert!(
            from_stock(Venue::Bybit, &stock(bad.clone()), |_| None).is_none(),
            "{bad}"
        );
    }
    // A venue without a qualified stock source never yields a row.
    assert!(from_stock(
        Venue::Hyperliquid,
        &stock(json!({"s": "BTC", "S": "Sell", "v": "1", "p": "1", "ap": "1", "z": "1"})),
        |_| None,
    )
    .is_none());
}
