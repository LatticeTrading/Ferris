use super::*;

#[test]
fn tick_size_respects_precision_mode() {
    assert_eq!(tick_size_from_precision(Some(0.5), TICK_SIZE), Some(0.5));
    assert_eq!(tick_size_from_precision(Some(0.0), TICK_SIZE), None);
    assert_eq!(tick_size_from_precision(None, TICK_SIZE), None);

    assert_eq!(
        tick_size_from_precision(Some(2.0), DECIMAL_PLACES),
        Some(0.01)
    );
    assert_eq!(tick_size_from_precision(Some(2.5), DECIMAL_PLACES), None);
    assert_eq!(
        tick_size_from_precision(Some(-1.0), DECIMAL_PLACES),
        Some(10.0)
    );

    // Significant digits are not a fixed tick and must not be relabeled one.
    assert_eq!(
        tick_size_from_precision(Some(3.0), SIGNIFICANT_DIGITS),
        None
    );
    assert_eq!(tick_size_from_precision(Some(f64::NAN), TICK_SIZE), None);
}

fn unified_trade(symbol: &str, kind: Option<&str>, info: serde_json::Value) -> serde_json::Value {
    serde_json::json!({
        "info": info, "id": "1", "timestamp": 1_796_844_544_915u64,
        "datetime": "2026-12-09T19:29:04.915Z", "symbol": symbol, "order": null,
        "type": kind, "side": "sell", "takerOrMaker": null, "price": 0.18771,
        "amount": 57.0, "cost": 10.69947, "fee": null,
    })
}

#[test]
fn forced_prints_are_marked_from_the_venues_own_trade_type_only() {
    use crate::models::ForcedTradeKind::{Deleverage, Liquidation};
    use serde_json::json;
    // Lighter mainnet print (trade channel snapshot, 2026-12-09), reduced.
    let lighter = json!({"trade_id": 43042850387u64, "type": "liquidation", "market_id": 46,
        "size": "57.0", "price": "0.18771", "usd_amount": "10.699470",
        "ask_account_id": 281474976616187u64, "bid_account_id": 281474976411358u64,
        "is_maker_ask": false, "timestamp": 1_796_844_544_915u64,
        "taker_position_size_before": "57.0", "taker_position_sign_changed": true});
    let mut deleverage = lighter.clone();
    deleverage["type"] = json!("deleverage");
    let mut ordinary = lighter.clone();
    ordinary["type"] = json!("trade");
    let mut settlement = lighter.clone();
    settlement["type"] = json!("market-settlement");
    // Stock copies the native type through; the marker never replaces it.
    let rows = json!([
        unified_trade("LDO/USDC:USDC", Some("liquidation"), lighter),
        unified_trade("LDO/USDC:USDC", Some("deleverage"), deleverage),
        unified_trade("LDO/USDC:USDC", Some("trade"), ordinary),
        unified_trade("LDO/USDC:USDC", Some("market-settlement"), settlement),
        // Case matters: only the observed native spelling is recognised.
        unified_trade(
            "LDO/USDC:USDC",
            Some("LIQUIDATION"),
            json!({"type": "LIQUIDATION"})
        ),
    ]);
    let trades = convert_trades(
        Venue::Lighter,
        ccxt::Value::from_json(&rows),
        "LDO/USDC:USDC",
    )
    .unwrap();
    assert_eq!(
        trades.iter().map(|trade| trade.forced).collect::<Vec<_>>(),
        vec![Some(Liquidation), Some(Deleverage), None, None, None]
    );
    let encoded = serde_json::to_value(&trades).unwrap();
    assert_eq!(encoded[0]["forced"], "liquidation");
    assert_eq!(encoded[0]["type"], "liquidation");
    assert_eq!(encoded[1]["forced"], "deleverage");
    assert!(encoded[2].get("forced").is_none());
    assert_eq!(encoded[2]["type"], "trade");

    // Extended `tT` (REST trades and the publicTrades stream share the row).
    let extended = |kind: &str| {
        unified_trade(
            "BTC/USD:USD",
            None,
            json!({"i": 2130785936508719000u64, "m": "BTC-USD", "S": "SELL", "tT": kind,
                "T": 1_796_853_930_009u64, "p": "49961", "q": "0.00165"}),
        )
    };
    let rows = json!([
        extended("LIQUIDATION"),
        extended("DELEVERAGE"),
        extended("TRADE"),
        extended("liquidation"),
    ]);
    let trades = convert_trades(
        Venue::Extended,
        ccxt::Value::from_json(&rows),
        "BTC/USD:USD",
    )
    .unwrap();
    assert_eq!(
        trades.iter().map(|trade| trade.forced).collect::<Vec<_>>(),
        vec![Some(Liquidation), Some(Deleverage), None, None]
    );
    // Stock leaves the order type null for Extended; it stays null.
    let encoded = serde_json::to_value(&trades).unwrap();
    assert_eq!(encoded[0]["type"], serde_json::Value::Null);
    assert_eq!(encoded[0]["forced"], "liquidation");

    // A forced print whose venue price is zero has no price; an unmarked one
    // is carried exactly as the venue sent it.
    let mut zero_forced = extended("DELEVERAGE");
    zero_forced["price"] = json!(0.0);
    let mut zero_plain = extended("TRADE");
    zero_plain["price"] = json!(0.0);
    let trades = convert_trades(
        Venue::Extended,
        ccxt::Value::from_json(&json!([zero_forced, zero_plain])),
        "BTC/USD:USD",
    )
    .unwrap();
    assert_eq!(
        (trades[0].forced, trades[0].price),
        (Some(Deleverage), None)
    );
    assert_eq!(trades[0].amount, Some(57.0));
    assert_eq!((trades[1].forced, trades[1].price), (None, Some(0.0)));

    // A venue that does not flag its prints is never classified from a
    // look-alike member, including Hyperliquid's counterparty addresses.
    for venue in [
        Venue::Hyperliquid,
        Venue::Binance,
        Venue::Bybit,
        Venue::Aster,
    ] {
        let rows = json!([unified_trade(
            "BTC/USDT:USDT",
            Some("liquidation"),
            json!({"tT": "LIQUIDATION", "type": "liquidation", "liquidation": true,
                "users": ["0x0", "0x1"]}),
        )]);
        let trades = convert_trades(venue, ccxt::Value::from_json(&rows), "BTC/USDT:USDT").unwrap();
        assert_eq!(trades[0].forced, None, "{venue:?}");
    }
}

#[test]
fn incomplete_or_nonfinite_candles_are_not_fabricated() {
    use ccxt::Value;
    let valid = vec![
        Value::Int(1_700_000_000_000),
        Value::Float(10.0),
        Value::Float(12.0),
        Value::Float(9.0),
        Value::Float(11.0),
        Value::Float(3.0),
    ];
    for missing in 0..5 {
        let mut cells = valid.clone();
        cells[missing] = Value::Null;
        assert!(matches!(
            convert_candles(Venue::Binance, Value::from(vec![Value::from(cells)])),
            Err(ExchangeError::UpstreamData(_))
        ));
    }
    let mut cells = valid.clone();
    cells[5] = Value::Float(f64::NAN);
    assert!(matches!(
        convert_candles(Venue::Binance, Value::from(vec![Value::from(cells)])),
        Err(ExchangeError::UpstreamData(_))
    ));
    assert_eq!(
        convert_candles(Venue::Binance, Value::from(vec![Value::from(valid)])).unwrap(),
        vec![(1_700_000_000_000, 10.0, 12.0, 9.0, 11.0, Some(3.0))]
    );
    let no_volume = serde_json::json!([[1_700_000_000_000u64, 10, 12, 9, 11, null]]);
    let candles = convert_candles(Venue::Binance, Value::from_json(&no_volume)).unwrap();
    assert_eq!(
        candles,
        vec![(1_700_000_000_000, 10.0, 12.0, 9.0, 11.0, None)]
    );
    assert!(serde_json::to_value(candles).unwrap()[0][5].is_null());
    // Extended's count what was bought and what was sold.
    let both = serde_json::json!([[1_700_000_000_000u64, 10, 12, 9, 11, 3]]);
    for (venue, once) in [(Venue::Extended, 1.5), (Venue::Kucoin, 3.0)] {
        let candles = convert_candles(venue, Value::from_json(&both)).unwrap();
        assert_eq!(candles[0].5, Some(once));
    }
}

#[test]
fn invalid_levels_fail_the_entire_book_and_foreign_symbols_are_rejected() {
    use serde_json::json;
    let mut book = json!({"symbol":"BTC/USDT:USDT", "bids":[[10,2],[9,1]], "asks":[[11,3]]});
    for bad_level in [
        json!([9]),
        json!([9, null]),
        json!([9, -1]),
        json!(["NaN", 1]),
    ] {
        book["bids"][1] = bad_level;
        assert!(matches!(
            convert_book(ccxt::Value::from_json(&book), "BTC/USDT:USDT"),
            Err(ExchangeError::UpstreamData(_))
        ));
    }
    book["bids"][1] = json!([9, 1]);
    assert!(matches!(
        convert_book(ccxt::Value::from_json(&book), "ETH/USDT:USDT"),
        Err(ExchangeError::UpstreamData(_))
    ));
    let book = convert_book(ccxt::Value::from_json(&book), "BTC/USDT:USDT").unwrap();
    assert_eq!(book.bids, vec![(10.0, 2.0), (9.0, 1.0)]);
    assert_eq!(book.timestamp, None);
    assert_eq!(book.nonce, None);
}

fn live_stock_book(levels: usize) -> ccxt::Value {
    use serde_json::json;
    let snapshot = json!({
        "symbol": "BTC/USDT:USDT",
        "timestamp": 1_700_000_000_000u64,
        "nonce": 7,
        "bids": (0..levels).map(|i| json!([100.0 - i as f64, 1.0 + i as f64])).collect::<Vec<_>>(),
        "asks": (0..levels).map(|i| json!([101.0 + i as f64, 2.0 + i as f64])).collect::<Vec<_>>(),
    });
    // The maintained stock representation: levels live in the shared side store.
    ccxt_pro::pro::OrderBook::new(ccxt::Value::from_json(&snapshot), ccxt::Value::Null)
}

#[test]
fn live_book_conversion_is_bounded_by_the_demanded_depth() {
    let symbol = "BTC/USDT:USDT";
    let (full, served) = convert_book_to_depth(live_stock_book(60), symbol, usize::MAX).unwrap();
    assert_eq!(served, usize::MAX);
    assert_eq!((full.bids.len(), full.asks.len()), (60, 60));
    assert_eq!(full.bids[0], (100.0, 1.0));
    assert_eq!(full.asks[0], (101.0, 2.0));
    assert_eq!(
        convert_book(live_stock_book(60), symbol).unwrap().bids,
        full.bids
    );

    // Level-by-level reads (shallow demand) and one bulk read (demand close to
    // the maintained depth) publish the same exact best-first prefix.
    for depth in [1, 4, 5, 6, 20, 59] {
        let (top, served) = convert_book_to_depth(live_stock_book(60), symbol, depth).unwrap();
        assert_eq!(served, depth, "truncated books report the depth they serve");
        assert_eq!(top.bids, full.bids[..depth]);
        assert_eq!(top.asks, full.asks[..depth]);
        assert_eq!(top.timestamp, Some(1_700_000_000_000));
        assert_eq!(top.nonce, Some(7));
        assert_eq!(top.symbol.as_deref(), Some(symbol));
    }

    // A source no deeper than the demand is complete for every viewer.
    for depth in [60, 61, 1_000] {
        let (book, served) = convert_book_to_depth(live_stock_book(60), symbol, depth).unwrap();
        assert_eq!(served, usize::MAX);
        assert_eq!(book.bids, full.bids);
        assert_eq!(book.asks, full.asks);
    }

    // One side shorter than the demand does not hide truncation of the other.
    let lopsided = serde_json::json!({
        "symbol": symbol, "bids": [[10, 2], [9, 1], [8, 1]], "asks": [[11, 3]]
    });
    let (book, served) =
        convert_book_to_depth(ccxt::Value::from_json(&lopsided), symbol, 2).unwrap();
    assert_eq!(book.bids, vec![(10.0, 2.0), (9.0, 1.0)]);
    assert_eq!(book.asks, vec![(11.0, 3.0)]);
    assert_eq!(served, 2);
}
