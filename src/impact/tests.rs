//! Books made by hand, with costs worked out by hand.
use super::*;
use crate::orderbook::{BookAmountMode, BookPolicy};

type Levels<'a> = &'a [(f64, f64)];

fn book(symbol: &str, bids: Levels, asks: Levels, policy: BookPolicy) -> CcxtOrderBook {
    CcxtOrderBook {
        symbol: Some(symbol.into()),
        bids: bids.to_vec(),
        asks: asks.to_vec(),
        ..Default::default()
    }
    .with_policy(policy)
    .into_amount_mode(BookAmountMode::Base)
    .unwrap()
}

/// Amounts in coins.
fn coins(bids: Levels, asks: Levels) -> CcxtOrderBook {
    book("X/USDT:USDT", bids, asks, BookPolicy::base("X", "test"))
}

fn near(costs: Costs, expected: [Option<f64>; 6]) {
    for (at, (cost, expected)) in costs.into_iter().zip(expected).enumerate() {
        let same = match (cost, expected) {
            (Some(cost), Some(expected)) => (cost - expected).abs() < 1e-6,
            (None, None) => true,
            _ => false,
        };
        assert!(same, "size {at}: {cost:?}, expected {expected:?}");
    }
}

#[test]
fn an_order_takes_the_best_levels_first_on_either_side() {
    // Mid 100: the sizes are 10, 50, 100, 250, 500 and 1,000 coins.
    let impact = Impact::of_book(&coins(
        &[(99.0, 50.0), (98.0, 50.0), (90.0, 10_000.0)],
        &[(101.0, 100.0), (103.0, 100.0), (105.0, 300.0)],
    ))
    .unwrap();
    assert_eq!(impact.mid, 100.0);
    // 250: (100×101 + 100×103 + 50×105) / 250 = 102.6. 500 ends the book:
    // (10,100 + 10,300 + 31,500) / 500 = 103.8. 1,000 does not fit.
    near(
        impact.buy_bps,
        [
            Some(100.0),
            Some(100.0),
            Some(100.0),
            Some(260.0),
            Some(380.0),
            None,
        ],
    );
    // 100: (50×99 + 50×98) / 100 = 98.5. 250: (9,850 + 150×90) / 250 = 93.4.
    // 500: (9,850 + 400×90) / 500 = 91.7. 1,000: (9,850 + 900×90) / 1,000 = 90.85.
    near(
        impact.sell_bps,
        [
            Some(100.0),
            Some(100.0),
            Some(150.0),
            Some(660.0),
            Some(830.0),
            Some(915.0),
        ],
    );
    assert!(!impact.is_complete());
}

#[test]
fn a_size_that_ends_exactly_with_the_book_fits() {
    // Mid 0.3: 100,000 / 0.3 coins have no exact binary form, nor have the sums.
    let whole = 100_000.0 / 0.3;
    let impact = Impact::of_book(&coins(
        &[(0.2, whole / 3.0), (0.2, whole / 3.0), (0.2, whole / 3.0)],
        &[(0.4, whole * 0.999)],
    ))
    .unwrap();
    let largest = impact.sell_bps[5].unwrap();
    assert!((largest - 10_000.0 / 3.0).abs() < 1e-6);
    // A thousandth is missing on the other side.
    assert_eq!(impact.buy_bps[5], None);
    assert!(impact.buy_bps[4].is_some());
}

#[test]
fn contracts_are_turned_into_coins_first() {
    // KuCoin: 1 contract is 0.001 BTC, so 100,000 contracts are 100 coins.
    let linear = BookPolicy::contracts("BTC", "USDT", Some(0.001), false, "test");
    let impact = Impact::of_book(&book(
        "BTC/USDT:USDT",
        &[(99.0, 100_000.0)],
        &[(101.0, 50_000.0), (102.0, 50_000.0)],
        linear,
    ))
    .unwrap();
    let hundred = Some(100.0);
    near(
        impact.sell_bps,
        [hundred, hundred, hundred, None, None, None],
    );
    near(
        impact.buy_bps,
        [hundred, hundred, Some(150.0), None, None, None],
    );
}

#[test]
fn an_inverse_contract_is_so_many_dollars() {
    // One contract is 10 dollars: 1,010 contracts at 101 are 100 coins, and
    // 495 at 99 are 50.
    let inverse = BookPolicy::contracts("BTC", "USD", Some(10.0), true, "test");
    let impact = Impact::of_book(&book(
        "BTC/USD:BTC",
        &[(99.0, 495.0), (98.0, 490.0)],
        &[(101.0, 1_010.0)],
        inverse,
    ))
    .unwrap();
    let hundred = Some(100.0);
    near(
        impact.buy_bps,
        [hundred, hundred, hundred, None, None, None],
    );
    near(
        impact.sell_bps,
        [hundred, hundred, Some(150.0), None, None, None],
    );
}

#[test]
fn a_book_without_a_mid_has_no_cost() {
    let level: Levels = &[(100.0, 5_000.0)];
    let of = |bids, asks| Impact::of_book(&coins(bids, asks));
    assert!(matches!(of(&[], level), Err(ImpactError::NoBids)));
    assert!(matches!(of(level, &[]), Err(ImpactError::NoAsks)));
    // Nothing is for sale at an empty level.
    assert!(matches!(
        of(level, &[(101.0, 0.0)]),
        Err(ImpactError::NoAsks)
    ));
    assert!(matches!(
        of(&[(101.0, 1.0)], level),
        Err(ImpactError::Crossed)
    ));
    // Bid and ask at one price: a market order costs nothing.
    let locked = of(level, level).unwrap();
    assert_eq!(locked.buy_bps, [Some(0.0); 6]);
    assert_eq!(locked.sell_bps, [Some(0.0); 6]);
}

#[test]
fn what_cannot_be_read_is_refused() {
    let level: Levels = &[(100.0, 5_000.0)];
    for asks in [
        &[(f64::NAN, 1.0)][..],
        &[(101.0, -1.0)],
        &[(101.0, f64::INFINITY)],
        &[(102.0, 1.0), (101.0, 1.0)],
    ] {
        assert!(matches!(
            Impact::of_book(&coins(level, asks)),
            Err(ImpactError::Invalid)
        ));
    }
    let base = || BookPolicy::base("X", "test");
    let quoted = |symbol| Impact::of_book(&book(symbol, level, level, base()));
    assert!(quoted("X/USDC:USDC").is_ok());
    assert!(quoted("X/USD").is_ok());
    for symbol in ["X/BTC", "X/EUR:EUR", "XUSDT"] {
        assert!(matches!(quoted(symbol), Err(ImpactError::NotDollars)));
    }
    // Contracts nobody converted.
    let contracts = CcxtOrderBook {
        symbol: Some("X/USDT:USDT".into()),
        bids: level.to_vec(),
        asks: level.to_vec(),
        ..Default::default()
    }
    .with_policy(BookPolicy::contracts("X", "USDT", Some(0.1), false, "test"));
    assert!(matches!(
        Impact::of_book(&contracts),
        Err(ImpactError::Invalid)
    ));
}

#[test]
fn a_wider_book_goes_on_where_the_finer_one_ends() {
    let mut fine = coins(&[(99.0, 5_000.0)], &[(101.0, 40.0), (102.0, 60.0)]);
    // The first level holds the 100 coins the finer book shows and 50 more.
    let wider = coins(&[(90.0, 6_000.0)], &[(110.0, 150.0), (120.0, 850.0)]);
    widen(&mut fine, &wider).unwrap();
    let impact = Impact::of_book(&fine).unwrap();
    assert_eq!(impact.mid, 100.0);
    // 50: (40×101 + 10×102) / 50 = 101.2. 100: (4,040 + 6,120) / 100 = 101.6.
    // 250: (10,160 + 50×110 + 100×120) / 250 = 110.64.
    // 500: (10,160 + 5,500 + 350×120) / 500 = 115.32. 1,000: 117.66.
    near(
        impact.buy_bps,
        [
            Some(100.0),
            Some(120.0),
            Some(160.0),
            Some(1_064.0),
            Some(1_532.0),
            Some(1_766.0),
        ],
    );
    near(impact.sell_bps, [Some(100.0); 6]);

    // A wider level never gives a better price than the last finer one, and a
    // wider book that holds less adds nothing.
    let mut fine = coins(&[(99.0, 10.0)], &[(101.0, 10.0)]);
    widen(&mut fine, &coins(&[(99.5, 60.0)], &[(100.5, 5.0)])).unwrap();
    assert_eq!(fine.bids, [(99.0, 10.0), (99.0, 50.0)]);
    assert_eq!(fine.asks, [(101.0, 10.0)]);
}

#[test]
fn quotes_serve_orders_up_to_their_size() {
    let tiers = [(1_000.0, (99.0, 101.0)), (25_000.0, (98.0, 103.0))];
    let impact = Impact::of_quotes((99.9, 100.1), &tiers, 7).unwrap();
    assert_eq!((impact.mid, impact.received_at), (100.0, 7));
    let (buy, sell) = (Some(300.0), Some(200.0));
    near(impact.buy_bps, [Some(100.0), buy, buy, buy, None, None]);
    near(impact.sell_bps, [Some(100.0), sell, sell, sell, None, None]);

    // A quote better than mid is no gain.
    let better = Impact::of_quotes((99.0, 101.0), &[(1_000.0, (99.0, 99.5))], 7).unwrap();
    assert_eq!(better.buy_bps[0], Some(0.0));
    assert!(matches!(
        Impact::of_quotes((101.0, 99.0), &tiers, 7),
        Err(ImpactError::Crossed)
    ));
}

#[test]
fn how_a_book_is_shown_is_not_the_callers_choice() {
    let params = json!({"type": "spot", "nSigFigs": 2, "amountUnit": "native", "depth": 5});
    let request = book_request("X", &params, Some(20));
    assert_eq!(
        request.params,
        json!({"type": "spot", "amountUnit": "base"})
    );
    assert_eq!(
        book_request("X", &Value::Null, None).params,
        json!({"amountUnit": "base"})
    );
}
