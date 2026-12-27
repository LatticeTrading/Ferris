use std::collections::BTreeMap;

use super::*;
use crate::{
    models::UnifiedMarketType,
    orderbook::BookPolicy,
    recorder::{market::Sides, Identity, Unit},
};

fn figures_row(id: u32, exchange: &str, coin: &str, oi_usd: f64) -> MarketFigures {
    MarketFigures {
        market: Arc::new(Market {
            id,
            identity: Identity {
                market_id: format!("market {id}"),
                exchange: exchange.into(),
                native_id: id.to_string(),
                symbol: format!("{coin}/USDT"),
                market_type: UnifiedMarketType::Perp,
                base: coin.into(),
                quote: "USDT".into(),
                settle: Some("USDT".into()),
                asset_class: None,
            },
            coin: coin.into(),
            coin_units: 1.0,
            oi_unit: Some(Unit::Coins),
            volume_unit: Some(Unit::Dollars),
            oi_sides: Sides::One,
            volume_both_until: None,
            first_seen: 0,
        }),
        oi_coins: None,
        oi_usd: Some(oi_usd),
        price_usd: Some(100.0),
        volume_24h_usd: None,
        funding: None,
        oi_change: [None; 4],
        price_change: [None; 4],
        depth: None,
    }
}

fn book(bids: &[(f64, f64)], asks: &[(f64, f64)]) -> CcxtOrderBook {
    CcxtOrderBook {
        bids: bids.to_vec(),
        asks: asks.to_vec(),
        ..CcxtOrderBook::default()
    }
    .with_policy(BookPolicy::base("BTC", "test"))
}

#[test]
fn a_book_gives_dollars_within_each_band_and_says_where_it_ended() {
    let row = figures_row(1, "bybit", "BTC", 1e9);
    let bids = [(99.99, 1.0), (99.95, 2.0), (99.5, 3.0), (98.0, 100.0)];
    let asks = [(100.01, 1.0), (100.05, 2.0), (100.4, 4.0)];
    let near = |book: &CcxtOrderBook, whole| measure(book, whole, &row, 7).unwrap();
    let read = near(&book(&bids, &asks), Whole::default());
    assert_eq!((read.market_id.as_str(), read.at), ("market 1", 7));
    assert!((read.spread_bps - 2.0).abs() < 1e-9);
    let close = |left: f64, right: f64| assert!((left - right).abs() < 1e-6, "{left} {right}");
    close(read.ten_bps.bids, 99.99 + 2.0 * 99.95);
    close(read.ten_bps.asks, 100.01 + 2.0 * 100.05);
    // The next level lies outside, so the band is fully known.
    assert!(read.ten_bps.complete);
    close(read.one_percent.bids, 99.99 + 2.0 * 99.95 + 3.0 * 99.5);
    close(read.one_percent.asks, 100.01 + 2.0 * 100.05 + 4.0 * 100.4);
    // The asks end at 0.4%: there may be more.
    assert!(!read.one_percent.complete);
    // Unless the exchange gave fewer levels than it was asked for.
    let whole = Whole::of(&book(&bids, &asks), Some(4));
    assert!((!whole.bids, whole.asks) == (true, true));
    assert!(near(&book(&bids, &asks), whole).one_percent.complete);
    assert!(!Whole::of(&book(&bids, &asks), None).asks);
}

#[test]
fn a_book_in_another_quote_is_worth_what_the_recorder_says() {
    let mut row = figures_row(1, "bitfinex", "ETH", 1e7);
    let market = Arc::make_mut(&mut row.market);
    market.identity.quote = "BTC".into();
    row.price_usd = Some(1_700.0);
    let read = book(&[(0.034, 10.0)], &[(0.034, 10.0)]);
    let read = measure(&read, Whole::default(), &row, 0).unwrap();
    assert!((read.one_percent.bids - 17_000.0).abs() < 1e-6);
    row.price_usd = None;
    let read = book(&[(0.034, 10.0)], &[(0.034, 10.0)]);
    assert!(measure(&read, Whole::default(), &row, 0).is_err());
}

#[test]
fn books_that_say_nothing_are_refused() {
    let row = figures_row(1, "extended", "BTC", 1e9);
    let refused = |book: &CcxtOrderBook| measure(book, Whole::default(), &row, 0).is_err();
    assert!(refused(&book(&[], &[(100.0, 1.0)])));
    assert!(refused(&book(&[(99.0, 0.0)], &[(100.0, 1.0)])));
    assert!(refused(&book(&[(101.0, 1.0)], &[(100.0, 1.0)])));
    let quotes = CcxtOrderBook {
        bids: vec![(99.0, 1.0)],
        asks: vec![(100.0, 1.0)],
        ..CcxtOrderBook::default()
    };
    let unknown = BookPolicy::unavailable(AmountUnit::Contracts, "BTC", "test", "unknown");
    assert!(refused(&quotes.clone().with_policy(unknown)));
    let indicative =
        BookPolicy::base("BTC", "test").with_liquidity(LiquidityKind::Indicative, now_ms());
    assert!(refused(&quotes.with_policy(indicative)));
}

#[test]
fn every_large_market_has_one_minute_an_hour_and_the_majors_twelve() {
    let mut markets: Vec<_> = (10..310)
        .map(|id| figures_row(id, "binance", &format!("C{id}"), 6e6))
        .collect();
    markets.push(figures_row(1, "binance", "BTC", 5e9));
    // The smaller BTC market is one like the others.
    markets.push(figures_row(2, "binance", "BTC", 4e8));
    // Too small, but BTC, ETH and SOL are read everywhere.
    markets.push(figures_row(3, "binance", "SOL", 10.0));
    markets.push(figures_row(4, "binance", "SMALL", 4.9e6));
    markets.push(figures_row(5, "bybit", "OTHER", 1e9));
    let figures = Figures {
        markets,
        ..Figures::default()
    };
    let mut read: BTreeMap<u32, usize> = BTreeMap::new();
    let mut most = 0;
    for minute in 29_973_600..29_973_660 {
        let due = due(&figures, "binance", 3, minute..=minute);
        most = most.max(due.len());
        for row in due {
            *read.entry(row.market.id).or_default() += 1;
        }
    }
    assert_eq!((read[&1], read[&2], read[&3]), (12, 1, 12));
    assert_eq!((read.get(&4), read.get(&5)), (None, None));
    assert!((10..310).all(|id| read[&id] == 1));
    // Minutes that were missed are made up for, each market once.
    let late = due(&figures, "binance", 3, 29_973_600..=29_973_659);
    assert_eq!(late.len(), read.len());
    // 301 in 60 minutes is 5 each.
    assert!(most <= 9, "{most}");
}

#[test]
fn ranks_compare_the_timing_and_not_the_size() {
    let wave: Vec<f64> = (0..200)
        .map(|n| (f64::from(n) * 0.37).sin() + 2.0)
        .collect();
    let correlation = |a: &[f64], b: &[f64]| rank_correlation(a, b).unwrap();
    let larger: Vec<f64> = wave.iter().map(|value| value.powi(3) * 1e6).collect();
    assert!((correlation(&wave, &larger) - 1.0).abs() < 1e-12);
    let against: Vec<f64> = wave.iter().map(|value| -value).collect();
    assert!((correlation(&wave, &against) + 1.0).abs() < 1e-12);
    // One constant volume has no timing, and too few minutes say nothing.
    assert_eq!(rank_correlation(&wave, &[1.0; 200]), None);
    assert_eq!(rank_correlation(&wave[..100], &larger[..100]), None);
    assert_eq!(ranks(vec![5.0, 1.0, 5.0, 9.0]), [1.5, 0.0, 1.5, 3.0]);
}

#[test]
fn a_quiet_minute_is_zero_and_a_missing_stretch_is_not() {
    let since = 1_000 * MINUTE;
    let candles = |minutes: std::ops::Range<i64>| {
        minutes
            .filter(|minute| minute % 10 != 3)
            .map(move |minute| (since + minute * MINUTE, 2.0))
    };
    let minutes = by_minute(candles(-5..180), since).unwrap();
    assert_eq!((minutes.len(), minutes[0], minutes[3]), (200, 2.0, 0.0));
    assert!(minutes[185].is_nan());
    assert_eq!(by_minute(candles(100..200), since), None);
}

#[test]
fn volumes_are_compared_with_the_largest_exchange() {
    let wave = |shift: f64| {
        let minutes = (0..200).map(|n| (f64::from(n) * 0.37 + shift).sin() + 2.0);
        Some(minutes.collect())
    };
    let volumes = |exchange: &str, day_usd, minutes| Volumes {
        exchange: exchange.into(),
        day_usd,
        minutes,
    };
    let compared = timings(&[
        volumes("bybit", 2e9, wave(0.0)),
        volumes("silent", 9e9, None),
        volumes("binance", 5e9, wave(0.0)),
        volumes("apex", 1e8, wave(std::f64::consts::PI)),
    ]);
    let pairs: Vec<_> = compared
        .iter()
        .map(|(own, other, value)| (own.as_str(), other.as_str(), value.map(f64::round)))
        .collect();
    assert_eq!(
        pairs,
        [
            ("bybit", "binance", Some(1.0)),
            ("silent", "binance", None),
            ("binance", "bybit", Some(1.0)),
            ("apex", "binance", Some(-1.0)),
        ]
    );
}
