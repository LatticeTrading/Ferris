//! What each venue's rows become, from replies recorded on 2026-12-27 at 10:20
//! UTC. The figures of the expiries were computed from the same replies with a
//! program of their own.

use std::collections::HashMap;

use serde::de::DeserializeOwned;
use serde_json::{json, Value};

use super::{
    binance::{self, OpenInterest},
    bybit,
    chain::{Chain, Contract, Expiry, Underlying},
    deribit::{self, Reply, Summary},
    math, volatility,
};

/// When the replies were recorded.
const NOW: u64 = 1_798_366_840_000;
const HOUR: u64 = 3_600_000;
/// 2027-01-29, 08:00
const JANUARY: u64 = 1_801_209_600_000;

macro_rules! fixture {
    ($name:literal) => {
        serde_json::from_str(include_str!(concat!(
            "../../tests/fixtures/options/",
            $name
        )))
        .unwrap()
    };
}

fn close(actual: impl Into<Option<f64>>, expected: f64, within: f64) {
    let actual = actual.into().expect("a value");
    assert!(
        (actual - expected).abs() <= within,
        "{actual} is not {expected}"
    );
}

fn find<'a>(chain: &'a Chain, id: &str) -> &'a Contract {
    chain.contracts.iter().find(|one| one.id == id).unwrap()
}

fn january(chain: &Chain) -> Value {
    let expiry = chain.expiries.iter().find(|one| one.expiry == JANUARY);
    serde_json::to_value(expiry.unwrap()).unwrap()
}

fn deribit(reply: Reply<Vec<Summary>>, id: &str) -> std::sync::Arc<Chain> {
    deribit::project(&reply.result, NOW)[id].clone()
}

fn bybit_chain(tickers: Value, instruments: Value, coin: &str) -> Chain {
    fn list<T: DeserializeOwned>(mut reply: Value) -> Vec<T> {
        serde_json::from_value(reply["result"]["list"].take()).unwrap()
    }
    let coins = bybit::underlyings(list(fixture!("bybit_coins.json")));
    bybit::project(
        coins.into_iter().find(|one| one.id == coin).unwrap(),
        &list::<bybit::Ticker>(tickers),
        &bybit::deliveries(&list::<bybit::Instrument>(instruments)),
        NOW,
    )
}

#[test]
fn binances_volume_is_served_where_all_of_it_is_of_today() {
    let list = binance::listed(fixture!("binance_info.json"));
    let marks: Vec<binance::Mark> = fixture!("binance_mark.json");
    let mut tickers: Vec<Value> = fixture!("binance_ticker.json");
    let mut volumes = |open: Value| {
        for ticker in &mut tickers {
            if ticker["symbol"] == "XRP-270129-1.15-C" {
                ticker["openTime"] = open.clone();
            } else {
                ticker["closeTime"] = json!(NOW - 24 * HOUR);
            }
        }
        let tickers = serde_json::from_value::<Vec<binance::Ticker>>(json!(tickers));
        let quotes = binance::quotes(&marks, &tickers.unwrap(), &list, NOW);
        let chain = binance::chain(&quotes["XRP"], None, None, NOW);
        let of_one = find(&chain, "XRP-270129-1.15-C").volume;
        (of_one, january(&chain)["volume24h"].as_f64())
    };
    // 35.07 contracts of 100 XRP, and none of the others traded today.
    assert_eq!(
        volumes(json!(NOW - 23 * HOUR)),
        (Some(3_507.0), Some(3_507.0))
    );
    assert_eq!(volumes(json!(NOW - 24 * HOUR)), (None, None));
    assert_eq!(volumes(Value::Null), (None, None));
}

fn binance_quotes() -> HashMap<String, binance::Quotes> {
    let list = binance::listed(fixture!("binance_info.json"));
    let marks: Vec<binance::Mark> = fixture!("binance_mark.json");
    let tickers: Vec<binance::Ticker> = fixture!("binance_ticker.json");
    binance::quotes(&marks, &tickers, &list, NOW)
}

#[test]
fn deribits_coin_prices_become_dollars_at_the_rows_own_forward() {
    let chain = deribit(fixture!("deribit_btc.json"), "BTC");
    assert_eq!(chain.index_price, Some(49_753.75));
    let underlying = json!({"id": "BTC", "coin": "BTC", "settle": "BTC", "quote": "USD"});
    assert_eq!(json!(chain.underlying), underlying);

    let call = find(&chain, "BTC-29JAN27-50000-C");
    assert_eq!(
        serde_json::to_value(call.row()).unwrap(),
        json!([
            "BTC-29JAN27-50000-C",
            JANUARY,
            50_000.0,
            "C",
            57.88,
            57.23,
            58.06,
            3407.447,
            3368.015,
            3417.912,
            1934.9,
            5.5,
            0.52988,
            0.00004588,
            59.597,
            -52.42
        ])
    );
    assert_eq!(chain.contracts.len(), 188);
    assert_eq!(chain.expiries.len(), 2);
}

#[test]
fn an_expiry_is_summed_up_as_by_hand() {
    let chain = deribit(fixture!("deribit_btc.json"), "BTC");
    assert_eq!(
        january(&chain),
        json!({
            "expiry": JANUARY,
            "days": 32.9,
            "forward": 49_896.52,
            "atmIv": 57.96,
            "call25Iv": 55.09,
            "put25Iv": 62.85,
            "riskReversal25": -7.76,
            "butterfly25": 1.01,
            "range1Sd": [41_927.0, 59_381.0],
            "maxPain": 52_000.0,
            "callOpenInterest": 46_151.2,
            "putOpenInterest": 38_161.0,
            "volume24h": 273.5,
        })
    );
}

#[test]
fn deribit_without_a_quote_or_below_intrinsic_value_has_no_volatility() {
    let chain = deribit(fixture!("deribit_btc.json"), "BTC");
    let no_bid = find(&chain, "BTC-29JAN27-120000-C");
    assert_eq!((no_bid.bid, no_bid.bid_iv), (None, None));
    assert!(no_bid.ask.is_some() && no_bid.ask_iv.is_some());

    let cheap = find(&chain, "BTC-29JAN27-104000-P");
    assert!(cheap.bid.unwrap() < 104_000.0 - cheap.forward.unwrap());
    assert_eq!(cheap.bid_iv, None);
    assert!(cheap.mark_iv.is_some());
}

#[test]
fn deribits_dollar_chains_stand_alone_and_are_not_converted() {
    let reply: Reply<Vec<Summary>> = fixture!("deribit_usdc.json");
    let chains = deribit::project(&reply.result, NOW);
    assert!(chains.contains_key("BTC_USDC") && !chains.contains_key("BTC"));
    let bitcoin = &chains["BTC_USDC"];
    let underlying = json!({"id": "BTC_USDC", "coin": "BTC", "settle": "USDC", "quote": "USDC"});
    assert_eq!(json!(bitcoin.underlying), underlying);
    let put = find(bitcoin, "BTC_USDC-29JAN27-50000-P");
    assert_eq!((put.bid, put.ask), (Some(3_500.0), Some(3_540.0)));
    // Deribit's own mark follows from its volatility.
    let computed = math::implied_volatility(
        put.mark.unwrap(),
        put.forward.unwrap(),
        50_000.0,
        (JANUARY - NOW) as f64 / (365.0 * 24.0 * HOUR as f64),
        false,
    );
    close(computed, 0.5788, 0.0001);

    let tron = find(&chains["TRX_USDC"], "TRX_USDC-8JAN27-0d295-C");
    assert_eq!((tron.strike, tron.bid), (0.295, Some(0.00205)));
}

#[test]
fn bybits_fractions_become_percent_and_zero_is_no_quote() {
    let chain = bybit_chain(
        fixture!("bybit_btc.json"),
        fixture!("bybit_instruments_btc.json"),
        "BTC",
    );
    assert_eq!(chain.index_price, Some(49_782.64602166));
    let call = serde_json::to_value(find(&chain, "BTC-29JAN27-50000-C-USDT").row()).unwrap();
    assert_eq!(
        call.as_array().unwrap()[4..],
        json!([
            57.85, 57.79, 58.21, 3417.816, 3410.0, 3435.0, 104.17, 2.34, 0.53098, 0.00004588,
            59.614, -52.404
        ])
        .as_array()
        .unwrap()[..]
    );
    let deep = find(&chain, "BTC-29DEC26-56000-P-USDT");
    assert!(deep.bid.is_some());
    assert_eq!(deep.bid_iv, None);

    let january = january(&chain);
    assert_eq!(january["atmIv"], 57.92);
    assert_eq!(january["riskReversal25"], -7.5);
    assert_eq!(january["maxPain"], 52_000.0);
    assert_eq!(january["callOpenInterest"], 3834.61);
}

#[test]
fn bybits_stocks_expire_when_new_york_closes() {
    let chain = bybit_chain(
        fixture!("bybit_nvda.json"),
        fixture!("bybit_instruments_nvda.json"),
        "NVDA",
    );
    assert_eq!(chain.underlying.coin, "NVDA");
    assert_eq!(chain.expiries[0].expiry, JANUARY + 13 * HOUR);
}

#[test]
fn deribits_greeks_are_bybits() {
    let chain = bybit_chain(
        fixture!("bybit_btc.json"),
        fixture!("bybit_instruments_btc.json"),
        "BTC",
    );
    for id in ["BTC-29JAN27-50000-C-USDT", "BTC-29JAN27-44000-P-USDT"] {
        let row = find(&chain, id);
        let years = (row.expiry - NOW) as f64 / (365.0 * 24.0 * HOUR as f64);
        let ours = math::greeks(
            row.forward.unwrap(),
            row.strike,
            years,
            row.mark_iv.unwrap() / 100.0,
            row.is_call,
        );
        for (ours, theirs) in [
            (ours.delta, row.greeks.delta),
            (ours.gamma, row.greeks.gamma),
            (ours.vega, row.greeks.vega),
            (ours.theta, row.greeks.theta),
        ] {
            let theirs = theirs.unwrap();
            close(ours, theirs, theirs.abs() * 0.01);
        }
    }
}

#[test]
fn binances_contracts_become_coins() {
    let quotes = binance_quotes();
    let open: Vec<binance::Open> = fixture!("binance_open_interest_xrp.json");
    let open = OpenInterest::project(&open, false);
    assert_eq!(open.at, Some(1_798_366_980_000));
    let chain = binance::chain(&quotes["XRP"], Some(0.80619027), Some(&open), NOW);

    // A contract of 100 XRP, quoted at 5.67 and 7.45.
    let call = find(&chain, "XRP-270129-0.8-C");
    close(call.bid, 0.0567, 1e-12);
    close(call.ask, 0.0745, 1e-12);
    close(call.mark, 0.0738, 1e-12);
    // Already in coins, as the greeks are.
    assert_eq!(call.open_interest, Some(215.0));
    close(call.greeks.gamma, 2.21881472, 1e-12);
    // Traded in the last hours, but the 35.07 contracts reach back 69 hours.
    assert_eq!(find(&chain, "XRP-270129-1.15-C").volume, None);
    // Its last trade was two days before, and the reply still says 4.54.
    assert_eq!(find(&chain, "XRP-270129-0.95-C").volume, Some(0.0));

    let january = january(&chain);
    close(january["forward"].as_f64(), 0.8073, 1e-9);
    assert_eq!(january["atmIv"], 72.57);
    assert_eq!(january["maxPain"], 0.8);
    assert_eq!(january["volume24h"], Value::Null);
}

#[test]
fn binances_forward_comes_from_calls_and_puts() {
    let quotes = binance_quotes();
    let open: Vec<binance::Open> = fixture!("binance_open_interest_btc.json");
    let open = OpenInterest::project(&open, false);
    let chain = binance::chain(&quotes["BTC"], Some(49_782.57543478), Some(&open), NOW);
    let whole = january(&chain);
    close(whole["forward"].as_f64(), 49_936.97, 0.01);
    assert_eq!(whole["atmIv"], 57.85);
    assert_eq!(whole["riskReversal25"], -7.75);
    assert_eq!(whole["maxPain"], 54_000.0);

    // -1 stands for no quote, 0.0000006 for below intrinsic value.
    let no_bid = find(&chain, "BTC-270129-110000-C");
    assert_eq!((no_bid.bid, no_bid.bid_iv), (None, None));
    let cheap = find(&chain, "BTC-270129-79000-P");
    assert!(cheap.bid.is_some());
    assert_eq!(cheap.bid_iv, None);

    // Without index and open interest the rest still answers.
    let chain = binance::chain(&quotes["BTC"], None, None, NOW);
    let part = january(&chain);
    assert_eq!(chain.index_price, None);
    close(part["forward"].as_f64(), 49_937.0, 10.0);
    for unknown in ["maxPain", "callOpenInterest", "putOpenInterest"] {
        assert_eq!(part[unknown], Value::Null);
    }
}

#[test]
fn a_metal_on_a_closed_market_has_marks_but_no_quotes() {
    let quotes = binance_quotes();
    let chain = binance::chain(&quotes["XAU"], Some(3_647.28898212), None, NOW);
    assert_eq!(chain.underlying.coin, "XAU");
    // At 22:00 UTC, which the name does not say.
    assert_eq!(chain.expiries[0].expiry % (24 * HOUR), 22 * HOUR);
    let call = find(&chain, "XAU-270101-3650-C");
    assert!(call.mark.is_some() && call.volume == Some(0.0));
    assert_eq!((call.bid, call.ask), (None, None));
    assert_eq!((call.bid_iv, call.ask_iv), (None, None));
}

fn contract(strike: f64, is_call: bool, mark_iv: f64, open_interest: f64) -> Contract {
    Contract {
        id: format!("{strike}{is_call}"),
        expiry: NOW + 30 * 24 * HOUR,
        strike,
        is_call,
        forward: Some(100.0),
        mark_iv: Some(mark_iv),
        bid_iv: None,
        ask_iv: None,
        mark: None,
        bid: None,
        ask: None,
        open_interest: Some(open_interest),
        volume: None,
        greeks: Default::default(),
    }
}

fn expiry_of(contracts: Vec<Contract>) -> Expiry {
    let underlying = Underlying {
        id: "X".into(),
        coin: "X".into(),
        settle: "USDC".into(),
        quote: "USDC".into(),
    };
    let chain = Chain::new(underlying, None, contracts, NOW);
    chain.expiries.into_iter().next().unwrap()
}

#[test]
fn three_strikes_reach_the_forward_but_not_the_wings() {
    let strikes = [(99.0, 52.0), (101.0, 50.0), (102.0, 49.0)];
    let contracts = strikes.into_iter().flat_map(|(strike, volatility)| {
        // What is in the money has another volatility, which must not count.
        [true, false].map(|is_call| {
            let is_outside = is_call == (strike >= 100.0);
            let volatility = if is_outside { volatility } else { 90.0 };
            contract(strike, is_call, volatility, 1.0)
        })
    });
    let expiry = expiry_of(contracts.collect());
    close(expiry.atm_iv, 51.0, 0.02);
    assert_eq!((expiry.call25_iv, expiry.put25_iv), (None, None));
    assert_eq!((expiry.risk_reversal25, expiry.butterfly25), (None, None));
    assert!(expiry.range1_sd.is_some());
    assert_eq!(expiry.volume24h, None);
    // At 101: the call at 99 pays 2 and the put at 102 pays 1. At 99 it is 5,
    // at 102 it is 4.
    assert_eq!(expiry.max_pain, Some(101.0));
}

#[test]
fn strikes_on_one_side_give_no_volatility_at_the_forward() {
    let expiry = expiry_of(vec![contract(110.0, true, 50.0, 0.0)]);
    assert_eq!((expiry.atm_iv, expiry.range1_sd), (None, None));
    // Nothing is open, so nothing hurts.
    assert_eq!(
        (expiry.max_pain, expiry.call_open_interest),
        (None, Some(0.0))
    );
}

#[test]
fn the_contracts_example_of_the_routes_holds() {
    // BTC-29JAN27-50000-C at 58.44, as Deribit had it that morning.
    let years = 33.16 / 365.0;
    let greeks = math::greeks(49_493.55, 50_000.0, years, 0.5844, true);
    close(greeks.delta, 0.512, 0.0005);
    close(greeks.gamma, 0.000046, 0.0000005);
    close(greeks.vega, 59.49, 0.05);
    close(greeks.theta, -52.42, 0.05);
}

#[test]
fn a_volatility_is_found_again_from_its_price() {
    let years: f64 = 0.09;
    // Calls and puts that cost from thousands of dollars to a ten-millionth.
    for strike in [10_000.0, 45_000.0, 50_000.0, 50_001.0, 80_000.0, 200_000.0] {
        for volatility in [0.3f64, 0.6, 2.5] {
            let forward = 50_000.0;
            let spread = volatility * years.sqrt();
            let delta = math::call_delta(forward, strike, years, volatility);
            // The second term of the formula is a delta too, at another forward.
            let second = math::call_delta(
                forward * (-spread * spread).exp(),
                strike,
                years,
                volatility,
            );
            let call = forward * delta - strike * second;
            if call - (forward - strike).max(0.0) < 1e-6 {
                continue;
            }
            let found = math::implied_volatility(call, forward, strike, years, true);
            close(found, volatility, 1e-4);
            let put = call - forward + strike;
            let found = math::implied_volatility(put, forward, strike, years, false);
            close(found, volatility, 1e-4);
        }
    }
    let implied = |price, is_call| math::implied_volatility(price, 100.0, 90.0, 0.1, is_call);
    assert_eq!(implied(10.0, true), None);
    assert_eq!(implied(9.0, true), None);
    assert_eq!(implied(100.0, true), None);
    assert_eq!(implied(90.0, false), None);
    assert!(implied(10.01, true).is_some() && implied(0.01, false).is_some());
}

#[test]
fn realised_volatility_looks_back_from_the_last_closed_day() {
    let pages: [Reply<volatility::Page>; 2] =
        [fixture!("dvol_new.json"), fixture!("dvol_old.json")];
    let pages = pages.map(|page| page.result);
    let prices: Reply<volatility::Candles> = fixture!("perpetual.json");
    let days = volatility::project(&pages, &prices.result, NOW);
    assert_eq!(days[0], (1_616_544_000_000, 95.04, Some(89.24)));
    assert_eq!(
        *days.last().unwrap(),
        (1_798_329_600_000, 60.92, Some(84.15))
    );
    assert!(days.windows(2).all(|pair| pair[0].0 < pair[1].0));
    // The fixture has no prices of July 2021.
    let july = days.iter().find(|day| day.0 == 1_625_529_600_000).unwrap();
    assert_eq!((july.1, july.2), (95.74, None));

    // Before 08:00 the perpetual's day still runs, so the day before counts.
    let midnight = 1_798_329_600_000 + HOUR;
    let early = volatility::project(&pages, &prices.result, midnight);
    let [.., before, last] = &early[..] else {
        panic!()
    };
    assert_eq!(before.2, Some(84.35));
    assert_eq!(last.2, Some(84.35));
}
