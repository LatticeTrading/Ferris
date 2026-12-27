//! What each exchange's rows become, from answers recorded on 2026-12-27.

use std::{collections::BTreeMap, sync::Arc};

use axum::{
    extract::{Request, State},
    Json, Router,
};
use serde_json::{json, Value};

use super::{
    funding,
    join::{fresh_for, Feed, Row, Window},
    long_short, margin_positions,
    market::Market,
    open_interest, premium,
    upstream::Upstream,
};
use crate::{
    config::Config,
    models::HistoryMetric,
    orderbook::BookPolicy,
    recorder::{DAY, HOUR, MINUTE},
};

type Answer = Arc<dyn Fn(&str) -> Value + Send + Sync>;

/// 2026-12-27, 08:00
const T: i64 = 1_798_358_400_000;

fn market(exchange: &str, native_id: &str) -> Market {
    Market {
        id: native_id.into(),
        exchange: exchange.into(),
        native_id: native_id.into(),
        is_inverse: false,
        amounts: BookPolicy::base("BTC", "test"),
        perp: native_id.into(),
        pair: None,
        listed_at: None,
        settles_every: None,
    }
}

/// The rows a feed makes of an exchange that answers `body` to everything.
async fn rows(market: &Market, feed: &Feed, window: Window, body: Value) -> Vec<Row> {
    rows_of(market, feed, window, move |_| body.clone()).await
}

/// The same of one that answers by path and query.
async fn rows_of(
    market: &Market,
    feed: &Feed,
    window: Window,
    answer: impl Fn(&str) -> Value + Clone + Send + Sync + 'static,
) -> Vec<Row> {
    let app = Router::new()
        .fallback(
            |State(answer): State<Answer>, request: Request| async move {
                Json(answer(&request.uri().to_string()))
            },
        )
        .with_state(Arc::new(answer) as Answer);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    let mut config = Config::from_env().unwrap();
    for base in [
        &mut config.lighter_rest_base_url,
        &mut config.extended_rest_base_url,
        &mut config.bitfinex_rest_base_url,
        &mut config.kucoin_rest_base_url,
        &mut config.nado_archive_base_url,
        &mut config.binance_base_url,
        &mut config.bybit_base_url,
    ] {
        *base = url.clone();
    }
    let mut upstream = Upstream::new(&config).unwrap();
    upstream.phoenix_url = url;
    (feed.fetch)(&upstream, market, window).await.unwrap()
}

fn window(from: i64, until: i64, step: i64) -> Window {
    Window {
        from,
        until,
        step,
        now: T + 30 * MINUTE,
    }
}

/// Start of the bucket, or time of the settlement, and the metric's values.
fn read(feed: &Feed, rows: Vec<Row>) -> Vec<(i64, [Option<f64>; 2])> {
    let values = |row: &Row| {
        let values = (feed.read)(&row.values);
        (row.time - feed.late, [values[0], values[1]])
    };
    rows.iter().map(values).collect()
}

#[test]
fn a_page_with_the_running_bucket_is_soon_read_again() {
    let kept = |feed: Option<Feed>| fresh_for(&feed.unwrap(), T + HOUR).as_secs() / 60;
    // At 09:00 the day has 15 hours to go, and the four hours three.
    for exchange in ["binance", "bybit", "extended"] {
        let market = market(exchange, "BTC");
        assert_eq!(kept(premium::feed(&market, DAY)), 1, "{exchange}");
        assert_eq!(kept(premium::feed(&market, 4 * HOUR)), 1, "{exchange}");
    }
    assert_eq!(
        kept(open_interest::feed(&market("extended", "BTC"), DAY)),
        1
    );
    // Nothing runs in these: a snapshot ends its bucket, and Aster's running
    // candle is left out.
    assert_eq!(kept(open_interest::feed(&market("bybit", "BTC"), DAY)), 900);
    assert_eq!(kept(premium::feed(&market("aster", "BTC"), 4 * HOUR)), 180);
}

#[tokio::test]
async fn lighter_says_who_pays_apart_from_the_rate() {
    let market = market("lighterxyz", "1");
    let feed = funding::feed(&market).unwrap();
    let body = json!({"code": 200, "resolution": "1h", "fundings": [
        {"timestamp": T / 1_000 - 3_600, "value": "0.59", "rate": "0.0012", "direction": "long"},
        {"timestamp": T / 1_000, "value": "0.59", "rate": "0.0030", "direction": "short"}
    ]});
    let rows = rows(&market, &feed, window(T - DAY, T + DAY, HOUR), body).await;
    assert_eq!(
        read(&feed, rows),
        [(T - HOUR, [Some(0.0012), None]), (T, [Some(-0.003), None])]
    );
}

#[tokio::test]
async fn extended_rows_carry_the_start_of_their_hour_and_both_sides() {
    let market = market("extended", "BTC-USD");
    let feed = open_interest::feed(&market, 4 * HOUR).unwrap();
    assert_eq!(feed.step, HOUR, "four hours are made of single ones");
    let body = json!({"status": "OK", "data": [
        {"i": "13549836.5", "I": "273.64676", "t": T - HOUR},
        {"i": "13564139.6", "I": "273.93562", "t": T}
    ]});
    let rows = rows(&market, &feed, window(T - DAY, T + DAY, HOUR), body).await;
    assert_eq!(
        read(&feed, rows),
        [
            (T - HOUR, [Some(136.82338), None]),
            (T, [Some(136.96781), None])
        ]
    );
}

#[tokio::test]
async fn a_snapshot_on_the_mark_ends_the_bucket_before_it() {
    let kucoin = Market {
        amounts: BookPolicy::contracts("BTC", "USD", Some(1.0), true, "test"),
        ..market("kucoin", "XBTUSDM")
    };
    let feed = open_interest::feed(&kucoin, HOUR).unwrap();
    let body = json!({"code": "200000", "data": [{"openInterest": "2952842", "ts": T}]});
    let hours = window(T - DAY, T + DAY, HOUR);
    // An inverse contract is a dollar, and how many coins that is needs a price.
    assert_eq!(
        read(&feed, rows(&kucoin, &feed, hours, body).await),
        [(T - HOUR, [None, Some(2_952_842.0)])]
    );

    // Nado takes its snapshot shortly before the mark, and counts both sides
    // in dollars at the oracle price.
    let nado = market("nado", "2");
    let feed = open_interest::feed(&nado, HOUR).unwrap();
    let body = json!({"snapshots": [{
        "timestamp": T / 1_000 - 1,
        "open_interests": {"2": "10000000000000000000000000"},
        "oracle_prices": {"2": "50000000000000000000000"}
    }]});
    assert_eq!(
        read(&feed, rows(&nado, &feed, hours, body).await),
        [(T - HOUR, [Some(100.0), Some(5_000_000.0)])]
    );

    let phoenix = market("phoenix", "BTC");
    let body = json!({"stats": [{
        "open_interest": 558.8475, "mark_price": 49_500.0, "spot_price": 50_000.0,
        "timestamp": "2026-12-27T08:00:00Z", "slot": 486_522_476
    }]});
    let feed = open_interest::feed(&phoenix, HOUR).unwrap();
    let stats = rows(&phoenix, &feed, hours, body).await;
    let prices = premium::feed(&phoenix, HOUR).unwrap();
    assert_eq!(feed.name, prices.name, "one page for both");
    assert_eq!(
        read(&prices, stats.clone()),
        [(T - HOUR, [Some(-1.0), None])]
    );
    assert_eq!(read(&feed, stats), [(T - HOUR, [Some(558.8475), None])]);
}

#[tokio::test]
async fn bitfinex_snapshots_serve_three_metrics() {
    let market = market("bitfinex", "tBTCF0:USTF0");
    let snapshot = |time: i64, current: f64, amount: f64| {
        json!([
            time,
            null,
            49_699.2,
            49_000.0,
            null,
            57_561_259.8,
            null,
            T,
            0.00055,
            434,
            null,
            current,
            null,
            null,
            49_490.0,
            null,
            null,
            amount,
            null,
            null,
            null,
            0.0005,
            0.0025
        ])
    };
    // The newest first. The rate changes when a period has ended.
    let body = json!([
        snapshot(T + 58_000, 0.00005607, 9_790.0),
        snapshot(T - 3_000, 0.00001339, 9_788.0),
        snapshot(T - 63_000, 0.00001339, 9_787.0),
        snapshot(T - 6 * MINUTE, 0.00001339, 9_786.0)
    ]);
    let feed = open_interest::feed(&market, HOUR).unwrap();
    let five = window(T - DAY, T + 2 * DAY, feed.step);
    let rows = rows(&market, &feed, five, body).await;
    let at = |back: i64| T - back * 5 * MINUTE;
    // The last of each five minutes.
    assert_eq!(
        read(&feed, rows.clone()),
        [
            (at(2), [Some(9_786.0), None]),
            (at(1), [Some(9_788.0), None]),
            (at(0), [Some(9_790.0), None])
        ]
    );
    let premiums = premium::feed(&market, HOUR).unwrap();
    assert_eq!(read(&premiums, rows.clone())[0].1, [Some(1.0), None]);

    let rates: BTreeMap<i64, f64> = read(&funding::feed(&market).unwrap(), rows)
        .into_iter()
        .map(|(time, values)| (time, values[0].unwrap()))
        .collect();
    // What was current until 08:00 was settled then. The running period has
    // not ended.
    let settled = funding::at_settlements(&rates, 8 * HOUR, T + 30 * MINUTE);
    assert_eq!(settled, BTreeMap::from([(T, 0.001339)]));
}

#[tokio::test]
async fn ratios_become_the_share_that_is_long() {
    let hours = window(T - DAY, T + DAY, HOUR);
    let accounts = HistoryMetric::LongShortAccounts;
    let binance = market("binance", "BTCUSDT");
    let feed = long_short::feed(accounts, &binance, HOUR).unwrap();
    let answer = |uri: &str| {
        assert!(uri.starts_with("/futures/data/globalLongShortAccountRatio?symbol=BTCUSDT"));
        json!([{"symbol": "BTCUSDT", "longAccount": "0.5882", "longShortRatio": "1.4284",
            "shortAccount": "0.4118", "timestamp": T}])
    };
    // A snapshot at 08:00 says how the hour from 07:00 ended.
    assert_eq!(
        read(&feed, rows_of(&binance, &feed, hours, answer).await),
        [(T - HOUR, [Some(58.82), None])]
    );

    // COIN-M is asked by pair, calls the shares of positions otherwise, and its
    // shares do not add up to one. Their ratio, 0.2452, is that of 19.69%.
    let inverse = Market {
        is_inverse: true,
        pair: Some("BTCUSD".into()),
        ..market("binance", "BTCUSD_PERP")
    };
    let feed = long_short::feed(HistoryMetric::LongShortTopPositions, &inverse, HOUR).unwrap();
    let answer = |uri: &str| {
        assert!(uri.starts_with("/futures/data/topLongShortPositionRatio?pair=BTCUSD&"));
        json!([{"pair": "BTCUSD", "longPosition": "0.1962", "longShortRatio": "0.2452",
            "shortPosition": "0.8003", "timestamp": T}])
    };
    assert_eq!(
        read(&feed, rows_of(&inverse, &feed, hours, answer).await),
        [(T - HOUR, [Some(19.69), None])]
    );

    let bybit = market("bybit", "BTCUSDT");
    let feed = long_short::feed(accounts, &bybit, HOUR).unwrap();
    let body = json!({"retCode": 0, "retMsg": "OK", "result": {"list": [
        {"symbol": "BTCUSDT", "buyRatio": "0.648", "sellRatio": "0.352", "timestamp": T.to_string()}
    ], "nextPageCursor": ""}});
    assert_eq!(
        read(&feed, rows(&bybit, &feed, hours, body).await),
        [(T - HOUR, [Some(64.8), None])]
    );
}

#[tokio::test]
async fn margin_positions_join_longs_and_shorts() {
    let pair = market("bitfinex", "tBTCUSD");
    let hourly = margin_positions::feed(DAY);
    assert_eq!(hourly.step, HOUR, "Bitfinex has no rows of a day");
    let answer = |uri: &str| {
        if uri.starts_with("/v2/stats1/pos.size:1h:tBTCUSD:long/hist?") {
            json!([[T, 93_523.5], [T - HOUR, 93_522.25]])
        } else {
            assert!(uri.starts_with("/v2/stats1/pos.size:1h:tBTCUSD:short/hist?"));
            json!([[T, 143.5]])
        }
    };
    // An hour without a row of one side has no figure of it.
    assert_eq!(
        read(
            &hourly,
            rows_of(&pair, &hourly, window(T - DAY, T + DAY, HOUR), answer).await
        ),
        [
            (T - 2 * HOUR, [Some(93_522.25), None]),
            (T - HOUR, [Some(93_523.5), Some(143.5)])
        ]
    );

    let fine = margin_positions::feed(15 * MINUTE);
    assert_eq!(fine.step, 5 * MINUTE);
    let answer = |uri: &str| {
        assert!(uri.contains("pos.size:1m:"));
        json!([
            [T + MINUTE, 4.0],
            [T, 3.0],
            [T - MINUTE, 2.0],
            [T - 6 * MINUTE, 1.0]
        ])
    };
    let five = window(T - DAY, T + DAY, 5 * MINUTE);
    // The mark itself ends the five minutes before it; without its row, the
    // last one before does.
    assert_eq!(
        read(&fine, rows_of(&pair, &fine, five, answer).await),
        [
            (T - 10 * MINUTE, [Some(1.0), Some(1.0)]),
            (T - 5 * MINUTE, [Some(3.0), Some(3.0)]),
            (T, [Some(4.0), Some(4.0)])
        ]
    );
}
