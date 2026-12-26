//! The stock liquidation cache of one session, driven through stock's own
//! handler: what a read returns when the cache overflowed, and that nothing is
//! left in the process-wide stock store when the session ends.

use super::*;
use crate::exchanges::ccxt::venue::CatalogScope;

const BASE: u64 = 1_796_854_000_000;

fn provider() -> LiveProvider {
    let market = json!({
        "id": "ETHUSDT", "symbol": "ETH/USDT:USDT", "base": "ETH", "quote": "USDT", "settle": "USDT",
        "type": "swap", "spot": false, "swap": true, "future": false, "option": false,
        "active": true, "contract": true, "linear": true, "inverse": false, "contractSize": 1,
        "precision": {"amount": 0.001, "price": 0.01}, "limits": {}, "info": {"symbol": "ETHUSDT"}
    });
    LiveProvider::new(
        &LiveSpec {
            key: "test-liquidations".into(),
            venue: Venue::Bybit,
            scope: CatalogScope::Linear,
            channel: LiveChannel::Client(RealtimeChannel::Liquidations),
            symbol: "ETH/USDT:USDT".into(),
            timeframe: None,
            depth: None,
            params: json!({}),
            market,
            url: "ws://127.0.0.1:1".into(),
            slots: None,
            hash: "liquidations::ETH/USDT:USDT".into(),
            catalog: None,
            book_catalog: None,
            liquidation: None,
            config: super::catalog::provider_config(Venue::Bybit),
            candle_cache_key: None,
        },
        None,
    )
}

/// One `allLiquidation` frame of `rows` rows, timestamps `first..first + rows`.
fn frame(provider: &mut LiveProvider, url: &str, first: u64, rows: u64) {
    let data: Vec<_> = (first..first + rows)
        .map(|n| json!({"T": BASE + n, "s": "ETHUSDT", "S": "Sell", "v": "0.5", "p": "1500.5"}))
        .collect();
    let LiveProvider::Bybit(core) = provider else {
        panic!("a Bybit provider");
    };
    core.core.handle_liquidation(
        ccxt_pro::pro::ws_client::client_value(url),
        value(json!({"topic": "allLiquidation.ETHUSDT", "type": "snapshot", "ts": BASE, "data": data})),
    );
}

/// The stock cache handle: every clone reads the same cell of the stock store.
fn cache(provider: &LiveProvider) -> ccxt::Value {
    match provider {
        LiveProvider::Bybit(core) => core.liquidations.clone(),
        _ => panic!("a Bybit provider"),
    }
}

fn held(cache: &ccxt::Value) -> i64 {
    ccxt::runtime::get_array_length(cache).as_i64().unwrap()
}

fn time(row: &ccxt::Value) -> u64 {
    ccxt::value::get_value_k(&ccxt::value::get_value_k(row, "info"), "T")
        .as_i64()
        .unwrap() as u64
}

#[test]
fn unread_rows_beyond_the_stock_cache_are_counted_not_failed() {
    let url = "ws://liquidation-overflow.test";
    ccxt_pro::pro::ws_client::mock_setup(url);
    let mut provider = provider();

    // Within the cache: every row, oldest first, none lost.
    frame(&mut provider, url, 0, 3);
    let unread = provider.new_liquidations();
    assert_eq!(unread.lost, 0);
    assert_eq!(
        unread.rows.iter().map(time).collect::<Vec<_>>(),
        [BASE, BASE + 1, BASE + 2]
    );

    // 1,003 rows before the next read: stock kept its newest 1,000. The
    // three it evicted are counted; the rest still arrive in order.
    frame(&mut provider, url, 10, 1_003);
    let size = held(&cache(&provider));
    assert_eq!(size, 1_000, "stock liquidationsLimit");
    let unread = provider.new_liquidations();
    assert_eq!(unread.lost, 3);
    assert_eq!(unread.rows.len(), 1_000);
    assert_eq!(time(&unread.rows[0]), BASE + 13);
    assert_eq!(time(&unread.rows[999]), BASE + 1_012);

    // The count restarts with the next append.
    frame(&mut provider, url, 2_000, 1);
    let unread = provider.new_liquidations();
    assert_eq!((unread.rows.len(), unread.lost), (1, 0));
    assert_eq!(time(&unread.rows[0]), BASE + 2_000);

    end_session(&mut provider, &mut HashMap::new(), &HashMap::new());
    ccxt_pro::pro::ws_client::drop_client(url);
}

#[test]
fn liquidation_rows_do_not_outlive_their_session() {
    let url = "ws://liquidation-teardown.test";
    ccxt_pro::pro::ws_client::mock_setup(url);
    // The stock store never frees a cache cell, so a handle taken during a
    // session still reads that session's cell afterwards.
    let mut cells = Vec::new();
    for (session, rows) in [(1u64, 3u64), (2, 5), (3, 2)] {
        let mut provider = provider();
        assert!(cache(&provider).is_null());
        frame(&mut provider, url, session * 100, rows);
        assert_eq!(provider.new_liquidations().rows.len() as u64, rows);
        cells.push(cache(&provider));
        // Only the running session holds rows: nothing accumulated.
        assert_eq!(
            cells.iter().map(held).sum::<i64>() as u64,
            rows,
            "session {session}"
        );

        end_session(&mut provider, &mut HashMap::new(), &HashMap::new());
        assert!(cache(&provider).is_null());
        assert_eq!(
            cells.iter().map(held).sum::<i64>(),
            0,
            "session {session} left rows in the stock store"
        );
        // Nothing unread is carried into a later read either.
        let unread = provider.new_liquidations();
        assert_eq!((unread.rows.len(), unread.lost), (0, 0));
    }
    ccxt_pro::pro::ws_client::drop_client(url);
}
