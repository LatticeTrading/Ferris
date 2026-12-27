use std::time::Duration;

use serde_json::json;
use tokio::time::Instant;

use super::*;
use crate::exchanges::ccxt::{
    live::tests::config,
    venue::{CatalogScope, Provider, ProviderConfig, Venue},
};
use ccxt::exchange_generated::ExchangeBase;

#[test]
fn candles_take_their_weight_from_the_limiter() {
    let most = weight("candleSnapshot", 5_000);
    let mut rows = Rows::new();
    let mut taken = 0;
    for _ in 0..12 {
        taken += BASE + rows.take(most);
        rows.settle(most, most);
    }
    // Over a minute of the 1,200 it refills.
    assert_eq!(taken, 1_248);
}

#[test]
fn what_was_taken_for_rows_that_did_not_come_is_let_off_later() {
    let mut rows = Rows::new();
    let (most, real) = (weight("candleSnapshot", 5_000), 22);
    assert_eq!(rows.take(most), 84);
    rows.settle(most, real);
    // A small request has less to be let off, the rest stays.
    assert_eq!(rows.take(24), 0);
    rows.settle(24, 24);
    assert_eq!(rows.take(most), 84 - 78);

    // Several replies at once do not pay for a burst later.
    for _ in 0..5 {
        rows.settle(most, real);
    }
    assert_eq!(rows.take(most), 0);
    assert_eq!(rows.take(most), 84);

    // How many trades come is not known before.
    rows.settle(BASE, 22);
    assert_eq!(rows.take(BASE), 2);
    assert_eq!(rows.take(BASE), 0);
}

#[tokio::test(start_paused = true)]
async fn a_long_chart_goes_at_once_and_the_next_request_waits_for_its_weight() {
    let config = ProviderConfig::new(Venue::Hyperliquid, &config()).unwrap();
    let provider = Provider::new(Venue::Hyperliquid, CatalogScope::Default, &config);
    let Provider::Hyperliquid(exchange) = &provider else {
        unreachable!("asked for Hyperliquid");
    };
    let market = json!({
        "id": "0", "symbol": "BTC/USDC:USDC", "base": "BTC", "quote": "USDC", "settle": "USDC",
        "baseName": "BTC", "type": "swap", "spot": false, "swap": true, "contract": true,
        "active": true, "info": {"name": "BTC"},
    });
    // The typed wrapper gives no way to change the markets it holds.
    let exchange = Clone::clone(&exchange.exchange);
    let mut core = ccxt::exchanges::hyperliquid::HyperliquidCore { exchange };
    core.set_markets(Value::from_json(&json!([market])), &[]);
    let mut provider = Provider::Hyperliquid(ccxt::Hyperliquid::from_core(core));
    let started = Instant::now();
    let candles = vec![
        Value::from("BTC/USDC:USDC"),
        Value::from("1m"),
        Value::Int(1_700_000_040_000),
        Value::Int(5_000),
    ];
    // Nobody answers: it stays at the most it can have cost.
    assert!(provider.call("fetch_ohlcv", candles).await.is_err());
    assert!(started.elapsed() < Duration::from_secs(1));
    provider.wait_for_limiter().await;
    let waited = started.elapsed();
    assert!(waited >= Duration::from_millis(104 * 50), "{waited:?}");
}
