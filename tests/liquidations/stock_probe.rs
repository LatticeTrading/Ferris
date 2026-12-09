//! Opt-in probe of the stock CCXT Pro liquidation watchers against the real
//! venues, with nothing of Ferris between the test and the pinned crates. It
//! qualifies the stock paths (including the vendored `ccxt-common` store patch)
//! before Ferris builds a channel on them.

use std::time::Duration;

use ccxt::{exchange::ExchangeRuntime, Value};
use serde_json::json;

/// Stock Binance's dispatcher needs more stack than a default test thread.
fn on_stock_thread<F>(name: &'static str, work: impl FnOnce() -> F + Send + 'static)
where
    F: std::future::Future<Output = ()>,
{
    std::thread::Builder::new()
        .name(name.into())
        .stack_size(16 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(work())
        })
        .unwrap()
        .join()
        .unwrap();
}

fn linear_config() -> Option<Value> {
    Some(Value::from_json(&json!({
        "enableRateLimit": true,
        "options": {"defaultType": "swap", "defaultSubType": "linear"},
    })))
}

/// Rows of a stock result: a plain array, or an `ArrayCache` (rows in `_data`).
fn rows(value: &Value) -> Vec<serde_json::Value> {
    let json = value.to_json();
    json.as_array()
        .or_else(|| json.get("_data").and_then(|rows| rows.as_array()))
        .cloned()
        .unwrap_or_default()
}

#[test]
#[ignore = "talks to the real venue"]
fn stock_binance_all_market_liquidations() {
    on_stock_thread("stock-binance", || async {
        let mut core = ccxt_pro::pro::binance::BinanceCore::new(linear_config());
        core.load_markets(&[]).await;
        let mut seen = 0;
        while seen < 3 {
            let batch = tokio::time::timeout(
                Duration::from_secs(300),
                core.watch_liquidations_for_symbols(
                    Value::Null,
                    &[Value::Null, Value::Null, Value::from_json(&json!({}))],
                ),
            )
            .await
            .expect("no Binance liquidation within five minutes");
            for row in rows(&batch) {
                println!("binance {row}");
                assert!(row["symbol"].is_string(), "{row}");
                assert!(row["info"]["s"].is_string(), "{row}");
                seen += 1;
            }
        }
    });
}

#[test]
#[ignore = "talks to the real venue"]
fn stock_bybit_symbol_liquidations() {
    on_stock_thread("stock-bybit", || async {
        let mut core = ccxt_pro::pro::bybit::BybitCore::new(linear_config());
        core.load_markets(&[]).await;
        let batch = tokio::time::timeout(
            Duration::from_secs(600),
            core.watch_liquidations(
                Value::from("BTC/USDT:USDT"),
                &[Value::Null, Value::Null, Value::from_json(&json!({}))],
            ),
        )
        .await
        .expect("no Bybit BTC liquidation within ten minutes");
        let rows = rows(&batch);
        assert!(!rows.is_empty());
        for row in rows {
            println!("bybit {row}");
            assert_eq!(row["symbol"], "BTC/USDT:USDT");
            assert_eq!(row["info"]["s"], "BTCUSDT");
        }
    });
}

#[test]
#[ignore = "talks to the real venue"]
fn stock_lighter_symbol_liquidations() {
    on_stock_thread("stock-lighter", || async {
        let mut core = ccxt_pro::pro::lighter::LighterCore::new(Some(Value::from_json(&json!({
            "enableRateLimit": true,
        }))));
        core.load_markets(&[]).await;
        // The subscription snapshot already carries recent liquidation prints.
        let batch = tokio::time::timeout(
            Duration::from_secs(120),
            core.watch_liquidations(
                Value::from("ETH/USDC:USDC"),
                &[Value::Null, Value::Null, Value::from_json(&json!({}))],
            ),
        )
        .await
        .expect("no Lighter liquidation snapshot within two minutes");
        let rows = rows(&batch);
        println!("lighter rows={}", rows.len());
        for row in rows.iter().take(3) {
            println!("lighter {row}");
            assert_eq!(row["info"]["type"], "liquidation");
        }
        assert!(!rows.is_empty());
    });
}
