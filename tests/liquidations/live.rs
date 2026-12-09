//! Opt-in checks of the `liquidations` channel against the real venues, through
//! Ferris's own shared owners. Run with
//! `cargo test --test liquidations live -- --ignored --nocapture`.

use std::time::Duration;

use ferris_market_data_backend::{
    config::Config,
    exchanges::ccxt::CcxtService,
    models::{ForcedTradeKind, Liquidation},
    orderbook::AmountUnit,
    realtime::{RealtimeChannel, RealtimeService, RealtimeTopic, RealtimeUpdate, ALL_MARKETS},
};
use serde_json::json;

fn assert_row(row: &Liquidation, exchange: &str) {
    println!("{exchange} {}", serde_json::to_string(row).unwrap());
    assert_eq!(row.exchange, exchange);
    assert_eq!(row.kind, ForcedTradeKind::Liquidation);
    let price = row.price.expect("a liquidation order has a price");
    assert!(price > 0.0 && row.amount > 0.0);
    assert!(row.timestamp.is_some());
    match (row.side.as_deref(), row.position_side.as_deref()) {
        (Some("sell"), Some("long")) | (Some("buy"), Some("short")) => {}
        other => panic!("inconsistent sides {other:?}"),
    }
    if let Some(market_id) = &row.market_id {
        assert!(market_id.contains(&row.exchange_market_id));
        assert!(row.symbol.is_some());
        // Linear USD-M / USDT contracts are base quantities with a notional.
        assert_eq!(row.amount_unit, AmountUnit::Base);
        let notional = row.notional.expect("a base quantity has a notional");
        assert!((notional - row.amount * price).abs() <= notional * 1e-9);
    } else {
        assert_eq!(row.amount_unit, AmountUnit::Unknown);
        assert_eq!(row.notional, None);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "talks to the real venues"]
async fn live_binance_and_bybit_liquidations_arrive_through_the_shared_owners() {
    let ccxt = CcxtService::start(&Config::from_env().unwrap()).unwrap();
    let realtime = RealtimeService::new(ccxt.clone());
    let topic = |exchange: &str, symbol: &str| RealtimeTopic {
        exchange: exchange.into(),
        symbol: symbol.into(),
        params: json!({}),
    };

    // Binance: one all-market subscription; a second viewer shares it.
    let mut binance = realtime
        .subscribe(RealtimeChannel::Liquidations, topic("binance", ALL_MARKETS))
        .await
        .unwrap();
    let mut seen = 0;
    let mut identified = 0;
    while seen < 5 {
        match tokio::time::timeout(Duration::from_secs(300), binance.receiver.recv())
            .await
            .expect("no Binance liquidation within five minutes")
            .unwrap()
        {
            RealtimeUpdate::Liquidations(batch) => {
                assert_eq!(batch.snapshot, seen == 0 && batch.rows.is_empty());
                for row in &batch.rows {
                    assert_row(row, "binance");
                    identified += usize::from(row.market_id.is_some());
                    seen += 1;
                }
            }
            RealtimeUpdate::Error(error) => panic!("binance source error: {error}"),
            _ => panic!("a liquidations viewer received another channel's update"),
        }
    }
    assert!(
        identified > 0,
        "no Binance row resolved to a catalog market"
    );
    let mut late = realtime
        .subscribe(RealtimeChannel::Liquidations, topic("binance", ALL_MARKETS))
        .await
        .unwrap();
    let RealtimeUpdate::Liquidations(snapshot) = late.receiver.recv().await.unwrap() else {
        panic!("a late joiner starts with the retained rows");
    };
    assert!(snapshot.snapshot);
    assert!(
        snapshot.rows.len() >= seen,
        "{} retained",
        snapshot.rows.len()
    );
    drop((binance, late));

    // Bybit: per-market topics on the shared linear connection. Liquid
    // markets are subscribed together and the first row from any passes.
    let symbols = [
        "BTC", "ETH", "SOL", "XRP", "DOGE", "HYPE", "SUI", "ADA", "BNB", "1000PEPE",
    ];
    let mut feeds = Vec::new();
    for symbol in symbols {
        feeds.push(
            realtime
                .subscribe(
                    RealtimeChannel::Liquidations,
                    topic("bybit", &format!("{symbol}/USDT:USDT")),
                )
                .await
                .unwrap(),
        );
    }
    let row = tokio::time::timeout(Duration::from_secs(900), async {
        loop {
            for feed in &mut feeds {
                match tokio::time::timeout(Duration::from_millis(50), feed.receiver.recv()).await {
                    Ok(Ok(RealtimeUpdate::Liquidations(batch))) if !batch.rows.is_empty() => {
                        return batch.rows[0].clone()
                    }
                    Ok(Ok(RealtimeUpdate::Error(error))) => panic!("bybit source error: {error}"),
                    _ => {}
                }
            }
        }
    })
    .await
    .expect("no Bybit liquidation on ten liquid markets within fifteen minutes");
    assert_row(&row, "bybit");
    assert!(row.market_id.is_some());
    assert_eq!(
        serde_json::to_value(&row).unwrap()["priceType"],
        "bankruptcy"
    );

    drop(feeds);
    realtime.shutdown().await.unwrap();
    ccxt.shutdown().await.unwrap();
}
