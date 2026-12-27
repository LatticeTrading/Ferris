//! Measurement (ignored by default) against the real public venues: cold catalog loads and
//! time from subscribe to the first order book.
use std::time::{Duration, Instant};

use ferris_market_data_backend::{
    config::Config,
    exchanges::ccxt::{CatalogScope, CcxtService, Venue},
    realtime::{RealtimeChannel, RealtimeService, RealtimeTopic, RealtimeUpdate},
};
use serde_json::json;

async fn first_book(realtime: &RealtimeService, exchange: &str, symbol: &str) -> String {
    let started = Instant::now();
    let subscription = tokio::time::timeout(
        Duration::from_secs(60),
        realtime.subscribe(
            RealtimeChannel::OrderBook,
            RealtimeTopic {
                exchange: exchange.into(),
                symbol: symbol.into(),
                params: json!({}),
            },
        ),
    )
    .await;
    let mut subscription = match subscription {
        Ok(Ok(subscription)) => subscription,
        Ok(Err(error)) => return format!("subscribe failed: {error}"),
        Err(_) => return "subscribe timed out".into(),
    };
    let acked = started.elapsed();
    let first = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match subscription.receiver.recv().await {
                Ok(RealtimeUpdate::OrderBook(_)) => return Ok(started.elapsed()),
                Ok(RealtimeUpdate::Error(error)) => return Err(error.to_string()),
                Ok(_) => {}
                Err(error) => return Err(error.to_string()),
            }
        }
    })
    .await;
    std::mem::forget(subscription);
    match first {
        Ok(Ok(first)) => format!(
            "ack_ms={:.0} first_book_ms={:.0}",
            acked.as_secs_f64() * 1e3,
            first.as_secs_f64() * 1e3
        ),
        Ok(Err(error)) => format!("ack_ms={:.0} error={error}", acked.as_secs_f64() * 1e3),
        Err(_) => format!("ack_ms={:.0} no book in 30s", acked.as_secs_f64() * 1e3),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "talks to the real venues"]
async fn live_cold() {
    let config = Config::from_env().unwrap();
    let service = CcxtService::start(&config).unwrap();
    let loads = Venue::ALL.map(|venue| {
        let service = service.clone();
        tokio::spawn(async move {
            let started = Instant::now();
            let result = tokio::time::timeout(
                Duration::from_secs(90),
                service.catalog(venue, CatalogScope::Default),
            )
            .await;
            let cold = started.elapsed();
            let outcome = match result {
                Ok(Ok(snapshot)) => format!("markets={}", snapshot.catalog.entries().len()),
                Ok(Err(error)) => format!(
                    "error={}",
                    error.to_string().chars().take(90).collect::<String>()
                ),
                Err(_) => "timeout".into(),
            };
            let started = Instant::now();
            let _ = tokio::time::timeout(
                Duration::from_secs(90),
                service.catalog(venue, CatalogScope::Default),
            )
            .await;
            println!(
                "CATALOG venue={} cold_ms={:.0} warm_ms={:.2} {outcome}",
                venue.public_id(),
                cold.as_secs_f64() * 1e3,
                started.elapsed().as_secs_f64() * 1e3
            );
        })
    });
    for load in loads {
        load.await.unwrap();
    }
    let realtime = RealtimeService::new(service.clone());
    for (exchange, symbols) in [
        (
            "hyperliquid",
            ["BTC/USDC:USDC", "ETH/USDC:USDC", "SOL/USDC:USDC"],
        ),
        ("bybit", ["BTC/USDT:USDT", "ETH/USDT:USDT", "SOL/USDT:USDT"]),
        (
            "binance",
            ["BTC/USDT:USDT", "ETH/USDT:USDT", "SOL/USDT:USDT"],
        ),
    ] {
        for symbol in symbols {
            println!(
                "BOOK {exchange} {symbol} {}",
                first_book(&realtime, exchange, symbol).await
            );
        }
    }
    let started = Instant::now();
    let _ = tokio::time::timeout(Duration::from_secs(20), service.shutdown()).await;
    println!("SHUTDOWN ms={:.0}", started.elapsed().as_secs_f64() * 1e3);
}
