use serde_json::json;

use super::*;
use crate::{
    exchanges::ccxt::{catalog::Catalog, live::tests::provider_config},
    models::FetchOhlcvParams,
};

/// An unprepared candle request panics in Ferris code, outside stock's own
/// panic handling, as a parser defect would.
#[tokio::test]
async fn a_panic_fails_its_own_request_and_leaves_the_pool_working() {
    let market = json!({
        "id": "BTCUSDT", "symbol": "BTC/USDT:USDT", "base": "BTC", "quote": "USDT",
        "settle": "USDT", "type": "swap", "spot": false, "swap": true, "future": false,
        "option": false, "active": true, "contract": true, "linear": true, "inverse": false,
        "precision": {}, "limits": {}, "info": {}
    });
    let market = ccxt::types::Market::from_value(ccxt::Value::from_json(&market));
    let (venue, scope) = (Venue::Bybit, CatalogScope::Linear);
    let config = provider_config(venue);
    let catalog = Arc::new(CatalogSnapshot {
        venue,
        scope,
        catalog: Catalog::from_markets(venue, vec![market], 4).unwrap(),
        timestamp: 0,
        received_at: Instant::now(),
        generation: 1,
    });
    let provider = Provider::new(venue, scope, &config);
    let pool = SnapshotPool::new(venue, &config);
    for _ in 0..WIDTH + 1 {
        let (reply, answer) = oneshot::channel();
        let request = SnapshotRequest::Ohlcv(FetchOhlcvParams {
            symbol: "BTCUSDT".into(),
            timeframe: None,
            since: None,
            limit: None,
            params: json!({}),
        });
        pool.submit(&catalog, &provider, request, reply);
        let error = answer.await.unwrap().err().unwrap();
        assert!(error.to_string().contains("panicked"), "{error}");
    }
    let state = pool.state.lock();
    assert!(state.running.is_empty() && state.pending.is_empty());
    assert!(
        state.loaded[&scope].idle.is_empty(),
        "a broken core is kept"
    );
}
