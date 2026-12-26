use super::*;
use crate::models::{FetchOhlcvParams, FetchOrderBookParams, FetchTradesParams};
use serde_json::{json, Value};

/// Whether the second request joins the first while it is pending.
fn shares(first: (CatalogScope, SnapshotRequest), second: (CatalogScope, SnapshotRequest)) -> bool {
    let flights = Flights::default();
    let mut started = 0;
    let _pending = [first, second].map(|(scope, request)| {
        flights.join(scope, request, |_, reply, _| {
            started += 1;
            async move {
                let _reply = reply;
                std::future::pending().await
            }
        })
    });
    started == 1
}

fn candles() -> FetchOhlcvParams {
    FetchOhlcvParams {
        symbol: "BTCUSDT".into(),
        timeframe: Some("1m".into()),
        since: Some(1),
        limit: Some(10),
        params: json!({"price": "mark", "until": 5}),
    }
}

fn shares_candles(change: impl FnOnce(&mut FetchOhlcvParams)) -> bool {
    let mut changed = candles();
    change(&mut changed);
    shares(
        (CatalogScope::Linear, SnapshotRequest::Ohlcv(candles())),
        (CatalogScope::Linear, SnapshotRequest::Ohlcv(changed)),
    )
}

fn shares_params(first: Value, second: Value) -> bool {
    let request = |params| {
        SnapshotRequest::Book(FetchOrderBookParams {
            symbol: "BTCUSDT".into(),
            limit: None,
            params,
        })
    };
    shares(
        (CatalogScope::Linear, request(first)),
        (CatalogScope::Linear, request(second)),
    )
}

#[test]
fn equal_requests_share() {
    assert!(shares_candles(|_| {}));
}

#[test]
fn symbol_separates() {
    assert!(!shares_candles(|request| request.symbol = "ETHUSDT".into()));
    // Case is part of the identity: Lighter's kPEPE is not KPEPE.
    assert!(!shares_candles(|request| request.symbol = "btcusdt".into()));
}

#[test]
fn timeframe_separates() {
    assert!(!shares_candles(
        |request| request.timeframe = Some("1M".into())
    ));
    assert!(!shares_candles(|request| request.timeframe = None));
}

#[test]
fn since_separates() {
    assert!(!shares_candles(|request| request.since = Some(2)));
    assert!(!shares_candles(|request| request.since = None));
}

#[test]
fn limit_separates() {
    assert!(!shares_candles(|request| request.limit = Some(11)));
    assert!(!shares_candles(|request| request.limit = None));
}

#[test]
fn scope_separates() {
    assert!(!shares(
        (CatalogScope::Linear, SnapshotRequest::Ohlcv(candles())),
        (CatalogScope::Inverse, SnapshotRequest::Ohlcv(candles())),
    ));
}

#[test]
fn operation_separates() {
    let trades = SnapshotRequest::Trades(FetchTradesParams {
        symbol: "BTCUSDT".into(),
        since: None,
        limit: None,
        params: Value::Null,
    });
    let candles = SnapshotRequest::Ohlcv(FetchOhlcvParams {
        symbol: "BTCUSDT".into(),
        timeframe: None,
        since: None,
        limit: None,
        params: Value::Null,
    });
    let book = SnapshotRequest::Book(FetchOrderBookParams {
        symbol: "BTCUSDT".into(),
        limit: None,
        params: Value::Null,
    });
    for (first, second) in [(&trades, &candles), (&candles, &book), (&book, &trades)] {
        assert!(!shares(
            (CatalogScope::Linear, first.clone()),
            (CatalogScope::Linear, second.clone()),
        ));
    }
}

#[test]
fn params_separate_by_content_but_not_key_order() {
    assert!(shares_params(
        json!({"a": 1, "b": 2}),
        json!({"b": 2, "a": 1})
    ));
    assert!(shares_params(
        json!({"a": {"x": 1, "y": [1, 2]}, "b": 2}),
        json!({"b": 2, "a": {"y": [1, 2], "x": 1}})
    ));
    for other in [
        json!({"a": 1, "b": 3}),
        json!({"a": 1, "b": "2"}),
        json!({"a": 1, "c": 2}),
        json!({"a": 2, "b": 1}),
        json!({"a": 1}),
        json!({"a": 1, "b": 2, "c": null}),
        Value::Null,
    ] {
        assert!(
            !shares_params(json!({"a": 1, "b": 2}), other.clone()),
            "{other}"
        );
    }
    assert!(!shares_params(json!({"a": [1, 2]}), json!({"a": [2, 1]})));
}

/// When a request that waited `queued` seconds and is always refused goes out,
/// in seconds after its turn came.
async fn refused_calls(queued: u64) -> Vec<u64> {
    let mut reply = None;
    let _waiter = Flights::default().join(
        CatalogScope::Linear,
        SnapshotRequest::Ohlcv(candles()),
        |_, sender, response| {
            reply = Some(sender);
            async { response.await.unwrap() }
        },
    );
    tokio::time::sleep(Duration::from_secs(queued)).await;
    let started = Instant::now();
    let mut calls = Vec::new();
    let pauses = [1, 2].map(Duration::from_secs);
    let result = reply
        .unwrap()
        .run(Duration::MAX, &pauses, tokio::time::sleep, async || {
            calls.push(started.elapsed().as_secs());
            Err(ExchangeError::UpstreamRateLimited("refused".into()))
        })
        .await;
    assert!(matches!(result, Err(ExchangeError::UpstreamRateLimited(_))));
    calls
}

#[tokio::test(start_paused = true)]
async fn a_refused_call_is_repeated_once_per_pause() {
    assert_eq!(refused_calls(0).await, [0, 1, 3]);
}

#[tokio::test(start_paused = true)]
async fn an_old_request_is_not_repeated() {
    assert_eq!(refused_calls(7).await, [0, 1]);
    assert_eq!(refused_calls(8).await, [0]);
}
