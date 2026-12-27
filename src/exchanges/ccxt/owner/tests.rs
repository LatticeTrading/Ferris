use serde_json::json;

use super::*;
use crate::{
    exchanges::ccxt::{
        flights::Outcome,
        live::tests::catalog::{config, provider_config},
    },
    models::{FetchOhlcvParams, FetchOrderBookParams},
};

const TTL: Duration = Duration::from_secs(300);

fn loaded(at: Instant) -> CatalogState {
    let market = json!({
        "id": "BTCUSDT", "symbol": "BTC/USDT:USDT", "base": "BTC", "quote": "USDT",
        "settle": "USDT", "type": "swap", "spot": false, "swap": true, "future": false,
        "option": false, "active": true, "contract": true, "linear": true, "inverse": false,
        "precision": {}, "limits": {}, "info": {}
    });
    let core = Provider::new(
        Venue::Bybit,
        CatalogScope::Linear,
        &provider_config(Venue::Bybit),
    );
    CatalogState {
        loaded: Some(LoadedCatalog {
            snapshot: Arc::new(CatalogSnapshot {
                venue: Venue::Bybit,
                scope: CatalogScope::Linear,
                catalog: Catalog::from_markets(
                    Venue::Bybit,
                    vec![ccxt::types::Market::from_value(ccxt::Value::from_json(
                        &market,
                    ))],
                    4,
                )
                .unwrap(),
                timestamp: 0,
                generation: 1,
            }),
            markets: core.market_state(),
            at,
        }),
        refresh_at: Some(at + TTL),
        ..CatalogState::default()
    }
}

/// A snapshot command and what its caller waits for.
fn snapshot(request: SnapshotRequest) -> (Command, impl Future<Output = Outcome> + Unpin) {
    let scope = CatalogScope::Linear;
    let mut command = None;
    let answer = Flights::default().join(scope, request, |request, reply, response| {
        command = Some(Command::Snapshot {
            scope,
            request,
            reply,
        });
        async { response.await.unwrap() }
    });
    (command.unwrap(), answer)
}

fn book(symbol: &str) -> (Command, impl Future<Output = Outcome> + Unpin) {
    snapshot(SnapshotRequest::Book(FetchOrderBookParams {
        symbol: symbol.into(),
        limit: None,
        params: json!({}),
    }))
}

#[test]
fn market_data_uses_a_catalog_until_its_maximum_age() {
    let at = Instant::now();
    let state = loaded(at);
    let second = Duration::from_secs(1);
    let catalog = Command::Catalog {
        scope: CatalogScope::Linear,
        observed_generation: None,
        reply: oneshot::channel().0,
    };
    assert!(!state.needs_load(&catalog, TTL, at + TTL - second));
    assert!(state.needs_load(&catalog, TTL, at + TTL));
    let (book, _) = book("BTCUSDT");
    assert!(!state.needs_load(&book, TTL, at + MAX_CATALOG_AGE - second));
    assert!(state.needs_load(&book, TTL, at + MAX_CATALOG_AGE));
}

#[test]
fn an_unknown_symbol_starts_at_most_one_early_refresh_per_ttl() {
    let at = Instant::now();
    let mut state = loaded(at);
    let after = |seconds| at + Duration::from_secs(seconds);
    let ((known, _), (unknown, _)) = (book("BTCUSDT"), book("NEWUSDT"));
    assert!(!state.awaits_listing(&known, TTL, after(60)));
    assert!(!state.awaits_listing(&unknown, TTL, after(29)));
    assert!(state.awaits_listing(&unknown, TTL, after(30)));

    // That refresh succeeded without listing the symbol.
    state.loaded.as_mut().unwrap().at = after(31);
    state.refresh_at = Some(after(331));
    assert!(!state.awaits_listing(&unknown, TTL, after(200)));
    assert!(state.awaits_listing(&unknown, TTL, after(330)));

    // A failed refresh is not repeated before its retry time.
    state.failure = Some(RefreshFailure {
        count: 1,
        error: ExchangeError::UpstreamRequest("down".into()),
    });
    state.refresh_at = Some(after(700));
    assert!(!state.awaits_listing(&unknown, TTL, after(699)));
    assert!(state.awaits_listing(&unknown, TTL, after(700)));
}

/// An unprepared candle request panics in Ferris code, outside stock's own
/// panic handling, as a parser defect would.
#[tokio::test]
async fn a_core_lost_to_a_panic_is_replaced_without_reloading_metadata() {
    use axum::{routing::get, Json, Router};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let loads = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&loads);
    let metadata = json!({"symbols": [{
        "symbol": "BTCUSDT", "pair": "BTCUSDT", "contractType": "PERPETUAL", "status": "TRADING",
        "baseAsset": "BTC", "quoteAsset": "USDT", "marginAsset": "USDT",
        "pricePrecision": 2, "quantityPrecision": 3, "filters": []
    }]});
    let exchange_info = get(move || async move {
        counted.fetch_add(1, Ordering::Relaxed);
        Json(metadata)
    });
    let depth = get(|| async {
        Json(json!({"lastUpdateId": 1, "E": 1, "T": 1, "bids": [["1", "1"]], "asks": [["2", "1"]]}))
    });
    let app = Router::new()
        .route("/fapi/v1/exchangeInfo", exchange_info)
        .route("/fapi/v1/depth", depth);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let binance_base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let config = Config {
        binance_base_url,
        request_timeout_ms: 5_000,
        ..config()
    };
    let config = ProviderConfig::new(Venue::Binance, &config).unwrap();
    let (_catalog, catalog) = mpsc::channel(1);
    let (rest_queue, rest) = mpsc::channel(1);
    let (_statistics, statistics) = mpsc::channel(1);
    let mut owner = Acquisition::new(Venue::Binance, &config, [catalog, rest, statistics]);

    let (command, _first) = book("BTCUSDT");
    assert!(owner.admit(command).is_none());
    let load = owner.loads.next().await.unwrap();
    owner.finish_load(load);
    let command = owner.rest.next().await.unwrap();
    owner.run(command).await;

    let (candle, candles) = snapshot(SnapshotRequest::Ohlcv(FetchOhlcvParams {
        symbol: "BTCUSDT".into(),
        timeframe: None,
        since: None,
        limit: None,
        params: json!({}),
    }));
    rest_queue.send(candle).await.ok().unwrap();
    let command = owner.rest.next().await.unwrap();
    assert!(owner.rest.cores.contains_key(&CatalogScope::Linear));
    owner.run(command).await;

    let (command, mut books) = book("BTCUSDT");
    rest_queue.send(command).await.ok().unwrap();
    let command = owner.rest.next().await.unwrap();
    let error = candles.await.err().unwrap();
    assert!(error.to_string().contains("panicked"), "{error}");
    assert!(owner.rest.cores.is_empty());
    let command = owner.admit(command).unwrap();
    owner.run(command).await;
    let answer = tokio::select! {
        answer = &mut books => answer,
        _ = owner.rest.next() => unreachable!("no command is queued"),
    };
    assert!(matches!(answer.as_deref(), Ok(SnapshotResponse::Book(_))));
    assert_eq!(loads.load(Ordering::Relaxed), 1);
    server.abort();
}
