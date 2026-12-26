use serde_json::json;

use super::*;
use crate::{exchanges::ccxt::live::tests::catalog::provider_config, models::FetchOrderBookParams};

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

fn book(symbol: &str) -> Command {
    Command::Snapshot {
        scope: CatalogScope::Linear,
        request: SnapshotRequest::Book(FetchOrderBookParams {
            symbol: symbol.into(),
            limit: None,
            params: json!({}),
        }),
        reply: oneshot::channel().0,
    }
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
    assert!(!state.needs_load(&book("BTCUSDT"), TTL, at + MAX_CATALOG_AGE - second));
    assert!(state.needs_load(&book("BTCUSDT"), TTL, at + MAX_CATALOG_AGE));
}

#[test]
fn an_unknown_symbol_starts_at_most_one_early_refresh_per_ttl() {
    let at = Instant::now();
    let mut state = loaded(at);
    let after = |seconds| at + Duration::from_secs(seconds);
    assert!(!state.awaits_listing(&book("BTCUSDT"), TTL, after(60)));
    assert!(!state.awaits_listing(&book("NEWUSDT"), TTL, after(29)));
    assert!(state.awaits_listing(&book("NEWUSDT"), TTL, after(30)));

    // That refresh succeeded without listing the symbol.
    state.loaded.as_mut().unwrap().at = after(31);
    state.refresh_at = Some(after(331));
    assert!(!state.awaits_listing(&book("NEWUSDT"), TTL, after(200)));
    assert!(state.awaits_listing(&book("NEWUSDT"), TTL, after(330)));

    // A failed refresh is not repeated before its retry time.
    state.failure = Some(RefreshFailure {
        count: 1,
        error: ExchangeError::UpstreamRequest("down".into()),
    });
    state.refresh_at = Some(after(700));
    assert!(!state.awaits_listing(&book("NEWUSDT"), TTL, after(699)));
    assert!(state.awaits_listing(&book("NEWUSDT"), TTL, after(700)));
}
