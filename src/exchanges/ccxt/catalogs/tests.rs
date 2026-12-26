use serde_json::json;
use tokio::time::advance;

use super::*;
use crate::exchanges::ccxt::live::tests::provider_config;

const SCOPE: CatalogScope = CatalogScope::Default;
/// Every venue but Hyperliquid.
const TTL: Duration = Duration::from_secs(30);

fn catalogs() -> Catalogs<&'static str> {
    Catalogs::new(Venue::Lighter, provider_config(Venue::Lighter))
}

fn received() -> Result<Received, ExchangeError> {
    let market = json!({
        "id": "0", "symbol": "M/USDC:USDC", "base": "M", "quote": "USDC", "settle": "USDC",
        "type": "swap", "spot": false, "swap": true, "future": false, "option": false,
        "active": true, "contract": true, "linear": true, "inverse": false,
        "precision": {}, "limits": {}, "info": {}
    });
    let market = ccxt::types::Market::from_value(ccxt::Value::from_json(&market));
    Ok(Received {
        provider: Provider::new(Venue::Lighter, SCOPE, &provider_config(Venue::Lighter)),
        catalog: Catalog::from_markets(Venue::Lighter, vec![market], 4).unwrap(),
        at: Instant::now(),
        timestamp: 1_000,
    })
}

fn outage() -> Result<Received, ExchangeError> {
    Err(ExchangeError::UpstreamRequest("outage".into()))
}

/// End the load under way with `result` in place of whatever its task brings.
fn end(
    catalogs: &mut Catalogs<&'static str>,
    result: Result<Received, ExchangeError>,
) -> (Vec<&'static str>, Option<ExchangeError>) {
    assert_eq!(catalogs.loads.len(), 1, "no single load to end");
    catalogs.loads = JoinSet::new();
    catalogs.settle((SCOPE, result))
}

fn loaded() -> Catalogs<&'static str> {
    let mut catalogs = catalogs();
    catalogs.park(SCOPE, "first");
    assert_eq!(end(&mut catalogs, received()).0, ["first"]);
    catalogs
}

fn generation(catalogs: &mut Catalogs<&'static str>) -> Option<u64> {
    catalogs
        .usable(SCOPE)
        .map(|loaded| loaded.snapshot.generation)
}

#[tokio::test(start_paused = true)]
async fn an_expired_copy_is_served_while_one_reload_runs() {
    let mut catalogs = loaded();
    advance(TTL - Duration::from_secs(1)).await;
    assert_eq!(generation(&mut catalogs), Some(1));
    assert_eq!(catalogs.loads.len(), 0, "a fresh copy was reloaded");

    advance(Duration::from_secs(1)).await;
    for _ in 0..20 {
        assert_eq!(generation(&mut catalogs), Some(1));
    }
    let (waiting, error) = end(&mut catalogs, received());
    assert!(waiting.is_empty() && error.is_none());
    assert_eq!(generation(&mut catalogs), Some(2));
    assert_eq!(catalogs.loads.len(), 0);
}

#[tokio::test(start_paused = true)]
async fn an_idle_venue_is_not_reloaded() {
    let catalogs = loaded();
    advance(MAX_AGE * 3).await;
    assert!(catalogs.loaded(SCOPE).is_some(), "live feeds use any copy");
    assert_eq!(catalogs.loads.len(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_failed_reload_keeps_the_copy_and_its_receipt_and_backs_off() {
    let mut catalogs = loaded();
    let first = Arc::clone(&catalogs.loaded(SCOPE).unwrap().snapshot);
    advance(TTL).await;
    for pause in [5, 10, 20, 40, 80, 160, 300, 300] {
        assert_eq!(generation(&mut catalogs), Some(1));
        assert!(end(&mut catalogs, outage()).1.is_some());
        advance(Duration::from_secs(pause - 1)).await;
        assert_eq!(generation(&mut catalogs), Some(1));
        assert_eq!(catalogs.loads.len(), 0, "asked again within {pause} s");
        advance(Duration::from_secs(1)).await;
    }
    let kept = Arc::clone(&catalogs.usable(SCOPE).unwrap().snapshot);
    assert!(Arc::ptr_eq(&kept, &first));
    assert_eq!(kept.received_at, first.received_at);

    // Recovery ends the pauses: the next failure starts from the shortest.
    end(&mut catalogs, received());
    advance(TTL).await;
    assert_eq!(generation(&mut catalogs), Some(2));
    end(&mut catalogs, outage());
    advance(Duration::from_secs(5)).await;
    assert_eq!(generation(&mut catalogs), Some(2));
    assert_eq!(catalogs.loads.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_copy_that_is_too_old_waits_for_the_venue() {
    let mut catalogs = loaded();
    advance(MAX_AGE - Duration::from_secs(1)).await;
    assert_eq!(generation(&mut catalogs), Some(1));
    end(&mut catalogs, outage());
    advance(Duration::from_secs(1)).await;
    assert_eq!(generation(&mut catalogs), None);

    // Whoever waits shares one load, does not sit out the pause, and gets the
    // venue's own error rather than the old copy.
    catalogs.park(SCOPE, "a");
    catalogs.park(SCOPE, "b");
    let (waiting, error) = end(&mut catalogs, outage());
    assert_eq!(waiting, ["a", "b"]);
    assert!(matches!(error, Some(ExchangeError::UpstreamRequest(_))));
    assert_eq!(generation(&mut catalogs), None);

    catalogs.park(SCOPE, "c");
    let (waiting, error) = end(&mut catalogs, received());
    assert_eq!(waiting, ["c"]);
    assert!(error.is_none());
    assert_eq!(generation(&mut catalogs), Some(2));
}

#[tokio::test(start_paused = true)]
async fn a_copy_is_as_old_as_its_receipt_however_late_it_is_taken_in() {
    let mut catalogs = catalogs();
    catalogs.park(SCOPE, "first");
    let arrived = received();
    advance(TTL).await;
    end(&mut catalogs, arrived);
    let snapshot = &catalogs.loaded(SCOPE).unwrap().snapshot;
    assert_eq!(snapshot.received_at.elapsed(), TTL);
    assert_eq!(snapshot.timestamp, 1_000);
    assert_eq!(generation(&mut catalogs), Some(1));
    assert_eq!(catalogs.loads.len(), 1, "already expired on arrival");
}
