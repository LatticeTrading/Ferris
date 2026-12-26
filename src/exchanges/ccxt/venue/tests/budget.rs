//! Per-venue upstream connection budget of the shared live hub. Nothing
//! listens at these loopback URLs: an owner holds its budget from the moment
//! it is admitted, whether or not its connection is up.

use std::time::Duration;

use tokio::time::timeout;

use super::liquidations::{contract, Fixture};
use crate::{
    exchanges::ccxt::{
        live::{owner_budget, LiveHub, LINGER},
        Venue,
    },
    realtime::RealtimeChannel,
};

/// A venue fixture with its own URL and its own market, so that its feed is
/// neither the same connection nor the same feed as another fixture's.
fn fixture(venue: Venue, name: &str) -> (Fixture, String) {
    let base = name.replace('-', "").to_ascii_uppercase();
    let symbol = format!("{base}/USDT:USDT");
    let fixture = Fixture::new(
        venue,
        &format!("ws://127.0.0.1:1/budget-{name}"),
        vec![contract(&format!("{base}USDT"), &symbol, &base, false)],
    );
    (fixture, symbol)
}

async fn open(
    hub: &LiveHub,
    (fixture, symbol): &(Fixture, String),
) -> Result<crate::realtime::RealtimeSubscription, String> {
    let prepared = fixture
        .prepare(RealtimeChannel::Trades, symbol)
        .await
        .unwrap();
    hub.subscribe(prepared)
        .await
        .map_err(|error| error.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_venue_at_its_connection_budget_is_refused_by_name_and_no_other_venue_is() {
    let hub = LiveHub::new(LINGER);
    let budget = owner_budget(Venue::Bybit);
    // One distinct Bybit URL per fixture, one more than the venue may hold.
    let bybit: Vec<(Fixture, String)> = (0..=budget)
        .map(|n| fixture(Venue::Bybit, &format!("bybit-{n}")))
        .collect();
    let mut held = Vec::new();
    for fixture in &bybit[..budget] {
        held.push(open(&hub, fixture).await.expect("within the budget"));
    }

    let Err(refused) = open(&hub, &bybit[budget]).await else {
        panic!("a connection beyond the venue's budget was admitted");
    };
    assert!(
        refused.contains(&format!(
            "bybit: live connection budget reached ({budget} upstream connections in use)"
        )),
        "{refused}"
    );
    // A viewer of a connection the venue already holds is still admitted.
    let shared = open(&hub, &bybit[0]).await.expect("an existing feed");

    // Another venue is not refused because Bybit is full.
    let binance = fixture(Venue::Binance, "binance");
    let other = open(&hub, &binance).await.expect("another venue's budget");

    // Releasing one Bybit connection makes room for the refused one.
    drop(held.pop());
    let admitted = timeout(Duration::from_secs(10), async {
        loop {
            match open(&hub, &bybit[budget]).await {
                Ok(subscription) => break subscription,
                Err(error) => {
                    assert!(
                        error.contains("bybit: live connection budget reached"),
                        "{error}"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
    })
    .await
    .expect("a released connection frees its budget");

    drop((held, shared, other, admitted));
    hub.shutdown().await.unwrap();
}
