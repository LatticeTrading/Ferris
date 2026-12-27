//! The perpetuals' values of [`Contexts`] as maintained statistics.

use std::{collections::HashMap, sync::Arc};

use ccxt::Value;
use serde_json::json;
use tokio::{
    sync::{broadcast, Notify},
    time::{sleep_until, Instant},
};

use crate::{
    exchanges::{
        ccxt::{
            live::CatalogWatch,
            statistics::{acquisition::Acquired, Receipt},
        },
        traits::ExchangeError,
    },
    hyperliquid::contexts::{Contexts, Lease, Snapshot, SILENCE},
    models::UnifiedMarketType,
    realtime::{
        DeliveryState, Publication, RealtimeReceiver, RealtimeSubscription, RealtimeTopic,
        RealtimeUpdate, StatisticsRowUpdate, StatisticsUpdate, ALL_MARKETS,
    },
};

use super::statistics::{observe, CONTEXTS, LIVE_FIELDS};

/// The receiver holds the demand: when it is dropped, the lease goes too.
pub(in crate::exchanges::ccxt) fn subscribe(
    contexts: &Contexts,
    catalog: Arc<CatalogWatch>,
) -> Result<RealtimeSubscription, ExchangeError> {
    let lease = contexts.watch()?;
    let (sender, receiver) = broadcast::channel(8);
    let released = Arc::new(Notify::new());
    let receiver = RealtimeReceiver::new(
        receiver,
        Arc::new(DeliveryState::default()),
        Arc::clone(&released),
    );
    tokio::spawn(forward(contexts.clone(), lease, catalog, sender, released));
    Ok(RealtimeSubscription {
        key: CONTEXTS.into(),
        topic: RealtimeTopic {
            exchange: "hyperliquid".into(),
            symbol: ALL_MARKETS.into(),
            params: json!({}),
        },
        levels_limit: 0,
        receiver,
    })
}

async fn forward(
    contexts: Contexts,
    mut lease: Lease,
    catalog: Arc<CatalogWatch>,
    sender: broadcast::Sender<Publication>,
    released: Arc<Notify>,
) {
    let mut updates = contexts.updates();
    // While something else keeps the socket open there are values already.
    updates.mark_changed();
    let mut newest: Option<Instant> = None;
    let mut trouble: Option<Arc<str>> = None;
    let mut failed = false;
    loop {
        let update = tokio::select! {
            _ = released.notified() => return,
            changed = updates.changed() => {
                if changed.is_err() {
                    return;
                }
                let Some(snapshot) = updates.borrow_and_update().clone() else {
                    continue;
                };
                if snapshot.received_at.elapsed() >= SILENCE {
                    continue;
                }
                newest = Some(snapshot.received_at);
                trouble = None;
                failed = false;
                RealtimeUpdate::Statistics(Arc::new(rows(&snapshot, &catalog)))
            }
            // A connection is replaced within seconds and the values it brought
            // last are still good, so it is no failure until they are old.
            error = lease.trouble() => {
                let Some(error) = error else {
                    return;
                };
                if newest.is_some() {
                    trouble = Some(error);
                    continue;
                }
                RealtimeUpdate::Error(error)
            }
            () = async { sleep_until(newest.expect("guarded") + SILENCE).await },
                if newest.is_some() && !failed =>
            {
                failed = true;
                RealtimeUpdate::Error(trouble.take().unwrap_or_else(|| {
                    "Hyperliquid sends no values for perpetuals".into()
                }))
            }
        };
        if sender.send(Publication::new(update)).is_err() {
            return;
        }
    }
}

/// One row per active perpetual that the catalog lists and the message has.
fn rows(snapshot: &Snapshot, catalog: &CatalogWatch) -> StatisticsUpdate {
    let catalog = catalog.load();
    let receipt = Receipt {
        at: snapshot.received_at,
        wall: snapshot.timestamp,
    };
    let mut acquired = Acquired::default();
    acquired.receipts.insert(CONTEXTS, receipt);
    let markets = catalog.catalog.entries().iter().filter_map(|entry| {
        let identity = entry.market.identity.as_ref()?;
        let listed = entry.market.active && entry.market.market_type == UnifiedMarketType::Perp;
        let context = snapshot
            .get(&identity.exchange_market_id)
            .filter(|_| listed)?;
        Some((entry, identity, context))
    });
    let (mut entries, mut values) = (Vec::new(), HashMap::new());
    for (entry, identity, context) in markets {
        let row = Value::from_json(&json!({"info": context.raw()}));
        values.insert(entry.ccxt_symbol.clone(), row);
        entries.push((entry, identity));
    }
    acquired.rows.insert(CONTEXTS, Ok(values));
    let rows = entries
        .into_iter()
        .map(|(entry, identity)| StatisticsRowUpdate {
            market_id: identity.market_id.clone(),
            fields: LIVE_FIELDS
                .iter()
                .map(|name| (*name, observe(entry, *name, &acquired).0))
                .collect(),
            received_at: snapshot.received_at,
        });
    StatisticsUpdate {
        rows: rows.collect(),
    }
}
