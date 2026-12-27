//! Binance: the one all-market topic, through the feed viewers share.

use std::time::Duration;

use serde_json::json;
use tokio::{sync::broadcast::error::RecvError, time::Instant};

use super::{
    pause_after,
    store::{rows, Event, Sink},
};
use crate::realtime::{
    RealtimeChannel, RealtimeReceiver, RealtimeService, RealtimeTopic, RealtimeUpdate, ALL_MARKETS,
};

pub(super) const SOURCE: &str = "binance";
/// The feed reports a dead connection within 30 seconds. Until this has passed
/// without such a report, a quiet moment is not known to be one.
const PROVEN_AFTER: Duration = Duration::from_secs(45);
/// Binance publishes several a minute. None for this long is a connection that
/// is there but silent, not a market without liquidations.
const SILENCE: Duration = Duration::from_secs(900);

pub(super) async fn run(realtime: RealtimeService, sink: Sink) {
    let mut failures = 0;
    loop {
        let topic = RealtimeTopic {
            exchange: "binance".into(),
            symbol: ALL_MARKETS.into(),
            params: json!({}),
        };
        let subscribed = realtime.subscribe(RealtimeChannel::Liquidations, topic);
        match subscribed.await {
            Ok(mut subscription) => {
                failures = 0;
                if !read(&mut subscription.receiver, &sink).await {
                    return;
                }
            }
            Err(error) => {
                tracing::warn!(%error, exchange = SOURCE, "liquidations could not be read");
                failures += 1;
            }
        }
        // The feed ends with the server. Until then it is worth another try.
        tokio::time::sleep(pause_after(failures)).await;
    }
}

/// Reads until the feed ends; false once the recorder has stopped.
///
/// The connection is only known to be there when something arrives: Binance
/// does not confirm the subscription to Ferris. From then on it counts as read
/// until the feed reports trouble.
pub(super) async fn read(receiver: &mut RealtimeReceiver, sink: &Sink) -> bool {
    let mut is_up = false;
    let mut last = Instant::now();
    loop {
        let update = tokio::time::timeout(PROVEN_AFTER, receiver.recv()).await;
        let sent = match update {
            Ok(Ok(RealtimeUpdate::Liquidations(batch))) => {
                // A snapshot repeats rows from before, for viewers that join.
                if !batch.snapshot {
                    is_up = true;
                    last = Instant::now();
                }
                sink.send(Event::Rows(rows(&batch.rows)))
            }
            Ok(Ok(RealtimeUpdate::Error(_) | RealtimeUpdate::LiquidationsDropped(_)))
            | Ok(Err(RecvError::Lagged(_))) => {
                is_up = false;
                sink.send(Event::Down(SOURCE))
            }
            Ok(Ok(_)) => true,
            Ok(Err(RecvError::Closed)) => return sink.send(Event::Down(SOURCE)),
            Err(_) if is_up && last.elapsed() >= SILENCE => {
                is_up = false;
                sink.send(Event::Down(SOURCE))
            }
            Err(_) => true,
        };
        if !sent || (is_up && !sink.send(Event::Up(SOURCE))) {
            return false;
        }
    }
}
