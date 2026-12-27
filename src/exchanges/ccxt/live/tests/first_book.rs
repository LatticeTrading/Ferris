use super::{
    peer::{answering_peer, session, skip, spec, WINDOW},
    *,
};
use tokio::{net::TcpListener, time::timeout};

/// Accepts every subscription without a word and confirms every end.
fn confirm_unsubscribe(frame: &str) -> Option<String> {
    let mut data: serde_json::Value = serde_json::from_str(frame).unwrap();
    (data["method"] == "unsubscribe").then(|| {
        data.as_object_mut().unwrap().remove("id");
        json!({"channel": "subscriptionResponse", "data": data}).to_string()
    })
}

#[tokio::test]
async fn a_book_without_a_snapshot_is_subscribed_again_on_the_same_connection() {
    let (peer, mut frames) = answering_peer(confirm_unsubscribe).await;
    let mut session = session(spec(Venue::Hyperliquid, RealtimeChannel::OrderBook, &peer).await);
    let mut next = async || timeout(WINDOW, frames.recv()).await.unwrap().unwrap();
    assert_eq!(next().await, "connected");
    let first = next().await;
    assert!(first.contains(r#""method":"subscribe""#), "{first}");
    let ended = first.replace("subscribe", "unsubscribe");
    skip(Duration::from_secs(10)).await;
    // Hyperliquid refuses a second subscribe and sends no snapshot for it.
    assert_eq!(next().await, ended);
    assert_eq!(next().await, first);
    // The second miss waits twice as long.
    skip(Duration::from_secs(10)).await;
    assert!(timeout(Duration::from_millis(200), frames.recv())
        .await
        .is_err());
    skip(Duration::from_secs(10)).await;
    let third = timeout(WINDOW, frames.recv()).await.unwrap().unwrap();
    assert_eq!(third, ended);
    assert!(timeout(Duration::from_millis(50), &mut session.task)
        .await
        .is_err());
    session.task.abort();
}

#[tokio::test]
async fn a_dial_nobody_answers_ends_after_the_timeout() {
    // Accepted by the kernel, never by the application.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer = listener.local_addr().unwrap().to_string();
    let session = session(spec(Venue::Hyperliquid, RealtimeChannel::Trades, &peer).await);
    skip(DIAL_TIMEOUT - Duration::from_secs(1)).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!session.task.is_finished());
    skip(Duration::from_secs(1)).await;
    let exit = timeout(WINDOW, session.task).await.unwrap().unwrap();
    let SessionExit::Reconnect(error) = exit else {
        panic!("a dial timeout reconnects");
    };
    assert!(error.to_string().contains("dial timed out"), "{error}");
}
