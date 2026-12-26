use super::{
    peer::{session, silent_peer, skip, spec, WINDOW},
    *,
};
use tokio::time::timeout;

#[tokio::test]
async fn silence_ends_a_session_that_carries_a_book() {
    let (peer, mut frames) = silent_peer().await;
    let book = session(spec(Venue::Extended, RealtimeChannel::OrderBook, &peer).await);
    timeout(WINDOW, frames.recv()).await.unwrap().unwrap();
    skip(BOOK_SILENCE - Duration::from_secs(5)).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!book.task.is_finished());
    skip(Duration::from_secs(5)).await;
    let exit = timeout(WINDOW, book.task).await.unwrap().unwrap();
    assert!(matches!(exit, SessionExit::Silent(_)));
}

#[test]
fn a_quiet_book_is_reconnected_ever_more_rarely_and_a_real_stall_is_not() {
    let mut limit = BOOK_SILENCE;
    let mut waits = Vec::new();
    for _ in 0..5 {
        waits.push(limit.as_secs());
        // Nothing but the initial snapshot came: it lived just over its limit.
        limit = next_silence(limit, limit + Duration::from_secs(1));
    }
    assert_eq!(waits, [75, 150, 300, 600, 600]);
    // A connection that delivered for hours before it froze starts over.
    assert_eq!(
        next_silence(limit, Duration::from_secs(7_200)),
        BOOK_SILENCE
    );
}
