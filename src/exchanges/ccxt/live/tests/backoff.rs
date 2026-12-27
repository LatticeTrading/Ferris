use super::{
    peer::{spec, WINDOW},
    *,
};
use std::sync::atomic::AtomicU32;
use tokio::{net::TcpListener, time::timeout};

#[tokio::test]
async fn newcomers_neither_shorten_the_backoff_nor_add_dials() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer = listener.local_addr().unwrap().to_string();
    let dials = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&dials);
    tokio::spawn(async move {
        while listener.accept().await.is_ok() {
            counter.fetch_add(1, Ordering::SeqCst); // and hang up
        }
    });
    let spec = spec(Venue::Hyperliquid, RealtimeChannel::Trades, &peer).await;
    let changed = Arc::new(Notify::new());
    let (feed, receiver) = new_feed(Arc::clone(&spec), Arc::clone(&changed), false);
    let control = Arc::new(Mutex::new(Control {
        accepting: true,
        linger: Duration::ZERO,
        feeds: HashMap::from([(spec.key.clone(), feed)]),
    }));
    let (stop, stopping) = watch::channel(false);
    let worker = tokio::spawn({
        let changed = Arc::clone(&changed);
        async move { run_url(&spec.url, None, control, changed, stop, stopping).await }
    });
    // Dials are due at 0, 0.5 and 1.5 seconds.
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(1) {
        changed.notify_one();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(dials.load(Ordering::SeqCst), 2);
    // The last viewer leaving ends the wait at once.
    drop(receiver);
    timeout(WINDOW, worker).await.unwrap().unwrap();
    assert_eq!(dials.load(Ordering::SeqCst), 2);
}

#[test]
fn only_a_session_that_worked_starts_the_backoff_over() {
    let seconds = Duration::from_secs;
    assert!(
        !was_healthy(seconds(10), None),
        "dialled but delivered nothing"
    );
    assert!(!was_healthy(seconds(10), Some(seconds(4))));
    assert!(was_healthy(seconds(10), Some(seconds(5))));
    // A market without prints is healthy without data.
    assert!(was_healthy(seconds(31), None));
}
