use super::*;
use tokio::net::TcpListener;

struct Idle;
impl Session<()> for Idle {
    fn reconcile(&mut self, _: Vec<Arc<Feed<()>>>) -> Result<Option<String>, String> {
        Ok(None)
    }
    fn message(&mut self, _: &str) -> Result<(), String> {
        Ok(())
    }
}

/// A session against a loopback peer that accepts and then either answers
/// Pings, as any WebSocket stack does while it is read, or is never read again.
async fn idle_session(
    keepalive: Option<(Duration, String)>,
    answers: bool,
) -> JoinHandle<Result<(), String>> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());
    let (accepted, ready) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        let _ = accepted.send(());
        while answers && socket.next().await.is_some() {}
        std::future::pending::<()>().await;
    });
    let task = tokio::spawn(async move {
        let changed = Arc::new(Notify::new());
        let (feed, _receiver) = new_feed("topic".into(), (), changed.clone());
        let control = Mutex::new(Control {
            accepting: true,
            feeds: HashMap::from([("topic".into(), feed)]),
        });
        session(&url, Idle, keepalive, &control, &changed).await
    });
    ready.await.unwrap();
    task
}

/// Move the clock while nothing is in flight, then let the sockets catch up.
async fn skip(time: Duration) {
    tokio::time::sleep(Duration::from_millis(100)).await;
    tokio::time::pause();
    tokio::time::advance(time).await;
    tokio::time::resume();
    tokio::time::sleep(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn pongs_alone_keep_a_quiet_socket_and_their_absence_replaces_it() {
    let quiet = idle_session(None, true).await;
    let dead = idle_session(None, false).await;
    skip(PING_EVERY).await;
    assert!(!dead.is_finished());
    skip(PING_EVERY).await;
    let error = dead.await.unwrap().unwrap_err();
    assert!(error.contains("silent"), "{error}");
    for _ in 0..6 {
        skip(PING_EVERY).await;
    }
    assert!(!quiet.is_finished());
    quiet.abort();
}

#[tokio::test]
async fn a_text_keepalive_the_venue_ignores_is_not_a_dead_peer() {
    let keepalive = Some((Duration::from_secs(10), "ping".into()));
    let ignoring = idle_session(keepalive.clone(), true).await;
    let dead = idle_session(keepalive, false).await;
    for _ in 0..3 {
        assert!(!dead.is_finished());
        skip(Duration::from_secs(10)).await;
    }
    assert!(dead.await.unwrap().is_err());
    for _ in 0..3 {
        skip(Duration::from_secs(10)).await;
    }
    assert!(!ignoring.is_finished());
    ignoring.abort();
}
