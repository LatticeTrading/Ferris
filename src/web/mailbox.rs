//! Order books on their way to one client, and the writer that sends them.
//!
//! A client that keeps up receives every whole book. For one that is behind, a
//! newer book replaces the topic's waiting one, so it gets fewer books, each as
//! new as its link allows, and never a backlog of books it no longer needs. A
//! topic sent as changes ([`super::book_updates`]) holds its newest book alone,
//! whatever the client's pace.
//!
//! A frame that is written is not one that is seen: the kernel and any proxy on
//! the way take in seconds, on a slow link minutes, of frames before the socket
//! refuses more. Progress is therefore measured with WebSocket pings behind the
//! frames. A client that never answered one is not paced: its books are bounded
//! like the outgoing queue.

use std::{collections::VecDeque, sync::Arc, time::Duration};

use axum::extract::ws::Message;
use futures_util::{Sink, SinkExt};
use tokio::{
    sync::{mpsc::Receiver, Notify},
    time::Instant,
};
use tracing::warn;

use super::{book_updates::WaitingBook, CLIENT_OUTGOING_QUEUE_CAPACITY};

/// Frames already queued for one client are written with a single flush.
const CLIENT_WRITE_BATCH: usize = 64;
/// Pause between flushes to one client while it is busy. Nagle is off for
/// client sockets, so every flush is a packet: a busy client's burst leaves in
/// one segment at most this much later, an idle client's frame immediately.
const CLIENT_FLUSH_INTERVAL: Duration = Duration::from_millis(1);
/// A client is behind while more than this many bytes are unconfirmed and pings
/// take `CLIENT_BOOK_DELAY` longer than the best round trip seen. Without the
/// second condition a distant client on a fast link, which always has much data
/// in flight, would lose books.
/// Measured at 256 kbps and 200 ms: 64 KB keeps books 2 s old, 32 KB 1 s, and
/// 16 KB no longer fills the link.
const CLIENT_BOOK_WINDOW: u64 = 32 * 1024;
const CLIENT_BOOK_DELAY: Duration = Duration::from_millis(250);
/// However little is unconfirmed, a client is also behind while a ping has
/// waited for twice the best round trip, within these: on a very slow link the
/// window alone would be many seconds of books.
const CLIENT_LEAST_LAG: Duration = Duration::from_secs(1);
const CLIENT_MOST_LAG: Duration = Duration::from_secs(3);
/// Longest round trip credited to distance rather than to a backlog.
const CLIENT_MAX_ROUND_TRIP: Duration = Duration::from_secs(1);
/// Pings measure what the client has read: at most one per this many bytes and,
/// while answers are prompt, per this interval. Each costs a packet both ways:
/// four per second and client added 18% CPU for 200 healthy clients. One that
/// nobody answers says nothing a second one would, so none follows it.
const CLIENT_PING_BYTES: u64 = 4 * 1024;
const CLIENT_PING_INTERVAL: Duration = Duration::from_secs(1);
/// A client that answered pings before and then stays silent this long is dead.
pub(super) const CLIENT_PONG_TIMEOUT: Duration = Duration::from_secs(60);

pub(super) enum BookFrame {
    /// Encoded when the book was published.
    Whole(String),
    /// Made when it is written, from the book the client holds by then.
    Changes(Arc<WaitingBook>),
}

#[derive(Default)]
pub(super) struct BookMailbox {
    state: parking_lot::Mutex<BookState>,
    ready: Notify,
}

#[derive(Default)]
struct BookState {
    /// In sending order. A replaced book keeps its topic's turn.
    pending: VecDeque<PendingBook>,
    /// Pings start with the first book, so other clients never see one.
    has_books: bool,
    written: u64,
    confirmed: u64,
    /// Outstanding pings: bytes written before each, and when it was written.
    pings: VecDeque<(u64, Instant)>,
    last_ping: Option<(u64, Instant)>,
    last_pong: Option<Instant>,
    best_round_trip: Option<Duration>,
    /// The latest answered ping was late.
    answered_late: bool,
}

struct PendingBook {
    topic: Arc<str>,
    frame: BookFrame,
    since: Instant,
}

impl BookMailbox {
    /// False when the client must be closed.
    pub(super) fn push(&self, topic: &Arc<str>, frame: BookFrame) -> bool {
        let now = Instant::now();
        {
            let mut state = self.state.lock();
            state.has_books = true;
            if state.last_pong.is_none() && state.pending.len() >= CLIENT_OUTGOING_QUEUE_CAPACITY {
                warn!("closing websocket client: outgoing queue is full");
                return false;
            }
            let waiting = state
                .newest_only(now)
                .then(|| state.pending.iter().position(|book| book.topic == *topic))
                .flatten();
            if let Some(turn) = waiting {
                state.pending[turn].frame = frame;
                let mut index = 0;
                state.pending.retain(|book| {
                    index += 1;
                    index <= turn + 1 || book.topic != *topic
                });
            } else {
                state.pending.push_back(PendingBook {
                    topic: topic.clone(),
                    frame,
                    since: now,
                });
            }
        }
        self.ready.notify_one();
        true
    }

    /// Forget a topic's waiting books: it ended, or its source failed.
    pub(super) fn discard(&self, topic: &str) {
        self.state
            .lock()
            .pending
            .retain(|book| &*book.topic != topic);
    }

    /// The next frame to write: queued ones first, then a book. The lock spans
    /// both looks, so a book never overtakes the `subscribed` or error queued
    /// before it.
    fn next_frame(&self, outgoing: &mut Receiver<Message>) -> Option<Message> {
        loop {
            let book = {
                let mut state = self.state.lock();
                match outgoing.try_recv() {
                    Ok(message) => return Some(message),
                    Err(_) => state.take()?,
                }
            };
            let frame = match book {
                BookFrame::Whole(frame) => Some(frame),
                // Outside the lock: telling two deep books apart takes a while.
                // There is none if the topic failed or ended meanwhile.
                BookFrame::Changes(waiting) => waiting.frame(),
            };
            if let Some(frame) = frame {
                return Some(Message::Text(frame));
            }
        }
    }

    /// Account for a frame about to be written; returns the ping to write after it.
    fn note_written(&self, bytes: usize) -> Option<Message> {
        let mut state = self.state.lock();
        state.written += bytes as u64;
        let now = Instant::now();
        let due = state.has_books
            && (state.last_pong.is_some() || state.pings.is_empty())
            && state.last_ping.is_none_or(|(written, at)| {
                state.written - written >= CLIENT_PING_BYTES
                    && (state.answered_late || now - at >= CLIENT_PING_INTERVAL)
            });
        if !due {
            return None;
        }
        let ping = (state.written, now);
        state.last_ping = Some(ping);
        state.pings.push_back(ping);
        Some(Message::Ping(state.written.to_be_bytes().to_vec()))
    }

    /// A pong confirms its ping and all earlier ones; an unsolicited one nothing.
    pub(super) fn confirm(&self, payload: &[u8]) {
        let Ok(written) = <[u8; 8]>::try_from(payload).map(u64::from_be_bytes) else {
            return;
        };
        let mut state = self.state.lock();
        let Some(index) = state.pings.iter().position(|ping| ping.0 == written) else {
            return;
        };
        let now = Instant::now();
        let round_trip = now - state.pings[index].1;
        state.pings.drain(..=index);
        state.confirmed = written;
        state.last_pong = Some(now);
        state.best_round_trip = Some(
            state
                .best_round_trip
                .map_or(round_trip, |best| best.min(round_trip)),
        );
        state.answered_late = state.is_late(round_trip);
        drop(state);
        self.ready.notify_one();
    }

    pub(super) fn is_dead(&self) -> bool {
        let state = self.state.lock();
        let (Some((_, pinged)), Some(answered)) = (state.pings.front(), state.last_pong) else {
            return false;
        };
        (*pinged).max(answered).elapsed() >= CLIENT_PONG_TIMEOUT
    }
}

impl BookState {
    /// The next book to write, unless the client is behind.
    fn take(&mut self) -> Option<BookFrame> {
        if self.pending.is_empty() || self.is_behind(Instant::now()) {
            return None;
        }
        self.pending.pop_front().map(|book| book.frame)
    }

    /// Never true without an outstanding ping, whose answer resumes the writer.
    fn is_behind(&self, now: Instant) -> bool {
        let (Some((_, pinged)), Some(best)) = (self.pings.front(), self.best_round_trip) else {
            return false;
        };
        let waited = now - *pinged;
        let backlog = self.written - self.confirmed > CLIENT_BOOK_WINDOW;
        backlog && (self.answered_late || self.is_late(waited))
            || waited > (best * 2).clamp(CLIENT_LEAST_LAG, CLIENT_MOST_LAG)
    }

    fn is_late(&self, round_trip: Duration) -> bool {
        self.best_round_trip
            .is_some_and(|best| round_trip > best.min(CLIENT_MAX_ROUND_TRIP) + CLIENT_BOOK_DELAY)
    }

    /// Whether a new book replaces its topic's waiting one: the client is
    /// behind, or the socket itself has stopped taking frames.
    fn newest_only(&self, now: Instant) -> bool {
        self.last_pong.is_some()
            && (self.is_behind(now)
                || self.pending.len() >= CLIENT_OUTGOING_QUEUE_CAPACITY / 2
                || self
                    .pending
                    .front()
                    .is_some_and(|book| now - book.since > CLIENT_BOOK_DELAY))
    }
}

/// Writes one client's frames until the queue closes or the socket fails.
/// Queued frames go first; books use what is left of the link.
pub(super) async fn write_client_frames<S>(
    mut socket: S,
    mut outgoing: Receiver<Message>,
    books: Arc<BookMailbox>,
) where
    S: Sink<Message> + Unpin,
{
    let mut next_flush = Instant::now();
    loop {
        let message = match books.next_frame(&mut outgoing) {
            Some(message) => message,
            None => tokio::select! {
                biased;
                message = outgoing.recv() => match message {
                    Some(message) => message,
                    None => break,
                },
                _ = books.ready.notified() => continue,
            },
        };
        if write_client_frame(&mut socket, &books, message)
            .await
            .is_err()
        {
            break;
        }
        // Flushed moments ago: this client is mid-burst. Let the rest of
        // the burst queue up instead of sending one packet per frame.
        if Instant::now() < next_flush {
            tokio::time::sleep_until(next_flush).await;
        }
        // Coalesce what is already queued into one flush (one socket
        // write). The bounded outgoing queue still closes a client that
        // cannot keep up with anything but books.
        let mut batched = 1;
        let mut failed = false;
        while batched < CLIENT_WRITE_BATCH {
            let Some(message) = books.next_frame(&mut outgoing) else {
                break;
            };
            if write_client_frame(&mut socket, &books, message)
                .await
                .is_err()
            {
                failed = true;
                break;
            }
            batched += 1;
        }
        if failed || socket.flush().await.is_err() {
            break;
        }
        next_flush = Instant::now() + CLIENT_FLUSH_INTERVAL;
    }
}

async fn write_client_frame<S>(
    socket: &mut S,
    books: &BookMailbox,
    message: Message,
) -> Result<(), S::Error>
where
    S: Sink<Message> + Unpin,
{
    let ping = match &message {
        Message::Text(text) => books.note_written(text.len()),
        _ => None,
    };
    socket.feed(message).await?;
    match ping {
        Some(ping) => socket.feed(ping).await,
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};
    use tokio::{sync::mpsc::channel, time::advance};

    use super::*;
    use crate::{models::CcxtOrderBook, orderbook::BookAmountMode, web::book_updates::BookUpdates};

    fn text(frame: &str) -> Option<Message> {
        Some(Message::Text(frame.to_string()))
    }

    fn whole(frame: &str) -> BookFrame {
        BookFrame::Whole(frame.to_string())
    }

    /// The next frame of a client with nothing but books to write.
    fn take(books: &BookMailbox) -> Option<Message> {
        books.next_frame(&mut channel(1).1)
    }

    /// A mailbox whose client answered its first ping.
    fn answered() -> BookMailbox {
        let books = BookMailbox::default();
        assert!(books.push(&Arc::from("warm-up"), whole("first")));
        assert_eq!(take(&books), text("first"));
        let Some(Message::Ping(ping)) = books.note_written(5) else {
            panic!("the first book is followed by a ping");
        };
        books.confirm(&ping);
        books
    }

    /// A mailbox whose client then fell behind, and the ping whose answer
    /// releases it.
    async fn behind() -> (BookMailbox, Vec<u8>) {
        let books = answered();
        advance(CLIENT_PING_INTERVAL).await;
        let Some(Message::Ping(ping)) = books.note_written(CLIENT_BOOK_WINDOW as usize + 1) else {
            panic!("a ping follows the written bytes");
        };
        advance(CLIENT_BOOK_DELAY + Duration::from_millis(1)).await;
        (books, ping)
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_client_that_is_behind_skips_to_the_newest_book() {
        let (books, ping) = behind().await;
        let (btc, eth) = (Arc::from("btc"), Arc::from("eth"));
        for (topic, frame) in [(&btc, "b1"), (&eth, "e1"), (&btc, "b2"), (&btc, "b3")] {
            assert!(books.push(topic, whole(frame)));
        }
        assert_eq!(take(&books), None);

        // The replaced book keeps its topic's turn.
        books.confirm(&ping);
        assert_eq!(take(&books), text("b3"));
        assert_eq!(take(&books), text("e1"));

        // Caught up: a burst on one topic is delivered whole.
        for frame in ["b4", "b5", "b6"] {
            assert!(books.push(&btc, whole(frame)));
        }
        for frame in ["b4", "b5", "b6"] {
            assert_eq!(take(&books), text(frame));
        }
        assert_eq!(take(&books), None);
    }

    #[tokio::test(start_paused = true)]
    async fn much_data_in_flight_does_not_make_a_distant_client_slow() {
        let books = BookMailbox::default();
        let topic = Arc::from("btc");
        let round_trip = Duration::from_millis(700);
        assert!(books.push(&topic, whole("first")));
        assert!(take(&books).is_some());
        for _ in 0..3 {
            let Some(Message::Ping(ping)) = books.note_written(4 * CLIENT_BOOK_WINDOW as usize)
            else {
                panic!("a ping follows the written bytes");
            };
            advance(round_trip).await;
            assert!(books.push(&topic, whole("next")));
            assert_eq!(take(&books), text("next"));
            books.confirm(&ping);
            advance(CLIENT_PING_INTERVAL).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_very_slow_link_holds_books_though_little_was_written() {
        let books = answered();
        let topic = Arc::from("btc");
        advance(CLIENT_PING_INTERVAL).await;
        let Some(Message::Ping(ping)) = books.note_written(CLIENT_PING_BYTES as usize) else {
            panic!("a ping follows the written bytes");
        };
        advance(CLIENT_LEAST_LAG).await;
        assert!(books.push(&topic, whole("in time")));
        assert_eq!(take(&books), text("in time"));
        advance(Duration::from_millis(1)).await;
        assert!(books.push(&topic, whole("old")));
        assert_eq!(take(&books), None);
        assert!(books.push(&topic, whole("newest")));
        books.confirm(&ping);
        assert_eq!(take(&books), text("newest"));
        assert_eq!(take(&books), None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_topic_sent_as_changes_tells_a_client_that_was_behind_the_newest_book() {
        let (books, ping) = behind().await;
        let key = Arc::from("btc");
        let mut updates = BookUpdates::new("{}".into(), 200, BookAmountMode::Native);
        let offer = |updates: &mut BookUpdates, bid: f64| {
            let book = CcxtOrderBook {
                bids: vec![(bid, 1.0), (1.0, 1.0)],
                ..Default::default()
            };
            assert!(updates.offer(Arc::new(book), Arc::default(), |waiting| {
                books.push(&key, BookFrame::Changes(waiting))
            }));
        };
        let bids = || match take(&books) {
            Some(Message::Text(frame)) => {
                let mut frame: Value = serde_json::from_str(&frame).unwrap();
                Some((frame["mode"].take(), frame["data"]["bids"].take()))
            }
            _ => None,
        };
        offer(&mut updates, 100.0);
        offer(&mut updates, 101.0);
        assert_eq!(bids(), None);
        books.confirm(&ping);
        let first = (json!("snapshot"), json!([[101.0, 1.0], [1.0, 1.0]]));
        assert_eq!(bids(), Some(first));
        // One that keeps up holds a single book too, told against the last sent.
        offer(&mut updates, 102.0);
        offer(&mut updates, 103.0);
        let next = (json!("delta"), json!([[103.0, 1.0], [101.0, 0.0]]));
        assert_eq!(bids(), Some(next));
        assert_eq!(bids(), None);
        // A book taken back leaves an empty place, which is passed over.
        offer(&mut updates, 104.0);
        updates.withdraw();
        assert!(books.push(&Arc::from("eth"), whole("eth")));
        assert_eq!(take(&books), text("eth"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_socket_that_stops_taking_frames_keeps_only_the_newest_books() {
        let books = answered();
        let topic = Arc::from("btc");
        // Nothing is taken: the writer is stuck in a socket write.
        for index in 0..CLIENT_OUTGOING_QUEUE_CAPACITY * 2 {
            assert!(books.push(&topic, whole(&format!("b{index}"))));
        }
        assert!(books.state.lock().pending.len() <= CLIENT_OUTGOING_QUEUE_CAPACITY / 2);
        advance(CLIENT_BOOK_DELAY + Duration::from_millis(1)).await;
        assert!(books.push(&topic, whole("newest")));
        assert_eq!(take(&books), text("newest"));
        assert_eq!(take(&books), None);
    }

    #[tokio::test(start_paused = true)]
    async fn queued_frames_precede_books_and_an_ended_topic_leaves_none() {
        let (books, ping) = behind().await;
        let (btc, eth) = (Arc::from("btc"), Arc::from("eth"));
        let (sender, receiver) = channel(CLIENT_OUTGOING_QUEUE_CAPACITY);
        assert!(books.push(&btc, whole("before the error")));
        assert!(books.push(&eth, whole("unsubscribed")));
        for (topic, frame) in [("btc", "error"), ("eth", "unsubscribed ack")] {
            books.discard(topic);
            sender.try_send(text(frame).unwrap()).unwrap();
        }
        assert!(books.push(&btc, whole("after the error")));
        books.confirm(&ping);
        drop(sender);

        let mut written: Vec<Message> = Vec::new();
        write_client_frames(&mut written, receiver, Arc::new(books)).await;
        written.retain(|message| matches!(message, Message::Text(_)));
        assert_eq!(
            written,
            ["error", "unsubscribed ack", "after the error"].map(|frame| text(frame).unwrap())
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_never_answers_pings_keeps_the_bounded_queue() {
        let books = BookMailbox::default();
        let topic = Arc::from("btc");
        assert!(books.push(&topic, whole("first")));
        assert!(take(&books).is_some());
        assert!(books
            .note_written(10 * CLIENT_BOOK_WINDOW as usize)
            .is_some());
        // Not an answer to any ping of ours.
        books.confirm(b"");
        books.confirm(&[0; 8]);
        advance(10 * CLIENT_PONG_TIMEOUT).await;
        assert!(!books.is_dead());
        assert!(books
            .note_written(10 * CLIENT_BOOK_WINDOW as usize)
            .is_none());

        // Every book is delivered, none is held back or replaced.
        for index in 0..CLIENT_OUTGOING_QUEUE_CAPACITY {
            assert!(books.push(&topic, whole(&index.to_string())));
        }
        assert!(!books.push(&topic, whole("one too many")));
        for index in 0..CLIENT_OUTGOING_QUEUE_CAPACITY {
            assert_eq!(take(&books), text(&index.to_string()));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_stops_answering_is_dead_only_with_a_ping_outstanding() {
        let (books, ping) = behind().await;
        advance(CLIENT_PONG_TIMEOUT - Duration::from_secs(1)).await;
        assert!(!books.is_dead());
        advance(Duration::from_secs(1)).await;
        assert!(books.is_dead());

        books.confirm(&ping);
        advance(10 * CLIENT_PONG_TIMEOUT).await;
        assert!(!books.is_dead(), "an idle client owes no answer");
    }
}
