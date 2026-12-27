//! One client's `orderbook` topic sent as changes (`"mode":"delta"` on its
//! subscribe command): the first frame is the whole book, each later one what
//! differs from the frame before it.
//!
//! The frame is made when it is written, not when the book is published. Until
//! then the newest book waits in the client's queue, one place whatever comes
//! in, so a client on a slow link is behind by what is on the wire and never by
//! a backlog of books it no longer needs: it gets fewer books, each as new as
//! its link allows. The writer lets a book wait while the client has yet to
//! receive what was written before ([`super::mailbox`]). What it holds is the
//! last one really written, which is what the next is told against.
//!
//! Each frame carries its `revision`, and a delta the `previousRevision` it
//! applies to. The connection is ordered and reliable, so they only ever
//! disagree for a client that did not see the topic from its first frame.

use std::sync::Arc;

use parking_lot::Mutex;
use tracing::warn;

use super::orderbook_view;
use crate::{
    models::CcxtOrderBook,
    orderbook::{BookAmountMode, BookChanges},
    realtime::EncodedPayloads,
};

/// A book as published, with its publication's shared encodings.
type Published = (Arc<CcxtOrderBook>, Arc<EncodedPayloads>);

/// The forwarder's end: puts each new book in the queue, or in place of the one
/// that waits there.
pub(super) struct BookUpdates {
    topic: Arc<Topic>,
    waiting: Option<Arc<WaitingBook>>,
}

/// A place in the client's queue: the newest book of its topic, until it is
/// written.
pub(super) struct WaitingBook {
    topic: Arc<Topic>,
    newest: Mutex<Option<Published>>,
}

struct Topic {
    json: String,
    levels: usize,
    mode: BookAmountMode,
    /// Touched by the client's writer alone.
    sent: Mutex<Sent>,
}

/// What the client holds.
#[derive(Default)]
struct Sent {
    book: Option<Arc<CcxtOrderBook>>,
    revision: u64,
}

impl BookUpdates {
    pub(super) fn new(topic_json: String, levels: usize, mode: BookAmountMode) -> Self {
        Self {
            topic: Arc::new(Topic {
                json: topic_json,
                levels,
                mode,
                sent: Mutex::default(),
            }),
            waiting: None,
        }
    }

    /// Takes in a new book: it replaces the one still waiting, else `send` puts
    /// it in the queue and says whether it could.
    pub(super) fn offer(
        &mut self,
        book: Arc<CcxtOrderBook>,
        encoded: Arc<EncodedPayloads>,
        send: impl FnOnce(Arc<WaitingBook>) -> bool,
    ) -> bool {
        let published = (book, encoded);
        if let Some(waiting) = &self.waiting {
            let mut newest = waiting.newest.lock();
            if newest.is_some() {
                *newest = Some(published);
                return true;
            }
        }
        let waiting = Arc::new(WaitingBook {
            topic: Arc::clone(&self.topic),
            newest: Mutex::new(Some(published)),
        });
        self.waiting = Some(Arc::clone(&waiting));
        send(waiting)
    }

    /// Takes back the book that waits, if one does: what follows on the topic
    /// (an upstream error, its end) says it is no longer to be trusted, and
    /// must not be followed by it.
    pub(super) fn withdraw(&mut self) {
        if let Some(waiting) = self.waiting.take() {
            waiting.newest.lock().take();
        }
    }
}

impl Drop for BookUpdates {
    fn drop(&mut self) {
        self.withdraw();
    }
}

impl WaitingBook {
    /// The frame that brings the client from the book it holds to the newest.
    /// `None` when nothing waits any more, or it cannot be serialized.
    pub(super) fn frame(&self) -> Option<String> {
        let (book, encoded) = self.newest.lock().take()?;
        let topic = &*self.topic;
        let mut sent = topic.sent.lock();
        let changes = sent.book.as_ref().and_then(|base| {
            encoded.changes_or_encode((topic.levels, topic.mode), base, || {
                json(&BookChanges::between(base, &book, topic.levels)?)
            })
        });
        let revision = sent.revision + 1;
        let frame = match changes {
            Some(data) => format!(
                r#"{{"type":"orderbook","topic":{},"mode":"delta","previousRevision":{},"revision":{revision},"data":{data}}}"#,
                topic.json, sent.revision
            ),
            None => {
                let view = orderbook_view(&book, topic.levels);
                let depth = view.asks.len().max(view.bids.len());
                let data = encoded.get_or_encode((depth, topic.mode), || json(&view))?;
                format!(
                    r#"{{"type":"orderbook","topic":{},"mode":"snapshot","revision":{revision},"data":{data}}}"#,
                    topic.json
                )
            }
        };
        *sent = Sent {
            book: Some(book),
            revision,
        };
        Some(frame)
    }
}

fn json(data: &impl serde::Serialize) -> Option<String> {
    serde_json::to_string(data)
        .inspect_err(|error| warn!(%error, "failed to serialize an order book"))
        .ok()
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use super::*;

    fn book(best: f64, amount: f64) -> Arc<CcxtOrderBook> {
        Arc::new(CcxtOrderBook {
            bids: vec![(best, amount), (90.0, 1.0), (89.0, 1.0)],
            asks: vec![(110.0, 1.0), (111.0, 1.0)],
            timestamp: Some(amount as u64),
            ..Default::default()
        })
    }

    /// Offers `book`; the place it took in the queue, if it needed one.
    fn offer(updates: &mut BookUpdates, book: Arc<CcxtOrderBook>) -> Option<Arc<WaitingBook>> {
        let mut place = None;
        assert!(updates.offer(book, Arc::default(), |waiting| {
            place = Some(waiting);
            true
        }));
        place
    }

    fn written(place: Option<Arc<WaitingBook>>) -> Value {
        serde_json::from_str(&place.expect("a place in the queue").frame().unwrap()).unwrap()
    }

    fn updates() -> BookUpdates {
        BookUpdates::new(r#"{"symbol":"BTC"}"#.into(), 200, BookAmountMode::Native)
    }

    #[test]
    fn the_first_book_is_whole_and_the_next_only_what_changed() {
        let mut updates = updates();
        let first = written(offer(&mut updates, book(100.0, 1.0)));
        assert_eq!(first["mode"], "snapshot");
        assert_eq!(first["revision"], 1);
        assert_eq!(first["topic"], json!({"symbol": "BTC"}));
        assert_eq!(first.get("previousRevision"), None);
        assert_eq!(first["data"]["bids"].as_array().unwrap().len(), 3);
        assert_eq!(first["data"]["amountUnit"], "unknown");

        let second = written(offer(&mut updates, book(100.0, 2.0)));
        assert_eq!(
            second,
            json!({"type": "orderbook", "topic": {"symbol": "BTC"}, "mode": "delta",
                "previousRevision": 1, "revision": 2,
                "data": {"asks": [], "bids": [[100.0, 2.0]], "timestamp": 2}})
        );
    }

    #[test]
    fn a_book_that_waits_gives_way_to_a_newer_one_told_against_what_was_sent() {
        let mut updates = updates();
        written(offer(&mut updates, book(100.0, 1.0)));
        let place = offer(&mut updates, book(101.0, 5.0));
        assert!(offer(&mut updates, book(102.0, 6.0)).is_none());
        assert!(offer(&mut updates, book(103.0, 7.0)).is_none());
        // Neither 101 nor 102 was ever sent, so nothing takes them back.
        assert_eq!(
            written(place)["data"],
            json!({"asks": [], "bids": [[103.0, 7.0], [100.0, 0.0]], "timestamp": 7})
        );
        // Written: the next book needs a place of its own.
        let next = written(offer(&mut updates, book(103.0, 8.0)));
        assert_eq!(next["previousRevision"], 2);
        assert_eq!(next["data"]["bids"], json!([[103.0, 8.0]]));
    }

    #[test]
    fn a_book_that_waits_is_not_sent_once_the_topic_failed_or_ended() {
        let mut updates = updates();
        written(offer(&mut updates, book(100.0, 1.0)));
        let before = offer(&mut updates, book(100.0, 2.0)).unwrap();
        updates.withdraw();
        assert!(before.frame().is_none());
        // The next is told against the last one sent.
        let after = written(offer(&mut updates, book(100.0, 3.0)));
        assert_eq!(after["previousRevision"], 1);
        assert_eq!(after["data"]["bids"], json!([[100.0, 3.0]]));

        let last = offer(&mut updates, book(100.0, 4.0)).unwrap();
        drop(updates);
        assert!(last.frame().is_none());
    }

    #[test]
    fn a_book_changes_cannot_tell_is_sent_whole_and_the_changes_go_on_from_it() {
        let mut updates = updates();
        written(offer(&mut updates, book(100.0, 1.0)));
        let twice = Arc::new(CcxtOrderBook {
            bids: vec![(100.0, 1.0), (100.0, 2.0)],
            ..Default::default()
        });
        for _ in 0..2 {
            let whole = written(offer(&mut updates, Arc::clone(&twice)));
            assert_eq!(whole["mode"], "snapshot");
            assert_eq!(whole["data"]["bids"], json!([[100.0, 1.0], [100.0, 2.0]]));
        }
        assert_eq!(
            written(offer(&mut updates, book(100.0, 1.0)))["revision"],
            4
        );
        let delta = written(offer(&mut updates, book(100.0, 2.0)));
        assert_eq!(
            (&delta["mode"], &delta["previousRevision"]),
            (&json!("delta"), &json!(4))
        );
    }

    #[test]
    fn clients_that_hold_the_same_book_share_one_encoding() {
        let (first, second) = (book(100.0, 1.0), book(100.0, 2.0));
        let (mut a, mut b, mut late) = (updates(), updates(), updates());
        for updates in [&mut a, &mut b] {
            written(offer(updates, Arc::clone(&first)));
        }
        let stale = book(95.0, 9.0);
        written(offer(&mut late, stale));
        let encoded = Arc::new(EncodedPayloads::default());
        let mut frames = Vec::new();
        for updates in [&mut a, &mut b, &mut late] {
            updates.offer(Arc::clone(&second), Arc::clone(&encoded), |waiting| {
                frames.push(waiting.frame().unwrap());
                true
            });
        }
        assert_eq!(frames[0], frames[1]);
        // One that holds another book is told its own changes, not theirs.
        let late: Value = serde_json::from_str(&frames[2]).unwrap();
        assert_eq!(late["data"]["bids"], json!([[100.0, 2.0], [95.0, 0.0]]));
        let shared = encoded.changes_or_encode((200, BookAmountMode::Native), &first, || {
            panic!("encoded a second time")
        });
        assert!(frames[0].contains(&*shared.unwrap()));
    }
}
