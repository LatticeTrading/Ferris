//! Whether what was written to a client has reached it.
//!
//! A frame that is written is not one that is seen: the kernel and any proxy on
//! the way take in seconds, on a slow link minutes, of frames before the socket
//! refuses more. A client that has everything answers a ping within its round
//! trip, so the writer sends one behind the books it writes, and while the
//! oldest is unanswered for longer than that, more books would only wait.
//!
//! A client whose pings are never answered is taken to keep up: nothing is
//! known of it.

use std::{collections::VecDeque, time::Duration};

use axum::extract::ws::Message;
use parking_lot::Mutex;
use tokio::{sync::Notify, time::Instant};

/// Pings go out at most this often: each costs a read for its answer, and a
/// backlog is told from one a second old.
const PROBE_INTERVAL: Duration = Duration::from_millis(500);
/// How long an answer may take: twice the client's best round trip, within
/// these. The upper bound holds for a client whose every answer was slow.
const LEAST_WAIT: Duration = Duration::from_secs(1);
const MOST_WAIT: Duration = Duration::from_secs(3);

#[derive(Default)]
pub(super) struct Drain {
    probes: Mutex<Probes>,
    answered: Notify,
}

#[derive(Default)]
struct Probes {
    last: u64,
    /// By number, oldest first, with when each was written.
    unanswered: VecDeque<(u64, Instant)>,
    written: Option<Instant>,
    /// The client's best round trip.
    best: Option<Duration>,
}

impl Drain {
    /// A ping to write behind what was just written, when it is time for one.
    pub(super) fn probe(&self) -> Option<Message> {
        let mut probes = self.probes.lock();
        let now = Instant::now();
        if probes
            .written
            .is_some_and(|written| now < written + PROBE_INTERVAL)
        {
            return None;
        }
        // One nobody answers says nothing a second one would.
        if probes.best.is_none() && !probes.unanswered.is_empty() {
            return None;
        }
        probes.last += 1;
        let number = probes.last;
        probes.written = Some(now);
        probes.unanswered.push_back((number, now));
        Some(Message::Ping(number.to_be_bytes().to_vec()))
    }

    /// The client answered a ping, and so every one before it.
    pub(super) fn pong(&self, payload: &[u8]) {
        let Ok(number) = payload.try_into().map(u64::from_be_bytes) else {
            return;
        };
        {
            let mut probes = self.probes.lock();
            let probes = &mut *probes;
            while let Some((_, written)) = probes
                .unanswered
                .pop_front_if(|(oldest, _)| *oldest <= number)
            {
                let took = written.elapsed();
                probes.best = Some(probes.best.map_or(took, |best| best.min(took)));
            }
        }
        self.answered.notify_one();
    }

    /// Whether the client still lacks what was written a while ago.
    pub(super) fn behind(&self) -> bool {
        let probes = self.probes.lock();
        let (Some(best), Some((_, oldest))) = (probes.best, probes.unanswered.front()) else {
            return false;
        };
        oldest.elapsed() > (best * 2).clamp(LEAST_WAIT, MOST_WAIT)
    }

    /// Waits for an answer.
    pub(super) async fn answered(&self) {
        self.answered.notified().await;
    }
}

#[cfg(test)]
mod tests {
    use tokio::time::advance;

    use super::*;

    fn payload(message: Option<Message>) -> Vec<u8> {
        match message {
            Some(Message::Ping(payload)) => payload,
            other => panic!("expected a ping, not {other:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_is_behind_while_an_old_ping_is_unanswered() {
        let drain = Drain::default();
        let first = payload(drain.probe());
        advance(Duration::from_millis(100)).await;
        drain.pong(&first);
        // Too soon for another, then one that takes its time.
        assert!(drain.probe().is_none());
        advance(Duration::from_millis(400)).await;
        let slow = payload(drain.probe());
        advance(Duration::from_millis(900)).await;
        let next = payload(drain.probe());
        assert!(!drain.behind());
        advance(Duration::from_millis(200)).await;
        assert!(drain.behind());
        // The next is young enough; and an answer covers the ones before it.
        drain.pong(&slow);
        assert!(!drain.behind());
        advance(Duration::from_secs(2)).await;
        assert!(drain.behind());
        drain.pong(&next);
        assert!(!drain.behind());
    }

    #[tokio::test(start_paused = true)]
    async fn a_long_round_trip_is_not_a_backlog() {
        let drain = Drain::default();
        let first = payload(drain.probe());
        advance(Duration::from_millis(1_200)).await;
        drain.pong(&first);
        drain.probe().expect("a ping");
        advance(Duration::from_millis(1_500)).await;
        assert!(!drain.behind());
        advance(Duration::from_millis(1_000)).await;
        assert!(drain.behind());
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_never_answers_is_not_held_and_not_pinged_on() {
        let drain = Drain::default();
        drain.probe().expect("a ping");
        advance(Duration::from_secs(60)).await;
        assert!(!drain.behind());
        assert!(drain.probe().is_none());
        // Answers to nothing change nothing.
        drain.pong(b"");
        drain.pong(b"a client's own words");
        assert!(!drain.behind());
    }
}
