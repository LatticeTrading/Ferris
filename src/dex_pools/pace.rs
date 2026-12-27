//! How fast one source may be asked.

use std::time::Duration;

use parking_lot::Mutex;
use tokio::time::Instant;

/// So many requests at once, and after that one in every so long.
#[derive(Debug, Clone, Copy)]
pub(super) struct Rate {
    pub burst: u32,
    pub every: Duration,
}

impl Rate {
    /// How far ahead requests may be paid for and one more still goes.
    fn credit(self) -> Duration {
        self.every * (self.burst - 1)
    }
}

/// Holds requests back until the rate has room for them.
pub(super) struct Pace {
    rate: Rate,
    /// When all requests so far are paid for, at one in every `rate.every`.
    paid: Mutex<Option<Instant>>,
}

impl Pace {
    pub fn new(rate: Rate) -> Self {
        Self {
            rate,
            paid: Mutex::default(),
        }
    }

    /// Waits until a request may go, and counts it.
    pub async fn turn(&self) {
        while let Err(until) = self.claim() {
            tokio::time::sleep_until(until).await;
        }
    }

    /// Counts a request, or says when to try again.
    fn claim(&self) -> Result<(), Instant> {
        let mut paid = self.paid.lock();
        let now = Instant::now();
        let from = paid.map_or(now, |paid| paid.max(now));
        let ahead = from - now;
        if ahead > self.rate.credit() {
            return Err(now + (ahead - self.rate.credit()));
        }
        *paid = Some(from + self.rate.every);
        Ok(())
    }

    /// The source refused a request: nobody asks it for `wait`, and then no
    /// faster than it gives new room.
    pub fn pause(&self, wait: Duration) {
        *self.paid.lock() = Some(Instant::now() + wait + self.rate.credit());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_few_go_at_once_and_a_refusal_stops_everybody() {
        let pace = Pace::new(Rate {
            burst: 3,
            every: Duration::from_secs(10),
        });
        let start = Instant::now();
        let mut at = Vec::new();
        for _ in 0..5 {
            pace.turn().await;
            at.push(start.elapsed().as_secs());
        }
        assert_eq!(at, [0, 0, 0, 10, 20]);
        pace.pause(Duration::from_secs(60));
        for _ in 0..2 {
            pace.turn().await;
            at.push(start.elapsed().as_secs());
        }
        assert_eq!(at[5..], [80, 90]);
    }
}
