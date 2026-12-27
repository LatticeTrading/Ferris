//! How often an address of an exchange may be asked, shared by everything in
//! this process that asks it.
//!
//! What a user waits for goes at once ([`Budget::user`]). What nobody waits
//! for keeps an even pace and stands back while users need the limit
//! ([`Budget::background`]).

use std::{
    collections::VecDeque,
    sync::{Arc, LazyLock},
    time::Duration,
};

use parking_lot::Mutex;
use tokio::time::Instant;

/// All of Binance's `/futures/data/…` addresses: open interest, long/short
/// ratios, taker volume. They share 1,000 requests in 5 minutes, apart from
/// every other limit of Binance.
pub static BINANCE_FUTURES_DATA: LazyLock<Arc<Budget>> =
    LazyLock::new(|| Arc::new(Budget::new(1_000, Duration::from_secs(300), 40)));

/// After a refusal that doesn't say how long to wait. Doubles each time.
const PAUSE: Duration = Duration::from_secs(60);
const LONGEST_PAUSE: Duration = Duration::from_secs(3_600);
/// Binance bans for up to three days.
const LONGEST_ASKED_PAUSE: Duration = Duration::from_secs(7 * 86_400);

pub struct Budget {
    limit: usize,
    window: Duration,
    background_every: Duration,
    state: Mutex<State>,
}

struct State {
    /// Starts of the requests of the last `window`, oldest first.
    sent: VecDeque<Instant>,
    next_background: Instant,
    paused_until: Instant,
    /// In a row, without a request between them that was answered.
    refusals: u32,
}

impl Budget {
    /// `limit` requests in `window`, of which background work takes
    /// `background` a minute.
    pub fn new(limit: usize, window: Duration, background: u32) -> Self {
        let now = Instant::now();
        Self {
            limit,
            window,
            background_every: Duration::from_secs(60) / background,
            state: Mutex::new(State {
                sent: VecDeque::new(),
                next_background: now,
                paused_until: now,
                refusals: 0,
            }),
        }
    }

    /// Counts a request somebody waits for. `Err` says how long nothing may be
    /// asked: the limit is used up, or the exchange refused.
    pub fn user(&self) -> Result<(), Duration> {
        let now = Instant::now();
        self.take(now, self.limit, None)
            .map_err(|at| at.saturating_duration_since(now))
    }

    /// Waits for the turn of a request nobody waits for, and counts it. The
    /// last fifth of the limit is left to users.
    pub async fn background(&self) {
        loop {
            let now = Instant::now();
            let share = (self.limit * 4 / 5).max(1);
            match self.take(now, share, Some(self.background_every)) {
                Ok(()) => return,
                Err(at) => tokio::time::sleep_until(at).await,
            }
        }
    }

    /// `every` is the pace to keep. `Err` is the earliest moment worth another
    /// try.
    fn take(&self, now: Instant, limit: usize, every: Option<Duration>) -> Result<(), Instant> {
        let mut state = self.state.lock();
        while state
            .sent
            .front()
            .is_some_and(|sent| *sent + self.window <= now)
        {
            state.sent.pop_front();
        }
        let mut at = state.paused_until;
        if every.is_some() {
            at = at.max(state.next_background);
        }
        if state.sent.len() >= limit {
            at = at.max(state.sent[state.sent.len() - limit] + self.window);
        }
        if at > now {
            return Err(at);
        }
        state.sent.push_back(now);
        if let Some(every) = every {
            state.next_background = now + every;
        }
        Ok(())
    }

    /// The exchange refused a request for its rate: nothing is asked for as
    /// long as it said, or else for a minute and twice as long each time.
    /// Returns the wait.
    pub fn refused(&self, retry_after: Option<Duration>) -> Duration {
        let mut state = self.state.lock();
        let now = Instant::now();
        // Requests under way at a refusal are refused as well.
        if state.refusals == 0 || now >= state.paused_until {
            state.refusals += 1;
        }
        let wait = retry_after.map_or_else(
            || (PAUSE * (1 << (state.refusals - 1).min(6))).min(LONGEST_PAUSE),
            |wait| wait.clamp(Duration::from_secs(1), LONGEST_ASKED_PAUSE),
        );
        state.paused_until = state.paused_until.max(now + wait);
        wait
    }

    /// The exchange answered a request.
    pub fn answered(&self) {
        let mut state = self.state.lock();
        if Instant::now() >= state.paused_until {
            state.refusals = 0;
        }
    }
}

/// Whether an answer says that there were too many requests. Bitfinex also says
/// so with status 500, in two spellings.
pub fn is_refusal(status: u16, text: &str) -> bool {
    let says_so = || text.contains("ratelimit") || text.contains("ERR_RATE_LIMIT");
    matches!(status, 403 | 418 | 429) || (status >= 400 && says_so())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    #[tokio::test(start_paused = true)]
    async fn background_work_keeps_its_pace_and_users_go_first() {
        let budget = Budget::new(10, 60 * SECOND, 30);
        let start = Instant::now();
        for _ in 0..3 {
            budget.background().await;
        }
        assert_eq!(start.elapsed(), 4 * SECOND);
        // Users go at once, up to the whole limit.
        for _ in 0..7 {
            budget.user().unwrap();
        }
        assert_eq!(start.elapsed(), 4 * SECOND);
        assert_eq!(budget.user(), Err(56 * SECOND));
        // Eight in a minute are the background's share: it waits until the
        // users' requests are a minute old.
        budget.background().await;
        assert_eq!(start.elapsed(), 64 * SECOND);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refusal_stops_everybody_and_repeated_ones_for_longer() {
        let budget = Budget::new(100, 60 * SECOND, 60);
        budget.user().unwrap();
        assert_eq!(budget.refused(Some(7 * SECOND)), 7 * SECOND);
        assert_eq!(budget.user(), Err(7 * SECOND));
        let start = Instant::now();
        budget.background().await;
        assert_eq!(start.elapsed(), 7 * SECOND);

        assert_eq!(budget.refused(None), 120 * SECOND);
        // Of a request that was under way: the same refusal.
        assert_eq!(budget.refused(None), 120 * SECOND);
        tokio::time::advance(120 * SECOND).await;
        budget.answered();
        assert_eq!(budget.refused(None), 60 * SECOND);
    }

    #[test]
    fn bitfinex_refuses_with_status_500_too() {
        assert!(is_refusal(500, r#"["error",null,"ERR_RATE_LIMIT"]"#));
        assert!(is_refusal(500, r#"["error", 11010, "ratelimit: error"]"#));
        assert!(!is_refusal(500, r#"["error", 10020, "symbol: invalid"]"#));
    }
}
