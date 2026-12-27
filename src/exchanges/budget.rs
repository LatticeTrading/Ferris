//! How often an address of an exchange may be asked, shared by everything in
//! this process that asks it.
//!
//! What a user waits for goes at once ([`Budget::user`]). What nobody waits
//! for keeps an even pace and stands back while users need the limit
//! ([`Budget::background`]).

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, LazyLock},
    time::Duration,
};

use parking_lot::Mutex;
use tokio::time::Instant;

use crate::proxy_cache::now_ms;

/// All of Binance's `/futures/data/…` addresses: open interest, long/short
/// ratios, taker volume. They share 1,000 requests in 5 minutes, apart from
/// every other limit of Binance.
pub static BINANCE_FUTURES_DATA: LazyLock<Arc<Budget>> =
    LazyLock::new(|| Arc::new(Budget::new(1_000, Duration::from_secs(300), 40)));

/// Lighter's REST: 60 requests a minute for an address, whatever they are for.
/// Charts and books, market history, the census and the notices take their turns
/// here, each beside a pace of its own. One for each `base_url`, of which only
/// tests have more than one.
pub fn lighter(base_url: &str) -> Arc<Budget> {
    static LIGHTER: LazyLock<Mutex<HashMap<String, Arc<Budget>>>> = LazyLock::new(Mutex::default);
    let mut budgets = LIGHTER.lock();
    let budget = budgets
        .entry(base_url.trim_end_matches('/').into())
        .or_insert_with(|| Arc::new(Budget::new(60, Duration::from_secs(60), 60)));
    budget.clone()
}

/// After a refusal that doesn't say how long to wait. Doubles each time.
const PAUSE: Duration = Duration::from_secs(60);
const LONGEST_PAUSE: Duration = Duration::from_secs(3_600);
/// Binance bans for up to three days.
const LONGEST_ASKED_PAUSE: Duration = Duration::from_secs(7 * 86_400);

#[derive(Debug)]
pub struct Budget {
    limit: usize,
    window: Duration,
    background_every: Duration,
    state: Mutex<State>,
}

#[derive(Debug)]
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

    /// [`Self::user`] for a request that rather comes late than not at all: it
    /// waits, but no longer than `patience`.
    pub async fn user_within(&self, patience: Duration) -> Result<(), Duration> {
        let end = Instant::now() + patience;
        loop {
            match self.user() {
                Err(wait) if Instant::now() + wait <= end => tokio::time::sleep(wait).await,
                done => return done,
            }
        }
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

/// After a ban that doesn't say how long it is: Binance's shortest.
const BAN: Duration = Duration::from_secs(120);

/// Whether an exchange shut this server's address out. Whoever asks it without
/// a viewer waits until that is over: asking on makes it longer, for viewers
/// too.
#[derive(Default)]
pub struct Ban {
    state: Mutex<BanState>,
}

#[derive(Default)]
struct BanState {
    until: Option<Instant>,
    /// Bans less than an hour apart.
    count: u32,
}

impl Ban {
    /// When it ends, while there is one.
    pub fn until(&self) -> Option<Instant> {
        let until = self.state.lock().until;
        until.filter(|until| *until > Instant::now())
    }

    pub async fn over(&self) {
        while let Some(until) = self.until() {
            tokio::time::sleep_until(until).await;
        }
    }

    /// The exchange answered with a ban. It lasts as long as it said, or else
    /// two minutes and twice as long each time, up to an hour.
    pub fn banned(&self, retry_after: Option<Duration>) {
        let now = Instant::now();
        let mut state = self.state.lock();
        let is_on = state.until.is_some_and(|until| until > now);
        if !is_on {
            let is_new = state
                .until
                .is_none_or(|until| now >= until + Duration::from_secs(3_600));
            state.count = if is_new { 1 } else { state.count + 1 };
        }
        let wait = match retry_after {
            Some(wait) => wait.clamp(Duration::from_secs(1), LONGEST_ASKED_PAUSE),
            // Of a request that was under way: the same ban.
            None if is_on => return,
            None => (BAN * (1 << (state.count - 1).min(6))).min(LONGEST_PAUSE),
        };
        state.until = state.until.max(Some(now + wait));
    }
}

/// What an error's text says about the rate.
#[derive(Debug, PartialEq)]
pub(crate) struct Refusal {
    /// The address is shut out, not just too fast.
    pub is_ban: bool,
    pub retry_after: Option<Duration>,
}

/// `None` if the exchange did not refuse the request for its rate. A failed
/// part of an answer is only a message; stock CCXT puts the kind of error in
/// it, Binance the end of a ban.
pub(crate) fn refusal(message: &str) -> Option<Refusal> {
    const BANS: [&str; 3] = ["[DDoSProtection]", "HTTP 418", "banned until"];
    const REFUSALS: [&str; 4] = [
        "[RateLimitExceeded]",
        "HTTP 429",
        "rate limited",
        "refused for its rate",
    ];
    let has = |signs: &[&str]| signs.iter().any(|sign| message.contains(sign));
    let is_ban = has(&BANS);
    if !is_ban && !has(&REFUSALS) {
        return None;
    }
    let number = |before: &str| -> Option<u64> {
        let rest = message.split_once(before)?.1;
        let end = rest.find(|c: char| !c.is_ascii_digit());
        rest[..end.unwrap_or(rest.len())].parse().ok()
    };
    let retry_after = number("retry after ").map(Duration::from_secs);
    let until = || number("banned until ").map(|ms| ms.saturating_sub(now_ms()));
    Some(Refusal {
        is_ban,
        retry_after: retry_after.or_else(|| until().map(Duration::from_millis)),
    })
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
    async fn a_ban_lasts_as_long_as_it_says_or_longer_each_time() {
        let ban = Ban::default();
        let left = |ban: &Ban| ban.until().map(|until| until - Instant::now());
        assert_eq!(left(&ban), None);
        for minutes in [2, 4, 8, 16, 32, 60, 60] {
            ban.banned(None);
            // Of a request that was under way.
            ban.banned(None);
            assert_eq!(left(&ban), Some(60 * minutes * SECOND));
            ban.over().await;
            assert_eq!(left(&ban), None);
        }
        ban.banned(Some(500 * SECOND));
        assert_eq!(left(&ban), Some(500 * SECOND));
        tokio::time::advance(4_100 * SECOND).await;
        ban.banned(None);
        assert_eq!(left(&ban), Some(120 * SECOND));
    }

    #[test]
    fn an_error_says_whether_it_is_a_ban_and_for_how_long() {
        let seconds = |message: &str| {
            let refusal = refusal(message)?;
            Some((
                refusal.is_ban,
                refusal.retry_after.map(|wait| wait.as_secs()),
            ))
        };
        assert_eq!(seconds("binance: [ExchangeNotAvailable] HTTP 502: "), None);
        assert_eq!(
            seconds("nado: [RateLimitExceeded] nado 429 Too Many Requests; retry after 7s"),
            Some((false, Some(7)))
        );
        assert_eq!(
            seconds("binance: [DDoSProtection] binance 418 I'm a teapot; retry after 300s"),
            Some((true, Some(300)))
        );
        let until = now_ms() + 90_500;
        let banned = format!(
            "binance: [RateLimitExceeded] {{\"code\":-1003,\"msg\":\"Way too many requests; \
             IP(1.2.3.4) banned until {until}. Please use the websocket\"}}"
        );
        let (is_ban, wait) = seconds(&banned).unwrap();
        assert!(is_ban && (88..=90).contains(&wait.unwrap()));
        assert_eq!(seconds("Phoenix returned HTTP 418"), Some((true, None)));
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

    #[tokio::test(start_paused = true)]
    async fn everything_that_asks_lighter_shares_60_requests_a_minute() {
        let (charts, census) = (
            lighter("http://lighter.test/"),
            lighter("http://lighter.test"),
        );
        let start = Instant::now();
        for _ in 0..60 {
            charts.user().unwrap();
        }
        // A chart waits its turn if that comes soon enough.
        assert_eq!(charts.user_within(20 * SECOND).await, Err(60 * SECOND));
        assert_eq!(start.elapsed(), Duration::ZERO);
        charts.user_within(60 * SECOND).await.unwrap();
        assert_eq!(start.elapsed(), 60 * SECOND);
        // A refusal of one stops the others.
        census.refused(Some(9 * SECOND));
        assert_eq!(charts.user(), Err(9 * SECOND));
        assert!(lighter("http://other.test").user().is_ok());
    }

    #[test]
    fn bitfinex_refuses_with_status_500_too() {
        assert!(is_refusal(500, r#"["error",null,"ERR_RATE_LIMIT"]"#));
        assert!(is_refusal(500, r#"["error", 11010, "ratelimit: error"]"#));
        assert!(!is_refusal(500, r#"["error", 10020, "symbol: invalid"]"#));
    }
}
