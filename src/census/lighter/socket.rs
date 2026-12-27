//! The census's own socket: all trades, all markets' figures, and the positions
//! of the largest accounts.

use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use anyhow::{bail, Context};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::time::{timeout, Instant, MissedTickBehavior};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{protocol::WebSocketConfig, Message as Frame},
};

use super::{
    book::WATCHED,
    wire::{self, positive, Message},
    Lighter,
};
use crate::census::{now, Handle, Stop};

const TRADES: &str = "trade/all";
const STATS: &str = "market_stats/all";
const POSITIONS: &str = "account_all_positions";
/// The largest account's positions are 100 KB, all markets' figures 160 KB.
const MAX_MESSAGE: usize = 16 * 1024 * 1024;
const PING_EVERY: Duration = Duration::from_secs(30);
/// The trades of all markets never pause this long.
const SILENCE: Duration = Duration::from_secs(60);
/// A subscription that was not answered is sent again.
const PATIENCE: Duration = Duration::from_secs(60);
/// A subscription brings all positions of an account, what comes later only the
/// one that changed. So each is made again after this time, or the liquidation
/// prices of the others would never move: 13 messages a minute.
const RENEW_EVERY: Duration = Duration::from_secs(1_800);
const LONGEST_PAUSE: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy)]
struct Subscription {
    /// Of the last message about it.
    since: Instant,
    is_answered: bool,
    is_leaving: bool,
}

pub(super) struct Session {
    asked_trades: bool,
    asked_stats: bool,
    /// The first trades arrived. Before that nobody knows how old a position
    /// is beside them.
    pub(super) has_trades: bool,
    owes_pong: bool,
    pinged_at: Instant,
    traded_at: Instant,
    accounts: HashMap<i64, Subscription>,
}

impl Lighter {
    pub(super) async fn watch(&self, census: &Handle, mut stop: Stop) {
        // Across connections, or each new one would start a burst.
        let mut turns = tokio::time::interval(self.config.message_every);
        turns.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut pause = Duration::from_secs(1);
        loop {
            let start = Instant::now();
            let session = self.session(census, &mut turns);
            let error = tokio::select! {
                () = stop.stopped() => return,
                ended = session => ended.expect_err("a session ends with an error"),
            };
            self.book.lock().none_live();
            tracing::warn!(error = %format!("{error:#}"), "the census's Lighter socket closed");
            if start.elapsed() > LONGEST_PAUSE {
                pause = Duration::from_secs(1);
            }
            tokio::select! {
                () = stop.stopped() => return,
                () = tokio::time::sleep(pause) => {}
            }
            pause = (pause * 2).min(LONGEST_PAUSE);
        }
    }

    async fn session(
        &self,
        census: &Handle,
        turns: &mut tokio::time::Interval,
    ) -> anyhow::Result<std::convert::Infallible> {
        let config = WebSocketConfig {
            max_message_size: Some(MAX_MESSAGE),
            max_frame_size: Some(MAX_MESSAGE),
            ..Default::default()
        };
        let connecting = connect_async_with_config(&self.config.ws_url, Some(config), false);
        let (socket, _) = timeout(Duration::from_secs(10), connecting)
            .await
            .context("no connection")??;
        let (mut out, mut incoming) = socket.split();
        let mut session = Session::new();
        loop {
            tokio::select! {
                _ = turns.tick() => {
                    if session.traded_at.elapsed() >= SILENCE {
                        bail!("no trades for a minute");
                    }
                    let message = session.next(self.book.lock().watched());
                    if let Some(message) = message {
                        timeout(Duration::from_secs(10), out.send(Frame::Text(message)))
                            .await
                            .context("writing takes too long")??;
                    }
                }
                frame = incoming.next() => match frame.context("closed")?? {
                    Frame::Text(text) => self.message(&text, &mut session, census)?,
                    Frame::Ping(payload) => {
                        timeout(Duration::from_secs(10), out.send(Frame::Pong(payload)))
                            .await
                            .context("writing takes too long")??;
                    }
                    Frame::Close(_) => bail!("closed"),
                    _ => {}
                },
            }
        }
    }

    pub(super) fn message(
        &self,
        text: &str,
        session: &mut Session,
        census: &Handle,
    ) -> anyhow::Result<()> {
        let message: Message = serde_json::from_str(text).context("an unreadable message")?;
        if let Some(error) = message.error {
            // What it was about, it doesn't say. Subscriptions without an
            // answer are sent again.
            tracing::debug!(%error, "Lighter refused a message of the census");
            return Ok(());
        }
        let (Some(kind), channel) = (message.kind, message.channel.unwrap_or_default()) else {
            return Ok(());
        };
        if kind == "ping" {
            session.owes_pong = true;
        }
        if let Some(account) = channel.strip_prefix(POSITIONS) {
            let account = account.trim_start_matches([':', '/']).parse()?;
            let mut book = self.book.lock();
            if kind == "unsubscribed" {
                session.accounts.remove(&account);
                book.set_live(account, false);
                return Ok(());
            }
            let is_all = kind.starts_with("subscribed");
            let Some(raw) = message.positions else {
                return Ok(());
            };
            if is_all {
                if session.answered(account) {
                    book.set_live(account, true);
                }
            }
            if book.is_live(account) {
                let positions = wire::positions(&mut book, raw.values());
                let head = book.head();
                book.reading(account, head, now(), is_all, &positions);
            }
        } else if message.trades.is_some() || message.liquidation_trades.is_some() {
            let mut trades = message.trades.unwrap_or_default();
            trades.extend(message.liquidation_trades.unwrap_or_default());
            let changes = {
                let mut book = self.book.lock();
                let prints = wire::prints(&mut book, &trades);
                book.live(&prints)
            };
            session.has_trades = true;
            session.traded_at = Instant::now();
            for change in changes {
                census.trade(change);
            }
        } else if let Some(stats) = message.market_stats {
            let mut book = self.book.lock();
            for market in stats.values() {
                let open_interest = market.open_interest.parse::<f64>().ok();
                let open_interest = open_interest.filter(|it| it.is_finite() && *it >= 0.0);
                // Both or neither: a share of an unknown amount is not known.
                if let (Some(mark), Some(open_interest)) =
                    (positive(&market.mark_price), open_interest)
                {
                    book.stats(market.market_id, &market.symbol, mark, open_interest);
                }
            }
        }
        Ok(())
    }
}

impl Session {
    pub(super) fn new() -> Self {
        let now = Instant::now();
        Self {
            asked_trades: false,
            asked_stats: false,
            has_trades: false,
            owes_pong: false,
            pinged_at: now,
            traded_at: now,
            accounts: HashMap::new(),
        }
    }

    /// The next message to send, at most one per turn. An account's place is
    /// free only once the venue has confirmed that it is.
    pub(super) fn next(&mut self, watched: &[i64]) -> Option<String> {
        let now = Instant::now();
        let subscribe = |channel: &str| json!({"type": "subscribe", "channel": channel});
        let message = if std::mem::take(&mut self.owes_pong) {
            json!({"type": "pong"})
        } else if !std::mem::replace(&mut self.asked_trades, true) {
            subscribe(TRADES)
        } else if !std::mem::replace(&mut self.asked_stats, true) {
            subscribe(STATS)
        } else if now - self.pinged_at >= PING_EVERY {
            self.pinged_at = now;
            json!({"type": "ping"})
        } else {
            if !self.has_trades {
                return None;
            }
            self.next_account(watched, now)?
        };
        Some(message.to_string())
    }

    fn next_account(&mut self, watched: &[i64], now: Instant) -> Option<serde_json::Value> {
        // What was not confirmed for that long is over.
        self.accounts
            .retain(|_, it| !it.is_leaving || now - it.since < PATIENCE);
        let wanted: HashSet<i64> = watched.iter().copied().collect();
        let mut current = self.accounts.iter();
        let left = current.find(|(id, it)| !it.is_leaving && !wanted.contains(id));
        if let Some(account) = left.map(|(id, _)| *id) {
            return self.leave(account, now);
        }
        let has_room = self.accounts.len() < WATCHED;
        let account = watched.iter().find(|id| match self.accounts.get(id) {
            Some(it) => !it.is_answered && !it.is_leaving && now - it.since >= PATIENCE,
            None => has_room,
        });
        let Some(account) = account else {
            let current = self.accounts.iter();
            let oldest = current
                .filter(|(_, it)| it.is_answered && !it.is_leaving)
                .min_by_key(|(_, it)| it.since)
                .filter(|(_, it)| now - it.since >= RENEW_EVERY);
            return oldest
                .map(|(id, _)| *id)
                .and_then(|account| self.leave(account, now));
        };
        let subscription = Subscription {
            since: now,
            is_answered: false,
            is_leaving: false,
        };
        self.accounts.insert(*account, subscription);
        Some(json!({"type": "subscribe", "channel": format!("{POSITIONS}/{account}")}))
    }

    /// Whether anybody asked.
    pub(super) fn answered(&mut self, account: i64) -> bool {
        let subscription = self.accounts.get_mut(&account);
        subscription.map(|it| it.is_answered = true).is_some()
    }

    /// Its place is free once the venue has confirmed it.
    fn leave(&mut self, account: i64, now: Instant) -> Option<serde_json::Value> {
        let subscription = self.accounts.get_mut(&account)?;
        subscription.is_leaving = true;
        subscription.since = now;
        let channel = format!("{POSITIONS}/{account}");
        Some(json!({"type": "unsubscribe", "channel": channel}))
    }
}
