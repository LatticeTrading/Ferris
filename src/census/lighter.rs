//! Lighter's half of the census: nearly every position of the exchange, and
//! the liquidation prices of the 500 largest accounts.
//!
//! No account has to be asked for its size. Every trade names both accounts
//! and their positions before it, so the newest trade of each account and
//! market is enough ([`book`]):
//!
//! - **The past** comes from the daily files of trades, newest day first
//!   ([`files`]).
//! - **Now** comes from the socket, with every trade of every market and the
//!   positions of the 200 largest accounts ([`socket`]). An address may watch
//!   200, so nothing else in Ferris may subscribe to an account.
//! - **Missed trades** show in the ids, which count up by one. REST fills a
//!   short gap, the next daily file a longer one.
//! - **The next 300 accounts** are asked for by REST ([`rest`]), which is also
//!   where addresses, names and account values are from.

use std::{
    collections::HashMap,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Context;
use async_trait::async_trait;
use parking_lot::Mutex;

use super::{now, Handle, Stop, Venue};
use crate::{
    config::Config,
    exchanges::budget::{self, Budget},
    recorder::{DAY, HOUR},
};

mod book;
mod files;
mod rest;
mod socket;
#[cfg(test)]
mod tests;
mod wire;

use book::{day_of, Book};

const FILES: &str =
    "https://aws-public-blockchain.s3.us-east-2.amazonaws.com/v1.1/lighter/core/mainnet/trades";
const SEED_DAYS: i64 = 90;
/// A day's file is there about four minutes later than this after its end.
const POSTED_AFTER: i64 = 7 * HOUR;
/// Until a file that is not there yet is asked for again.
const FILE_RETRY: Duration = Duration::from_secs(600);
/// After a file that could not be read, twice as long each time: they are 30 MB.
const FILE_PAUSE: Duration = Duration::from_secs(600);
const LONGEST_FILE_PAUSE: Duration = Duration::from_secs(6 * 3_600);
/// So often a file is tried before it counts as one that will never be there,
/// if it is older than [`NEWS_DAYS`].
const FILE_TRIES: u32 = 6;
/// The file of so recent a day may still come.
const NEWS_DAYS: i64 = 3;
/// A minute, of the 60 everything in Ferris shares.
const REQUESTS: u32 = 7;
/// The file of a day comes 7 hours after its end, so a gap at its beginning
/// stays for 31 hours.
const MAX_AGE: i64 = 2 * DAY;

#[derive(Debug, Clone)]
pub struct LighterConfig {
    pub rest_url: String,
    pub ws_url: String,
    /// Holds `date=YYYY-MM-DD/trades.parquet`.
    pub files_url: String,
    /// For the one file that is being read.
    pub folder: PathBuf,
    /// Days of trades to begin with. 90 find 96% of all longs and 97% of all
    /// shorts, 7 days 61% and 75%.
    pub seed_days: i64,
    /// A minute.
    pub requests: u32,
    /// What everything that asks Lighter shares.
    pub limit: Arc<Budget>,
    /// Between two messages on the socket: 96 a minute.
    pub message_every: Duration,
    /// Between two looks at what there is to do.
    pub look_every: Duration,
    pub rank_every: Duration,
    /// Between two files.
    pub rest_between: Duration,
}

impl LighterConfig {
    /// `folder` is that of the census's state.
    pub fn from_env(config: &Config, folder: PathBuf) -> anyhow::Result<Self> {
        let seed_days = match std::env::var("CENSUS_LIGHTER_DAYS") {
            Ok(days) => (days.trim().parse().ok())
                .filter(|days| (1..=365).contains(days))
                .context("CENSUS_LIGHTER_DAYS must be 1 to 365")?,
            Err(_) => SEED_DAYS,
        };
        Ok(Self {
            rest_url: config.lighter_rest_base_url.trim_end_matches('/').into(),
            ws_url: config.lighter_ws_url.clone(),
            files_url: FILES.into(),
            folder,
            seed_days,
            requests: REQUESTS,
            limit: budget::lighter(&config.lighter_rest_base_url),
            message_every: Duration::from_millis(625),
            look_every: Duration::from_secs(2),
            rank_every: Duration::from_secs(600),
            rest_between: Duration::from_secs(5),
        })
    }
}

pub struct Lighter {
    config: LighterConfig,
    http: reqwest::Client,
    pace: Budget,
    limit: Arc<Budget>,
    book: Arc<Mutex<Book>>,
}

impl Lighter {
    pub fn new(config: LighterConfig) -> anyhow::Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .user_agent("ferris-market-data-backend/census")
                .connect_timeout(Duration::from_secs(10))
                .build()?,
            pace: Budget::new(60, Duration::from_secs(60), config.requests),
            limit: config.limit.clone(),
            book: Arc::new(Mutex::new(Book::new(config.seed_days))),
            config,
        })
    }

    fn restore(&self, census: &Handle) {
        let restored = census.restore();
        let Some(memory) = restored.memory else {
            return;
        };
        let shown = restored.accounts.iter().filter_map(|it| it.account.id);
        match Book::restore(self.config.seed_days, &memory, shown, now()) {
            Ok(book) => *self.book.lock() = book,
            Err(error) => match census.set_aside(&memory) {
                Ok(kept) => tracing::error!(
                    %error, kept = %kept.display(),
                    "Lighter's census starts anew: its memory cannot be read and is kept in a file"
                ),
                Err(refused) => tracing::error!(
                    %error, %refused,
                    "Lighter's census starts anew: its memory can be neither read nor kept"
                ),
            },
        }
    }

    /// Reads the daily files that hold missing trades, one at a time.
    async fn read_files(&self, mut stop: Stop) {
        // One that has to wait doesn't hold up the others.
        let mut put_off: HashMap<i64, PutOff> = HashMap::new();
        loop {
            let mut rest = self.config.look_every;
            let day = {
                let newest = day_of(now() - POSTED_AFTER) - 1;
                let clock = Instant::now();
                let waits = |day| put_off.get(&day).is_some_and(|it| clock < it.until);
                let book = self.book.lock();
                // Marks give the order of the accounts, the list the units.
                (book.has_list())
                    .then(|| book.next_day(newest, waits))
                    .flatten()
            };
            if let Some(day) = day {
                rest = self.config.rest_between;
                match self.read_file(day, stop.clone()).await {
                    Ok(true) => {
                        put_off.remove(&day);
                    }
                    Ok(false) if day_of(now()) - day <= NEWS_DAYS => {
                        tracing::info!(day = %date(day), "Lighter's file is not there yet");
                        put_off.entry(day).or_default().until = Instant::now() + FILE_RETRY;
                    }
                    Ok(false) => {
                        tracing::warn!(day = %date(day), "Lighter has no file of this day");
                        self.book.lock().file_done(day, None);
                    }
                    Err(error) => {
                        let wait = put_off.entry(day).or_default();
                        let pause = wait.failed(Instant::now());
                        tracing::warn!(
                            day = %date(day), error = %format!("{error:#}"), ?pause,
                            "Lighter's file could not be read"
                        );
                        if wait.failures >= FILE_TRIES && day_of(now()) - day > NEWS_DAYS {
                            tracing::error!(day = %date(day), "Lighter's file is given up");
                            self.book.lock().file_done(day, None);
                        }
                    }
                }
            }
            tokio::select! {
                () = stop.stopped() => return,
                () = tokio::time::sleep(rest) => {}
            }
        }
    }

    /// `false`: there is no such file.
    async fn read_file(&self, day: i64, stop: Stop) -> anyhow::Result<bool> {
        let url = format!(
            "{}/date={}/trades.parquet",
            self.config.files_url,
            date(day)
        );
        let (http, book) = (self.http.clone(), self.book.clone());
        let folder = self.config.folder.clone();
        let runtime = tokio::runtime::Handle::current();
        let reading = move || {
            let reader = files::Reader {
                http: &http,
                runtime,
                stop,
                url,
            };
            let followed = book.lock().followed();
            let mut ids: Option<(i64, i64)> = None;
            let mut wanted = Vec::new();
            let cost = reader.read(&folder, |trades| {
                for trade in trades {
                    let (first, last) = ids.unwrap_or((trade.id, trade.id));
                    ids = Some((first.min(trade.id), last.max(trade.id)));
                }
                wanted.clear();
                wanted.extend(trades.iter().filter(|it| followed.contains(&it.market)));
                book.lock().file(&wanted);
            })?;
            let Some(cost) = cost else {
                return Ok(false);
            };
            anyhow::ensure!(ids.is_some(), "a file without trades");
            let mut book = book.lock();
            book.file_done(day, ids);
            if !book.is_seeding() {
                book.tidy();
            }
            let (accounts, rows, missing) = book.counts();
            tracing::info!(
                day = %date(day), trades = cost.trades, bytes = cost.bytes,
                ms = cost.took.as_millis() as u64, accounts, rows, missing,
                "read a day of Lighter's trades"
            );
            Ok(true)
        };
        let was_seeding = self.book.lock().is_seeding();
        let done = tokio::task::spawn_blocking(reading).await??;
        let mut book = self.book.lock();
        if book.watched().is_empty() || (was_seeding && !book.is_seeding()) {
            book.rank();
        }
        Ok(done)
    }

    /// Gives the census what changed, and ranks the accounts from time to time.
    async fn feed(&self, census: &Handle, mut stop: Stop) {
        let mut look = tokio::time::interval(self.config.look_every);
        let start = tokio::time::Instant::now() + self.config.rank_every;
        let mut rank = tokio::time::interval_at(start, self.config.rank_every);
        let mut is_complete = false;
        loop {
            tokio::select! {
                () = stop.stopped() => return self.give(census),
                _ = look.tick() => {
                    self.give(census);
                    if !is_complete && self.book.lock().is_complete() {
                        is_complete = true;
                        census.first_pass_done();
                    }
                }
                _ = rank.tick() => {
                    let mut book = self.book.lock();
                    book.rank();
                    book.confirm_live(now());
                    if !book.is_seeding() {
                        book.tidy();
                    }
                    report(&mut book);
                }
            }
        }
    }

    fn give(&self, census: &Handle) {
        let (markets, accounts, confirmed_at) = {
            let mut book = self.book.lock();
            (book.new_stats(), book.take_changed(), book.confirmed_at())
        };
        for (id, base, mark, open_interest) in markets {
            census.market(&id.to_string(), &base, mark, open_interest);
        }
        for (account, read_at, positions) in accounts {
            let key = account.key.clone();
            census.account(account);
            census.positions(&key, read_at, positions);
        }
        if let Some(at) = confirmed_at {
            census.confirm(at);
        }
    }
}

/// A file that is not to be asked for before `until`.
#[derive(Debug, Clone, Copy)]
struct PutOff {
    until: Instant,
    failures: u32,
}

impl Default for PutOff {
    fn default() -> Self {
        Self {
            until: Instant::now(),
            failures: 0,
        }
    }
}

impl PutOff {
    /// Returns the pause.
    fn failed(&mut self, now: Instant) -> Duration {
        let pause = (FILE_PAUSE * (1 << self.failures.min(6))).min(LONGEST_FILE_PAUSE);
        self.failures += 1;
        self.until = now + pause;
        pause
    }
}

/// Says in the log what cannot be if every position is right.
fn report(book: &mut Book) {
    let drift = book.take_drift();
    if let Some((account, market, trade)) = drift.last {
        tracing::warn!(
            wrong = drift.wrong,
            compared = drift.compared,
            account,
            market,
            trade,
            "trades of Lighter spoke of other positions than the census had"
        );
    }
    let markets = book.too_much();
    if let Some((worst, share)) = markets.first() {
        tracing::warn!(
            markets = markets.len(),
            worst,
            share,
            "positions on Lighter add up to more than its open interest"
        );
    }
}

fn date(day: i64) -> String {
    let date = chrono::DateTime::from_timestamp_millis(day * DAY).unwrap_or_default();
    date.format("%Y-%m-%d").to_string()
}

#[async_trait]
impl Venue for Lighter {
    fn id(&self) -> &'static str {
        "lighterxyz"
    }

    fn source(&self) -> (&'static str, &'static str) {
        ("Lighter", "https://app.lighter.xyz/")
    }

    fn exact_changes(&self) -> bool {
        true
    }

    fn max_age(&self) -> i64 {
        MAX_AGE
    }

    fn memory(&self) -> Option<serde_json::Value> {
        let memory = self.book.lock().memory();
        memory
            .inspect_err(|error| tracing::error!(%error, "Lighter's memory was not kept"))
            .ok()
    }

    async fn run(self: Arc<Self>, census: Handle, stop: Stop) {
        self.restore(&census);
        tokio::join!(
            self.watch(&census, stop.clone()),
            self.ask(&census, stop.clone()),
            self.read_files(stop.clone()),
            self.feed(&census, stop),
        );
    }
}
