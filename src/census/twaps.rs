//! `GET /v1/hyperliquid/twaps`: every large TWAP that is running on
//! Hyperliquid, whoever's it is.
//!
//! Nothing lists them. But each slice trades in public, with an all-zero hash
//! and the wallet's address, and [`super::trades`] sees every trade. A wallet
//! that took $1,000 of a market in such slices within five minutes is asked
//! about, and what its TWAPs trade from then on is added up from the slices.
//!
//! What a wallet runs on the main exchange comes from `webData2`, for a weight
//! of 20 and with what is filled so far. TWAPs on `xyz` are not in it: those are
//! the ones `twapHistory` has as `activated` without a later row of their end,
//! and what they filled is added up from `userTwapSliceFillsByTime`, page by
//! page. All of it takes at most 240 of the address's 1,200 weight a minute,
//! the most dollars first.
//!
//! [`book`] is what is known and what to ask next; it asks nothing itself.

use std::{sync::Arc, time::Duration};

use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::{
    sync::broadcast::error::RecvError,
    task::JoinSet,
    time::{Instant, MissedTickBehavior},
};
use tracing::{debug, warn};

use super::{
    now,
    trades::{is_followed, Side, Trades},
    Census, Stop,
};
use crate::{
    hyperliquid::{
        budget::{weight, Budget},
        info::{number, unexpected, For, Info, InfoError, SOURCE},
        Contexts,
    },
    recorder::MINUTE,
    sources,
};

mod book;
mod routes;
#[cfg(test)]
mod tests;

pub use routes::router;

use book::{Book, Order, Request, Saved, Slice};

/// The name in Hyperliquid's ledger.
const JOB: &str = "twaps";
/// The same for the builders' exchange. Its requests weigh 120 where the others
/// weigh 20, and would never find room beside them.
const BUILDER_JOB: &str = "twapsOfBuilders";
/// The name in the census's file.
const PART: &str = "twaps";
/// Weight a minute, for both.
const WEIGHT: u32 = 240;
/// Of that for each while the other has something to ask.
const SHARE: u32 = 120;
const MOST_ASKING: usize = 2;
/// Rows of one answer, at most.
const ROWS: usize = 2_000;
const LOOK_EVERY: Duration = Duration::from_millis(500);
const KEEP_EVERY: Duration = Duration::from_secs(10);
const FAILING_PAUSE: Duration = Duration::from_secs(30);

/// A cheap handle; clones share what is known.
#[derive(Clone)]
pub struct Twaps {
    census: Census,
    /// `None` when another process watches, or nobody.
    book: Option<Arc<Mutex<Book>>>,
}

impl Twaps {
    /// Watches if the census runs here, and until it stops. `contexts` has to
    /// be held open by somebody.
    pub fn start(
        census: &Census,
        base: &str,
        budget: Budget,
        contexts: Contexts,
        trades: Trades,
    ) -> Result<Self, InfoError> {
        let info = Info::new(base, budget.clone())?;
        let runs = census.inner.path.is_some() && !sources::is_off(SOURCE);
        let book = runs.then(|| {
            let saved = census.part(PART).and_then(|part| {
                serde_json::from_value::<Saved>(part)
                    .inspect_err(|error| warn!(%error, "the running TWAPs start empty"))
                    .ok()
            });
            Arc::new(Mutex::new(Book::new(saved.unwrap_or_default(), now())))
        });
        if let Some(book) = &book {
            let watcher = Watcher {
                census: census.clone(),
                book: book.clone(),
                info,
                budget,
                contexts,
                trades,
            };
            let stop = Stop(census.inner.stop.subscribe());
            census
                .inner
                .tasks
                .lock()
                .push(tokio::spawn(watcher.run(stop)));
        }
        Ok(Self {
            census: census.clone(),
            book,
        })
    }
}

struct Watcher {
    census: Census,
    book: Arc<Mutex<Book>>,
    info: Info,
    budget: Budget,
    contexts: Contexts,
    trades: Trades,
}

type Answered = (Request, Result<Answer, InfoError>);

impl Watcher {
    async fn run(self, mut stop: Stop) {
        let mut trades = self.trades.subscribe();
        let mut watching = self.trades.watching_since();
        watching.mark_changed();
        let mut asking: JoinSet<Answered> = JoinSet::new();
        let mut look = tokio::time::interval(LOOK_EVERY);
        let mut keep = tokio::time::interval(KEEP_EVERY);
        for timer in [&mut look, &mut keep] {
            timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
        }
        let mut quiet_until = Instant::now();
        loop {
            tokio::select! {
                () = stop.stopped() => break,
                batch = trades.recv() => match batch {
                    Ok(batch) => self.book.lock().trades(&batch, now()),
                    Err(RecvError::Lagged(missed)) => {
                        warn!(missed, "slices of TWAPs came too fast");
                        self.book.lock().missed();
                    }
                    Err(RecvError::Closed) => break,
                },
                Ok(()) = watching.changed() => {
                    let since = *watching.borrow_and_update();
                    self.book.lock().watching(since);
                }
                _ = look.tick() => {
                    if Instant::now() < quiet_until || asking.len() >= MOST_ASKING {
                        continue;
                    }
                    if let Some(request) = self.next() {
                        let info = self.info.clone();
                        asking.spawn(async move { (request, ask(&info, request).await) });
                    }
                }
                Some(done) = asking.join_next() => {
                    // Its wallet counts as being asked until it is answered.
                    let (request, answer) = done.expect("asking does not panic");
                    match answer {
                        Ok(answer) => self.book.lock().answered(request, answer, now()),
                        Err(error) => {
                            let wait = match &error {
                                InfoError::RateLimited { retry_after } => {
                                    retry_after.unwrap_or(FAILING_PAUSE)
                                }
                                _ => {
                                    debug!(%error, ?request, "a wallet's TWAPs could not be read");
                                    Duration::ZERO
                                }
                            };
                            quiet_until = quiet_until.max(Instant::now() + wait);
                            self.book.lock().failed(request, now());
                        }
                    }
                }
                _ = keep.tick() => self.keep(),
            }
        }
        self.keep();
    }

    /// The next request there is room for.
    fn next(&self) -> Option<Request> {
        let spent = self.budget.last_minute_of(JOB);
        let of_builders = self.budget.last_minute_of(BUILDER_JOB);
        let mut book = self.book.lock();
        book.next(now(), |request, is_alone| {
            let (job, kind, most) = request.cost();
            let weight = weight(kind, most);
            let own = if job == JOB { spent } else { of_builders };
            let share = if is_alone { WEIGHT } else { SHARE };
            spent + of_builders + weight <= WEIGHT && own + weight <= share
        })
    }

    /// Tidies up, and hands over what has to outlast a restart.
    fn keep(&self) {
        let mut book = self.book.lock();
        if let Some(newest) = self.contexts.latest() {
            book.prices(|coin| newest.get(coin)?.mark_price());
        }
        book.tidy(now());
        let saved = serde_json::to_value(book.saved(now())).expect("numbers and names");
        drop(book);
        self.census.set_part(PART, saved);
    }
}

impl Request {
    /// The name in the ledger, the type, and how many rows may cost extra.
    fn cost(&self) -> (&'static str, &'static str, usize) {
        match self {
            Self::Main(_) => (JOB, "webData2", 0),
            Self::Builder(_) => (BUILDER_JOB, "twapHistory", ROWS),
            Self::Slices(..) => (BUILDER_JOB, "userTwapSliceFillsByTime", ROWS),
        }
    }
}

/// What a wallet's request brought.
#[derive(Debug)]
enum Answer {
    /// Everything it runs there.
    Running(Vec<Order>),
    /// Slices of any of its TWAPs, oldest first, and whether these are all up
    /// to now.
    Slices(Vec<(u64, Slice)>, bool),
}

async fn ask(info: &Info, request: Request) -> Result<Answer, InfoError> {
    let (job, kind, most) = request.cost();
    let job = For::Job(job);
    match request {
        Request::Main(wallet) => {
            let states = info
                .ask(job, kind, json!({"user": wallet.to_string()}))
                .await?;
            running_main(states).map(Answer::Running)
        }
        Request::Builder(wallet) => {
            let body = json!({"user": wallet.to_string()});
            let rows = |rows: &Vec<Event>| rows.len();
            let history = info.ask_rows(job, kind, body, most, rows).await?;
            running_builder(history, now()).map(Answer::Running)
        }
        Request::Slices(wallet, since) => {
            let body = json!({"user": wallet.to_string(), "startTime": since});
            let rows = |rows: &Vec<Fill>| rows.len();
            let fills = info.ask_rows(job, kind, body, most, rows).await?;
            let is_all = fills.len() < ROWS;
            slices(fills).map(|slices| Answer::Slices(slices, is_all))
        }
    }
}

/// The one of `webData2`'s members that is needed, of the main exchange and
/// spot.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct States {
    server_time: i64,
    twap_states: Vec<(u64, Value)>,
}

fn running_main(states: States) -> Result<Vec<Order>, InfoError> {
    let at = states.server_time;
    let orders = states.twap_states.iter().map(|(id, state)| {
        let filled = number(state, "executedSz").zip(number(state, "executedNtl"));
        let order = order(*id, state)?;
        Some(order.filled_at(at, filled?))
    });
    let orders: Option<Vec<_>> = orders.collect();
    let mut orders = orders.ok_or_else(|| unexpected("webData2", "a TWAP without its figures"))?;
    orders.retain(|order| is_followed(&order.coin));
    Ok(orders)
}

/// A row of `twapHistory`: something happened to a TWAP. Old ones have no id.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Event {
    state: Value,
    status: Status,
    #[serde(default)]
    twap_id: Option<u64>,
}

#[derive(Deserialize)]
struct Status {
    status: String,
}

fn running_builder(history: Vec<Event>, now: i64) -> Result<Vec<Order>, InfoError> {
    let ended: std::collections::HashSet<u64> = history
        .iter()
        .filter(|event| !matches!(&*event.status.status, "activated" | "waitingForTrigger"))
        .filter_map(|event| event.twap_id)
        .collect();
    let mut orders = Vec::new();
    for event in &history {
        let Some(id) = event.twap_id.filter(|id| !ended.contains(id)) else {
            continue;
        };
        let coin = event.state["coin"].as_str().unwrap_or_default();
        if event.status.status != "activated" || !coin.contains(':') || !is_followed(coin) {
            continue;
        }
        let order = order(id, &event.state)
            .ok_or_else(|| unexpected("twapHistory", "a TWAP without its figures"))?;
        // The row of its end may be missing. It cannot run much longer.
        if order.ends_at + book::OVERTIME > now {
            orders.push(order);
        }
    }
    Ok(orders)
}

/// What both have of a TWAP.
fn order(id: u64, state: &Value) -> Option<Order> {
    let started_at = state["timestamp"].as_i64()?;
    Some(Order {
        id,
        coin: state["coin"].as_str()?.into(),
        side: match state["side"].as_str()? {
            "B" => Side::Buy,
            "A" => Side::Sell,
            _ => return None,
        },
        size: number(state, "sz")?,
        reduce_only: state["reduceOnly"].as_bool()?,
        randomize: state["randomize"].as_bool()?,
        started_at,
        ends_at: started_at + state["minutes"].as_i64()? * MINUTE,
        filled: None,
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fill {
    fill: Value,
    twap_id: u64,
}

fn slices(fills: Vec<Fill>) -> Result<Vec<(u64, Slice)>, InfoError> {
    let slices = fills.iter().map(|Fill { fill, twap_id }| {
        let slice = Slice {
            time: fill["time"].as_i64()?,
            trade: fill["tid"].as_u64()?,
            size: number(fill, "sz")?,
            price: number(fill, "px")?,
        };
        Some((*twap_id, slice))
    });
    let slices: Option<Vec<_>> = slices.collect();
    let kind = "userTwapSliceFillsByTime";
    slices.ok_or_else(|| unexpected(kind, "a slice without its figures"))
}
