//! Aster's order books, kept by Ferris: a REST book of up to 1,000 levels a
//! side, continued with the changes of `<id>@depth@100ms`. Stock 4.5.93 takes
//! every `depthUpdate` for a complete book, so it cannot keep these.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::Arc,
    time::Duration,
};

use ccxt::Value;
use parking_lot::Mutex;
use serde::Deserialize;
use tokio::{
    sync::{mpsc, Notify},
    task::JoinSet,
    time::Instant,
};

use crate::{
    exchanges::{
        ccxt::stream::{params::field, LiveSpec},
        traits::ExchangeError,
    },
    models::CcxtOrderBook,
};

/// Most levels a side that Aster's REST book holds.
pub(super) const LEVELS: usize = 1_000;
/// Changes kept while a REST book is on its way; the oldest go first, as the
/// book that arrives is newer than they are.
const LOG: usize = 1_000;
/// Between two REST requests for one book, doubled for each failure in a row.
const RETRY: Duration = Duration::from_secs(1);
const LONGEST_RETRY: Duration = Duration::from_secs(30);
/// Between two REST books that only replace levels the price has moved past.
const RENEW: Duration = Duration::from_secs(30);
/// The same when fewer than half of the wanted levels are left.
const RENEW_SHORT: Duration = Duration::from_secs(5);
/// How long a book that viewers have seen may be out of step before they are told.
const LOST: Duration = Duration::from_secs(10);
/// A REST book costs 20 of the 2,400 weight a minute Aster gives this address;
/// all books together leave at least half of it to everything else.
const REQUESTS_PER_MINUTE: usize = 60;
const MINUTE: Duration = Duration::from_secs(60);

/// The changes between the updates `previous` and `last`: a price and its new
/// amount, zero where the level is gone.
#[derive(Clone)]
struct Change {
    previous: u64,
    last: u64,
    time: u64,
    bids: Vec<(f64, f64)>,
    asks: Vec<(f64, f64)>,
}

impl Change {
    /// `None` when a member is missing or not a number.
    fn parse(data: &Value) -> Option<Self> {
        let number = |key| {
            ccxt::value::get_value_k(data, key)
                .as_i64()?
                .try_into()
                .ok()
        };
        let side = |key| {
            ccxt::value::get_value_k(data, key)
                .as_array()?
                .iter()
                .map(|level| {
                    let level = level.as_array()?;
                    let cell = |index: usize| level.get(index)?.as_str()?.parse::<f64>().ok();
                    valid(cell(0)?, cell(1)?)
                })
                .collect::<Option<Vec<_>>>()
        };
        Some(Self {
            previous: number("pu")?,
            last: number("u")?,
            time: number("T")?,
            bids: side("b")?,
            asks: side("a")?,
        })
    }
}

fn valid(price: f64, amount: f64) -> Option<(f64, f64)> {
    (price.is_finite() && price > 0.0 && amount.is_finite() && amount >= 0.0)
        .then_some((price, amount))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RestBook {
    last_update_id: u64,
    #[serde(rename = "T")]
    time: u64,
    bids: Vec<(String, String)>,
    asks: Vec<(String, String)>,
}

/// One side of a book. Positive prices sort like their bits.
struct Side {
    levels: BTreeMap<u64, f64>,
    /// The last price of a REST book that was cut off there. What lies beyond is
    /// not known, except for levels that happened to change, so none of it is
    /// kept. `None` when the REST book held the whole side.
    edge: Option<f64>,
}

impl Side {
    fn new(rows: &[(String, String)]) -> Option<Self> {
        let rows = rows
            .iter()
            .map(|(price, amount)| valid(price.parse().ok()?, amount.parse().ok()?))
            .collect::<Option<Vec<_>>>()?;
        Some(Self {
            edge: rows
                .last()
                .filter(|_| rows.len() >= LEVELS)
                .map(|(price, _)| *price),
            levels: rows
                .into_iter()
                .filter(|(_, amount)| *amount > 0.0)
                .map(|(price, amount)| (price.to_bits(), amount))
                .collect(),
        })
    }

    fn apply(&mut self, changes: &[(f64, f64)], beyond: impl Fn(f64, f64) -> bool) {
        for (price, amount) in changes {
            if self.edge.is_some_and(|edge| beyond(*price, edge)) {
                continue;
            }
            if *amount == 0.0 {
                self.levels.remove(&price.to_bits());
            } else {
                self.levels.insert(price.to_bits(), *amount);
            }
        }
    }
}

struct Levels {
    /// The last update these levels contain.
    id: u64,
    time: u64,
    /// Whether a change has followed the REST book: from there on each one has
    /// to name the one before it.
    joined: bool,
    bids: Side,
    asks: Side,
}

impl Levels {
    fn new(book: &RestBook) -> Option<Self> {
        Some(Self {
            id: book.last_update_id,
            time: book.time,
            joined: false,
            bids: Side::new(&book.bids)?,
            asks: Side::new(&book.asks)?,
        })
        .filter(|levels| !levels.crossed())
    }

    fn crossed(&self) -> bool {
        self.bids
            .levels
            .last_key_value()
            .zip(self.asks.levels.first_key_value())
            .is_some_and(|((bid, _), (ask, _))| bid >= ask)
    }

    /// Whether anything changed; `Err` when a change before this one is missing.
    fn apply(&mut self, change: &Change) -> Result<bool, ()> {
        if change.last <= self.id {
            return Ok(false); // the book already contains it
        }
        // The REST book ends somewhere between two changes or within one.
        // Applying a whole one again is harmless, as amounts are absolute.
        if change.previous > self.id || (self.joined && change.previous != self.id) {
            return Err(());
        }
        self.bids.apply(&change.bids, |price, edge| price < edge);
        self.asks.apply(&change.asks, |price, edge| price > edge);
        (self.id, self.time, self.joined) = (change.last, change.time, true);
        if self.crossed() {
            return Err(());
        }
        Ok(true)
    }
}

/// The book of one market.
#[derive(Default)]
struct Book {
    levels: Option<Levels>,
    /// The changes since a REST book was asked for.
    log: Option<VecDeque<Change>>,
}

impl Book {
    /// Whether the book changed; `Err` when it is lost and needs a REST book.
    fn change(&mut self, change: Change) -> Result<bool, ()> {
        let applied = self.levels.as_mut().map(|levels| levels.apply(&change));
        let lost = applied == Some(Err(()));
        if lost {
            self.levels = None;
        }
        if lost || self.log.is_some() {
            let log = self.log.get_or_insert_default();
            if log.len() >= LOG {
                log.pop_front();
            }
            log.push_back(change);
        }
        applied.unwrap_or(Ok(false))
    }

    /// Continue `book` with the changes that came since it was asked for.
    /// False when it is older than they reach, or than the book held.
    fn seed(&mut self, book: &RestBook) -> bool {
        let Some(mut levels) = Levels::new(book) else {
            return false;
        };
        for change in self.log.iter().flatten() {
            if levels.apply(change).is_err() {
                return false;
            }
        }
        if self.levels.as_ref().is_some_and(|held| held.id > levels.id) {
            return false;
        }
        self.levels = Some(levels);
        self.log = None;
        true
    }
}

struct Held {
    symbol: String,
    url: String,
    /// Tells the answers for this subscription from those for one before it.
    generation: u64,
    book: Book,
    /// The subscription request that names this book, until it is answered.
    request: Option<u64>,
    fetching: bool,
    failures: u32,
    asked: Option<Instant>,
    seeded: Option<Instant>,
    /// Since when a book that viewers have seen is out of step.
    lost: Option<Instant>,
    changed: bool,
}

struct Answer {
    id: String,
    generation: u64,
    book: Result<RestBook, String>,
}

/// The books of one connection. A REST book is read by a task of its own, as
/// the caller may drop the future it waits in at any time; the task notifies
/// `arrived` when `settle` has something to take in.
pub(super) struct Books {
    /// By native market id.
    held: HashMap<String, Held>,
    generation: u64,
    client: Option<reqwest::Client>,
    tasks: JoinSet<()>,
    answers: (
        mpsc::UnboundedSender<Answer>,
        mpsc::UnboundedReceiver<Answer>,
    ),
}

impl Books {
    pub fn new() -> Self {
        Self {
            held: HashMap::new(),
            generation: 0,
            client: None,
            tasks: JoinSet::new(),
            answers: mpsc::unbounded_channel(),
        }
    }

    /// Keep the book of `spec`. One that is already kept goes on as it is.
    pub fn watch(&mut self, spec: &LiveSpec, urls: &Value) -> Result<(), ExchangeError> {
        let api = if spec.market["spot"] == true {
            "sapiPublic"
        } else {
            "fapiPublic"
        };
        let base = field(urls, &["api", api]);
        let base = base.as_str().ok_or_else(|| {
            ExchangeError::Internal("aster has no REST address for its books".into())
        })?;
        self.generation += 1;
        self.held
            .entry(native_id(spec).to_string())
            .or_insert_with(|| Held {
                symbol: spec.symbol.clone(),
                url: format!("{base}/v3/depth"),
                generation: self.generation,
                book: Book::default(),
                request: None,
                fetching: false,
                failures: 0,
                asked: None,
                seeded: None,
                lost: None,
                changed: false,
            });
        Ok(())
    }

    pub fn leave(&mut self, spec: &LiveSpec) {
        self.held.remove(native_id(spec));
    }

    /// `streams` were asked for with the request `request`.
    pub fn requested(&mut self, streams: &[String], request: u64) {
        for (id, held) in &mut self.held {
            if streams.contains(&stream_name(id)) {
                held.request = Some(request);
            }
        }
    }

    /// Aster now sends the changes of the books `request` named, so a REST book
    /// read from here on can be continued.
    pub fn accepted(&mut self, request: u64, arrived: &Arc<Notify>) {
        let ids: Vec<_> = self
            .held
            .iter()
            .filter(|(_, held)| held.request == Some(request))
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            let held = self.held.get_mut(&id).expect("listed above");
            held.request = None;
            if held.book.levels.is_none() {
                self.fetch(&id, arrived);
            }
        }
    }

    pub fn change(&mut self, data: &Value, arrived: &Arc<Notify>) -> Result<(), ExchangeError> {
        let id = ccxt::value::get_value_k(data, "s");
        let Some(held) = id.as_str().and_then(|id| self.held.get_mut(id)) else {
            return Ok(()); // of a subscription that has ended
        };
        let change = Change::parse(data).ok_or_else(|| {
            ExchangeError::UpstreamData(format!("aster: invalid book change for {}", held.symbol))
        })?;
        match held.book.change(change) {
            Ok(changed) => held.changed |= changed,
            Err(()) => {
                held.changed = false;
                held.lost = Some(Instant::now());
                let id = id.as_str().expect("found above").to_string();
                self.fetch(&id, arrived);
            }
        }
        Ok(())
    }

    /// Take in the REST books that have arrived.
    pub fn settle(&mut self, arrived: &Arc<Notify>) {
        while self.tasks.try_join_next().is_some() {}
        while let Ok(answer) = self.answers.1.try_recv() {
            let Some(held) = self
                .held
                .get_mut(&answer.id)
                .filter(|held| held.generation == answer.generation)
            else {
                continue;
            };
            held.fetching = false;
            if answer.book.is_ok_and(|book| held.book.seed(&book)) {
                held.failures = 0;
                held.lost = None;
                held.seeded = Some(Instant::now());
                held.changed = true;
            } else {
                held.failures += 1;
                self.fetch(&answer.id, arrived);
            }
        }
    }

    /// A book that changed since the last call, by unified symbol.
    pub fn next_changed(&mut self) -> Option<String> {
        let held = self.held.values_mut().find(|held| held.changed)?;
        held.changed = false;
        Some(held.symbol.clone())
    }

    /// When the first of the lost books has been lost for too long.
    pub fn lost_at(&self) -> Option<Instant> {
        self.held
            .values()
            .filter_map(|held| held.lost)
            .min()
            .map(|since| since + LOST)
    }

    /// The `wanted` best levels a side, and the depth the result can serve:
    /// `usize::MAX` unless a side was cut to it.
    pub fn view(
        &mut self,
        spec: &LiveSpec,
        wanted: usize,
        arrived: &Arc<Notify>,
    ) -> Option<(CcxtOrderBook, usize)> {
        let id = native_id(spec);
        let held = self.held.get(id)?;
        let levels = held.book.levels.as_ref()?;
        let read = |(price, amount): (&u64, &f64)| (f64::from_bits(*price), *amount);
        let (bids, asks) = (&levels.bids.levels, &levels.asks.levels);
        let book = CcxtOrderBook {
            bids: bids.iter().rev().take(wanted).map(read).collect(),
            asks: asks.iter().take(wanted).map(read).collect(),
            timestamp: Some(levels.time),
            datetime: chrono::DateTime::from_timestamp_millis(levels.time as i64)
                .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)),
            nonce: Some(levels.id),
            symbol: Some(spec.symbol.clone()),
            ..Default::default()
        };
        let served = if bids.len() > wanted || asks.len() > wanted {
            wanted
        } else {
            usize::MAX
        };
        // The price has moved towards an edge: a new REST book reaches further.
        let wanted = wanted.min(LEVELS);
        let left = [&levels.bids, &levels.asks]
            .into_iter()
            .filter(|side| side.edge.is_some())
            .map(|side| side.levels.len())
            .min()
            .unwrap_or(wanted);
        let pause = if left * 2 < wanted {
            RENEW_SHORT
        } else {
            RENEW
        };
        if left < wanted && held.seeded.is_some_and(|at| at.elapsed() >= pause) {
            self.fetch(id, arrived);
        }
        Some((book, served))
    }

    /// Ask for the REST book of `id`, unless one is on its way.
    fn fetch(&mut self, id: &str, arrived: &Arc<Notify>) {
        let held = self.held.get_mut(id).expect("a kept book");
        held.book.log.get_or_insert_default();
        if std::mem::replace(&mut held.fetching, true) {
            return;
        }
        let pause = (RETRY * 2u32.pow(held.failures.min(5))).min(LONGEST_RETRY);
        let now = Instant::now();
        let start = held.asked.map_or(now, |asked| now.max(asked + pause));
        held.asked = Some(start);
        let client = self.client.get_or_insert_with(|| {
            reqwest::Client::builder()
                .user_agent("ferris-market-data-backend/aster-books")
                .timeout(Duration::from_secs(10))
                .build()
                .expect("static client options")
        });
        let request = client
            .get(&held.url)
            .query(&[("symbol", id), ("limit", &LEVELS.to_string())]);
        let (id, generation) = (id.to_string(), held.generation);
        let (answers, arrived) = (self.answers.0.clone(), Arc::clone(arrived));
        self.tasks.spawn(async move {
            tokio::time::sleep_until(start).await;
            let book = read(request).await;
            let _ = answers.send(Answer {
                id,
                generation,
                book,
            });
            arrived.notify_one();
        });
    }
}

pub(super) fn native_id(spec: &LiveSpec) -> &str {
    spec.market["id"].as_str().expect("catalog id")
}

/// The changes of a book, ten times a second.
pub(super) fn stream_name(id: &str) -> String {
    format!("{}@depth@100ms", id.to_lowercase())
}

/// The REST books of the whole process, whose address the limit is for.
struct Allowance {
    sent: VecDeque<Instant>,
    paused: Option<Instant>,
}

static ALLOWANCE: Mutex<Allowance> = Mutex::new(Allowance {
    sent: VecDeque::new(),
    paused: None,
});

impl Allowance {
    /// Counts a request at `now`, or says when to ask again.
    fn take(&mut self, now: Instant) -> Result<(), Instant> {
        if let Some(until) = self.paused.filter(|until| *until > now) {
            return Err(until);
        }
        while self.sent.front().is_some_and(|at| *at + MINUTE <= now) {
            self.sent.pop_front();
        }
        if self.sent.len() >= REQUESTS_PER_MINUTE {
            return Err(self.sent[0] + MINUTE);
        }
        self.sent.push_back(now);
        Ok(())
    }
}

async fn read(request: reqwest::RequestBuilder) -> Result<RestBook, String> {
    loop {
        let taken = ALLOWANCE.lock().take(Instant::now());
        match taken {
            Ok(()) => break,
            Err(until) => tokio::time::sleep_until(until).await,
        }
    }
    let response = request.send().await.map_err(|error| error.to_string())?;
    let status = response.status();
    if matches!(status.as_u16(), 418 | 429) {
        let wait = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok()?.trim().parse().ok())
            .map_or(MINUTE, Duration::from_secs)
            .min(MINUTE * 10);
        ALLOWANCE.lock().paused = Some(Instant::now() + wait);
    }
    if !status.is_success() {
        return Err(format!("HTTP {status}"));
    }
    response.json().await.map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rest(id: u64, bids: &[(&str, &str)], asks: &[(&str, &str)]) -> RestBook {
        let rows = |side: &[(&str, &str)]| {
            side.iter()
                .map(|(price, amount)| (price.to_string(), amount.to_string()))
                .collect()
        };
        RestBook {
            last_update_id: id,
            time: id,
            bids: rows(bids),
            asks: rows(asks),
        }
    }

    fn change(previous: u64, last: u64, bids: &[(f64, f64)]) -> Change {
        Change {
            previous,
            last,
            time: last,
            bids: bids.to_vec(),
            asks: vec![],
        }
    }

    fn bids(book: &Book) -> Vec<(f64, f64)> {
        let levels = book.levels.as_ref().expect("a book in step");
        let side = levels.bids.levels.iter().rev();
        side.map(|(price, amount)| (f64::from_bits(*price), *amount))
            .collect()
    }

    #[test]
    fn a_rest_book_is_continued_only_with_the_changes_after_it() {
        let mut book = Book {
            log: Some(VecDeque::new()),
            ..Default::default()
        };
        // Both are in the REST book already; the second level has gone since.
        assert_eq!(book.change(change(5, 8, &[(99.0, 1.0)])), Ok(false));
        assert_eq!(book.change(change(8, 10, &[(98.0, 1.0)])), Ok(false));
        assert_eq!(book.change(change(10, 14, &[(97.0, 4.0)])), Ok(false));
        assert!(book.seed(&rest(12, &[("99.0", "2")], &[("101", "1")])));
        assert_eq!(bids(&book), [(99.0, 2.0), (97.0, 4.0)]);
        // From here on every change has to follow the one before it.
        assert_eq!(book.change(change(14, 15, &[(99.0, 0.0)])), Ok(true));
        assert_eq!(bids(&book), [(97.0, 4.0)]);
        assert_eq!(book.change(change(16, 17, &[(96.0, 1.0)])), Err(()));
        assert!(book.levels.is_none());
        // A REST book from before the gap cannot be continued, a later one can.
        assert!(!book.seed(&rest(15, &[("97", "4")], &[("101", "1")])));
        assert!(book.seed(&rest(16, &[("97", "5")], &[("101", "1")])));
        assert_eq!(bids(&book), [(97.0, 5.0), (96.0, 1.0)]);
    }

    #[test]
    fn a_renewal_never_takes_a_book_back() {
        let mut book = Book {
            log: Some(VecDeque::new()),
            ..Default::default()
        };
        assert!(book.seed(&rest(10, &[("99", "1")], &[("101", "1")])));
        assert_eq!(book.change(change(9, 12, &[(98.0, 2.0)])), Ok(true));
        book.log = Some(VecDeque::new());
        assert!(!book.seed(&rest(11, &[("99", "1")], &[("101", "1")])));
        assert_eq!(bids(&book), [(99.0, 1.0), (98.0, 2.0)]);
        assert_eq!(book.change(change(12, 13, &[(99.0, 3.0)])), Ok(true));
        assert!(book.seed(&rest(12, &[("99", "1"), ("97", "7")], &[("101", "1")])));
        assert_eq!(bids(&book), [(99.0, 3.0), (97.0, 7.0)]);
    }

    #[test]
    fn levels_beyond_a_book_that_was_cut_off_are_not_shown() {
        let rows: Vec<_> = (0..LEVELS)
            .map(|n| ((5_000 - n).to_string(), "1".to_string()))
            .collect();
        let mut book = Book::default();
        let mut cut = rest(1, &[], &[("6000", "1")]);
        cut.bids = rows;
        assert!(book.seed(&cut));
        let edge = 5_001.0 - LEVELS as f64;
        let changes = [(edge - 1.0, 9.0), (edge, 2.0)];
        assert_eq!(book.change(change(1, 2, &changes)), Ok(true));
        assert_eq!(bids(&book).len(), LEVELS);
        assert_eq!(bids(&book).last(), Some(&(edge, 2.0)));
        // The whole ask side was there, so a level far away is known.
        let mut far = change(2, 3, &[]);
        far.asks = vec![(9_000.0, 1.0)];
        assert_eq!(book.change(far), Ok(true));
        assert_eq!(book.levels.unwrap().asks.levels.len(), 2);
    }

    #[test]
    fn crossed_prices_lose_the_book() {
        let mut book = Book::default();
        assert!(book.seed(&rest(1, &[("99", "1")], &[("101", "1")])));
        assert_eq!(book.change(change(1, 2, &[(101.0, 1.0)])), Err(()));
        assert!(book.levels.is_none() && book.log.is_some());
    }

    #[test]
    fn rest_books_stay_within_their_share_and_heed_a_refusal() {
        let mut allowance = Allowance {
            sent: VecDeque::new(),
            paused: None,
        };
        let start = Instant::now();
        for _ in 0..REQUESTS_PER_MINUTE {
            assert_eq!(allowance.take(start), Ok(()));
        }
        assert_eq!(allowance.take(start), Err(start + MINUTE));
        assert_eq!(allowance.take(start + MINUTE), Ok(()));
        let until = start + MINUTE * 3;
        allowance.paused = Some(until);
        assert_eq!(allowance.take(start + MINUTE * 2), Err(until));
        assert_eq!(allowance.take(until), Ok(()));
    }
}
