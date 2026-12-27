//! One current-thread runtime per actual stock URL; no stock Value crosses it.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, LazyLock,
    },
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use parking_lot::{Mutex, RwLock};
use tokio::{
    sync::{broadcast, oneshot, watch, Notify},
    time::Instant,
};

use crate::{
    exchanges::traits::ExchangeError,
    models::Liquidation,
    orderbook::{BookAmountMode, BookPolicy},
    realtime::{
        DeliveryState, LiquidationBatch, Publication, RealtimeChannel, RealtimeReceiver,
        RealtimeSubscription, RealtimeUpdate, StatisticsRowUpdate, StatisticsUpdate, UpdateFilter,
        ALL_MARKETS,
    },
};

use super::{
    convert::{convert_book_to_depth, convert_candles, convert_trades},
    liquidations::{self, LiquidationMarket},
    owner::CatalogSnapshot,
    stream::{
        control::{LiveEvent, UnsubscribeMode},
        statistics::StatisticsFeed,
        LiveChannel, LiveProvider, LiveSpec, PreparedTopic,
    },
    venue::Venue,
};

const BROADCAST_CAPACITY: usize = 512;
/// Ceiling on upstream connections of all venues together. The per-venue
/// budgets below sum to at most this, so the ceiling is never what refuses a
/// venue that is within its own budget.
pub(super) const MAX_OWNERS: usize = 131;
const MAX_SHARED_FEEDS: usize = 200;
/// Bitfinex's public connection limit is 30 native subscriptions.
const BITFINEX_FEEDS: usize = 30;

/// Upstream connections `venue` may hold at once. A venue that opens one
/// connection per feed (Binance, Extended) can otherwise take every owner and
/// refuse another venue's first subscription.
pub(super) fn owner_budget(venue: Venue) -> usize {
    let connections = venue.live_connections();
    match venue {
        // Ferris's own sockets count against the same limit.
        Venue::Hyperliquid => crate::hyperliquid::budget().viewer_connections(connections),
        _ => connections,
    }
}

/// Feeds one upstream connection of `venue` carries, for disclosure.
pub(super) fn feeds_per_owner(venue: Venue) -> usize {
    match venue {
        // Stock allocates a URL slot per Binance feed; Extended has one URL
        // per market and channel.
        Venue::Binance | Venue::Extended => 1,
        Venue::Bitfinex => BITFINEX_FEEDS,
        _ => MAX_SHARED_FEEDS,
    }
}

/// Admission of one more upstream connection for `venue`, which already
/// holds `held` of the hub's `total`.
fn admit_owner(venue: Venue, held: usize, total: usize) -> Result<(), ExchangeError> {
    let budget = owner_budget(venue);
    if held >= budget {
        return Err(capacity(&format!(
            "{}: live connection budget reached ({budget} upstream connections in use); release a subscription and retry",
            venue.public_id()
        )));
    }
    if total >= MAX_OWNERS {
        return Err(capacity("live URL owner limit reached"));
    }
    Ok(())
}
const UNSUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(10);
const INITIAL_RECONNECT: Duration = Duration::from_millis(500);
const MAX_RECONNECT: Duration = Duration::from_secs(15);
/// Silence after which a connection that carries an order book is replaced, on
/// the venues `silence_is_death` names. Extended repeats the full book every
/// minute whatever the market does, so the limit has to exceed 60 seconds;
/// Binance and Aster push a changed book several times a second. Trades and
/// candles may be silent for minutes and never start this clock.
const BOOK_SILENCE: Duration = Duration::from_secs(75);
/// A thin book can really be unchanged for longer than `BOOK_SILENCE`. Each
/// replacement that did not help doubles the limit up to this one.
const MAX_BOOK_SILENCE: Duration = Duration::from_secs(600);

/// Venues without an application ping in stock (see `Protocol::HEARTBEAT` for
/// the others). The client's own Ping finds a peer that is gone; this finds one
/// that still answers it but no longer sends the book.
fn silence_is_death(venue: Venue) -> bool {
    matches!(venue, Venue::Binance | Venue::Aster | Venue::Extended)
}

/// The limit after a connection that lived for `lived` was replaced at `limit`.
fn next_silence(limit: Duration, lived: Duration) -> Duration {
    if lived > limit * 10 {
        BOOK_SILENCE
    } else {
        (limit * 2).min(MAX_BOOK_SILENCE)
    }
}

/// The stock client keeps every message hash a connection has ever awaited
/// and rebuilds a map of all of them for each frame, so frames get costlier
/// with every feed that came and went (measured: +0.6us per retained hash and
/// frame). Only a fresh connection drops them. The shared stream is restarted
/// once the hashes retained for retired feeds reach both this floor and
/// `RETAINED_HASH_RATIO` times the hashes still awaited, which bounds a frame
/// at a few times its cost on a fresh connection.
const RETAINED_HASH_FLOOR: usize = 512;
const RETAINED_HASH_RATIO: usize = 4;
/// Stock CCXT does not notice a connection that has gone silent, so a live
/// session does not prove its last book current. A feed that has been silent
/// for twice its longest pause so far is taken to be stalled, within these
/// bounds; before its second update, only the upper one applies.
const MIN_STALL: Duration = Duration::from_secs(1);
const MAX_STALL: Duration = Duration::from_secs(10);
/// How long an order book stays subscribed upstream after its last viewer
/// left, so a client that reconnects or switches back finds it live. A feed
/// that stalls goes at once: resubscribing is what recovers it. Trades and
/// candles go at once too: they are never replayed, so whoever comes back is
/// better served by a new subscription.
pub(super) const LINGER: Duration = Duration::from_secs(30);
/// Every feed of a connection makes each of its frames costlier (about 85us at
/// one feed, 290us at 100), so only this many may linger: a page's worth.
const MAX_LINGERING: usize = 32;

/// Shared, owned catalog cell for maintained statistics and book metadata. The coordinator
/// publishes a fresh snapshot after a REST catalog reload; the live feed merges
/// newly listed markets without restarting the shared URL. Owned Ferris rows
/// only — never a stock `Value` or a second book copy.
#[derive(Clone)]
pub(crate) struct CatalogWatch {
    cell: Arc<RwLock<Arc<CatalogSnapshot>>>,
}

impl CatalogWatch {
    pub(crate) fn new(snapshot: Arc<CatalogSnapshot>) -> Self {
        Self {
            cell: Arc::new(RwLock::new(snapshot)),
        }
    }

    pub(crate) fn publish(&self, snapshot: Arc<CatalogSnapshot>) {
        *self.cell.write() = snapshot;
    }

    pub(crate) fn load(&self) -> Arc<CatalogSnapshot> {
        Arc::clone(&self.cell.read())
    }
}

// The stock registry is process-global, including across CcxtService instances.
static URL_OWNERS: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(|| Mutex::new(HashSet::new()));

pub(super) struct LiveHub {
    state: Mutex<HubState>,
    linger: Duration,
}

#[derive(Default)]
struct HubState {
    owners: HashMap<String, Arc<UrlOwner>>,
    stopped: bool,
}

struct UrlOwner {
    venue: Venue,
    control: Arc<Mutex<Control>>,
    changed: Arc<Notify>,
    stop: watch::Sender<bool>,
    finished: watch::Receiver<bool>,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

struct Control {
    accepting: bool,
    linger: Duration,
    feeds: HashMap<String, Arc<Feed>>,
}

impl Control {
    /// Drop every feed that neither has a viewer nor lingers.
    fn prune(&mut self) {
        let (now, linger) = (Instant::now(), self.linger);
        self.feeds.retain(|_, feed| {
            feed.viewed() || feed.lingers_until(linger).is_some_and(|until| now < until)
        });
        let lingering = self.feeds.values().filter(|feed| !feed.viewed()).count();
        for _ in MAX_LINGERING..lingering {
            self.evict();
        }
    }

    /// When the first lingering feed is due to go.
    fn lapse(&self) -> Option<Instant> {
        self.feeds
            .values()
            .filter(|feed| !feed.viewed())
            .filter_map(|feed| feed.lingers_until(self.linger))
            .min()
    }

    /// Give up the feed that has lingered longest, if any does.
    fn evict(&mut self) -> bool {
        let oldest = self
            .feeds
            .iter()
            .filter(|(_, feed)| !feed.viewed())
            .min_by_key(|(_, feed)| *feed.delivery.left_at.lock())
            .map(|(key, _)| key.clone());
        oldest.is_some_and(|key| self.feeds.remove(&key).is_some())
    }

    /// `None` while anyone is watching, otherwise when the last viewer left.
    /// A connection without feeds is already closing and sorts first.
    fn idle_since(&self) -> Option<Option<Instant>> {
        self.feeds.values().try_fold(None, |last, feed| {
            (!feed.viewed()).then(|| last.max(*feed.delivery.left_at.lock()))
        })
    }
}

struct Feed {
    spec: Arc<LiveSpec>,
    sender: broadcast::Sender<Publication>,
    delivery: Arc<DeliveryState>,
    /// Last published order book. Replacing and publishing, like reading and
    /// attaching, happen under this lock, so a joiner sees each book exactly
    /// once. Empty once its epoch has ended.
    latest: Mutex<Option<Latest>>,
    /// Recent forced executions of this feed, for late joiners. Appending and
    /// publishing, like snapshotting and attaching, happen under this lock, so
    /// a joiner sees each row exactly once. Gone with the feed: not history.
    liquidations: Mutex<VecDeque<Liquidation>>,
    /// First-book deadlines missed in a row, across sessions. Each one doubles
    /// the next, so a market without a book cannot keep disturbing the feeds it
    /// shares a connection with.
    missed_books: AtomicU32,
}

struct Latest {
    publication: Publication,
    at: Instant,
    /// Longest time between two publications of this epoch.
    pause: Option<Duration>,
}

impl Latest {
    fn after(previous: Option<Self>, publication: Publication) -> Self {
        let at = Instant::now();
        let pause = previous.map(|last| (at - last.at).max(last.pause.unwrap_or_default()));
        Self {
            publication,
            at,
            pause,
        }
    }

    /// When the feed counts as stalled unless it publishes again.
    fn stalls_at(&self) -> Instant {
        self.at
            + self
                .pause
                .map_or(MAX_STALL, |pause| (pause * 2).clamp(MIN_STALL, MAX_STALL))
    }
}

impl Feed {
    /// Attach one viewer. A feed its connection still owns can always take
    /// one, also when it lingers: it is released only by leaving `Control`.
    fn viewer(&self, changed: Arc<Notify>, liquidations: bool) -> RealtimeReceiver {
        let latest = self.latest.lock();
        let retained = self.liquidations.lock();
        let receiver =
            RealtimeReceiver::new(self.sender.subscribe(), Arc::clone(&self.delivery), changed);
        if liquidations {
            receiver
                .with_filter(UpdateFilter::Liquidations)
                .with_initial(Some(Publication::new(RealtimeUpdate::Liquidations(
                    Arc::new(LiquidationBatch {
                        snapshot: true,
                        rows: retained.iter().cloned().collect(),
                    }),
                ))))
        } else {
            receiver.with_filter(UpdateFilter::Market).with_initial(
                latest
                    .as_ref()
                    .filter(|book| Instant::now() < book.stalls_at())
                    .map(|book| book.publication.clone()),
            )
        }
    }

    fn viewed(&self) -> bool {
        self.delivery.viewers.load(Ordering::Acquire) != 0
    }

    /// Until when the feed stays subscribed without a viewer: the end of its
    /// grace period, or before it when the feed stalls. Only a feed with a
    /// book to hand to whoever comes back lingers.
    fn lingers_until(&self, linger: Duration) -> Option<Instant> {
        let stalls_at = self.latest.lock().as_ref()?.stalls_at();
        let left_at = (*self.delivery.left_at.lock())?;
        Some(stalls_at.min(left_at + linger))
    }

    /// End the current epoch. What it published is no longer replayed.
    fn end_epoch(&self) -> u64 {
        *self.latest.lock() = None;
        self.delivery.epoch.fetch_add(1, Ordering::AcqRel) + 1
    }
}

impl HubState {
    /// Close the longest idle connection whose going lets `spec` be admitted,
    /// and return its completion. Without a free slot only one at the same
    /// base URL helps.
    fn retire_idle(&self, spec: &LiveSpec, slot_free: bool) -> Option<watch::Receiver<bool>> {
        let (_, owner) = self
            .owners
            .iter()
            .filter(|(url, owner)| {
                owner.venue == spec.venue
                    && (slot_free
                        || url
                            .rsplit_once('/')
                            .is_some_and(|(base, _)| base == spec.url))
            })
            .filter_map(|(_, owner)| Some((owner.control.lock().idle_since()?, owner)))
            .min_by_key(|(since, _)| *since)?;
        let mut control = owner.control.lock();
        control.accepting = false;
        control.feeds.clear();
        owner.stop.send_replace(true);
        Some(owner.finished.clone())
    }
}

impl LiveHub {
    pub(super) fn new(linger: Duration) -> Self {
        Self {
            state: Mutex::default(),
            linger,
        }
    }

    pub(super) async fn subscribe(
        &self,
        prepared: PreparedTopic,
    ) -> Result<RealtimeSubscription, ExchangeError> {
        let PreparedTopic {
            spec,
            topic,
            levels,
            client_key,
            liquidations,
        } = prepared;
        let mode = BookAmountMode::parse(&topic.params)?;
        // Only book viewers bound the depth the owner has to convert.
        let depth = if spec.channel == LiveChannel::Client(RealtimeChannel::OrderBook) {
            levels
        } else {
            0
        };
        loop {
            let waiting = {
                let mut hub = self.state.lock();
                if hub.stopped {
                    return Err(stopped());
                }
                hub.owners.retain(|_, owner| !*owner.finished.borrow());
                // A fixed Binance feed retains its allocated slot across viewers.
                for owner in hub.owners.values() {
                    if let Some(receiver) = owner.attach_existing(&spec.key, liquidations) {
                        return Ok(RealtimeSubscription {
                            key: client_key,
                            topic,
                            levels_limit: levels,
                            receiver: receiver.with_book_amount_mode(mode).with_book_depth(depth),
                        });
                    }
                }
                let url = if let Some(slots) = spec.slots {
                    (0..slots)
                        .map(|slot| format!("{}/{slot}", spec.url))
                        .find(|url| !hub.owners.contains_key(url))
                } else {
                    Some(spec.url.clone())
                };
                if let Some(owner) = url.as_ref().and_then(|url| hub.owners.get(url)) {
                    if let Some(receiver) = owner.attach(Arc::clone(&spec), liquidations)? {
                        return Ok(RealtimeSubscription {
                            key: client_key,
                            topic,
                            levels_limit: levels,
                            receiver: receiver.with_book_amount_mode(mode).with_book_depth(depth),
                        });
                    }
                    Some(owner.finished.clone())
                } else {
                    let held = hub
                        .owners
                        .values()
                        .filter(|owner| owner.venue == spec.venue)
                        .count();
                    let slot_free = url.is_some();
                    let admitted = url
                        .ok_or_else(|| capacity("all stock Binance URL slots are in use"))
                        .and_then(|url| {
                            admit_owner(spec.venue, held, hub.owners.len()).map(|()| url)
                        });
                    match admitted {
                        Ok(url) => {
                            let slot = spec
                                .slots
                                .and_then(|_| url.rsplit('/').next()?.parse().ok());
                            let (owner, receiver) = UrlOwner::start(
                                url.clone(),
                                slot,
                                Arc::clone(&spec),
                                liquidations,
                                self.linger,
                            )?;
                            hub.owners.insert(url, Arc::new(owner));
                            return Ok(RealtimeSubscription {
                                key: client_key,
                                topic,
                                levels_limit: levels,
                                receiver: receiver
                                    .with_book_amount_mode(mode)
                                    .with_book_depth(depth),
                            });
                        }
                        // Demand comes before a connection nobody is watching.
                        Err(refusal) => Some(hub.retire_idle(&spec, slot_free).ok_or(refusal)?),
                    }
                }
            };
            if let Some(mut finished) = waiting {
                let _ = finished.wait_for(|done| *done).await;
            }
        }
    }

    pub(super) async fn shutdown(&self) -> Result<(), ExchangeError> {
        let owners = {
            let mut hub = self.state.lock();
            hub.stopped = true;
            hub.owners.values().cloned().collect::<Vec<_>>()
        };
        for owner in &owners {
            owner.stop.send_replace(true);
        }
        for owner in &owners {
            let mut finished = owner.finished.clone();
            let _ = finished.wait_for(|done| *done).await;
        }
        self.state.lock().owners.clear();
        let mut result = Ok(());
        for owner in owners {
            let task = owner.task.lock().take();
            if let Some(task) = task {
                if let Err(error) = task.await {
                    result = Err(ExchangeError::Internal(format!(
                        "CCXT live supervisor failed: {error}"
                    )));
                }
            }
        }
        result
    }
}

impl UrlOwner {
    fn start(
        url: String,
        slot: Option<usize>,
        spec: Arc<LiveSpec>,
        liquidations: bool,
        linger: Duration,
    ) -> Result<(Self, RealtimeReceiver), ExchangeError> {
        let reservation = UrlReservation::acquire(&url)?;
        let venue = spec.venue;
        let changed = Arc::new(Notify::new());
        let (feed, receiver) = new_feed(Arc::clone(&spec), Arc::clone(&changed), liquidations);
        let control = Arc::new(Mutex::new(Control {
            accepting: true,
            linger,
            feeds: HashMap::from([(spec.key.clone(), feed)]),
        }));
        let (stop, stopping) = watch::channel(false);
        let (finished_tx, finished) = watch::channel(false);
        let worker_control = Arc::clone(&control);
        let worker_changed = Arc::clone(&changed);
        let worker_stop = stop.clone();
        let task = tokio::spawn(async move {
            let _completion = OwnerCompletion {
                control: Arc::clone(&worker_control),
                reservation: Some(reservation),
                finished: finished_tx,
            };
            run_url(
                &url,
                slot,
                worker_control,
                worker_changed,
                worker_stop,
                stopping,
            )
            .await;
        });
        Ok((
            Self {
                venue,
                control,
                changed,
                stop,
                finished,
                task: Mutex::new(Some(task)),
            },
            receiver,
        ))
    }

    fn attach_existing(&self, key: &str, liquidations: bool) -> Option<RealtimeReceiver> {
        let mut control = self.control.lock();
        if !control.accepting {
            return None;
        }
        control.prune();
        let feed = control.feeds.get(key)?;
        Some(feed.viewer(Arc::clone(&self.changed), liquidations))
    }

    fn attach(
        &self,
        spec: Arc<LiveSpec>,
        liquidations: bool,
    ) -> Result<Option<RealtimeReceiver>, ExchangeError> {
        let mut control = self.control.lock();
        if !control.accepting {
            return Ok(None);
        }
        // Demand comes before a feed nobody is watching.
        control.prune();
        control
            .feeds
            .retain(|_, feed| feed.viewed() || feed.spec.hash != spec.hash);
        if control
            .feeds
            .values()
            .any(|feed| feed.spec.venue != spec.venue || feed.spec.hash == spec.hash)
        {
            return Err(ExchangeError::UnsupportedFeature(
                "stock CCXT cannot maintain these conflicting acquisitions at the same URL".into(),
            ));
        }
        let maximum = if spec.venue == Venue::Bitfinex {
            BITFINEX_FEEDS
        } else {
            MAX_SHARED_FEEDS
        };
        if control.feeds.len() >= maximum && !control.evict() {
            return Err(capacity("shared live URL subscription limit reached"));
        }
        let (feed, receiver) = new_feed(spec, Arc::clone(&self.changed), liquidations);
        control.feeds.insert(feed.spec.key.clone(), feed);
        self.changed.notify_one();
        Ok(Some(receiver))
    }
}

impl Drop for UrlOwner {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}

struct OwnerCompletion {
    control: Arc<Mutex<Control>>,
    reservation: Option<UrlReservation>,
    finished: watch::Sender<bool>,
}

impl Drop for OwnerCompletion {
    fn drop(&mut self) {
        let mut control = self.control.lock();
        control.accepting = false;
        control.feeds.clear();
        drop(control);
        self.reservation.take();
        self.finished.send_replace(true);
    }
}

struct SessionThread {
    thread: Option<thread::JoinHandle<()>>,
    stop: watch::Sender<bool>,
}

impl Drop for SessionThread {
    fn drop(&mut self) {
        if let Some(thread) = self.thread.take() {
            self.stop.send_replace(true);
            let _ = thread.join();
        }
    }
}

fn new_feed(
    spec: Arc<LiveSpec>,
    changed: Arc<Notify>,
    liquidations: bool,
) -> (Arc<Feed>, RealtimeReceiver) {
    let (sender, _) = broadcast::channel(BROADCAST_CAPACITY);
    let feed = Arc::new(Feed {
        spec,
        sender,
        delivery: Arc::new(DeliveryState::default()),
        latest: Mutex::new(None),
        liquidations: Mutex::new(VecDeque::new()),
        missed_books: AtomicU32::new(0),
    });
    let receiver = feed.viewer(changed, liquidations);
    (feed, receiver)
}

struct UrlReservation(String);

impl UrlReservation {
    fn acquire(url: &str) -> Result<Self, ExchangeError> {
        if !URL_OWNERS.lock().insert(url.to_string()) {
            return Err(ExchangeError::Internal(
                "another CCXT service already owns this stock URL".into(),
            ));
        }
        Ok(Self(url.to_string()))
    }
}

impl Drop for UrlReservation {
    fn drop(&mut self) {
        ccxt_pro::pro::ws_client::drop_client(&self.0);
        URL_OWNERS.lock().remove(&self.0);
    }
}

/// How long a subscribed book may take to deliver first, while the connection
/// itself works. `None` where it is the only feed of its connection.
fn first_book_wait(venue: Venue) -> Option<Duration> {
    match venue {
        Venue::Binance | Venue::Extended => None,
        // No snapshot on subscribe: the first frame is the next change.
        Venue::Kucoin => Some(Duration::from_secs(75)),
        _ => Some(Duration::from_secs(10)),
    }
}

struct ActiveFeed {
    feed: Arc<Feed>,
    epoch: u64,
    ready: bool,
    /// When the subscription was last queued.
    requested: tokio::time::Instant,
    /// Books only: when the first one is overdue.
    book_deadline: Option<tokio::time::Instant>,
    retained: Option<ccxt::Value>,
    /// Statistics only: last delivered stock ticker cache value per symbol. The
    /// held `Arc` keeps pointer identity meaningful (no ABA) and lets unchanged
    /// rows keep their prior receipts.
    ticker_marks: HashMap<String, ccxt::Value>,
    /// Statistics only: catalog generation and the native-id index it was built
    /// with, so newly listed markets resolve without restarting the URL.
    catalog: Option<Arc<CatalogSnapshot>>,
    market_index: HashMap<String, usize>,
    book_policy: Option<BookPolicy>,
}

impl ActiveFeed {
    fn new(feed: Arc<Feed>) -> Self {
        let epoch = feed.end_epoch();
        Self {
            feed,
            epoch,
            ready: false,
            requested: tokio::time::Instant::now(),
            book_deadline: None,
            retained: None,
            ticker_marks: HashMap::new(),
            catalog: None,
            market_index: HashMap::new(),
            book_policy: None,
        }
    }

    /// Start the wait for the first book of a subscription queued at `now`.
    fn await_book(&mut self, now: tokio::time::Instant) {
        self.requested = now;
        self.extend_book_wait(now);
    }

    fn extend_book_wait(&mut self, now: tokio::time::Instant) {
        let missed = self.feed.missed_books.load(Ordering::Relaxed).min(6);
        self.book_deadline = first_book_wait(self.feed.spec.venue)
            .filter(|_| self.feed.spec.channel == LiveChannel::Client(RealtimeChannel::OrderBook))
            .map(|wait| now + wait * (1 << missed));
    }

    fn publish(&self, update: RealtimeUpdate, book_depth: usize) {
        let publication = Publication {
            book_depth,
            ..Publication::at(self.epoch, update)
        };
        let mut latest = self.feed.latest.lock();
        // A book is complete state; trades and candles are increments a joiner
        // would read as new.
        if matches!(publication.update, RealtimeUpdate::OrderBook(_)) {
            *latest = Some(Latest::after(latest.take(), publication.clone()));
        }
        let _ = self.feed.sender.send(publication);
    }

    /// Retain and publish forced executions. A print the venue replays (a
    /// trade snapshot after reconnect) is recognised by its native id and not
    /// published twice.
    fn publish_liquidations(&self, rows: Vec<Liquidation>) {
        let mut retained = self.feed.liquidations.lock();
        let rows: Vec<Liquidation> = rows
            .into_iter()
            .filter(|row| {
                row.id.is_none()
                    || !retained.iter().any(|seen| {
                        seen.id == row.id && seen.exchange_market_id == row.exchange_market_id
                    })
            })
            .collect();
        if rows.is_empty() {
            return;
        }
        for row in &rows {
            if retained.len() == liquidations::RETAINED_ROWS {
                retained.pop_front();
            }
            retained.push_back(row.clone());
        }
        let _ = self.feed.sender.send(Publication::at(
            self.epoch,
            RealtimeUpdate::Liquidations(Arc::new(LiquidationBatch {
                snapshot: false,
                rows,
            })),
        ));
    }

    fn invalidate(&mut self) {
        self.ready = false;
        self.book_deadline = None;
        self.epoch = self.feed.end_epoch();
        // A new epoch/reconnect means the stock cache is cleared and rebuilt:
        // stale pointer marks would otherwise suppress the fresh baseline.
        self.ticker_marks.clear();
        self.catalog = None;
        self.market_index.clear();
        self.book_policy = None;
    }
}

struct RetiringFeed {
    spec: Arc<LiveSpec>,
    deadline: tokio::time::Instant,
}

enum SessionExit {
    Stop,
    Reconnect(ExchangeError),
    /// `Reconnect` because nothing came within the book silence limit.
    Silent(ExchangeError),
    Reconfigure(Venue),
    /// Too many retired message hashes are retained by the stock client.
    Recycle(Venue),
}

fn desired_feeds(control: &Mutex<Control>) -> Vec<Arc<Feed>> {
    let mut control = control.lock();
    control.prune();
    if control.feeds.is_empty() {
        control.accepting = false;
    }
    control.feeds.values().cloned().collect()
}

/// Resolves when a lingering feed is due to go. `lapse` is when to look first.
/// Every update postpones a stall, so this looks again by itself: ending the
/// session's `select!` cancels `ws_run`, and with it a REST book snapshot some
/// other feed may be waiting for.
async fn lapsed(control: &Mutex<Control>, lapse: &mut Option<Instant>) {
    while let Some(at) = *lapse {
        tokio::time::sleep_until(at).await;
        *lapse = control.lock().lapse();
        if lapse.is_some_and(|at| at <= Instant::now()) {
            return;
        }
    }
    std::future::pending().await
}

/// A session that lived this long, or delivered data for `HEALTHY_DATA`, was a
/// working one: the next dial starts the backoff over.
const HEALTHY_LIFE: Duration = Duration::from_secs(30);
const HEALTHY_DATA: Duration = Duration::from_secs(5);

fn was_healthy(lived: Duration, delivering: Option<Duration>) -> bool {
    lived > HEALTHY_LIFE || delivering.is_some_and(|time| time >= HEALTHY_DATA)
}

async fn run_url(
    url: &str,
    slot: Option<usize>,
    control: Arc<Mutex<Control>>,
    changed: Arc<Notify>,
    stopping: watch::Sender<bool>,
    mut stop: watch::Receiver<bool>,
) {
    let mut delay = INITIAL_RECONNECT;
    let mut silence = BOOK_SILENCE;
    loop {
        let desired = desired_feeds(&control);
        let Some(first) = desired.first() else {
            break;
        };
        if *stop.borrow() {
            break;
        }
        // Apex's URL timestamp belongs to a connection, not a catalog or feed.
        // Reserve/share the stable base URL, but drive and clean up the actual
        // timestamped stock client on every reconnect. KuCoin's public URL is
        // likewise minted per connection from a REST negotiation with an
        // expiring token, so renegotiate it for every session.
        let mut worker_url = if first.spec.venue == Venue::Apex {
            super::venues::apex::stream::session_url(url)
        } else {
            url.to_string()
        };
        let worker_control = Arc::clone(&control);
        let worker_changed = Arc::clone(&changed);
        let mut worker_stop = stop.clone();
        let (reply, response) = oneshot::channel();
        let started = Instant::now();
        // Every reconnect gets a new OS thread as well as a new runtime: the
        // stock deferred coroutine queue is thread-local and not cancellable.
        let thread = thread::Builder::new()
            .name(format!("ccxt-{}-live", first.spec.venue.public_id()))
            // Stock Binance's dev-profile dynamic dispatcher uses ~1.2 MiB
            // per nested poll; registration/seed dispatch exceeds 2 MiB.
            // KuCoin's larger unified dispatcher needs the same headroom.
            .stack_size(
                if matches!(first.spec.venue, Venue::Binance | Venue::Kucoin) {
                    8 * 1024 * 1024
                } else {
                    2 * 1024 * 1024
                },
            )
            .spawn(move || {
                let mut first_data = None;
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    match tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                    {
                        Ok(runtime) => {
                            let exit = runtime.block_on(run_session(
                                &mut worker_url,
                                slot,
                                silence,
                                &worker_control,
                                &worker_changed,
                                &mut worker_stop,
                                &mut first_data,
                            ));
                            // Drop stock reader/writer/keepalive tasks before a
                            // replacement can use the same registry URL.
                            drop(runtime);
                            exit
                        }
                        Err(error) => {
                            SessionExit::Reconnect(ExchangeError::Internal(error.to_string()))
                        }
                    }
                }));
                ccxt_pro::pro::ws_client::drop_client(&worker_url);
                let exit = result.unwrap_or_else(|panic| {
                    SessionExit::Reconnect(super::stream::panic_error(panic))
                });
                let _ = reply.send((exit, first_data));
            });
        let thread = match thread {
            Ok(thread) => thread,
            Err(error) => {
                for feed in desired {
                    publish_error(&feed, error.to_string());
                }
                break;
            }
        };
        let mut session = SessionThread {
            thread: Some(thread),
            stop: stopping.clone(),
        };
        let (exit, first_data) = response.await.unwrap_or((SessionExit::Stop, None));
        // The reply is the thread's final action. Joining also runs its TLS
        // destructors; cancellation of this supervisor joins via SessionThread.
        if let Some(thread) = session.thread.take() {
            let _ = thread.join();
        }
        if matches!(exit, SessionExit::Silent(_)) {
            silence = next_silence(silence, started.elapsed());
        }
        match exit {
            SessionExit::Stop => break,
            SessionExit::Reconfigure(venue) => {
                for feed in desired_feeds(&control) {
                    publish_error(
                        &feed,
                        format!("{}: restarting shared stream after feed removal (reconnect-only policy)", venue.public_id()),
                    );
                }
                // Normal demand changes are not transport failures. Invalidate
                // continuity but do not accumulate exponential reconnect delay.
                delay = INITIAL_RECONNECT;
            }
            SessionExit::Recycle(venue) => {
                for feed in desired_feeds(&control) {
                    publish_error(
                        &feed,
                        format!(
                            "{}: restarting shared stream to release retired subscriptions",
                            venue.public_id()
                        ),
                    );
                }
                // Housekeeping, not a transport failure: reconnect immediately.
                delay = INITIAL_RECONNECT;
            }
            SessionExit::Reconnect(error) | SessionExit::Silent(error) => {
                for feed in desired_feeds(&control) {
                    publish_error(&feed, error.to_string());
                }
                if was_healthy(
                    started.elapsed(),
                    first_data.map(|at: Instant| at.elapsed()),
                ) {
                    delay = INITIAL_RECONNECT;
                }
                // A change in demand does not shorten the wait: every newcomer
                // would cost a dial and double the delay for all. Only the last
                // viewer leaving ends it.
                let retry = tokio::time::Instant::now() + delay;
                loop {
                    tokio::select! {
                        _ = stop.changed() => break,
                        _ = changed.notified() => if desired_feeds(&control).is_empty() { break },
                        _ = tokio::time::sleep_until(retry) => break,
                    }
                }
                delay = (delay * 2).min(MAX_RECONNECT);
            }
        }
    }
}

fn publish_error(feed: &Feed, message: String) {
    let _ = feed.sender.send(Publication::at(
        feed.end_epoch(),
        RealtimeUpdate::Error(message.into()),
    ));
}

/// Dialling includes TCP, TLS and the upgrade; a peer that accepts and then
/// says nothing would otherwise hold the connection for ever.
const DIAL_TIMEOUT: Duration = Duration::from_secs(10);

async fn dial(provider: &LiveProvider, url: &str) -> Result<(), ExchangeError> {
    // Giving up mid-dial strands the stock slot (see `LiveProvider::connect`);
    // the session ends with it and the worker drops the slot.
    tokio::time::timeout(DIAL_TIMEOUT, provider.connect(url))
        .await
        .unwrap_or_else(|_| {
            Err(ExchangeError::UpstreamRequest(format!(
                "websocket dial timed out after {}s",
                DIAL_TIMEOUT.as_secs()
            )))
        })
}

/// Subscribe a feed again in place, dropping what stock holds for it; every
/// other feed of the connection keeps running.
fn resubscribe(
    provider: &mut LiveProvider,
    url: &str,
    current: &mut ActiveFeed,
) -> Result<(), ExchangeError> {
    current.invalidate();
    provider.clear_retained(current.retained.take());
    provider.clear_feed(&current.feed.spec);
    provider.expire_unsubscribe(url, &current.feed.spec);
    provider.enqueue(&current.feed.spec, false)?;
    current.await_book(tokio::time::Instant::now());
    Ok(())
}

/// Unsubscribe a feed and drop what is held for it.
fn retire(
    provider: &mut LiveProvider,
    active: &mut HashMap<String, ActiveFeed>,
    retiring: &mut HashMap<String, RetiringFeed>,
    key: String,
) -> Result<(), ExchangeError> {
    let mut old = active.remove(&key).expect("active key");
    old.invalidate();
    provider.clear_retained(old.retained.take());
    provider.clear_feed(&old.feed.spec);
    provider.enqueue(&old.feed.spec, true)?;
    retiring.insert(
        key,
        RetiringFeed {
            spec: Arc::clone(&old.feed.spec),
            deadline: tokio::time::Instant::now() + UNSUBSCRIBE_TIMEOUT,
        },
    );
    Ok(())
}

async fn run_session(
    url: &mut String,
    slot: Option<usize>,
    silence: Duration,
    control: &Mutex<Control>,
    changed: &Notify,
    stop: &mut watch::Receiver<bool>,
    first_data: &mut Option<Instant>,
) -> SessionExit {
    let desired = desired_feeds(control);
    let Some(first) = desired.first() else {
        return SessionExit::Stop;
    };
    if *stop.borrow() {
        return SessionExit::Stop;
    }
    let mut provider = LiveProvider::new(&first.spec, slot);
    if first.spec.venue == Venue::Kucoin {
        // Negotiate on the same isolated worker as the stock driver. Shutdown
        // can cancel HTTP; once negotiated, the worker always cleans up the
        // actual tokenized registry key, including on panic.
        let negotiated = tokio::select! {
            biased;
            _ = stop.changed() => return SessionExit::Stop,
            result = provider.session_url(&first.spec) => result,
        };
        match negotiated {
            Ok(session) => *url = session,
            Err(error) => return SessionExit::Reconnect(error),
        }
    }
    let url = url.as_str();
    provider.bind_url(url);
    // Dial before the reconcile loop: its select! cancels `ws_run`, which in
    // ccxt 4.5.93 must never happen mid-dial (see `LiveProvider::connect`).
    let connected = tokio::select! {
        biased;
        _ = stop.changed() => return SessionExit::Stop,
        result = dial(&provider, url) => result,
    };
    if let Err(error) = connected {
        return SessionExit::Reconnect(error);
    }
    let mut active: HashMap<String, ActiveFeed> = HashMap::new();
    let mut retiring: HashMap<String, RetiringFeed> = HashMap::new();
    let mut cache_routes: HashMap<i64, String> = HashMap::new();
    let mut hashes = Vec::new();
    let mut reconcile = true;
    let mut lapse = None;
    let mut last_data = tokio::time::Instant::now();
    let exit = 'session: loop {
        if *stop.borrow() {
            break SessionExit::Stop;
        }
        if reconcile {
            let desired = desired_feeds(control);
            if desired.is_empty() {
                break SessionExit::Stop;
            }
            let desired_keys: HashSet<_> =
                desired.iter().map(|feed| feed.spec.key.as_str()).collect();
            let removed: Vec<_> = active
                .iter()
                .filter(|(key, current)| {
                    !desired_keys.contains(key.as_str())
                        || desired
                            .iter()
                            .any(|feed| feed.spec.key == **key && !Arc::ptr_eq(feed, &current.feed))
                })
                .map(|(key, _)| key.clone())
                .collect();
            if let Some(feed) = removed.iter().map(|key| &active[key].feed).find(|feed| {
                LiveProvider::unsubscribe_mode(&feed.spec) == UnsubscribeMode::Reconnect
            }) {
                break SessionExit::Reconfigure(feed.spec.venue);
            }
            if retiring.len() + removed.len() > MAX_SHARED_FEEDS {
                break SessionExit::Reconnect(capacity("pending unsubscribe limit reached"));
            }
            for key in removed {
                if let Err(error) = retire(&mut provider, &mut active, &mut retiring, key) {
                    break 'session SessionExit::Reconnect(error);
                }
            }
            let now = tokio::time::Instant::now();
            for feed in desired {
                if active.contains_key(&feed.spec.key) {
                    continue;
                }
                // A native retirement cannot be cancelled locally: the peer
                // may already have processed it. Serialize re-add behind ACK,
                // while all unrelated hashes continue to run on this socket.
                if retiring.values().any(|retired| {
                    retired.spec.hash == feed.spec.hash
                        && LiveProvider::unsubscribe_mode(&retired.spec) == UnsubscribeMode::Native
                }) {
                    continue;
                }
                // A retiring Bitfinex channel still occupies a server slot: its
                // acknowledgement reconciles again and lets this feed in.
                if first.spec.venue == Venue::Bitfinex
                    && active.len() + retiring.len() >= BITFINEX_FEEDS
                {
                    continue;
                }
                if let Some(retired) = retiring.remove(&feed.spec.key) {
                    provider.expire_unsubscribe(url, &retired.spec);
                }
                provider.add_market(&feed.spec);
                if let Err(error) = provider.enqueue(&feed.spec, false) {
                    break 'session SessionExit::Reconnect(error);
                }
                let mut current = ActiveFeed::new(feed);
                current.await_book(now);
                active.insert(current.feed.spec.key.clone(), current);
            }
            cache_routes.retain(|_, key| active.contains_key(key));
            rebuild_hashes(&active, &retiring, &mut hashes);
            lapse = control.lock().lapse();
            reconcile = false;
            if recycle_due(retained_hashes(url, hashes.len()), hashes.len()) {
                break 'session SessionExit::Recycle(first.spec.venue);
            }
        }
        let deadline = retiring.values().map(|feed| feed.deadline).min();
        let book_deadline = active.values().filter_map(|feed| feed.book_deadline).min();
        let result = tokio::select! {
            biased;
            _ = stop.changed() => break SessionExit::Stop,
            _ = changed.notified() => { reconcile = true; continue; },
            _ = lapsed(control, &mut lapse) => { reconcile = true; continue; },
            _ = async {
                match book_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                let now = tokio::time::Instant::now();
                let mut renewed = Vec::new();
                for (key, current) in active.iter_mut().filter(|(_, feed)| feed.book_deadline.is_some_and(|at| at <= now)) {
                    current.feed.missed_books.fetch_add(1, Ordering::Relaxed);
                    let spec = Arc::clone(&current.feed.spec);
                    if spec.venue == Venue::Hyperliquid {
                        // A second subscribe is refused and sends no snapshot.
                        renewed.push(key.clone());
                        continue;
                    }
                    if LiveProvider::unsubscribe_mode(&spec) != UnsubscribeMode::Stock {
                        break 'session SessionExit::Reconnect(ExchangeError::UpstreamRequest(
                            format!("{}: no order book after subscribing to {}", spec.venue.public_id(), spec.symbol),
                        ));
                    }
                    if let Err(error) = resubscribe(&mut provider, url, current) {
                        break 'session SessionExit::Reconnect(error);
                    }
                }
                // Subscribed again once the acknowledgment is in.
                for key in renewed {
                    if let Err(error) = retire(&mut provider, &mut active, &mut retiring, key) {
                        break 'session SessionExit::Reconnect(error);
                    }
                }
                continue;
            },
            _ = async {
                match deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                let expired: Vec<_> = retiring.iter().filter(|(_, feed)| feed.deadline <= tokio::time::Instant::now()).map(|(key, _)| key.clone()).collect();
                for key in expired {
                    let retired = &retiring[&key];
                    if LiveProvider::unsubscribe_mode(&retired.spec) == UnsubscribeMode::Native {
                        break 'session SessionExit::Reconnect(ExchangeError::UpstreamRequest(
                            format!("{}: native unsubscribe acknowledgement timed out", retired.spec.venue.public_id()),
                        ));
                    }
                    let retired = retiring.remove(&key).expect("expired retirement");
                    provider.expire_unsubscribe(url, &retired.spec);
                    provider.clear_feed(&retired.spec);
                }
                rebuild_hashes(&active, &retiring, &mut hashes);
                if recycle_due(retained_hashes(url, hashes.len()), hashes.len()) {
                    break 'session SessionExit::Recycle(first.spec.venue);
                }
                continue;
            },
            _ = tokio::time::sleep_until(last_data + silence),
                if silence_is_death(first.spec.venue) && active.values().any(|current| current.feed.spec.channel == LiveChannel::Client(RealtimeChannel::OrderBook)) =>
            {
                // Received but not dispatched yet: this thread was busy.
                if ccxt_pro::pro::ws_client::get_client(url).is_some_and(|c| c.has_queued_messages()) {
                    last_data = tokio::time::Instant::now();
                    continue;
                }
                break SessionExit::Silent(ExchangeError::UpstreamRequest(format!(
                    "{}: no data for {}s on a connection with an order book",
                    first.spec.venue.public_id(),
                    silence.as_secs()
                )));
            },
            result = provider.next(url, &hashes) => result,
        };
        last_data = tokio::time::Instant::now();
        let mut kept = None;
        let result = match result {
            Ok(LiveEvent::Data(result)) => result,
            Ok(LiveEvent::Book(symbol)) => {
                kept = Some(symbol);
                ccxt::Value::Null
            }
            Ok(LiveEvent::Unsubscribed(hash)) => {
                let key = retiring
                    .iter()
                    .find(|(_, retired)| retired.spec.hash == hash)
                    .map(|(key, _)| key.clone());
                if let Some(key) = key {
                    let retired = retiring.remove(&key).expect("acknowledged retirement");
                    provider.expire_unsubscribe(url, &retired.spec);
                    provider.clear_feed(&retired.spec);
                    reconcile = true;
                }
                continue;
            }
            Err(ExchangeError::UpstreamRequest(message))
                if message.contains("[UnsubscribeError]") =>
            {
                ccxt::Value::Bool(true)
            }
            Err(error) => break SessionExit::Reconnect(error),
        };
        if result.as_bool() == Some(true) {
            // Some stock venues key acknowledgements only by symbol. A late ack
            // can remove a re-added feed: observe stock ownership and resubscribe,
            // invalidating its epoch without stopping another maintained hash.
            if let Some(client) = ccxt_pro::pro::ws_client::get_client(url) {
                for current in active.values_mut() {
                    if LiveProvider::unsubscribe_mode(&current.feed.spec) == UnsubscribeMode::Stock
                        && !client.is_subscribed(&current.feed.spec.hash)
                    {
                        if let Err(error) = resubscribe(&mut provider, url, current) {
                            break 'session SessionExit::Reconnect(error);
                        }
                    }
                }
                let completed: Vec<_> = retiring
                    .iter()
                    .filter(|(_, retired)| {
                        LiveProvider::unsubscribe_mode(&retired.spec) == UnsubscribeMode::Stock
                            && !client.is_subscribed(&retired.spec.hash)
                            && !client.is_subscribed(&retired.spec.unsubscribe_hash())
                    })
                    .map(|(key, _)| key.clone())
                    .collect();
                for key in completed {
                    let retired = retiring.remove(&key).expect("completed retirement");
                    provider.expire_unsubscribe(url, &retired.spec);
                    provider.clear_feed(&retired.spec);
                }
                rebuild_hashes(&active, &retiring, &mut hashes);
                if recycle_due(retained_hashes(url, hashes.len()), hashes.len()) {
                    break 'session SessionExit::Recycle(first.spec.venue);
                }
            }
            continue;
        }
        let raw = result
            .as_array()
            .filter(|rows| {
                rows.len() == 3 && rows[0].as_str().is_some() && rows[1].as_str().is_some()
            })
            .map(|rows| rows[2].clone())
            .unwrap_or(result);
        // A settled liquidation hash carries stock's latest row only. It is
        // the signal to read every unread row from the stock cache, exactly
        // once: the unread count is cleared by the next append, not by a read.
        if stock_liquidation_payload(&raw) {
            let unread = provider.new_liquidations();
            publish_stock_liquidations(&mut active, &unread.rows, unread.lost);
        }
        let cache_id = ccxt::value::get_value_k(&raw, "__cache_id").as_i64();
        let statistics_key = active
            .iter()
            .find(|(_, current)| {
                current.feed.spec.channel == LiveChannel::Statistics
                    && current.feed.spec.statistics_feed().recognizes(&raw)
            })
            .map(|(key, _)| key.clone());
        let key = if let Some(id) = cache_id {
            if let Some(key) = cache_routes.get(&id) {
                Some(key.clone())
            } else {
                let key = active
                    .iter()
                    .find(|(_, current)| {
                        ccxt::value::get_value_k(&provider.cache(&current.feed.spec), "__cache_id")
                            .as_i64()
                            == Some(id)
                    })
                    .map(|(key, _)| key.clone());
                if let Some(key) = &key {
                    cache_routes.insert(id, key.clone());
                }
                key
            }
        } else if statistics_key.is_some() {
            statistics_key
        } else {
            let named = ccxt::value::get_value_k(&raw, "symbol");
            let symbol = kept.as_deref().or(named.as_str());
            active
                .iter()
                .find(|(_, current)| {
                    current.feed.spec.channel == LiveChannel::Client(RealtimeChannel::OrderBook)
                        && symbol == Some(current.feed.spec.symbol.as_str())
                })
                .map(|(key, _)| key.clone())
        };
        let Some(current) = key.as_ref().and_then(|key| active.get_mut(key)) else {
            // Data already settled for a retired hash must not acquire a new
            // viewer's generation. Clear its stock payload while control finishes.
            for retired in retiring.values() {
                provider.clear_feed(&retired.spec);
            }
            continue;
        };
        let spec = Arc::clone(&current.feed.spec);
        if spec.channel != LiveChannel::Statistics && kept.is_none() {
            current.retained = Some(raw.clone());
        }
        // Convert only as deep as the deepest current viewer renders; the
        // stock book itself stays complete.
        let mut book_depth = usize::MAX;
        let mut forced = Vec::new();
        let mut first_book = None;
        let update = match spec.channel {
            LiveChannel::Client(RealtimeChannel::OrderBook) => {
                let demanded = current.feed.delivery.depth.required();
                let converted = if kept.is_some() {
                    match provider.kept_book(&spec, demanded) {
                        Some(book) => Ok(book),
                        None => continue,
                    }
                } else {
                    convert_book_to_depth(raw, &spec.symbol, demanded)
                };
                book_policy(current, &spec)
                    .and_then(|policy| {
                        converted.map(|(book, served)| {
                            book_depth = served;
                            book.with_policy(policy)
                        })
                    })
                    .map(|book| {
                        // Binance also resolves its REST seed, before a WS bridge. This
                        // observable gate excludes that seed; it does NOT claim to fix
                        // the user's accepted upstream post-bridge continuity defect.
                        if spec.venue == Venue::Binance && book.timestamp.is_none() {
                            return None;
                        }
                        Some(RealtimeUpdate::OrderBook(Arc::new(book)))
                    })
            }
            LiveChannel::Client(RealtimeChannel::Trades) => provider
                .incremental(&spec, raw)
                .and_then(|rows| convert_trades(spec.venue, rows, &spec.symbol))
                .map(|rows| {
                    if let Some(market) = &spec.liquidation {
                        forced = liquidations::from_trades(spec.venue, market, &rows);
                    }
                    (!rows.is_empty()).then(|| RealtimeUpdate::Trades(Arc::new(rows)))
                }),
            // Stock settles this hash with the latest row only; every row was
            // already read from the stock cache above.
            LiveChannel::Client(RealtimeChannel::Liquidations) => Ok(None),
            LiveChannel::Client(RealtimeChannel::Ohlcv) => provider
                .incremental(&spec, raw)
                .and_then(|rows| convert_candles(spec.venue, rows))
                .map(|rows| (!rows.is_empty()).then(|| RealtimeUpdate::Ohlcv(Arc::new(rows)))),
            LiveChannel::Statistics => {
                refresh_statistics_catalog(&mut provider, current, &spec);
                statistics_update(&provider, current, &spec).map(|rows| {
                    (!rows.is_empty())
                        .then(|| RealtimeUpdate::Statistics(Arc::new(StatisticsUpdate { rows })))
                })
            }
        };
        match update {
            Ok(Some(update)) => {
                if current.book_deadline.take().is_some() {
                    current.feed.missed_books.store(0, Ordering::Relaxed);
                    first_book = Some(current.requested);
                }
                current.ready = true;
                current.publish(update, book_depth);
                first_data.get_or_insert_with(Instant::now);
            }
            Ok(None) => {}
            Err(error) => break SessionExit::Reconnect(error),
        }
        if !forced.is_empty() {
            current.publish_liquidations(forced);
        }
        // First books come in about the order they were asked for. While they
        // keep coming, those asked for later are queued behind a slow link or a
        // REST seed, not lost.
        if let Some(requested) = first_book {
            let now = tokio::time::Instant::now();
            for waiting in active.values_mut() {
                if waiting.book_deadline.is_some() && waiting.requested >= requested {
                    waiting.extend_book_wait(now);
                }
            }
        }
    };
    end_session(&mut provider, &mut active, &retiring);
    exit
}

/// Release what a session holds in the process-wide stock store, which never
/// frees a cache cell: whatever is left in one outlives the connection.
fn end_session(
    provider: &mut LiveProvider,
    active: &mut HashMap<String, ActiveFeed>,
    retiring: &HashMap<String, RetiringFeed>,
) {
    for current in active.values_mut() {
        current.invalidate();
        provider.clear_retained(current.retained.take());
        provider.clear_feed(&current.feed.spec);
    }
    for retired in retiring.values() {
        provider.clear_feed(&retired.spec);
    }
    // One cache for every market of the URL, so no feed clears it on leaving.
    provider.clear_liquidations();
}

/// A plain array of stock liquidation structures (`contracts` is unique to
/// them among the payloads a market-data URL settles).
fn stock_liquidation_payload(raw: &ccxt::Value) -> bool {
    raw.as_array()
        .and_then(|rows| rows.first())
        .and_then(ccxt::Value::as_map)
        .is_some_and(|row| row.contains_key("contracts") && row.contains_key("info"))
}

/// Route stock liquidation structures to the liquidation feeds of this URL: a
/// per-market feed takes its own market's rows, the all-market feed takes all
/// of them and resolves each against the shared catalog. A row for a market
/// nobody watches is dropped; a malformed or unfilled row is skipped.
///
/// `lost` rows were evicted from the stock cache unread. The cache does not
/// say whose they were, so every liquidation feed of the URL is told, before
/// the surviving (newer) rows.
fn publish_stock_liquidations(
    active: &mut HashMap<String, ActiveFeed>,
    rows: &[ccxt::Value],
    lost: u64,
) {
    if rows.is_empty() && lost == 0 {
        return;
    }
    for current in active.values_mut() {
        let spec = Arc::clone(&current.feed.spec);
        if spec.channel != LiveChannel::Client(RealtimeChannel::Liquidations) {
            continue;
        }
        if lost > 0 {
            current.publish(RealtimeUpdate::LiquidationsDropped(lost), usize::MAX);
        }
        let catalog = spec.catalog.as_ref().map(|watch| watch.load());
        let all_markets = spec.symbol == ALL_MARKETS;
        let own_id = spec.market["id"].as_str().unwrap_or_default();
        let batch: Vec<Liquidation> = rows
            .iter()
            .filter_map(|row| {
                liquidations::from_stock(spec.venue, row, |native_id| {
                    if let Some(market) = &spec.liquidation {
                        return Some((**market).clone());
                    }
                    let snapshot = catalog.as_ref()?;
                    snapshot
                        .catalog
                        .entries()
                        .iter()
                        .find(|entry| {
                            entry.raw["contract"] == true
                                && entry.market.identity.as_ref().is_some_and(|identity| {
                                    identity.exchange_market_id == native_id
                                })
                        })
                        .map(|entry| LiquidationMarket::new(spec.venue, entry, snapshot.timestamp))
                })
            })
            .filter(|row| all_markets || row.exchange_market_id == own_id)
            .collect();
        if !batch.is_empty() {
            current.ready = true;
            current.publish_liquidations(batch);
        }
    }
}

/// Refresh conversion and liquidity semantics from the owned catalog. A changed
/// definition requires a new upstream snapshot; do not reinterpret retained
/// levels from a previous contract definition/RFQ regime.
fn book_policy(current: &mut ActiveFeed, spec: &LiveSpec) -> Result<BookPolicy, ExchangeError> {
    let snapshot = spec
        .book_catalog
        .as_ref()
        .ok_or_else(|| ExchangeError::Internal("book feed has no metadata watch".into()))?
        .load();
    if current.catalog.as_ref().map(|c| c.generation) != Some(snapshot.generation) {
        let market = snapshot
            .catalog
            .by_ccxt_symbol(&spec.symbol)
            .ok_or_else(|| {
                ExchangeError::UpstreamData("book market disappeared from catalog".into())
            })?;
        let policy = super::book::policy(spec.venue, market, snapshot.timestamp);
        if current
            .book_policy
            .as_ref()
            .is_some_and(|old| !old.same_definition(&policy))
        {
            return Err(ExchangeError::UpstreamData(
                "book amount/liquidity definition changed; fresh snapshot required".into(),
            ));
        }
        current.book_policy = Some(policy);
        current.catalog = Some(snapshot);
    }
    Ok(current
        .book_policy
        .clone()
        .expect("book policy initialized"))
}

/// Cache identity: unchanged symbols keep the same inner `Arc`, so a pointer
/// comparison (holding both allocations, no ABA, no unsafe) proves the row did
/// not change and its prior receipts stay untouched.
fn same_cache(previous: &ccxt::Value, current: &ccxt::Value) -> bool {
    match (previous, current) {
        (ccxt::Value::Dict(previous), ccxt::Value::Dict(current)) => Arc::ptr_eq(previous, current),
        _ => previous == current,
    }
}

/// Merge catalog rows the live core has not seen yet and rebuild the native-id
/// index when the shared cell's generation advances.
fn refresh_statistics_catalog(
    provider: &mut LiveProvider,
    current: &mut ActiveFeed,
    spec: &LiveSpec,
) {
    let Some(watch) = &spec.catalog else {
        return;
    };
    let snapshot = watch.load();
    if current.catalog.as_ref().map(|old| old.generation) == Some(snapshot.generation) {
        return;
    }
    provider.add_catalog(snapshot.catalog.entries());
    let mut index = HashMap::new();
    for (position, entry) in snapshot.catalog.entries().iter().enumerate() {
        if let Some(key) = spec.statistics_feed().catalog_key(entry) {
            index.insert(key, position);
        }
    }
    current.market_index = index;
    current.catalog = Some(snapshot);
}

/// Changed rows in the stock aggregate cache. A ticker whose held cache value is
/// pointer-identical to the last delivered one is unchanged: it keeps its prior
/// receipts and is not returned, however many frames arrive. A finite frame that
/// changed several rows returns all of them, so no later frame is required.
fn changed_tickers<'a>(
    feed: StatisticsFeed,
    marks: &HashMap<String, ccxt::Value>,
    tickers: &'a ccxt::Value,
) -> Vec<(String, &'a ccxt::Value)> {
    let Some(tickers) = tickers.as_map() else {
        return Vec::new();
    };
    tickers
        .iter()
        .filter(|(_, ticker)| feed.recognizes(ticker))
        .filter(|(symbol, ticker)| {
            !marks
                .get(*symbol)
                .is_some_and(|previous| same_cache(previous, ticker))
        })
        .map(|(symbol, ticker)| (symbol.clone(), ticker))
        .collect()
}

/// Every changed ticker in the stock aggregate cache, as sparse field patches.
/// A finite multi-row frame is delivered in full even when no later frame
/// arrives; unchanged rows are skipped by cache identity.
fn statistics_update(
    provider: &LiveProvider,
    current: &mut ActiveFeed,
    spec: &LiveSpec,
) -> Result<Vec<StatisticsRowUpdate>, ExchangeError> {
    let Some(catalog) = current.catalog.clone() else {
        return Ok(Vec::new());
    };
    let entries = catalog.catalog.entries();
    let received_timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| ExchangeError::Internal(format!("invalid receipt clock: {error}")))?
        .as_millis() as u64;
    let received_at = tokio::time::Instant::now();
    let tickers = provider.cache(spec);
    let mut rows = Vec::new();
    let feed = spec.statistics_feed();
    for (symbol, ticker) in changed_tickers(feed, &current.ticker_marks, &tickers) {
        let Some(market_id) = feed.row_key(ticker) else {
            continue;
        };
        let Some(position) = current.market_index.get(&market_id) else {
            continue;
        };
        let entry = &entries[*position];
        if !feed.accepts_market(entry) {
            continue;
        }
        let fields = match feed.patch(ticker, entry, received_timestamp) {
            Ok(fields) => fields,
            // A single unreadable row is an absent observation, not a reason to
            // tear down the shared URL and every book/trade feed on it.
            Err(_) => continue,
        };
        current.ticker_marks.insert(symbol.clone(), ticker.clone());
        if fields.is_empty() {
            continue;
        }
        let market_id = entry
            .market
            .identity
            .as_ref()
            .expect("catalog rows carry identity")
            .market_id
            .clone();
        rows.push(StatisticsRowUpdate {
            market_id,
            fields,
            received_at,
        });
    }
    Ok(rows)
}

/// Message hashes the stock client at `url` retains beyond the `awaited` ones.
/// Read from the client itself, so this stays zero if stock ever prunes them.
fn retained_hashes(url: &str, awaited: usize) -> usize {
    ccxt_pro::pro::ws_client::get_client(url).map_or(0, |client| {
        client
            .futures_value()
            .as_map()
            .map_or(0, |hashes| hashes.len())
            .saturating_sub(awaited)
    })
}

fn recycle_due(retained: usize, awaited: usize) -> bool {
    retained >= RETAINED_HASH_FLOOR.max(awaited.saturating_mul(RETAINED_HASH_RATIO))
}

fn rebuild_hashes(
    active: &HashMap<String, ActiveFeed>,
    retiring: &HashMap<String, RetiringFeed>,
    hashes: &mut Vec<String>,
) {
    hashes.clear();
    for current in active.values() {
        hashes.push(current.feed.spec.hash.clone());
        if LiveProvider::unsubscribe_mode(&current.feed.spec) == UnsubscribeMode::Stock {
            hashes.push(current.feed.spec.unsubscribe_hash());
        }
    }
    for retired in retiring.values() {
        hashes.push(retired.spec.hash.clone());
        if LiveProvider::unsubscribe_mode(&retired.spec) == UnsubscribeMode::Stock {
            hashes.push(retired.spec.unsubscribe_hash());
        }
    }
    hashes.sort_unstable();
    hashes.dedup();
}

fn capacity(message: &str) -> ExchangeError {
    ExchangeError::UpstreamRequest(message.into())
}

fn stopped() -> ExchangeError {
    ExchangeError::Internal("CCXT live service is stopped".into())
}

#[cfg(test)]
pub(super) mod tests;
