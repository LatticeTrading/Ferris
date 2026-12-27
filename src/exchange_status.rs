//! Whether each exchange says it is trading, and which coins cannot be moved to
//! or from it: `GET /v1/exchange-status`.
//!
//! [`venues`] knows the exchanges that publish their state, and [`transfers`]
//! the four that say it of each coin without a key. Both are read on timers of
//! their own, only with `EVENTS=1`, and requests are answered from memory. What
//! changes is handed to [`crate::events`], as the kinds `status` and
//! `transfer`.
//!
//! A change counts once two reads in a row say so ([`watch`]). A request that
//! fails says nothing about the exchange: its state is then unknown, which is
//! no event. With a recorder the last known state outlives a restart, so that a
//! deploy neither forgets since when it holds nor misses what changed.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use axum::{
    extract::{rejection::QueryRejection, Query, State as AxumState},
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use parking_lot::Mutex;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::json;
use tokio::task::JoinHandle;

use crate::{
    coins,
    events::{
        sources::{self, Reach, Source, SourceError},
        Events,
    },
    exchanges::registry::ExchangeRegistry,
    models::FetchMarketsParams,
    proxy_cache::now_ms,
    recorder::{Keep, Recorder, Store, StoreError},
    sources::is_off,
};

#[cfg(test)]
mod tests;
mod transfers;
mod venues;
mod watch;

use transfers::{Coins, Halt};
use venues::{Reading, Venue, VENUES};
use watch::{State, Watch};

const STATUS_EVERY: Duration = Duration::from_secs(60);
/// Until the read that confirms a change of the state.
const CONFIRM_AFTER: Duration = Duration::from_secs(15);
const TRANSFERS_EVERY: Duration = Duration::from_secs(300);
/// The same for a coin.
const CONFIRM_TRANSFER_AFTER: Duration = Duration::from_secs(60);
const CLIENT_CACHE_CONTROL: &str = "public, max-age=30";

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS exchange_status (
    part TEXT PRIMARY KEY,      -- `kucoin/status`, `kucoin/transfers`
    known TEXT NOT NULL         -- JSON: watch.rs `Known`, transfers.rs `Coins`
) WITHOUT ROWID;
";

/// How the pages are asked.
struct Http {
    client: reqwest::Client,
    /// Stands for every host, in a test: `<base>/<host>/<path>`.
    base: Option<String>,
}

impl Http {
    async fn get<T: DeserializeOwned>(&self, url: &str) -> Result<T, SourceError> {
        let request = match &self.base {
            Some(base) => {
                let path = url.strip_prefix("https://").unwrap_or(url);
                self.client.get(format!("{base}/{path}"))
            }
            None => self.client.get(url),
        };
        sources::fetch(request).await
    }
}

/// What is known of one exchange.
#[derive(Default)]
struct Entry {
    status: Watch,
    transfers: Option<Transfers>,
}

/// Of an exchange that answered at least once.
struct Transfers {
    fetched_at: u64,
    stale: bool,
    halted: Vec<Halt>,
}

struct Inner {
    events: Events,
    recorder: Recorder,
    registry: Arc<ExchangeRegistry>,
    http: Http,
    store: Option<Store>,
    /// By Ferris's id.
    entries: Mutex<BTreeMap<&'static str, Entry>>,
    jobs: Mutex<Vec<JoinHandle<()>>>,
}

#[derive(Clone)]
pub struct ExchangeStatus {
    inner: Arc<Inner>,
}

impl ExchangeStatus {
    /// Reads every page if events are on. End it before them and the recorder.
    pub async fn start(
        events: &Events,
        recorder: &Recorder,
        registry: Arc<ExchangeRegistry>,
    ) -> Result<Self, SourceError> {
        let status = Self::new(events, recorder, registry, None).await?;
        if events.is_on() {
            let mut jobs = status.inner.jobs.lock();
            for venue in VENUES.iter().filter(|venue| !venue.is_off()) {
                jobs.push(tokio::spawn(status.clone().follow_status(venue)));
                if venue.has_transfers {
                    jobs.push(tokio::spawn(status.clone().follow_transfers(venue)));
                }
            }
        }
        Ok(status)
    }

    /// Reads nothing by itself.
    async fn new(
        events: &Events,
        recorder: &Recorder,
        registry: Arc<ExchangeRegistry>,
        base: Option<String>,
    ) -> Result<Self, SourceError> {
        let store = recorder.store(true).ok();
        let store = store.filter(|store| events.is_on() && store.writes());
        if let Some(store) = &store {
            if let Err(error) = create(store).await {
                tracing::error!(%error, "the exchanges' states are not kept");
            }
        }
        let status = Self {
            inner: Arc::new(Inner {
                events: events.clone(),
                recorder: recorder.clone(),
                registry,
                http: Http {
                    client: sources::client("exchange-status")?,
                    base,
                },
                store,
                entries: Mutex::default(),
                jobs: Mutex::default(),
            }),
        };
        for venue in &VENUES {
            if let Some(known) = status.kept(&venue.key("status")).await {
                let mut entries = status.inner.entries.lock();
                entries.entry(venue.id).or_default().status = Watch::since(known);
            }
        }
        Ok(status)
    }

    /// Ends the timers.
    pub fn stop(&self) {
        for job in self.inner.jobs.lock().drain(..) {
            job.abort();
        }
    }

    async fn follow_status(self, venue: &'static Venue) {
        let mut failed = false;
        loop {
            let read = venue.read(&self.inner.http, now_ms()).await;
            let wait = pause(&read, &mut failed, venue, "status");
            let is_settled = self.take_status(venue, read).await;
            let every = if is_settled {
                STATUS_EVERY
            } else {
                CONFIRM_AFTER
            };
            tokio::time::sleep(wait.max(every)).await;
        }
    }

    /// Takes one read of an exchange's page. False: the next one decides
    /// whether something changed.
    async fn take_status(&self, venue: &'static Venue, read: Result<Reading, SourceError>) -> bool {
        let now = now_ms();
        let (failure, reading) = match read {
            Ok(reading) => (None, Some(reading)),
            Err(error) => (Some(error), None),
        };
        let (change, known, is_settled) = {
            let mut entries = self.inner.entries.lock();
            let status = &mut entries.entry(venue.id).or_default().status;
            let before = status.known();
            let change = status.read(reading, now);
            let known = status
                .known()
                .filter(|known| before.as_ref() != Some(known));
            (change, known, status.is_settled())
        };
        if let Some(known) = known {
            self.keep(venue.key("status"), &known).await;
        }
        let records = change.map(|change| venue.changed(change));
        let read = match failure {
            None => Ok(records.into_iter().collect()),
            Some(error) => Err(error),
        };
        let source = venue.source("status", STATUS_EVERY);
        self.inner.events.hand_in(source, read).await;
        is_settled
    }

    async fn follow_transfers(self, venue: &'static Venue) {
        let known = self.kept(&venue.key("transfers")).await;
        let mut coins: Coins = known.unwrap_or_default();
        let mut failed = false;
        loop {
            let read = self.read_transfers(venue).await;
            let wait = pause(&read, &mut failed, venue, "transfers");
            let is_settled = self.take_transfers(venue, &mut coins, read).await;
            let every = match is_settled {
                true => TRANSFERS_EVERY,
                false => CONFIRM_TRANSFER_AFTER,
            };
            tokio::time::sleep(wait.max(every)).await;
        }
    }

    /// What the exchange says of its coins, and which of them have a market.
    async fn read_transfers(
        &self,
        venue: &Venue,
    ) -> Result<(transfers::Flags, BTreeSet<String>), SourceError> {
        let traded = self.traded(venue.id).await?;
        let flags = transfers::read(&self.inner.http, venue.id).await?;
        if flags.is_empty() {
            return Err(SourceError::Data("no coins".into()));
        }
        Ok((flags, traded))
    }

    async fn take_transfers(
        &self,
        venue: &'static Venue,
        coins: &mut Coins,
        read: Result<(transfers::Flags, BTreeSet<String>), SourceError>,
    ) -> bool {
        let now = now_ms();
        let read = match read {
            Ok((flags, traded)) => {
                let (changes, is_new) = coins.read(flags);
                if is_new {
                    self.keep(venue.key("transfers"), coins).await;
                }
                let mut entries = self.inner.entries.lock();
                entries.entry(venue.id).or_default().transfers = Some(Transfers {
                    fetched_at: now,
                    stale: false,
                    halted: coins.halted(&traded),
                });
                Ok(venue.moved(changes, &traded, now))
            }
            Err(error) => {
                let mut entries = self.inner.entries.lock();
                let transfers = &mut entries.entry(venue.id).or_default().transfers;
                if let Some(transfers) = transfers {
                    transfers.stale = true;
                }
                Err(error)
            }
        };
        let source = venue.source("transfers", TRANSFERS_EVERY);
        self.inner.events.hand_in(source, read).await;
        coins.is_settled()
    }

    /// The names of all coins with an active market on an exchange, as a base
    /// or as what it is paid in. Units are taken off: `PEPE` of `1000PEPE`.
    async fn traded(&self, exchange: &str) -> Result<BTreeSet<String>, SourceError> {
        let adapter = self.inner.registry.get(exchange);
        let adapter = adapter.ok_or_else(|| SourceError::Request("no such exchange".into()))?;
        let catalog = adapter.fetch_markets(FetchMarketsParams {
            params: json!({}),
            include_inactive: false,
        });
        let catalog = catalog.await;
        let catalog = catalog.map_err(|error| SourceError::Request(error.to_string()))?;
        let mut names = BTreeSet::new();
        for market in catalog.markets.into_iter().filter(|market| market.active) {
            let ids = market.identity.as_ref();
            let native_id = ids.map_or("", |ids| &ids.exchange_market_id);
            let coin = coins::of(exchange, native_id, &market.base, market.asset_class);
            names.insert(coin.coin);
            names.extend(ids.and_then(|ids| ids.settle.clone()));
            names.extend([market.base, market.quote]);
        }
        Ok(names)
    }

    async fn kept<T: DeserializeOwned>(&self, part: &str) -> Option<T> {
        let store = self.inner.store.as_ref()?;
        let part = part.to_string();
        let read = store.read(move |db| {
            let mut rows = db.prepare("SELECT known FROM exchange_status WHERE part = ?1")?;
            let mut rows = rows.query_map([part], |row| row.get::<_, String>(0))?;
            rows.next().transpose()
        });
        match read.await {
            Ok(known) => serde_json::from_str(&known?).ok(),
            Err(error) => {
                tracing::error!(%error, "an exchange's last state is not read");
                None
            }
        }
    }

    async fn keep(&self, part: String, known: &impl Serialize) {
        let (Some(store), Ok(known)) = (&self.inner.store, serde_json::to_string(known)) else {
            return;
        };
        let write = store.write(move |db| {
            db.execute(
                "INSERT OR REPLACE INTO exchange_status (part, known) VALUES (?1, ?2)",
                (part, known),
            )
        });
        if let Err(error) = write.await {
            tracing::error!(%error, "an exchange's state is not kept");
        }
    }
}

async fn create(store: &Store) -> Result<(), StoreError> {
    store.create(SCHEMA).await?;
    store.keep("exchange_status", Keep::Whole).await
}

/// How long an exchange asked to be left alone. Logs the first failure of a
/// row.
fn pause<T>(
    read: &Result<T, SourceError>,
    failed: &mut bool,
    venue: &Venue,
    part: &str,
) -> Duration {
    let was_failing = std::mem::replace(failed, read.is_err());
    let Err(error) = read else {
        return Duration::ZERO;
    };
    if !was_failing {
        tracing::warn!(%error, exchange = venue.id, part, "an exchange's page is not read");
    }
    match error {
        SourceError::RateLimited { retry_after } => retry_after.unwrap_or_default(),
        _ => Duration::ZERO,
    }
}

impl Venue {
    fn key(&self, part: &str) -> String {
        format!("{}/{part}", self.id)
    }

    fn is_off(&self) -> bool {
        is_off(self.id) || is_off(self.source)
    }

    /// As what its changes are handed in.
    fn source(&self, part: &'static str, every: Duration) -> Source {
        Source {
            id: self.source,
            part,
            name: self.name,
            url: self.url,
            every,
            reach: Reach::Changes,
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum StatusError {
    #[error("events are switched off on this server")]
    Off,
    #[error("{0}")]
    Validation(String),
}

impl IntoResponse for StatusError {
    fn into_response(self) -> Response {
        let (status, code) = match self {
            Self::Off => (StatusCode::SERVICE_UNAVAILABLE, "EVENTS_OFF"),
            Self::Validation(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
        };
        let body = json!({"code": code, "message": self.to_string()});
        (status, Json(body)).into_response()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NoQuery {}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Row<'a> {
    exchange: &'a str,
    state: State,
    reported: bool,
    message: Option<&'a str>,
    since: Option<u64>,
    checked_at: Option<u64>,
    last_data_at: Option<i64>,
    transfers: Option<TransfersReply<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TransfersReply<'a> {
    fetched_at: u64,
    stale: bool,
    halted: &'a [Halt],
}

async fn get_status(
    AxumState(status): AxumState<ExchangeStatus>,
    query: Result<Query<NoQuery>, QueryRejection>,
) -> Result<Response, StatusError> {
    query.map_err(|error| StatusError::Validation(error.body_text()))?;
    let inner = &status.inner;
    if !inner.events.is_on() {
        return Err(StatusError::Off);
    }
    let figures = inner.recorder.latest_figures();
    let last_data_at = |exchange: &str| {
        let exchanges = &figures.as_ref()?.exchanges;
        exchanges
            .iter()
            .find(|row| row.exchange == exchange)?
            .last_at
    };
    let entries = inner.entries.lock();
    let nothing = Entry::default();
    let rows = inner.registry.ids().into_iter().map(|exchange| {
        let entry = entries.get(exchange).unwrap_or(&nothing);
        Row {
            exchange,
            state: entry.status.state(),
            reported: VENUES.iter().any(|venue| venue.id == exchange),
            message: entry.status.message(),
            since: entry.status.began_at(),
            checked_at: entry.status.checked_at(),
            last_data_at: last_data_at(exchange),
            transfers: entry.transfers.as_ref().map(|transfers| TransfersReply {
                fetched_at: transfers.fetched_at,
                stale: transfers.stale,
                halted: &transfers.halted,
            }),
        }
    });
    let body = json!({"timestamp": now_ms(), "exchanges": rows.collect::<Vec<_>>()});
    let mut response = Json(body).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(CLIENT_CACHE_CONTROL),
    );
    Ok(response)
}

/// Routes carry their own state, so they merge into the main router as is.
pub fn router(status: ExchangeStatus) -> Router {
    Router::new()
        .route("/v1/exchange-status", get(get_status))
        .with_state(status)
}
