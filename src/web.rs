use std::{
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::{
        rejection::JsonRejection,
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::StatusCode,
    response::IntoResponse,
    Json,
};
use futures_util::{Sink, SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::{
    sync::{
        broadcast,
        mpsc::{channel, error::TrySendError, Receiver, Sender},
        watch, Mutex, Notify, RwLock,
    },
    task::JoinHandle,
};
use tracing::warn;

use crate::{
    errors::ApiError,
    exchanges::{registry::ExchangeRegistry, traits::ExchangeError},
    market_stats::{projection_key, MarketStatsCoordinator},
    models::{
        CapabilitiesResponse, CapabilityState, CcxtOhlcv, CcxtOrderBook, CcxtTicker, CcxtTrade,
        ExchangeCapabilities, FeatureCapability, FetchMarketStatsRequest, FetchMarketsParams,
        FetchMarketsRequest, FetchMarketsResponse, FetchOhlcvRequest, FetchOrderBookRequest,
        FetchTickersRequest, FetchTradesRequest, HealthResponse, MarketStatsCapabilities,
        MarketStatsSnapshot, MarketStatsTopic,
    },
    orderbook::BookAmountMode,
    realtime::{
        EncodedPayloads, RealtimeChannel, RealtimeReceiver, RealtimeService, RealtimeTopic,
        RealtimeUpdate,
    },
};

mod market_stats_stream;
use market_stats_stream::spawn_market_stats_forwarder;

#[derive(Clone)]
pub struct AppState {
    exchange_registry: Arc<ExchangeRegistry>,
    realtime: RealtimeService,
    markets_cache: MarketsCache,
    market_stats: MarketStatsCoordinator,
    sockets: watch::Sender<SocketLifecycle>,
}

impl AppState {
    pub fn new(exchange_registry: Arc<ExchangeRegistry>, realtime: RealtimeService) -> Self {
        Self {
            market_stats: MarketStatsCoordinator::new(exchange_registry.clone()),
            exchange_registry,
            realtime,
            markets_cache: MarketsCache::new(Duration::from_secs(30)),
            sockets: watch::channel(SocketLifecycle::default()).0,
        }
    }

    pub async fn shutdown_market_stats(&self) {
        self.market_stats.shutdown().await;
    }

    pub async fn shutdown_realtime(&self) -> Result<(), ExchangeError> {
        self.realtime.shutdown().await
    }

    /// Reject new upgrades, cancel pending commands, and join client forwarders/writers.
    pub async fn shutdown_websockets(&self) {
        self.sockets.send_modify(|state| state.stopping = true);
        let _ = self
            .sockets
            .subscribe()
            .wait_for(|state| state.active == 0)
            .await;
    }
}

#[derive(Default)]
struct SocketLifecycle {
    stopping: bool,
    active: usize,
}

struct SocketLease(watch::Sender<SocketLifecycle>);

impl Drop for SocketLease {
    fn drop(&mut self) {
        self.0.send_modify(|state| state.active -= 1);
    }
}

#[derive(Clone)]
struct MarketsCache {
    inner: Arc<MarketsCacheInner>,
}

struct MarketsCacheInner {
    ttl: Duration,
    entries: RwLock<HashMap<String, CachedMarketsResponse>>,
    key_locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
}

#[derive(Clone)]
struct CachedMarketsResponse {
    response: FetchMarketsResponse,
    expires_at: Instant,
}

impl MarketsCache {
    fn new(ttl: Duration) -> Self {
        Self {
            inner: Arc::new(MarketsCacheInner {
                ttl,
                entries: RwLock::new(HashMap::new()),
                key_locks: Mutex::new(HashMap::new()),
            }),
        }
    }

    async fn get(&self, key: &str) -> Option<FetchMarketsResponse> {
        let now = Instant::now();

        {
            let entries = self.inner.entries.read().await;
            if let Some(entry) = entries.get(key) {
                if entry.expires_at > now {
                    return Some(entry.response.clone());
                }
            } else {
                return None;
            }
        }

        let mut entries = self.inner.entries.write().await;
        if let Some(entry) = entries.get(key) {
            if entry.expires_at > now {
                return Some(entry.response.clone());
            }
            entries.remove(key);
        }

        None
    }

    async fn insert(&self, key: String, response: FetchMarketsResponse) {
        let expires_at = Instant::now() + self.inner.ttl;
        let mut entries = self.inner.entries.write().await;
        entries.insert(
            key,
            CachedMarketsResponse {
                response,
                expires_at,
            },
        );
    }

    async fn lock_for(&self, key: &str) -> Arc<Mutex<()>> {
        let mut key_locks = self.inner.key_locks.lock().await;
        key_locks
            .entry(key.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum FetchMarketsApiError {
    #[error("validation error: {0}")]
    Validation(String),
    #[error("invalid exchange: {0}")]
    InvalidExchange(String),
    #[error("internal error: {0}")]
    Internal(String),
    #[error(transparent)]
    Exchange(#[from] ExchangeError),
}

#[derive(Debug, Serialize)]
struct FetchMarketsErrorBody {
    code: &'static str,
    message: String,
}

#[derive(Debug, Serialize)]
struct FetchMarketsErrorEnvelope {
    error: FetchMarketsErrorBody,
}

impl IntoResponse for FetchMarketsApiError {
    fn into_response(self) -> axum::response::Response {
        let (status, code, message) = match self {
            FetchMarketsApiError::Validation(message) => {
                (StatusCode::BAD_REQUEST, "VALIDATION_ERROR", message)
            }
            FetchMarketsApiError::InvalidExchange(exchange_id) => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "INVALID_EXCHANGE",
                format!("Exchange '{exchange_id}' is not supported"),
            ),
            FetchMarketsApiError::Internal(message) => {
                (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR", message)
            }
            FetchMarketsApiError::Exchange(exchange_error) => match exchange_error {
                ExchangeError::BadSymbol(message) => {
                    (StatusCode::BAD_REQUEST, "BAD_SYMBOL", message)
                }
                ExchangeError::UnsupportedFeature(message) => {
                    (StatusCode::NOT_IMPLEMENTED, "UNSUPPORTED_FEATURE", message)
                }
                ExchangeError::UpstreamRequest(message)
                | ExchangeError::UpstreamConnection(message)
                | ExchangeError::UpstreamRateLimited(message) => {
                    (StatusCode::BAD_GATEWAY, "UPSTREAM_REQUEST_FAILED", message)
                }
                ExchangeError::UpstreamData(message) => {
                    (StatusCode::BAD_GATEWAY, "UPSTREAM_DATA_INVALID", message)
                }
                ExchangeError::Internal(message) => (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "INTERNAL_EXCHANGE_ERROR",
                    message,
                ),
            },
        };

        (
            status,
            Json(FetchMarketsErrorEnvelope {
                error: FetchMarketsErrorBody { code, message },
            }),
        )
            .into_response()
    }
}

pub async fn health() -> Json<HealthResponse> {
    Json(HealthResponse { status: "ok" })
}

pub async fn fetch_market_stats(
    State(state): State<AppState>,
    payload: Result<Json<FetchMarketStatsRequest>, JsonRejection>,
) -> Result<Json<MarketStatsSnapshot>, ApiError> {
    let Json(request) = payload.map_err(|error| ApiError::Validation(error.body_text()))?;
    state.market_stats.snapshot(request).await.map(Json)
}

pub async fn capabilities(State(state): State<AppState>) -> Json<CapabilitiesResponse> {
    let exchanges = state
        .exchange_registry
        .ids()
        .into_iter()
        .filter_map(|id| {
            let exchange = state.exchange_registry.get(id)?;
            let market_stats = exchange
                .market_stats_source()
                .map(|source| source.capabilities())
                .unwrap_or_else(|| MarketStatsCapabilities::Unsupported {
                    reason: "adapter-not-implemented".to_string(),
                });
            Some(ExchangeCapabilities {
                exchange: id.to_string(),
                features: exchange.capabilities(),
                market_stats,
                funding_rate_history: FeatureCapability {
                    state: CapabilityState::Unsupported,
                    reason: Some("adapter-not-implemented".to_string()),
                },
                realtime_limits: exchange.realtime_limits(),
            })
        })
        .collect();
    Json(CapabilitiesResponse { exchanges })
}

pub async fn fetch_tickers(
    State(state): State<AppState>,
    Json(request): Json<FetchTickersRequest>,
) -> Result<Json<Vec<CcxtTicker>>, ApiError> {
    if let Some(symbols) = request.symbols.as_ref() {
        if symbols.iter().any(|symbol| symbol.trim().is_empty()) {
            return Err(ApiError::Validation(
                "`symbols` cannot contain empty values".into(),
            ));
        }
    }
    if !(request.params.is_null() || request.params.is_object()) {
        return Err(ApiError::Validation(
            "`params` must be an object or null".into(),
        ));
    }
    let exchange_id = request.exchange.trim().to_ascii_lowercase();
    let Some(exchange) = state.exchange_registry.get(&exchange_id) else {
        return Err(ApiError::UnsupportedExchange(exchange_id));
    };
    Ok(Json(exchange.fetch_tickers(request.into_params()).await?))
}

pub async fn fetch_trades(
    State(state): State<AppState>,
    Json(request): Json<FetchTradesRequest>,
) -> Result<Json<Vec<CcxtTrade>>, ApiError> {
    if request.symbol.trim().is_empty() {
        return Err(ApiError::Validation("`symbol` cannot be empty".to_string()));
    }

    if let Some(limit) = request.limit {
        if limit == 0 {
            return Err(ApiError::Validation(
                "`limit` must be greater than 0".to_string(),
            ));
        }
    }

    if !(request.params.is_null() || request.params.is_object()) {
        return Err(ApiError::Validation(
            "`params` must be an object or null".to_string(),
        ));
    }

    let exchange_id = request.exchange.trim().to_ascii_lowercase();
    let Some(exchange) = state.exchange_registry.get(&exchange_id) else {
        return Err(ApiError::UnsupportedExchange(exchange_id));
    };

    let trades = exchange.fetch_trades(request.into_params()).await?;
    Ok(Json(trades))
}

pub async fn fetch_ohlcv(
    State(state): State<AppState>,
    Json(request): Json<FetchOhlcvRequest>,
) -> Result<Json<Vec<CcxtOhlcv>>, ApiError> {
    if request.symbol.trim().is_empty() {
        return Err(ApiError::Validation("`symbol` cannot be empty".to_string()));
    }

    if let Some(timeframe) = request.timeframe.as_ref() {
        if timeframe.trim().is_empty() {
            return Err(ApiError::Validation(
                "`timeframe` cannot be empty when provided".to_string(),
            ));
        }
    }

    if let Some(limit) = request.limit {
        if limit == 0 {
            return Err(ApiError::Validation(
                "`limit` must be greater than 0".to_string(),
            ));
        }
    }

    if !(request.params.is_null() || request.params.is_object()) {
        return Err(ApiError::Validation(
            "`params` must be an object or null".to_string(),
        ));
    }

    let exchange_id = request.exchange.trim().to_ascii_lowercase();
    let Some(exchange) = state.exchange_registry.get(&exchange_id) else {
        return Err(ApiError::UnsupportedExchange(exchange_id));
    };

    let candles = exchange.fetch_ohlcv(request.into_params()).await?;
    Ok(Json(candles))
}

pub async fn fetch_order_book(
    State(state): State<AppState>,
    Json(request): Json<FetchOrderBookRequest>,
) -> Result<Json<CcxtOrderBook>, ApiError> {
    if request.symbol.trim().is_empty() {
        return Err(ApiError::Validation("`symbol` cannot be empty".to_string()));
    }

    if let Some(limit) = request.limit {
        if limit == 0 {
            return Err(ApiError::Validation(
                "`limit` must be greater than 0".to_string(),
            ));
        }
    }

    if !(request.params.is_null() || request.params.is_object()) {
        return Err(ApiError::Validation(
            "`params` must be an object or null".to_string(),
        ));
    }

    let exchange_id = request.exchange.trim().to_ascii_lowercase();
    let Some(exchange) = state.exchange_registry.get(&exchange_id) else {
        return Err(ApiError::UnsupportedExchange(exchange_id));
    };

    let order_book = exchange.fetch_order_book(request.into_params()).await?;
    Ok(Json(order_book))
}

pub async fn fetch_markets(
    State(state): State<AppState>,
    payload: Result<Json<FetchMarketsRequest>, JsonRejection>,
) -> Result<Json<FetchMarketsResponse>, FetchMarketsApiError> {
    let Json(request) = payload.map_err(|err| {
        FetchMarketsApiError::Validation(format!("invalid request payload: {err}"))
    })?;

    if !(request.params.is_null() || request.params.is_object()) {
        return Err(FetchMarketsApiError::Validation(
            "`params` must be an object or null".to_string(),
        ));
    }

    let exchange_id = request.exchange.trim().to_ascii_lowercase();
    if exchange_id.is_empty() {
        return Err(FetchMarketsApiError::Validation(
            "`exchange` cannot be empty".to_string(),
        ));
    }

    let Some(exchange) = state.exchange_registry.get(&exchange_id) else {
        return Err(FetchMarketsApiError::InvalidExchange(exchange_id));
    };

    let canonical_params = normalize_markets_params(request.params);
    let include_inactive = request.include_inactive;
    let cache_key = markets_cache_key(&exchange_id, &canonical_params, include_inactive)?;

    if let Some(cached) = state.markets_cache.get(&cache_key).await {
        return Ok(Json(cached));
    }

    let key_lock = state.markets_cache.lock_for(&cache_key).await;
    let _key_guard = key_lock.lock().await;

    if let Some(cached) = state.markets_cache.get(&cache_key).await {
        return Ok(Json(cached));
    }

    let markets = exchange
        .fetch_markets(FetchMarketsParams {
            params: canonical_params,
            include_inactive,
        })
        .await?;

    let response = FetchMarketsResponse {
        exchange: exchange_id,
        markets,
        timestamp: now_unix_millis(),
    };

    state
        .markets_cache
        .insert(cache_key, response.clone())
        .await;

    Ok(Json(response))
}

fn normalize_markets_params(params: Value) -> Value {
    if params.is_null() {
        return Value::Object(Map::new());
    }

    canonicalize_json(&params)
}

fn markets_cache_key(
    exchange: &str,
    params: &Value,
    include_inactive: bool,
) -> Result<String, FetchMarketsApiError> {
    let encoded_params = serde_json::to_string(params).map_err(|err| {
        FetchMarketsApiError::Internal(format!("failed to encode markets params: {err}"))
    })?;

    Ok(format!(
        "exchange={exchange}|includeInactive={include_inactive}|params={encoded_params}"
    ))
}

fn canonicalize_json(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut entries = map
                .iter()
                .map(|(key, value)| (key.clone(), canonicalize_json(value)))
                .collect::<Vec<_>>();
            entries.sort_by(|left, right| left.0.cmp(&right.0));

            let mut out = Map::new();
            for (key, value) in entries {
                out.insert(key, value);
            }

            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonicalize_json).collect()),
        _ => value.clone(),
    }
}

fn now_unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ClientStreamCommand {
    op: String,
    channel: Option<String>,
    exchange: Option<String>,
    symbol: Option<String>,
    #[serde(default)]
    params: Value,
    #[serde(default)]
    market_ids: Value,
    #[serde(default)]
    fields: Value,
}

enum ParsedStreamCommand {
    Subscribe {
        channel: RealtimeChannel,
        topic: RealtimeTopic,
    },
    Unsubscribe {
        channel: RealtimeChannel,
        topic: RealtimeTopic,
    },
    SubscribeMarketStats(FetchMarketStatsRequest),
    UnsubscribeMarketStats(FetchMarketStatsRequest),
    Ping,
}

struct ClientSubscription {
    channel: RealtimeChannel,
    topic: RealtimeTopic,
    request_topic: RealtimeTopic,
    forward_task: JoinHandle<()>,
}

struct MarketStatsClientSubscription {
    topic: MarketStatsTopic,
    key: String,
    forward_task: JoinHandle<()>,
}

/// `channel` and `topic` say which command an error answers. They are present
/// whenever the command named a channel Ferris knows: `topic` is the canonical
/// topic once one exists, otherwise the topic members exactly as the client
/// sent them. Both are omitted for a frame that is not a command at all.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WsErrorMessage<'a, T: Serialize> {
    #[serde(rename = "type")]
    message_type: &'static str,
    code: &'static str,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    channel: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    topic: Option<&'a T>,
}

/// `channel` tells apart the acknowledgements of two channels that share a
/// topic (a market's `trades` and `liquidations`).
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WsAckMessage<'a, T: Serialize> {
    #[serde(rename = "type")]
    message_type: &'static str,
    op: &'static str,
    channel: &'static str,
    topic: &'a T,
}

const MARKET_STATS_CHANNEL: &str = "marketstats";
/// `CLIENT_LAGGED` for liquidation rows the bounded source cache evicted
/// before they were read; `droppedMessages` then counts rows.
const SOURCE_LAG_MESSAGE: &str =
    "liquidation rows were dropped before delivery: the source outran its bounded cache";

/// A command that could not be parsed, with as much of its identity as was
/// readable so the client can tell which request was refused.
#[derive(Debug)]
struct CommandError {
    message: String,
    channel: Option<&'static str>,
    topic: Option<Value>,
}

impl From<String> for CommandError {
    fn from(message: String) -> Self {
        Self {
            message,
            channel: None,
            topic: None,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WsTradesUpdate<'a> {
    #[serde(rename = "type")]
    message_type: &'static str,
    topic: &'a RealtimeTopic,
    data: &'a [CcxtTrade],
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WsOrderBookUpdate<'a> {
    #[serde(rename = "type")]
    message_type: &'static str,
    topic: &'a RealtimeTopic,
    data: WsOrderBookView<'a>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WsOrderBookView<'a> {
    #[serde(flatten)]
    metadata: &'a crate::orderbook::BookMetadata,
    asks: &'a [(f64, f64)],
    bids: &'a [(f64, f64)],
    datetime: Option<&'a str>,
    timestamp: Option<u64>,
    nonce: Option<u64>,
    symbol: Option<&'a str>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WsOhlcvUpdate<'a> {
    #[serde(rename = "type")]
    message_type: &'static str,
    topic: &'a RealtimeTopic,
    data: &'a [CcxtOhlcv],
}

/// `mode` is `snapshot` for the rows the shared topic retained before this
/// viewer joined (always the first frame, possibly empty), then `update`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WsLiquidationsUpdate<'a> {
    #[serde(rename = "type")]
    message_type: &'static str,
    topic: &'a RealtimeTopic,
    mode: &'static str,
    data: &'a [crate::models::Liquidation],
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WsLagWarning<'a> {
    #[serde(rename = "type")]
    message_type: &'static str,
    code: &'static str,
    message: String,
    channel: &'static str,
    topic: &'a RealtimeTopic,
    dropped_messages: u64,
}

#[derive(Serialize)]
struct WsPongMessage {
    #[serde(rename = "type")]
    message_type: &'static str,
}

const CLIENT_OUTGOING_QUEUE_CAPACITY: usize = 256;
const CLIENT_REALTIME_SUBSCRIPTION_LIMIT: usize = 200;
/// Frames already queued for one client are written with a single flush.
const CLIENT_WRITE_BATCH: usize = 64;
/// Minimum spacing of flushes to one client. Nagle's algorithm is disabled on
/// client sockets, so every flush is a packet: a busy client's burst leaves in
/// one segment at most this much later, an idle client's frame immediately.
const CLIENT_FLUSH_INTERVAL: Duration = Duration::from_millis(1);
/// A client is behind while more than this many bytes are unconfirmed and pings
/// take `CLIENT_BOOK_DELAY` longer than the best round trip seen. Without the
/// second condition a distant client on a fast link, which always has much data
/// in flight, would lose books.
/// Measured at 256 kbps and 200 ms: 64 KB keeps books 2 s old, 32 KB 1 s, and
/// 16 KB no longer fills the link.
const CLIENT_BOOK_WINDOW: u64 = 32 * 1024;
const CLIENT_BOOK_DELAY: Duration = Duration::from_millis(250);
/// Longest round trip credited to distance rather than to a backlog.
const CLIENT_MAX_ROUND_TRIP: Duration = Duration::from_secs(1);
/// Pings measure what the client has read: at most one per this many bytes and,
/// while answers are prompt, per this interval. Each costs a packet both ways:
/// four per second and client added 18% CPU for 200 healthy clients.
const CLIENT_PING_BYTES: u64 = 4 * 1024;
const CLIENT_PING_INTERVAL: Duration = Duration::from_secs(1);
/// A client that answered pings before and then stays silent this long is dead.
const CLIENT_PONG_TIMEOUT: Duration = Duration::from_secs(60);

/// Order books waiting for one client. A client that keeps up receives every
/// book. For one that is behind, a newer book replaces the topic's waiting one.
/// Progress is measured with WebSocket pings, because a socket write only shows
/// that the kernel or a proxy took the bytes. A client that never answered a
/// ping is not paced: its books are bounded like the outgoing queue.
struct BookMailbox {
    state: parking_lot::Mutex<BookState>,
    ready: Notify,
}

#[derive(Default)]
struct BookState {
    /// In sending order. A replaced book keeps its topic's turn.
    pending: VecDeque<PendingBook>,
    /// Pings start with the first book, so other clients never see one.
    has_books: bool,
    written: u64,
    confirmed: u64,
    /// Outstanding pings: bytes written before each, and when it was written.
    pings: VecDeque<(u64, tokio::time::Instant)>,
    last_ping: Option<(u64, tokio::time::Instant)>,
    last_pong: Option<tokio::time::Instant>,
    best_round_trip: Option<Duration>,
    /// The latest answered ping was late.
    answered_late: bool,
}

struct PendingBook {
    topic: Arc<str>,
    frame: String,
    since: tokio::time::Instant,
}

impl BookMailbox {
    fn new() -> Self {
        Self {
            state: parking_lot::Mutex::default(),
            ready: Notify::new(),
        }
    }

    /// False when the client must be closed.
    fn push(&self, topic: &Arc<str>, frame: String) -> bool {
        let now = tokio::time::Instant::now();
        {
            let mut state = self.state.lock();
            state.has_books = true;
            if state.last_pong.is_none() && state.pending.len() >= CLIENT_OUTGOING_QUEUE_CAPACITY {
                warn!("closing websocket client: outgoing queue is full");
                return false;
            }
            let waiting = state
                .newest_only(now)
                .then(|| state.pending.iter().position(|book| book.topic == *topic))
                .flatten();
            if let Some(turn) = waiting {
                state.pending[turn].frame = frame;
                let mut index = 0;
                state.pending.retain(|book| {
                    index += 1;
                    index <= turn + 1 || book.topic != *topic
                });
            } else {
                state.pending.push_back(PendingBook {
                    topic: topic.clone(),
                    frame,
                    since: now,
                });
            }
        }
        self.ready.notify_one();
        true
    }

    /// Forget a topic's waiting books: it ended, or its source failed.
    fn discard(&self, topic: &str) {
        self.state
            .lock()
            .pending
            .retain(|book| &*book.topic != topic);
    }

    /// The next frame to write: queued ones first, then a book. The lock spans
    /// both looks, so a book never overtakes the `subscribed` or error queued
    /// before it.
    fn next_frame(&self, outgoing_receiver: &mut Receiver<Message>) -> Option<Message> {
        let mut state = self.state.lock();
        outgoing_receiver.try_recv().ok().or_else(|| state.take())
    }

    /// Account for a frame about to be written; returns the ping to write after it.
    fn note_written(&self, bytes: usize) -> Option<Message> {
        let mut state = self.state.lock();
        state.written += bytes as u64;
        let now = tokio::time::Instant::now();
        let due = state.has_books
            && state.last_ping.is_none_or(|(written, at)| {
                state.written - written >= CLIENT_PING_BYTES
                    && (state.answered_late || now - at >= CLIENT_PING_INTERVAL)
            });
        if !due {
            return None;
        }
        let ping = (state.written, now);
        state.last_ping = Some(ping);
        state.pings.push_back(ping);
        Some(Message::Ping(state.written.to_be_bytes().to_vec()))
    }

    /// A pong confirms its ping and all earlier ones; an unsolicited one nothing.
    fn confirm(&self, payload: &[u8]) {
        let Ok(written) = <[u8; 8]>::try_from(payload).map(u64::from_be_bytes) else {
            return;
        };
        let mut state = self.state.lock();
        let Some(index) = state.pings.iter().position(|ping| ping.0 == written) else {
            return;
        };
        let now = tokio::time::Instant::now();
        let round_trip = now - state.pings[index].1;
        state.pings.drain(..=index);
        state.confirmed = written;
        state.last_pong = Some(now);
        state.best_round_trip = Some(
            state
                .best_round_trip
                .map_or(round_trip, |best| best.min(round_trip)),
        );
        state.answered_late = state.is_late(round_trip);
        drop(state);
        self.ready.notify_one();
    }

    fn is_dead(&self) -> bool {
        let state = self.state.lock();
        let (Some((_, pinged)), Some(answered)) = (state.pings.front(), state.last_pong) else {
            return false;
        };
        (*pinged).max(answered).elapsed() >= CLIENT_PONG_TIMEOUT
    }
}

impl BookState {
    /// The next book to write, unless the client is behind.
    fn take(&mut self) -> Option<Message> {
        if self.pending.is_empty() || self.is_behind(tokio::time::Instant::now()) {
            return None;
        }
        let book = self.pending.pop_front()?;
        Some(Message::Text(book.frame))
    }

    /// Never true without an outstanding ping, whose answer resumes the writer.
    fn is_behind(&self, now: tokio::time::Instant) -> bool {
        self.written - self.confirmed > CLIENT_BOOK_WINDOW
            && self
                .pings
                .front()
                .is_some_and(|(_, at)| self.answered_late || self.is_late(now - *at))
    }

    fn is_late(&self, round_trip: Duration) -> bool {
        self.best_round_trip
            .is_some_and(|best| round_trip > best.min(CLIENT_MAX_ROUND_TRIP) + CLIENT_BOOK_DELAY)
    }

    /// Whether a new book replaces its topic's waiting one: the client is
    /// behind, or the socket itself has stopped taking frames.
    fn newest_only(&self, now: tokio::time::Instant) -> bool {
        self.last_pong.is_some()
            && (self.is_behind(now)
                || self.pending.len() >= CLIENT_OUTGOING_QUEUE_CAPACITY / 2
                || self
                    .pending
                    .front()
                    .is_some_and(|book| now - book.since > CLIENT_BOOK_DELAY))
    }
}

/// Writes one client's frames until the queue closes or the socket fails.
/// Queued frames go first; books use what is left of the link.
async fn write_client_frames<S>(
    mut socket: S,
    mut outgoing_receiver: Receiver<Message>,
    books: Arc<BookMailbox>,
) where
    S: Sink<Message> + Unpin,
{
    let mut next_flush = tokio::time::Instant::now();
    loop {
        let message = match books.next_frame(&mut outgoing_receiver) {
            Some(message) => message,
            None => tokio::select! {
                biased;
                message = outgoing_receiver.recv() => match message {
                    Some(message) => message,
                    None => break,
                },
                _ = books.ready.notified() => continue,
            },
        };
        if write_client_frame(&mut socket, &books, message)
            .await
            .is_err()
        {
            break;
        }
        // Flushed moments ago: this client is mid-burst. Let the rest of
        // the burst queue up instead of sending one packet per frame.
        if tokio::time::Instant::now() < next_flush {
            tokio::time::sleep_until(next_flush).await;
        }
        // Coalesce what is already queued into one flush (one socket
        // write). The bounded outgoing queue still closes a client that
        // cannot keep up with anything but books.
        let mut batched = 1;
        let mut failed = false;
        while batched < CLIENT_WRITE_BATCH {
            let Some(message) = books.next_frame(&mut outgoing_receiver) else {
                break;
            };
            if write_client_frame(&mut socket, &books, message)
                .await
                .is_err()
            {
                failed = true;
                break;
            }
            batched += 1;
        }
        if failed || socket.flush().await.is_err() {
            break;
        }
        next_flush = tokio::time::Instant::now() + CLIENT_FLUSH_INTERVAL;
    }
}

async fn write_client_frame<S>(
    socket: &mut S,
    books: &BookMailbox,
    message: Message,
) -> Result<(), S::Error>
where
    S: Sink<Message> + Unpin,
{
    let ping = match &message {
        Message::Text(text) => books.note_written(text.len()),
        _ => None,
    };
    socket.feed(message).await?;
    match ping {
        Some(ping) => socket.feed(ping).await,
        None => Ok(()),
    }
}

pub async fn trades_stream_ws(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_trades_stream_socket(socket, state))
}

async fn handle_trades_stream_socket(socket: WebSocket, state: AppState) {
    if !state.sockets.send_if_modified(|lifecycle| {
        if lifecycle.stopping {
            return false;
        }
        lifecycle.active += 1;
        true
    }) {
        return;
    }
    let _lease = SocketLease(state.sockets.clone());
    let mut stopping = state.sockets.subscribe();
    let (ws_sender, mut ws_receiver) = socket.split();
    let (outgoing_sender, outgoing_receiver) = channel::<Message>(CLIENT_OUTGOING_QUEUE_CAPACITY);
    let books = Arc::new(BookMailbox::new());
    let close_signal = Arc::new(Notify::new());
    let force_close = Arc::new(AtomicBool::new(false));

    let mut writer_task = tokio::spawn(write_client_frames(
        ws_sender,
        outgoing_receiver,
        books.clone(),
    ));
    let mut liveness = tokio::time::interval(CLIENT_PONG_TIMEOUT / 12);

    let mut subscriptions: HashMap<String, ClientSubscription> = HashMap::new();
    let mut stats_subscriptions: HashMap<String, MarketStatsClientSubscription> = HashMap::new();

    loop {
        let next_message = tokio::select! {
            _ = stopping.wait_for(|state| state.stopping) => {
                force_close.store(true, Ordering::Release);
                break;
            }
            _ = close_signal.notified() => {
                force_close.store(true, Ordering::Release);
                warn!("closing websocket client after forwarder backpressure");
                break;
            }
            _ = liveness.tick() => {
                if books.is_dead() {
                    force_close.store(true, Ordering::Release);
                    warn!("closing websocket client: it stopped answering pings");
                    break;
                }
                continue;
            }
            next_message = ws_receiver.next() => next_message,
        };

        let Some(next_message) = next_message else {
            break;
        };

        let message = match next_message {
            Ok(message) => message,
            Err(err) => {
                warn!(error = %err, "client websocket read error");
                break;
            }
        };

        match message {
            Message::Ping(payload) => {
                if outgoing_sender.try_send(Message::Pong(payload)).is_err() {
                    force_close.store(true, Ordering::Release);
                    break;
                }
            }
            Message::Pong(payload) => books.confirm(&payload),
            Message::Close(_) => {
                break;
            }
            other => {
                let text = match ws_message_to_text(other) {
                    Ok(Some(text)) => text,
                    Ok(None) => continue,
                    Err(err) => {
                        if !send_ws_error(&outgoing_sender, "INVALID_MESSAGE", err) {
                            force_close.store(true, Ordering::Release);
                            break;
                        }
                        continue;
                    }
                };

                let command = match parse_stream_command(&text) {
                    Ok(command) => command,
                    Err(err) => {
                        if !send_error_frame(
                            &outgoing_sender,
                            "INVALID_COMMAND",
                            err.message,
                            err.channel,
                            err.topic.as_ref(),
                        ) {
                            force_close.store(true, Ordering::Release);
                            break;
                        }
                        continue;
                    }
                };

                let keep_open = tokio::select! {
                    _ = stopping.wait_for(|state| state.stopping) => false,
                    keep_open = handle_stream_command(
                        &state,
                        command,
                        &outgoing_sender,
                        &books,
                        &close_signal,
                        &mut subscriptions,
                        &mut stats_subscriptions,
                        &force_close,
                    ) => keep_open,
                };
                if !keep_open {
                    force_close.store(true, Ordering::Release);
                    break;
                }
            }
        }
    }

    for (_key, subscription) in subscriptions {
        subscription.forward_task.abort();
        let _ = subscription.forward_task.await;
    }
    for (_, subscription) in stats_subscriptions {
        subscription.forward_task.abort();
        let _ = subscription.forward_task.await;
        state
            .market_stats
            .unsubscribe_by_key(&subscription.key)
            .await;
    }

    drop(outgoing_sender);
    if force_close.load(Ordering::Acquire) {
        writer_task.abort();
    }
    tokio::select! {
        _ = &mut writer_task => {},
        _ = async { let _ = stopping.wait_for(|state| state.stopping).await; } => {
            writer_task.abort();
            let _ = writer_task.await;
        },
    }
}

async fn handle_stream_command(
    state: &AppState,
    command: ParsedStreamCommand,
    outgoing_sender: &Sender<Message>,
    books: &Arc<BookMailbox>,
    close_signal: &Arc<Notify>,
    subscriptions: &mut HashMap<String, ClientSubscription>,
    stats_subscriptions: &mut HashMap<String, MarketStatsClientSubscription>,
    force_close: &Arc<AtomicBool>,
) -> bool {
    match command {
        ParsedStreamCommand::SubscribeMarketStats(request) => {
            let topic = match state.market_stats.normalize_request(request.clone()) {
                Ok(topic) => topic,
                Err(error) => return send_stats_error(outgoing_sender, &request, error),
            };
            let key = match projection_key(&topic) {
                Ok(key) => key,
                Err(error) => return send_stats_error(outgoing_sender, &topic, error),
            };
            if let Some(existing) = stats_subscriptions.get(&key) {
                return send_ws_json(
                    outgoing_sender,
                    &WsAckMessage {
                        message_type: "alreadySubscribed",
                        op: "subscribe",
                        channel: MARKET_STATS_CHANNEL,
                        topic: &existing.topic,
                    },
                );
            }
            if stats_subscriptions.len() >= 16 {
                return send_topic_error(
                    outgoing_sender,
                    MARKET_STATS_CHANNEL,
                    &topic,
                    "SUBSCRIPTION_LIMIT",
                    "at most 16 statistics subscriptions are allowed per connection",
                );
            }
            let result = tokio::select! {
                _ = close_signal.notified() => return false,
                result = state.market_stats.subscribe(request) => result,
            };
            let subscription = match result {
                Ok(subscription) => subscription,
                Err(error) => return send_stats_error(outgoing_sender, &topic, error),
            };
            if !send_ws_json(
                outgoing_sender,
                &WsAckMessage {
                    message_type: "subscribed",
                    op: "subscribe",
                    channel: MARKET_STATS_CHANNEL,
                    topic: &subscription.topic,
                },
            ) {
                state
                    .market_stats
                    .unsubscribe_by_key(&subscription.key)
                    .await;
                force_close.store(true, Ordering::Release);
                close_signal.notify_one();
                return false;
            }
            let forward_task = spawn_market_stats_forwarder(
                subscription.topic.clone(),
                subscription.receiver,
                outgoing_sender.clone(),
                close_signal.clone(),
                force_close.clone(),
            );
            stats_subscriptions.insert(
                key,
                MarketStatsClientSubscription {
                    topic: subscription.topic,
                    key: subscription.key,
                    forward_task,
                },
            );
            true
        }
        ParsedStreamCommand::UnsubscribeMarketStats(request) => {
            // Canonicalize syntax/scope only: vanished identities must remain unsubscribable.
            let topic = match state.market_stats.normalize_request(request.clone()) {
                Ok(topic) => topic,
                Err(error) => return send_stats_error(outgoing_sender, &request, error),
            };
            let key = match projection_key(&topic) {
                Ok(key) => key,
                Err(error) => return send_stats_error(outgoing_sender, &topic, error),
            };
            let Some(existing) = stats_subscriptions.remove(&key) else {
                return send_topic_error(
                    outgoing_sender,
                    MARKET_STATS_CHANNEL,
                    &topic,
                    "NOT_SUBSCRIBED",
                    "topic is not currently subscribed on this connection",
                );
            };
            existing.forward_task.abort();
            let _ = existing.forward_task.await;
            state.market_stats.unsubscribe_by_key(&existing.key).await;
            send_ws_json(
                outgoing_sender,
                &WsAckMessage {
                    message_type: "unsubscribed",
                    op: "unsubscribe",
                    channel: MARKET_STATS_CHANNEL,
                    topic: &existing.topic,
                },
            )
        }
        ParsedStreamCommand::Ping => send_ws_json(
            outgoing_sender,
            &WsPongMessage {
                message_type: "pong",
            },
        ),
        ParsedStreamCommand::Subscribe { channel, topic } => {
            let request_topic = topic.clone();

            // Resolve owned metadata/policy once, then attach without resolving
            // twice. Cancellation during either wait leaves no orphaned demand:
            // the RAII receiver only exists once a subscription is owned.
            let prepared = tokio::select! {
                _ = close_signal.notified() => return false,
                result = state.realtime.prepare(channel, topic) => result,
            };
            let prepared = match prepared {
                Ok(prepared) => prepared,
                Err(err) => {
                    return send_topic_error(
                        outgoing_sender,
                        channel.as_str(),
                        &request_topic,
                        "INVALID_TOPIC",
                        err.to_string(),
                    );
                }
            };

            let client_key = prepared.client_key().to_string();

            if let Some(existing) = subscriptions.get(&client_key) {
                return send_ws_json(
                    outgoing_sender,
                    &WsAckMessage {
                        message_type: "alreadySubscribed",
                        op: "subscribe",
                        channel: channel.as_str(),
                        topic: &existing.topic,
                    },
                );
            }
            if subscriptions.len() >= CLIENT_REALTIME_SUBSCRIPTION_LIMIT {
                return send_topic_error(
                    outgoing_sender,
                    channel.as_str(),
                    &request_topic,
                    "SUBSCRIPTION_LIMIT",
                    "at most 200 realtime subscriptions are allowed per connection",
                );
            }

            let subscription = tokio::select! {
                _ = close_signal.notified() => return false,
                result = state.realtime.subscribe_prepared(prepared) => result,
            };
            let subscription = match subscription {
                Ok(subscription) => subscription,
                Err(err) => {
                    return send_topic_error(
                        outgoing_sender,
                        channel.as_str(),
                        &request_topic,
                        "SUBSCRIBE_FAILED",
                        err.to_string(),
                    );
                }
            };

            let key = subscription.key;
            let topic = subscription.topic;
            let levels_limit = subscription.levels_limit;
            let receiver = subscription.receiver;

            // Enqueue the acknowledgement before the forwarder exists: it is the
            // first frame in the queue, so the first update can never overtake
            // `subscribed` for this topic.
            if !send_ws_json(
                outgoing_sender,
                &WsAckMessage {
                    message_type: "subscribed",
                    op: "subscribe",
                    channel: channel.as_str(),
                    topic: &topic,
                },
            ) {
                // Returning drops the still-owned receiver, releasing demand.
                force_close.store(true, Ordering::Release);
                close_signal.notify_one();
                return false;
            }

            let forward_task = spawn_realtime_forwarder(
                channel,
                topic.clone(),
                levels_limit,
                receiver,
                outgoing_sender.clone(),
                books.clone(),
                Arc::from(key.as_str()),
                close_signal.clone(),
            );

            subscriptions.insert(
                key,
                ClientSubscription {
                    channel,
                    topic,
                    request_topic,
                    forward_task,
                },
            );

            true
        }
        ParsedStreamCommand::Unsubscribe { channel, topic } => {
            let client_key =
                match client_key_for_unsubscribe(state, channel, &topic, subscriptions).await {
                    Ok(client_key) => client_key,
                    Err(err) => {
                        return send_topic_error(
                            outgoing_sender,
                            channel.as_str(),
                            &topic,
                            "INVALID_TOPIC",
                            err,
                        )
                    }
                };

            let Some(existing) = subscriptions.remove(&client_key) else {
                return send_topic_error(
                    outgoing_sender,
                    channel.as_str(),
                    &topic,
                    "NOT_SUBSCRIBED",
                    "topic is not currently subscribed on this connection",
                );
            };

            // Abort+await releases the receiver (and thus this viewer's demand)
            // before acknowledging, without any network unsubscribe round trip.
            existing.forward_task.abort();
            let _ = existing.forward_task.await;
            books.discard(&client_key);

            send_ws_json(
                outgoing_sender,
                &WsAckMessage {
                    message_type: "unsubscribed",
                    op: "unsubscribe",
                    channel: channel.as_str(),
                    topic: &existing.topic,
                },
            )
        }
    }
}

/// Canonical client key for an unsubscribe. The exact original request topic or
/// the previously canonicalized topic already held on this connection is matched
/// locally, so releasing a known subscription never needs metadata/network (it
/// still works during a metadata outage). Unmatched aliases fall back to
/// `prepare`, which canonicalizes them exactly like subscribe does.
async fn client_key_for_unsubscribe(
    state: &AppState,
    channel: RealtimeChannel,
    topic: &RealtimeTopic,
    subscriptions: &HashMap<String, ClientSubscription>,
) -> Result<String, String> {
    for (client_key, existing) in subscriptions {
        if existing.channel == channel
            && (topics_equal(&existing.request_topic, topic)
                || topics_equal(&existing.topic, topic))
        {
            return Ok(client_key.clone());
        }
    }

    state
        .realtime
        .prepare(channel, topic.clone())
        .await
        .map(|prepared| prepared.client_key().to_string())
        .map_err(|err| err.to_string())
}

fn topics_equal(left: &RealtimeTopic, right: &RealtimeTopic) -> bool {
    left.exchange == right.exchange && left.symbol == right.symbol && left.params == right.params
}

/// Serializes a borrowed top-N view of the owned shared book. The forwarder
/// never clones the full-depth vectors merely to truncate them per client.
fn orderbook_view(orderbook: &CcxtOrderBook, levels_limit: usize) -> WsOrderBookView<'_> {
    WsOrderBookView {
        metadata: &orderbook.metadata,
        asks: &orderbook.asks[..orderbook.asks.len().min(levels_limit)],
        bids: &orderbook.bids[..orderbook.bids.len().min(levels_limit)],
        datetime: orderbook.datetime.as_deref(),
        timestamp: orderbook.timestamp,
        nonce: orderbook.nonce,
        symbol: orderbook.symbol.as_deref(),
    }
}

/// One forwarder over the RAII receiver: it owns this viewer's demand, and
/// dropping it (abort/unsubscribe/disconnect) removes exactly this viewer.
#[allow(clippy::too_many_arguments)]
fn spawn_realtime_forwarder(
    channel: RealtimeChannel,
    topic: RealtimeTopic,
    levels_limit: usize,
    mut receiver: RealtimeReceiver,
    outgoing_sender: Sender<Message>,
    books: Arc<BookMailbox>,
    client_key: Arc<str>,
    close_signal: Arc<Notify>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        // Fixed for the lifetime of the subscription; only `data` varies.
        let topic_json = serde_json::to_string(&topic).ok();
        let amount_mode = receiver.book_amount_mode();
        loop {
            let delivered = match receiver.recv_shared().await {
                Ok((update, encoded)) => {
                    // A sole viewer serializes its frame directly. Otherwise
                    // the `data` payload is serialized once per publication and
                    // shared by every viewer of the same view.
                    let shared = topic_json
                        .as_deref()
                        .filter(|_| receiver.is_shared())
                        .map(|topic_json| (topic_json, &*encoded));
                    match update {
                        RealtimeUpdate::Trades(trades) => match shared {
                            Some((topic_json, encoded)) => send_shared_frame(
                                &outgoing_sender,
                                "trades",
                                topic_json,
                                encoded,
                                (0, BookAmountMode::Native),
                                &trades.as_slice(),
                            ),
                            None => send_ws_json(
                                &outgoing_sender,
                                &WsTradesUpdate {
                                    message_type: "trades",
                                    topic: &topic,
                                    data: trades.as_ref(),
                                },
                            ),
                        },
                        RealtimeUpdate::OrderBook(orderbook) => {
                            let view = orderbook_view(&orderbook, levels_limit);
                            let frame = match shared {
                                Some((topic_json, encoded)) => {
                                    // Viewers whose depth exceeds the published
                                    // book all render the same complete view.
                                    let depth = view.asks.len().max(view.bids.len());
                                    shared_frame(
                                        "orderbook",
                                        topic_json,
                                        encoded,
                                        (depth, amount_mode),
                                        &view,
                                    )
                                }
                                None => encode_ws_json(&WsOrderBookUpdate {
                                    message_type: "orderbook",
                                    topic: &topic,
                                    data: view,
                                }),
                            };
                            frame.is_some_and(|frame| books.push(&client_key, frame))
                        }
                        RealtimeUpdate::Ohlcv(candles) => match shared {
                            Some((topic_json, encoded)) => send_shared_frame(
                                &outgoing_sender,
                                "ohlcv",
                                topic_json,
                                encoded,
                                (0, BookAmountMode::Native),
                                &candles.as_slice(),
                            ),
                            None => send_ws_json(
                                &outgoing_sender,
                                &WsOhlcvUpdate {
                                    message_type: "ohlcv",
                                    topic: &topic,
                                    data: candles.as_ref(),
                                },
                            ),
                        },
                        // Forced executions are rare and small: one direct
                        // serialization per viewer, no shared-encoding slot.
                        RealtimeUpdate::Liquidations(batch) => send_ws_json(
                            &outgoing_sender,
                            &WsLiquidationsUpdate {
                                message_type: "liquidations",
                                topic: &topic,
                                mode: if batch.snapshot { "snapshot" } else { "update" },
                                data: &batch.rows,
                            },
                        ),
                        // Rows lost upstream of the feed are a gap for the
                        // viewer just as its own lag is: same warning frame.
                        RealtimeUpdate::LiquidationsDropped(rows) => send_ws_json(
                            &outgoing_sender,
                            &WsLagWarning {
                                message_type: "warning",
                                code: "CLIENT_LAGGED",
                                message: SOURCE_LAG_MESSAGE.to_string(),
                                channel: channel.as_str(),
                                topic: &topic,
                                dropped_messages: rows,
                            },
                        ),
                        // Internal ticker acquisition is projected by the revisioned
                        // statistics forwarder, never emitted as a public realtime topic.
                        RealtimeUpdate::Statistics(_) => {
                            unreachable!("statistics demand is internal")
                        }
                        // Source lifecycle error: surface it as a WS error envelope and
                        // never invent a successful update. A book still waiting
                        // predates the error and must not follow it.
                        RealtimeUpdate::Error(error) => {
                            books.discard(&client_key);
                            send_topic_error(
                                &outgoing_sender,
                                channel.as_str(),
                                &topic,
                                "UPSTREAM_ERROR",
                                error.to_string(),
                            )
                        }
                    }
                }
                Err(broadcast::error::RecvError::Lagged(skipped)) => send_ws_json(
                    &outgoing_sender,
                    &WsLagWarning {
                        message_type: "warning",
                        code: "CLIENT_LAGGED",
                        message: "client lagged behind realtime stream".to_string(),
                        channel: channel.as_str(),
                        topic: &topic,
                        dropped_messages: skipped,
                    },
                ),
                Err(broadcast::error::RecvError::Closed) => {
                    return;
                }
            };
            if !delivered {
                close_signal.notify_one();
                return;
            }
        }
    })
}

/// Queues a [`shared_frame`].
fn send_shared_frame<T: Serialize>(
    outgoing_sender: &Sender<Message>,
    kind: &str,
    topic_json: &str,
    encoded: &EncodedPayloads,
    variant: (usize, BookAmountMode),
    data: &T,
) -> bool {
    shared_frame(kind, topic_json, encoded, variant, data)
        .is_some_and(|frame| send_ws_text(outgoing_sender, frame))
}

/// `{"type":<kind>,"topic":<topic>,"data":<data>}` where the serialized
/// `data` is shared across the publication's viewers. Byte-identical to
/// serializing the corresponding `Ws*Update` envelope directly.
fn shared_frame<T: Serialize>(
    kind: &str,
    topic_json: &str,
    encoded: &EncodedPayloads,
    variant: (usize, BookAmountMode),
    data: &T,
) -> Option<String> {
    let data = encoded.get_or_encode(variant, || encode_ws_json(data))?;
    Some(data_frame(kind, topic_json, &data))
}

fn data_frame(kind: &str, topic_json: &str, data: &str) -> String {
    const TYPE: &str = "{\"type\":\"";
    const TOPIC: &str = "\",\"topic\":";
    const DATA: &str = ",\"data\":";
    let mut frame = String::with_capacity(
        TYPE.len() + kind.len() + TOPIC.len() + topic_json.len() + DATA.len() + data.len() + 1,
    );
    frame.push_str(TYPE);
    frame.push_str(kind);
    frame.push_str(TOPIC);
    frame.push_str(topic_json);
    frame.push_str(DATA);
    frame.push_str(data);
    frame.push('}');
    frame
}

fn parse_stream_command(payload: &str) -> Result<ParsedStreamCommand, CommandError> {
    let command = serde_json::from_str::<ClientStreamCommand>(payload)
        .map_err(|err| format!("invalid JSON command: {err}"))?;

    let op = command.op.trim().to_ascii_lowercase();
    match op.as_str() {
        "ping" => Ok(ParsedStreamCommand::Ping),
        "subscribe" | "unsubscribe" => {
            let channel_value = command
                .channel
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase();

            if channel_value == MARKET_STATS_CHANNEL {
                let mut value = serde_json::json!({
                    "marketIds": command.market_ids, "fields": command.fields, "params": command.params,
                });
                if let Some(exchange) = command.exchange {
                    value["exchange"] = Value::String(exchange);
                }
                let refused = |message: String, topic: Value| CommandError {
                    message,
                    channel: Some(MARKET_STATS_CHANNEL),
                    topic: Some(topic),
                };
                if command
                    .symbol
                    .as_deref()
                    .is_some_and(|symbol| !symbol.is_empty())
                {
                    return Err(refused(
                        "marketstats uses marketIds, not symbol".to_string(),
                        value,
                    ));
                }
                let request = serde_json::from_value(value.clone()).map_err(|error| {
                    refused(format!("invalid statistics command: {error}"), value)
                })?;
                return Ok(if op == "subscribe" {
                    ParsedStreamCommand::SubscribeMarketStats(request)
                } else {
                    ParsedStreamCommand::UnsubscribeMarketStats(request)
                });
            }

            let channel = if channel_value.is_empty() {
                RealtimeChannel::Trades
            } else if let Some(channel) = RealtimeChannel::from_client_value(&channel_value) {
                channel
            } else {
                return Err(format!(
                    "unsupported channel `{channel_value}`; supported channels: `trades`, `orderbook`, `ohlcv`, `liquidations`, `marketstats`"
                )
                .into());
            };

            // No canonical topic exists for a refused one: echo what was sent.
            let sent = serde_json::json!({
                "exchange": command.exchange, "symbol": command.symbol, "params": command.params,
            });
            let topic = RealtimeTopic::for_channel(
                channel,
                command.exchange,
                command.symbol,
                command.params,
            )
            .map_err(|message| CommandError {
                message,
                channel: Some(channel.as_str()),
                topic: Some(sent),
            })?;

            if op == "subscribe" {
                Ok(ParsedStreamCommand::Subscribe { channel, topic })
            } else {
                Ok(ParsedStreamCommand::Unsubscribe { channel, topic })
            }
        }
        other => Err(format!(
            "unsupported op `{other}`; expected `subscribe`, `unsubscribe`, or `ping`"
        )
        .into()),
    }
}

fn ws_message_to_text(message: Message) -> Result<Option<String>, String> {
    match message {
        Message::Text(text) => Ok(Some(text.to_string())),
        Message::Binary(binary) => String::from_utf8(binary.to_vec())
            .map(Some)
            .map_err(|err| format!("invalid UTF-8 websocket payload: {err}")),
        Message::Ping(_) | Message::Pong(_) | Message::Close(_) => Ok(None),
    }
}

fn send_stats_error<T: Serialize>(
    outgoing_sender: &Sender<Message>,
    topic: &T,
    error: ApiError,
) -> bool {
    let code = match &error {
        ApiError::Validation(_) => "INVALID_TOPIC",
        ApiError::UnsupportedExchange(_) => "UNSUPPORTED_EXCHANGE",
        ApiError::UnsupportedFeature(_) => "UNSUPPORTED_FEATURE",
        ApiError::Exchange(_) => "SUBSCRIBE_FAILED",
    };
    send_topic_error(
        outgoing_sender,
        MARKET_STATS_CHANNEL,
        topic,
        code,
        error.to_string(),
    )
}

/// An error that answers no identifiable command.
fn send_ws_error(
    outgoing_sender: &Sender<Message>,
    code: &'static str,
    message: impl Into<String>,
) -> bool {
    send_error_frame(outgoing_sender, code, message, None, None::<&Value>)
}

/// An error about one channel's topic.
fn send_topic_error<T: Serialize>(
    outgoing_sender: &Sender<Message>,
    channel: &'static str,
    topic: &T,
    code: &'static str,
    message: impl Into<String>,
) -> bool {
    send_error_frame(outgoing_sender, code, message, Some(channel), Some(topic))
}

fn send_error_frame<T: Serialize>(
    outgoing_sender: &Sender<Message>,
    code: &'static str,
    message: impl Into<String>,
    channel: Option<&'static str>,
    topic: Option<&T>,
) -> bool {
    send_ws_json(
        outgoing_sender,
        &WsErrorMessage {
            message_type: "error",
            code,
            message: message.into(),
            channel,
            topic,
        },
    )
}

fn send_ws_json<T: Serialize>(outgoing_sender: &Sender<Message>, payload: &T) -> bool {
    encode_ws_json(payload).is_some_and(|encoded| send_ws_text(outgoing_sender, encoded))
}

fn encode_ws_json<T: Serialize>(payload: &T) -> Option<String> {
    match serde_json::to_string(payload) {
        Ok(encoded) => Some(encoded),
        Err(err) => {
            warn!(error = %err, "failed to serialize websocket message");
            None
        }
    }
}

fn send_ws_text(outgoing_sender: &Sender<Message>, encoded: String) -> bool {
    match outgoing_sender.try_send(Message::Text(encoded)) {
        Ok(()) => true,
        Err(TrySendError::Full(_)) => {
            warn!("closing websocket client: outgoing queue is full");
            false
        }
        Err(TrySendError::Closed(_)) => false,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn orderbook_view_serializes_borrowed_top_n_without_cloning() {
        let topic = RealtimeTopic::from_client_request(
            Some("binance".to_string()),
            Some("BTC/USDT:USDT".to_string()),
            json!({"levels": 21}),
        )
        .expect("topic should be valid");
        let source = Arc::new(CcxtOrderBook {
            asks: (1..=30).map(|level| (100.0 + level as f64, 1.0)).collect(),
            bids: (1..=30)
                .rev()
                .map(|level| (100.0 - level as f64, 2.0))
                .collect(),
            datetime: Some("2026-01-01T00:00:00.000Z".to_string()),
            timestamp: Some(1_700_000_000_000),
            nonce: Some(123),
            symbol: Some("BTC/USDT:USDT".to_string()),
            ..Default::default()
        });

        let view = orderbook_view(&source, 21);
        assert_eq!(view.bids.len(), 21);
        assert_eq!(view.asks.len(), 21);

        let value = serde_json::to_value(WsOrderBookUpdate {
            message_type: "orderbook",
            topic: &topic,
            data: view,
        })
        .expect("update should serialize");
        assert_eq!(value["type"], "orderbook");
        assert_eq!(value["topic"]["exchange"], "binance");
        assert_eq!(value["data"]["bids"].as_array().unwrap().len(), 21);
        assert_eq!(value["data"]["asks"].as_array().unwrap().len(), 21);
        assert_eq!(value["data"]["nonce"], 123);
        assert_eq!(value["data"]["symbol"], "BTC/USDT:USDT");
        let rest = serde_json::to_value(source.as_ref()).unwrap();
        for field in [
            "amountUnit",
            "amountCurrency",
            "sourceAmountUnit",
            "amountConversion",
            "liquidityKind",
            "liquidityTimestamp",
        ] {
            assert_eq!(value["data"][field], rest[field]);
        }
        assert_eq!(value["data"]["amountUnit"], "unknown");
        // The owned source book stays full-depth; only the view is truncated.
        assert_eq!(source.bids.len(), 30);
        assert_eq!(source.asks.len(), 30);
    }

    #[test]
    fn control_frames_name_their_channel_and_keep_every_existing_member() {
        let topic = RealtimeTopic::from_client_request(
            Some("extended".to_string()),
            Some("BTC/USDC:USDC".to_string()),
            json!({}),
        )
        .unwrap();
        let wire = json!({"exchange": "extended", "symbol": "BTC/USDC:USDC", "params": {}});
        for (message_type, op) in [
            ("subscribed", "subscribe"),
            ("alreadySubscribed", "subscribe"),
            ("unsubscribed", "unsubscribe"),
        ] {
            for channel in [RealtimeChannel::Trades, RealtimeChannel::Liquidations] {
                assert_eq!(
                    serde_json::to_value(WsAckMessage {
                        message_type,
                        op,
                        channel: channel.as_str(),
                        topic: &topic,
                    })
                    .unwrap(),
                    json!({"type": message_type, "op": op, "channel": channel.as_str(), "topic": wire})
                );
            }
        }
        assert_eq!(
            serde_json::to_value(WsErrorMessage {
                message_type: "error",
                code: "UPSTREAM_ERROR",
                message: "lost".to_string(),
                channel: Some(RealtimeChannel::Liquidations.as_str()),
                topic: Some(&topic),
            })
            .unwrap(),
            json!({"type": "error", "code": "UPSTREAM_ERROR", "message": "lost",
                "channel": "liquidations", "topic": wire})
        );
        assert_eq!(
            serde_json::to_value(WsLagWarning {
                message_type: "warning",
                code: "CLIENT_LAGGED",
                message: "client lagged behind realtime stream".to_string(),
                channel: RealtimeChannel::Liquidations.as_str(),
                topic: &topic,
                dropped_messages: 7,
            })
            .unwrap(),
            json!({"type": "warning", "code": "CLIENT_LAGGED",
                "message": "client lagged behind realtime stream",
                "channel": "liquidations", "topic": wire, "droppedMessages": 7})
        );
        // An error that answers no command is exactly the frame it was before.
        assert_eq!(
            serde_json::to_value(WsErrorMessage {
                message_type: "error",
                code: "INVALID_MESSAGE",
                message: "bad".to_string(),
                channel: None,
                topic: None::<&Value>,
            })
            .unwrap(),
            json!({"type": "error", "code": "INVALID_MESSAGE", "message": "bad"})
        );
    }

    #[test]
    fn refused_commands_report_the_channel_and_topic_they_named() {
        let refused = |command: Value| match parse_stream_command(&command.to_string()) {
            Err(error) => (error.channel, error.topic),
            Ok(_) => panic!("{command} must be refused"),
        };
        // Aliases resolve to the canonical channel name; the topic is echoed
        // as sent because no canonical one exists.
        assert_eq!(
            refused(json!({"op": "subscribe", "channel": "order_book", "exchange": "Bybit"})),
            (
                Some("orderbook"),
                Some(json!({"exchange": "Bybit", "symbol": null, "params": null}))
            )
        );
        assert_eq!(
            refused(
                json!({"op": "unsubscribe", "channel": "liquidations", "symbol": "BTC", "params": []})
            ),
            (
                Some("liquidations"),
                Some(json!({"exchange": null, "symbol": "BTC", "params": []}))
            )
        );
        assert_eq!(
            refused(
                json!({"op": "subscribe", "channel": "marketstats", "exchange": "bybit", "symbol": "BTC"})
            ),
            (
                Some("marketstats"),
                Some(
                    json!({"exchange": "bybit", "marketIds": null, "fields": null, "params": null})
                )
            )
        );
        assert_eq!(
            refused(json!({"op": "subscribe", "channel": "marketstats", "fields": ["unknown"]})),
            (
                Some("marketstats"),
                Some(json!({"marketIds": null, "fields": ["unknown"], "params": null}))
            )
        );
        // Nothing can be attributed to an unknown channel, op or non-command.
        for command in [
            json!({"op": "subscribe", "channel": "funding", "symbol": "BTC"}),
            json!({"op": "resubscribe", "channel": "trades", "symbol": "BTC"}),
            json!("not a command object"),
        ] {
            assert_eq!(refused(command), (None, None));
        }
        // A liquidations topic may omit its symbol; trades may not.
        assert!(parse_stream_command(r#"{"op":"subscribe","channel":"liquidations"}"#).is_ok());
        assert_eq!(
            refused(json!({"op": "subscribe", "channel": "trades"})).0,
            Some("trades")
        );
    }

    #[test]
    fn shared_frames_are_byte_identical_to_direct_serialization() {
        let topic = RealtimeTopic::from_client_request(
            Some("binance".to_string()),
            Some("BTC/USDT:USDT".to_string()),
            json!({"levels": 3, "category": "linear \"quoted\""}),
        )
        .expect("topic should be valid");
        let topic_json = serde_json::to_string(&topic).unwrap();

        let book = CcxtOrderBook {
            asks: (1..=5).map(|level| (100.5 + level as f64, 0.001)).collect(),
            bids: (1..=5).map(|level| (100.5 - level as f64, 1e-7)).collect(),
            datetime: Some("2026-01-01T00:00:00.000Z".to_string()),
            timestamp: Some(1_700_000_000_000),
            nonce: None,
            symbol: Some("BTC/USDT:USDT".to_string()),
            ..Default::default()
        };
        assert_eq!(
            data_frame(
                "orderbook",
                &topic_json,
                &serde_json::to_string(&orderbook_view(&book, 3)).unwrap()
            ),
            serde_json::to_string(&WsOrderBookUpdate {
                message_type: "orderbook",
                topic: &topic,
                data: orderbook_view(&book, 3),
            })
            .unwrap()
        );

        let trades = vec![CcxtTrade {
            info: json!({"native": [1, "two"]}),
            amount: Some(0.5),
            datetime: None,
            id: Some("42".to_string()),
            order: None,
            price: Some(101.25),
            timestamp: Some(1_700_000_000_001),
            trade_type: None,
            side: Some("buy".to_string()),
            symbol: Some("BTC/USDT:USDT".to_string()),
            taker_or_maker: None,
            cost: Some(50.625),
            fee: None,
            forced: None,
        }];
        assert_eq!(
            data_frame(
                "trades",
                &topic_json,
                &serde_json::to_string(&trades.as_slice()).unwrap()
            ),
            serde_json::to_string(&WsTradesUpdate {
                message_type: "trades",
                topic: &topic,
                data: &trades,
            })
            .unwrap()
        );

        let candles: Vec<CcxtOhlcv> = vec![
            (1_700_000_000_000, 1.0, 2.0, 0.5, 1.5, Some(10.0)),
            (1_700_000_060_000, 1.5, 2.5, 1.0, 2.0, None),
        ];
        assert_eq!(
            data_frame(
                "ohlcv",
                &topic_json,
                &serde_json::to_string(&candles.as_slice()).unwrap()
            ),
            serde_json::to_string(&WsOhlcvUpdate {
                message_type: "ohlcv",
                topic: &topic,
                data: &candles,
            })
            .unwrap()
        );
    }

    #[test]
    fn parse_stream_command_supports_all_realtime_channels() {
        let orderbook_payload = json!({
            "op": "subscribe",
            "channel": "orderbook",
            "exchange": "bybit",
            "symbol": "BTC/USDT:USDT",
            "params": {"category": "linear", "levels": 50}
        })
        .to_string();

        let ohlcv_payload = json!({
            "op": "unsubscribe",
            "channel": "ohlcv",
            "exchange": "binance",
            "symbol": "BTC/USDT:USDT",
            "params": {"timeframe": "1m"}
        })
        .to_string();

        let orderbook_command = parse_stream_command(&orderbook_payload)
            .expect("orderbook command should parse successfully");
        let ohlcv_command =
            parse_stream_command(&ohlcv_payload).expect("ohlcv command should parse successfully");

        assert!(matches!(
            orderbook_command,
            ParsedStreamCommand::Subscribe {
                channel: RealtimeChannel::OrderBook,
                ..
            }
        ));

        assert!(matches!(
            ohlcv_command,
            ParsedStreamCommand::Unsubscribe {
                channel: RealtimeChannel::Ohlcv,
                ..
            }
        ));

        let unsupported = parse_stream_command(
            &json!({
                "op": "subscribe",
                "channel": "funding",
                "exchange": "bybit",
                "symbol": "BTC/USDT:USDT",
                "params": {}
            })
            .to_string(),
        );
        assert!(unsupported.is_err());
    }

    #[test]
    fn markets_cache_key_is_stable_for_equivalent_params() {
        let params_a = normalize_markets_params(json!({
            "b": 1,
            "a": {
                "y": 2,
                "x": 1
            }
        }));
        let params_b = normalize_markets_params(json!({
            "a": {
                "x": 1,
                "y": 2
            },
            "b": 1
        }));

        let key_a = markets_cache_key("bybit", &params_a, false).expect("key should build");
        let key_b = markets_cache_key("bybit", &params_b, false).expect("key should build");

        assert_eq!(key_a, key_b);
    }

    fn text(frame: &str) -> Option<Message> {
        Some(Message::Text(frame.to_string()))
    }

    /// A mailbox whose client answered its first ping, then fell behind.
    /// Returns the ping whose answer releases it.
    async fn behind() -> (BookMailbox, Vec<u8>) {
        let books = BookMailbox::new();
        let topic = Arc::from("warm-up");
        assert!(books.push(&topic, "first".to_string()));
        assert_eq!(books.state.lock().take(), text("first"));
        let Some(Message::Ping(ping)) = books.note_written(5) else {
            panic!("the first book is followed by a ping");
        };
        books.confirm(&ping);
        tokio::time::advance(CLIENT_PING_INTERVAL).await;
        let Some(Message::Ping(ping)) = books.note_written(CLIENT_BOOK_WINDOW as usize + 1) else {
            panic!("a ping follows the written bytes");
        };
        tokio::time::advance(CLIENT_BOOK_DELAY + Duration::from_millis(1)).await;
        (books, ping)
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_client_that_is_behind_skips_to_the_newest_book() {
        let (books, ping) = behind().await;
        let (btc, eth) = (Arc::from("btc"), Arc::from("eth"));
        for (topic, frame) in [(&btc, "b1"), (&eth, "e1"), (&btc, "b2"), (&btc, "b3")] {
            assert!(books.push(topic, frame.to_string()));
        }
        assert_eq!(books.state.lock().take(), None);

        // The replaced book keeps its topic's turn.
        books.confirm(&ping);
        assert_eq!(books.state.lock().take(), text("b3"));
        assert_eq!(books.state.lock().take(), text("e1"));

        // Caught up: a burst on one topic is delivered whole.
        for frame in ["b4", "b5", "b6"] {
            assert!(books.push(&btc, frame.to_string()));
        }
        for frame in ["b4", "b5", "b6"] {
            assert_eq!(books.state.lock().take(), text(frame));
        }
        assert_eq!(books.state.lock().take(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn much_data_in_flight_does_not_make_a_distant_client_slow() {
        let books = BookMailbox::new();
        let topic = Arc::from("btc");
        let round_trip = Duration::from_millis(700);
        assert!(books.push(&topic, "first".to_string()));
        books
            .state
            .lock()
            .take()
            .expect("nothing holds the first book");
        for _ in 0..3 {
            let Some(Message::Ping(ping)) = books.note_written(4 * CLIENT_BOOK_WINDOW as usize)
            else {
                panic!("a ping follows the written bytes");
            };
            tokio::time::advance(round_trip).await;
            assert!(books.push(&topic, "next".to_string()));
            assert_eq!(books.state.lock().take(), text("next"));
            books.confirm(&ping);
            tokio::time::advance(CLIENT_PING_INTERVAL).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_socket_that_stops_taking_frames_keeps_only_the_newest_books() {
        let books = BookMailbox::new();
        let topic = Arc::from("btc");
        let Some(Message::Ping(ping)) = ({
            assert!(books.push(&topic, "first".to_string()));
            books.state.lock().take();
            books.note_written(5)
        }) else {
            panic!("the first book is followed by a ping");
        };
        books.confirm(&ping);
        // Nothing is taken: the writer is stuck in a socket write.
        for index in 0..CLIENT_OUTGOING_QUEUE_CAPACITY * 2 {
            assert!(books.push(&topic, format!("b{index}")));
        }
        assert!(books.state.lock().pending.len() <= CLIENT_OUTGOING_QUEUE_CAPACITY / 2);
        tokio::time::advance(CLIENT_BOOK_DELAY + Duration::from_millis(1)).await;
        assert!(books.push(&topic, "newest".to_string()));
        assert_eq!(books.state.lock().take(), text("newest"));
        assert_eq!(books.state.lock().take(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn queued_frames_precede_books_and_an_ended_topic_leaves_none() {
        let (books, ping) = behind().await;
        let (btc, eth) = (Arc::from("btc"), Arc::from("eth"));
        let (sender, receiver) = channel(CLIENT_OUTGOING_QUEUE_CAPACITY);
        assert!(books.push(&btc, "before the error".to_string()));
        assert!(books.push(&eth, "unsubscribed".to_string()));
        for (topic, frame) in [("btc", "error"), ("eth", "unsubscribed ack")] {
            books.discard(topic);
            assert!(send_ws_text(&sender, frame.to_string()));
        }
        assert!(books.push(&btc, "after the error".to_string()));
        books.confirm(&ping);
        drop(sender);

        let mut written: Vec<Message> = Vec::new();
        write_client_frames(&mut written, receiver, Arc::new(books)).await;
        written.retain(|message| matches!(message, Message::Text(_)));
        assert_eq!(
            written,
            ["error", "unsubscribed ack", "after the error"].map(|frame| text(frame).unwrap())
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_never_answers_pings_keeps_the_bounded_queue() {
        let books = BookMailbox::new();
        let topic = Arc::from("btc");
        assert!(books.push(&topic, "first".to_string()));
        assert!(books.state.lock().take().is_some());
        assert!(books
            .note_written(10 * CLIENT_BOOK_WINDOW as usize)
            .is_some());
        // Not an answer to any ping of ours.
        books.confirm(b"");
        books.confirm(&[0; 8]);
        tokio::time::advance(10 * CLIENT_PONG_TIMEOUT).await;
        assert!(!books.is_dead());

        // Every book is delivered, none is held back or replaced.
        for index in 0..CLIENT_OUTGOING_QUEUE_CAPACITY {
            assert!(books.push(&topic, index.to_string()));
        }
        assert!(!books.push(&topic, "one too many".to_string()));
        for index in 0..CLIENT_OUTGOING_QUEUE_CAPACITY {
            assert_eq!(books.state.lock().take(), text(&index.to_string()));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_stops_answering_is_dead_only_with_a_ping_outstanding() {
        let (books, ping) = behind().await;
        tokio::time::advance(CLIENT_PONG_TIMEOUT - Duration::from_secs(1)).await;
        assert!(!books.is_dead());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(books.is_dead());

        books.confirm(&ping);
        tokio::time::advance(10 * CLIENT_PONG_TIMEOUT).await;
        assert!(!books.is_dead(), "an idle client owes no answer");
    }
}
