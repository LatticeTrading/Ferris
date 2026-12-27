//! Cached read-through proxy for the two files behind Hyperliquid's leaderboard
//! and vault pages: who trades with what result, every vault, and the names
//! both chose.
//!
//! Upstream: `leaderboard` (40 MB, 48,875 wallets) and `vaults` (14 MB, 9,482
//! vaults) on `https://stats-data.hyperliquid.xyz/Mainnet`, as observed on
//! 2026-12-27. They are rewritten about every hour, are never compressed, and
//! cost nothing of the request weight Hyperliquid counts per address.
//!
//! This is the only place that downloads them: one at a time, and only when a
//! request finds the cached rows expired. A file is parsed while it arrives,
//! off the async workers, and only the served fields are kept (under 20 MB).

use std::{
    cmp::Ordering,
    io::{BufReader, Read},
    sync::Arc,
    time::Duration,
};

use axum::{
    body::Bytes,
    extract::{rejection::QueryRejection, Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::json;
use tokio::sync::mpsc;

use crate::{
    defillama::loose_f64,
    proxy_cache::{self, Downloads, Policy, RefreshError, Slot, Snapshot},
    sources,
};

const DEFAULT_BASE_URL: &str = "https://stats-data.hyperliquid.xyz/Mainnet";
const SOURCE: &str = "hyperliquid";
const LEADERBOARD_URL: &str = "https://app.hyperliquid.xyz/leaderboard";
const VAULTS_URL: &str = "https://app.hyperliquid.xyz/vaults";

/// Largest upstream body accepted, three times the largest observed.
const MAX_BODY_BYTES: usize = 128 * 1024 * 1024;
/// Chunks of a file that wait for the parser.
const CHUNKS_AHEAD: usize = 16;
/// A failed refresh keeps serving the last good rows, flagged `stale`, for at
/// most this long.
const MAX_STALE: Duration = Duration::from_secs(6 * 3600);
const DEFAULT_LIMIT: usize = 500;
const MAX_LIMIT: usize = 1_000;
/// Longest name `/names` serves, in characters.
const MAX_NAME_CHARS: usize = 40;
/// How long a browser may reuse a response without asking this server again.
const CLIENT_CACHE_CONTROL: &str = "public, max-age=300";

#[derive(Debug, Clone)]
pub struct HyperliquidStatsConfig {
    /// Folder of `leaderboard` and `vaults`.
    pub base_url: String,
    pub ttl: Duration,
    /// Wait after a failed refresh before the same file is tried again.
    pub failure_backoff: Duration,
    pub request_timeout: Duration,
}

impl Default for HyperliquidStatsConfig {
    fn default() -> Self {
        Self {
            base_url: DEFAULT_BASE_URL.to_string(),
            ttl: Duration::from_secs(1800),
            failure_backoff: Duration::from_secs(60),
            request_timeout: Duration::from_secs(60),
        }
    }
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum HyperliquidStatsError {
    #[error("{0}")]
    Validation(String),
    #[error("Hyperliquid is switched off on this server")]
    SourceOff,
    #[error("Hyperliquid statistics request failed: {0}")]
    UpstreamRequest(String),
    #[error("Hyperliquid returned unexpected statistics: {0}")]
    UpstreamData(String),
    #[error("{0}")]
    Internal(String),
}

impl RefreshError for HyperliquidStatsError {
    fn retry_after(&self) -> Option<Duration> {
        None
    }

    fn is_definitive(&self) -> bool {
        false
    }

    fn internal(message: String) -> Self {
        Self::Internal(message)
    }
}

impl IntoResponse for HyperliquidStatsError {
    fn into_response(self) -> Response {
        let (status, code) = match &self {
            Self::Validation(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
            Self::SourceOff => (StatusCode::SERVICE_UNAVAILABLE, "SOURCE_OFF"),
            Self::UpstreamRequest(_) => (StatusCode::BAD_GATEWAY, "UPSTREAM_REQUEST_FAILED"),
            Self::UpstreamData(_) => (StatusCode::BAD_GATEWAY, "UPSTREAM_DATA_INVALID"),
            Self::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR"),
        };
        let body = Json(json!({"code": code, "message": self.to_string()}));
        (status, body).into_response()
    }
}

/// The periods Hyperliquid adds results up over.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Period {
    Day,
    Week,
    #[default]
    Month,
    AllTime,
}

/// One value for each [`Period`].
#[derive(Debug, Clone, Copy, Default)]
pub struct ByPeriod<T>([T; 4]);

impl<T: Copy + Default> ByPeriod<T> {
    pub fn of(&self, period: Period) -> T {
        self.0[period as usize]
    }

    /// From upstream's `[["day", …], …]`. A period that is missing stays empty.
    fn from_pairs<U>(pairs: Vec<(String, U)>, value: impl Fn(U) -> T) -> Self {
        let mut all = Self::default();
        for (name, one) in pairs {
            let period = match name.as_str() {
                "day" => Period::Day,
                "week" => Period::Week,
                "month" => Period::Month,
                "allTime" => Period::AllTime,
                _ => continue,
            };
            all.0[period as usize] = value(one);
        }
        all
    }
}

impl Performance {
    /// Whether trading can have made it: something was traded, and for no less
    /// than the profit or loss.
    fn is_traded(&self) -> bool {
        self.volume
            .is_some_and(|volume| volume > 0.0 && self.pnl.is_none_or(|pnl| pnl.abs() <= volume))
    }
}

/// What a wallet made in one period. `None` is unknown.
#[derive(Debug, Clone, Copy, Default, Deserialize)]
pub struct Performance {
    /// USD.
    #[serde(default, deserialize_with = "loose_f64")]
    pub pnl: Option<f64>,
    /// A fraction: 0.0121 is 1.21%.
    #[serde(default, deserialize_with = "loose_f64")]
    pub roi: Option<f64>,
    /// USD traded.
    #[serde(default, rename = "vlm", deserialize_with = "loose_f64")]
    pub volume: Option<f64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(from = "UpstreamTrader")]
pub struct Trader {
    /// Lower case, as every address here.
    pub address: Box<str>,
    /// Chosen by the wallet itself.
    pub name: Option<Box<str>>,
    /// USD.
    pub account_value: Option<f64>,
    pub performance: ByPeriod<Performance>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpstreamTrader {
    eth_address: String,
    #[serde(default, deserialize_with = "loose_f64")]
    account_value: Option<f64>,
    window_performances: Vec<(String, Performance)>,
    #[serde(default)]
    display_name: Option<String>,
}

impl From<UpstreamTrader> for Trader {
    fn from(row: UpstreamTrader) -> Self {
        Self {
            address: address(row.eth_address),
            name: row.display_name.as_deref().and_then(readable),
            account_value: row.account_value,
            performance: ByPeriod::from_pairs(row.window_performances, |one| one),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(from = "UpstreamVault")]
pub struct Vault {
    pub address: Box<str>,
    pub name: Option<Box<str>>,
    pub leader: Box<str>,
    /// `normal`, `parent` or `child`.
    pub relationship: Box<str>,
    /// USD.
    pub tvl: Option<f64>,
    /// A fraction.
    pub apr: Option<f64>,
    /// USD made in the period.
    pub pnl: ByPeriod<Option<f64>>,
    /// Milliseconds since the Unix epoch.
    pub created_at: Option<u64>,
    pub closed: bool,
}

impl Vault {
    /// Its money is part of its parent's.
    pub fn is_child(&self) -> bool {
        &*self.relationship == "child"
    }
}

#[derive(Deserialize)]
struct UpstreamVault {
    #[serde(default, deserialize_with = "loose_f64")]
    apr: Option<f64>,
    /// A dozen running totals for each period, oldest first.
    pnls: Vec<(String, Vec<String>)>,
    summary: UpstreamSummary,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpstreamSummary {
    name: String,
    vault_address: String,
    leader: String,
    #[serde(default, deserialize_with = "loose_f64")]
    tvl: Option<f64>,
    is_closed: bool,
    relationship: UpstreamRelationship,
    #[serde(default)]
    create_time_millis: Option<u64>,
}

#[derive(Deserialize)]
struct UpstreamRelationship {
    #[serde(rename = "type")]
    kind: String,
}

impl From<UpstreamVault> for Vault {
    fn from(row: UpstreamVault) -> Self {
        let last = |series: Vec<String>| {
            let last: f64 = series.last()?.trim().parse().ok()?;
            last.is_finite().then_some(last)
        };
        Self {
            address: address(row.summary.vault_address),
            name: readable(&row.summary.name),
            leader: address(row.summary.leader),
            relationship: row.summary.relationship.kind.into(),
            tvl: row.summary.tvl,
            apr: row.apr,
            pnl: ByPeriod::from_pairs(row.pnls, last),
            created_at: row.summary.create_time_millis,
            closed: row.summary.is_closed,
        }
    }
}

fn address(mut address: String) -> Box<str> {
    address.make_ascii_lowercase();
    address.into()
}

/// A name without what does not show or reverses the text around it. `None` if
/// nothing is left. Anybody can choose any name.
fn readable(name: &str) -> Option<Box<str>> {
    let hidden = |c: char| {
        c.is_control()
            || matches!(c, '\u{200b}' | '\u{200e}' | '\u{200f}' | '\u{feff}')
            || matches!(c, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
    };
    let name: String = name.chars().filter(|c| !hidden(*c)).collect();
    let name = name.trim();
    (!name.is_empty()).then(|| name.into())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Leaderboard {
    leaderboard_rows: Vec<Trader>,
}

struct File<T> {
    rows: Vec<T>,
    written_at: Option<u64>,
}

/// All rows of one of the two files, and their age.
pub struct Table<T> {
    file: Arc<File<T>>,
    /// When Ferris downloaded them, milliseconds since the Unix epoch.
    pub fetched_at: u64,
    /// They should have been replaced, but the download failed.
    pub stale: bool,
}

impl<T> Table<T> {
    pub fn rows(&self) -> &[T] {
        &self.file.rows
    }

    /// When Hyperliquid wrote them, if it said: up to about an hour before
    /// [`Self::fetched_at`]. Milliseconds since the Unix epoch.
    pub fn written_at(&self) -> Option<u64> {
        self.file.written_at
    }
}

impl<T> From<Snapshot<File<T>>> for Table<T> {
    fn from(snapshot: Snapshot<File<T>>) -> Self {
        Self {
            file: snapshot.data,
            fetched_at: snapshot.fetched_at,
            stale: snapshot.stale,
        }
    }
}

type FileSlot<T> = Arc<Slot<File<T>, HyperliquidStatsError>>;

/// Whether an expired table is an answer while its replacement downloads.
#[derive(Clone, Copy, PartialEq)]
enum Wait {
    ForNew,
    Briefly,
}

struct Inner {
    config: HyperliquidStatsConfig,
    client: reqwest::Client,
    downloads: Downloads,
    traders: FileSlot<Trader>,
    vaults: FileSlot<Vault>,
}

#[derive(Clone)]
pub struct HyperliquidStats {
    inner: Arc<Inner>,
}

impl HyperliquidStats {
    pub fn new(config: HyperliquidStatsConfig) -> Result<Self, HyperliquidStatsError> {
        let client = reqwest::Client::builder()
            .timeout(config.request_timeout)
            .build()
            .map_err(|error| HyperliquidStatsError::Internal(error.to_string()))?;
        Ok(Self {
            inner: Arc::new(Inner {
                downloads: Downloads::new(1, config.request_timeout),
                config,
                client,
                traders: FileSlot::default(),
                vaults: FileSlot::default(),
            }),
        })
    }

    pub fn from_env() -> Result<Self, HyperliquidStatsError> {
        let mut config = HyperliquidStatsConfig::default();
        if let Ok(base_url) = std::env::var("HYPERLIQUID_STATS_BASE_URL") {
            config.base_url = base_url;
        }
        Self::new(config)
    }

    /// Every wallet on the leaderboard, in upstream's order, for a reader that
    /// comes back by itself. Rows older than half an hour are downloaded again
    /// first; if that fails, the old ones are the answer for up to six hours.
    pub async fn ranking(&self) -> Result<Table<Trader>, HyperliquidStatsError> {
        self.traders(Wait::ForNew).await
    }

    /// Every vault, closed ones and children too, on the terms of
    /// [`Self::ranking`].
    pub async fn all_vaults(&self) -> Result<Table<Vault>, HyperliquidStatsError> {
        self.vaults(Wait::ForNew).await
    }

    async fn traders(&self, wait: Wait) -> Result<Table<Trader>, HyperliquidStatsError> {
        let rows = |file: Leaderboard| file.leaderboard_rows;
        let slot = &self.inner.traders;
        self.table(slot, "leaderboard", rows, wait).await
    }

    async fn vaults(&self, wait: Wait) -> Result<Table<Vault>, HyperliquidStatsError> {
        let rows = |file: Vec<Vault>| file;
        self.table(&self.inner.vaults, "vaults", rows, wait).await
    }

    async fn table<F, T>(
        &self,
        slot: &FileSlot<T>,
        name: &'static str,
        rows: fn(F) -> Vec<T>,
        wait: Wait,
    ) -> Result<Table<T>, HyperliquidStatsError>
    where
        F: DeserializeOwned + Send + 'static,
        T: Send + Sync + 'static,
    {
        if sources::is_off(SOURCE) {
            return Err(HyperliquidStatsError::SourceOff);
        }
        let policy = Policy {
            source: "Hyperliquid statistics",
            ttl: self.inner.config.ttl,
            failure_backoff: self.inner.config.failure_backoff,
            max_stale: MAX_STALE,
        };
        let fetch = || {
            let service = self.clone();
            async move {
                let (file, written_at) = service.download::<F>(name).await?;
                let mut rows = rows(file);
                rows.shrink_to_fit();
                Ok(File { rows, written_at })
            }
        };
        let downloads = &self.inner.downloads;
        let snapshot = match wait {
            Wait::ForNew => {
                proxy_cache::read_refreshed(slot, downloads, policy, name, fetch).await?
            }
            Wait::Briefly => proxy_cache::read(slot, downloads, policy, name, fetch).await?,
        };
        Ok(snapshot.into())
    }

    /// Downloads and parses at once, so the file is never in memory as a whole.
    async fn download<F>(&self, name: &str) -> Result<(F, Option<u64>), HyperliquidStatsError>
    where
        F: DeserializeOwned + Send + 'static,
    {
        let base = self.inner.config.base_url.trim_end_matches('/');
        let request = self.inner.client.get(format!("{base}/{name}"));
        let mut response = request.send().await.map_err(request_error)?;
        let status = response.status();
        if !status.is_success() {
            let message = format!("HTTP {}", status.as_u16());
            return Err(HyperliquidStatsError::UpstreamRequest(message));
        }
        let written_at = response
            .headers()
            .get(header::LAST_MODIFIED)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| chrono::DateTime::parse_from_rfc2822(value).ok())
            .and_then(|at| u64::try_from(at.timestamp_millis()).ok());

        let (chunks, arriving) = mpsc::channel(CHUNKS_AHEAD);
        let parser = tokio::task::spawn_blocking(move || {
            serde_json::from_reader(BufReader::new(Arriving::new(arriving)))
        });
        let mut length = 0;
        while let Some(chunk) = response.chunk().await.map_err(request_error)? {
            length += chunk.len();
            if length > MAX_BODY_BYTES {
                return Err(HyperliquidStatsError::UpstreamData(format!(
                    "{name} is larger than {MAX_BODY_BYTES} bytes"
                )));
            }
            if chunks.send(chunk).await.is_err() {
                // The parser gave up, and says why below.
                break;
            }
        }
        drop(chunks);
        let file = parser
            .await
            .map_err(|error| HyperliquidStatsError::Internal(error.to_string()))?
            .map_err(|error: serde_json::Error| {
                HyperliquidStatsError::UpstreamData(format!("{name}: {error}"))
            })?;
        Ok((file, written_at))
    }
}

fn request_error(error: reqwest::Error) -> HyperliquidStatsError {
    HyperliquidStatsError::UpstreamRequest(error.without_url().to_string())
}

/// The body of a response, read on a blocking thread while it arrives.
pub(crate) struct Arriving {
    chunks: mpsc::Receiver<Bytes>,
    current: Bytes,
}

impl Arriving {
    pub(crate) fn new(chunks: mpsc::Receiver<Bytes>) -> Self {
        Self {
            chunks,
            current: Bytes::new(),
        }
    }
}

impl Read for Arriving {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        while self.current.is_empty() {
            match self.chunks.blocking_recv() {
                Some(chunk) => self.current = chunk,
                None => return Ok(0),
            }
        }
        let length = into.len().min(self.current.len());
        into[..length].copy_from_slice(&self.current.split_to(length));
        Ok(length)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Order {
    #[default]
    Desc,
    Asc,
}

#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
enum TraderSort {
    #[default]
    Pnl,
    Roi,
    Volume,
    AccountValue,
}

#[derive(Debug, Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
enum VaultSort {
    #[default]
    Tvl,
    Apr,
    Pnl,
    CreatedAt,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct TradersQuery {
    period: Period,
    sort: TraderSort,
    order: Order,
    min_account_value: Option<f64>,
    search: Option<String>,
    holders: Holders,
    limit: Option<usize>,
}

/// Wallets whose result comes from what they hold, not from trading.
#[derive(Debug, Clone, Copy, Default, PartialEq, Deserialize)]
enum Holders {
    #[default]
    #[serde(rename = "0", alias = "false")]
    LeftOut,
    #[serde(rename = "1", alias = "true")]
    Included,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct VaultsQuery {
    period: Period,
    sort: VaultSort,
    order: Order,
    min_tvl: Option<f64>,
    closed: bool,
    search: Option<String>,
    limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct NamesQuery {}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Envelope<R> {
    source: &'static str,
    source_url: &'static str,
    fetched_at: u64,
    stale: bool,
    #[serde(flatten)]
    rows: R,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Traders<'a> {
    period: Period,
    /// Matches before `limit`.
    total: usize,
    /// Would match too, but only hold.
    holders_left_out: usize,
    traders: Vec<TraderRow<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TraderRow<'a> {
    address: &'a str,
    name: Option<&'a str>,
    account_value: Option<f64>,
    pnl: Option<f64>,
    roi: Option<f64>,
    volume: Option<f64>,
}

#[derive(Serialize)]
struct Vaults<'a> {
    period: Period,
    total: usize,
    vaults: Vec<VaultRow<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VaultRow<'a> {
    address: &'a str,
    name: Option<&'a str>,
    leader: &'a str,
    relationship: &'a str,
    tvl: Option<f64>,
    apr: Option<f64>,
    pnl: Option<f64>,
    created_at: Option<u64>,
    closed: bool,
}

#[derive(Serialize)]
struct Names<'a> {
    columns: [&'static str; 3],
    names: Vec<(&'a str, String, &'static str)>,
}

fn limit_of(limit: Option<usize>) -> Result<usize, HyperliquidStatsError> {
    let limit = limit.unwrap_or(DEFAULT_LIMIT);
    if (1..=MAX_LIMIT).contains(&limit) {
        return Ok(limit);
    }
    Err(HyperliquidStatsError::Validation(format!(
        "limit must be between 1 and {MAX_LIMIT}"
    )))
}

/// The smallest value a row may have. Without one, unknown values pass too.
fn at_least(
    least: Option<f64>,
    name: &str,
) -> Result<impl Fn(Option<f64>) -> bool, HyperliquidStatsError> {
    if least.is_some_and(|least| !least.is_finite()) {
        return Err(HyperliquidStatsError::Validation(format!(
            "{name} must be a number"
        )));
    }
    Ok(move |value: Option<f64>| least.is_none_or(|least| value.is_some_and(|it| it >= least)))
}

fn search_of(search: Option<String>) -> Option<String> {
    search
        .map(|text| text.trim().to_lowercase())
        .filter(|text| !text.is_empty())
}

fn found(text: &str, address: &str, name: Option<&str>) -> bool {
    address.contains(text) || name.is_some_and(|name| name.to_lowercase().contains(text))
}

/// The first `limit` rows by `key`, unknown values last in either order. Equal
/// ones follow their addresses, so that a longer list begins like a shorter one.
fn first_by<'a, T>(
    mut rows: Vec<&'a T>,
    limit: usize,
    order: Order,
    key: impl Fn(&T) -> Option<f64>,
    address: impl Fn(&T) -> &str,
) -> Vec<&'a T> {
    let compare = |a: &&T, b: &&T| {
        match (key(a), key(b)) {
            (Some(a), Some(b)) if order == Order::Asc => a.total_cmp(&b),
            (Some(a), Some(b)) => b.total_cmp(&a),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        }
        .then_with(|| address(a).cmp(address(b)))
    };
    if rows.len() > limit {
        rows.select_nth_unstable_by(limit, compare);
        rows.truncate(limit);
    }
    rows.sort_unstable_by(compare);
    rows
}

fn cacheable(body: impl Serialize, stale: bool) -> Response {
    let mut response = Json(body).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        proxy_cache::cache_control(CLIENT_CACHE_CONTROL, stale),
    );
    response
}

fn valid<Q>(query: Result<Query<Q>, QueryRejection>) -> Result<Q, HyperliquidStatsError> {
    query
        .map(|Query(query)| query)
        .map_err(|error| HyperliquidStatsError::Validation(error.body_text()))
}

async fn list_traders(
    State(service): State<HyperliquidStats>,
    query: Result<Query<TradersQuery>, QueryRejection>,
) -> Result<Response, HyperliquidStatsError> {
    let query = valid(query)?;
    let limit = limit_of(query.limit)?;
    let rich = at_least(query.min_account_value, "minAccountValue")?;
    let search = search_of(query.search);
    let period = query.period;

    let table = service.traders(Wait::Briefly).await?;
    let matching = |row: &&Trader| {
        rich(row.account_value)
            && search
                .as_deref()
                .is_none_or(|text| found(text, &row.address, row.name.as_deref()))
    };
    let mut matched: Vec<&Trader> = table.rows().iter().filter(matching).collect();
    let with_holders = matched.len();
    if query.holders == Holders::LeftOut {
        matched.retain(|row| {
            // Who asks for one wallet gets it.
            row.performance.of(period).is_traded() || search.as_deref() == Some(&*row.address)
        });
    }
    let total = matched.len();
    let key = |row: &Trader| {
        let made = row.performance.of(period);
        match query.sort {
            TraderSort::Pnl => made.pnl,
            TraderSort::Roi => made.roi,
            TraderSort::Volume => made.volume,
            TraderSort::AccountValue => row.account_value,
        }
    };
    let traders = first_by(matched, limit, query.order, key, |row| &row.address)
        .into_iter()
        .map(|row| {
            let made = row.performance.of(period);
            TraderRow {
                address: &row.address,
                name: row.name.as_deref(),
                account_value: row.account_value,
                pnl: made.pnl,
                roi: made.roi,
                volume: made.volume,
            }
        })
        .collect();
    let body = Envelope {
        source: SOURCE,
        source_url: LEADERBOARD_URL,
        fetched_at: table.fetched_at,
        stale: table.stale,
        rows: Traders {
            period,
            total,
            holders_left_out: with_holders - total,
            traders,
        },
    };
    Ok(cacheable(body, table.stale))
}

async fn list_vaults(
    State(service): State<HyperliquidStats>,
    query: Result<Query<VaultsQuery>, QueryRejection>,
) -> Result<Response, HyperliquidStatsError> {
    let query = valid(query)?;
    let limit = limit_of(query.limit)?;
    let large = at_least(query.min_tvl, "minTvl")?;
    let search = search_of(query.search);
    let period = query.period;

    let table = service.vaults(Wait::Briefly).await?;
    let matching = |row: &&Vault| {
        (query.closed || !row.closed)
            && large(row.tvl)
            && match search.as_deref() {
                Some(text) => found(text, &row.address, row.name.as_deref()),
                None => !row.is_child(),
            }
    };
    let matched: Vec<&Vault> = table.rows().iter().filter(matching).collect();
    let total = matched.len();
    let key = |row: &Vault| match query.sort {
        VaultSort::Tvl => row.tvl,
        VaultSort::Apr => row.apr,
        VaultSort::Pnl => row.pnl.of(period),
        VaultSort::CreatedAt => row.created_at.map(|at| at as f64),
    };
    let vaults = first_by(matched, limit, query.order, key, |row| &row.address)
        .into_iter()
        .map(|row| VaultRow {
            address: &row.address,
            name: row.name.as_deref(),
            leader: &row.leader,
            relationship: &row.relationship,
            tvl: row.tvl,
            apr: row.apr,
            pnl: row.pnl.of(period),
            created_at: row.created_at,
            closed: row.closed,
        })
        .collect();
    let body = Envelope {
        source: SOURCE,
        source_url: VAULTS_URL,
        fetched_at: table.fetched_at,
        stale: table.stale,
        rows: Vaults {
            period,
            total,
            vaults,
        },
    };
    Ok(cacheable(body, table.stale))
}

async fn list_names(
    State(service): State<HyperliquidStats>,
    query: Result<Query<NamesQuery>, QueryRejection>,
) -> Result<Response, HyperliquidStatsError> {
    valid(query)?;
    let (vaults, traders) = tokio::join!(
        service.vaults(Wait::Briefly),
        service.traders(Wait::Briefly)
    );
    // One file is an answer. Without either, both errors say much the same.
    if let (Err(error), Err(_)) = (&vaults, &traders) {
        return Err(error.clone());
    }
    let (vaults, traders) = (vaults.ok(), traders.ok());
    let ages = [
        vaults.as_ref().map(|table| (table.fetched_at, table.stale)),
        traders
            .as_ref()
            .map(|table| (table.fetched_at, table.stale)),
    ];
    let fetched_at = ages.iter().flatten().map(|(at, _)| *at).min();
    let stale = ages.iter().any(|age| age.is_none_or(|(_, stale)| stale));

    let short = |name: &str| -> String {
        let cut: String = name.chars().take(MAX_NAME_CHARS).collect();
        cut.trim_end().to_string()
    };
    let vault_names = vaults
        .iter()
        .flat_map(|table| table.rows())
        .filter_map(|row| {
            let name = row.name.as_deref().filter(|_| !row.closed)?;
            Some((&*row.address, short(name), "vault"))
        });
    let wallet_names = traders
        .iter()
        .flat_map(|table| table.rows())
        .filter_map(|row| Some((&*row.address, short(row.name.as_deref()?), "wallet")));
    let body = Envelope {
        source: SOURCE,
        source_url: LEADERBOARD_URL,
        fetched_at: fetched_at.unwrap_or_default(),
        stale,
        rows: Names {
            columns: ["address", "name", "kind"],
            names: vault_names.chain(wallet_names).collect(),
        },
    };
    Ok(cacheable(body, stale))
}

/// Routes carry their own state, so they merge into the main router as is.
pub fn router(service: HyperliquidStats) -> Router {
    Router::new()
        .route("/v1/hyperliquid/traders", get(list_traders))
        .route("/v1/hyperliquid/vaults", get(list_vaults))
        .route("/v1/hyperliquid/names", get(list_names))
        .with_state(service)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_lose_what_hides_or_turns_text() {
        let read = |name: &str| readable(name).map(String::from);
        assert_eq!(read("  Bobby\n Big\u{0} "), Some("Bobby Big".into()));
        assert_eq!(read("\u{202e}pit\u{200b}s"), Some("pits".into()));
        assert_eq!(read("👨‍👩‍👧"), Some("👨‍👩‍👧".into()));
        assert_eq!(read(" \u{feff}\t"), None);
    }
}
