//! Cached read-through proxy for mempool.space's public Bitcoin REST API.
//!
//! Upstream reference: https://mempool.space/docs/api/rest (no key). The page
//! is rendered client-side; its source is
//! `frontend/src/app/docs/api-docs/api-docs-data.ts` in github.com/mempool/mempool.
//!
//! Only network data is proxied: difficulty, hashrate, mining pools, block
//! fee/reward/size history, fee estimates and the mempool backlog. Price data
//! (and the `USD` field mempool.space puts on some block series) is dropped.
//!
//! Upstream load is bounded the same way as the DefiLlama proxy:
//! - one refresh per cache key at a time, shared by every waiting caller;
//! - a TTL per key (short for live data, long for charts), and a backoff after
//!   a failed refresh;
//! - a per-minute request budget across all keys;
//! - every caller-chosen parameter is one of a fixed set of periods, so the
//!   number of cache keys is bounded and arbitrary input never reaches
//!   mempool.space.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    future::Future,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::{rejection::QueryRejection, Path, Query, State},
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer, Serialize};
use serde_json::json;
use tokio::sync::{Mutex, Semaphore};
use tower_http::compression::CompressionLayer;

const DEFAULT_BASE_URL: &str = "https://mempool.space/api";
const SOURCE: &str = "mempool.space";

/// Largest upstream body accepted. `/v1/statistics/all` is the largest used
/// (2.0 MB on 2026-12-20).
const MAX_BODY_BYTES: usize = 32 * 1024 * 1024;
/// A failed refresh keeps serving the last good value, flagged `stale`, for at
/// most this long.
const MAX_STALE: Duration = Duration::from_secs(2 * 3600);
const MAX_RETRY_AFTER: Duration = Duration::from_secs(600);
const UPSTREAM_CONCURRENCY: usize = 4;
/// Fees, mempool, latest blocks, the current epoch, and 2h/24h series.
const DEFAULT_LIVE_TTL: Duration = Duration::from_secs(30);
/// Charts over 3 days or more. A block arrives about every 10 minutes.
const DEFAULT_CHART_TTL: Duration = Duration::from_secs(600);
const LIVE_CACHE_CONTROL: &str = "public, max-age=15";
const CHART_CACHE_CONTROL: &str = "public, max-age=120";

/// Lower bound (sat/vB) of each bucket in mempool history `vsizes`. Bucket `i`
/// holds transactions paying at least `FEE_LEVELS[i]` and less than the next
/// level; the last bucket is open-ended. From mempool's `statistics.ts`.
pub const FEE_LEVELS: [u32; 39] = [
    0, 1, 2, 3, 4, 5, 6, 8, 10, 12, 15, 20, 30, 40, 50, 60, 70, 80, 90, 100, 125, 150, 175, 200,
    250, 300, 350, 400, 500, 600, 700, 800, 900, 1000, 1200, 1400, 1600, 1800, 2000,
];

#[derive(Debug, Clone)]
pub struct MempoolSpaceConfig {
    /// Root of the REST API, including `/api`. A self-hosted mempool instance
    /// serves the same paths.
    pub base_url: String,
    pub live_ttl: Duration,
    pub chart_ttl: Duration,
    pub failure_backoff: Duration,
    /// Upstream requests allowed in any 60 seconds. mempool.space does not
    /// publish its public limit; this is our own ceiling.
    pub requests_per_minute: usize,
    pub request_timeout: Duration,
}

impl Default for MempoolSpaceConfig {
    fn default() -> Self {
        Self {
            base_url: DEFAULT_BASE_URL.to_string(),
            live_ttl: DEFAULT_LIVE_TTL,
            chart_ttl: DEFAULT_CHART_TTL,
            failure_backoff: Duration::from_secs(15),
            requests_per_minute: 60,
            request_timeout: Duration::from_secs(20),
        }
    }
}

impl MempoolSpaceConfig {
    pub fn from_env() -> Result<Self, MempoolSpaceError> {
        fn number<T: std::str::FromStr>(name: &str) -> Result<Option<T>, MempoolSpaceError> {
            match std::env::var(name) {
                Ok(value) => value.trim().parse().map(Some).map_err(|_| {
                    MempoolSpaceError::Internal(format!("invalid {name} value: {value}"))
                }),
                Err(_) => Ok(None),
            }
        }
        let mut config = Self::default();
        if let Ok(base_url) = std::env::var("MEMPOOL_BASE_URL") {
            config.base_url = base_url;
        }
        if let Some(seconds) = number("MEMPOOL_LIVE_TTL_SECONDS")? {
            config.live_ttl = Duration::from_secs(seconds);
        }
        if let Some(seconds) = number("MEMPOOL_CHART_TTL_SECONDS")? {
            config.chart_ttl = Duration::from_secs(seconds);
        }
        if let Some(limit) = number::<usize>("MEMPOOL_REQUESTS_PER_MINUTE")? {
            config.requests_per_minute = limit.max(1);
        }
        Ok(config)
    }
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum MempoolSpaceError {
    #[error("{0}")]
    Validation(String),
    #[error("mining pool `{0}` is not known to mempool.space")]
    PoolNotFound(String),
    #[error("mempool.space request budget is exhausted")]
    RateLimited { retry_after: Option<Duration> },
    #[error("mempool.space request failed: {0}")]
    UpstreamRequest(String),
    #[error("mempool.space returned unexpected data: {0}")]
    UpstreamData(String),
    #[error("{0}")]
    Internal(String),
}

impl IntoResponse for MempoolSpaceError {
    fn into_response(self) -> Response {
        let (status, code) = match &self {
            Self::Validation(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
            Self::PoolNotFound(_) => (StatusCode::NOT_FOUND, "POOL_NOT_FOUND"),
            Self::RateLimited { .. } => (StatusCode::SERVICE_UNAVAILABLE, "UPSTREAM_RATE_LIMITED"),
            Self::UpstreamRequest(_) => (StatusCode::BAD_GATEWAY, "UPSTREAM_REQUEST_FAILED"),
            Self::UpstreamData(_) => (StatusCode::BAD_GATEWAY, "UPSTREAM_DATA_INVALID"),
            Self::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR"),
        };
        let body = Json(json!({"code": code, "message": self.to_string()}));
        let mut response = (status, body).into_response();
        if let Self::RateLimited {
            retry_after: Some(wait),
        } = self
        {
            response.headers_mut().insert(
                header::RETRY_AFTER,
                HeaderValue::from(wait.as_secs().max(1)),
            );
        }
        response
    }
}

// ---------------------------------------------------------------------------
// Periods
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Period {
    H2,
    H24,
    D3,
    W1,
    M1,
    M3,
    M6,
    Y1,
    Y2,
    Y3,
    Y4,
    All,
}

impl Period {
    const NAMES: [(&'static str, Period); 12] = [
        ("2h", Period::H2),
        ("24h", Period::H24),
        ("3d", Period::D3),
        ("1w", Period::W1),
        ("1m", Period::M1),
        ("3m", Period::M3),
        ("6m", Period::M6),
        ("1y", Period::Y1),
        ("2y", Period::Y2),
        ("3y", Period::Y3),
        ("4y", Period::Y4),
        ("all", Period::All),
    ];

    fn as_str(self) -> &'static str {
        Self::NAMES
            .iter()
            .find(|(_, period)| *period == self)
            .map_or("all", |(name, _)| name)
    }

    /// Same calendar lengths mempool's SQL `INTERVAL` uses, approximately.
    fn duration(self) -> Option<Duration> {
        const DAY: u64 = 86_400;
        let days = match self {
            Self::H2 => return Some(Duration::from_secs(7200)),
            Self::H24 => 1,
            Self::D3 => 3,
            Self::W1 => 7,
            Self::M1 => 30,
            Self::M3 => 91,
            Self::M6 => 182,
            Self::Y1 => 365,
            Self::Y2 => 730,
            Self::Y3 => 1095,
            Self::Y4 => 1461,
            Self::All => return None,
        };
        Some(Duration::from_secs(days * DAY))
    }

    fn is_short(self) -> bool {
        matches!(self, Self::H2 | Self::H24)
    }
}

/// Periods mempool.space accepts on its mining endpoints.
const MINING_PERIODS: [Period; 10] = [
    Period::H24,
    Period::D3,
    Period::W1,
    Period::M1,
    Period::M3,
    Period::M6,
    Period::Y1,
    Period::Y2,
    Period::Y3,
    Period::All,
];

/// Periods mempool.space documents for `/v1/mining/hashrate/{period}` and
/// `/v1/mining/hashrate/pools/{period}`. Shorter ones answer with one point or
/// none, since both series are daily or weekly averages.
const HASHRATE_PERIODS: [Period; 7] = [
    Period::M1,
    Period::M3,
    Period::M6,
    Period::Y1,
    Period::Y2,
    Period::Y3,
    Period::All,
];

/// Periods mempool.space accepts on `/v1/statistics/{period}`.
const STATISTICS_PERIODS: [Period; 11] = [
    Period::H2,
    Period::H24,
    Period::W1,
    Period::M1,
    Period::M3,
    Period::M6,
    Period::Y1,
    Period::Y2,
    Period::Y3,
    Period::Y4,
    Period::All,
];

fn parse_period(
    raw: Option<&str>,
    allowed: &[Period],
    default: Period,
) -> Result<Period, MempoolSpaceError> {
    let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(default);
    };
    let wanted = raw.to_ascii_lowercase();
    allowed
        .iter()
        .copied()
        .find(|period| period.as_str() == wanted)
        .ok_or_else(|| {
            let names: Vec<_> = allowed.iter().map(|period| period.as_str()).collect();
            MempoolSpaceError::Validation(format!("period must be one of {}", names.join(", ")))
        })
}

// ---------------------------------------------------------------------------
// Lenient parsing
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(untagged)]
enum Loose {
    Number(f64),
    Text(String),
    Other(serde::de::IgnoredAny),
}

/// A number that may arrive as a JSON number or a numeric string (mempool
/// sends `avgFeeDelta` and reward totals as strings). Anything else is `None`.
fn loose_f64<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<f64>, D::Error> {
    Ok(match Loose::deserialize(deserializer)? {
        Loose::Number(value) => Some(value),
        Loose::Text(text) => text.trim().parse().ok(),
        Loose::Other(_) => None,
    }
    .filter(|value: &f64| value.is_finite()))
}

fn loose_string<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    Ok(match Loose::deserialize(deserializer)? {
        Loose::Text(text) if !text.trim().is_empty() => Some(text),
        _ => None,
    })
}

#[derive(Deserialize, Clone, Copy, Default)]
#[serde(transparent)]
struct Num(#[serde(deserialize_with = "loose_f64")] Option<f64>);

fn seconds_to_ms(seconds: f64) -> Option<u64> {
    (seconds >= 0.0).then(|| (seconds * 1000.0).round() as u64)
}

fn whole(value: Option<f64>) -> Option<u64> {
    value
        .filter(|value| *value >= 0.0)
        .map(|value| value.round() as u64)
}

/// mempool reports adjustments as a ratio (`1.05` for +5%).
fn ratio_to_percent(ratio: Option<f64>) -> Option<f64> {
    ratio
        .filter(|ratio| *ratio > 0.0)
        .map(|ratio| (ratio - 1.0) * 100.0)
}

// ---------------------------------------------------------------------------
// Projections
// ---------------------------------------------------------------------------

/// The difficulty epoch in progress.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DifficultyEpoch {
    /// Share of the 2016-block epoch already mined, 0 to 100.
    progress_percent: Option<f64>,
    /// Projected difficulty change at the next retarget, percent.
    estimated_change_percent: Option<f64>,
    /// Projected time of the next retarget, milliseconds.
    estimated_retarget_at: Option<u64>,
    remaining_blocks: Option<u64>,
    remaining_time_ms: Option<u64>,
    /// Change applied at the last retarget, percent.
    previous_change_percent: Option<f64>,
    /// Time of the last retarget, milliseconds.
    previous_retarget_at: Option<u64>,
    next_retarget_height: Option<u64>,
    /// Mean block interval in this epoch, milliseconds.
    avg_block_time_ms: Option<u64>,
    adjusted_avg_block_time_ms: Option<u64>,
    /// Blocks that would have been mined so far at exactly 10 minutes each.
    expected_blocks: Option<f64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpstreamEpoch {
    #[serde(default)]
    progress_percent: Num,
    #[serde(default)]
    difficulty_change: Num,
    #[serde(default)]
    estimated_retarget_date: Num,
    #[serde(default)]
    remaining_blocks: Num,
    #[serde(default)]
    remaining_time: Num,
    #[serde(default)]
    previous_retarget: Num,
    #[serde(default)]
    previous_time: Num,
    #[serde(default)]
    next_retarget_height: Num,
    #[serde(default)]
    time_avg: Num,
    #[serde(default)]
    adjusted_time_avg: Num,
    #[serde(default)]
    expected_blocks: Num,
}

fn project_epoch(upstream: UpstreamEpoch) -> Result<DifficultyEpoch, MempoolSpaceError> {
    Ok(DifficultyEpoch {
        progress_percent: upstream.progress_percent.0,
        estimated_change_percent: upstream.difficulty_change.0,
        estimated_retarget_at: whole(upstream.estimated_retarget_date.0),
        remaining_blocks: whole(upstream.remaining_blocks.0),
        remaining_time_ms: whole(upstream.remaining_time.0),
        previous_change_percent: upstream.previous_retarget.0,
        previous_retarget_at: upstream.previous_time.0.and_then(seconds_to_ms),
        next_retarget_height: whole(upstream.next_retarget_height.0),
        avg_block_time_ms: whole(upstream.time_avg.0),
        adjusted_avg_block_time_ms: whole(upstream.adjusted_time_avg.0),
        expected_blocks: upstream.expected_blocks.0,
    })
}

/// One retarget.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Adjustment {
    /// Time of the first block at the new difficulty, milliseconds.
    timestamp: u64,
    height: u64,
    difficulty: f64,
    /// `null` for the genesis block.
    change_percent: Option<f64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Adjustments {
    /// Oldest first.
    adjustments: Vec<Adjustment>,
}

fn adjustment(time: Num, height: Num, difficulty: Num, ratio: Num) -> Option<Adjustment> {
    let height = whole(height.0)?;
    Some(Adjustment {
        timestamp: seconds_to_ms(time.0?)?,
        height,
        difficulty: difficulty.0?,
        change_percent: (height > 0).then(|| ratio_to_percent(ratio.0)).flatten(),
    })
}

fn project_adjustments(rows: Vec<(Num, Num, Num, Num)>) -> Result<Adjustments, MempoolSpaceError> {
    let mut adjustments: Vec<_> = rows
        .into_iter()
        .filter_map(|(time, height, difficulty, ratio)| adjustment(time, height, difficulty, ratio))
        .collect();
    adjustments.sort_by_key(|row| row.height);
    Ok(Adjustments { adjustments })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Hashrate {
    /// Hashes per second, estimated from recent blocks.
    current_hashrate: Option<f64>,
    current_difficulty: Option<f64>,
    /// `[timestampMs, hashesPerSecond]`, one per UTC day, oldest first.
    hashrates: Vec<(u64, f64)>,
    /// Retargets inside the period, oldest first.
    difficulty: Vec<Adjustment>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpstreamHashrate {
    #[serde(default)]
    hashrates: Vec<UpstreamHashratePoint>,
    #[serde(default)]
    difficulty: Vec<UpstreamDifficultyPoint>,
    #[serde(default)]
    current_hashrate: Num,
    #[serde(default)]
    current_difficulty: Num,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpstreamHashratePoint {
    #[serde(default)]
    timestamp: Num,
    #[serde(default)]
    avg_hashrate: Num,
}

#[derive(Deserialize)]
struct UpstreamDifficultyPoint {
    #[serde(default)]
    time: Num,
    #[serde(default)]
    height: Num,
    #[serde(default)]
    difficulty: Num,
    #[serde(default)]
    adjustment: Num,
}

fn project_hashrate(upstream: UpstreamHashrate) -> Result<Hashrate, MempoolSpaceError> {
    let mut hashrates: Vec<_> = upstream
        .hashrates
        .into_iter()
        .filter_map(|point| Some((seconds_to_ms(point.timestamp.0?)?, point.avg_hashrate.0?)))
        .collect();
    hashrates.sort_by_key(|point| point.0);
    let mut difficulty: Vec<_> = upstream
        .difficulty
        .into_iter()
        .filter_map(|point| {
            adjustment(point.time, point.height, point.difficulty, point.adjustment)
        })
        .collect();
    difficulty.sort_by_key(|row| row.height);
    Ok(Hashrate {
        current_hashrate: upstream.current_hashrate.0,
        current_difficulty: upstream.current_difficulty.0,
        hashrates,
        difficulty,
    })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolRanking {
    /// Blocks mined in the period, all pools.
    block_count: u64,
    /// Network hashrate estimates at the end of the period, hashes per second.
    estimated_hashrate: Option<f64>,
    estimated_hashrate_3d: Option<f64>,
    estimated_hashrate_1w: Option<f64>,
    /// Most blocks first.
    pools: Vec<PoolRow>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolRow {
    slug: String,
    name: String,
    link: Option<String>,
    rank: Option<u64>,
    block_count: u64,
    /// `blockCount` over all blocks in the period, 0 to 1.
    share: f64,
    empty_blocks: Option<u64>,
    /// How closely the pool's blocks matched mempool's template, percent.
    avg_match_rate: Option<f64>,
    /// Mean fee difference to the template, as a fraction (`-0.02` is 2% less).
    avg_fee_delta: Option<f64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpstreamPools {
    #[serde(default)]
    pools: Vec<UpstreamPool>,
    #[serde(default)]
    block_count: Num,
    #[serde(default)]
    last_estimated_hashrate: Num,
    #[serde(default, rename = "lastEstimatedHashrate3d")]
    last_estimated_hashrate_3d: Num,
    #[serde(default, rename = "lastEstimatedHashrate1w")]
    last_estimated_hashrate_1w: Num,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpstreamPool {
    slug: String,
    name: String,
    #[serde(default, deserialize_with = "loose_string")]
    link: Option<String>,
    #[serde(default)]
    rank: Num,
    #[serde(default)]
    block_count: Num,
    #[serde(default)]
    empty_blocks: Num,
    #[serde(default)]
    avg_match_rate: Num,
    #[serde(default)]
    avg_fee_delta: Num,
}

fn project_pools(upstream: UpstreamPools) -> Result<PoolRanking, MempoolSpaceError> {
    let total = whole(upstream.block_count.0).unwrap_or_else(|| {
        upstream
            .pools
            .iter()
            .filter_map(|pool| whole(pool.block_count.0))
            .sum()
    });
    let mut pools: Vec<_> = upstream
        .pools
        .into_iter()
        .map(|pool| {
            let block_count = whole(pool.block_count.0).unwrap_or(0);
            PoolRow {
                slug: pool.slug,
                name: pool.name,
                link: pool.link,
                rank: whole(pool.rank.0),
                block_count,
                share: if total > 0 {
                    block_count as f64 / total as f64
                } else {
                    0.0
                },
                empty_blocks: whole(pool.empty_blocks.0),
                avg_match_rate: pool.avg_match_rate.0,
                avg_fee_delta: pool.avg_fee_delta.0,
            }
        })
        .collect();
    pools.sort_by_key(|pool| std::cmp::Reverse(pool.block_count));
    Ok(PoolRanking {
        block_count: total,
        estimated_hashrate: upstream.last_estimated_hashrate.0,
        estimated_hashrate_3d: upstream.last_estimated_hashrate_3d.0,
        estimated_hashrate_1w: upstream.last_estimated_hashrate_1w.0,
        pools,
    })
}

#[derive(Serialize)]
pub struct PoolDominance {
    /// Largest share at the latest point first.
    pools: Vec<PoolSeries>,
}

#[derive(Serialize)]
pub struct PoolSeries {
    name: String,
    /// `[timestampMs, hashesPerSecond, share]`, one per week, oldest first.
    /// `share` is 0 to 1.
    points: Vec<(u64, f64, f64)>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpstreamPoolHashrate {
    #[serde(default)]
    timestamp: Num,
    #[serde(default)]
    avg_hashrate: Num,
    #[serde(default)]
    share: Num,
    pool_name: String,
}

fn project_pool_dominance(
    rows: Vec<UpstreamPoolHashrate>,
) -> Result<PoolDominance, MempoolSpaceError> {
    let mut by_pool: HashMap<String, Vec<(u64, f64, f64)>> = HashMap::new();
    for row in rows {
        let (Some(timestamp), Some(hashrate)) =
            (row.timestamp.0.and_then(seconds_to_ms), row.avg_hashrate.0)
        else {
            continue;
        };
        by_pool.entry(row.pool_name).or_default().push((
            timestamp,
            hashrate,
            row.share.0.unwrap_or(0.0),
        ));
    }
    let latest = by_pool
        .values()
        .flat_map(|points| points.iter().map(|point| point.0))
        .max()
        .unwrap_or(0);
    let mut pools: Vec<_> = by_pool
        .into_iter()
        .map(|(name, mut points)| {
            points.sort_by_key(|point| point.0);
            PoolSeries { name, points }
        })
        .collect();
    let latest_share = |series: &PoolSeries| {
        series
            .points
            .last()
            .filter(|point| point.0 == latest)
            .map_or(-1.0, |point| point.2)
    };
    pools.sort_by(|a, b| {
        latest_share(b)
            .total_cmp(&latest_share(a))
            .then_with(|| a.name.cmp(&b.name))
    });
    Ok(PoolDominance { pools })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockFeePoint {
    timestamp: u64,
    avg_height: u64,
    /// Total fees per block, satoshis.
    avg_fees: f64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockRewardPoint {
    timestamp: u64,
    avg_height: u64,
    /// Subsidy plus fees per block, satoshis.
    avg_rewards: f64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockFeeRatePoint {
    timestamp: u64,
    avg_height: u64,
    /// Fee-rate percentiles inside the block, sat/vB.
    p0: Option<f64>,
    p10: Option<f64>,
    p25: Option<f64>,
    p50: Option<f64>,
    p75: Option<f64>,
    p90: Option<f64>,
    p100: Option<f64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockSizePoint {
    timestamp: u64,
    avg_height: u64,
    /// Bytes.
    avg_size: Option<f64>,
    /// Weight units; the consensus limit is 4,000,000.
    avg_weight: Option<f64>,
}

#[derive(Serialize)]
pub struct Points<T> {
    /// Oldest first. Exact per block for `24h` and `3d`, averaged buckets for
    /// longer periods.
    points: Vec<T>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpstreamBlockPoint {
    #[serde(default)]
    timestamp: Num,
    #[serde(default)]
    avg_height: Num,
    #[serde(default)]
    avg_fees: Num,
    #[serde(default)]
    avg_rewards: Num,
    #[serde(default)]
    avg_size: Num,
    #[serde(default)]
    avg_weight: Num,
    #[serde(default, rename = "avgFee_0")]
    p0: Num,
    #[serde(default, rename = "avgFee_10")]
    p10: Num,
    #[serde(default, rename = "avgFee_25")]
    p25: Num,
    #[serde(default, rename = "avgFee_50")]
    p50: Num,
    #[serde(default, rename = "avgFee_75")]
    p75: Num,
    #[serde(default, rename = "avgFee_90")]
    p90: Num,
    #[serde(default, rename = "avgFee_100")]
    p100: Num,
    // `USD` (the BTC price at the time) is deliberately not read.
}

impl UpstreamBlockPoint {
    fn key(&self) -> Option<(u64, u64)> {
        Some((
            seconds_to_ms(self.timestamp.0?)?,
            whole(self.avg_height.0).unwrap_or(0),
        ))
    }
}

fn sorted<T>(mut points: Vec<T>, key: impl Fn(&T) -> u64) -> Points<T> {
    points.sort_by_key(key);
    Points { points }
}

fn project_block_fees(
    rows: Vec<UpstreamBlockPoint>,
) -> Result<Points<BlockFeePoint>, MempoolSpaceError> {
    let points = rows
        .into_iter()
        .filter_map(|row| {
            let (timestamp, avg_height) = row.key()?;
            Some(BlockFeePoint {
                timestamp,
                avg_height,
                avg_fees: row.avg_fees.0?,
            })
        })
        .collect();
    Ok(sorted(points, |point| point.timestamp))
}

fn project_block_rewards(
    rows: Vec<UpstreamBlockPoint>,
) -> Result<Points<BlockRewardPoint>, MempoolSpaceError> {
    let points = rows
        .into_iter()
        .filter_map(|row| {
            let (timestamp, avg_height) = row.key()?;
            Some(BlockRewardPoint {
                timestamp,
                avg_height,
                avg_rewards: row.avg_rewards.0?,
            })
        })
        .collect();
    Ok(sorted(points, |point| point.timestamp))
}

fn project_block_fee_rates(
    rows: Vec<UpstreamBlockPoint>,
) -> Result<Points<BlockFeeRatePoint>, MempoolSpaceError> {
    let points = rows
        .into_iter()
        .filter_map(|row| {
            let (timestamp, avg_height) = row.key()?;
            Some(BlockFeeRatePoint {
                timestamp,
                avg_height,
                p0: row.p0.0,
                p10: row.p10.0,
                p25: row.p25.0,
                p50: row.p50.0,
                p75: row.p75.0,
                p90: row.p90.0,
                p100: row.p100.0,
            })
        })
        .collect();
    Ok(sorted(points, |point| point.timestamp))
}

#[derive(Deserialize)]
struct UpstreamSizesWeights {
    #[serde(default)]
    sizes: Vec<UpstreamBlockPoint>,
    #[serde(default)]
    weights: Vec<UpstreamBlockPoint>,
}

/// mempool returns sizes and weights as two parallel series; they are joined
/// on `(timestamp, avgHeight)`.
fn project_block_sizes(
    upstream: UpstreamSizesWeights,
) -> Result<Points<BlockSizePoint>, MempoolSpaceError> {
    let weights: HashMap<(u64, u64), f64> = upstream
        .weights
        .iter()
        .filter_map(|row| Some((row.key()?, row.avg_weight.0?)))
        .collect();
    let points = upstream
        .sizes
        .into_iter()
        .filter_map(|row| {
            let key = row.key()?;
            Some(BlockSizePoint {
                timestamp: key.0,
                avg_height: key.1,
                avg_size: row.avg_size.0,
                avg_weight: weights.get(&key).copied(),
            })
        })
        .collect();
    Ok(sorted(points, |point| point.timestamp))
}

#[derive(Serialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct MempoolPoint {
    timestamp: u64,
    /// Unconfirmed transactions.
    count: Option<f64>,
    /// Sum of `vsizes`, virtual bytes.
    vsize: f64,
    /// Rate at which transactions entered the mempool, vB/s.
    vbytes_per_second: Option<f64>,
    /// Lowest fee rate the node accepted, sat/vB.
    min_fee: Option<f64>,
    /// Satoshis. Only on `2h` and `24h`.
    #[serde(skip_serializing_if = "Option::is_none")]
    total_fee: Option<f64>,
    /// vB per fee bucket; see `feeLevels`. Only with `buckets=true`.
    #[serde(skip_serializing_if = "Option::is_none")]
    vsizes: Option<Vec<f64>>,
}

#[derive(Deserialize)]
struct UpstreamStatistic {
    #[serde(default)]
    added: Num,
    #[serde(default)]
    count: Num,
    #[serde(default)]
    vbytes_per_second: Num,
    #[serde(default)]
    min_fee: Num,
    #[serde(default)]
    total_fee: Num,
    #[serde(default)]
    vsizes: Vec<Num>,
}

pub struct MempoolHistory {
    points: Vec<MempoolPoint>,
}

fn project_mempool_history(
    rows: Vec<UpstreamStatistic>,
) -> Result<MempoolHistory, MempoolSpaceError> {
    let mut points: Vec<_> = rows
        .into_iter()
        .filter_map(|row| {
            let timestamp = seconds_to_ms(row.added.0?)?;
            let mut vsizes: Vec<f64> = row
                .vsizes
                .into_iter()
                .map(|value| value.0.unwrap_or(0.0))
                .collect();
            // Older rows lack the lowest buckets; mempool's frontend pads the
            // front the same way.
            if vsizes.len() < FEE_LEVELS.len() {
                let missing = FEE_LEVELS.len() - vsizes.len();
                vsizes.splice(0..0, std::iter::repeat_n(0.0, missing));
            }
            vsizes.truncate(FEE_LEVELS.len());
            Some(MempoolPoint {
                timestamp,
                count: row.count.0,
                vsize: vsizes.iter().sum(),
                vbytes_per_second: row.vbytes_per_second.0,
                min_fee: row.min_fee.0,
                total_fee: row.total_fee.0,
                vsizes: Some(vsizes),
            })
        })
        .collect();
    points.sort_by_key(|point| point.timestamp);
    Ok(MempoolHistory { points })
}

#[derive(Serialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct RecentBlock {
    height: u64,
    hash: String,
    /// Milliseconds.
    timestamp: Option<u64>,
    tx_count: Option<u64>,
    /// Bytes.
    size: Option<u64>,
    /// Weight units.
    weight: Option<u64>,
    difficulty: Option<f64>,
    pool: Option<BlockPool>,
    /// Satoshis.
    total_fees: Option<f64>,
    /// Subsidy plus fees, satoshis.
    reward: Option<f64>,
    /// sat/vB.
    median_fee: Option<f64>,
    avg_fee_rate: Option<f64>,
    /// Fee-rate percentiles inside the block, sat/vB: min, 10, 25, 50, 75, 90, max.
    fee_range: Vec<f64>,
    /// Match to mempool's projected template, percent.
    match_rate: Option<f64>,
}

#[derive(Serialize, Clone)]
pub struct BlockPool {
    slug: String,
    name: String,
}

#[derive(Serialize)]
pub struct RecentBlocks {
    /// Newest first.
    blocks: Vec<RecentBlock>,
}

#[derive(Deserialize)]
struct UpstreamBlock {
    id: String,
    #[serde(default)]
    height: Num,
    #[serde(default)]
    timestamp: Num,
    #[serde(default)]
    tx_count: Num,
    #[serde(default)]
    size: Num,
    #[serde(default)]
    weight: Num,
    #[serde(default)]
    difficulty: Num,
    #[serde(default)]
    extras: Option<UpstreamBlockExtras>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct UpstreamBlockExtras {
    #[serde(default)]
    reward: Num,
    #[serde(default)]
    total_fees: Num,
    #[serde(default)]
    median_fee: Num,
    #[serde(default)]
    avg_fee_rate: Num,
    #[serde(default)]
    fee_range: Vec<Num>,
    #[serde(default)]
    match_rate: Num,
    #[serde(default)]
    pool: Option<UpstreamBlockPool>,
}

#[derive(Deserialize)]
struct UpstreamBlockPool {
    slug: String,
    name: String,
}

fn project_blocks(rows: Vec<UpstreamBlock>) -> Result<RecentBlocks, MempoolSpaceError> {
    let mut blocks: Vec<_> = rows
        .into_iter()
        .filter_map(|block| {
            let extras = block.extras.unwrap_or_default();
            Some(RecentBlock {
                height: whole(block.height.0)?,
                hash: block.id,
                timestamp: block.timestamp.0.and_then(seconds_to_ms),
                tx_count: whole(block.tx_count.0),
                size: whole(block.size.0),
                weight: whole(block.weight.0),
                difficulty: block.difficulty.0,
                pool: extras.pool.map(|pool| BlockPool {
                    slug: pool.slug,
                    name: pool.name,
                }),
                total_fees: extras.total_fees.0,
                reward: extras.reward.0,
                median_fee: extras.median_fee.0,
                avg_fee_rate: extras.avg_fee_rate.0,
                fee_range: extras.fee_range.into_iter().filter_map(|n| n.0).collect(),
                match_rate: extras.match_rate.0,
            })
        })
        .collect();
    blocks.sort_by_key(|block| std::cmp::Reverse(block.height));
    Ok(RecentBlocks { blocks })
}

#[derive(Serialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct RecommendedFees {
    /// sat/vB, up to three decimals.
    fastest: Option<f64>,
    half_hour: Option<f64>,
    hour: Option<f64>,
    economy: Option<f64>,
    minimum: Option<f64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpstreamRecommended {
    #[serde(default)]
    fastest_fee: Num,
    #[serde(default)]
    half_hour_fee: Num,
    #[serde(default)]
    hour_fee: Num,
    #[serde(default)]
    economy_fee: Num,
    #[serde(default)]
    minimum_fee: Num,
}

fn project_recommended(
    upstream: UpstreamRecommended,
) -> Result<RecommendedFees, MempoolSpaceError> {
    Ok(RecommendedFees {
        fastest: upstream.fastest_fee.0,
        half_hour: upstream.half_hour_fee.0,
        hour: upstream.hour_fee.0,
        economy: upstream.economy_fee.0,
        minimum: upstream.minimum_fee.0,
    })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectedBlock {
    /// Bytes.
    block_size: Option<f64>,
    /// Virtual bytes; a full block is 1,000,000.
    block_vsize: Option<f64>,
    tx_count: Option<u64>,
    /// Satoshis.
    total_fees: Option<f64>,
    /// sat/vB.
    median_fee: Option<f64>,
    fee_range: Vec<f64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectedBlocks {
    /// Next block first.
    projected_blocks: Vec<ProjectedBlock>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpstreamProjectedBlock {
    #[serde(default)]
    block_size: Num,
    #[serde(default, rename = "blockVSize")]
    block_vsize: Num,
    #[serde(default)]
    n_tx: Num,
    #[serde(default)]
    total_fees: Num,
    #[serde(default)]
    median_fee: Num,
    #[serde(default)]
    fee_range: Vec<Num>,
}

fn project_projected_blocks(
    rows: Vec<UpstreamProjectedBlock>,
) -> Result<ProjectedBlocks, MempoolSpaceError> {
    Ok(ProjectedBlocks {
        projected_blocks: rows
            .into_iter()
            .map(|block| ProjectedBlock {
                block_size: block.block_size.0,
                block_vsize: block.block_vsize.0,
                tx_count: whole(block.n_tx.0),
                total_fees: block.total_fees.0,
                median_fee: block.median_fee.0,
                fee_range: block.fee_range.into_iter().filter_map(|n| n.0).collect(),
            })
            .collect(),
    })
}

#[derive(Serialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct MempoolSummary {
    /// Unconfirmed transactions.
    count: Option<u64>,
    /// Virtual bytes.
    vsize: Option<u64>,
    /// Satoshis.
    total_fee: Option<f64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MempoolState {
    #[serde(flatten)]
    summary: MempoolSummary,
    /// `[feeRate sat/vB, vsize vB]`, highest fee rate first. Each entry is a
    /// band of roughly equal size, not a fixed fee level.
    fee_histogram: Vec<(f64, f64)>,
}

#[derive(Deserialize)]
struct UpstreamMempool {
    #[serde(default)]
    count: Num,
    #[serde(default)]
    vsize: Num,
    #[serde(default)]
    total_fee: Num,
    #[serde(default)]
    fee_histogram: Vec<(Num, Num)>,
}

fn project_mempool(upstream: UpstreamMempool) -> Result<MempoolState, MempoolSpaceError> {
    Ok(MempoolState {
        summary: MempoolSummary {
            count: whole(upstream.count.0),
            vsize: whole(upstream.vsize.0),
            total_fee: upstream.total_fee.0,
        },
        fee_histogram: upstream
            .fee_histogram
            .into_iter()
            .filter_map(|(rate, vsize)| Some((rate.0?, vsize.0?)))
            .collect(),
    })
}

/// Block subsidy at `height`, satoshis: 50 BTC halved every 210,000 blocks.
pub fn subsidy_at(height: u64) -> u64 {
    let halvings = height / 210_000;
    if halvings >= 64 {
        0
    } else {
        5_000_000_000u64 >> halvings
    }
}

/// Totals over a trailing window of blocks.
#[derive(Serialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct RewardWindow {
    /// `24h`, `1w`, `1m` or `1y`.
    window: &'static str,
    start_height: u64,
    end_height: u64,
    block_count: u64,
    /// Subsidy plus fees, satoshis.
    total_reward: f64,
    total_fees: f64,
    total_subsidy: f64,
    /// `totalFees` over `totalReward`, percent.
    fee_share_percent: Option<f64>,
    tx_count: Option<u64>,
    avg_fees_per_block: Option<f64>,
    /// Satoshis per transaction.
    avg_fee_per_tx: Option<f64>,
    avg_tx_per_block: Option<f64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpstreamRewardStats {
    #[serde(default)]
    start_block: Num,
    #[serde(default)]
    end_block: Num,
    #[serde(default)]
    total_reward: Num,
    #[serde(default)]
    total_fee: Num,
    #[serde(default)]
    total_tx: Num,
}

/// Windows `/mining/rewards` reports, as block counts (144 blocks a day).
const REWARD_WINDOWS: [(&str, u64); 4] = [("24h", 144), ("1w", 1008), ("1m", 4320), ("1y", 52560)];

fn project_reward_stats(
    window: &'static str,
    upstream: UpstreamRewardStats,
) -> Result<RewardWindow, MempoolSpaceError> {
    let missing = || MempoolSpaceError::UpstreamData("reward stats lack block range".into());
    let start_height = whole(upstream.start_block.0).ok_or_else(missing)?;
    let end_height = whole(upstream.end_block.0).ok_or_else(missing)?;
    let block_count = end_height.saturating_sub(start_height) + 1;
    let total_reward = upstream.total_reward.0.unwrap_or(0.0);
    let total_fees = upstream.total_fee.0.unwrap_or(0.0);
    let tx_count = whole(upstream.total_tx.0);
    let per = |value: f64, count: u64| (count > 0).then(|| value / count as f64);
    Ok(RewardWindow {
        window,
        start_height,
        end_height,
        block_count,
        total_reward,
        total_fees,
        total_subsidy: (total_reward - total_fees).max(0.0),
        fee_share_percent: (total_reward > 0.0).then(|| total_fees / total_reward * 100.0),
        tx_count,
        avg_fees_per_block: per(total_fees, block_count),
        avg_fee_per_tx: tx_count.and_then(|count| per(total_fees, count)),
        avg_tx_per_block: tx_count.and_then(|count| per(count as f64, block_count)),
    })
}

/// One point of the combined fees and rewards series.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RevenuePoint {
    timestamp: u64,
    avg_height: u64,
    /// Satoshis per block.
    avg_rewards: f64,
    avg_fees: f64,
    avg_subsidy: f64,
    /// `avgFees` over `avgRewards`, percent.
    fee_share_percent: Option<f64>,
}

/// Joins the rewards series with the fees series on the nearest `avgHeight`
/// (mempool buckets the two separately and their heights can differ by one).
/// A point without a fees match falls back to the subsidy schedule.
fn join_revenue(rewards: &[BlockRewardPoint], fees: &[BlockFeePoint]) -> Vec<RevenuePoint> {
    let mut by_height: Vec<(u64, f64)> = fees.iter().map(|p| (p.avg_height, p.avg_fees)).collect();
    by_height.sort_by_key(|p| p.0);
    let nearest = |height: u64| -> Option<f64> {
        let index = by_height.partition_point(|p| p.0 < height);
        [index.checked_sub(1), Some(index)]
            .into_iter()
            .flatten()
            .filter_map(|i| by_height.get(i))
            .min_by_key(|p| p.0.abs_diff(height))
            .filter(|p| p.0.abs_diff(height) <= 6)
            .map(|p| p.1)
    };
    rewards
        .iter()
        .map(|point| {
            let avg_fees = nearest(point.avg_height).unwrap_or_else(|| {
                (point.avg_rewards - subsidy_at(point.avg_height) as f64).max(0.0)
            });
            RevenuePoint {
                timestamp: point.timestamp,
                avg_height: point.avg_height,
                avg_rewards: point.avg_rewards,
                avg_fees,
                avg_subsidy: (point.avg_rewards - avg_fees).max(0.0),
                fee_share_percent: (point.avg_rewards > 0.0)
                    .then(|| avg_fees / point.avg_rewards * 100.0),
            }
        })
        .collect()
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolDetail {
    slug: String,
    name: String,
    link: Option<String>,
    /// Payout addresses mempool uses to attribute blocks to this pool.
    addresses: Vec<String>,
    /// Blocks mined: `all`, `24h`, `1w`.
    block_count: BTreeMap<String, u64>,
    /// Share of all blocks in the same windows, 0 to 1.
    block_share: BTreeMap<String, f64>,
    /// Hashes per second, from the pool's share of recent blocks.
    estimated_hashrate: Option<f64>,
    reported_hashrate: Option<f64>,
    /// Mean block health (match to template), percent.
    avg_block_health: Option<f64>,
    /// Subsidy plus fees over all its blocks, satoshis.
    total_reward: Option<f64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UpstreamPoolDetail {
    pool: UpstreamPoolInfo,
    #[serde(default)]
    block_count: HashMap<String, Num>,
    #[serde(default)]
    block_share: HashMap<String, Num>,
    #[serde(default)]
    estimated_hashrate: Num,
    #[serde(default)]
    reported_hashrate: Num,
    #[serde(default)]
    avg_block_health: Num,
    #[serde(default)]
    total_reward: Num,
}

#[derive(Deserialize)]
struct UpstreamPoolInfo {
    slug: String,
    name: String,
    #[serde(default, deserialize_with = "loose_string")]
    link: Option<String>,
    #[serde(default)]
    addresses: Option<Vec<String>>,
}

fn project_pool_detail(upstream: UpstreamPoolDetail) -> Result<PoolDetail, MempoolSpaceError> {
    Ok(PoolDetail {
        slug: upstream.pool.slug,
        name: upstream.pool.name,
        link: upstream.pool.link,
        addresses: upstream.pool.addresses.unwrap_or_default(),
        block_count: upstream
            .block_count
            .into_iter()
            .filter_map(|(key, value)| Some((key, whole(value.0)?)))
            .collect(),
        block_share: upstream
            .block_share
            .into_iter()
            .filter_map(|(key, value)| Some((key, value.0?)))
            .collect(),
        estimated_hashrate: upstream.estimated_hashrate.0,
        reported_hashrate: upstream.reported_hashrate.0,
        avg_block_health: upstream.avg_block_health.0,
        total_reward: upstream.total_reward.0,
    })
}

fn project_pool_history(
    rows: Vec<UpstreamPoolHashrate>,
) -> Result<Vec<(u64, f64, f64)>, MempoolSpaceError> {
    let mut points: Vec<_> = rows
        .into_iter()
        .filter_map(|row| {
            Some((
                seconds_to_ms(row.timestamp.0?)?,
                row.avg_hashrate.0?,
                row.share.0.unwrap_or(0.0),
            ))
        })
        .collect();
    points.sort_by_key(|point| point.0);
    Ok(points)
}

// ---------------------------------------------------------------------------
// Cache
// ---------------------------------------------------------------------------

struct Fetched<T> {
    data: Arc<T>,
    at: Instant,
    wall_ms: u64,
}

struct Slot<T> {
    value: Option<Fetched<T>>,
    error: Option<MempoolSpaceError>,
    refresh_at: Option<Instant>,
}

impl<T> Default for Slot<T> {
    fn default() -> Self {
        Self {
            value: None,
            error: None,
            refresh_at: None,
        }
    }
}

struct Snapshot<T> {
    data: Arc<T>,
    fetched_at: u64,
    stale: bool,
}

/// Slots by key. Keys come from fixed period lists or from pool slugs that
/// are checked against the cached pool list first, so the map stays small.
struct Keyed<T> {
    slots: parking_lot::Mutex<HashMap<String, Arc<Mutex<Slot<T>>>>>,
}

impl<T> Default for Keyed<T> {
    fn default() -> Self {
        Self {
            slots: parking_lot::Mutex::new(HashMap::new()),
        }
    }
}

impl<T> Keyed<T> {
    fn slot(&self, key: &str) -> Arc<Mutex<Slot<T>>> {
        let mut slots = self.slots.lock();
        if let Some(slot) = slots.get(key) {
            return slot.clone();
        }
        slots.entry(key.to_string()).or_default().clone()
    }
}

#[derive(Default)]
struct Caches {
    epoch: Keyed<DifficultyEpoch>,
    adjustments: Keyed<Adjustments>,
    hashrate: Keyed<Hashrate>,
    pools: Keyed<PoolRanking>,
    pool_dominance: Keyed<PoolDominance>,
    block_fees: Keyed<Points<BlockFeePoint>>,
    block_rewards: Keyed<Points<BlockRewardPoint>>,
    block_fee_rates: Keyed<Points<BlockFeeRatePoint>>,
    block_sizes: Keyed<Points<BlockSizePoint>>,
    mempool_history: Keyed<MempoolHistory>,
    blocks: Keyed<RecentBlocks>,
    recommended: Keyed<RecommendedFees>,
    projected: Keyed<ProjectedBlocks>,
    mempool: Keyed<MempoolState>,
    reward_stats: Keyed<RewardWindow>,
    pool_detail: Keyed<PoolDetail>,
    pool_history: Keyed<Vec<(u64, f64, f64)>>,
}

struct Inner {
    client: reqwest::Client,
    base_url: reqwest::Url,
    config: MempoolSpaceConfig,
    downloads: Semaphore,
    recent_requests: parking_lot::Mutex<VecDeque<Instant>>,
    caches: Caches,
}

#[derive(Clone)]
pub struct MempoolSpaceService {
    inner: Arc<Inner>,
}

impl MempoolSpaceService {
    pub fn from_env() -> Result<Self, MempoolSpaceError> {
        Self::new(MempoolSpaceConfig::from_env()?)
    }

    pub fn new(config: MempoolSpaceConfig) -> Result<Self, MempoolSpaceError> {
        let base_url = reqwest::Url::parse(config.base_url.trim())
            .ok()
            .filter(|url| !url.cannot_be_a_base())
            .ok_or_else(|| {
                MempoolSpaceError::Internal("MEMPOOL_BASE_URL is not a valid URL".into())
            })?;
        let client = reqwest::Client::builder()
            .user_agent("ferris-market-data-backend/mempool-space")
            .timeout(config.request_timeout)
            .build()
            .map_err(|error| MempoolSpaceError::Internal(error.to_string()))?;
        Ok(Self {
            inner: Arc::new(Inner {
                client,
                base_url,
                config,
                downloads: Semaphore::new(UPSTREAM_CONCURRENCY),
                recent_requests: parking_lot::Mutex::new(VecDeque::new()),
                caches: Caches::default(),
            }),
        })
    }

    fn ttl(&self, period: Option<Period>) -> Duration {
        match period {
            Some(period) if !period.is_short() => self.inner.config.chart_ttl,
            _ => self.inner.config.live_ttl,
        }
    }

    /// Returns the cached value for `key`, refreshing it from `path` first
    /// when its TTL has passed. The slot lock is held across the refresh, so
    /// concurrent callers share one upstream request. A failed refresh serves
    /// the previous value as stale for up to `MAX_STALE`.
    async fn load<U, T>(
        &self,
        cache: &Keyed<T>,
        key: &str,
        path: String,
        ttl: Duration,
        project: fn(U) -> Result<T, MempoolSpaceError>,
    ) -> Result<Snapshot<T>, MempoolSpaceError>
    where
        U: DeserializeOwned + Send + 'static,
        T: Send + Sync + 'static,
    {
        let slot = cache.slot(key);
        let fetch = async {
            let (status, body) = self.get(&path).await?;
            ensure_success(status)?;
            parse(body, project).await
        };
        self.read(&slot, ttl, fetch).await
    }

    async fn read<T>(
        &self,
        slot: &Mutex<Slot<T>>,
        ttl: Duration,
        fetch: impl Future<Output = Result<T, MempoolSpaceError>>,
    ) -> Result<Snapshot<T>, MempoolSpaceError> {
        let mut slot = slot.lock().await;
        if slot.refresh_at.is_none_or(|at| Instant::now() >= at) {
            match fetch.await {
                Ok(value) => {
                    slot.value = Some(Fetched {
                        data: Arc::new(value),
                        at: Instant::now(),
                        wall_ms: now_ms(),
                    });
                    slot.error = None;
                    slot.refresh_at = Some(Instant::now() + ttl);
                }
                Err(error) => {
                    let backoff = self.inner.config.failure_backoff;
                    let wait = match &error {
                        MempoolSpaceError::RateLimited {
                            retry_after: Some(wait),
                        } => (*wait).min(MAX_RETRY_AFTER).max(backoff),
                        _ => backoff,
                    };
                    tracing::warn!(%error, "mempool.space refresh failed");
                    slot.refresh_at = Some(Instant::now() + wait);
                    slot.error = Some(error);
                }
            }
        }
        match (&slot.value, &slot.error) {
            (Some(value), error) if error.is_none() || value.at.elapsed() <= MAX_STALE => {
                Ok(Snapshot {
                    data: value.data.clone(),
                    fetched_at: value.wall_ms,
                    stale: error.is_some(),
                })
            }
            (_, Some(error)) => Err(error.clone()),
            (_, None) => Err(MempoolSpaceError::Internal(
                "empty mempool.space cache".into(),
            )),
        }
    }

    async fn epoch(&self) -> Result<Snapshot<DifficultyEpoch>, MempoolSpaceError> {
        let ttl = self.ttl(None);
        let c = &self.inner.caches;
        self.load(
            &c.epoch,
            "current",
            "v1/difficulty-adjustment".into(),
            ttl,
            project_epoch,
        )
        .await
    }

    async fn hashrate(&self, period: Period) -> Result<Snapshot<Hashrate>, MempoolSpaceError> {
        let path = format!("v1/mining/hashrate/{}", period.as_str());
        let c = &self.inner.caches;
        self.load(
            &c.hashrate,
            period.as_str(),
            path,
            self.ttl(Some(period)),
            project_hashrate,
        )
        .await
    }

    async fn reward_window(
        &self,
        window: &'static str,
        blocks: u64,
    ) -> Result<Snapshot<RewardWindow>, MempoolSpaceError> {
        let c = &self.inner.caches;
        let slot = c.reward_stats.slot(window);
        let fetch = async {
            let (status, body) = self
                .get(&format!("v1/mining/reward-stats/{blocks}"))
                .await?;
            ensure_success(status)?;
            let upstream: UpstreamRewardStats = parse(body, Ok).await?;
            project_reward_stats(window, upstream)
        };
        self.read(&slot, self.inner.config.chart_ttl, fetch).await
    }

    async fn blocks(&self) -> Result<Snapshot<RecentBlocks>, MempoolSpaceError> {
        let c = &self.inner.caches;
        self.load(
            &c.blocks,
            "latest",
            "v1/blocks".into(),
            self.ttl(None),
            project_blocks,
        )
        .await
    }

    async fn recommended(&self) -> Result<Snapshot<RecommendedFees>, MempoolSpaceError> {
        let c = &self.inner.caches;
        let path = "v1/fees/precise".into();
        self.load(
            &c.recommended,
            "current",
            path,
            self.ttl(None),
            project_recommended,
        )
        .await
    }

    async fn projected(&self) -> Result<Snapshot<ProjectedBlocks>, MempoolSpaceError> {
        let c = &self.inner.caches;
        let path = "v1/fees/mempool-blocks".into();
        self.load(
            &c.projected,
            "current",
            path,
            self.ttl(None),
            project_projected_blocks,
        )
        .await
    }

    async fn mempool(&self) -> Result<Snapshot<MempoolState>, MempoolSpaceError> {
        let c = &self.inner.caches;
        self.load(
            &c.mempool,
            "current",
            "mempool".into(),
            self.ttl(None),
            project_mempool,
        )
        .await
    }

    fn claim_request(&self) -> Result<(), MempoolSpaceError> {
        const WINDOW: Duration = Duration::from_secs(60);
        let mut recent = self.inner.recent_requests.lock();
        let now = Instant::now();
        while recent
            .front()
            .is_some_and(|at| now.duration_since(*at) >= WINDOW)
        {
            recent.pop_front();
        }
        if recent.len() >= self.inner.config.requests_per_minute {
            let retry_after = recent
                .front()
                .map(|at| WINDOW.saturating_sub(now.duration_since(*at)));
            return Err(MempoolSpaceError::RateLimited { retry_after });
        }
        recent.push_back(now);
        Ok(())
    }

    async fn get(&self, path: &str) -> Result<(StatusCode, Vec<u8>), MempoolSpaceError> {
        let mut url = self.inner.base_url.clone();
        url.path_segments_mut()
            .map_err(|_| MempoolSpaceError::Internal("mempool.space base URL has no path".into()))?
            .pop_if_empty()
            .extend(path.split('/'));
        let _download =
            self.inner.downloads.acquire().await.map_err(|_| {
                MempoolSpaceError::Internal("mempool.space client is closed".into())
            })?;
        self.claim_request()?;
        let mut response = self
            .inner
            .client
            .get(url)
            .send()
            .await
            .map_err(request_error)?;
        let status = response.status();
        if status == StatusCode::TOO_MANY_REQUESTS {
            let retry_after = response
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.trim().parse().ok())
                .map(Duration::from_secs);
            return Err(MempoolSpaceError::RateLimited { retry_after });
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(request_error)? {
            if body.len() + chunk.len() > MAX_BODY_BYTES {
                return Err(MempoolSpaceError::UpstreamData(format!(
                    "response is larger than {MAX_BODY_BYTES} bytes"
                )));
            }
            body.extend_from_slice(&chunk);
        }
        Ok((status, body))
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

fn request_error(error: reqwest::Error) -> MempoolSpaceError {
    MempoolSpaceError::UpstreamRequest(error.without_url().to_string())
}

fn ensure_success(status: StatusCode) -> Result<(), MempoolSpaceError> {
    if status.is_success() {
        Ok(())
    } else {
        Err(MempoolSpaceError::UpstreamRequest(format!(
            "HTTP {}",
            status.as_u16()
        )))
    }
}

/// Parses off the async workers: the largest series are megabytes of JSON,
/// and the same runtime forwards realtime frames.
async fn parse<U, T>(
    body: Vec<u8>,
    project: fn(U) -> Result<T, MempoolSpaceError>,
) -> Result<T, MempoolSpaceError>
where
    U: DeserializeOwned + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        serde_json::from_slice::<U>(&body)
            .map_err(|error| MempoolSpaceError::UpstreamData(error.to_string()))
            .and_then(project)
    })
    .await
    .map_err(|error| MempoolSpaceError::Internal(error.to_string()))?
}

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct PeriodQuery {
    period: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct MempoolHistoryQuery {
    period: Option<String>,
    /// Adds `vsizes` per point and `feeLevels`.
    buckets: Option<bool>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct NoQuery {}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Envelope<'a, T: Serialize> {
    source: &'static str,
    source_url: &'static str,
    fetched_at: u64,
    stale: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    period: Option<&'static str>,
    #[serde(flatten)]
    data: &'a T,
}

fn respond<T: Serialize>(
    source_url: &'static str,
    period: Option<Period>,
    fetched_at: u64,
    stale: bool,
    data: &T,
) -> Response {
    let mut response = Json(Envelope {
        source: SOURCE,
        source_url,
        fetched_at,
        stale,
        period: period.map(Period::as_str),
        data,
    })
    .into_response();
    let cache_control = match period {
        Some(period) if !period.is_short() => CHART_CACHE_CONTROL,
        _ => LIVE_CACHE_CONTROL,
    };
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(cache_control),
    );
    response
}

fn reply<T: Serialize>(
    source_url: &'static str,
    period: Option<Period>,
    snapshot: Snapshot<T>,
) -> Response {
    respond(
        source_url,
        period,
        snapshot.fetched_at,
        snapshot.stale,
        snapshot.data.as_ref(),
    )
}

fn query<Q>(query: Result<Query<Q>, QueryRejection>) -> Result<Q, MempoolSpaceError> {
    query
        .map(|Query(query)| query)
        .map_err(|error| MempoolSpaceError::Validation(error.body_text()))
}

fn mining_period(raw: Option<String>, default: Period) -> Result<Period, MempoolSpaceError> {
    parse_period(raw.as_deref(), &MINING_PERIODS, default)
}

async fn get_difficulty_adjustment(
    State(service): State<MempoolSpaceService>,
    q: Result<Query<NoQuery>, QueryRejection>,
) -> Result<Response, MempoolSpaceError> {
    query(q)?;
    let epoch = service.epoch().await?;
    Ok(reply("https://mempool.space/mining", None, epoch))
}

async fn get_difficulty_adjustments(
    State(service): State<MempoolSpaceService>,
    q: Result<Query<PeriodQuery>, QueryRejection>,
) -> Result<Response, MempoolSpaceError> {
    let period = mining_period(query(q)?.period, Period::All)?;
    // The full record is about 470 rows (22 KB), so it is fetched once and
    // cut per period here instead of caching one copy per period upstream.
    let c = &service.inner.caches;
    let all = service
        .load(
            &c.adjustments,
            "all",
            "v1/mining/difficulty-adjustments".into(),
            service.inner.config.chart_ttl,
            project_adjustments,
        )
        .await?;
    let since = period
        .duration()
        .map_or(0, |span| now_ms().saturating_sub(span.as_millis() as u64));
    let cut = Adjustments {
        adjustments: all
            .data
            .adjustments
            .iter()
            .filter(|row| row.timestamp >= since)
            .cloned()
            .collect(),
    };
    Ok(respond(
        "https://mempool.space/graphs/mining/hashrate-difficulty",
        Some(period),
        all.fetched_at,
        all.stale,
        &cut,
    ))
}

async fn get_hashrate(
    State(service): State<MempoolSpaceService>,
    q: Result<Query<PeriodQuery>, QueryRejection>,
) -> Result<Response, MempoolSpaceError> {
    let period = parse_period(query(q)?.period.as_deref(), &HASHRATE_PERIODS, Period::Y1)?;
    let hashrate = service.hashrate(period).await?;
    Ok(reply(
        "https://mempool.space/graphs/mining/hashrate-difficulty",
        Some(period),
        hashrate,
    ))
}

async fn get_pools(
    State(service): State<MempoolSpaceService>,
    q: Result<Query<PeriodQuery>, QueryRejection>,
) -> Result<Response, MempoolSpaceError> {
    let period = mining_period(query(q)?.period, Period::W1)?;
    let c = &service.inner.caches;
    let path = format!("v1/mining/pools/{}", period.as_str());
    let pools = service
        .load(
            &c.pools,
            period.as_str(),
            path,
            service.ttl(Some(period)),
            project_pools,
        )
        .await?;
    Ok(reply(
        "https://mempool.space/graphs/mining/pools",
        Some(period),
        pools,
    ))
}

async fn get_pool_dominance(
    State(service): State<MempoolSpaceService>,
    q: Result<Query<PeriodQuery>, QueryRejection>,
) -> Result<Response, MempoolSpaceError> {
    let period = parse_period(query(q)?.period.as_deref(), &HASHRATE_PERIODS, Period::Y1)?;
    let c = &service.inner.caches;
    let path = format!("v1/mining/hashrate/pools/{}", period.as_str());
    let dominance = service
        .load(
            &c.pool_dominance,
            period.as_str(),
            path,
            service.ttl(Some(period)),
            project_pool_dominance,
        )
        .await?;
    Ok(reply(
        "https://mempool.space/graphs/mining/pools-dominance",
        Some(period),
        dominance,
    ))
}

macro_rules! block_series_handler {
    ($name:ident, $cache:ident, $upstream:literal, $project:ident, $site:literal) => {
        async fn $name(
            State(service): State<MempoolSpaceService>,
            q: Result<Query<PeriodQuery>, QueryRejection>,
        ) -> Result<Response, MempoolSpaceError> {
            let period = mining_period(query(q)?.period, Period::Y1)?;
            let c = &service.inner.caches;
            let path = format!(
                concat!("v1/mining/blocks/", $upstream, "/{}"),
                period.as_str()
            );
            let series = service
                .load(
                    &c.$cache,
                    period.as_str(),
                    path,
                    service.ttl(Some(period)),
                    $project,
                )
                .await?;
            Ok(reply($site, Some(period), series))
        }
    };
}

block_series_handler!(
    get_block_fees,
    block_fees,
    "fees",
    project_block_fees,
    "https://mempool.space/graphs/mining/block-fees"
);
block_series_handler!(
    get_block_rewards,
    block_rewards,
    "rewards",
    project_block_rewards,
    "https://mempool.space/graphs/mining/block-rewards"
);
block_series_handler!(
    get_block_fee_rates,
    block_fee_rates,
    "fee-rates",
    project_block_fee_rates,
    "https://mempool.space/graphs/mining/block-fee-rates"
);
block_series_handler!(
    get_block_sizes,
    block_sizes,
    "sizes-weights",
    project_block_sizes,
    "https://mempool.space/graphs/mining/block-sizes-weights"
);

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MempoolHistoryBody<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    fee_levels: Option<&'static [u32]>,
    points: Vec<MempoolPointView<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MempoolPointView<'a> {
    timestamp: u64,
    count: Option<f64>,
    vsize: f64,
    vbytes_per_second: Option<f64>,
    min_fee: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_fee: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    vsizes: Option<&'a [f64]>,
}

async fn get_mempool_history(
    State(service): State<MempoolSpaceService>,
    q: Result<Query<MempoolHistoryQuery>, QueryRejection>,
) -> Result<Response, MempoolSpaceError> {
    let q = query(q)?;
    let period = parse_period(q.period.as_deref(), &STATISTICS_PERIODS, Period::H24)?;
    let buckets = q.buckets.unwrap_or(false);
    let c = &service.inner.caches;
    let path = format!("v1/statistics/{}", period.as_str());
    let history = service
        .load(
            &c.mempool_history,
            period.as_str(),
            path,
            service.ttl(Some(period)),
            project_mempool_history,
        )
        .await?;
    let body = MempoolHistoryBody {
        fee_levels: buckets.then_some(&FEE_LEVELS[..]),
        points: history
            .data
            .points
            .iter()
            .map(|point| MempoolPointView {
                timestamp: point.timestamp,
                count: point.count,
                vsize: point.vsize,
                vbytes_per_second: point.vbytes_per_second,
                min_fee: point.min_fee,
                total_fee: point.total_fee,
                vsizes: point.vsizes.as_deref().filter(|_| buckets),
            })
            .collect(),
    };
    Ok(respond(
        "https://mempool.space/graphs/mempool",
        Some(period),
        history.fetched_at,
        history.stale,
        &body,
    ))
}

async fn get_blocks(
    State(service): State<MempoolSpaceService>,
    q: Result<Query<NoQuery>, QueryRejection>,
) -> Result<Response, MempoolSpaceError> {
    query(q)?;
    let blocks = service.blocks().await?;
    Ok(reply("https://mempool.space/blocks", None, blocks))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FeesBody<'a> {
    recommended: &'a RecommendedFees,
    projected_blocks: &'a [ProjectedBlock],
}

async fn get_fees(
    State(service): State<MempoolSpaceService>,
    q: Result<Query<NoQuery>, QueryRejection>,
) -> Result<Response, MempoolSpaceError> {
    query(q)?;
    let (recommended, projected) = tokio::try_join!(service.recommended(), service.projected())?;
    Ok(respond(
        "https://mempool.space",
        None,
        recommended.fetched_at.min(projected.fetched_at),
        recommended.stale || projected.stale,
        &FeesBody {
            recommended: &recommended.data,
            projected_blocks: &projected.data.projected_blocks,
        },
    ))
}

async fn get_mempool(
    State(service): State<MempoolSpaceService>,
    q: Result<Query<NoQuery>, QueryRejection>,
) -> Result<Response, MempoolSpaceError> {
    query(q)?;
    let mempool = service.mempool().await?;
    Ok(reply("https://mempool.space", None, mempool))
}

#[derive(Serialize)]
struct RewardsBody<'a> {
    windows: Vec<&'a RewardWindow>,
}

async fn get_rewards(
    State(service): State<MempoolSpaceService>,
    q: Result<Query<NoQuery>, QueryRejection>,
) -> Result<Response, MempoolSpaceError> {
    query(q)?;
    let windows = futures_util::future::try_join_all(
        REWARD_WINDOWS
            .iter()
            .map(|&(window, blocks)| service.reward_window(window, blocks)),
    )
    .await?;
    let fetched_at = windows.iter().map(|w| w.fetched_at).min().unwrap_or(0);
    let stale = windows.iter().any(|w| w.stale);
    let mut response = respond(
        "https://mempool.space/graphs/mining/block-rewards",
        None,
        fetched_at,
        stale,
        &RewardsBody {
            windows: windows.iter().map(|w| w.data.as_ref()).collect(),
        },
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(CHART_CACHE_CONTROL),
    );
    Ok(response)
}

async fn get_block_revenue(
    State(service): State<MempoolSpaceService>,
    q: Result<Query<PeriodQuery>, QueryRejection>,
) -> Result<Response, MempoolSpaceError> {
    let period = mining_period(query(q)?.period, Period::Y1)?;
    let c = &service.inner.caches;
    let ttl = service.ttl(Some(period));
    let key = period.as_str();
    let (rewards, fees) = tokio::try_join!(
        service.load(
            &c.block_rewards,
            key,
            format!("v1/mining/blocks/rewards/{key}"),
            ttl,
            project_block_rewards,
        ),
        service.load(
            &c.block_fees,
            key,
            format!("v1/mining/blocks/fees/{key}"),
            ttl,
            project_block_fees,
        ),
    )?;
    Ok(respond(
        "https://mempool.space/graphs/mining/block-rewards",
        Some(period),
        rewards.fetched_at.min(fees.fetched_at),
        rewards.stale || fees.stale,
        &Points {
            points: join_revenue(&rewards.data.points, &fees.data.points),
        },
    ))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PoolBody<'a> {
    pool: &'a PoolDetail,
    /// `[timestampMs, hashesPerSecond, share 0-1]`, one per week, oldest first.
    hashrate_history: &'a [(u64, f64, f64)],
}

async fn get_pool(
    State(service): State<MempoolSpaceService>,
    Path(raw_slug): Path<String>,
    q: Result<Query<NoQuery>, QueryRejection>,
) -> Result<Response, MempoolSpaceError> {
    query(q)?;
    let slug = raw_slug.trim().to_lowercase();
    // Unknown slugs never reach mempool.space: the all-time ranking lists
    // every pool that has mined a block.
    let c = &service.inner.caches;
    let ranking = service
        .load(
            &c.pools,
            Period::All.as_str(),
            "v1/mining/pools/all".into(),
            service.ttl(Some(Period::All)),
            project_pools,
        )
        .await?;
    if !ranking.data.pools.iter().any(|pool| pool.slug == slug) {
        return Err(MempoolSpaceError::PoolNotFound(slug));
    }
    let ttl = service.inner.config.chart_ttl;
    let (detail, history) = tokio::try_join!(
        service.load(
            &c.pool_detail,
            &slug,
            format!("v1/mining/pool/{slug}"),
            ttl,
            project_pool_detail,
        ),
        service.load(
            &c.pool_history,
            &slug,
            format!("v1/mining/pool/{slug}/hashrate"),
            ttl,
            project_pool_history,
        ),
    )?;
    let mut response = respond(
        "https://mempool.space/mining/pool",
        None,
        detail.fetched_at.min(history.fetched_at),
        detail.stale || history.stale,
        &PoolBody {
            pool: &detail.data,
            hashrate_history: &history.data,
        },
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(CHART_CACHE_CONTROL),
    );
    Ok(response)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OverviewBody<'a> {
    tip_height: Option<u64>,
    latest_block: Option<&'a RecentBlock>,
    /// Hashes per second, estimated from recent blocks.
    hashrate: Option<f64>,
    difficulty: Option<f64>,
    difficulty_adjustment: &'a DifficultyEpoch,
    fees: &'a RecommendedFees,
    mempool: &'a MempoolSummary,
}

/// One call for a network-status widget, built from the same cache slots as
/// the individual routes.
async fn get_overview(
    State(service): State<MempoolSpaceService>,
    q: Result<Query<NoQuery>, QueryRejection>,
) -> Result<Response, MempoolSpaceError> {
    query(q)?;
    let (blocks, epoch, hashrate, fees, mempool) = tokio::try_join!(
        service.blocks(),
        service.epoch(),
        service.hashrate(Period::M1),
        service.recommended(),
        service.mempool(),
    )?;
    let fetched_at = [
        blocks.fetched_at,
        epoch.fetched_at,
        hashrate.fetched_at,
        fees.fetched_at,
        mempool.fetched_at,
    ]
    .into_iter()
    .min()
    .unwrap_or(0);
    let stale = blocks.stale || epoch.stale || hashrate.stale || fees.stale || mempool.stale;
    let latest_block = blocks.data.blocks.first();
    Ok(respond(
        "https://mempool.space",
        None,
        fetched_at,
        stale,
        &OverviewBody {
            tip_height: latest_block.map(|block| block.height),
            latest_block,
            hashrate: hashrate.data.current_hashrate,
            difficulty: hashrate.data.current_difficulty,
            difficulty_adjustment: &epoch.data,
            fees: &fees.data,
            mempool: &mempool.data.summary,
        },
    ))
}

/// Routes carry their own state, so they merge into the main router as is.
pub fn router(service: MempoolSpaceService) -> Router {
    Router::new()
        .route("/v1/bitcoin/overview", get(get_overview))
        .route(
            "/v1/bitcoin/difficulty-adjustment",
            get(get_difficulty_adjustment),
        )
        .route(
            "/v1/bitcoin/difficulty-adjustments",
            get(get_difficulty_adjustments),
        )
        .route("/v1/bitcoin/hashrate", get(get_hashrate))
        .route("/v1/bitcoin/mining/pools", get(get_pools))
        .route("/v1/bitcoin/mining/dominance", get(get_pool_dominance))
        .route("/v1/bitcoin/mining/rewards", get(get_rewards))
        .route("/v1/bitcoin/mining/pool/:slug", get(get_pool))
        .route("/v1/bitcoin/blocks/revenue", get(get_block_revenue))
        .route("/v1/bitcoin/blocks", get(get_blocks))
        .route("/v1/bitcoin/blocks/fees", get(get_block_fees))
        .route("/v1/bitcoin/blocks/rewards", get(get_block_rewards))
        .route("/v1/bitcoin/blocks/fee-rates", get(get_block_fee_rates))
        .route("/v1/bitcoin/blocks/sizes", get(get_block_sizes))
        .route("/v1/bitcoin/fees", get(get_fees))
        .route("/v1/bitcoin/mempool", get(get_mempool))
        .route("/v1/bitcoin/mempool/history", get(get_mempool_history))
        .with_state(service)
        .layer(CompressionLayer::new())
}
