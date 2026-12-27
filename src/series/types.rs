//! What a provider says of its series, and what the routes make of it.

use std::{collections::HashMap, time::Duration};

use axum::{
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::Serialize;
use serde_json::json;

use crate::{
    exchanges::traits::ExchangeError,
    proxy_cache::{now_ms, RefreshError},
    recorder::{StoreError, DAY, HOUR},
};

/// Whose figures a provider brings.
#[derive(Debug, Clone, Copy)]
pub struct Source {
    /// In lower case. It is the name in `SOURCES_OFF`.
    pub id: &'static str,
    pub name: &'static str,
    /// Its home page. The app opens it only if its own list has the site
    /// (`SITES` in `src/data/ferris/series.rs`).
    pub url: &'static str,
    /// What it asks to be credited with, word for word: `Data: DefiLlama`.
    pub credit: &'static str,
    pub rate: Rate,
}

/// Requests a provider may send through its [`Context`](super::Context).
#[derive(Debug, Clone, Copy)]
pub enum Rate {
    /// At once, as long as there are fewer than this in any minute.
    PerMinute(u32),
    /// Evenly spread, each waiting for its turn, for a source that refuses
    /// quick ones.
    Paced(u32),
    /// None: a service with a budget of its own sends them.
    Elsewhere,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Unit {
    /// Dollars per coin or share.
    Price,
    Usd,
    Coins,
    /// A fraction: 0.58 is 58%.
    Percent,
    /// Percent as it is published: 5.04 is 5.04%.
    Yield,
    Bp,
    Ratio,
    Index,
    Count,
    /// Hashes a second.
    Hashrate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Step {
    Hour,
    Day,
    /// A week. Its points keep their own day, such as a report's date.
    Week,
}

impl Step {
    /// The start of the period `time` is in, ms.
    fn floor(self, time: i64) -> i64 {
        let width = match self {
            Self::Hour => HOUR,
            Self::Day | Self::Week => DAY,
        };
        time.div_euclid(width) * width
    }

    fn end(self, start: i64) -> i64 {
        start
            + match self {
                Self::Hour => HOUR,
                Self::Day => DAY,
                Self::Week => 7 * DAY,
            }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Shape {
    /// What something stood at.
    Level,
    /// What came together over the step: revenue, volume, net flow.
    Flow,
}

/// A row of the catalog. [`SeriesInfo::of_market`] and [`SeriesInfo::of_asset`]
/// make one, with what is usual filled in.
#[derive(Debug, Clone, PartialEq)]
pub struct SeriesInfo {
    /// Lower case, dots between subject and measure, dashes inside a word.
    pub id: String,
    /// The id with `*` for its coin.
    pub pattern: Option<String>,
    pub name: String,
    /// The heading it stands under in the app's list.
    pub group: &'static str,
    /// Its coin in lower case.
    pub asset: Option<String>,
    pub unit: Unit,
    pub step: Step,
    pub shape: Shape,
    /// The value a line alone is green above and red below. `None`: where the
    /// range shown begins.
    pub baseline: Option<f64>,
    pub note: Option<String>,
    /// What its provider's `load` is asked for. One dataset can hold many
    /// series and is fetched and kept as one.
    pub dataset: String,
    /// Which of [`Loaded::series`] it is.
    pub key: String,
    /// The ids a computed series is made of. It is in the catalog while all
    /// of them are, and is credited to their sources.
    pub inputs: Vec<String>,
}

impl SeriesInfo {
    /// A daily level that belongs to no coin, alone in a dataset of its name.
    pub fn of_market(
        id: impl Into<String>,
        name: impl Into<String>,
        group: &'static str,
        unit: Unit,
    ) -> Self {
        let id = id.into();
        Self {
            pattern: None,
            name: name.into(),
            group,
            asset: None,
            unit,
            step: Step::Day,
            shape: Shape::Level,
            baseline: None,
            note: None,
            dataset: id.clone(),
            key: id.clone(),
            inputs: Vec::new(),
            id,
        }
    }

    /// The same for `asset.{coin}.{measure}`, which follows the market a chart
    /// is linked to. `coin` is a key of [`crate::coins`], in any case.
    pub fn of_asset(
        coin: &str,
        measure: &str,
        name: impl Into<String>,
        group: &'static str,
        unit: Unit,
    ) -> Self {
        let coin = coin.to_lowercase();
        Self {
            pattern: Some(format!("asset.*.{measure}")),
            asset: Some(coin.clone()),
            ..Self::of_market(format!("asset.{coin}.{measure}"), name, group, unit)
        }
    }
}

/// How long a dataset is good for.
#[derive(Debug, Clone, Copy)]
pub struct Refresh {
    pub ttl: Duration,
    /// The oldest copy worth serving while the source fails.
    pub max_stale: Duration,
}

impl Refresh {
    /// A source that adds a point a day.
    pub const fn daily(ttl: Duration) -> Self {
        Self {
            ttl,
            max_stale: Duration::from_secs(48 * 3600),
        }
    }

    /// One that adds a point a week. An hour, so that a release shows the same
    /// hour.
    pub const WEEKLY: Self = Self {
        ttl: Duration::from_secs(3600),
        max_stale: Duration::from_secs(8 * 86_400),
    };

    /// What costs no request: read from a service that keeps its own cache, or
    /// computed from other series.
    pub const AT_HAND: Self = Self::daily(Duration::from_secs(60));
}

/// `[ms, value]`.
pub type Point = (i64, f64);

/// A series as it was loaded.
#[derive(Debug, Clone, Default)]
pub struct Points {
    /// [`Points::new`] sets it.
    pub(super) history: Vec<Point>,
    /// The last point's period is still running, or the source may revise it.
    pub partial: bool,
    /// What the latest value is made of. The largest comes first by itself.
    pub parts: Vec<Part>,
    /// What else there is to say, such as `Stage`: `Stage 1`.
    pub facts: Vec<Fact>,
    /// The latest value where one number does not say it: `4.00 to 4.25%`.
    pub text: Option<String>,
    /// Its own page at the source, if there is one.
    pub url: Option<String>,
    /// Its name, where only the reply knows it.
    pub name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Part {
    pub name: String,
    pub value: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Fact {
    pub label: String,
    pub value: String,
}

impl Points {
    /// Points in any order, with any time of their period. What is no number is
    /// left out, and of two in one period the later one stays. The period that
    /// is still running is left out of a flow, and makes a level `partial`; a
    /// weekly level is a report and never is, unless its provider says so.
    pub fn new(step: Step, shape: Shape, history: impl IntoIterator<Item = Point>) -> Self {
        Self::at(now_ms() as i64, step, shape, history)
    }

    pub(super) fn at(
        now: i64,
        step: Step,
        shape: Shape,
        history: impl IntoIterator<Item = Point>,
    ) -> Self {
        let mut history: Vec<Point> = history
            .into_iter()
            .filter(|(_, value)| value.is_finite())
            .collect();
        history.sort_by_key(|point| point.0);
        let mut kept: Vec<Point> = Vec::with_capacity(history.len());
        for (time, value) in history {
            let time = step.floor(time);
            match kept.last_mut() {
                Some(last) if last.0 == time => last.1 = value,
                _ => kept.push((time, value)),
            }
        }
        if shape == Shape::Flow {
            let ended = kept.partition_point(|(start, _)| step.end(*start) <= now);
            kept.truncate(ended);
        }
        let runs = |last: &Point| step != Step::Week && step.end(last.0) > now;
        Self {
            partial: shape == Shape::Level && kept.last().is_some_and(runs),
            history: kept,
            ..Self::default()
        }
    }

    pub fn history(&self) -> &[Point] {
        &self.history
    }

    /// Nothing to draw: a coin that earns no revenue has a history of zeros.
    pub(super) fn is_blank(&self) -> bool {
        self.history.iter().all(|(_, value)| *value == 0.0)
    }
}

/// A dataset, as a provider loaded it.
#[derive(Debug, Clone, Default)]
pub struct Loaded {
    /// By [`SeriesInfo::key`]. A series that has nothing is left out.
    pub series: HashMap<String, Points>,
    /// When the source answered, if a cache of its own kept it since, ms.
    pub fetched_at: Option<u64>,
    /// That cache is older than it should be.
    pub stale: bool,
}

impl Loaded {
    /// A dataset of one series, read now.
    pub fn one(key: impl Into<String>, points: Points) -> Self {
        Self {
            series: HashMap::from([(key.into(), points)]),
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum SeriesError {
    #[error("{0}")]
    Validation(String),
    #[error("Exchange '{0}' is not supported")]
    InvalidExchange(String),
    #[error("there is no series `{0}`")]
    NotFound(String),
    #[error("{source_name} may not be asked again yet")]
    RateLimited {
        source_name: String,
        retry_after: Option<Duration>,
    },
    /// A viewer waited long enough. The load goes on without them.
    #[error("`{0}` is still loading")]
    Loading(String),
    /// The source did not answer, or not with what was asked for.
    #[error("{0}")]
    UpstreamRequest(String),
    /// It answered something that cannot be right.
    #[error("{0}")]
    UpstreamData(String),
    #[error("{0}")]
    Internal(String),
}

impl SeriesError {
    pub(super) fn status(&self) -> (StatusCode, &'static str) {
        match self {
            Self::Validation(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
            Self::InvalidExchange(_) => (StatusCode::UNPROCESSABLE_ENTITY, "INVALID_EXCHANGE"),
            Self::NotFound(_) => (StatusCode::NOT_FOUND, "SERIES_NOT_FOUND"),
            Self::RateLimited { .. } | Self::Loading(_) => {
                (StatusCode::SERVICE_UNAVAILABLE, "UPSTREAM_RATE_LIMITED")
            }
            Self::UpstreamRequest(_) => (StatusCode::BAD_GATEWAY, "UPSTREAM_REQUEST_FAILED"),
            Self::UpstreamData(_) => (StatusCode::BAD_GATEWAY, "UPSTREAM_DATA_INVALID"),
            Self::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR"),
        }
    }
}

impl RefreshError for SeriesError {
    fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::RateLimited { retry_after, .. } => *retry_after,
            Self::Loading(_) => Some(Duration::from_secs(10)),
            _ => None,
        }
    }

    fn is_definitive(&self) -> bool {
        matches!(self, Self::NotFound(_))
    }

    fn internal(message: String) -> Self {
        Self::Internal(message)
    }
}

impl From<ExchangeError> for SeriesError {
    fn from(error: ExchangeError) -> Self {
        let message = error.to_string();
        match error {
            ExchangeError::BadSymbol(_) | ExchangeError::UnsupportedFeature(_) => {
                Self::Validation(message)
            }
            ExchangeError::UpstreamRequest(_)
            | ExchangeError::UpstreamConnection(_)
            | ExchangeError::UpstreamRateLimited(_) => Self::UpstreamRequest(message),
            ExchangeError::UpstreamData(_) => Self::UpstreamData(message),
            ExchangeError::Internal(_) => Self::Internal(message),
        }
    }
}

impl From<StoreError> for SeriesError {
    fn from(error: StoreError) -> Self {
        Self::Internal(error.to_string())
    }
}

impl IntoResponse for SeriesError {
    fn into_response(self) -> Response {
        let (status, code) = self.status();
        let body = Json(json!({"code": code, "message": self.to_string()}));
        let mut response = (status, body).into_response();
        if let Some(wait) = self.retry_after() {
            response.headers_mut().insert(
                header::RETRY_AFTER,
                HeaderValue::from(wait.as_secs().max(1)),
            );
        }
        response
    }
}
