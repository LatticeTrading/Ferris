//! What a provider loads its datasets with.

use std::{sync::Arc, time::Duration};

use axum::http::{header, StatusCode};
use futures_util::future::BoxFuture;
use parking_lot::Mutex;
use serde::de::DeserializeOwned;
use serde_json::Value;

use super::{
    types::{Point, Rate, SeriesError, Source},
    Series, SeriesService,
};
use crate::{
    exchanges::budget::Budget, models::FetchOhlcvParams, proxy_cache::now_ms, recorder::DAY,
};

/// DefiLlama's fees of every protocol, the largest reply used, are 35 MB.
const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;
const MINUTE: Duration = Duration::from_secs(60);
/// Daily candles of a page, and the most pages: 27 years.
const PAGE: usize = 1_000;
const MOST_PAGES: usize = 10;

/// A source's budget, kept between its loads.
pub(super) enum Turn {
    AtOnce(Budget),
    Paced(Budget),
    Elsewhere,
}

impl Turn {
    pub fn new(rate: Rate) -> Self {
        match rate {
            Rate::PerMinute(limit) => Self::AtOnce(Budget::new(limit as usize, MINUTE, limit)),
            // The pace is the limit. The window only counts.
            Rate::Paced(pace) => Self::Paced(Budget::new(pace as usize * 2, MINUTE, pace)),
            Rate::Elsewhere => Self::Elsewhere,
        }
    }
}

/// What a computed series read.
#[derive(Default)]
pub(super) struct Inputs {
    pub fetched_at: Option<u64>,
    pub stale: bool,
}

/// A clone counts as the same load, for a part that outlives its caller.
#[derive(Clone)]
pub struct Context {
    pub(super) service: SeriesService,
    pub(super) source: Source,
    pub(super) turn: Arc<Turn>,
    /// The series it loads named its `inputs`.
    pub(super) is_computed: bool,
    pub(super) inputs: Arc<Mutex<Inputs>>,
}

impl Context {
    /// To put a request together that [`Context::send`] sends.
    pub fn client(&self) -> &reqwest::Client {
        &self.service.inner.client
    }

    /// The body of a page. Within the source's budget.
    pub async fn get(&self, url: reqwest::Url) -> Result<Vec<u8>, SeriesError> {
        self.send(self.client().get(url)).await
    }

    /// A page of JSON. For a large one, name only the members needed: serde
    /// skips the others without building them.
    pub async fn json<T>(&self, url: reqwest::Url) -> Result<T, SeriesError>
    where
        T: DeserializeOwned + Send + 'static,
    {
        let body = self.get(url).await?;
        let parsed = off_the_workers(move || serde_json::from_slice(&body)).await?;
        parsed.map_err(|error: serde_json::Error| self.unexpected(error))
    }

    /// Sends a request and reads its answer, with the source's budget, a limit
    /// on its size, and the errors the routes know.
    pub async fn send(&self, request: reqwest::RequestBuilder) -> Result<Vec<u8>, SeriesError> {
        let body = self.find(request).await?;
        body.ok_or_else(|| self.failed("HTTP 404"))
    }

    /// [`Context::send`] for a page that may not be there: `None` for a 404.
    pub async fn find(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<Option<Vec<u8>>, SeriesError> {
        let budget = match &*self.turn {
            Turn::AtOnce(budget) => {
                budget.user().map_err(|wait| self.limited(Some(wait)))?;
                budget
            }
            Turn::Paced(budget) => {
                budget.background().await;
                budget
            }
            Turn::Elsewhere => {
                return Err(SeriesError::Internal(format!(
                    "{} has no budget of its own here",
                    self.source.name
                )))
            }
        };
        let failed = |error: reqwest::Error| self.failed(error.without_url());
        let mut response = request.send().await.map_err(failed)?;
        let status = response.status();
        if status == StatusCode::TOO_MANY_REQUESTS {
            let retry_after = response
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.trim().parse().ok())
                .map(Duration::from_secs);
            return Err(self.limited(Some(budget.refused(retry_after))));
        }
        budget.answered();
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(self.failed(format!("HTTP {}", status.as_u16())));
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(failed)? {
            if body.len() + chunk.len() > MAX_BODY_BYTES {
                return Err(self.unexpected(format!("more than {MAX_BODY_BYTES} bytes")));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(Some(body))
    }

    /// The error for a request that brought nothing.
    pub fn failed(&self, why: impl std::fmt::Display) -> SeriesError {
        SeriesError::UpstreamRequest(format!("{} request failed: {why}", self.source.name))
    }

    /// The error for a reply that cannot be read. A reply without one usable
    /// row is one: an empty dataset would be kept for hours.
    pub fn unexpected(&self, why: impl std::fmt::Display) -> SeriesError {
        SeriesError::UpstreamData(format!(
            "{} returned unexpected data: {why}",
            self.source.name
        ))
    }

    fn limited(&self, retry_after: Option<Duration>) -> SeriesError {
        SeriesError::RateLimited {
            source_name: self.source.name.into(),
            retry_after,
        }
    }

    /// Another series, from its cache or its source. Only a series that names
    /// its `inputs` may read others, and only such as have none: two that wait
    /// for each other would wait for ever. The dataset is then as old and as
    /// stale as the oldest it was made of.
    pub fn series<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Series, SeriesError>> {
        Box::pin(async move {
            let row = self.service.find(id).await?;
            if !self.is_computed || !row.info.inputs.is_empty() {
                return Err(SeriesError::Internal(format!(
                    "only a computed series reads others, and `{id}` may not be one"
                )));
            }
            let series = self.service.read(row).await?;
            let mut inputs = self.inputs.lock();
            let fetched_at = series.fetched_at();
            inputs.fetched_at = Some(
                inputs
                    .fetched_at
                    .map_or(fetched_at, |at| at.min(fetched_at)),
            );
            inputs.stale |= series.is_stale();
            Ok(series)
        })
    }

    /// Daily closes of a market since `since` (ms), each at its day's start,
    /// with the running day last. They go through the exchange's adapter, so
    /// its limits are counted once.
    pub async fn closes(
        &self,
        exchange: &str,
        symbol: &str,
        params: Value,
        since: i64,
    ) -> Result<Vec<Point>, SeriesError> {
        let adapter = self.service.inner.registry.get(exchange);
        let adapter = adapter.ok_or_else(|| SeriesError::InvalidExchange(exchange.into()))?;
        let now = now_ms() as i64;
        let mut closes: Vec<Point> = Vec::new();
        let mut since = since;
        for _ in 0..MOST_PAGES {
            let mut page = adapter
                .fetch_ohlcv(FetchOhlcvParams {
                    symbol: symbol.into(),
                    timeframe: Some("1d".into()),
                    since: Some(since.max(0) as u64),
                    limit: Some(PAGE),
                    params: params.clone(),
                })
                .await?;
            page.sort_unstable_by_key(|candle| candle.0);
            let before = closes.last().map_or(i64::MIN, |last| last.0);
            let days = page.iter().map(|candle| (candle.0 as i64, candle.4));
            closes.extend(days.filter(|day| day.0 > before));
            let Some(last) = closes.last().filter(|last| last.0 > before) else {
                break;
            };
            since = last.0 + DAY;
            if since > now {
                break;
            }
        }
        Ok(closes)
    }
}

/// Runs what takes long, such as reading megabytes of JSON, where it holds up
/// nobody's realtime frames.
pub async fn off_the_workers<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, SeriesError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| SeriesError::Internal(error.to_string()))
}
