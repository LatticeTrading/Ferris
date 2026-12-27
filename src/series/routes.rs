//! `GET /v1/series`, `/v1/series/{id}` and `/v1/series/latest`.

use std::{collections::BTreeMap, future::Future, sync::Arc, time::Duration};

use axum::{
    extract::{rejection::QueryRejection, Path, Query, State},
    http::header,
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    catalog::{Credits, Row},
    types::{Fact, Part, Point, SeriesError, SeriesInfo, Shape, Step, Unit},
    Series, SeriesService,
};
use crate::{
    coins,
    exchanges::{registry::ExchangeRegistry, traits::ExchangeError},
    proxy_cache::cache_control,
    recorder::{Recorder, DAY},
};

const DEFAULT_LIMIT: usize = 500;
const MAX_LIMIT: usize = 1_000;
const MAX_LATEST: usize = 40;
const MAX_AGO: usize = 5;
const MAX_AGO_DAYS: u32 = 3_650;
/// The longest a search waits for a source's own list.
const SEARCH_PATIENCE: Duration = Duration::from_secs(5);
const CLIENT_CACHE_CONTROL: &str = "public, max-age=60";

type Query_<T> = Result<Query<T>, QueryRejection>;

fn parsed<T>(query: Query_<T>) -> Result<T, SeriesError> {
    query
        .map(|Query(query)| query)
        .map_err(|error| SeriesError::Validation(error.body_text()))
}

fn cacheable(body: impl Serialize, stale: bool) -> Response {
    let mut response = Json(body).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        cache_control(CLIENT_CACHE_CONTROL, stale),
    );
    response
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CatalogQuery {
    search: Option<String>,
    market_id: Option<String>,
    asset: Option<String>,
    group: Option<String>,
    limit: Option<usize>,
}

#[derive(Serialize)]
struct CatalogReply<'a> {
    total: usize,
    asset: Option<&'a str>,
    series: Vec<RowReply<'a>>,
}

#[derive(Serialize)]
struct RowReply<'a> {
    id: &'a str,
    pattern: Option<&'a str>,
    name: &'a str,
    group: &'a str,
    asset: Option<&'a str>,
    unit: Unit,
    step: Step,
    shape: Shape,
    baseline: Option<f64>,
    source: SourceReply,
    note: Option<&'a str>,
}

#[derive(Serialize)]
struct SourceReply {
    id: &'static str,
    name: String,
    url: &'static str,
}

impl<'a> RowReply<'a> {
    fn of(row: &'a Row) -> Self {
        let info = &row.info;
        Self {
            id: &info.id,
            pattern: info.pattern.as_deref(),
            name: &info.name,
            group: info.group,
            asset: info.asset.as_deref(),
            unit: info.unit,
            step: info.step,
            shape: info.shape,
            baseline: info.baseline,
            source: SourceReply {
                id: row.credits.id(),
                name: row.credits.name(),
                url: row.credits.url(),
            },
            note: info.note.as_deref(),
        }
    }
}

/// Whether every word is in the name, the id or the group.
fn has_words(info: &SeriesInfo, words: &[&str]) -> bool {
    let (name, group) = (info.name.to_lowercase(), info.group.to_lowercase());
    words.iter().all(|word| {
        [&name, &info.id, &group]
            .iter()
            .any(|text| text.contains(word))
    })
}

/// The coin a market is of, in lower case.
pub(crate) async fn coin_of(
    recorder: &Recorder,
    registry: &ExchangeRegistry,
    market_id: &str,
) -> Result<String, SeriesError> {
    // The recorder knows it better: it compares prices.
    if let Some(market) = recorder.market(market_id) {
        return Ok(market.coin.to_lowercase());
    }
    let market = registry.market(market_id).await;
    let market = market.map_err(|error| match error {
        ExchangeError::BadSymbol(message) => SeriesError::Validation(message),
        error => error.into(),
    })?;
    let market = market.ok_or_else(|| {
        let ids: Vec<Value> = serde_json::from_str(market_id).unwrap_or_default();
        let exchange = ids.first().and_then(Value::as_str).unwrap_or_default();
        SeriesError::InvalidExchange(exchange.into())
    })?;
    let native_id = market.identity.as_ref().map(|ids| &ids.exchange_market_id);
    let native_id = native_id.map_or("", String::as_str);
    let coin = coins::of(
        &market.exchange,
        native_id,
        &market.base,
        market.asset_class,
    );
    Ok(coin.coin.to_lowercase())
}

impl SeriesService {
    async fn list(&self, query: CatalogQuery) -> Result<Response, SeriesError> {
        let limit = query.limit.unwrap_or(DEFAULT_LIMIT);
        if !(1..=MAX_LIMIT).contains(&limit) {
            return Err(SeriesError::Validation(format!(
                "`limit` must be 1 to {MAX_LIMIT}"
            )));
        }
        let catalog = self.catalog();
        let is_known =
            |coin: &String| catalog.has_asset(coin) || coins::entry(&coin.to_uppercase()).is_some();
        let asked = query.market_id.is_some() || query.asset.is_some();
        let asset = match (&query.market_id, &query.asset) {
            (Some(market_id), _) => {
                let inner = &self.inner;
                Some(coin_of(&inner.recorder, &inner.registry, market_id).await?)
            }
            (None, Some(symbol)) => coins::typed(symbol).map(|coin| coin.to_lowercase()),
            (None, None) => None,
        }
        .filter(is_known);
        let search = query.search.unwrap_or_default().to_lowercase();
        let words: Vec<&str> = search.split_whitespace().collect();
        let in_group = |info: &SeriesInfo| {
            let group = query.group.as_deref();
            group.is_none_or(|group| info.group.eq_ignore_ascii_case(group.trim()))
        };

        let mut rows: Vec<_> = {
            let blank = self.inner.blank.lock();
            let rows = catalog.rows.iter().filter(|row| {
                let info = &row.info;
                (!asked || (asset.is_some() && info.asset == asset))
                    && in_group(info)
                    && has_words(info, &words)
                    && !blank.contains(&info.id)
            });
            rows.cloned().collect()
        };
        // Who types a coin's ticker means that coin first.
        rows.sort_by_key(|row| {
            !words
                .iter()
                .any(|word| row.info.asset.as_deref() == Some(word))
        });
        if !words.is_empty() && !asked {
            let found = self.search(&words).await;
            rows.extend(found.into_iter().filter(|row| in_group(&row.info)));
        }
        let body = CatalogReply {
            total: rows.len(),
            asset: asset.as_deref(),
            series: rows
                .iter()
                .take(limit)
                .map(|row| RowReply::of(row))
                .collect(),
        };
        Ok(cacheable(body, false))
    }

    /// What is reached only by a search. A source that does not answer takes
    /// nothing from the others.
    async fn search(&self, words: &[&str]) -> Vec<Arc<Row>> {
        let searches = self.providers().map(|(provider, registered)| async move {
            let found = registered.provider.search(words);
            let found = match tokio::time::timeout(SEARCH_PATIENCE, found).await {
                Ok(Ok(found)) => found,
                Ok(Err(error)) => {
                    tracing::warn!(%error, "no search at {}", registered.source.name);
                    Vec::new()
                }
                Err(_) => Vec::new(),
            };
            let rows = found.into_iter().map(move |info| {
                Arc::new(Row {
                    info,
                    provider,
                    credits: Credits::of(registered.source),
                })
            });
            rows.collect::<Vec<_>>()
        });
        join_all(searches).await.into_iter().flatten().collect()
    }

    /// One series, for a viewer: not for ever.
    async fn view(&self, id: &str) -> Result<Series, SeriesError> {
        let read = async { self.read(self.find(id).await?).await };
        within(self.inner.config.patience, id, read).await
    }
}

async fn within<T>(
    patience: Duration,
    id: &str,
    read: impl Future<Output = Result<T, SeriesError>>,
) -> Result<T, SeriesError> {
    let answer = tokio::time::timeout(patience, read).await;
    answer.unwrap_or_else(|_| {
        tracing::warn!(id, "a series is still loading");
        Err(SeriesError::Loading(id.into()))
    })
}

async fn get_catalog(
    State(service): State<SeriesService>,
    query: Query_<CatalogQuery>,
) -> Result<Response, SeriesError> {
    service.list(parsed(query)?).await
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryQuery {
    /// ms, inclusive.
    since: Option<i64>,
}

/// Who a reply is credited to.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Credited<'a> {
    source: &'static str,
    source_name: String,
    source_url: &'a str,
    credit: String,
    fetched_at: u64,
}

impl<'a> Credited<'a> {
    fn of(series: &'a Series) -> Self {
        let credits = &series.row.credits;
        Self {
            source: credits.id(),
            source_name: credits.name(),
            source_url: series.points().url.as_deref().unwrap_or(credits.url()),
            credit: credits.credit(),
            fetched_at: series.fetched_at(),
        }
    }
}

#[derive(Serialize)]
struct HistoryReply<'a> {
    #[serde(flatten)]
    credited: Credited<'a>,
    stale: bool,
    id: &'a str,
    name: &'a str,
    asset: Option<&'a str>,
    unit: Unit,
    step: Step,
    shape: Shape,
    baseline: Option<f64>,
    note: Option<&'a str>,
    partial: bool,
    /// Points before `since` cut them.
    total: usize,
    history: &'a [Point],
    parts: &'a [Part],
    facts: &'a [Fact],
}

async fn get_series(
    State(service): State<SeriesService>,
    Path(id): Path<String>,
    query: Query_<HistoryQuery>,
) -> Result<Response, SeriesError> {
    let since = parsed(query)?.since.unwrap_or(i64::MIN);
    let series = service.view(&id).await?;
    let (info, points) = (series.info(), series.points());
    let history = series.history();
    let from = history.partition_point(|point| point.0 < since);
    let stale = series.is_stale();
    let body = HistoryReply {
        credited: Credited::of(&series),
        stale,
        id: &info.id,
        name: series.name(),
        asset: info.asset.as_deref(),
        unit: info.unit,
        step: info.step,
        shape: info.shape,
        baseline: info.baseline,
        note: info.note.as_deref(),
        partial: points.partial,
        total: history.len(),
        history: &history[from..],
        parts: &points.parts,
        facts: &points.facts,
    };
    Ok(cacheable(body, stale))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct LatestQuery {
    ids: String,
    ago: Option<String>,
}

#[derive(Serialize)]
struct LatestReply<'a> {
    series: Vec<Latest<'a>>,
}

#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
struct Latest<'a> {
    id: &'a str,
    name: Option<&'a str>,
    unit: Option<Unit>,
    time: Option<i64>,
    value: Option<f64>,
    text: Option<&'a str>,
    previous: Option<Point>,
    ago: BTreeMap<u32, Option<Point>>,
    source: Option<&'static str>,
    source_name: Option<String>,
    source_url: Option<&'a str>,
    credit: Option<String>,
    fetched_at: Option<u64>,
    stale: bool,
    error: Option<&'static str>,
}

impl<'a> Latest<'a> {
    fn of(series: &'a Series, ago: &[u32]) -> Self {
        let history = series.history();
        let last = history.last().copied();
        let credited = Credited::of(series);
        // The last one at or before so many days before the newest.
        let before = |days: u32| {
            let at = last?.0 - i64::from(days) * DAY;
            let known = history.partition_point(|point| point.0 <= at);
            known.checked_sub(1).map(|known| history[known])
        };
        Self {
            id: &series.info().id,
            name: Some(series.name()),
            unit: Some(series.info().unit),
            time: last.map(|point| point.0),
            value: last.map(|point| point.1),
            text: series.points().text.as_deref(),
            previous: history.iter().rev().nth(1).copied(),
            ago: ago.iter().map(|days| (*days, before(*days))).collect(),
            source: Some(credited.source),
            source_name: Some(credited.source_name),
            source_url: Some(credited.source_url),
            credit: Some(credited.credit),
            fetched_at: Some(credited.fetched_at),
            stale: series.is_stale(),
            error: None,
        }
    }
}

fn listed(text: &str) -> Vec<&str> {
    let items = text.split(',').map(str::trim);
    items.filter(|item| !item.is_empty()).collect()
}

async fn get_latest(
    State(service): State<SeriesService>,
    query: Query_<LatestQuery>,
) -> Result<Response, SeriesError> {
    let query = parsed(query)?;
    let ids = listed(&query.ids);
    if !(1..=MAX_LATEST).contains(&ids.len()) {
        return Err(SeriesError::Validation(format!(
            "`ids` must name 1 to {MAX_LATEST} series"
        )));
    }
    let ago: Option<Vec<u32>> = listed(query.ago.as_deref().unwrap_or_default())
        .into_iter()
        .map(|days| days.parse().ok())
        .map(|days| days.filter(|days| (1..=MAX_AGO_DAYS).contains(days)))
        .collect();
    let ago = ago.filter(|ago| ago.len() <= MAX_AGO).ok_or_else(|| {
        SeriesError::Validation(format!(
            "`ago` takes up to {MAX_AGO} numbers of days from 1 to {MAX_AGO_DAYS}"
        ))
    })?;
    let read = join_all(ids.iter().map(|id| service.view(id))).await;
    let rows = ids.iter().zip(&read).map(|(id, series)| match series {
        Ok(series) => Latest::of(series, &ago),
        Err(error) => Latest {
            id,
            error: Some(error.status().1),
            ..Latest::default()
        },
    });
    let stale = read.iter().any(|series| match series {
        Ok(series) => series.is_stale(),
        Err(error) => !matches!(error, SeriesError::NotFound(_)),
    });
    let series = rows.collect();
    Ok(cacheable(LatestReply { series }, stale))
}

/// Routes carry their own state, so they merge into the main router as is.
pub fn router(service: SeriesService) -> Router {
    Router::new()
        .route("/v1/series", get(get_catalog))
        .route("/v1/series/latest", get(get_latest))
        .route("/v1/series/:id", get(get_series))
        .with_state(service)
}
