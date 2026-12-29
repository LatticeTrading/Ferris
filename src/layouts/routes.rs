//! The five routes. Every write runs to its end when the caller has gone, so
//! that what is held in memory always hears of it.

use std::{future::Future, time::Instant};

use axum::{
    body::Bytes,
    extract::{
        rejection::{BytesRejection, PathRejection, QueryRejection},
        DefaultBodyLimit, Path, Query, State,
    },
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use rusqlite::Transaction;
use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue};

use super::{
    asker::Asker,
    document,
    error::LayoutError,
    kept::{Opened, LIST_POLICY},
    names::{one_line, wanted},
    secret,
    store::{self, Listing, Order, Removal, Summary},
    Layouts,
};
use crate::proxy_cache::{self, now_ms};

/// The layout, and room for its name and the rest, written as escapes even.
const MAX_BODY_BYTES: usize = document::MAX_BYTES + 16 * 1024;
/// A removal has to show soon, also behind a browser's cache.
const CLIENT_CACHE_CONTROL: &str = "public, max-age=5";
const NO_STORE: (header::HeaderName, &str) = (header::CACHE_CONTROL, "no-store");
const DEFAULT_LIMIT: u32 = 24;
const MAX_LIMIT: u32 = 50;
const MAX_SEARCH: usize = 100;

pub fn router(layouts: Layouts) -> Router {
    Router::new()
        .route("/v1/layouts", get(get_layouts).post(post_layout))
        .route("/v1/layouts/:id", get(get_layout).delete(delete_layout))
        .route("/v1/layouts/:id/use", post(post_use))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(layouts)
}

/// Goes on when the caller has hung up.
async fn to_its_end<T: Send + 'static>(
    work: impl Future<Output = Result<T, LayoutError>> + Send + 'static,
) -> Result<T, LayoutError> {
    let ended = tokio::spawn(work).await;
    ended.map_err(|error| LayoutError::Internal(error.to_string()))?
}

fn name_of(id: Result<Path<String>, PathRejection>) -> Result<String, LayoutError> {
    let id = id.map_err(|_| LayoutError::NotFound)?;
    wanted(&id).ok_or(LayoutError::NotFound)
}

#[derive(Serialize)]
struct Shared<'a> {
    #[serde(flatten)]
    summary: &'a Summary,
    key: &'a str,
}

async fn post_layout(
    State(layouts): State<Layouts>,
    who: Asker,
    body: Result<Bytes, BytesRejection>,
) -> Result<Response, LayoutError> {
    layouts.store().await?;
    let body = body.map_err(|error| match error.status() {
        StatusCode::PAYLOAD_TOO_LARGE => LayoutError::TooLarge,
        _ => LayoutError::Validation(error.body_text()),
    })?;
    let document = tokio::task::spawn_blocking(move || document::read(&body, now_ms() as i64))
        .await
        .map_err(|error| LayoutError::Internal(error.to_string()))??;
    // What was refused counts nothing.
    layouts.inner.limits.claim(who, Instant::now())?;
    let key = secret::new_key();
    let hash = secret::hash(&key);
    let summary = to_its_end(async move {
        let share = move |db: &Transaction| store::share(db, &document, &hash, now_ms() as i64);
        let summary = layouts.store().await?.write(share).await?;
        if summary.public {
            layouts.inner.lists.clear();
        }
        Ok(summary)
    })
    .await?;
    let body = Json(Shared {
        summary: &summary,
        key: &key,
    });
    Ok((StatusCode::CREATED, [NO_STORE], body).into_response())
}

#[derive(Serialize)]
struct Whole<'a> {
    #[serde(flatten)]
    summary: &'a Summary,
    layout: &'a RawValue,
}

async fn open(layouts: &Layouts, name: String) -> Result<Opened, LayoutError> {
    let held = &layouts.inner.opened;
    let store = layouts.store().await?;
    if let Some(opened) = held.get(&name) {
        return Ok(opened);
    }
    let changes = held.changes();
    let read = store.read(move |db| store::open(db, &name)).await?;
    Ok(held.keep(read.ok_or(LayoutError::NotFound)?, changes))
}

async fn get_layout(
    State(layouts): State<Layouts>,
    id: Result<Path<String>, PathRejection>,
) -> Result<Response, LayoutError> {
    let opened = open(&layouts, name_of(id)?).await?;
    let body = Json(Whole {
        summary: &opened.summary,
        layout: &opened.layout,
    });
    Ok(([(header::CACHE_CONTROL, CLIENT_CACHE_CONTROL)], body).into_response())
}

async fn post_use(
    State(layouts): State<Layouts>,
    who: Asker,
    id: Result<Path<String>, PathRejection>,
) -> Result<Response, LayoutError> {
    let name = name_of(id)?;
    let used = to_its_end(async move {
        let count = move |db: &Transaction| store::count_use(db, &name, &who, now_ms() as i64);
        let used = layouts.store().await?.write(count).await?;
        let used = used.ok_or(LayoutError::NotFound)?;
        layouts.inner.opened.used(used.id, used.uses);
        Ok(used)
    })
    .await?;
    let body = Json(json!({"code": used.code, "uses": used.uses}));
    Ok(([NO_STORE], body).into_response())
}

/// The key in `Authorization: Bearer <key>`.
fn bearer(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, key) = value.trim().split_once(' ')?;
    scheme.eq_ignore_ascii_case("bearer").then(|| key.trim())
}

async fn delete_layout(
    State(layouts): State<Layouts>,
    id: Result<Path<String>, PathRejection>,
    headers: HeaderMap,
) -> Result<Response, LayoutError> {
    let name = name_of(id)?;
    // No key is a wrong one, but a layout that isn't there comes first.
    let key = secret::hash(bearer(&headers).unwrap_or_default());
    to_its_end(async move {
        let admin = layouts.inner.admin_key;
        let remove =
            move |db: &Transaction| store::remove(db, &name, &key, admin.as_ref(), now_ms() as i64);
        match layouts.store().await?.write(remove).await? {
            Removal::NotFound => Err(LayoutError::NotFound),
            Removal::WrongKey => Err(LayoutError::WrongKey),
            Removal::Done { id, code } => {
                layouts.inner.opened.removed(id);
                layouts.inner.lists.clear();
                tracing::info!(code, "a shared layout was removed");
                Ok(())
            }
        }
    })
    .await?;
    Ok((StatusCode::NO_CONTENT, [NO_STORE]).into_response())
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Sort {
    #[default]
    Popular,
    New,
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Period {
    Day,
    Week,
    Month,
    #[default]
    All,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListQuery {
    #[serde(default)]
    sort: Sort,
    #[serde(default)]
    period: Period,
    #[serde(default)]
    q: String,
    #[serde(default)]
    offset: u32,
    limit: Option<u32>,
}

impl ListQuery {
    fn listing(self) -> Result<Listing, LayoutError> {
        let limit = self.limit.unwrap_or(DEFAULT_LIMIT);
        if !(1..=MAX_LIMIT).contains(&limit) {
            let message = format!("`limit` must be 1 to {MAX_LIMIT}");
            return Err(LayoutError::Validation(message));
        }
        let searched = one_line(&self.q).to_lowercase();
        if searched.chars().count() > MAX_SEARCH {
            let message = format!("`q` may have {MAX_SEARCH} characters at most");
            return Err(LayoutError::Validation(message));
        }
        let mut words: Vec<_> = searched.split_whitespace().map(String::from).collect();
        words.sort_unstable();
        words.dedup();
        Ok(Listing {
            order: match (self.sort, self.period) {
                (Sort::New, _) => Order::New,
                (Sort::Popular, Period::All) => Order::Popular,
                (Sort::Popular, Period::Day) => Order::PopularOfDay,
                (Sort::Popular, Period::Week) => Order::PopularOfWeek,
                (Sort::Popular, Period::Month) => Order::PopularOfMonth,
            },
            words,
            offset: self.offset,
            limit,
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ListResponse {
    layouts: Vec<Summary>,
    total: i64,
    sort: &'static str,
    /// `None` with the newest first.
    period: Option<&'static str>,
    fetched_at: u64,
}

async fn list(layouts: Layouts, listing: Listing) -> Result<Bytes, LayoutError> {
    let (sort, period) = match listing.order {
        Order::New => ("new", None),
        Order::Popular => ("popular", Some("all")),
        Order::PopularOfDay => ("popular", Some("day")),
        Order::PopularOfWeek => ("popular", Some("week")),
        Order::PopularOfMonth => ("popular", Some("month")),
    };
    let store = layouts.store().await?;
    let page = store.read(move |db| store::list(db, &listing)).await?;
    let response = ListResponse {
        layouts: page.layouts,
        total: page.total,
        sort,
        period,
        fetched_at: now_ms(),
    };
    let body = serde_json::to_vec(&response);
    body.map(Bytes::from)
        .map_err(|error| LayoutError::Internal(error.to_string()))
}

async fn get_layouts(
    State(layouts): State<Layouts>,
    query: Result<Query<ListQuery>, QueryRejection>,
) -> Result<Response, LayoutError> {
    layouts.store().await?;
    let Query(query) = query.map_err(|error| LayoutError::Validation(error.body_text()))?;
    let listing = query.listing()?;
    let slot = layouts.inner.lists.slot(&listing);
    let refresh = || list(layouts.clone(), listing);
    let downloads = &layouts.inner.list_reads;
    let page = proxy_cache::read(&slot, downloads, LIST_POLICY, "a list", refresh).await?;
    let cache = proxy_cache::cache_control(CLIENT_CACHE_CONTROL, page.stale);
    let json = HeaderValue::from_static("application/json");
    let headers = [(header::CONTENT_TYPE, json), (header::CACHE_CONTROL, cache)];
    Ok((headers, Bytes::clone(&page.data)).into_response())
}
