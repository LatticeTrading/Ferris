use axum::{
    extract::{
        rejection::{PathRejection, QueryRejection},
        Path, Query, State,
    },
    http::header,
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{Deserialize, Serialize};

use super::{
    chain::{Expiry, Underlying, COLUMNS},
    volatility::{Day, WINDOW_DAYS},
    OptionsError, OptionsService, Venue,
};
use crate::proxy_cache::{self, now_ms};

/// How long a browser may reuse a response without asking this server again.
const CHAIN_CACHE_CONTROL: &str = "public, max-age=15";
const LIST_CACHE_CONTROL: &str = "public, max-age=300";
const MAX_DAYS: usize = 3_650;

fn cacheable(body: impl Serialize, fresh: &'static str, stale: bool) -> Response {
    let mut response = Json(body).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        proxy_cache::cache_control(fresh, stale),
    );
    response
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NoQuery {}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ListResponse<'a> {
    fetched_at: u64,
    stale: bool,
    venues: Vec<VenueEntry<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VenueEntry<'a> {
    venue: &'static str,
    name: &'static str,
    source_url: &'static str,
    /// `None` if the list could not be read.
    underlyings: Option<&'a [Underlying]>,
}

async fn get_list(
    State(service): State<OptionsService>,
    query: Result<Query<NoQuery>, QueryRejection>,
) -> Result<Response, OptionsError> {
    query.map_err(|error| OptionsError::Validation(error.body_text()))?;
    let lists = service.lists().await;
    let read = || lists.iter().filter_map(|(_, list)| list.as_ref().ok());
    if read().next().is_none() {
        if let Some((_, Err(error))) = lists.into_iter().next() {
            return Err(error);
        }
        // Every venue is switched off.
        let body = ListResponse {
            fetched_at: now_ms(),
            stale: false,
            venues: Vec::new(),
        };
        return Ok(cacheable(body, LIST_CACHE_CONTROL, false));
    }
    let stale = read().any(|list| list.stale);
    let is_whole = lists.iter().all(|(_, list)| list.is_ok());
    let body = ListResponse {
        fetched_at: read().map(|list| list.fetched_at).min().unwrap_or(0),
        stale,
        venues: lists
            .iter()
            .map(|(venue, list)| VenueEntry {
                venue: venue.id(),
                name: venue.name(),
                source_url: venue.site_url(),
                underlyings: list.as_ref().ok().map(|list| &list.data[..]),
            })
            .collect(),
    };
    Ok(cacheable(body, LIST_CACHE_CONTROL, stale || !is_whole))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChainQuery {
    contracts: Option<bool>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ChainResponse<'a, R> {
    source: &'static str,
    source_url: &'static str,
    fetched_at: u64,
    stale: bool,
    venue: &'static str,
    underlying: &'a str,
    coin: &'a str,
    settle: &'a str,
    quote: &'a str,
    index_price: Option<f64>,
    open_interest_at: Option<u64>,
    expiries: &'a [Expiry],
    #[serde(skip_serializing_if = "Option::is_none")]
    columns: Option<&'static [&'static str]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    contracts: Option<Vec<R>>,
}

async fn get_chain(
    State(service): State<OptionsService>,
    path: Result<Path<(String, String)>, PathRejection>,
    query: Result<Query<ChainQuery>, QueryRejection>,
) -> Result<Response, OptionsError> {
    let Path((venue, underlying)) =
        path.map_err(|error| OptionsError::Validation(error.body_text()))?;
    let Query(query) = query.map_err(|error| OptionsError::Validation(error.body_text()))?;
    let venue = Venue::ALL
        .into_iter()
        .find(|one| one.id() == venue)
        .ok_or_else(|| {
            OptionsError::Validation(format!(
                "`{venue}` is no venue of options: deribit, bybit or binance"
            ))
        })?;
    let answer = service.chain(venue, &underlying).await?;
    let chain = &*answer.chain;
    // What was read a moment ago may have expired since.
    let now = now_ms();
    let expiries = &chain.expiries[chain.expiries.partition_point(|one| one.expiry <= now)..];
    let contracts = &chain.contracts[chain.contracts.partition_point(|one| one.expiry <= now)..];
    let with_contracts = query.contracts.unwrap_or(true);
    let body = ChainResponse {
        source: venue.name(),
        source_url: venue.site_url(),
        fetched_at: answer.fetched_at,
        stale: answer.stale,
        venue: venue.id(),
        underlying: &chain.underlying.id,
        coin: &chain.underlying.coin,
        settle: &chain.underlying.settle,
        quote: &chain.underlying.quote,
        index_price: chain.index_price,
        open_interest_at: answer.open_interest_at,
        expiries,
        columns: with_contracts.then_some(&COLUMNS[..]),
        contracts: with_contracts.then(|| contracts.iter().map(|one| one.row()).collect()),
    };
    Ok(cacheable(body, CHAIN_CACHE_CONTROL, answer.stale))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct VolatilityQuery {
    /// Newest days to return. Absent returns all.
    days: Option<usize>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VolatilityResponse<'a> {
    source: &'static str,
    source_url: &'static str,
    fetched_at: u64,
    stale: bool,
    coin: &'a str,
    realized_window_days: usize,
    columns: [&'static str; 3],
    history: &'a [Day],
}

async fn get_volatility(
    State(service): State<OptionsService>,
    coin: Result<Path<String>, PathRejection>,
    query: Result<Query<VolatilityQuery>, QueryRejection>,
) -> Result<Response, OptionsError> {
    let Path(coin) = coin.map_err(|error| OptionsError::Validation(error.body_text()))?;
    let Query(query) = query.map_err(|error| OptionsError::Validation(error.body_text()))?;
    if query
        .days
        .is_some_and(|days| !(1..=MAX_DAYS).contains(&days))
    {
        return Err(OptionsError::Validation(format!(
            "`days` has to be from 1 to {MAX_DAYS}"
        )));
    }
    let coin = coin.to_ascii_uppercase();
    let history = service.volatility(&coin).await?;
    let days = &history.data[..];
    let left_out = query
        .days
        .map_or(0, |count| days.len().saturating_sub(count));
    let body = VolatilityResponse {
        source: Venue::Deribit.name(),
        source_url: Venue::Deribit.site_url(),
        fetched_at: history.fetched_at,
        stale: history.stale,
        coin: &coin,
        realized_window_days: WINDOW_DAYS,
        columns: ["time", "dvol", "realized"],
        history: &days[left_out..],
    };
    Ok(cacheable(body, LIST_CACHE_CONTROL, history.stale))
}

/// Routes carry their own state, so they merge into the main router as is.
pub fn router(service: OptionsService) -> Router {
    Router::new()
        .route("/v1/options", get(get_list))
        .route("/v1/options/:venue/:underlying", get(get_chain))
        .route("/v1/volatility/:coin", get(get_volatility))
        .with_state(service)
}
