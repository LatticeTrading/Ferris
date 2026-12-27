//! `GET /v1/census`, `GET /v1/census/{exchange}/positions` and
//! `GET /v1/census/{exchange}/changes`, answered from memory.

use std::sync::Arc;

use axum::{
    extract::{
        rejection::{PathRejection, QueryRejection},
        Path, Query, State as Shared,
    },
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::{
    now,
    state::{
        Account, Change, Liquidation, MarginMode, Market, Position, Sides, State, Tally,
        VenueState, Weight, MIN_CHANGE,
    },
    Census, Inner,
};
use crate::{proxy_cache, recorder::DAY, sources};

const CLIENT_CACHE_CONTROL: &str = "public, max-age=30";
const MIN_NOTIONAL: f64 = 10_000.0;
const MAX_POSITIONS: usize = 5_000;
/// Without a market.
const POSITIONS: usize = 500;
const MAX_CHANGES: usize = 1_000;
const CHANGES: usize = 200;

const COLUMNS: [&str; 13] = [
    "market",
    "address",
    "accountId",
    "name",
    "accountValue",
    "pnl30d",
    "size",
    "entryPrice",
    "liquidationPrice",
    "liquidation",
    "leverage",
    "marginMode",
    "readAt",
];

#[derive(Debug, thiserror::Error)]
pub(super) enum RouteError {
    #[error("{0}")]
    Validation(String),
    #[error("Exchange '{0}' has no census")]
    InvalidExchange(String),
    #[error("'{0}' is switched off on this server")]
    SourceOff(String),
    #[error("{0}")]
    Off(&'static str),
}

impl IntoResponse for RouteError {
    fn into_response(self) -> Response {
        let (status, code) = match &self {
            Self::Validation(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
            Self::InvalidExchange(_) => (StatusCode::UNPROCESSABLE_ENTITY, "INVALID_EXCHANGE"),
            Self::SourceOff(_) => (StatusCode::SERVICE_UNAVAILABLE, "SOURCE_OFF"),
            Self::Off(_) => (StatusCode::SERVICE_UNAVAILABLE, "CENSUS_OFF"),
        };
        let body = Json(json!({"code": code, "message": self.to_string()}));
        (status, body).into_response()
    }
}

pub(super) fn valid<T, E: std::fmt::Display>(read: Result<T, E>) -> Result<T, RouteError> {
    read.map_err(|error| RouteError::Validation(error.to_string()))
}

pub(super) fn limit_of(
    limit: Option<usize>,
    default: usize,
    most: usize,
) -> Result<usize, RouteError> {
    let limit = limit.unwrap_or(default);
    if (1..=most).contains(&limit) {
        return Ok(limit);
    }
    Err(RouteError::Validation(format!(
        "`limit` must be 1 to {most}"
    )))
}

impl Inner {
    pub(super) fn serve<T>(
        &self,
        answer: impl FnOnce(&State) -> Result<T, RouteError>,
    ) -> Result<T, RouteError> {
        match self.state.read().as_ref() {
            Some(state) => answer(state),
            None if self.read.is_some() => Err(RouteError::Off(
                "The census file this server follows could not be read yet",
            )),
            None => Err(RouteError::Off("This server takes no census")),
        }
    }

    fn serve_venue<T>(
        &self,
        exchange: &str,
        answer: impl FnOnce(&VenueState) -> T,
    ) -> Result<T, RouteError> {
        self.serve(|state| match state.venues.get(exchange) {
            Some(venue) => Ok(answer(venue)),
            None if sources::is_off(exchange) => Err(RouteError::SourceOff(exchange.into())),
            None => Err(RouteError::InvalidExchange(exchange.into())),
        })
    }
}

fn cached(body: impl Serialize, stale: bool) -> Response {
    let cache = proxy_cache::cache_control(CLIENT_CACHE_CONTROL, stale);
    ([(header::CACHE_CONTROL, cache)], Json(body)).into_response()
}

fn cents(dollars: f64) -> f64 {
    (dollars * 100.0).round() / 100.0
}

/// What every answer about a venue begins with.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Head {
    exchange: String,
    source: String,
    source_url: String,
    fetched_at: Option<i64>,
    stale: bool,
}

impl Head {
    fn new(exchange: &str, venue: &VenueState, now: i64) -> Self {
        Self {
            exchange: exchange.into(),
            source: venue.source.clone(),
            source_url: venue.source_url.clone(),
            fetched_at: venue.fetched_at(),
            stale: venue.is_stale(now),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Coverage {
    long: Option<f64>,
    short: Option<f64>,
    mapped_long: Option<f64>,
    mapped_short: Option<f64>,
}

impl Coverage {
    fn new(tally: &Tally, market: &Market) -> Self {
        let one_side = market.open_interest;
        let (longs, shorts) = market.sides.unwrap_or((one_side, one_side));
        // Positions were read some minutes before the open interest: in a small
        // market they can add up to more than there is by now.
        let share = |part: f64, open_interest: f64| {
            let share = (part / open_interest).min(1.0);
            (open_interest > 0.0).then(|| (share * 10_000.0).round() / 10_000.0)
        };
        Self {
            long: share(tally.all.long, longs),
            short: share(tally.all.short, shorts),
            mapped_long: share(tally.mapped.long, longs),
            mapped_short: share(tally.mapped.short, shorts),
        }
    }
}

#[derive(Serialize)]
struct SideSums {
    long: f64,
    short: f64,
    wallets: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Lean {
    all: SideSums,
    in_profit30d: SideSums,
}

impl From<&Tally> for Lean {
    fn from(tally: &Tally) -> Self {
        let sums = |sides: Sides| SideSums {
            long: cents(sides.long),
            short: cents(sides.short),
            wallets: sides.count,
        };
        Self {
            all: sums(tally.all),
            in_profit30d: sums(tally.in_profit),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MarketRow {
    market: String,
    base: String,
    mark_price: f64,
    open_interest: f64,
    coverage: Coverage,
    lean: Lean,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VenueRow {
    #[serde(flatten)]
    head: Head,
    state: &'static str,
    /// With a position.
    wallets: usize,
    oldest_read_at: Option<i64>,
    lean: Lean,
    markets: Vec<MarketRow>,
}

impl VenueRow {
    fn new(exchange: &str, venue: &VenueState, now: i64) -> Self {
        let (tallies, all) = venue.tallies();
        let mut markets: Vec<_> = (venue.markets.iter())
            .filter_map(|(id, market)| {
                let tally = tallies.get(id.as_str()).copied().unwrap_or_default();
                // Delisted, and nobody has anything left.
                if market.open_interest <= 0.0 && tally.all.count == 0 {
                    return None;
                }
                Some(MarketRow {
                    market: id.clone(),
                    base: market.base.clone(),
                    mark_price: market.mark,
                    open_interest: cents(market.open_interest),
                    coverage: Coverage::new(&tally, market),
                    lean: Lean::from(&tally),
                })
            })
            .collect();
        markets.sort_by(|a, b| b.open_interest.total_cmp(&a.open_interest));
        Self {
            head: Head::new(exchange, venue, now),
            state: if venue.ready { "ready" } else { "filling" },
            wallets: all.all.count,
            oldest_read_at: venue.oldest_read_at(),
            lean: Lean::from(&all),
            markets,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Overview {
    venues: Vec<VenueRow>,
    hyperliquid_weight: Option<Weight>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NoQuery {}

async fn get_census(
    Shared(census): Shared<Arc<Inner>>,
    query: Result<Query<NoQuery>, QueryRejection>,
) -> Result<Response, RouteError> {
    let weight = census.path.is_some().then(|| census.weight());
    let overview = census.serve(|state| {
        valid(query)?;
        let venues = state.venues.iter();
        Ok(Overview {
            venues: venues
                .map(|(exchange, venue)| VenueRow::new(exchange, venue, now()))
                .collect(),
            hyperliquid_weight: weight.or(state.weight),
        })
    })?;
    let stale = overview.venues.iter().any(|venue| venue.head.stale);
    Ok(cached(overview, stale))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PositionsQuery {
    market: Option<String>,
    min_notional: Option<f64>,
    limit: Option<usize>,
}

/// A position in the order of [`COLUMNS`].
#[derive(Serialize)]
struct PositionRow(
    String,
    Option<String>,
    Option<i64>,
    Option<String>,
    Option<f64>,
    Option<f64>,
    f64,
    Option<f64>,
    Option<f64>,
    &'static str,
    Option<f64>,
    Option<MarginMode>,
    i64,
);

impl PositionRow {
    fn new(account: &Account, position: &Position, liquidation: Liquidation, read_at: i64) -> Self {
        let (price, liquidation) = match liquidation {
            Liquidation::Price(price) => (Some(price), "price"),
            Liquidation::None => (None, "none"),
            Liquidation::NotRead => (None, "notRead"),
        };
        Self(
            position.market.clone(),
            account.address.clone(),
            account.id,
            account.name.clone(),
            account.value.map(cents),
            account.pnl_30d.map(cents),
            position.size,
            position.entry_price,
            price,
            liquidation,
            position.leverage,
            position.margin_mode,
            read_at,
        )
    }
}

#[derive(Serialize)]
struct Rest {
    long: f64,
    short: f64,
    positions: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Positions {
    #[serde(flatten)]
    head: Head,
    market: Option<String>,
    tracked: bool,
    mark_price: Option<f64>,
    coverage: Option<Coverage>,
    columns: [&'static str; 13],
    positions: Vec<PositionRow>,
    rest: Rest,
}

impl Positions {
    fn new(
        exchange: &str,
        venue: &VenueState,
        wanted: Option<String>,
        min_notional: f64,
        limit: usize,
    ) -> Self {
        let market: Option<&Market> = wanted.as_ref().and_then(|id| venue.markets.get(id));
        let mut rows = Vec::new();
        let mut tally = Tally::default();
        let mut rest = Sides::default();
        for entry in venue.accounts.values() {
            let Some(reading) = &entry.reading else {
                continue;
            };
            for (place, position) in reading.positions.iter().enumerate() {
                if (wanted.as_ref()).is_some_and(|wanted| *wanted != position.market) {
                    continue;
                }
                let Some(value) = venue.value(position) else {
                    continue;
                };
                let liquidation = venue.liquidation(reading, place);
                tally.add(liquidation, value, false);
                if value.abs() >= min_notional {
                    rows.push((value, entry, reading, position, liquidation));
                } else {
                    rest.add(value);
                    rest.count += 1;
                }
            }
        }
        rows.sort_unstable_by(|a, b| {
            let by_value = b.0.abs().total_cmp(&a.0.abs());
            by_value.then_with(|| a.1.account.key.cmp(&b.1.account.key))
        });
        for (value, ..) in rows.drain(limit.min(rows.len())..) {
            rest.add(value);
            rest.count += 1;
        }
        Self {
            head: Head::new(exchange, venue, now()),
            tracked: wanted.is_none() || market.is_some(),
            mark_price: market.map(|market| market.mark),
            coverage: market.map(|market| Coverage::new(&tally, market)),
            market: wanted,
            columns: COLUMNS,
            positions: (rows.into_iter())
                .map(|(_, entry, reading, position, liquidation)| {
                    let read_at = venue.read_at(reading);
                    PositionRow::new(&entry.account, position, liquidation, read_at)
                })
                .collect(),
            rest: Rest {
                long: cents(rest.long),
                short: cents(rest.short),
                positions: rest.count,
            },
        }
    }
}

async fn get_positions(
    Shared(census): Shared<Arc<Inner>>,
    exchange: Result<Path<String>, PathRejection>,
    query: Result<Query<PositionsQuery>, QueryRejection>,
) -> Result<Response, RouteError> {
    // Whether there is a census at all comes before what is wrong with the query.
    census.serve(|_| Ok(()))?;
    let Path(exchange) = valid(exchange)?;
    let Query(query) = valid(query)?;
    let min_notional = query.min_notional.unwrap_or(MIN_NOTIONAL);
    if !min_notional.is_finite() || min_notional < 0.0 {
        return Err(RouteError::Validation(
            "`minNotional` must be a number of dollars, 0 or more".into(),
        ));
    }
    let default = match query.market {
        Some(_) => MAX_POSITIONS,
        None => POSITIONS,
    };
    let limit = limit_of(query.limit, default, MAX_POSITIONS)?;
    let body = census.serve_venue(&exchange, |venue| {
        Positions::new(&exchange, venue, query.market, min_notional, limit)
    })?;
    let stale = body.head.stale;
    Ok(cached(body, stale))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ChangesQuery {
    market: Option<String>,
    since: Option<i64>,
    min_notional: Option<f64>,
    limit: Option<usize>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ChangeRow {
    market: String,
    address: Option<String>,
    account_id: Option<i64>,
    name: Option<String>,
    pnl30d: Option<f64>,
    kind: &'static str,
    from: f64,
    to: f64,
    notional: f64,
    mark_price: f64,
    after: i64,
    before: i64,
}

impl ChangeRow {
    fn new(change: &Change, account: Option<&Account>) -> Self {
        Self {
            market: change.market.clone(),
            address: account.and_then(|account| account.address.clone()),
            account_id: account.and_then(|account| account.id),
            name: account.and_then(|account| account.name.clone()),
            pnl30d: account.and_then(|account| account.pnl_30d).map(cents),
            kind: change.kind(),
            from: change.from,
            to: change.to,
            notional: cents(change.notional()),
            mark_price: change.mark,
            after: change.after,
            before: change.before,
        }
    }
}

#[derive(Serialize)]
struct Changes {
    #[serde(flatten)]
    head: Head,
    changes: Vec<ChangeRow>,
}

async fn get_changes(
    Shared(census): Shared<Arc<Inner>>,
    exchange: Result<Path<String>, PathRejection>,
    query: Result<Query<ChangesQuery>, QueryRejection>,
) -> Result<Response, RouteError> {
    census.serve(|_| Ok(()))?;
    let Path(exchange) = valid(exchange)?;
    let Query(query) = valid(query)?;
    let min_notional = query.min_notional.unwrap_or(MIN_CHANGE);
    if !min_notional.is_finite() || min_notional < MIN_CHANGE {
        return Err(RouteError::Validation(format!(
            "`minNotional` must be {MIN_CHANGE} dollars or more: smaller changes are not kept"
        )));
    }
    let limit = limit_of(query.limit, CHANGES, MAX_CHANGES)?;
    let now = now();
    let since = query.since.unwrap_or(now - DAY);
    let body = census.serve_venue(&exchange, |venue| {
        let mut changes: Vec<_> = (venue.changes())
            .filter(|change| {
                change.before >= since
                    && change.notional() >= min_notional
                    && (query.market.as_ref()).is_none_or(|market| *market == change.market)
            })
            .collect();
        changes.sort_unstable_by(|a, b| {
            let newest = b.before.cmp(&a.before);
            newest.then_with(|| b.notional().total_cmp(&a.notional()))
        });
        changes.truncate(limit);
        let rows = changes.into_iter().map(|change| {
            let entry = venue.accounts.get(&change.key);
            ChangeRow::new(change, entry.map(|entry| &entry.account))
        });
        Changes {
            head: Head::new(&exchange, venue, now),
            changes: rows.collect(),
        }
    })?;
    let stale = body.head.stale;
    Ok(cached(body, stale))
}

/// Carries its own state, so it merges into the main router as is.
pub fn router(census: Census) -> Router {
    Router::new()
        .route("/v1/census", get(get_census))
        .route("/v1/census/:exchange/positions", get(get_positions))
        .route("/v1/census/:exchange/changes", get(get_changes))
        .with_state(census.inner)
}
