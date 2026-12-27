//! Options of Deribit, Bybit and Binance in one shape, and how volatile BTC
//! and ETH are expected to be against how volatile they were.
//!
//! - `GET /v1/options`: what each venue has options on;
//! - `GET /v1/options/{venue}/{underlying}`: a chain, summed up by expiry;
//! - `GET /v1/volatility/{coin}`: DVOL beside realised volatility, by day.
//!
//! Every venue has a file, with what it counts in and its documentation. All of
//! them end in [`chain`]: volatility in percent, prices in dollars per coin,
//! open interest and volume in coins, greeks per coin with gamma for a dollar,
//! vega for a point of volatility and theta for a day. [`math`] has the
//! formulas. No key is needed, and nothing is fetched unless somebody asks.

use std::{sync::Arc, time::Duration};

use axum::{
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;

use crate::{
    config::Config,
    proxy_cache::{Policy, RefreshError, Snapshot},
    sources,
};

mod binance;
mod bybit;
mod chain;
mod deribit;
mod math;
mod routes;
#[cfg(test)]
mod tests;
mod upstream;
mod volatility;

pub use routes::router;

use binance::Binance;
use bybit::Bybit;
use chain::{Chain, Underlying};
use deribit::Deribit;
use volatility::{Day, Volatility};

/// Quotes that are older mislead.
const CHAIN_MAX_STALE: Duration = Duration::from_secs(600);
const LIST_MAX_STALE: Duration = Duration::from_secs(48 * 3_600);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Venue {
    Deribit,
    Bybit,
    Binance,
}

impl Venue {
    pub const ALL: [Self; 3] = [Self::Deribit, Self::Bybit, Self::Binance];

    /// Also its name in `SOURCES_OFF`.
    pub fn id(self) -> &'static str {
        match self {
            Self::Deribit => "deribit",
            Self::Bybit => "bybit",
            Self::Binance => "binance",
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Deribit => "Deribit",
            Self::Bybit => "Bybit",
            Self::Binance => "Binance",
        }
    }

    fn site_url(self) -> &'static str {
        match self {
            Self::Deribit => "https://www.deribit.com",
            Self::Bybit => "https://www.bybit.com",
            Self::Binance => "https://www.binance.com",
        }
    }
}

#[derive(Debug, Clone)]
pub struct OptionsConfig {
    /// Root of Deribit's API; `/public/…` is appended.
    pub deribit_base_url: String,
    /// `/v5/…` is appended.
    pub bybit_base_url: String,
    /// `/eapi/v1/…` is appended.
    pub binance_base_url: String,
    pub ttl: Duration,
    /// Binance's open interest takes a request for each expiry.
    pub open_interest_ttl: Duration,
    /// What a venue has options on, and volatility by day.
    pub list_ttl: Duration,
    /// Wait after a failed refresh before the same thing is tried again.
    pub failure_backoff: Duration,
    pub request_timeout: Duration,
    /// How long an answer waits for a part it can do without. The part is read
    /// on behind it.
    pub patience: Duration,
    /// Venues the operator switched off (`SOURCES_OFF`).
    pub off: Vec<Venue>,
}

impl Default for OptionsConfig {
    fn default() -> Self {
        Self {
            deribit_base_url: "https://www.deribit.com/api/v2".into(),
            bybit_base_url: "https://api.bybit.com".into(),
            binance_base_url: "https://eapi.binance.com".into(),
            ttl: Duration::from_secs(30),
            open_interest_ttl: Duration::from_secs(300),
            list_ttl: Duration::from_secs(3_600),
            failure_backoff: Duration::from_secs(30),
            request_timeout: Duration::from_secs(20),
            // The app gives up after 15.
            patience: Duration::from_secs(5),
            off: Vec::new(),
        }
    }
}

impl OptionsConfig {
    /// Bybit's and Binance's addresses are those of the exchanges in `config`.
    pub fn from_env(config: &Config) -> Self {
        let mut options = Self {
            bybit_base_url: config.bybit_base_url.clone(),
            off: Venue::ALL
                .into_iter()
                .filter(|venue| sources::is_off(venue.id()))
                .collect(),
            ..Self::default()
        };
        // A gateway serves all of Binance; by itself options have a host of
        // their own.
        if config.binance_base_url != "https://fapi.binance.com" {
            options
                .binance_base_url
                .clone_from(&config.binance_base_url);
        }
        if let Ok(base_url) = std::env::var("DERIBIT_BASE_URL") {
            options.deribit_base_url = base_url.trim().into();
        }
        options
    }

    fn policy(&self, source: &'static str, ttl: Duration, max_stale: Duration) -> Policy {
        Policy {
            source,
            ttl,
            failure_backoff: self.failure_backoff,
            max_stale,
        }
    }

    fn chain_policy(&self, source: &'static str) -> Policy {
        self.policy(source, self.ttl, CHAIN_MAX_STALE)
    }

    fn list_policy(&self, source: &'static str) -> Policy {
        self.policy(source, self.list_ttl, LIST_MAX_STALE)
    }
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum OptionsError {
    #[error("{0}")]
    Validation(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0} is switched off on this server")]
    SourceOff(&'static str),
    #[error("{venue} is rate limiting requests")]
    RateLimited {
        venue: &'static str,
        retry_after: Option<Duration>,
    },
    #[error("{venue} request failed: {why}")]
    UpstreamRequest { venue: &'static str, why: String },
    #[error("{venue} request failed: HTTP {status}")]
    UpstreamStatus { venue: &'static str, status: u16 },
    #[error("{venue} returned unexpected data: {why}")]
    UpstreamData { venue: &'static str, why: String },
    #[error("{0}")]
    Internal(String),
}

impl RefreshError for OptionsError {
    fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::RateLimited { retry_after, .. } => *retry_after,
            _ => None,
        }
    }

    fn is_definitive(&self) -> bool {
        false
    }

    fn internal(message: String) -> Self {
        Self::Internal(message)
    }
}

impl IntoResponse for OptionsError {
    fn into_response(self) -> Response {
        let (status, code) = match &self {
            Self::Validation(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
            Self::NotFound(_) => (StatusCode::NOT_FOUND, "UNDERLYING_NOT_FOUND"),
            Self::SourceOff(_) => (StatusCode::SERVICE_UNAVAILABLE, "SOURCE_OFF"),
            Self::RateLimited { .. } => (StatusCode::SERVICE_UNAVAILABLE, "UPSTREAM_RATE_LIMITED"),
            Self::UpstreamRequest { .. } | Self::UpstreamStatus { .. } => {
                (StatusCode::BAD_GATEWAY, "UPSTREAM_REQUEST_FAILED")
            }
            Self::UpstreamData { .. } => (StatusCode::BAD_GATEWAY, "UPSTREAM_DATA_INVALID"),
            Self::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR"),
        };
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

/// A chain as it is served.
struct Answer {
    chain: Arc<Chain>,
    fetched_at: u64,
    stale: bool,
    /// When the open interest was counted. `None` if it could not be read.
    open_interest_at: Option<u64>,
}

/// BTC and ETH first, the others by name.
fn sort(underlyings: &mut [Underlying]) {
    underlyings.sort_by(|a, b| {
        let rank = |id: &str| {
            ["BTC", "ETH"]
                .iter()
                .position(|one| *one == id)
                .unwrap_or(2)
        };
        (rank(&a.id), &a.id).cmp(&(rank(&b.id), &b.id))
    });
}

struct Inner {
    off: Vec<Venue>,
    deribit: Arc<Deribit>,
    bybit: Arc<Bybit>,
    binance: Arc<Binance>,
    volatility: Arc<Volatility>,
}

#[derive(Clone)]
pub struct OptionsService {
    inner: Arc<Inner>,
}

impl OptionsService {
    pub fn new(config: OptionsConfig) -> Result<Self, OptionsError> {
        let deribit = Arc::new(Deribit::new(&config)?);
        Ok(Self {
            inner: Arc::new(Inner {
                volatility: Arc::new(Volatility::new(deribit.clone(), &config)),
                deribit,
                bybit: Arc::new(Bybit::new(&config)?),
                binance: Arc::new(Binance::new(&config)?),
                off: config.off,
            }),
        })
    }

    fn is_off(&self, venue: Venue) -> bool {
        self.inner.off.contains(&venue)
    }

    /// Of every venue that is not switched off.
    async fn lists(&self) -> Vec<(Venue, Result<Snapshot<Vec<Underlying>>, OptionsError>)> {
        let venues = Venue::ALL.into_iter().filter(|venue| !self.is_off(*venue));
        futures_util::future::join_all(venues.map(|venue| async move {
            let list = match venue {
                Venue::Deribit => self.inner.deribit.underlyings().await,
                Venue::Bybit => self.inner.bybit.underlyings().await,
                Venue::Binance => self.inner.binance.underlyings().await,
            };
            (venue, list)
        }))
        .await
    }

    /// `underlying` is an id from [`Self::lists`].
    async fn chain(&self, venue: Venue, underlying: &str) -> Result<Answer, OptionsError> {
        if self.is_off(venue) {
            let name = venue.name();
            return Err(OptionsError::NotFound(format!(
                "{name} is switched off on this server"
            )));
        }
        let answer = match venue {
            Venue::Deribit => self.inner.deribit.chain(underlying).await?,
            Venue::Bybit => self.inner.bybit.chain(underlying).await?,
            Venue::Binance => self.inner.binance.chain(underlying).await?,
        };
        answer.ok_or_else(|| {
            OptionsError::NotFound(format!("{} has no options on `{underlying}`", venue.name()))
        })
    }

    async fn volatility(&self, coin: &str) -> Result<Snapshot<Vec<Day>>, OptionsError> {
        if self.is_off(Venue::Deribit) {
            return Err(OptionsError::SourceOff(Venue::Deribit.name()));
        }
        let history = self.inner.volatility.history(coin).await?;
        history.ok_or_else(|| {
            OptionsError::NotFound(format!(
                "Deribit has no DVOL of `{coin}`, only of BTC and ETH"
            ))
        })
    }
}
