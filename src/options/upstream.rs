//! Asking a venue, and what the three have in common.

use std::{
    collections::HashMap,
    future::Future,
    sync::Arc,
    time::{Duration, Instant},
};

use axum::http::{header, StatusCode};
use parking_lot::Mutex;
use serde::{
    de::{self, DeserializeOwned, Visitor},
    Deserialize, Deserializer,
};

use super::{OptionsConfig, OptionsError};
use crate::proxy_cache::{self, Snapshot};

/// Deribit's USDC options are 1.6 MB, the most of all replies.
const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
/// How long nobody asks after a refusal that names no time.
const REFUSED_PAUSE: Duration = Duration::from_secs(60);
/// How long an address is shut out at the least after a 403: Bybit's ban.
const BANNED_PAUSE: Duration = Duration::from_secs(600);
/// How soon a list is read again for a name it did not have.
const LIST_AGAIN: Duration = Duration::from_secs(300);

pub(super) type Slot<T> = proxy_cache::Slot<T, OptionsError>;

pub(super) struct Upstream {
    /// For messages.
    venue: &'static str,
    client: reqwest::Client,
    patience: Duration,
    base_url: String,
    /// The venue refuses until then. Binance bans an address that goes on, and
    /// the exchange itself is read from the same one.
    refused_until: Mutex<Option<Instant>>,
}

impl Upstream {
    pub fn new(
        venue: &'static str,
        base_url: &str,
        config: &OptionsConfig,
    ) -> Result<Self, OptionsError> {
        reqwest::Url::parse(base_url).map_err(|error| {
            OptionsError::Internal(format!("the address of {venue} is not valid: {error}"))
        })?;
        let client = reqwest::Client::builder()
            .user_agent("ferris-market-data-backend/options")
            .timeout(config.request_timeout)
            .build()
            .map_err(|error| OptionsError::Internal(error.to_string()))?;
        Ok(Self {
            venue,
            client,
            patience: config.patience,
            base_url: base_url.trim_end_matches('/').into(),
            refused_until: Mutex::default(),
        })
    }

    pub fn unexpected(&self, why: impl std::fmt::Display) -> OptionsError {
        OptionsError::UpstreamData {
            venue: self.venue,
            why: why.to_string(),
        }
    }

    /// The venue counts too many requests. One that was under way does not
    /// shorten what an earlier refusal asked for.
    pub fn refused(&self, retry_after: Option<Duration>) -> OptionsError {
        let now = Instant::now();
        let until = now + retry_after.unwrap_or(REFUSED_PAUSE);
        let mut refused_until = self.refused_until.lock();
        let until = refused_until.map_or(until, |earlier| earlier.max(until));
        *refused_until = Some(until);
        OptionsError::RateLimited {
            venue: self.venue,
            retry_after: Some(until - now),
        }
    }

    /// `read` of `slot`, for an answer that can do without. When it takes too
    /// long the last value counts, if there is one, and the read goes on for
    /// whoever asks next.
    pub async fn soon<T>(
        &self,
        slot: &Slot<T>,
        max_stale: Duration,
        read: impl Future<Output = Result<Snapshot<T>, OptionsError>>,
    ) -> Result<Snapshot<T>, OptionsError> {
        match tokio::time::timeout(self.patience, read).await {
            Ok(value) => value,
            Err(_) => match slot.last(max_stale) {
                Some(value) => Ok(Snapshot {
                    stale: true,
                    ..value
                }),
                None => Err(OptionsError::UpstreamRequest {
                    venue: self.venue,
                    why: "no answer yet".into(),
                }),
            },
        }
    }

    pub async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, &str)],
    ) -> Result<T, OptionsError> {
        let left = (*self.refused_until.lock())
            .and_then(|until| until.checked_duration_since(Instant::now()));
        if left.is_some() {
            return Err(OptionsError::RateLimited {
                venue: self.venue,
                retry_after: left,
            });
        }
        let failed = |error: reqwest::Error| OptionsError::UpstreamRequest {
            venue: self.venue,
            why: error.without_url().to_string(),
        };
        let url = format!("{}{path}", self.base_url);
        let request = self.client.get(url).query(query);
        let mut response = request.send().await.map_err(failed)?;
        let status = response.status();
        // Binance's 418 is the ban that follows on its 429, a 403 that of
        // Bybit, which lasts for ten minutes without requests.
        let is_banned = status == StatusCode::FORBIDDEN;
        if is_banned
            || matches!(
                status,
                StatusCode::TOO_MANY_REQUESTS | StatusCode::IM_A_TEAPOT
            )
        {
            let retry_after = response
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok()?.trim().parse().ok())
                .map(Duration::from_secs);
            return Err(self.refused(match is_banned {
                true => retry_after.max(Some(BANNED_PAUSE)),
                false => retry_after,
            }));
        }
        if !status.is_success() {
            return Err(OptionsError::UpstreamStatus {
                venue: self.venue,
                status: status.as_u16(),
            });
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(failed)? {
            if body.len() + chunk.len() > MAX_BODY_BYTES {
                return Err(self.unexpected("the reply is too large"));
            }
            body.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&body).map_err(|error| self.unexpected(error))
    }
}

/// A number that may be written as text, or be missing.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(super) struct Loose(pub Option<f64>);

impl Loose {
    /// Two of the venues write 0 where there is no quote, and one -1 for its
    /// volatility.
    pub fn positive(self) -> Option<f64> {
        self.0.filter(|value| *value > 0.0)
    }

    pub fn time(self) -> Option<u64> {
        self.positive().map(|value| value as u64)
    }
}

impl<'de> Deserialize<'de> for Loose {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Reads;
        impl Visitor<'_> for Reads {
            type Value = Loose;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a number, also as text, or null")
            }
            fn visit_f64<E: de::Error>(self, value: f64) -> Result<Loose, E> {
                Ok(Loose(Some(value).filter(|value| value.is_finite())))
            }
            fn visit_u64<E: de::Error>(self, value: u64) -> Result<Loose, E> {
                Ok(Loose(Some(value as f64)))
            }
            fn visit_i64<E: de::Error>(self, value: i64) -> Result<Loose, E> {
                Ok(Loose(Some(value as f64)))
            }
            fn visit_str<E: de::Error>(self, value: &str) -> Result<Loose, E> {
                let value = value.trim().parse().ok();
                Ok(Loose(value.filter(|value: &f64| value.is_finite())))
            }
            fn visit_unit<E: de::Error>(self) -> Result<Loose, E> {
                Ok(Loose(None))
            }
        }
        deserializer.deserialize_any(Reads)
    }
}

/// A slot for each coin. Only for names from a venue's own list, so that there
/// are never many.
pub(super) struct Slots<T>(Mutex<HashMap<String, Arc<T>>>);

impl<T> Default for Slots<T> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<T> Slots<T> {
    pub fn get(&self, coin: &str, new: impl FnOnce() -> T) -> Arc<T> {
        let mut slots = self.0.lock();
        if let Some(slot) = slots.get(coin) {
            return slot.clone();
        }
        let slot = Arc::new(new());
        slots.insert(coin.to_string(), slot.clone());
        slot
    }
}

/// What a venue's list of contracts says beyond their quotes. It never changes
/// for a name, so the list is read again only when a new name turns up.
pub(super) struct Known<T> {
    list: Mutex<List<T>>,
}

/// By name, with the time it was read.
type List<T> = (Arc<HashMap<String, T>>, Option<Instant>);

impl<T> Default for Known<T> {
    fn default() -> Self {
        Self {
            list: Mutex::default(),
        }
    }
}

impl<T> Known<T> {
    /// What is known, unless one of `names` is missing and the list may be
    /// read again.
    pub fn of<'a>(
        &self,
        mut names: impl Iterator<Item = &'a str>,
    ) -> Option<Arc<HashMap<String, T>>> {
        let list = self.list.lock();
        let is_recent = list.1.is_some_and(|read| read.elapsed() < LIST_AGAIN);
        (is_recent || names.all(|name| list.0.contains_key(name))).then(|| list.0.clone())
    }

    pub fn set(&self, list: HashMap<String, T>) -> Arc<HashMap<String, T>> {
        let list = Arc::new(list);
        *self.list.lock() = (list.clone(), Some(Instant::now()));
        list
    }
}
