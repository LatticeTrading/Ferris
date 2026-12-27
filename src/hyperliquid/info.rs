//! `POST /info`, for Ferris's own routes and jobs. Every request is counted in
//! the [`super::budget`]: one a viewer waits for always goes out, one of a job
//! only when there is room for it.

use std::time::Duration;

use axum::{
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};

use super::budget::{weight, Budget};
use crate::proxy_cache::RefreshError;

pub(crate) const SOURCE: &str = "hyperliquid";
pub(crate) const SITE_URL: &str = "https://app.hyperliquid.xyz";
const TIMEOUT: Duration = Duration::from_secs(20);
const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, thiserror::Error)]
pub enum InfoError {
    #[error("{0}")]
    Validation(String),
    #[error("Hyperliquid is switched off on this server")]
    SourceOff,
    #[error("Hyperliquid may not be asked again yet")]
    RateLimited { retry_after: Option<Duration> },
    #[error("Hyperliquid request failed: {0}")]
    UpstreamRequest(String),
    #[error("Hyperliquid returned unexpected data: {0}")]
    UpstreamData(String),
    #[error("{0}")]
    Internal(String),
}

impl RefreshError for InfoError {
    fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::RateLimited { retry_after } => *retry_after,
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

impl IntoResponse for InfoError {
    fn into_response(self) -> Response {
        let (status, code) = match &self {
            Self::Validation(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
            Self::SourceOff => (StatusCode::SERVICE_UNAVAILABLE, "SOURCE_OFF"),
            Self::RateLimited { .. } => (StatusCode::SERVICE_UNAVAILABLE, "UPSTREAM_RATE_LIMITED"),
            Self::UpstreamRequest(_) => (StatusCode::BAD_GATEWAY, "UPSTREAM_REQUEST_FAILED"),
            Self::UpstreamData(_) => (StatusCode::BAD_GATEWAY, "UPSTREAM_DATA_INVALID"),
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

/// Who waits for an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum For {
    Viewer,
    /// The job of this name.
    Job(&'static str),
}

#[derive(Clone)]
pub(crate) struct Info {
    client: reqwest::Client,
    url: String,
    budget: Budget,
}

impl Info {
    /// `base` is the REST address, without `/info`.
    pub fn new(base: &str, budget: Budget) -> Result<Self, InfoError> {
        let client = reqwest::Client::builder()
            .user_agent("ferris-market-data-backend/hyperliquid")
            .timeout(TIMEOUT)
            .build()
            .map_err(|error| InfoError::Internal(error.to_string()))?;
        Ok(Self {
            client,
            url: format!("{}/info", base.trim_end_matches('/')),
            budget,
        })
    }

    /// Asks for `kind` with the other members of `body`.
    pub async fn ask<T: DeserializeOwned>(
        &self,
        who: For,
        kind: &'static str,
        body: Value,
    ) -> Result<T, InfoError> {
        self.ask_rows(who, kind, body, 0, |_| 0).await
    }

    /// [`Self::ask`] for a type whose rows cost extra. `most` is how many may
    /// come, `rows` how many did.
    pub async fn ask_rows<T: DeserializeOwned>(
        &self,
        who: For,
        kind: &'static str,
        mut body: Value,
        most: usize,
        rows: impl FnOnce(&T) -> usize,
    ) -> Result<T, InfoError> {
        body["type"] = kind.into();
        let spent = match who {
            For::Viewer => self.budget.viewer(kind, weight(kind, most)),
            For::Job(job) => self
                .budget
                .ask(job, weight(kind, most))
                .map_err(|refused| InfoError::RateLimited {
                    retry_after: refused.retry_after,
                })?,
        };
        let failed =
            |error: reqwest::Error| InfoError::UpstreamRequest(error.without_url().to_string());
        let request = self.client.post(&self.url).json(&body);
        let mut response = request.send().await.map_err(failed)?;
        let status = response.status();
        if status == StatusCode::TOO_MANY_REQUESTS {
            self.budget.rate_limited();
            let retry_after = response
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok()?.trim().parse().ok())
                .map(Duration::from_secs);
            return Err(InfoError::RateLimited { retry_after });
        }
        if !status.is_success() {
            let status = status.as_u16();
            return Err(InfoError::UpstreamRequest(format!("{kind}: HTTP {status}")));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(failed)? {
            if bytes.len() + chunk.len() > MAX_BODY_BYTES {
                return Err(unexpected(kind, "the reply is too large"));
            }
            bytes.extend_from_slice(&chunk);
        }
        let answer = serde_json::from_slice(&bytes).map_err(|error| unexpected(kind, error))?;
        spent.correct(weight(kind, rows(&answer)));
        Ok(answer)
    }
}

pub(crate) fn unexpected(kind: &str, why: impl std::fmt::Display) -> InfoError {
    InfoError::UpstreamData(format!("{kind}: {why}"))
}

/// A number Hyperliquid may write as text.
pub(crate) fn number(raw: &Value, key: &str) -> Option<f64> {
    let number = match raw.get(key)? {
        Value::String(text) => text.parse().ok()?,
        other => other.as_f64()?,
    };
    f64::is_finite(number).then_some(number)
}
