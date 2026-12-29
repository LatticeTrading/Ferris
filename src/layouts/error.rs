//! What can go wrong, and how the routes say it.

use std::time::Duration;

use axum::{
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;

use crate::{proxy_cache::RefreshError, recorder::StoreError};

#[derive(Debug, Clone, thiserror::Error)]
pub(super) enum LayoutError {
    #[error("{0}")]
    Validation(String),
    #[error("{0}")]
    BadSignature(&'static str),
    #[error("a layout may have {} KB at most", super::document::MAX_BYTES / 1024)]
    TooLarge,
    #[error("there is no such layout")]
    NotFound,
    #[error("this is not the key of the layout")]
    WrongKey,
    #[error("{message}")]
    RateLimited {
        message: &'static str,
        retry_after: Duration,
    },
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("{0}")]
    Internal(String),
}

impl RefreshError for LayoutError {
    fn retry_after(&self) -> Option<Duration> {
        None
    }

    fn is_definitive(&self) -> bool {
        false
    }

    fn internal(message: String) -> Self {
        Self::Internal(message)
    }
}

impl IntoResponse for LayoutError {
    fn into_response(self) -> Response {
        let (status, code) = match &self {
            Self::Validation(_) => (StatusCode::BAD_REQUEST, "VALIDATION_ERROR"),
            Self::BadSignature(_) => (StatusCode::BAD_REQUEST, "BAD_SIGNATURE"),
            Self::TooLarge => (StatusCode::PAYLOAD_TOO_LARGE, "LAYOUT_TOO_LARGE"),
            Self::NotFound => (StatusCode::NOT_FOUND, "LAYOUT_NOT_FOUND"),
            Self::WrongKey => (StatusCode::FORBIDDEN, "WRONG_KEY"),
            Self::RateLimited { .. } => (StatusCode::TOO_MANY_REQUESTS, "RATE_LIMITED"),
            Self::Store(StoreError::Off | StoreError::ReadOnly | StoreError::Stopped) => {
                (StatusCode::SERVICE_UNAVAILABLE, "RECORDER_OFF")
            }
            Self::Store(_) | Self::Internal(_) => {
                tracing::error!(error = %self, "a request for shared layouts failed");
                (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR")
            }
        };
        let body = Json(json!({"code": code, "message": self.to_string()}));
        let mut response = (status, body).into_response();
        let headers = response.headers_mut();
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        if let Self::RateLimited { retry_after, .. } = self {
            // Rounded up, so that who waits this long is let through.
            let seconds = retry_after.as_millis().div_ceil(1000).max(1) as u64;
            headers.insert(header::RETRY_AFTER, seconds.into());
        }
        response
    }
}
