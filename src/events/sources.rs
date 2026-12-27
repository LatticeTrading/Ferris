//! Where events come from, one file each, and how they are read over HTTP.

pub mod forkcast;
pub mod snapshot;
pub mod stablecoins;

use std::time::Duration;

use axum::http::{header, StatusCode};
use reqwest::{RequestBuilder, Url};
use serde::de::DeserializeOwned;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, Copy)]
pub struct Source {
    /// Also its name in `SOURCES_OFF`.
    pub id: &'static str,
    pub name: &'static str,
    /// Its page for people.
    pub url: &'static str,
    /// How often it is worth reading.
    pub every: Duration,
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum SourceError {
    #[error("rate limited")]
    RateLimited { retry_after: Option<Duration> },
    #[error("request failed: {0}")]
    Request(String),
    #[error("unexpected data: {0}")]
    Data(String),
    /// A setting that cannot be used, found when the source is made.
    #[error("{0}")]
    Setting(String),
}

fn client(name: &str) -> Result<reqwest::Client, SourceError> {
    reqwest::Client::builder()
        .user_agent(format!("ferris-market-data-backend/{name}"))
        .timeout(REQUEST_TIMEOUT)
        .build()
        .map_err(|error| SourceError::Setting(error.to_string()))
}

/// The address in the environment variable `name`, else `default`.
fn base_url(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

/// `base` with `path` appended.
fn endpoint(base: &str, path: &[&str]) -> Result<Url, SourceError> {
    let invalid = || SourceError::Setting(format!("not a valid URL: {base}"));
    let mut url = Url::parse(base.trim()).map_err(|_| invalid())?;
    url.path_segments_mut()
        .map_err(|()| invalid())?
        .pop_if_empty()
        .extend(path);
    Ok(url)
}

async fn fetch<T: DeserializeOwned>(request: RequestBuilder) -> Result<T, SourceError> {
    let mut response = request.send().await.map_err(request_error)?;
    let status = response.status();
    if status == StatusCode::TOO_MANY_REQUESTS {
        let retry_after = response
            .headers()
            .get(header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.trim().parse().ok())
            .map(Duration::from_secs);
        return Err(SourceError::RateLimited { retry_after });
    }
    if !status.is_success() {
        return Err(SourceError::Request(format!("HTTP {}", status.as_u16())));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(request_error)? {
        if body.len() + chunk.len() > MAX_BODY_BYTES {
            return Err(SourceError::Data(format!(
                "response is larger than {MAX_BODY_BYTES} bytes"
            )));
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|error| SourceError::Data(error.to_string()))
}

fn request_error(error: reqwest::Error) -> SourceError {
    SourceError::Request(error.without_url().to_string())
}
