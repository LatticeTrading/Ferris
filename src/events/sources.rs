//! Where events come from, one file each, and how they are read over HTTP.
//!
//! A new source is a file here that implements [`Reader`], its `mod` line and
//! its line in [`all`].

pub mod bea;
pub mod bls;
pub mod federal_reserve;
pub mod forkcast;
pub mod notices;
pub mod press;
pub mod snapshot;
pub mod stablecoins;
mod text;

use std::time::Duration;

use async_trait::async_trait;
use axum::http::{header, StatusCode};
use reqwest::{RequestBuilder, Url};
use serde::de::DeserializeOwned;

use super::record::Record;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, Copy)]
pub struct Source {
    /// Also its name in `SOURCES_OFF`.
    pub id: &'static str,
    /// Tells readers of one source apart, each with its own timer. Together
    /// they are one source to the app.
    pub part: &'static str,
    pub name: &'static str,
    /// Its page for people.
    pub url: &'static str,
    /// How often it is worth reading.
    pub every: Duration,
    pub reach: Reach,
}

impl Source {
    /// The reader's name in the database.
    pub(super) fn key(&self) -> String {
        format!("{}/{}", self.id, self.part)
    }
}

/// What a read says of the events it does not have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reach {
    /// It has every date ahead up to its last one: what is missing is called
    /// off, and the reply says how far the dates go. A read without a date
    /// ahead has to be an error.
    Calendar,
    /// It has everything ahead that is known now, however little.
    Ahead,
    /// Nothing: what is older is only pushed out.
    Past,
    /// Nothing, and it only has what just happened, also at its first read.
    Changes,
}

/// A source, read again and again on its own timer.
#[async_trait]
pub trait Reader: Send + Sync + 'static {
    fn source(&self) -> Source;

    /// Every event the source has now, or an error. Half of a page is an
    /// error too.
    async fn read(&self) -> Result<Vec<Record>, SourceError>;
}

/// Every source, with its address from the environment. `NOTICES_OFF=bybit`
/// leaves an exchange's notices out and nothing else of it.
pub(super) fn all() -> Result<Vec<Box<dyn Reader>>, SourceError> {
    let mut readers: Vec<Box<dyn Reader>> = vec![
        Box::new(bls::Calendar::from_env()?),
        Box::new(bea::Bea::from_env()?),
        Box::new(federal_reserve::Calendar::from_env()?),
        Box::new(forkcast::Forkcast::from_env()?),
        Box::new(snapshot::Snapshot::from_env()?),
        Box::new(stablecoins::Stablecoins::from_env()?),
    ];
    for feed in press::Press::from_env()? {
        readers.push(Box::new(feed));
    }
    let notices: [Box<dyn Reader>; 3] = [
        Box::new(notices::Lighter::from_env()?),
        Box::new(notices::Bybit::from_env()?),
        Box::new(notices::KuCoin::from_env()?),
    ];
    let off = std::env::var("NOTICES_OFF")
        .unwrap_or_default()
        .to_lowercase();
    let is_off = |id: &str| off.split(',').any(|name| name.trim() == id);
    let on = notices.into_iter().filter(|r| !is_off(r.source().id));
    readers.extend(on);
    Ok(readers)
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

/// Says how to reach the operator where that is set. American offices ask for
/// it, and the BLS refuses some addresses without it.
pub(crate) fn client(name: &str) -> Result<reqwest::Client, SourceError> {
    let agent = match contact() {
        Some(contact) => {
            format!("ferris-market-data-backend/{name} (https://latticeterminal.com; {contact})")
        }
        None => format!("ferris-market-data-backend/{name}"),
    };
    reqwest::Client::builder()
        .user_agent(agent)
        .timeout(REQUEST_TIMEOUT)
        .build()
        .map_err(|error| SourceError::Setting(error.to_string()))
}

fn contact() -> Option<String> {
    let contact = std::env::var("FERRIS_CONTACT_EMAIL").ok()?;
    let contact = contact.trim();
    (!contact.is_empty()).then(|| contact.to_string())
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

pub(crate) async fn fetch<T: DeserializeOwned>(request: RequestBuilder) -> Result<T, SourceError> {
    let body = fetch_text(request).await?;
    serde_json::from_str(&body).map_err(|error| SourceError::Data(error.to_string()))
}

/// The body without a byte-order mark, which the Fed's begin with.
async fn fetch_text(request: RequestBuilder) -> Result<String, SourceError> {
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
    let body = body.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&body);
    Ok(String::from_utf8_lossy(body).into_owned())
}

fn request_error(error: reqwest::Error) -> SourceError {
    SourceError::Request(error.without_url().to_string())
}

/// The same for the same words, in every version of this program: ids are made
/// of it.
fn fingerprint(words: &[&str]) -> u64 {
    // FNV-1a
    let bytes = words.iter().flat_map(|word| word.bytes().chain([0]));
    bytes.fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}
