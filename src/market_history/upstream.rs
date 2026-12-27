//! Requests to the exchanges, apart from those for charts and books: a client
//! of their own, and for each limit of an exchange a budget of at most a fifth
//! of it. The exceptions share a budget with other parts of Ferris: Binance's
//! `/futures/data`, and Hyperliquid's weight, where these requests count as
//! background work.

use std::{sync::Arc, time::Duration};

use reqwest::{header::RETRY_AFTER, Client, RequestBuilder};
use serde::{de::DeserializeOwned, Deserialize};

use super::HistoryError;
use crate::{
    config::Config,
    exchanges::budget::{Budget, BINANCE_FUTURES_DATA},
};

/// What the body of a `200` can still say.
pub(super) enum Verdict {
    Fine,
    /// The rate limit.
    Refused,
    Failed(String),
}

/// Requests of one kind to one exchange, and what they may spend.
pub(super) struct Lane {
    /// The exchange's name in messages.
    name: &'static str,
    budget: Arc<Budget>,
}

impl Lane {
    /// `requests` in so many seconds.
    fn new(name: &'static str, requests: usize, seconds: u64) -> Self {
        let a_minute = (requests as u64 * 60 / seconds).max(1) as u32;
        let window = Duration::from_secs(seconds);
        Self {
            name,
            budget: Arc::new(Budget::new(requests, window, a_minute)),
        }
    }
}

pub(super) struct Upstream {
    pub client: Client,
    pub bybit_url: String,
    pub bybit: Lane,
    pub binance_url: String,
    pub binance_inverse_url: String,
    pub binance_data: Lane,
}

impl Upstream {
    pub fn new(config: &Config) -> Result<Self, HistoryError> {
        let client = Client::builder()
            .user_agent("ferris-market-data-backend/market-history")
            .timeout(Duration::from_millis(config.request_timeout_ms))
            .build()
            .map_err(|error| HistoryError::Internal(error.to_string()))?;
        let url = |base: &str| base.trim_end_matches('/').to_string();
        let binance_url = url(&config.binance_base_url);
        Ok(Self {
            client,
            bybit_url: url(&config.bybit_base_url),
            // 600 in 5 s.
            bybit: Lane::new("Bybit", 120, 5),
            // A custom gateway serves all products, as for the stock calls.
            binance_inverse_url: match binance_url.as_str() {
                "https://fapi.binance.com" => "https://dapi.binance.com".into(),
                _ => binance_url.clone(),
            },
            binance_url,
            binance_data: Lane {
                name: "Binance",
                budget: BINANCE_FUTURES_DATA.clone(),
            },
        })
    }

    /// Sends a request somebody waits for, if the lane has room for it.
    pub async fn ask<T: DeserializeOwned>(
        &self,
        lane: &Lane,
        request: RequestBuilder,
        verdict: impl FnOnce(&T) -> Verdict,
    ) -> Result<T, HistoryError> {
        let Lane { name, budget } = lane;
        budget.user().map_err(|wait| HistoryError::RateLimited {
            exchange: name,
            retry_after: Some(wait),
        })?;
        let refused = |retry_after| HistoryError::RateLimited {
            exchange: name,
            retry_after: Some(budget.refused(retry_after)),
        };
        let (status, wait, text) = self.send(name, request).await?;
        if matches!(status, 403 | 418 | 429) || (status >= 400 && text.contains("ratelimit")) {
            return Err(refused(wait));
        }
        budget.answered();
        let body = parse(name, status, &text)?;
        match verdict(&body) {
            Verdict::Fine => Ok(body),
            Verdict::Refused => Err(refused(wait)),
            Verdict::Failed(message) => {
                Err(HistoryError::UpstreamRequest(format!("{name}: {message}")))
            }
        }
    }

    /// Status, `Retry-After` and body.
    async fn send(
        &self,
        name: &str,
        request: RequestBuilder,
    ) -> Result<(u16, Option<Duration>, String), HistoryError> {
        let failed = |error: reqwest::Error| {
            HistoryError::UpstreamRequest(format!("{name}: {}", error.without_url()))
        };
        let response = request.send().await.map_err(failed)?;
        let status = response.status().as_u16();
        let wait = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|value| value.to_str().ok()?.trim().parse().ok())
            .map(Duration::from_secs);
        Ok((status, wait, response.text().await.map_err(failed)?))
    }
}

fn parse<T: DeserializeOwned>(name: &str, status: u16, text: &str) -> Result<T, HistoryError> {
    if status != 200 {
        let said: String = text.chars().take(200).collect();
        return Err(HistoryError::UpstreamRequest(format!(
            "{name}: HTTP {status}: {said}"
        )));
    }
    serde_json::from_str(text)
        .map_err(|error| HistoryError::UpstreamData(format!("{name}: {error}")))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BybitBody<T> {
    ret_code: i64,
    #[serde(default)]
    ret_msg: String,
    #[serde(default)]
    result: T,
}

impl Upstream {
    /// Bybit's `result`.
    pub async fn ask_bybit<T: DeserializeOwned + Default>(
        &self,
        request: RequestBuilder,
    ) -> Result<T, HistoryError> {
        let body: BybitBody<T> = self
            .ask(&self.bybit, request, |body: &BybitBody<T>| {
                match body.ret_code {
                    0 => Verdict::Fine,
                    10_006 | 10_018 => Verdict::Refused,
                    code => Verdict::Failed(format!("{code}: {}", body.ret_msg)),
                }
            })
            .await?;
        Ok(body.result)
    }
}
