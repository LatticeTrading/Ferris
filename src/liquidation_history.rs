//! Every liquidation that Binance and Bybit publish, from the day the recorder
//! first ran, and the past that Bitfinex and Nado publish themselves:
//! `GET /v1/liquidations`.
//!
//! The job `liquidations` fills three tables, see [`store`]: the markets, one
//! row for each liquidation, and the stretches of time each source was read
//! without a break. What lies outside of them is not known, and is never taken
//! for a time without liquidations.
//!
//! - [`binance`] holds one subscription to the topic that viewers use too.
//! - [`bybit`] has one topic for each market, too many for the connection the
//!   viewers share. It opens sockets of its own.
//! - [`bitfinex`] and [`nado`] ask for what is new, and in between for one page
//!   more of the past until they have all of it.

use std::time::Duration;

use tokio::time::Instant;

use crate::{
    config::Config,
    exchanges::ccxt::CcxtService,
    realtime::RealtimeService,
    recorder::{Job, Recorder, StoreError},
    sources::is_off,
};

mod binance;
mod bitfinex;
mod buckets;
mod bybit;
mod nado;
mod routes;
mod store;
#[cfg(test)]
mod tests;

pub(crate) use buckets::{buckets, Bucket};
pub use routes::router;

/// Since when these publish their own past, ms.
pub(crate) const BITFINEX_SINCE: i64 = bitfinex::BEGINNING;
pub(crate) const NADO_SINCE: i64 = nado::BEGINNING;

/// Pause after a failure; it doubles up to the longest.
const FIRST_PAUSE: Duration = Duration::from_secs(10);
const LONGEST_PAUSE: Duration = Duration::from_secs(600);

/// Starts the job if this process has to do it. It ends with the recorder.
pub fn start(recorder: &Recorder, ccxt: &CcxtService, realtime: &RealtimeService, config: &Config) {
    if !recorder.runs(Job::Liquidations) {
        return;
    }
    let Ok(store) = recorder.store(true) else {
        return;
    };
    let (ccxt, realtime) = (ccxt.clone(), realtime.clone());
    let bitfinex = config.bitfinex_rest_base_url.clone();
    let nado = config.nado_archive_base_url.clone();
    tokio::spawn(async move {
        if let Err(error) = store::create(&store).await {
            tracing::error!(%error, "liquidations are not recorded");
            return;
        }
        let sink = store::Sink::start(store.clone());
        if !is_off("binance") {
            tokio::spawn(binance::run(realtime, sink.clone()));
        }
        if !is_off("bybit") {
            tokio::spawn(bybit::run(ccxt.clone(), sink, bybit::URL.into()));
        }
        if !is_off("bitfinex") {
            tokio::spawn(bitfinex::run(ccxt.clone(), store.clone(), bitfinex));
        }
        if !is_off("nado") {
            tokio::spawn(nado::run(ccxt, store, nado));
        }
    });
}

/// Why a source could not be read.
#[derive(Debug, thiserror::Error)]
enum SourceError {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("{0}")]
    Upstream(String),
}

impl From<reqwest::Error> for SourceError {
    fn from(error: reqwest::Error) -> Self {
        Self::Upstream(error.to_string())
    }
}

/// The time between two steps of a source that is asked.
struct Pace {
    exchange: &'static str,
    /// From the start of one to the start of the next.
    least: Duration,
    started: Instant,
    failures: u32,
}

impl Pace {
    fn new(exchange: &'static str, least: Duration) -> Self {
        Self {
            exchange,
            least,
            started: Instant::now(),
            failures: 0,
        }
    }

    /// Waits as long as the step said that has nothing to do before, and longer
    /// after failures. False once the recorder has stopped.
    async fn next(&mut self, step: Result<Duration, SourceError>) -> bool {
        let wait = match step {
            Ok(wait) => {
                self.failures = 0;
                wait
            }
            Err(SourceError::Store(StoreError::Stopped)) => return false,
            Err(error) => {
                let exchange = self.exchange;
                tracing::warn!(%error, exchange, "liquidations could not be read");
                self.failures += 1;
                pause_after(self.failures)
            }
        };
        tokio::time::sleep_until(self.started + wait.max(self.least)).await;
        self.started = Instant::now();
        true
    }
}

fn pause_after(failures: u32) -> Duration {
    (FIRST_PAUSE * 2u32.pow(failures.saturating_sub(1).min(6))).min(LONGEST_PAUSE)
}

fn client() -> Result<reqwest::Client, reqwest::Error> {
    reqwest::Client::builder()
        .user_agent("ferris-market-data-backend/liquidations")
        .timeout(Duration::from_secs(20))
        .build()
}

async fn answer<T: serde::de::DeserializeOwned>(
    request: reqwest::RequestBuilder,
) -> Result<T, SourceError> {
    let response = request.send().await?;
    let status = response.status();
    if !status.is_success() {
        return Err(SourceError::Upstream(format!("HTTP {status}")));
    }
    Ok(response.json().await?)
}
