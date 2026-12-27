//! What every reader of Hyperliquid shares: one socket with the values of all
//! perpetuals ([`contexts`]), one account of the requests and connections
//! this process spends of the address's limits ([`budget`]) and one way to ask
//! ([`info`]). [`network`] serves Hyperliquid's own business, [`outcomes`] its
//! outcome markets, [`apps`] what is traded through others' apps.

use crate::exchanges::traits::ExchangeError;

pub mod apps;
pub mod budget;
pub mod contexts;
pub mod info;
pub mod network;
pub mod outcomes;

pub use budget::budget;
pub use contexts::Contexts;

/// The address of the socket beside the REST address `base`.
pub(crate) fn ws_url(base: &str) -> Result<String, ExchangeError> {
    let base = base.trim_end_matches('/');
    if let Some(host) = base.strip_prefix("https://") {
        Ok(format!("wss://{host}/ws"))
    } else if let Some(host) = base.strip_prefix("http://") {
        Ok(format!("ws://{host}/ws"))
    } else {
        Err(ExchangeError::Internal("invalid Hyperliquid URL".into()))
    }
}

/// Whether a part that works without viewers is switched on, so that
/// [`Contexts`] has to run all the time.
pub fn runs_without_viewers() -> bool {
    ["RECORDER_PATH", "CENSUS_STATE_PATH"]
        .iter()
        .any(|name| std::env::var(name).is_ok_and(|value| !value.trim().is_empty()))
}
