//! Takes stock CCXT's requests from the limit all of Ferris shares at Lighter
//! ([`budget::lighter`]). Stock's own pace, of which loads and snapshots have
//! one each, only spreads them.

use std::{sync::Arc, time::Duration};

use crate::exchanges::budget::{self, Budget};

/// How long a call waits for its turn before it fails like a refused one.
const PATIENCE: Duration = Duration::from_secs(20);
/// `assetDetails` and `orderBookDetails`.
pub(in crate::exchanges::ccxt) const OF_A_LOAD: u32 = 2;

pub(in crate::exchanges::ccxt) struct Turn(Arc<Budget>);

impl Turn {
    pub async fn take(base_url: &str, requests: u32) -> ccxt::Result<Self> {
        let budget = budget::lighter(base_url);
        for _ in 0..requests {
            budget.user_within(PATIENCE).await.map_err(|wait| {
                let seconds = wait.as_secs().max(1);
                let message = format!("lighter may not be asked yet; retry after {seconds}s");
                ccxt::ExchangeError::new("RateLimitExceeded", message)
            })?;
        }
        Ok(Self(budget))
    }

    pub fn end<T>(self, result: &ccxt::Result<T>) {
        match result {
            Ok(_) => self.0.answered(),
            Err(error) if error.is("RateLimitExceeded") || error.is("DDoSProtection") => {
                let refusal = budget::refusal(&error.message);
                self.0.refused(refusal.and_then(|it| it.retry_after));
            }
            Err(_) => {}
        }
    }
}
