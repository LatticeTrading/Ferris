//! `GET /v1/ethos/tokens/{symbol}`: the accounts behind a coin, the project's
//! first, then its founders', each as Ethos knows it.
//!
//! Which accounts those are is the member `ethos` of `data/coins.json`, checked
//! by hand: tickers match the wrong project, and Ethos's search does not find
//! people by name. The numeric X ids survive a rename.

use std::sync::Arc;

use futures_util::future::join_all;

use super::*;
use crate::{
    coins::{self, Coin, EthosRole},
    exchanges::registry::ExchangeRegistry,
    recorder::Recorder,
    series::{coin_of, SeriesError},
};

#[derive(Clone)]
struct Tokens {
    service: EthosService,
    registry: Arc<ExchangeRegistry>,
    recorder: Recorder,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TokenQuery {
    /// The market asked about, as a catalog names it. It wins over the symbol.
    market_id: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TokenBody {
    symbol: &'static str,
    gecko_id: Option<&'static str>,
    accounts: Vec<AccountRow>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AccountRow {
    role: EthosRole,
    /// The role in words. `null` for a project.
    role_name: Option<&'static str>,
    /// Who it is in the table, also while Ethos does not answer.
    name: &'static str,
    checked_on: &'static str,
    /// The trust market about it, if there is one.
    market_id: Option<u64>,
    /// `null` when Ethos did not answer for this account.
    user: Value,
}

impl Tokens {
    async fn line(
        &self,
        symbol: &str,
        market_id: Option<&str>,
    ) -> Result<&'static Coin, EthosError> {
        let line = match market_id {
            None => coins::find(symbol),
            Some(market_id) => {
                let coin = coin_of(&self.recorder, &self.registry, market_id).await;
                let coin = coin.map_err(|error| match error {
                    SeriesError::Validation(message) => EthosError::Validation(message),
                    SeriesError::InvalidExchange(id) => EthosError::InvalidExchange(id),
                    error => EthosError::Exchange(error.to_string()),
                })?;
                coins::entry(&coin.to_uppercase())
            }
        };
        line.filter(|line| !line.ethos.is_empty())
            .ok_or_else(|| EthosError::TokenNotMapped(symbol.trim().to_string()))
    }
}

async fn get_token(
    State(tokens): State<Tokens>,
    Path(symbol): Path<String>,
    raw: Result<Query<TokenQuery>, QueryRejection>,
) -> Result<Response, EthosError> {
    let params = query(raw)?;
    let line = tokens.line(&symbol, params.market_id.as_deref()).await?;
    let keys = line.ethos.iter();
    let keys: Vec<_> = keys
        .map(|one| format!("service:x.com:{}", one.x_id))
        .collect();
    let (users, markets) = tokio::join!(
        join_all(keys.iter().map(|key| tokens.service.user(key))),
        tokens.service.all_markets(),
    );
    let known: Vec<&Snapshot> = users.iter().flatten().collect();
    if known.is_empty() {
        // Ethos may know none of them. But when it did not answer, that is what
        // to say, with the time to come back.
        let failed = |error: &&EthosError| !matches!(error, EthosError::NotFound(_));
        if let Some(error) = users
            .iter()
            .filter_map(|user| user.as_ref().err())
            .find(failed)
        {
            return Err(error.clone());
        }
    }
    let accounts = line.ethos.iter().zip(&users).map(|(account, user)| {
        let user = user.as_ref().ok().map(|user| &*user.data);
        let market = user.zip(markets.as_ref().ok());
        let market = market.and_then(|(user, all)| market_of(user, all));
        AccountRow {
            role: account.role,
            role_name: account.role_name.as_deref(),
            name: &account.name,
            checked_on: &account.checked_on,
            market_id: market.and_then(|market| market["marketOnchainId"].as_u64()),
            user: user.map_or(Value::Null, project_user),
        }
    });
    let body = TokenBody {
        symbol: &line.coin,
        gecko_id: line.gecko_id.as_deref(),
        accounts: accounts.collect(),
    };
    Ok(respond(SITE_URL.to_string(), &known, body))
}

pub fn router(
    service: EthosService,
    registry: Arc<ExchangeRegistry>,
    recorder: Recorder,
) -> Router {
    Router::new()
        .route("/v1/ethos/tokens/:symbol", get(get_token))
        .with_state(Tokens {
            service,
            registry,
            recorder,
        })
}
