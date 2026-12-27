//! Requests to the exchanges, apart from those for charts and books: a client
//! of their own, and for each limit of an exchange a budget of at most a fifth
//! of it. The exceptions share a budget with other parts of Ferris: Binance's
//! `/futures/data`, and Hyperliquid's weight, of which nobody's requests leave a
//! part to the users'.

use std::{future::Future, sync::Arc, time::Duration};

use reqwest::{header::RETRY_AFTER, Client, RequestBuilder};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::Value;

use super::{join::Row, HistoryError};
use crate::{
    config::Config,
    exchanges::{
        budget::{self, is_refusal, Budget, BINANCE_FUTURES_DATA},
        phoenix,
    },
    hyperliquid::{self, budget::Refused},
};

/// What the body of a `200` can still say.
pub(crate) enum Verdict {
    Fine,
    /// The rate limit.
    Refused,
    Failed(String),
}

/// Who waits for the answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Pace {
    /// Somebody: at once, or an error that says when.
    User,
    /// Nobody: in its turn, after the users'.
    Background,
    /// Nobody, and it is part of a big load that is made once.
    Once,
}

/// Requests of one kind to one exchange, and what they may spend.
#[derive(Clone)]
pub(crate) struct Lane {
    /// The exchange's name in messages.
    name: &'static str,
    budget: Arc<Budget>,
    /// What other parts of Ferris ask this exchange for counts here as well.
    shared: Option<Arc<Budget>>,
}

impl Lane {
    /// `requests` in so many seconds.
    fn new(name: &'static str, requests: usize, seconds: u64) -> Self {
        let a_minute = (requests as u64 * 60 / seconds).max(1) as u32;
        let window = Duration::from_secs(seconds);
        Self {
            name,
            budget: Arc::new(Budget::new(requests, window, a_minute)),
            shared: None,
        }
    }

    /// Its own budget goes first: what it refuses is not counted in the other.
    fn budgets(&self) -> impl Iterator<Item = &Budget> {
        std::iter::once(&*self.budget).chain(self.shared.as_deref())
    }

    fn user(&self) -> Result<(), Duration> {
        self.budgets().try_for_each(Budget::user)
    }

    async fn background(&self) {
        for budget in self.budgets() {
            budget.background().await;
        }
    }

    /// How long nothing may be asked.
    fn refused(&self, retry_after: Option<Duration>) -> Duration {
        let waits = self.budgets().map(|budget| budget.refused(retry_after));
        waits.max().unwrap_or_default()
    }

    fn answered(&self) {
        self.budgets().for_each(Budget::answered);
    }
}

/// Clones share the budgets.
#[derive(Clone)]
pub(crate) struct Upstream {
    pace: Pace,
    pub client: Client,
    pub bybit_url: String,
    pub bybit: Lane,
    pub binance_url: String,
    pub binance_inverse_url: String,
    /// `/futures/data`: open interest and ratios.
    pub binance_data: Lane,
    pub binance_candles: Lane,
    pub binance_funding: Lane,
    pub aster_url: String,
    pub aster_candles: Lane,
    pub aster_funding: Lane,
    hyperliquid_url: String,
    pub lighter_url: String,
    pub lighter: Lane,
    pub extended_url: String,
    pub extended: Lane,
    pub apex_url: String,
    pub apex: Lane,
    pub bitfinex_url: String,
    pub bitfinex: Lane,
    pub kucoin_url: String,
    pub kucoin_futures_url: String,
    pub kucoin: Lane,
    pub nado_url: String,
    pub nado: Lane,
    pub nado_gateway_url: String,
    pub nado_gateway: Lane,
    pub phoenix_url: String,
    pub phoenix: Lane,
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
            pace: Pace::User,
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
                shared: None,
            },
            // A page of 1,000 candles costs 5 of 2,400 a minute, on Aster too.
            binance_candles: Lane::new("Binance", 96, 60),
            // 500 in 5 minutes.
            binance_funding: Lane::new("Binance", 100, 300),
            aster_url: url(&config.aster_base_url),
            aster_candles: Lane::new("Aster", 96, 60),
            aster_funding: Lane::new("Aster", 100, 300),
            hyperliquid_url: url(&config.hyperliquid_base_url),
            lighter_url: url(&config.lighter_rest_base_url),
            // 60 a minute.
            lighter: Lane {
                shared: Some(budget::lighter(&config.lighter_rest_base_url)),
                ..Lane::new("Lighter", 12, 60)
            },
            extended_url: url(&config.extended_rest_base_url),
            // 1,000 a minute.
            extended: Lane::new("Extended", 200, 60),
            apex_url: url(&config.apex_rest_base_url),
            // 600 a minute.
            apex: Lane::new("Apex", 120, 60),
            bitfinex_url: url(&config.bitfinex_rest_base_url),
            // 90 a minute.
            bitfinex: Lane::new("Bitfinex", 18, 60),
            kucoin_url: url(&config.kucoin_rest_base_url),
            kucoin_futures_url: url(&config.kucoin_futures_rest_base_url),
            // Open interest costs 10 of 2,000 in 30 s, funding less.
            kucoin: Lane::new("KuCoin", 40, 30),
            nado_url: url(&config.nado_archive_base_url),
            // A page costs up to 20 of 400 in 10 s.
            nado: Lane::new("Nado", 4, 10),
            nado_gateway_url: url(&config.nado_gateway_base_url),
            // 1,200 a minute, of which a question costs 2.
            nado_gateway: Lane::new("Nado", 120, 60),
            phoenix_url: url(&phoenix::api_url()),
            // Its limit is not published; the recorder keeps to 120 a minute.
            phoenix: Lane::new("Phoenix", 24, 60),
        })
    }

    pub fn at(&self, pace: Pace) -> Self {
        Self {
            pace,
            ..self.clone()
        }
    }

    /// Sends a request when the lane has room for it.
    pub async fn ask<T: DeserializeOwned>(
        &self,
        lane: &Lane,
        request: RequestBuilder,
        verdict: impl FnOnce(&T) -> Verdict,
    ) -> Result<T, HistoryError> {
        let name = lane.name;
        match self.pace {
            Pace::User => lane.user().map_err(|wait| HistoryError::RateLimited {
                exchange: name,
                retry_after: Some(wait),
                ours: true,
            })?,
            Pace::Background | Pace::Once => lane.background().await,
        }
        let refused = |retry_after| HistoryError::RateLimited {
            exchange: name,
            retry_after: Some(lane.refused(retry_after)),
            ours: false,
        };
        let (status, wait, text) = self.send(name, request).await?;
        if is_refusal(status, &text) {
            return Err(refused(wait));
        }
        lane.answered();
        let body = parse(name, status, &text)?;
        match verdict(&body) {
            Verdict::Fine => Ok(body),
            Verdict::Refused => Err(refused(wait)),
            Verdict::Failed(message) => {
                Err(HistoryError::UpstreamRequest(format!("{name}: {message}")))
            }
        }
    }

    /// Asks Hyperliquid's `info` for something of this weight.
    pub async fn ask_hyperliquid<T: DeserializeOwned>(
        &self,
        body: &Value,
        weight: u32,
    ) -> Result<T, HistoryError> {
        const NAME: &str = "Hyperliquid";
        let budget = hyperliquid::budget();
        loop {
            let spent = match self.pace {
                Pace::User => budget.ask_for_viewer("marketHistory", weight),
                Pace::Background => budget.ask("funding", weight),
                Pace::Once => budget.ask_once("funding", weight),
            };
            match (spent.map(drop), self.pace) {
                (Ok(()), _) => break,
                (Err(Refused { retry_after }), Pace::User)
                | (
                    Err(Refused {
                        retry_after: retry_after @ None,
                    }),
                    _,
                ) => {
                    return Err(HistoryError::RateLimited {
                        exchange: NAME,
                        retry_after,
                        ours: true,
                    })
                }
                (
                    Err(Refused {
                        retry_after: Some(wait),
                    }),
                    _,
                ) => tokio::time::sleep(wait).await,
            }
        }
        let url = format!("{}/info", self.hyperliquid_url);
        let (status, retry_after, text) = self.send(NAME, self.client.post(url).json(body)).await?;
        if status == 429 {
            budget.rate_limited();
            return Err(HistoryError::RateLimited {
                exchange: NAME,
                retry_after,
                ours: false,
            });
        }
        parse(NAME, status, &text)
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

    /// KuCoin's `data`, a list.
    pub async fn ask_kucoin<T: DeserializeOwned>(
        &self,
        request: RequestBuilder,
    ) -> Result<Vec<T>, HistoryError> {
        #[derive(Deserialize)]
        struct Body<T> {
            code: String,
            #[serde(default)]
            msg: String,
            data: Option<Vec<T>>,
        }
        let body = self
            .ask(&self.kucoin, request, |body: &Body<T>| {
                match body.code.as_str() {
                    "200000" => Verdict::Fine,
                    "429000" => Verdict::Refused,
                    code => Verdict::Failed(format!("{code}: {}", body.msg)),
                }
            })
            .await?;
        Ok(body.data.unwrap_or_default())
    }

    /// Extended's `data`, a list.
    pub async fn ask_extended<T: DeserializeOwned>(
        &self,
        request: RequestBuilder,
    ) -> Result<Vec<T>, HistoryError> {
        #[derive(Deserialize)]
        struct Body<T> {
            status: String,
            data: Option<Vec<T>>,
        }
        let body = self
            .ask(&self.extended, request, |body: &Body<T>| {
                match body.status.as_str() {
                    "OK" => Verdict::Fine,
                    status => Verdict::Failed(status.into()),
                }
            })
            .await?;
        Ok(body.data.unwrap_or_default())
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Order {
    OldestFirst,
    NewestFirst,
}

/// All rows from `first` to `last`, of an exchange that gives at most `most`
/// at a time from the end it begins with.
pub(super) async fn all<F: Future<Output = Result<Vec<Row>, HistoryError>>>(
    (mut first, mut last): (i64, i64),
    most: usize,
    order: Order,
    ask: impl Fn(i64, i64) -> F,
) -> Result<Vec<Row>, HistoryError> {
    let mut all = Vec::new();
    while first <= last {
        let rows = ask(first, last).await?;
        let times = rows.iter().map(|row| row.time);
        let (oldest, newest) = (times.clone().min(), times.max());
        let is_last = rows.len() < most;
        all.extend(rows);
        let (Some(oldest), Some(newest)) = (oldest, newest) else {
            break;
        };
        // Each round must get on, whatever the exchange answers.
        let reached = match order {
            Order::OldestFirst => newest >= first,
            Order::NewestFirst => oldest <= last,
        };
        if is_last || !reached {
            break;
        }
        match order {
            Order::OldestFirst => first = newest + 1,
            Order::NewestFirst => last = oldest - 1,
        }
    }
    Ok(all)
}
