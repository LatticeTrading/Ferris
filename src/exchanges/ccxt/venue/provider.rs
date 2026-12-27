use std::{pin::pin, task::Poll};

use ccxt::{exchange::ThrottleHandle, exchanges, types::Market, TypedExchange};

use crate::exchanges::traits::ExchangeError;

use super::{CatalogScope, ProviderConfig, Venue};
use crate::exchanges::ccxt::venues::{
    hyperliquid::spending,
    lighter::limit::{Turn, OF_A_LOAD},
};

// These typed wrappers own their cores. This enum never leaves its OS thread.
// No derived Binance ID is used: USD-M is selected explicitly in the options.
pub(in crate::exchanges::ccxt) enum Provider {
    Binance(ccxt::Binance),
    Bybit(ccxt::Bybit),
    Hyperliquid(ccxt::Hyperliquid),
    Lighter(ccxt::Lighter),
    Aster(ccxt::Aster),
    Extended(ccxt::Extended),
    Apex(ccxt::Apex),
    Bitfinex(ccxt::Bitfinex),
    Kucoin(ccxt::Kucoin),
    Nado(ccxt::Nado),
}

macro_rules! dispatch {
    ($provider:expr, $exchange:ident => $body:expr) => {
        match $provider {
            Provider::Binance($exchange) => $body,
            Provider::Bybit($exchange) => $body,
            Provider::Hyperliquid($exchange) => $body,
            Provider::Lighter($exchange) => $body,
            Provider::Aster($exchange) => $body,
            Provider::Extended($exchange) => $body,
            Provider::Apex($exchange) => $body,
            Provider::Bitfinex($exchange) => $body,
            Provider::Kucoin($exchange) => $body,
            Provider::Nado($exchange) => $body,
        }
    };
}

impl Provider {
    pub(in crate::exchanges::ccxt) fn new(
        venue: Venue,
        scope: CatalogScope,
        config: &ProviderConfig,
    ) -> Self {
        Self::build(
            venue,
            Some(config.for_scope(venue, scope)),
            &config.throttle,
        )
    }

    /// Stock as it ships, to read what it declares. Not for requests.
    pub(in crate::exchanges::ccxt) fn stock(venue: Venue) -> Self {
        Self::build(venue, None, &ThrottleHandle::default())
    }

    fn build(venue: Venue, value: Option<ccxt::Value>, throttle: &ThrottleHandle) -> Self {
        // A core comes with a rate limiter of its own; use the shared one.
        macro_rules! throttled {
            ($exchange:ident, $core:expr) => {{
                let mut core = $core;
                core.exchange.internals.throttle = throttle.clone();
                Self::$exchange(ccxt::$exchange::from_core(core))
            }};
        }
        match venue {
            Venue::Binance => throttled!(Binance, exchanges::binance::BinanceCore::new(value)),
            Venue::Bybit => throttled!(Bybit, exchanges::bybit::BybitCore::new(value)),
            Venue::Hyperliquid => throttled!(
                Hyperliquid,
                exchanges::hyperliquid::HyperliquidCore::new(value)
            ),
            Venue::Lighter => throttled!(Lighter, exchanges::lighter::LighterCore::new(value)),
            Venue::Aster => throttled!(Aster, exchanges::aster::AsterCore::new(value)),
            Venue::Extended => {
                throttled!(Extended, super::super::venues::extended::rest_core(value))
            }
            Venue::Apex => throttled!(Apex, exchanges::apex::ApexCore::new(value)),
            Venue::Bitfinex => throttled!(Bitfinex, exchanges::bitfinex::BitfinexCore::new(value)),
            Venue::Kucoin => throttled!(Kucoin, exchanges::kucoin::KucoinCore::new(value)),
            Venue::Nado => throttled!(Nado, exchanges::nado::NadoCore::new(value)),
        }
    }

    /// Another provider with this one's loaded markets, made without a request:
    /// stock `Value`s are reference counted, so the copy shares them. It also
    /// shares the HTTP connections and the rate limiter. `self` must not have
    /// failed a call: a core can be left half changed by one.
    pub(in crate::exchanges::ccxt) fn fork(&self) -> Self {
        self.fork_on(dispatch!(self, source => &source.internals.throttle))
    }

    /// [`Self::fork`], but drawing from `throttle`.
    pub(in crate::exchanges::ccxt) fn fork_on(&self, throttle: &ThrottleHandle) -> Self {
        macro_rules! fork {
            ($($exchange:ident $module:ident $core:ident,)+) => {
                match self {
                    $(Self::$exchange(source) => {
                        // Not `source.exchange.clone()`: stock has a method of
                        // that name. The derived clone resets the internals.
                        let mut exchange = Clone::clone(&source.exchange);
                        exchange.internals.throttle = throttle.clone();
                        exchange.internals.http_client = source.internals.http_client.clone();
                        let core = exchanges::$module::$core { exchange };
                        Self::$exchange(ccxt::$exchange::from_core(core))
                    })+
                }
            };
        }
        fork! {
            Binance binance BinanceCore,
            Bybit bybit BybitCore,
            Hyperliquid hyperliquid HyperliquidCore,
            Lighter lighter LighterCore,
            Aster aster AsterCore,
            Extended extended ExtendedCore,
            Apex apex ApexCore,
            Bitfinex bitfinex BitfinexCore,
            Kucoin kucoin KucoinCore,
            Nado nado NadoCore,
        }
    }

    pub(in crate::exchanges::ccxt) async fn load_markets(
        &mut self,
        reload: bool,
    ) -> ccxt::Result<Vec<Market>> {
        // Stock's fallible inherent method preserves acquisition errors rather
        // than presenting a failed load as an empty metadata snapshot.
        let spending = matches!(self, Self::Hyperliquid(_)).then(spending::Load::begin);
        let turn = self.turn(OF_A_LOAD).await?;
        let result = dispatch!(self, exchange => exchange.try_load_markets(reload).await);
        if let Some(turn) = turn {
            turn.end(&result);
        }
        if let Some(spending) = spending {
            spending.end(&result);
        }
        let markets = result?;
        if let Self::Binance(loaded) = &*self {
            // The typed wrapper gives no way to change the markets it holds.
            let mut exchange = Clone::clone(&loaded.exchange);
            if super::super::venues::binance::retype_perpetuals(&mut exchange) {
                exchange.internals.throttle = loaded.internals.throttle.clone();
                exchange.internals.http_client = loaded.internals.http_client.clone();
                let core = exchanges::binance::BinanceCore { exchange };
                let retyped = ccxt::Binance::from_core(core);
                let markets = retyped.markets();
                *self = Self::Binance(retyped);
                return Ok(markets);
            }
        }
        Ok(markets)
    }

    /// A place for `requests` at Lighter, the only exchange whose limit is so
    /// low that everything in Ferris has to share it.
    async fn turn(&self, requests: u32) -> ccxt::Result<Option<Turn>> {
        let Self::Lighter(exchange) = self else {
            return Ok(None);
        };
        let api = ccxt::value::get_value_k(&exchange.urls, "api");
        let base_url = ccxt::value::get_value_k(&api, "public");
        let base_url = base_url.as_str().unwrap_or_default().to_string();
        Turn::take(&base_url, requests).await.map(Some)
    }

    pub(in crate::exchanges::ccxt) fn precision_mode(&self) -> Result<i64, ExchangeError> {
        dispatch!(self, exchange => exchange.precisionMode.as_i64())
            .ok_or_else(|| ExchangeError::UpstreamData("missing CCXT precision mode".into()))
    }

    pub(in crate::exchanges::ccxt) fn supports(&self, capability: &str) -> bool {
        let value =
            dispatch!(self, exchange => ccxt::value::get_value_k(&exchange.has, capability));
        value.as_bool() == Some(true) || value.as_str() == Some("emulated")
    }

    pub(in crate::exchanges::ccxt) fn has_timeframe(&self, timeframe: &str) -> bool {
        dispatch!(self, exchange => exchange.timeframes.as_map().is_some_and(|map| map.contains_key(timeframe)))
    }

    /// Product-specific restrictions must be checked after resolving the market
    /// and normalizing aliases.
    pub(in crate::exchanges::ccxt) fn has_market_timeframe(
        &self,
        market: &super::super::catalog::CatalogMarket,
        timeframe: &str,
    ) -> bool {
        self.has_product_timeframe(market.raw["contract"] == true, timeframe)
    }

    /// Stock's top-level map holds what any product has. KuCoin's and Binance's
    /// include keys for spot alone.
    fn has_product_timeframe(&self, contract: bool, timeframe: &str) -> bool {
        match self {
            Self::Kucoin(exchange) if contract => super::super::stream::params::field(
                &exchange.options,
                &["timeframes", "swap", timeframe],
            )
            .as_i64()
            .is_some_and(|minutes| minutes > 0),
            // The futures and options APIs answer 1s with "Invalid interval".
            Self::Binance(_) if contract && timeframe == "1s" => false,
            _ => self.has_timeframe(timeframe),
        }
    }

    /// Every candle interval of spot markets or of contracts, shortest first.
    pub(in crate::exchanges::ccxt) fn timeframes(&self, contract: bool) -> Vec<String> {
        let mut names: Vec<String> = dispatch!(self, exchange => exchange
            .timeframes
            .as_map()
            .map(|map| map.keys().cloned().collect())
            .unwrap_or_default());
        names.retain(|name| self.has_product_timeframe(contract, name));
        names.sort_by_key(|name| self.timeframe_millis(name));
        names
    }

    pub(in crate::exchanges::ccxt) fn timeframe_alias(&self, alias: &str) -> Option<String> {
        dispatch!(self, exchange => {
            let timeframes = exchange.timeframes.as_map()?;
            let mut matches = timeframes.iter()
                .filter(|(_, value)| value.as_str() == Some(alias));
            let (timeframe, _) = matches.next()?;
            matches.next().is_none().then(|| timeframe.clone())
        })
    }

    pub(in crate::exchanges::ccxt) fn timeframe_millis(&self, timeframe: &str) -> Option<i64> {
        dispatch!(self, exchange => exchange.parse_timeframe(ccxt::Value::from(timeframe)))
            .as_i64()?
            .checked_mul(1_000)
            .filter(|duration| *duration > 0)
    }

    /// Return once stock's limiter would let a request through, without
    /// charging it for one.
    pub(in crate::exchanges::ccxt) async fn wait_for_limiter(&self) {
        dispatch!(self, exchange => exchange.exchange.throttle(&[ccxt::Value::Int(0)]).await);
    }

    pub(in crate::exchanges::ccxt) async fn call(
        &mut self,
        method: &str,
        args: Vec<ccxt::Value>,
    ) -> ccxt::Result<ccxt::Value> {
        let spending = matches!(self, Self::Hyperliquid(_))
            .then(|| spending::Call::begin(method, &args))
            .flatten();
        // Stock parses through the same door.
        let turn = match method.starts_with("parse_") {
            true => None,
            false => self.turn(1).await?,
        };
        let for_rows = spending.as_ref().map_or(0, spending::Call::for_rows);
        let mut result = if for_rows > 0 {
            let limiter = self.fork();
            let take = [ccxt::Value::Int(for_rows.into())];
            dispatch!(self, exchange => {
                let mut call = pin!(exchange.call_raw(method, args));
                // Polled once, each stands at the limiter: the call first, so
                // that what its rows cost holds up only those after it.
                match futures_util::poll!(&mut call) {
                    Poll::Ready(result) => result,
                    Poll::Pending => {
                        dispatch!(&limiter, limiter => {
                            let _ = futures_util::poll!(pin!(limiter.exchange.throttle(&take)));
                        });
                        call.await
                    }
                }
            })
        } else {
            dispatch!(self, exchange => exchange.call_raw(method, args).await)
        };
        if let Err(error) = &mut result {
            dispatch!(self, exchange => {
                keep_retry_after(error, &exchange.exchange.last_response_headers)
            });
        }
        if let Some(spending) = spending {
            spending.end(&result);
        }
        if let Some(turn) = turn {
            turn.end(&result);
        }
        result
    }
}

/// Adds to a refusal how long the exchange wants to be left alone: stock errors
/// have only the text of the answer.
pub(super) fn keep_retry_after(error: &mut ccxt::ExchangeError, headers: &ccxt::Value) {
    if !error.is("RateLimitExceeded") && !error.is("DDoSProtection") {
        return;
    }
    let header = ccxt::value::get_value_k(headers, "retry-after");
    if let Some(seconds) = header
        .as_str()
        .and_then(|text| text.trim().parse::<u64>().ok())
    {
        error.message.push_str(&format!("; retry after {seconds}s"));
    }
}

pub(in crate::exchanges::ccxt) fn exchange_error(
    venue: Venue,
    error: ccxt::ExchangeError,
) -> ExchangeError {
    let message = format!("{}: {error}", venue.public_id());
    if error.is("BadSymbol") {
        ExchangeError::BadSymbol(message)
    } else if error.is("BadResponse") || error.is("ChecksumError") {
        ExchangeError::UpstreamData(message)
    } else if error.is("NotSupported") {
        // Every catalog profile is source-qualified; this is a dispatch defect,
        // not permission to change the supported venue set on a failed request.
        ExchangeError::Internal(message)
    } else if error.is("RateLimitExceeded") {
        ExchangeError::UpstreamRateLimited(message)
    } else if error.kind == "NetworkError"
        && !error.message.starts_with(&format!("{} ", venue.ccxt_id()))
    {
        // Transport failures have the bare kind; HTTP statuses, rate limits and
        // DDoS protection have subclasses. A few API codes share the bare kind
        // (Aster -1001), but stock puts the exchange id before every API answer.
        ExchangeError::UpstreamConnection(message)
    } else {
        ExchangeError::UpstreamRequest(message)
    }
}

/// Whether the exchange refused a call for its rate. Some of Binance's refusals
/// (HTTP 429) are stock's `DDoSProtection`, which is kept only in the message.
pub(in crate::exchanges::ccxt) fn rate_limited(error: &ExchangeError) -> bool {
    match error {
        ExchangeError::UpstreamRateLimited(_) => true,
        ExchangeError::UpstreamRequest(message) => message.contains("[DDoSProtection]"),
        _ => false,
    }
}
