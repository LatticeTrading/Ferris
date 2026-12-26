use ccxt::{exchanges, types::Market, Params, TypedExchange};
use serde_json::{json, Map as JsonMap, Value as JsonValue};

use crate::exchanges::traits::ExchangeError;

use super::{CatalogScope, ProviderConfig, Venue};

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
        let value = Some(config.for_scope(venue, scope));
        // A core comes with a rate limiter of its own; use the exchange's.
        macro_rules! throttled {
            ($exchange:ident, $core:expr) => {{
                let mut core = $core;
                core.exchange.internals.throttle = config.throttle.clone();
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
    /// shares the HTTP connections and the exchange's rate limiter. `self` must
    /// not have failed a call: a core can be left half changed by one.
    pub(in crate::exchanges::ccxt) fn fork(&self) -> Self {
        macro_rules! fork {
            ($($exchange:ident $module:ident $core:ident,)+) => {
                match self {
                    $(Self::$exchange(source) => {
                        // Not `source.exchange.clone()`: stock has a method of
                        // that name. The derived clone resets the internals.
                        let mut exchange = Clone::clone(&source.exchange);
                        exchange.internals.throttle = source.internals.throttle.clone();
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
        if let Self::Hyperliquid(exchange) = self {
            if reload || exchange.markets().is_empty() {
                let response = exchange
                    .call_raw(
                        "public_post_info",
                        vec![ccxt::Value::from_json(&json!({"type":"spotMeta"}))],
                    )
                    .await?;
                let raw = response.to_json();
                let mut cached = JsonMap::new();
                for token in raw["tokens"].as_array().into_iter().flatten() {
                    let Some(index) = token["index"].as_u64() else {
                        continue;
                    };
                    let Some(name) = token["name"].as_str() else {
                        continue;
                    };
                    cached.insert(index.to_string(), JsonValue::String(name.to_string()));
                }
                exchange.set_options(Params::new().with_json(
                    "cachedCurrenciesById",
                    &JsonValue::Object(cached).to_string(),
                ));
            }
        }
        // Stock's fallible inherent method preserves acquisition errors rather
        // than presenting a failed load as an empty metadata snapshot.
        dispatch!(self, exchange => exchange.try_load_markets(reload).await)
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
    /// and normalizing aliases. KuCoin's top-level map includes spot-only keys.
    pub(in crate::exchanges::ccxt) fn has_market_timeframe(
        &self,
        market: &super::super::catalog::CatalogMarket,
        timeframe: &str,
    ) -> bool {
        if let Self::Kucoin(exchange) = self {
            if market.raw["contract"] == true {
                return super::super::stream::params::field(
                    &exchange.options,
                    &["timeframes", "swap", timeframe],
                )
                .as_i64()
                .is_some_and(|minutes| minutes > 0);
            }
        }
        self.has_timeframe(timeframe)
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

    pub(in crate::exchanges::ccxt) async fn call(
        &mut self,
        method: &str,
        args: Vec<ccxt::Value>,
    ) -> ccxt::Result<ccxt::Value> {
        dispatch!(self, exchange => exchange.call_raw(method, args).await)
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
    } else {
        ExchangeError::UpstreamRequest(message)
    }
}

/// Whether the exchange refused a call for its rate (HTTP 429, or a stock
/// mapping of the venue's own code). `exchange_error` keeps the stock kind only
/// in the message, as `[Kind]`.
pub(in crate::exchanges::ccxt) fn rate_limited(error: &ExchangeError) -> bool {
    matches!(error, ExchangeError::UpstreamRequest(message)
        if message.contains("[RateLimitExceeded]") || message.contains("[DDoSProtection]"))
}
