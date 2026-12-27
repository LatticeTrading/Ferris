use ccxt::{types::Market, Params, TypedExchange};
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

/// The market metadata one core loaded. Every field is a stock `Value`, so a
/// clone shares the tables; it stays on its owner thread like the core does.
#[derive(Clone)]
pub(in crate::exchanges::ccxt) struct MarketState {
    markets: ccxt::Value,
    markets_by_id: ccxt::Value,
    symbols: ccxt::Value,
    ids: ccxt::Value,
    currencies: ccxt::Value,
    currencies_by_id: ccxt::Value,
    base_currencies: ccxt::Value,
    quote_currencies: ccxt::Value,
    codes: ccxt::Value,
    /// Stock keeps some lookup tables here (Hyperliquid's token names,
    /// Extended's numeric currency ids, Bitfinex's margin ids).
    options: ccxt::Value,
}

impl MarketState {
    fn of(core: &ccxt::exchange::Exchange) -> Self {
        Self {
            markets: core.markets.clone(),
            markets_by_id: core.markets_by_id.clone(),
            symbols: core.symbols.clone(),
            ids: core.ids.clone(),
            currencies: core.currencies.clone(),
            currencies_by_id: core.currencies_by_id.clone(),
            base_currencies: core.baseCurrencies.clone(),
            quote_currencies: core.quoteCurrencies.clone(),
            codes: core.codes.clone(),
            options: core.options.clone(),
        }
    }

    fn install(&self, core: &mut ccxt::exchange::Exchange) {
        core.markets = self.markets.clone();
        core.markets_by_id = self.markets_by_id.clone();
        core.symbols = self.symbols.clone();
        core.ids = self.ids.clone();
        core.currencies = self.currencies.clone();
        core.currencies_by_id = self.currencies_by_id.clone();
        core.baseCurrencies = self.base_currencies.clone();
        core.quoteCurrencies = self.quote_currencies.clone();
        core.codes = self.codes.clone();
        core.options = self.options.clone();
    }
}

impl Provider {
    /// A core without markets; `load_markets` must succeed before it serves data.
    pub(in crate::exchanges::ccxt) fn new(
        venue: Venue,
        scope: CatalogScope,
        config: &ProviderConfig,
    ) -> Self {
        Self::build(venue, scope, config, None)
    }

    /// A core that serves data without I/O, from markets another core of the
    /// same venue, scope and configuration loaded.
    pub(in crate::exchanges::ccxt) fn seeded(
        venue: Venue,
        scope: CatalogScope,
        config: &ProviderConfig,
        markets: &MarketState,
    ) -> Self {
        Self::build(venue, scope, config, Some(markets))
    }

    fn build(
        venue: Venue,
        scope: CatalogScope,
        config: &ProviderConfig,
        markets: Option<&MarketState>,
    ) -> Self {
        use ccxt::exchanges;
        let config = Some(config.for_scope(venue, scope));
        macro_rules! wrap {
            ($exchange:ident, $core:expr) => {{
                let mut core = $core;
                if let Some(markets) = markets {
                    markets.install(&mut core.exchange);
                }
                Self::$exchange(ccxt::$exchange::from_core(core))
            }};
        }
        match venue {
            Venue::Binance => wrap!(Binance, exchanges::binance::BinanceCore::new(config)),
            Venue::Bybit => wrap!(Bybit, exchanges::bybit::BybitCore::new(config)),
            Venue::Hyperliquid => wrap!(
                Hyperliquid,
                exchanges::hyperliquid::HyperliquidCore::new(config)
            ),
            Venue::Lighter => wrap!(Lighter, exchanges::lighter::LighterCore::new(config)),
            Venue::Aster => wrap!(Aster, exchanges::aster::AsterCore::new(config)),
            Venue::Apex => wrap!(Apex, exchanges::apex::ApexCore::new(config)),
            Venue::Bitfinex => wrap!(Bitfinex, exchanges::bitfinex::BitfinexCore::new(config)),
            Venue::Kucoin => wrap!(Kucoin, exchanges::kucoin::KucoinCore::new(config)),
            Venue::Nado => wrap!(Nado, exchanges::nado::NadoCore::new(config)),
            Venue::Extended => wrap!(Extended, super::super::venues::extended::rest_core(config)),
        }
    }

    pub(in crate::exchanges::ccxt) fn market_state(&self) -> MarketState {
        dispatch!(self, exchange => MarketState::of(&exchange.exchange))
    }

    /// Load metadata into a core made by [`Provider::new`]. A refresh uses a new
    /// core too: this future may be dropped mid-call, which leaves stock's
    /// dispatch guard set, and a core in that state answers a later reload with
    /// its old markets.
    pub(in crate::exchanges::ccxt) async fn load_markets(&mut self) -> ccxt::Result<Vec<Market>> {
        if let Self::Hyperliquid(exchange) = self {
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
        // Stock's fallible inherent method preserves acquisition errors rather
        // than presenting a failed load as an empty metadata snapshot.
        dispatch!(self, exchange => exchange.try_load_markets(false).await)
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
