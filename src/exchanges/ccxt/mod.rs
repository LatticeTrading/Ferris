//! Stock CCXT snapshots, statistics, and realtime behind isolated acquisition owners.

#![forbid(unsafe_code)]

mod book;
mod capabilities;
mod catalog;
mod catalogs;
mod convert;
mod liquidations;
mod live;
mod owner;
mod pool;
mod rest;
mod statistics;
pub(crate) mod statistics_profile;
mod stream;
mod sweeps;
mod venue;
mod venues;

pub use catalog::{Catalog, CatalogMarket};
pub(crate) use liquidations::{Execution, Markets as LiquidationMarkets};
pub use owner::{CatalogSnapshot, CcxtService};
pub(crate) use stream::PreparedTopic;
pub use venue::{CatalogScope, Venue};

use crate::exchanges::{
    open_interest::Sweep,
    traits::{ExchangeError, MarketDataExchange, MarketStatsSource},
};
use crate::impact::{self, Impact, ImpactError};
use crate::models::{
    CcxtOhlcv, CcxtOrderBook, CcxtTicker, CcxtTrade, FetchMarketStatsParams, FetchMarketsParams,
    FetchOhlcvParams, FetchOrderBookParams, FetchTickersParams, FetchTradesParams, MarketCatalog,
    MarketStatsCapabilities, Timeframes, UnifiedMarketType,
};
use crate::orderbook::BookPolicy;
use async_trait::async_trait;
use rest::{SnapshotRequest, SnapshotResponse};
use serde_json::Value;
use std::sync::{Arc, OnceLock};

impl CcxtService {
    /// The catalog that lists the market of a Ferris market id.
    pub(crate) async fn catalog_of(
        &self,
        venue: Venue,
        product: UnifiedMarketType,
        category: Option<&str>,
    ) -> Result<Arc<CatalogSnapshot>, ExchangeError> {
        let scope = catalog::catalog_scope(
            venue,
            &serde_json::json!({"type": product, "category": category}),
        )?;
        self.catalog(venue, scope).await
    }
}

impl CatalogMarket {
    /// What the exchange's amounts of this market count.
    pub(crate) fn amounts(&self, venue: Venue) -> BookPolicy {
        book::policy(venue, self, 0)
    }
}

pub struct CcxtExchange {
    venue: Venue,
    service: CcxtService,
    /// Read from stock's tables when first asked for.
    timeframes: OnceLock<Timeframes>,
}

impl CcxtExchange {
    pub fn new(venue: Venue, service: CcxtService) -> Self {
        Self {
            venue,
            service,
            timeframes: OnceLock::new(),
        }
    }
}

/// Levels a side to read for the cost of an order. Binance and Aster charge a
/// deeper book more of their limit; from the last ones it is all they give.
fn impact_depth(venue: Venue, scope: CatalogScope) -> usize {
    match venue {
        Venue::Bybit if scope == CatalogScope::Option => {
            venues::bybit::rest::OPTION_LEVELS as usize
        }
        Venue::Bybit | Venue::Extended => 1_000,
        Venue::Binance | Venue::Aster => 500,
        Venue::Bitfinex => 250,
        Venue::Apex => 200,
        Venue::Kucoin | Venue::Lighter | Venue::Nado => 100,
        Venue::Hyperliquid => 20,
    }
}

#[async_trait]
impl MarketDataExchange for CcxtExchange {
    fn id(&self) -> &'static str {
        self.venue.public_id()
    }

    fn capabilities(&self) -> crate::models::ExchangeDataCapabilities {
        let timeframes = self
            .timeframes
            .get_or_init(|| venues::timeframes(self.venue));
        venues::data_capabilities(self.venue).with_timeframes(timeframes.clone())
    }

    fn market_stats_source(&self) -> Option<&dyn MarketStatsSource> {
        Some(self)
    }

    fn realtime_limits(&self) -> Option<crate::models::RealtimeLimits> {
        Some(crate::models::RealtimeLimits {
            max_upstream_connections: live::owner_budget(self.venue),
            max_feeds_per_connection: live::feeds_per_owner(self.venue),
            global_max_upstream_connections: live::MAX_OWNERS,
        })
    }

    async fn fetch_markets(
        &self,
        params: FetchMarketsParams,
    ) -> Result<MarketCatalog, ExchangeError> {
        rest::validate_params(self.venue, rest::Operation::Markets, &params.params)?;
        let scope = catalog::catalog_scope(self.venue, &params.params)?;
        let snapshot = self.service.catalog(self.venue, scope).await?;
        let rows = snapshot.catalog.select(&params)?;
        Ok(MarketCatalog {
            markets: rows.into_iter().cloned().collect(),
            timestamp: snapshot.timestamp,
        })
    }

    async fn fetch_trades(
        &self,
        params: FetchTradesParams,
    ) -> Result<Vec<CcxtTrade>, ExchangeError> {
        match self
            .service
            .snapshot(self.venue, SnapshotRequest::Trades(params))
            .await?
        {
            SnapshotResponse::Trades(rows) => Ok(rows),
            _ => unreachable!("owner returns the requested snapshot variant"),
        }
    }

    async fn fetch_ohlcv(&self, params: FetchOhlcvParams) -> Result<Vec<CcxtOhlcv>, ExchangeError> {
        match self
            .service
            .snapshot(self.venue, SnapshotRequest::Ohlcv(params))
            .await?
        {
            SnapshotResponse::Ohlcv(rows) => Ok(rows),
            _ => unreachable!("owner returns the requested snapshot variant"),
        }
    }

    async fn fetch_order_book(
        &self,
        params: FetchOrderBookParams,
    ) -> Result<CcxtOrderBook, ExchangeError> {
        match self
            .service
            .snapshot(self.venue, SnapshotRequest::Book(params))
            .await?
        {
            SnapshotResponse::Book(book) => Ok(book),
            _ => unreachable!("owner returns the requested snapshot variant"),
        }
    }

    async fn fetch_impact(&self, symbol: &str, params: &Value) -> Result<Impact, ImpactError> {
        let depth = impact_depth(self.venue, catalog::catalog_scope(self.venue, params)?);
        let request = impact::book_request(symbol, params, Some(depth));
        let mut book = self.fetch_order_book(request.clone()).await?;
        let mut impact = Impact::of_book(&book)?;
        if self.venue == Venue::Hyperliquid {
            // 20 levels of a tick each often end before the largest size does.
            // With fewer digits each level is ten times as wide.
            for figures in [4, 3] {
                if impact.is_complete() {
                    break;
                }
                let mut request = request.clone();
                request.params["nSigFigs"] = figures.into();
                // What the finer books say holds without this one.
                let Ok(wider) = self.fetch_order_book(request).await else {
                    break;
                };
                if impact::widen(&mut book, &wider).is_err() {
                    break;
                }
                impact = Impact::of_book(&book)?;
            }
        }
        Ok(impact)
    }
    async fn fetch_tickers(
        &self,
        _params: FetchTickersParams,
    ) -> Result<Vec<CcxtTicker>, ExchangeError> {
        Err(ExchangeError::UnsupportedFeature(
            "fetchTickers is not exposed by the native facade for stock CCXT venues".into(),
        ))
    }
}

#[async_trait]
impl MarketStatsSource for CcxtExchange {
    fn normalize_params(&self, input: &Value) -> Result<Value, ExchangeError> {
        statistics_profile::normalize_params(self.venue, input)
    }

    fn acquisition_params(&self, params: &Value) -> Value {
        statistics_profile::acquisition_params(self.venue, params)
    }

    fn acquisition(&self, topic: &crate::models::MarketStatsTopic) -> Value {
        statistics_profile::acquisition(self.venue, topic)
    }

    fn catalog_source(&self) -> &'static str {
        statistics_profile::catalog_source(self.venue)
    }

    fn catalog_products(&self, params: &Value) -> &'static [crate::models::UnifiedMarketType] {
        statistics_profile::catalog_products(
            self.venue,
            statistics_profile::scope(self.venue, params)
                .unwrap_or(crate::exchanges::ccxt::CatalogScope::Default),
        )
    }

    fn selection_matches(
        &self,
        product: crate::models::UnifiedMarketType,
        category: Option<&str>,
        dex: Option<&str>,
        native_id: &str,
        params: &Value,
    ) -> bool {
        statistics_profile::selection_matches(self.venue, product, category, dex, native_id, params)
    }

    fn capabilities(&self) -> MarketStatsCapabilities {
        statistics_profile::capabilities(self.venue)
    }

    fn open_interest_sweep(&self, params: &Value) -> Option<&Sweep> {
        let scope = statistics_profile::scope(self.venue, params).ok()?;
        self.service.open_interest_sweep(self.venue, scope)
    }

    async fn fetch_market_stats(
        &self,
        params: FetchMarketStatsParams,
    ) -> Result<crate::market_stats::MarketStatsSourceSnapshot, ExchangeError> {
        self.service.statistics(self.venue, params).await
    }

    async fn subscribe_market_stats(
        &self,
    ) -> Result<Option<crate::realtime::RealtimeSubscription>, ExchangeError> {
        self.service.subscribe_statistics(self.venue).await
    }
}
