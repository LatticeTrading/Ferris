use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FetchMarketsRequest {
    #[serde(default = "default_exchange")]
    pub exchange: String,
    #[serde(default)]
    pub params: Value,
    #[serde(default)]
    pub include_inactive: bool,
}

#[derive(Debug, Clone)]
pub struct FetchMarketsParams {
    pub params: Value,
    pub include_inactive: bool,
}

impl FetchMarketsRequest {
    pub fn into_params(self) -> FetchMarketsParams {
        FetchMarketsParams {
            params: self.params,
            include_inactive: self.include_inactive,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FetchMarketStatsRequest {
    #[serde(default = "default_exchange")]
    pub exchange: String,
    pub market_ids: Option<Vec<String>>,
    pub fields: Option<Vec<MarketStatsFieldName>>,
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Clone)]
pub struct FetchMarketStatsParams {
    pub params: Value,
    /// Union of selected Binance markets that currently need a singular observation.
    /// Other venues acquire their bulk interest alongside the shared ticker source.
    pub open_interest_market_ids: Vec<String>,
    /// False for new singular demand between the shared bulk polling deadlines.
    pub include_bulk: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FetchTradesRequest {
    #[serde(default = "default_exchange")]
    pub exchange: String,
    pub symbol: String,
    pub since: Option<u64>,
    pub limit: Option<usize>,
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FetchTradesParams {
    pub symbol: String,
    pub since: Option<u64>,
    pub limit: Option<usize>,
    pub params: Value,
}

impl FetchTradesRequest {
    pub fn into_params(self) -> FetchTradesParams {
        FetchTradesParams {
            symbol: self.symbol,
            since: self.since,
            limit: self.limit,
            params: self.params,
        }
    }
}
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FetchOhlcvRequest {
    #[serde(default = "default_exchange")]
    pub exchange: String,
    pub symbol: String,
    pub timeframe: Option<String>,
    pub since: Option<u64>,
    pub limit: Option<usize>,
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FetchOhlcvParams {
    pub symbol: String,
    pub timeframe: Option<String>,
    pub since: Option<u64>,
    pub limit: Option<usize>,
    pub params: Value,
}

impl FetchOhlcvRequest {
    pub fn into_params(self) -> FetchOhlcvParams {
        FetchOhlcvParams {
            symbol: self.symbol,
            timeframe: self.timeframe,
            since: self.since,
            limit: self.limit,
            params: self.params,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FetchTickersRequest {
    #[serde(default = "default_exchange")]
    pub exchange: String,
    pub symbols: Option<Vec<String>>,
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Clone)]
pub struct FetchTickersParams {
    pub symbols: Option<Vec<String>>,
    pub params: Value,
}

impl FetchTickersRequest {
    pub fn into_params(self) -> FetchTickersParams {
        FetchTickersParams {
            symbols: self.symbols,
            params: self.params,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FetchOrderBookRequest {
    #[serde(default = "default_exchange")]
    pub exchange: String,
    pub symbol: String,
    pub limit: Option<usize>,
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FetchOrderBookParams {
    pub symbol: String,
    pub limit: Option<usize>,
    pub params: Value,
}

impl FetchOrderBookRequest {
    pub fn into_params(self) -> FetchOrderBookParams {
        FetchOrderBookParams {
            symbol: self.symbol,
            limit: self.limit,
            params: self.params,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CcxtTrade {
    pub info: Value,
    pub amount: Option<f64>,
    pub datetime: Option<String>,
    pub id: Option<String>,
    pub order: Option<String>,
    pub price: Option<f64>,
    pub timestamp: Option<u64>,
    #[serde(rename = "type")]
    pub trade_type: Option<String>,
    pub side: Option<String>,
    pub symbol: Option<String>,
    pub taker_or_maker: Option<String>,
    pub cost: Option<f64>,
    pub fee: Option<CcxtFee>,
    /// Present only on a print the venue itself identifies as forced. `type`
    /// stays the stock order type; nothing here is inferred from counterparties.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub forced: Option<ForcedTradeKind>,
}

/// Venue-declared forced execution of a public print.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ForcedTradeKind {
    /// The venue's liquidation engine closed a position.
    Liquidation,
    /// Auto-deleveraging against a counterparty, where the venue distinguishes it.
    Deleverage,
}

/// One forced execution on the `liquidations` realtime channel. Nothing is
/// inferred: a row exists only where the venue publishes a liquidation event
/// or flags the print itself.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Liquidation {
    pub exchange: String,
    /// Catalog identity; null when the venue reports a market that the loaded
    /// catalog does not (yet) contain.
    pub market_id: Option<String>,
    pub exchange_market_id: String,
    /// Catalog display symbol (`BASE/QUOTE`), null with `market_id`.
    pub symbol: Option<String>,
    pub kind: ForcedTradeKind,
    /// Side of the forced order (`buy` or `sell`).
    pub side: Option<String>,
    /// Position the forced order closed (`long` or `short`). Null for a
    /// deleverage print, which reduces both counterparties.
    pub position_side: Option<String>,
    /// Null when the venue publishes no price for the event (a Lighter
    /// deleverage print reports `0.00`); never derived from the notional.
    pub price: Option<f64>,
    pub price_type: LiquidationPriceType,
    pub amount: f64,
    pub amount_unit: crate::orderbook::AmountUnit,
    pub amount_currency: Option<String>,
    /// Quote notional: venue-supplied, or `amount` at `price` through a
    /// verified unit/multiplier. Null when neither is available.
    pub notional: Option<f64>,
    pub notional_currency: Option<String>,
    pub timestamp: Option<u64>,
    pub datetime: Option<String>,
    pub id: Option<String>,
    pub info: Value,
}

/// What `Liquidation::price` is, since venues publish different prices.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LiquidationPriceType {
    /// Price of the flagged print itself.
    Fill,
    /// Average fill price of the liquidation order.
    AverageFill,
    /// Bankruptcy price of the liquidated position, not an execution price.
    Bankruptcy,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CcxtTicker {
    pub info: Value,
    pub symbol: String,
    pub timestamp: Option<u64>,
    pub datetime: Option<String>,
    pub high: Option<f64>,
    pub low: Option<f64>,
    pub bid: Option<f64>,
    pub bid_volume: Option<f64>,
    pub ask: Option<f64>,
    pub ask_volume: Option<f64>,
    pub vwap: Option<f64>,
    pub open: Option<f64>,
    pub close: Option<f64>,
    pub last: Option<f64>,
    pub previous_close: Option<f64>,
    pub change: Option<f64>,
    pub percentage: Option<f64>,
    pub average: Option<f64>,
    pub base_volume: Option<f64>,
    pub quote_volume: Option<f64>,
}
#[derive(Debug, Clone, Serialize)]
pub struct CcxtFee {
    pub currency: Option<String>,
    pub cost: Option<f64>,
    pub rate: Option<f64>,
}

pub type CcxtOhlcv = (u64, f64, f64, f64, f64, Option<f64>);

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CcxtOrderBook {
    pub asks: Vec<(f64, f64)>,
    pub bids: Vec<(f64, f64)>,
    pub datetime: Option<String>,
    pub timestamp: Option<u64>,
    pub nonce: Option<u64>,
    pub symbol: Option<String>,
    #[serde(flatten)]
    pub metadata: crate::orderbook::BookMetadata,
    #[serde(skip)]
    pub(crate) amount_policy: Option<crate::orderbook::BookPolicy>,
    #[serde(skip)]
    pub(crate) base_view: std::sync::OnceLock<
        Result<std::sync::Arc<CcxtOrderBook>, crate::exchanges::traits::ExchangeError>,
    >,
}

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UnifiedMarketType {
    Spot,
    Future,
    Perp,
    Option,
}

/// What kind of thing a market is priced on, as its venue files it. ETFs and
/// tokenized shares are stocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AssetClass {
    Crypto,
    Stock,
    Index,
    Commodity,
    Fx,
    PreIpo,
    Rates,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct UnifiedMarketInfo {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw_symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exchange_symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_rfq: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_off_hours: Option<bool>,
    /// Venue-native metadata preserved verbatim by native adapters (catalog
    /// responses only; statistics rows omit it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnifiedMarket {
    pub exchange: String,
    pub symbol: String,
    pub base: String,
    pub quote: String,
    #[serde(rename = "type")]
    pub market_type: UnifiedMarketType,
    /// `None`, sent as null, where the venue does not say.
    pub asset_class: Option<AssetClass>,
    /// When the contract settles, in ms. `None`, sent as null, for what does
    /// not expire: spot and perpetuals, even one about to be delisted.
    pub expiry: Option<i64>,
    pub active: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_order_size: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tick_size: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contract_size: Option<f64>,
    /// In the catalog alone; statistics rows omit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fees: Option<Fees>,
    pub info: UnifiedMarketInfo,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    pub identity: Option<MarketIdentity>,
}

/// A venue's market rows and when they were received from it, which can be a
/// while before the request that reads them.
#[derive(Debug, Clone)]
pub struct MarketCatalog {
    pub markets: Vec<UnifiedMarket>,
    pub timestamp: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FetchMarketsResponse {
    pub exchange: String,
    pub markets: Vec<UnifiedMarket>,
    pub timestamp: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketIdentity {
    pub market_id: String,
    pub exchange_market_id: String,
    pub category: Option<String>,
    pub dex: Option<String>,
    pub contract_type: Option<String>,
    pub settle: Option<String>,
    pub settlement_asset_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MarketStatsFieldName {
    Funding,
    IndexPrice,
    LastPrice,
    LastSettledFunding,
    MarkPrice,
    OpenInterest,
    PriceChange24h,
    Volume24h,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketStatsScope {
    pub exchange: String,
    pub params: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketStatsTopic {
    pub exchange: String,
    pub params: Value,
    pub market_ids: Option<Vec<String>>,
    pub fields: Vec<MarketStatsFieldName>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketStatsSnapshot {
    pub timestamp: u64,
    pub scope: MarketStatsScope,
    pub markets: Vec<MarketStatsRow>,
    pub coverage: MarketStatsCoverage,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketStatsRow {
    #[serde(flatten)]
    pub market: UnifiedMarket,
    pub fields: BTreeMap<MarketStatsFieldName, MarketStatsField>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketStatsCoverage {
    pub expected_markets: Option<usize>,
    pub returned_markets: usize,
    pub enumeration_complete: bool,
    pub source_failures: Vec<MarketStatsSourceFailure>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketStatsSourceFailure {
    pub source: String,
    pub reason: String,
    pub message: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MarketStatsFieldState {
    Available,
    NotApplicable,
    Unsupported,
    Unavailable,
    Stale,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketStatsField {
    pub state: MarketStatsFieldState,
    pub value: Option<MarketStatsValue>,
    pub reason: Option<String>,
    pub exchange_timestamp: Option<u64>,
    pub received_timestamp: Option<u64>,
    pub source: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum MarketStatsValue {
    Funding(FundingValue),
    Price(PriceValue),
    Volume24h(Volume24hValue),
    OpenInterest(OpenInterestValue),
    PriceChange24h(PriceChange24hValue),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Volume24hValue {
    #[serde(with = "nullable_finite_number")]
    pub base_volume: Option<f64>,
    #[serde(with = "nullable_finite_number")]
    pub quote_volume: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OpenInterestValue {
    #[serde(with = "nullable_finite_number")]
    pub open_interest_amount: Option<f64>,
    #[serde(with = "nullable_finite_number")]
    pub open_interest_value: Option<f64>,
}

/// Rolling 24h price statistics from one venue ticker observation. Members the
/// venue does not publish stay null; Ferris derives none of them.
/// `change_percent` is in percent (`5.3` means +5.3%) of the last traded price
/// against the price at the start of the window; `open_price` is that start
/// price and `previous_close_price` the last trade before the window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PriceChange24hValue {
    #[serde(with = "nullable_finite_number")]
    pub change_percent: Option<f64>,
    #[serde(with = "nullable_finite_number")]
    pub high_price: Option<f64>,
    #[serde(with = "nullable_finite_number")]
    pub low_price: Option<f64>,
    #[serde(with = "nullable_finite_number")]
    pub open_price: Option<f64>,
    #[serde(with = "nullable_finite_number")]
    pub previous_close_price: Option<f64>,
}

// `with` makes each key required even when its value is null. Reject non-finite
// values on both sides rather than letting JSON silently turn them into null.
mod nullable_finite_number {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(value: &Option<f64>, serializer: S) -> Result<S::Ok, S::Error> {
        if value.is_some_and(|value| !value.is_finite()) {
            return Err(serde::ser::Error::custom("metric number must be finite"));
        }
        value.serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<f64>, D::Error> {
        let value = Option::<f64>::deserialize(deserializer)?;
        if value.is_some_and(|value| !value.is_finite()) {
            return Err(serde::de::Error::custom("metric number must be finite"));
        }
        Ok(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FundingRateUnit {
    DecimalFraction,
    Percent,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FundingRateEquivalents {
    pub one_hour_percent: String,
    pub eight_hour_percent: String,
    pub one_day_percent: String,
    pub annualized_percent: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FundingKind {
    Estimate,
    Settled,
    CurrentUnclassified,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FundingValue {
    pub rate: String,
    pub rate_unit: FundingRateUnit,
    pub kind: FundingKind,
    pub rate_interval_ms: Option<u64>,
    pub payment_interval_ms: Option<u64>,
    pub payment_timestamp: Option<u64>,
    pub next_payment_timestamp: Option<u64>,
    pub equivalents: Option<FundingRateEquivalents>,
}

impl FundingValue {
    pub fn new(
        rate: String,
        rate_unit: FundingRateUnit,
        kind: FundingKind,
        rate_interval_ms: Option<u64>,
        payment_interval_ms: Option<u64>,
        payment_timestamp: Option<u64>,
        next_payment_timestamp: Option<u64>,
    ) -> Self {
        let equivalents = rate_interval_ms
            .and_then(|interval_ms| funding_rate_equivalents(&rate, rate_unit, interval_ms));
        Self {
            rate,
            rate_unit,
            kind,
            rate_interval_ms,
            payment_interval_ms,
            payment_timestamp,
            next_payment_timestamp,
            equivalents,
        }
    }
}

fn funding_rate_equivalents(
    rate: &str,
    unit: FundingRateUnit,
    interval_ms: u64,
) -> Option<FundingRateEquivalents> {
    use rust_decimal::Decimal;
    use std::str::FromStr;

    if interval_ms == 0 {
        return None;
    }
    let native = Decimal::from_str(rate).ok()?;
    let percent = match unit {
        FundingRateUnit::DecimalFraction => native.checked_mul(Decimal::from(100u64))?,
        FundingRateUnit::Percent => native,
    };
    let hourly = percent
        .checked_mul(Decimal::from(3_600_000u64))?
        .checked_div(Decimal::from(interval_ms))?;
    let eight_hour = hourly.checked_mul(Decimal::from(8u64))?;
    let daily = hourly.checked_mul(Decimal::from(24u64))?;
    let annualized = hourly.checked_mul(Decimal::from(8_760u64))?;
    Some(FundingRateEquivalents {
        one_hour_percent: hourly.to_string(),
        eight_hour_percent: eight_hour.to_string(),
        one_day_percent: daily.to_string(),
        annualized_percent: annualized.to_string(),
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PriceValue {
    pub amount: String,
    pub base_asset: String,
    pub quote_asset: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CapabilitiesResponse {
    pub exchanges: Vec<ExchangeCapabilities>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExchangeCapabilities {
    pub exchange: String,
    pub features: ExchangeDataCapabilities,
    pub market_stats: MarketStatsCapabilities,
    /// What `GET /v1/market-history` has, by metric.
    pub history: BTreeMap<HistoryMetric, HistoryCapability>,
    /// Admission limits of the shared realtime acquisition. `null` for an
    /// adapter that manages its own upstream connections.
    #[serde(default)]
    pub realtime_limits: Option<RealtimeLimits>,
}

/// The figures of `GET /v1/market-history`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum HistoryMetric {
    Funding,
    OpenInterest,
    Premium,
    LongShortAccounts,
    LongShortTopAccounts,
    LongShortTopPositions,
    MarginPositions,
    Liquidations,
}

impl HistoryMetric {
    pub const ALL: [Self; 8] = [
        Self::Funding,
        Self::OpenInterest,
        Self::Premium,
        Self::LongShortAccounts,
        Self::LongShortTopAccounts,
        Self::LongShortTopPositions,
        Self::MarginPositions,
        Self::Liquidations,
    ];
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistoryCapability {
    pub state: CapabilityState,
    pub reason: Option<String>,
    /// The exchange's or the recorder's earliest time, ms. A market may begin
    /// later.
    pub from: Option<i64>,
    /// Only those the source fills. Empty for funding, which takes none.
    pub intervals: Vec<String>,
    pub products: Vec<UnifiedMarketType>,
}

/// How much realtime acquisition one venue may hold for all clients together.
/// A subscription that needs a connection beyond the venue's budget fails with
/// `SUBSCRIBE_FAILED` naming the venue; other venues are unaffected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RealtimeLimits {
    /// Upstream connections this venue may hold at once.
    pub max_upstream_connections: usize,
    /// Distinct feeds (market and channel) one of those connections carries:
    /// `1` where the venue needs a connection per feed.
    pub max_feeds_per_connection: usize,
    /// Ceiling for all venues of the shared acquisition together. The venue
    /// budgets sum to at most this.
    pub global_max_upstream_connections: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExchangeDataCapabilities {
    pub fetch_markets: DataCapability,
    pub fetch_tickers: DataCapability,
    pub fetch_trades: DataCapability,
    pub fetch_ohlcv: DataCapability,
    pub fetch_order_book: DataCapability,
    pub fetch_market_stats: DataCapability,
    pub realtime: RealtimeCapabilities,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RealtimeCapabilities {
    pub trades: RealtimeCapability,
    pub orderbook: RealtimeCapability,
    pub ohlcv: RealtimeCapability,
    pub marketstats: RealtimeCapability,
    #[serde(default = "RealtimeCapability::liquidations_not_implemented")]
    pub liquidations: RealtimeCapability,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DataCapability {
    pub state: CapabilityState,
    pub reason: Option<CapabilityReason>,
    pub message: Option<String>,
    pub supported_products: Vec<UnifiedMarketType>,
    pub market_scope: MarketScope,
    /// On candles alone; empty where there are none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeframes: Option<Timeframes>,
}

/// The names of the candle intervals each product accepts, shortest first.
pub type Timeframes = BTreeMap<UnifiedMarketType, Vec<String>>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RealtimeCapability {
    pub state: CapabilityState,
    pub reason: Option<CapabilityReason>,
    pub message: Option<String>,
    pub supported_products: Vec<UnifiedMarketType>,
    pub market_scope: MarketScope,
    pub mode: Option<RealtimeMode>,
    pub poll_interval_ms: Option<u64>,
    /// How a client may ask for the channel's updates, on `orderbook` alone:
    /// whole books, or whole once and then what changed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub update_modes: Vec<UpdateMode>,
    /// On candles alone; empty where there are none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeframes: Option<Timeframes>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum UpdateMode {
    Snapshot,
    Delta,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityReason {
    AdapterNotImplemented,
    VenueDataUnavailable,
    UnsupportedProduct,
    UnsupportedMarketScope,
    IndicativeQuotesOnly,
    UpstreamTransportUnavailable,
    UpstreamWebsocketUnavailable,
    RequiresAuthentication,
    NotApplicable,
    PartialSupport,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MarketScope {
    Catalog,
    AllMarkets,
    SelectedMarkets,
    MarketSpecific,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RealtimeMode {
    Polling,
    Websocket,
    Hybrid,
}

impl DataCapability {
    pub fn supported(products: Vec<UnifiedMarketType>, market_scope: MarketScope) -> Self {
        Self {
            state: CapabilityState::Supported,
            reason: None,
            message: None,
            supported_products: products,
            market_scope,
            timeframes: None,
        }
    }

    pub fn unsupported(reason: CapabilityReason, message: impl Into<String>) -> Self {
        Self {
            state: CapabilityState::Unsupported,
            reason: Some(reason),
            message: Some(message.into()),
            supported_products: Vec::new(),
            market_scope: MarketScope::MarketSpecific,
            timeframes: None,
        }
    }
}

impl RealtimeCapability {
    /// Default for an adapter that declares no liquidation source.
    pub fn liquidations_not_implemented() -> Self {
        Self::unsupported(
            CapabilityReason::AdapterNotImplemented,
            "no public liquidation source is implemented for this adapter",
        )
    }

    /// A supported capability whose `message` discloses a limit of the source.
    pub fn disclosed(mut self, state: CapabilityState, message: impl Into<String>) -> Self {
        self.state = state;
        if state == CapabilityState::Partial {
            self.reason = Some(CapabilityReason::PartialSupport);
        }
        self.message = Some(message.into());
        self
    }

    pub fn supported(
        products: Vec<UnifiedMarketType>,
        market_scope: MarketScope,
        mode: RealtimeMode,
        poll_interval_ms: Option<u64>,
    ) -> Self {
        Self {
            state: CapabilityState::Supported,
            reason: None,
            message: None,
            supported_products: products,
            market_scope,
            mode: Some(mode),
            poll_interval_ms,
            update_modes: Vec::new(),
            timeframes: None,
        }
    }

    pub fn unsupported(reason: CapabilityReason, message: impl Into<String>) -> Self {
        Self {
            state: CapabilityState::Unsupported,
            reason: Some(reason),
            message: Some(message.into()),
            supported_products: Vec::new(),
            market_scope: MarketScope::MarketSpecific,
            mode: None,
            poll_interval_ms: None,
            update_modes: Vec::new(),
            timeframes: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CapabilityState {
    Supported,
    Partial,
    Unsupported,
    NotApplicable,
}

impl ExchangeDataCapabilities {
    /// State the candle intervals, on history and on the live channel, as far
    /// as each is supported.
    pub fn with_timeframes(mut self, timeframes: Timeframes) -> Self {
        let of = |state| match state {
            CapabilityState::Supported | CapabilityState::Partial => timeframes.clone(),
            CapabilityState::Unsupported | CapabilityState::NotApplicable => Timeframes::new(),
        };
        self.fetch_ohlcv.timeframes = Some(of(self.fetch_ohlcv.state));
        self.realtime.ohlcv.timeframes = Some(of(self.realtime.ohlcv.state));
        self
    }

    pub fn unsupported() -> Self {
        let unsupported = || DataCapability {
            state: CapabilityState::Unsupported,
            reason: Some(CapabilityReason::AdapterNotImplemented),
            message: Some("operation is not implemented by this adapter".into()),
            supported_products: Vec::new(),
            market_scope: MarketScope::MarketSpecific,
            timeframes: None,
        };
        let realtime = || RealtimeCapability {
            state: CapabilityState::Unsupported,
            reason: Some(CapabilityReason::AdapterNotImplemented),
            message: Some("realtime operation is not implemented by this adapter".into()),
            supported_products: Vec::new(),
            market_scope: MarketScope::MarketSpecific,
            mode: None,
            poll_interval_ms: None,
            update_modes: Vec::new(),
            timeframes: None,
        };
        Self {
            fetch_markets: unsupported(),
            fetch_tickers: unsupported(),
            fetch_trades: unsupported(),
            fetch_ohlcv: unsupported(),
            fetch_order_book: unsupported(),
            fetch_market_stats: unsupported(),
            realtime: RealtimeCapabilities {
                trades: realtime(),
                orderbook: realtime(),
                ohlcv: realtime(),
                marketstats: realtime(),
                liquidations: realtime(),
            },
        }
        .with_timeframes(Timeframes::new())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FeatureCapability {
    pub state: CapabilityState,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub enum MarketStatsCapabilities {
    Supported(MarketStatsSupportedCapabilities),
    Unsupported { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketStatsSupportedCapabilities {
    pub scope: MarketStatsScope,
    pub all_markets: MarketStatsAllMarketsCapability,
    pub selected_markets: MarketStatsSelectedMarketsCapability,
    pub fields: BTreeMap<UnifiedMarketType, BTreeMap<MarketStatsFieldName, FeatureCapability>>,
    pub upstream_mode: String,
    pub poll_interval_ms: u64,
    pub stale_after_ms: u64,
    /// Only the fields that differ from `stale_after_ms`.
    #[serde(default)]
    pub field_stale_after_ms: BTreeMap<MarketStatsFieldName, u64>,
    pub ws: MarketStatsWsCapability,
    pub funding_kinds: Vec<FundingKind>,
    pub rate_interval_ms: Option<u64>,
    pub payment_interval_ms: Option<u64>,
    pub limitations: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketStatsAllMarketsCapability {
    pub types: Vec<UnifiedMarketType>,
    pub active_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketStatsSelectedMarketsCapability {
    pub types: Vec<UnifiedMarketType>,
    pub limit: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketStatsWsCapability {
    pub snapshot: bool,
    pub delta: bool,
    pub max_subscriptions_per_connection: usize,
}

/// Basic-tier rates in basis points of a trade's value. `None`, sent as null,
/// where the rate is not known; 0 is free, and below 0 the exchange pays.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Fees {
    pub taker_bps: Option<f64>,
    pub maker_bps: Option<f64>,
}

impl Fees {
    pub const fn bps(taker: f64, maker: f64) -> Self {
        Self {
            taker_bps: Some(taker),
            maker_bps: Some(maker),
        }
    }

    /// From rates where 0.001 is 0.1%.
    pub fn of_fractions(taker: Option<f64>, maker: Option<f64>) -> Self {
        Self {
            taker_bps: taker,
            maker_bps: maker,
        }
        .times(10_000.0)
    }

    pub fn times(self, factor: f64) -> Self {
        // 0.00055 × 10,000 is not quite 5.5.
        let times = |bps: Option<f64>| {
            let bps = (bps? * factor * 1e6).round() / 1e6;
            bps.is_finite().then_some(bps)
        };
        Self {
            taker_bps: times(self.taker_bps),
            maker_bps: times(self.maker_bps),
        }
    }
}

fn default_exchange() -> String {
    "hyperliquid".to_string()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn market_stats_identity_is_flattened_with_explicit_nulls() {
        let mut market = UnifiedMarket {
            exchange: "hyperliquid".to_string(),
            symbol: "BTC/USDC".to_string(),
            base: "BTC".to_string(),
            quote: "USDC".to_string(),
            market_type: UnifiedMarketType::Perp,
            expiry: None,
            fees: None,
            asset_class: None,
            active: true,
            min_order_size: None,
            tick_size: None,
            contract_size: None,
            info: UnifiedMarketInfo::default(),
            identity: Some(MarketIdentity {
                market_id: r#"["hyperliquid","perp",null,"","BTC"]"#.to_string(),
                exchange_market_id: "BTC".to_string(),
                category: None,
                dex: Some(String::new()),
                contract_type: None,
                settle: None,
                settlement_asset_id: None,
            }),
        };
        let encoded = serde_json::to_value(&market).unwrap();
        assert_eq!(
            encoded,
            json!({
                "exchange": "hyperliquid", "symbol": "BTC/USDC", "base": "BTC",
                "quote": "USDC", "type": "perp", "assetClass": null, "expiry": null, "active": true, "info": {},
                "marketId": "[\"hyperliquid\",\"perp\",null,\"\",\"BTC\"]",
                "exchangeMarketId": "BTC", "category": null, "dex": "",
                "contractType": null, "settle": null, "settlementAssetId": null,
            })
        );
        assert_eq!(
            serde_json::from_value::<UnifiedMarket>(encoded).unwrap(),
            market
        );

        market.identity = None;
        market.asset_class = Some(AssetClass::PreIpo);
        let encoded = serde_json::to_value(&market).unwrap();
        assert_eq!(
            encoded,
            json!({
                "exchange": "hyperliquid", "symbol": "BTC/USDC", "base": "BTC",
                "quote": "USDC", "type": "perp", "assetClass": "preIpo", "expiry": null, "active": true, "info": {},
            })
        );
        assert_eq!(
            serde_json::from_value::<UnifiedMarket>(encoded).unwrap(),
            market
        );
    }

    #[test]
    fn market_stats_field_values_are_untagged_and_preserve_nullability() {
        let mut field = MarketStatsField {
            state: MarketStatsFieldState::Available,
            value: Some(MarketStatsValue::Funding(FundingValue::new(
                "-0.000012500".to_string(),
                FundingRateUnit::DecimalFraction,
                FundingKind::CurrentUnclassified,
                None,
                Some(3_600_000),
                None,
                None,
            ))),
            reason: None,
            exchange_timestamp: None,
            received_timestamp: Some(1_000),
            source: Some("hyperliquid:primary:metaAndAssetCtxs".to_string()),
        };
        let encoded = serde_json::to_value(&field).unwrap();
        assert_eq!(
            encoded,
            json!({
                "state": "available",
                "value": {
                    "rate": "-0.000012500", "rateUnit": "decimalFraction", "kind": "currentUnclassified",
                    "rateIntervalMs": null, "paymentIntervalMs": 3600000,
                    "paymentTimestamp": null, "nextPaymentTimestamp": null, "equivalents": null,
                },
                "reason": null, "exchangeTimestamp": null,
                "receivedTimestamp": 1000, "source": "hyperliquid:primary:metaAndAssetCtxs",
            })
        );
        assert_eq!(
            serde_json::from_value::<MarketStatsField>(encoded).unwrap(),
            field
        );

        field.state = MarketStatsFieldState::Unavailable;
        field.value = None;
        field.reason = None;
        field.received_timestamp = None;
        field.source = None;
        assert_eq!(
            serde_json::to_value(&field).unwrap(),
            json!({
                "state": "unavailable", "value": null, "reason": null,
                "exchangeTimestamp": null, "receivedTimestamp": null, "source": null,
            })
        );

        let price = MarketStatsValue::Price(PriceValue {
            amount: "65000.00".to_string(),
            base_asset: "BTC".to_string(),
            quote_asset: "USDT".to_string(),
        });
        let encoded = serde_json::to_value(&price).unwrap();
        assert_eq!(
            encoded,
            json!({
                "amount": "65000.00", "baseAsset": "BTC", "quoteAsset": "USDT",
            })
        );
        assert_eq!(
            serde_json::from_value::<MarketStatsValue>(encoded).unwrap(),
            price
        );
    }

    #[test]
    fn numeric_metrics_keep_zero_null_and_distinct_required_member_sets() {
        for (value, encoded) in [
            (
                MarketStatsValue::Volume24h(Volume24hValue {
                    base_volume: Some(0.0),
                    quote_volume: None,
                }),
                json!({"baseVolume": 0.0, "quoteVolume": null}),
            ),
            (
                MarketStatsValue::OpenInterest(OpenInterestValue {
                    open_interest_amount: None,
                    open_interest_value: Some(12.5),
                }),
                json!({"openInterestAmount": null, "openInterestValue": 12.5}),
            ),
        ] {
            assert_eq!(serde_json::to_value(&value).unwrap(), encoded);
            assert_eq!(
                serde_json::from_value::<MarketStatsValue>(encoded).unwrap(),
                value
            );
        }
        for invalid in [
            json!({}),
            json!({"baseVolume": 1.0}),
            json!({"openInterestAmount": null}),
            json!({"baseVolume": 1.0, "openInterestValue": 2.0}),
            json!({"baseVolume": 1.0, "quoteVolume": null, "openInterestAmount": 2.0}),
            json!({"openInterestAmount": 1.0, "openInterestValue": null, "extra": 2}),
            json!({"baseVolume": "1.0", "quoteVolume": null}),
        ] {
            assert!(serde_json::from_value::<MarketStatsValue>(invalid).is_err());
        }
        for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(serde_json::to_value(Volume24hValue {
                base_volume: Some(invalid),
                quote_volume: None,
            })
            .is_err());
            assert!(serde_json::to_value(OpenInterestValue {
                open_interest_amount: None,
                open_interest_value: Some(invalid),
            })
            .is_err());
        }
    }

    #[test]
    fn price_change_24h_requires_every_member_and_cannot_decode_as_another_metric() {
        let value = MarketStatsValue::PriceChange24h(PriceChange24hValue {
            change_percent: Some(-5.3658),
            high_price: Some(51100.0),
            low_price: None,
            open_price: Some(47400.0),
            previous_close_price: None,
        });
        let encoded = json!({
            "changePercent": -5.3658, "highPrice": 51100.0, "lowPrice": null,
            "openPrice": 47400.0, "previousClosePrice": null,
        });
        assert_eq!(serde_json::to_value(&value).unwrap(), encoded);
        assert_eq!(
            serde_json::from_value::<MarketStatsValue>(encoded).unwrap(),
            value
        );
        assert_eq!(
            serde_json::to_value(MarketStatsFieldName::PriceChange24h).unwrap(),
            json!("priceChange24h")
        );
        for invalid in [
            json!({"changePercent": 1.0}),
            json!({"changePercent": 1.0, "highPrice": null, "lowPrice": null, "openPrice": null}),
            json!({"changePercent": "1.0", "highPrice": null, "lowPrice": null,
                "openPrice": null, "previousClosePrice": null}),
            json!({"changePercent": 1.0, "highPrice": null, "lowPrice": null,
                "openPrice": null, "previousClosePrice": null, "baseVolume": 1.0}),
        ] {
            assert!(serde_json::from_value::<MarketStatsValue>(invalid).is_err());
        }
        assert!(serde_json::to_value(PriceChange24hValue {
            change_percent: Some(f64::NAN),
            high_price: None,
            low_price: None,
            open_price: None,
            previous_close_price: None,
        })
        .is_err());
    }

    #[test]
    fn funding_equivalents_use_native_unit_and_exact_linear_scaling() {
        let lighter = FundingValue::new(
            "-0.0003".to_string(),
            FundingRateUnit::Percent,
            FundingKind::Estimate,
            Some(3_600_000),
            Some(3_600_000),
            None,
            None,
        );
        assert_eq!(
            lighter.equivalents,
            Some(FundingRateEquivalents {
                one_hour_percent: "-0.0003".into(),
                eight_hour_percent: "-0.0024".into(),
                one_day_percent: "-0.0072".into(),
                annualized_percent: "-2.6280".into(),
            })
        );

        let binance = FundingValue::new(
            "0.00000261".to_string(),
            FundingRateUnit::DecimalFraction,
            FundingKind::CurrentUnclassified,
            Some(28_800_000),
            Some(28_800_000),
            None,
            None,
        );
        assert_eq!(
            binance.equivalents,
            Some(FundingRateEquivalents {
                one_hour_percent: "0.0000326250".into(),
                eight_hour_percent: "0.0002610000".into(),
                one_day_percent: "0.0007830000".into(),
                annualized_percent: "0.2857950000".into(),
            })
        );
    }

    #[test]
    fn funding_equivalents_overflow_preserves_native_observation() {
        let rate = "79228162514264337593543950335";
        let funding = FundingValue::new(
            rate.to_string(),
            FundingRateUnit::DecimalFraction,
            FundingKind::Estimate,
            Some(3_600_000),
            Some(3_600_000),
            None,
            None,
        );
        assert_eq!(funding.rate, rate);
        assert_eq!(funding.equivalents, None);
    }

    #[test]
    fn market_stats_request_rejects_mistaken_symbol_and_unknown_fields() {
        let omitted: FetchMarketStatsRequest = serde_json::from_value(json!({})).unwrap();
        let nullable: FetchMarketStatsRequest = serde_json::from_value(json!({
            "marketIds": null, "fields": null, "params": null,
        }))
        .unwrap();
        assert_eq!(omitted, nullable);
        assert_eq!(nullable.exchange, "hyperliquid");
        assert_eq!(nullable.market_ids, None);
        assert_eq!(nullable.fields, None);

        for invalid in [
            json!({"symbol": "BTC/USDC"}),
            json!({"unexpected": true}),
            json!({"fields": ["fundng"]}),
            json!({"fields": "funding"}),
            json!({"marketIds": "BTC"}),
            json!({"marketIds": [1]}),
        ] {
            assert!(
                serde_json::from_value::<FetchMarketStatsRequest>(invalid.clone()).is_err(),
                "accepted invalid request: {invalid}",
            );
        }
    }
}
