//! Native public market-data adapter for Perpl.
//! Uses Perpl's bulk ticker endpoint for all-market observations; never fans out
//! per-market ticker requests. Public REST history does not document trades.
use crate::{
    exchanges::{
        catalog_cache::{CatalogCache, Fetched},
        traits::{ExchangeError, MarketDataExchange, MarketStatsSource},
    },
    market_stats::{make_market_id, MarketStatsSourceSnapshot},
    models::{
        CapabilityReason, CapabilityState, CcxtOhlcv, CcxtOrderBook, CcxtTicker, CcxtTrade,
        DataCapability, ExchangeDataCapabilities, FeatureCapability, FetchMarketStatsParams,
        FetchMarketsParams, FetchOhlcvParams, FetchOrderBookParams, FetchTickersParams,
        FetchTradesParams, FundingKind, FundingRateUnit, FundingValue, MarketCatalog, MarketScope,
        MarketStatsAllMarketsCapability, MarketStatsCapabilities, MarketStatsField,
        MarketStatsFieldName, MarketStatsFieldState, MarketStatsRow, MarketStatsScope,
        MarketStatsSelectedMarketsCapability, MarketStatsSupportedCapabilities, MarketStatsValue,
        MarketStatsWsCapability, OpenInterestValue, PriceValue, RealtimeCapabilities,
        RealtimeCapability, RealtimeMode, UnifiedMarket, UnifiedMarketInfo, UnifiedMarketType,
        Volume24hValue,
    },
};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Mutex;
use tokio::time::Instant;
mod realtime;
mod wire;

const API: &str = "https://app.perpl.xyz/api";
const SOURCE: &str = "perpl:v1/market-data/ticker";
const POLL: Duration = Duration::from_secs(30);
/// Decimal scales come from the catalog and a wrong one misprices everything, so
/// a last good catalog gets no longer than stats get before they are stale (90 s).
const CATALOG_MAX_AGE: Duration = Duration::from_secs(90);
const DEFAULT_LIMIT: usize = 100;
const MAX_LIMIT: usize = 1024;
#[derive(Clone)]
pub struct PerplExchange {
    client: reqwest::Client,
    api: String,
    catalog: Arc<CatalogCache<Vec<Market>>>,
    stats_cache: Arc<Mutex<Option<(Instant, Arc<(Instant, Vec<MarketStatsRow>)>)>>>,
    chain_id: u64,
    live: Arc<crate::realtime::native::SharedHub<realtime::PerplProtocol>>,
    network_key: String,
}
#[derive(Debug, Clone, Deserialize)]
struct Market {
    id: u64,
    perpetual_id: u64,
    instance_id: u64,
    #[serde(default)]
    #[serde(skip)]
    collateral_decimals: u32,
    name: String,
    size_units: String,
    funding_interval_sec: u64,
    config: Config,
    #[serde(default)]
    funding: Option<Funding>,
    #[serde(default)]
    #[allow(dead_code)]
    state: Option<State>,
}
#[derive(Debug, Clone, Deserialize)]
struct Config {
    is_open: bool,
    price_decimals: u32,
    size_decimals: u32,
    #[serde(default)]
    #[allow(dead_code)]
    min_posting_amount: Option<String>,
}
#[derive(Debug, Clone, Deserialize)]
struct Funding {
    rate: i64,
    #[serde(default)]
    at: Option<At>,
    #[serde(default)]
    feb: Option<u64>,
}
#[derive(Debug, Clone, Deserialize, serde::Serialize)]
struct At {
    #[serde(default)]
    b: Option<u64>,
    #[serde(default)]
    t: Option<u64>,
}
#[derive(Debug, Clone, Deserialize, serde::Serialize)]
struct State {
    #[serde(default)]
    orl: Option<i64>,
    #[serde(default)]
    mrk: Option<i64>,
    #[serde(default)]
    lst: Option<i64>,
    #[serde(default)]
    mid: Option<i64>,
    #[serde(default)]
    bid: Option<i64>,
    #[serde(default)]
    ask: Option<i64>,
    /// Price 24h ago (Perpl market-state `prv`).
    #[serde(default)]
    prv: Option<i64>,
    #[serde(default)]
    dv: Option<i64>,
    #[serde(default)]
    dva: Option<String>,
    #[serde(default)]
    oi: Option<i64>,
    #[serde(default)]
    at: Option<At>,
}
#[derive(Deserialize)]
struct Context {
    markets: Vec<Market>,
    #[serde(default)]
    chain: Option<Chain>,
    #[serde(default)]
    instances: Vec<Instance>,
    #[serde(default)]
    tokens: Vec<Token>,
}
#[derive(Deserialize)]
struct Instance {
    id: u64,
    collateral_token_id: u64,
}
#[derive(Deserialize)]
struct Token {
    #[serde(default)]
    id: u64,
    decimals: u32,
}
#[derive(Deserialize)]
struct Chain {
    chain_id: u64,
}
#[derive(Deserialize)]
struct TickerEnvelope {
    #[serde(default)]
    d: HashMap<String, State>,
}
#[derive(Deserialize)]
struct Book {
    #[serde(default)]
    sn: Option<u64>,
    #[serde(default)]
    at: Option<At>,
    #[serde(default)]
    bid: Vec<Level>,
    #[serde(default)]
    ask: Vec<Level>,
}
#[derive(Deserialize)]
struct Level {
    p: i64,
    s: i64,
}
#[derive(Deserialize)]
struct CandleEnvelope {
    #[serde(default)]
    d: Vec<Candle>,
}
#[derive(Deserialize)]
struct Candle {
    t: u64,
    o: i64,
    c: i64,
    h: i64,
    l: i64,
    #[serde(default)]
    v: Option<String>,
}
impl PerplExchange {
    pub fn new() -> Result<Self, ExchangeError> {
        let api = std::env::var("PERPL_API_URL").unwrap_or_else(|_| API.into());
        let chain = std::env::var("PERPL_CHAIN_ID")
            .ok()
            .map(|v| v.parse::<u64>())
            .transpose()
            .map_err(|_| ExchangeError::Internal("invalid PERPL_CHAIN_ID".into()))?
            .unwrap_or(if api.contains("testnet.perpl.xyz") {
                10143
            } else {
                143
            });
        let ws = std::env::var("PERPL_WS_URL").unwrap_or_else(|_| default_ws(chain).into());
        Self::with_urls(api, ws, chain)
    }
    pub fn with_base_url(url: impl Into<String>) -> Result<Self, ExchangeError> {
        let api = url.into();
        let chain = if api.contains("testnet.perpl.xyz") {
            10143
        } else {
            143
        };
        Self::with_urls(api, default_ws(chain), chain)
    }
    /// Independent network-scoped adapter/cache/owner, also used by mock servers.
    pub fn with_urls(
        api: impl Into<String>,
        ws: impl Into<String>,
        chain_id: u64,
    ) -> Result<Self, ExchangeError> {
        let api = api.into().trim_end_matches('/').to_string();
        let mut ws =
            reqwest::Url::parse(&ws.into()).map_err(|e| ExchangeError::Internal(e.to_string()))?;
        if !matches!(ws.scheme(), "ws" | "wss") {
            return Err(ExchangeError::Internal(
                "Perpl WS URL must use ws/wss".into(),
            ));
        }
        if ws.path() == "/" {
            ws.set_path("/ws/v1/market-data");
        }
        if api.is_empty() {
            return Err(ExchangeError::Internal(
                "Perpl API URL must not be empty".into(),
            ));
        }
        let client = reqwest::Client::builder()
            .user_agent("ferris-market-data-backend/perpl")
            .timeout(Duration::from_secs(20))
            .build()
            .map_err(|e| ExchangeError::Internal(e.to_string()))?;
        Ok(Self {
            client,
            api: api.clone(),
            catalog: Arc::new(CatalogCache::new(POLL, CATALOG_MAX_AGE)),
            stats_cache: Arc::new(Mutex::new(None)),
            chain_id,
            network_key: json!([chain_id, &api, ws.as_str()]).to_string(),
            live: Arc::new(crate::realtime::native::SharedHub::new(
                ws.to_string(),
                realtime::PerplProtocol,
            )),
        })
    }
    async fn get<T: for<'de> Deserialize<'de>>(&self, path: &str) -> Result<T, ExchangeError> {
        let r = self
            .client
            .get(format!("{}{}", self.api, path))
            .send()
            .await
            .map_err(|e| ExchangeError::UpstreamRequest(e.to_string()))?;
        let status = r.status();
        if !status.is_success() {
            return Err(ExchangeError::UpstreamRequest(format!(
                "Perpl returned HTTP {status} for {path}"
            )));
        }
        let body = r
            .bytes()
            .await
            .map_err(|e| ExchangeError::UpstreamRequest(e.to_string()))?;
        serde_json::from_slice(&body)
            .map_err(|e| ExchangeError::UpstreamData(format!("invalid Perpl response: {e}")))
    }
    async fn markets(&self) -> Result<Arc<Fetched<Vec<Market>>>, ExchangeError> {
        self.catalog.get(|| self.clone().load_markets()).await
    }
    async fn load_markets(self) -> Result<Vec<Market>, ExchangeError> {
        let mut context: Context = self.get("/v1/pub/context").await?;
        if context.instances.is_empty() || context.tokens.is_empty() {
            return Err(ExchangeError::UpstreamData(
                "Perpl context has no collateral catalog".into(),
            ));
        }
        if context
            .chain
            .as_ref()
            .is_none_or(|x| x.chain_id != self.chain_id)
        {
            return Err(ExchangeError::UpstreamData(
                "Perpl context chain ID does not match configured PERPL_CHAIN_ID".into(),
            ));
        }
        let mut ids = HashSet::new();
        for m in &mut context.markets {
            m.collateral_decimals = context
                .instances
                .iter()
                .find(|i| i.id == m.instance_id)
                .and_then(|i| {
                    context
                        .tokens
                        .iter()
                        .find(|t| t.id == i.collateral_token_id)
                })
                .map(|t| t.decimals)
                .filter(|d| *d <= 18)
                .ok_or_else(|| {
                    ExchangeError::UpstreamData("missing Perpl collateral scale".into())
                })?;
            if m.id == 0
                || !ids.insert(m.id)
                || m.id != m.perpetual_id
                || m.name.trim().is_empty()
                || m.config.price_decimals > 18
                || m.config.size_decimals > 18
            {
                return Err(ExchangeError::UpstreamData(
                    "invalid or duplicate Perpl market metadata".into(),
                ));
            }
        }
        Ok(context.markets)
    }
    async fn resolve(&self, s: &str) -> Result<Market, ExchangeError> {
        let input = s.trim();
        let name = alias_name(input);
        let markets = self.markets().await?;
        if let Ok(id) = input.parse::<u64>() {
            return markets
                .iter()
                .find(|m| m.id == id)
                .cloned()
                .ok_or_else(|| ExchangeError::BadSymbol(format!("unknown Perpl market `{s}`")));
        }
        let mut matches = markets.iter().filter(|m| m.name.eq_ignore_ascii_case(name));
        let found = matches.next().cloned();
        if matches.next().is_some() {
            return Err(ExchangeError::BadSymbol(
                "ambiguous Perpl symbol; use numeric market ID".into(),
            ));
        }
        found.ok_or_else(|| ExchangeError::BadSymbol(format!("unknown Perpl market `{s}`")))
    }
    async fn ticker(&self) -> Result<TickerEnvelope, ExchangeError> {
        self.get("/v1/market-data/ticker").await
    }
}
fn default_ws(chain: u64) -> &'static str {
    if chain == 10143 {
        "wss://testnet.perpl.xyz/ws/v1/market-data"
    } else {
        "wss://app.perpl.xyz/ws/v1/market-data"
    }
}
fn scale(n: i64, d: u32) -> Option<f64> {
    let v = n as f64 / 10_f64.powi(d as i32);
    v.is_finite().then_some(v)
}
fn market(m: &Market) -> Result<UnifiedMarket, ExchangeError> {
    let id = m.id.to_string();
    Ok(UnifiedMarket {
        exchange: "perpl".into(),
        symbol: format!("{}/AUSD:AUSD", m.name),
        base: m.name.clone(),
        quote: "AUSD".into(),
        market_type: UnifiedMarketType::Perp,
        expiry: None,
        asset_class: None,
        active: m.config.is_open,
        min_order_size: None,
        tick_size: Some(1.0 / 10_f64.powi(m.config.price_decimals as i32)),
        contract_size: Some(1.0),
        info: UnifiedMarketInfo {
            category: Some("isolated-perpetual".into()),
            raw_symbol: Some(m.name.clone()),
            exchange_symbol: Some(id.clone()),
            ..Default::default()
        },
        identity: Some(crate::models::MarketIdentity {
            market_id: make_market_id("perpl", UnifiedMarketType::Perp, None, None, &id)?,
            exchange_market_id: id,
            category: None,
            dex: None,
            contract_type: Some("perpetual".into()),
            settle: Some("AUSD".into()),
            settlement_asset_id: Some("AUSD".into()),
        }),
    })
}
fn book_policy(m: &Market) -> crate::orderbook::BookPolicy {
    if m.size_units == m.name {
        crate::orderbook::BookPolicy::base(&m.name, "perpl:size_units/size_decimals")
    } else {
        crate::orderbook::BookPolicy::unavailable(
            crate::orderbook::AmountUnit::Unknown,
            &m.name,
            "perpl:size_units/size_decimals",
            "size_units_disagree_with_base",
        )
    }
}

fn validate_params(v: &Value) -> Result<(), ExchangeError> {
    if v.is_null() || v.as_object().is_some_and(|o| o.is_empty()) {
        Ok(())
    } else {
        Err(ExchangeError::UnsupportedFeature(
            "Perpl accepts no request params".into(),
        ))
    }
}
fn unsupported(reason: &str) -> MarketStatsField {
    MarketStatsField {
        state: MarketStatsFieldState::Unsupported,
        value: None,
        reason: Some(reason.into()),
        exchange_timestamp: None,
        received_timestamp: None,
        source: Some(SOURCE.into()),
    }
}
fn unavailable(reason: &str) -> MarketStatsField {
    MarketStatsField {
        state: MarketStatsFieldState::Unavailable,
        value: None,
        reason: Some(reason.into()),
        exchange_timestamp: None,
        received_timestamp: None,
        source: Some(SOURCE.into()),
    }
}
fn price(n: Option<i64>, m: &Market, wall: u64, at: Option<&At>) -> MarketStatsField {
    match n.and_then(|v| scale(v, m.config.price_decimals)) {
        Some(v) if v > 0.0 => MarketStatsField {
            state: MarketStatsFieldState::Available,
            value: Some(MarketStatsValue::Price(PriceValue {
                amount: v.to_string(),
                base_asset: m.name.clone(),
                quote_asset: "AUSD".into(),
            })),
            reason: None,
            exchange_timestamp: at.and_then(|x| x.t),
            received_timestamp: Some(wall),
            source: Some(SOURCE.into()),
        },
        _ => unavailable("missing-or-invalid-value"),
    }
}
#[async_trait]
impl MarketDataExchange for PerplExchange {
    fn id(&self) -> &'static str {
        "perpl"
    }
    fn market_stats_source(&self) -> Option<&dyn MarketStatsSource> {
        Some(self)
    }
    fn capabilities(&self) -> ExchangeDataCapabilities {
        let p = vec![UnifiedMarketType::Perp];
        ExchangeDataCapabilities {
            fetch_markets: DataCapability::supported(p.clone(), MarketScope::Catalog),
            fetch_tickers: DataCapability::supported(p.clone(), MarketScope::AllMarkets),
            fetch_trades: DataCapability::unsupported(
                CapabilityReason::VenueDataUnavailable,
                "Perpl documents no public REST trade-history endpoint",
            ),
            fetch_ohlcv: DataCapability::supported(p.clone(), MarketScope::MarketSpecific),
            fetch_order_book: DataCapability::supported(p.clone(), MarketScope::MarketSpecific),
            fetch_market_stats: DataCapability::supported(p.clone(), MarketScope::AllMarkets),
            realtime: RealtimeCapabilities {
                trades: RealtimeCapability::supported(
                    p.clone(),
                    MarketScope::MarketSpecific,
                    RealtimeMode::Websocket,
                    None,
                ),
                orderbook: RealtimeCapability::supported(
                    p.clone(),
                    MarketScope::MarketSpecific,
                    RealtimeMode::Websocket,
                    None,
                ),
                ohlcv: RealtimeCapability::supported(
                    p.clone(),
                    MarketScope::MarketSpecific,
                    RealtimeMode::Websocket,
                    None,
                ),
                marketstats: RealtimeCapability::supported(
                    p,
                    MarketScope::AllMarkets,
                    RealtimeMode::Polling,
                    Some(30_000),
                ),
                liquidations: RealtimeCapability::unsupported(
                    crate::models::CapabilityReason::VenueDataUnavailable,
                    "Perpl trade rows carry no liquidation flag and there is no public liquidation stream",
                ),
            },
        }
    }
    async fn fetch_markets(&self, p: FetchMarketsParams) -> Result<MarketCatalog, ExchangeError> {
        validate_params(&p.params)?;
        let catalog = self.markets().await?;
        let mut v = catalog
            .iter()
            .filter(|m| p.include_inactive || m.config.is_open)
            .map(market)
            .collect::<Result<Vec<_>, _>>()?;
        v.sort_by(|a, b| a.symbol.cmp(&b.symbol));
        Ok(MarketCatalog {
            markets: v,
            timestamp: catalog.timestamp(),
        })
    }
    async fn fetch_tickers(&self, p: FetchTickersParams) -> Result<Vec<CcxtTicker>, ExchangeError> {
        validate_params(&p.params)?;
        let ms = self.markets().await?;
        let requested = p.symbols;
        let states = self.ticker().await?;
        let selected = if let Some(symbols) = requested {
            let mut out = Vec::new();
            for s in symbols {
                out.push(self.resolve(&s).await?)
            }
            out
        } else {
            ms.iter().filter(|m| m.config.is_open).cloned().collect()
        };
        Ok(selected
            .into_iter()
            .filter_map(|m| {
                let s = states.d.get(&m.id.to_string())?;
                let price = s.mid.and_then(|v| scale(v, m.config.price_decimals));
                Some(CcxtTicker {
                    info: json!({"marketId":m.id,"state":s}),
                    symbol: format!("{}/AUSD:AUSD", m.name),
                    timestamp: s.at.as_ref().and_then(|a| a.t),
                    datetime: None,
                    high: None,
                    low: None,
                    bid: s.bid.and_then(|v| scale(v, m.config.price_decimals)),
                    bid_volume: None,
                    ask: s.ask.and_then(|v| scale(v, m.config.price_decimals)),
                    ask_volume: None,
                    vwap: None,
                    open: None,
                    close: None,
                    last: s.lst.and_then(|v| scale(v, m.config.price_decimals)),
                    previous_close: None,
                    change: None,
                    percentage: None,
                    average: price,
                    base_volume: s
                        .dv
                        .and_then(|v| scale(v, m.config.size_decimals))
                        .filter(|v| *v >= 0.0),
                    quote_volume: s
                        .dva
                        .as_ref()
                        .and_then(|v| v.parse::<f64>().ok())
                        .map(|v| v / 10_f64.powi(m.collateral_decimals as i32))
                        .filter(|v| v.is_finite() && *v >= 0.0),
                })
            })
            .collect())
    }
    async fn fetch_trades(&self, _: FetchTradesParams) -> Result<Vec<CcxtTrade>, ExchangeError> {
        Err(ExchangeError::UnsupportedFeature(
            "Perpl has no documented public REST trade history".into(),
        ))
    }
    async fn fetch_ohlcv(&self, p: FetchOhlcvParams) -> Result<Vec<CcxtOhlcv>, ExchangeError> {
        validate_params(&p.params)?;
        let m = self.resolve(&p.symbol).await?;
        let tf = p.timeframe.unwrap_or_else(|| "1m".into());
        let sec = match tf.as_str() {
            "1m" => 60,
            "5m" => 300,
            "15m" => 900,
            "30m" => 1800,
            "1h" => 3600,
            "2h" => 7200,
            "4h" => 14400,
            "8h" => 28800,
            "12h" => 43200,
            "1d" => 86400,
            _ => {
                return Err(ExchangeError::UnsupportedFeature(format!(
                    "unsupported Perpl timeframe `{tf}`"
                )))
            }
        };
        let limit = p.limit.unwrap_or(DEFAULT_LIMIT);
        if limit == 0 {
            return Err(ExchangeError::BadSymbol(
                "OHLCV limit must be positive".into(),
            ));
        }
        let interval_ms = sec * 1000;
        let end = p.since.unwrap_or_else(now_millis);
        let start = p
            .since
            .unwrap_or_else(|| end.saturating_sub((limit as u64) * interval_ms));
        let from = start / interval_ms * interval_ms;
        let mut out = Vec::new();
        // Perpl caps a candle response at 1024 rows. Page sequentially rather
        // than silently truncating a caller's request or fanning requests out
        // concurrently against a rate-limited public endpoint.
        let mut page_from = from;
        let final_to = from.saturating_add((limit as u64) * interval_ms);
        while page_from < final_to {
            let page_to = page_from
                .saturating_add(MAX_LIMIT as u64 * interval_ms)
                .min(final_to);
            let path = format!(
                "/v1/market-data/{}/candles/{}/{page_from}-{page_to}",
                m.id, sec
            );
            let e: CandleEnvelope = self.get(&path).await?;
            for c in e.d {
                let o = scale(c.o, m.config.price_decimals).ok_or_else(|| {
                    ExchangeError::UpstreamData("invalid Perpl candle open".into())
                })?;
                let close = scale(c.c, m.config.price_decimals).ok_or_else(|| {
                    ExchangeError::UpstreamData("invalid Perpl candle close".into())
                })?;
                let h = scale(c.h, m.config.price_decimals).ok_or_else(|| {
                    ExchangeError::UpstreamData("invalid Perpl candle high".into())
                })?;
                let l = scale(c.l, m.config.price_decimals).ok_or_else(|| {
                    ExchangeError::UpstreamData("invalid Perpl candle low".into())
                })?;
                let volume =
                    c.v.map(|v| {
                        v.parse::<f64>()
                            .ok()
                            .filter(|v| v.is_finite() && *v >= 0.0)
                            .map(|v| v / 10_f64.powi(m.collateral_decimals as i32))
                            .filter(|v| v.is_finite())
                            .ok_or_else(|| {
                                ExchangeError::UpstreamData("invalid Perpl candle volume".into())
                            })
                    })
                    .transpose()?;
                if !(l > 0.0 && l <= h && o >= l && o <= h && close >= l && close <= h) {
                    return Err(ExchangeError::UpstreamData(
                        "invalid Perpl candle range".into(),
                    ));
                }
                out.push((c.t, o, h, l, close, volume));
            }
            if page_to <= page_from {
                break;
            }
            page_from = page_to;
        }
        out.sort_by_key(|r| r.0);
        out.dedup_by_key(|r| r.0);
        out.retain(|r| p.since.is_none_or(|s| r.0 >= s));
        out.truncate(limit);
        Ok(out)
    }
    async fn fetch_order_book(
        &self,
        p: FetchOrderBookParams,
    ) -> Result<CcxtOrderBook, ExchangeError> {
        let mode = crate::orderbook::BookAmountMode::parse(&p.params)?;
        validate_params(&crate::orderbook::BookAmountMode::without_selector(
            &p.params,
        ))?;
        let m = self.resolve(&p.symbol).await?;
        let policy = book_policy(&m);
        policy.validate_mode(mode)?;
        let depth = p.limit.unwrap_or(100);
        if !(1..=100).contains(&depth) {
            return Err(ExchangeError::BadSymbol(
                "Perpl order book limit must be between 1 and 100".into(),
            ));
        }
        let b: Book = self
            .get(&format!("/v1/market-data/{}/book?levels={depth}", m.id))
            .await?;
        let convert = |ls: Vec<Level>| {
            let mut previous = None;
            ls.into_iter()
                .map(|x| {
                    let price = scale(x.p, m.config.price_decimals)
                        .filter(|v| *v > 0.0)
                        .ok_or_else(|| {
                            ExchangeError::UpstreamData("invalid Perpl book price".into())
                        })?;
                    let size = scale(x.s, m.config.size_decimals)
                        .filter(|v| *v > 0.0)
                        .ok_or_else(|| {
                            ExchangeError::UpstreamData("invalid Perpl book size".into())
                        })?;
                    if previous.is_some_and(|prior| prior <= price) {
                        return Err(ExchangeError::UpstreamData(
                            "unordered Perpl book levels".into(),
                        ));
                    }
                    previous = Some(price);
                    Ok((price, size))
                })
                .collect::<Result<Vec<_>, ExchangeError>>()
        };
        CcxtOrderBook {
            asks: convert(b.ask)?,
            bids: convert(b.bid)?,
            datetime: None,
            timestamp: b.at.and_then(|x| x.t),
            nonce: b.sn,
            symbol: Some(format!("{}/AUSD:AUSD", m.name)),
            ..Default::default()
        }
        .with_policy(policy)
        .into_amount_mode(mode)
    }
}
#[async_trait]
impl MarketStatsSource for PerplExchange {
    fn normalize_params(&self, input: &Value) -> Result<Value, ExchangeError> {
        validate_params(input)?;
        Ok(json!({}))
    }
    fn catalog_source(&self) -> &'static str {
        "perpl:v1/pub/context"
    }
    fn capabilities(&self) -> MarketStatsCapabilities {
        use MarketStatsFieldName::*;
        let fields = [
            Funding,
            LastSettledFunding,
            MarkPrice,
            IndexPrice,
            LastPrice,
            Volume24h,
            OpenInterest,
            PriceChange24h,
        ]
        .into_iter()
        .map(|n| {
            (
                n,
                FeatureCapability {
                    state: if matches!(
                        n,
                        Funding
                            | MarkPrice
                            | IndexPrice
                            | LastPrice
                            | Volume24h
                            | OpenInterest
                            | PriceChange24h
                    ) {
                        CapabilityState::Supported
                    } else {
                        CapabilityState::Unsupported
                    },
                    reason: if matches!(
                        n,
                        Funding
                            | MarkPrice
                            | IndexPrice
                            | LastPrice
                            | Volume24h
                            | OpenInterest
                            | PriceChange24h
                    ) {
                        None
                    } else {
                        Some("volume-units-not-qualified".into())
                    },
                },
            )
        })
        .collect();
        MarketStatsCapabilities::Supported(MarketStatsSupportedCapabilities {
            scope: MarketStatsScope {
                exchange: "perpl".into(),
                params: json!({}),
            },
            all_markets: MarketStatsAllMarketsCapability {
                types: vec![UnifiedMarketType::Perp],
                active_only: true,
            },
            selected_markets: MarketStatsSelectedMarketsCapability {
                types: vec![UnifiedMarketType::Perp],
                limit: 100,
            },
            fields: [(UnifiedMarketType::Perp, fields)].into_iter().collect(),
            upstream_mode: "sharedPolling".into(),
            poll_interval_ms: 30_000,
            stale_after_ms: 90_000,
            field_stale_after_ms: BTreeMap::new(),
            // `market-state@chain` is intentionally not wired into the
            // statistics coordinator yet. Do not advertise native WS stats.
            ws: MarketStatsWsCapability {
                snapshot: false,
                delta: false,
                max_subscriptions_per_connection: 0,
            },
            funding_kinds: vec![FundingKind::CurrentUnclassified],
            rate_interval_ms: None,
            payment_interval_ms: None,
            limitations: vec![
                "ticker-is-acquired-once-for-all-markets".into(),
                "volume-is-quote-ausd-and-base-size".into(),
                "price-change-24h-open-price-only".into(),
            ],
        })
    }
    async fn fetch_market_stats(
        &self,
        _: FetchMarketStatsParams,
    ) -> Result<MarketStatsSourceSnapshot, ExchangeError> {
        // Funding is read from the catalog itself, so an old one is no observation.
        let ms = self.catalog.current(|| self.clone().load_markets()).await?;
        let mut cache = self.stats_cache.lock().await;
        let now = Instant::now();
        let (rows, received) = if let Some((until, r)) = cache.as_ref() {
            if now < *until {
                (r.clone(), r.0)
            } else {
                let t = self.ticker().await?;
                let received = Instant::now();
                let wall = now_millis();
                let r = Arc::new((received, stats_rows(&ms, &t.d, wall)));
                *cache = Some((received + POLL, r.clone()));
                (r, received)
            }
        } else {
            let t = self.ticker().await?;
            let received = Instant::now();
            let wall = now_millis();
            let r = Arc::new((received, stats_rows(&ms, &t.d, wall)));
            *cache = Some((received + POLL, r.clone()));
            (r, received)
        };
        let mut times = HashMap::new();
        for row in rows.1.iter() {
            let id = row.market.identity.as_ref().unwrap().market_id.clone();
            times.insert(
                id,
                row.fields
                    .iter()
                    .filter(|(_, f)| f.state == MarketStatsFieldState::Available)
                    .map(|(f, _)| (*f, received))
                    .collect(),
            );
        }
        Ok(MarketStatsSourceSnapshot {
            rows: rows.1.clone(),
            catalog_known: true,
            complete_catalogs: [UnifiedMarketType::Perp].into_iter().collect(),
            contexts_valid: true,
            received_at: Some(received),
            field_received_at: times,
            next_poll_at: received + POLL,
            source_failures: vec![],
        })
    }
}
fn volume(state: Option<&State>, market: &Market) -> MarketStatsField {
    let base = state
        .and_then(|s| s.dv)
        .and_then(|v| scale(v, market.config.size_decimals))
        .filter(|v| v.is_finite() && *v >= 0.0);
    let quote = state
        .and_then(|s| s.dva.as_deref())
        .and_then(|v| v.parse::<f64>().ok())
        .map(|v| v / 10_f64.powi(market.collateral_decimals as i32))
        .filter(|v| v.is_finite() && *v >= 0.0);
    if base.is_none() && quote.is_none() {
        return unavailable("missing-or-invalid-volume");
    }
    MarketStatsField {
        state: MarketStatsFieldState::Available,
        value: Some(MarketStatsValue::Volume24h(Volume24hValue {
            base_volume: base,
            quote_volume: quote,
        })),
        reason: None,
        exchange_timestamp: state.and_then(|s| s.at.as_ref()).and_then(|a| a.t),
        received_timestamp: Some(now_millis()),
        source: Some(SOURCE.into()),
    }
}
fn alias_name(input: &str) -> &str {
    input
        .strip_suffix(":AUSD:AUSD")
        .unwrap_or(input)
        .split('/')
        .next()
        .unwrap_or(input)
}
fn stats_rows(ms: &[Market], data: &HashMap<String, State>, wall: u64) -> Vec<MarketStatsRow> {
    ms.iter()
        .filter(|m| m.config.is_open)
        .filter_map(|m| {
            let s = data.get(&m.id.to_string());
            let mkt = market(m).ok()?;
            let mut fields = BTreeMap::new();
            let funding = match m
                .funding
                .as_ref()
                .and_then(|f| Some((f.rate, f.at.as_ref(), f.feb)))
            {
                Some((r, at, _)) => {
                    let f = MarketStatsField {
                        state: MarketStatsFieldState::Available,
                        value: Some(MarketStatsValue::Funding(FundingValue::new(
                            format!("{r}e-6"),
                            FundingRateUnit::DecimalFraction,
                            FundingKind::CurrentUnclassified,
                            None,
                            m.funding_interval_sec.checked_mul(1000),
                            None,
                            None,
                        ))),
                        reason: None,
                        exchange_timestamp: at.and_then(|x| x.t),
                        received_timestamp: Some(wall),
                        source: Some(SOURCE.into()),
                    };
                    f
                }
                None => unavailable("missing-funding"),
            };
            fields.insert(MarketStatsFieldName::Funding, funding);
            fields.insert(
                MarketStatsFieldName::LastSettledFunding,
                unsupported("settled-funding-not-classified"),
            );
            fields.insert(
                MarketStatsFieldName::MarkPrice,
                price(
                    s.and_then(|x| x.mrk),
                    m,
                    wall,
                    s.and_then(|x| x.at.as_ref()),
                ),
            );
            fields.insert(
                MarketStatsFieldName::IndexPrice,
                price(
                    s.and_then(|x| x.orl),
                    m,
                    wall,
                    s.and_then(|x| x.at.as_ref()),
                ),
            );
            fields.insert(
                MarketStatsFieldName::LastPrice,
                price(
                    s.and_then(|x| x.lst),
                    m,
                    wall,
                    s.and_then(|x| x.at.as_ref()),
                ),
            );
            fields.insert(MarketStatsFieldName::Volume24h, volume(s, m));
            let oi = s
                .and_then(|x| x.oi)
                .and_then(|v| scale(v, m.config.size_decimals));
            fields.insert(
                MarketStatsFieldName::OpenInterest,
                match oi {
                    Some(v) => MarketStatsField {
                        state: MarketStatsFieldState::Available,
                        value: Some(MarketStatsValue::OpenInterest(OpenInterestValue {
                            open_interest_amount: Some(v),
                            open_interest_value: None,
                        })),
                        reason: None,
                        exchange_timestamp: s.and_then(|x| x.at.as_ref()).and_then(|x| x.t),
                        received_timestamp: Some(wall),
                        source: Some(SOURCE.into()),
                    },
                    None => unavailable("missing-open-interest"),
                },
            );
            // `prv` is the venue's price 24h ago. Perpl publishes no change
            // percentage or 24h high/low, and none is derived here.
            fields.insert(
                MarketStatsFieldName::PriceChange24h,
                match s
                    .and_then(|x| x.prv)
                    .and_then(|v| scale(v, m.config.price_decimals))
                    .filter(|v| v.is_finite() && *v > 0.0)
                {
                    Some(open) => MarketStatsField {
                        state: MarketStatsFieldState::Available,
                        value: Some(MarketStatsValue::PriceChange24h(
                            crate::models::PriceChange24hValue {
                                change_percent: None,
                                high_price: None,
                                low_price: None,
                                open_price: Some(open),
                                previous_close_price: None,
                            },
                        )),
                        reason: None,
                        exchange_timestamp: s.and_then(|x| x.at.as_ref()).and_then(|x| x.t),
                        received_timestamp: Some(wall),
                        source: Some(SOURCE.into()),
                    },
                    None => unavailable("missing-or-invalid-value"),
                },
            );
            Some(MarketStatsRow {
                market: mkt,
                fields,
            })
        })
        .collect()
}
fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn scale_decimals() {
        assert_eq!(scale(796504, 1), Some(79650.4));
        assert_eq!(scale(861741, 5), Some(8.61741));
    }
    #[test]
    fn book_unit_metadata_requires_size_units_to_match_catalog_base() {
        let mut market: Market = serde_json::from_value(json!({
            "id":1,"perpetual_id":1,"instance_id":1,"name":"BTC","size_units":"contracts",
            "funding_interval_sec":3600,"config":{"is_open":true,"price_decimals":2,"size_decimals":3}
        })).unwrap();
        let policy = book_policy(&market);
        assert!(policy
            .validate_mode(crate::orderbook::BookAmountMode::Base)
            .is_err());
        let native = CcxtOrderBook::default().with_policy(policy);
        assert_eq!(
            native.metadata.amount_unit,
            crate::orderbook::AmountUnit::Unknown
        );
        market.size_units = "BTC".into();
        assert!(book_policy(&market)
            .validate_mode(crate::orderbook::BookAmountMode::Base)
            .is_ok());
    }
    #[test]
    fn resolver_aliases_share_one_name_parser() {
        assert_eq!(alias_name("BTC/AUSD:AUSD"), "BTC");
        assert_eq!(alias_name("BTC"), "BTC");
        assert_eq!(alias_name("1"), "1");
    }
    #[test]
    fn valid_candles_sort_and_deduplicate() {
        let mut rows: Vec<CcxtOhlcv> = vec![
            (2_u64, 2.0, 2.0, 2.0, 2.0, None),
            (1_u64, 1.0, 1.0, 1.0, 1.0, None),
            (1_u64, 1.0, 1.0, 1.0, 1.0, None),
        ];
        rows.sort_by_key(|row| row.0);
        rows.dedup_by_key(|row| row.0);
        assert_eq!(rows.len(), 2);
        assert!(rows[0].0 < rows[1].0);
    }
}
