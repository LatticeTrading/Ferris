use crate::models::{
    CapabilityReason, DataCapability, ExchangeDataCapabilities, MarketScope, RealtimeCapabilities,
    RealtimeCapability, RealtimeMode, UnifiedMarketType,
};

const POLL_INTERVAL_MS: u64 = 30_000;

pub(super) fn for_venue(
    products: &'static [UnifiedMarketType],
    trades: bool,
    orderbook: bool,
    ohlcv: bool,
    marketstats_mode: RealtimeMode,
) -> ExchangeDataCapabilities {
    realtime(
        snapshots(products),
        products,
        trades,
        orderbook,
        ohlcv,
        marketstats_mode,
    )
}

pub(super) fn snapshots(products: &'static [UnifiedMarketType]) -> ExchangeDataCapabilities {
    ExchangeDataCapabilities {
        fetch_markets: DataCapability::supported(products.to_vec(), MarketScope::Catalog),
        fetch_tickers: DataCapability::unsupported(
            CapabilityReason::VenueDataUnavailable,
            "fetchTickers is not exposed by the native CCXT facade",
        ),
        fetch_trades: DataCapability::supported(products.to_vec(), MarketScope::MarketSpecific),
        fetch_ohlcv: DataCapability::supported(products.to_vec(), MarketScope::MarketSpecific),
        fetch_order_book: DataCapability::supported(products.to_vec(), MarketScope::MarketSpecific),
        fetch_market_stats: DataCapability::supported(products.to_vec(), MarketScope::AllMarkets),
        realtime: RealtimeCapabilities {
            trades: RealtimeCapability::unsupported(
                CapabilityReason::UpstreamWebsocketUnavailable,
                "realtime trades are not available from this adapter",
            ),
            orderbook: RealtimeCapability::unsupported(
                CapabilityReason::UpstreamWebsocketUnavailable,
                "realtime order books are not available from this adapter",
            ),
            ohlcv: RealtimeCapability::unsupported(
                CapabilityReason::UpstreamWebsocketUnavailable,
                "realtime OHLCV is not available from this adapter",
            ),
            marketstats: RealtimeCapability::supported(
                products.to_vec(),
                MarketScope::AllMarkets,
                RealtimeMode::Polling,
                Some(POLL_INTERVAL_MS),
            ),
            liquidations: RealtimeCapability::liquidations_not_implemented(),
        },
    }
}

/// The `liquidations` channel as qualified for one venue. A supported entry's
/// `message` discloses the source and its limits; an unsupported one says why.
pub(super) fn liquidations(
    venue: super::Venue,
    source: super::stream::LiquidationSource,
) -> RealtimeCapability {
    use super::stream::LiquidationSource::*;
    use crate::models::CapabilityState;
    use UnifiedMarketType::{Future, Perp};
    const RETAINED: &str =
        "A new subscriber first receives up to 100 rows the shared topic still retains;";
    const RECORDED: &str =
        "older ones are at `GET /v1/liquidations`, from the day a server with a recorder first ran.";
    const NOT_RECORDED: &str = "there is no durable history.";
    let supported = |products: Vec<UnifiedMarketType>, scope| {
        RealtimeCapability::supported(products, scope, RealtimeMode::Websocket, None)
    };
    match source {
        AllMarkets => supported(vec![Future, Perp], MarketScope::AllMarkets).disclosed(
            CapabilityState::Partial,
            format!(
                "One all-market stream for USD-M contracts; omit `symbol` and filter rows by `marketId`. COIN-M is not qualified. The venue publishes at most the latest liquidation order per symbol per second, so rows and totals undercount. `price` is the order's average fill price, `amount` its filled quantity. {RETAINED} {RECORDED}"
            ),
        ),
        PerMarket => supported(vec![Future, Perp], MarketScope::MarketSpecific).disclosed(
            CapabilityState::Supported,
            format!(
                "One upstream topic per subscribed market on the category's shared public connection; the venue has no all-market stream. Rows arrive in 500 ms batches. `price` is the bankruptcy price of the liquidated position, not an execution price. {RETAINED} {RECORDED}"
            ),
        ),
        TradePrints => supported(vec![Perp], MarketScope::MarketSpecific).disclosed(
            CapabilityState::Supported,
            format!(
                "Venue-flagged prints (`liquidation`, `deleverage`) of the market's shared trades stream; subscribing adds no upstream stream when trades are already running. {RETAINED} {NOT_RECORDED}"
            ),
        ),
        Unsupported(reason) => RealtimeCapability::unsupported(
            if venue == super::Venue::Hyperliquid {
                CapabilityReason::VenueDataUnavailable
            } else {
                CapabilityReason::AdapterNotImplemented
            },
            reason,
        ),
    }
}

pub(super) fn realtime(
    mut capabilities: ExchangeDataCapabilities,
    products: &'static [UnifiedMarketType],
    trades: bool,
    orderbook: bool,
    ohlcv: bool,
    marketstats_mode: RealtimeMode,
) -> ExchangeDataCapabilities {
    let supported = |enabled: bool, label: &'static str| {
        if enabled {
            RealtimeCapability::supported(
                products.to_vec(),
                MarketScope::MarketSpecific,
                RealtimeMode::Websocket,
                None,
            )
        } else {
            RealtimeCapability::unsupported(
                CapabilityReason::UpstreamWebsocketUnavailable,
                format!("realtime {label} are not available from this adapter"),
            )
        }
    };
    capabilities.realtime = RealtimeCapabilities {
        trades: supported(trades, "trades"),
        orderbook: supported(orderbook, "order books"),
        ohlcv: supported(ohlcv, "OHLCV"),
        marketstats: RealtimeCapability::supported(
            products.to_vec(),
            MarketScope::AllMarkets,
            marketstats_mode,
            Some(POLL_INTERVAL_MS),
        ),
        liquidations: RealtimeCapability::liquidations_not_implemented(),
    };
    capabilities
}
