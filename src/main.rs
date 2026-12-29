use std::{future::IntoFuture, net::SocketAddr, sync::Arc, time::Duration};

use anyhow::Context;
use axum::{
    routing::{get, post},
    Router,
};
use ferris_market_data_backend::{
    breadth::Breadth,
    census::{
        self,
        hyperliquid::HyperliquidWallets,
        jupiter::{Jupiter, JupiterConfig},
        lighter::{Lighter, LighterConfig},
        trades::Trades,
        twaps::{self, Twaps},
        Census, CensusConfig,
    },
    config::Config,
    contract::{self, Contracts},
    correlations,
    daily_closes::DailyCloses,
    defillama::{self, DefiLlamaService},
    dex_pools::{self, DexPoolsService},
    ethos::{self, EthosService},
    events::{self, Events},
    exchange_status::{self, ExchangeStatus},
    exchanges::{
        ccxt::{CcxtExchange, CcxtService, Venue},
        phoenix::PhoenixExchange,
        registry::ExchangeRegistry,
        txflow::TxflowExchange,
        variational::VariationalExchange,
    },
    fear_greed::{self, FearGreedService},
    hyperliquid::{
        self,
        apps::{self, AppsConfig},
        budget::Limits,
        network::{self, NetworkConfig, NetworkService},
        outcomes::{self, OutcomesConfig, OutcomesService},
    },
    hyperliquid_stats::{self, HyperliquidStats},
    impact,
    layouts::{self, Layouts, LayoutsConfig},
    liquidation_history,
    market_history::{self, MarketHistory, Ratios, Settlements},
    mempool_space::{self, MempoolSpaceService},
    options::{self, OptionsConfig, OptionsService},
    realtime::RealtimeService,
    recorder::{self, books::Books, past::Past, rounds::Rounds, Recorder, RecorderConfig},
    sectors,
    series::{self, SeriesConfig, SeriesService},
    sources, us_close,
    web::{self, AppState},
};
use tokio::signal;
use tower_http::{
    compression::{
        predicate::{DefaultPredicate, Predicate, SizeAbove},
        CompressionLayer,
    },
    cors::{AllowHeaders, CorsLayer},
    trace::TraceLayer,
    CompressionLevel,
};
use tracing::{info, Level};
use tracing_subscriber::{fmt, EnvFilter};

// The stock CCXT engine allocates a dynamic value tree per upstream frame, on
// one acquisition thread per venue URL. That allocation pattern is markedly
// cheaper under mimalloc than under glibc malloc.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Browsers cap this themselves (Chromium at two hours).
const PREFLIGHT_MAX_AGE: Duration = Duration::from_secs(7_200);

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();

    let recorder_config = RecorderConfig::from_env().context("invalid recorder settings")?;
    let mut arguments = std::env::args_os().skip(1);
    if let Some(argument) = arguments.next() {
        let backups = arguments
            .next()
            .filter(|_| argument == "--restore" && arguments.next().is_none())
            .context("the only argument is --restore <folder>, with RECORDER_PATH set")?;
        let folder = recorder_config
            .path
            .context("--restore needs RECORDER_PATH, the folder to restore into")?;
        let days = recorder::restore(&folder, std::path::Path::new(&backups))?;
        info!(days, path = %folder.display(), "restored the recorder's database");
        return Ok(());
    }

    let census_config = CensusConfig::from_env().context("invalid census settings")?;
    let layouts_config = LayoutsConfig::from_env().context("invalid settings of shared layouts")?;
    let config = Config::from_env().context("failed to load configuration")?;
    let addr: SocketAddr = format!("{}:{}", config.host, config.port)
        .parse()
        .context("invalid bind address")?;

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .context("failed to bind tcp listener")?;
    hyperliquid::budget().start(Limits::from_env()?);
    let ccxt = CcxtService::start(&config).context("failed to start CCXT owners")?;
    // Held until the server ends: what records has no viewer to keep it open.
    let _contexts = hyperliquid::runs_without_viewers()
        .then(|| ccxt.hyperliquid_contexts().hold())
        .transpose()
        .context("failed to open Hyperliquid's socket")?;
    ccxt.prewarm();
    let phoenix = Arc::new(PhoenixExchange::new().context("failed to start Phoenix adapter")?);
    let txflow = Arc::new(TxflowExchange::new().context("failed to start TxFlow adapter")?);

    let mut registry = ExchangeRegistry::new();
    for venue in Venue::ALL {
        registry.register(Arc::new(CcxtExchange::new(venue, ccxt.clone())));
    }
    registry.register(phoenix.clone());
    registry.register(txflow.clone());
    registry.register(Arc::new(
        VariationalExchange::new().context("failed to start Variational adapter")?,
    ));

    let realtime = RealtimeService::new(ccxt.clone())
        .with_native(phoenix)
        .with_native(txflow);

    let recorder = Recorder::start(recorder_config).await;
    liquidation_history::start(&recorder, &ccxt, &realtime, &config);
    let layouts = Layouts::start(&recorder, layouts_config);
    let past = Past::start(&recorder, &registry, &config);
    let exchanges: Vec<_> = registry.ids().into_iter().map(String::from).collect();
    let registry = Arc::new(registry);
    let state = AppState::new(registry.clone(), realtime.clone()).with_recorder(recorder.clone());
    let off: Vec<_> = sources::off().collect();
    if !off.is_empty() {
        info!(?off, "sources switched off");
    }
    let books = Books::start(&recorder, &registry, &realtime);
    let closes = DailyCloses::start(&recorder, &registry, sources::is_off).await;
    let breadth = Breadth::start(&registry, &closes);
    let rounds = Rounds::start(&recorder, &registry, state.market_stats());
    let market_history = MarketHistory::new(
        &config,
        ccxt.clone(),
        registry.clone(),
        recorder.clone(),
        sources::is_off,
    )
    .context("failed to start the market history")?;
    let ratios = Ratios::start(&market_history, past.idle("binance"));
    let settlements = Settlements::start(&market_history).await;
    let defillama = DefiLlamaService::from_env().context("failed to start DefiLlama client")?;
    let dex_pools = DexPoolsService::from_env(registry.clone())
        .context("failed to start GeckoTerminal client")?;
    let ethos = EthosService::from_env().context("failed to start Ethos client")?;
    let fear_greed = FearGreedService::from_env().context("failed to start Fear & Greed client")?;
    let hyperliquid_stats =
        HyperliquidStats::from_env().context("failed to start Hyperliquid statistics client")?;
    let mempool_space =
        MempoolSpaceService::from_env().context("failed to start mempool.space client")?;
    let options = OptionsService::new(OptionsConfig::from_env(&config))
        .context("failed to start the options")?;
    let series = SeriesService::new(series::Deps {
        config: SeriesConfig::from_env()?,
        defillama: defillama.clone(),
        fear_greed: fear_greed.clone(),
        mempool_space: mempool_space.clone(),
        recorder: recorder.clone(),
        registry: registry.clone(),
    })
    .context("failed to start the series")?;

    let network = NetworkService::new(
        NetworkConfig::new(&config.hyperliquid_base_url),
        hyperliquid::budget().clone(),
        defillama.clone(),
    )
    .context("failed to start Hyperliquid's own figures")?;
    network::record::start(&recorder, &network);
    let jupiter = Jupiter::new(JupiterConfig::from_env().context("invalid Jupiter settings")?)
        .context("failed to start Jupiter's census")?;
    let trades = Trades::new(
        &config.hyperliquid_base_url,
        ccxt.hyperliquid_contexts().clone(),
        hyperliquid::budget().clone(),
    )
    .context("failed to prepare Hyperliquid's trades")?;
    let wallets = HyperliquidWallets::new(
        &config.hyperliquid_base_url,
        hyperliquid::budget().clone(),
        ccxt.hyperliquid_contexts().clone(),
        trades.clone(),
        hyperliquid_stats.clone(),
    )
    .context("failed to prepare Hyperliquid's census")?;
    let state_folder = census_config
        .path
        .as_deref()
        .and_then(std::path::Path::parent);
    let lighter = LighterConfig::from_env(&config, state_folder.unwrap_or("".as_ref()).into())
        .and_then(Lighter::new)
        .context("failed to prepare Lighter's census")?;
    let census = Census::start(
        census_config,
        vec![Arc::new(wallets), Arc::new(lighter), Arc::new(jupiter)],
        hyperliquid::budget().clone(),
    )
    .await;
    let twaps = Twaps::start(
        &census,
        &config.hyperliquid_base_url,
        hyperliquid::budget().clone(),
        ccxt.hyperliquid_contexts().clone(),
        trades,
    )
    .context("failed to start watching TWAPs")?;
    let apps = AppsConfig::from_env(&config.hyperliquid_base_url);
    apps::job::start(&recorder, apps.clone(), hyperliquid::budget().clone())
        .context("failed to start reading Hyperliquid's apps")?;
    let outcomes = OutcomesService::new(
        OutcomesConfig::new(&config.hyperliquid_base_url),
        hyperliquid::budget().clone(),
    )
    .context("failed to start Hyperliquid's outcome markets")?;

    let events = Events::from_env(&recorder, registry.clone(), &outcomes)
        .await
        .context("failed to start the events")?;
    let exchange_status = ExchangeStatus::start(&events, &recorder, registry.clone())
        .await
        .context("failed to start the exchanges' status")?;

    let app = Router::new()
        .route("/healthz", get(web::health))
        .route("/v1/fetchTrades", post(web::fetch_trades))
        .route("/v1/fetchTickers", post(web::fetch_tickers))
        .route("/v1/fetchOHLCV", post(web::fetch_ohlcv))
        .route("/v1/fetchOrderBook", post(web::fetch_order_book))
        .route("/v1/fetchMarkets", post(web::fetch_markets))
        .route("/v1/fetchMarketStats", post(web::fetch_market_stats))
        .route("/v1/capabilities", get(web::capabilities))
        .route("/v1/ws", get(web::trades_stream_ws))
        .with_state(state.clone())
        .merge(correlations::router(registry.clone(), closes.clone()))
        .merge(sectors::router(registry.clone()))
        .merge(impact::router(registry.clone()))
        .merge(layouts::router(layouts))
        .merge(contract::router(Contracts::new(
            market_history.clone(),
            state.market_stats().clone(),
        )))
        .merge(market_history::router(market_history))
        .merge(defillama::router(defillama))
        .merge(network::router(network))
        .merge(apps::router(recorder.clone(), apps))
        .merge(outcomes::router(outcomes))
        .merge(dex_pools::router(dex_pools))
        .merge(fear_greed::router(fear_greed))
        .merge(ethos::tokens::router(
            ethos.clone(),
            registry.clone(),
            recorder.clone(),
        ))
        .merge(ethos::router(ethos))
        .merge(mempool_space::router(mempool_space))
        .merge(options::router(options))
        .merge(hyperliquid_stats::router(hyperliquid_stats))
        .merge(series::router(series))
        .merge(census::router(census.clone()))
        .merge(twaps::router(twaps))
        .merge(events::router(events.clone()))
        .merge(exchange_status::router(exchange_status.clone()))
        .merge(us_close::router(recorder.clone(), exchanges.clone()))
        .merge(liquidation_history::router(
            recorder.clone(),
            exchanges.clone(),
        ))
        .merge(recorder::router(recorder.clone(), exchanges))
        // Snapshots run to 1.2 MB of JSON, the DefiLlama list to 3 MB. Cloudflare
        // compresses towards browsers, but the way to it, and clients that go
        // around it, get what leaves here. Under 1 KB gzip saves no round trip.
        // Level 3 costs half the CPU of the default (6) for 6% more bytes; level 1
        // nearly doubles the bytes.
        .layer(
            CompressionLayer::new()
                .quality(CompressionLevel::Precise(3))
                .compress_when(DefaultPredicate::new().and(SizeAbove::new(1024))),
        )
        .layer(TraceLayer::new_for_http())
        // Every JSON POST from a browser is preflighted. Without a lifetime the
        // answer is forgotten within seconds and each poll pays a round trip.
        // The headers asked for are allowed by name: `*` does not stand for
        // `Authorization`, with which a shared layout is removed.
        .layer(
            CorsLayer::permissive()
                .allow_headers(AllowHeaders::mirror_request())
                .max_age(PREFLIGHT_MAX_AGE),
        );

    info!(
        host = %config.host,
        port = config.port,
        hyperliquid_url = %config.hyperliquid_base_url,
        lighter_rest_url = %config.lighter_rest_base_url,
        lighter_ws_url = %config.lighter_ws_url,
        "server started"
    );

    let (stop, stopping) = tokio::sync::oneshot::channel();
    // Who opens a shared layout is told apart by address, and without a proxy
    // before Ferris that is the connection's.
    let app = app.into_make_service_with_connect_info::<SocketAddr>();
    let server = axum::serve(listener, app)
        // Realtime frames are small, frequent writes. With Nagle's algorithm a
        // frame waits for the peer's (delayed) ACK of the previous one.
        .tcp_nodelay(true)
        .with_graceful_shutdown(async {
            let _ = stopping.await;
        })
        .into_future();
    tokio::pin!(server);
    let result = tokio::select! {
        result = &mut server => Some(result),
        _ = shutdown_signal() => None,
    };
    let _ = stop.send(());
    // Cancel acquisition before awaiting Axum's in-flight HTTP drain. Upgraded
    // websockets are separate tasks and must be closed/joined explicitly.
    state.shutdown_websockets().await;
    census.stop().await;
    past.stop().await;
    ratios.stop().await;
    books.stop().await;
    breadth.stop().await;
    closes.stop().await;
    settlements.stop().await;
    rounds.stop().await;
    exchange_status.stop();
    events.stop().await;
    recorder.stop().await;
    state
        .shutdown_realtime()
        .await
        .context("failed to stop realtime adapters")?;
    let owners = ccxt.shutdown().await.context("failed to stop CCXT owners");
    let result = match result {
        Some(result) => result,
        None => server.await,
    };
    owners?;
    result.context("server error")?;

    Ok(())
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    fmt()
        .with_env_filter(filter)
        .with_max_level(Level::INFO)
        .init();
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = signal::ctrl_c().await {
            tracing::error!(error = %err, "failed to listen for ctrl-c signal");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match signal::unix::signal(signal::unix::SignalKind::terminate()) {
            Ok(mut signal_stream) => {
                signal_stream.recv().await;
            }
            Err(err) => {
                tracing::error!(error = %err, "failed to listen for terminate signal");
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    info!("shutdown signal received");
}
