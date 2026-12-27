use std::sync::atomic::{AtomicU32, Ordering::SeqCst};

use async_trait::async_trait;
use axum::http::StatusCode;
use serde_json::{json, Value};

use super::{
    types::{Point, SeriesError as Error},
    *,
};
use crate::{
    exchanges::traits::{ExchangeError, MarketDataExchange},
    market_stats::make_market_id,
    models::*,
    recorder::{RecorderConfig, DAY, HOUR},
};

#[test]
fn points_come_in_order_at_the_start_of_their_period() {
    let now = 10 * DAY + HOUR;
    let at = |step, shape, history: &[Point]| Points::at(now, step, shape, history.to_vec());
    let day = at(
        Step::Day,
        Shape::Level,
        &[
            (10 * DAY + 5, 4.0),
            (8 * DAY, 1.0),
            (10 * DAY, 3.0),
            (9 * DAY, f64::NAN),
        ],
    );
    // A day without a value stays out, and the later of two stands.
    assert_eq!(day.history, [(8 * DAY, 1.0), (10 * DAY, 4.0)]);
    assert!(day.partial);
    assert!(!at(Step::Day, Shape::Level, &[(9 * DAY, 1.0)]).partial);

    let flow = at(Step::Day, Shape::Flow, &[(9 * DAY, 1.0), (10 * DAY, 9.0)]);
    assert_eq!((flow.history, flow.partial), (vec![(9 * DAY, 1.0)], false));
    let hours = at(Step::Hour, Shape::Level, &[(10 * DAY + 7, 1.0), (now, 2.0)]);
    assert_eq!(hours.history, [(10 * DAY, 1.0), (now, 2.0)]);
    // A report keeps its date.
    let week = at(
        Step::Week,
        Shape::Level,
        &[(3 * DAY + 9, 1.0), (9 * DAY, 2.0)],
    );
    assert_eq!(week.history, [(3 * DAY, 1.0), (9 * DAY, 2.0)]);
    assert!(!week.partial);
    let week = at(Step::Week, Shape::Flow, &[(3 * DAY, 1.0), (9 * DAY, 2.0)]);
    assert_eq!(week.history, [(3 * DAY, 1.0)]);
}

/// Every provider's rows, without asking anybody.
#[tokio::test]
async fn ids_are_spelled_alike_and_belong_to_one_series() {
    let service = SeriesService::new(deps(SeriesConfig::default()).await).unwrap();
    let mut seen = HashSet::new();
    for (_, registered) in service.providers() {
        for info in registered.provider.series() {
            let id = &info.id;
            assert!(seen.insert(id.clone()), "{id} is there twice");
            assert!(id.contains('.') && !id.contains([' ', '_', '/']), "{id}");
            assert_eq!(*id, id.to_lowercase());
            assert_eq!(info.asset.is_some(), id.starts_with("asset."), "{id}");
            if let (Some(pattern), Some(asset)) = (&info.pattern, &info.asset) {
                assert_eq!(pattern.replacen('*', asset, 1), *id);
            }
            assert!(!info.name.is_empty() && !info.group.is_empty(), "{id}");
        }
    }
}

/// Two datasets: `good` with several series, and one that does what it is told.
struct Fake {
    id: &'static str,
    calls: Arc<AtomicU32>,
    /// The next loads: 0 succeeds.
    status: Arc<AtomicU32>,
}

#[async_trait]
impl Provider for Fake {
    fn source(&self) -> Source {
        Source {
            id: self.id,
            name: self.id,
            url: "https://example.com",
            credit: match self.id {
                "first" => "Data: First, CC BY 4.0",
                _ => "Data: Second",
            },
            rate: Rate::PerMinute(60),
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        let row = |coin: &str, measure: &str| SeriesInfo {
            dataset: "good".into(),
            key: measure.into(),
            shape: Shape::Flow,
            ..SeriesInfo::of_asset(
                coin,
                measure,
                format!("{coin} {measure}"),
                "Test",
                Unit::Usd,
            )
        };
        match self.id {
            "first" => vec![
                row("PEPE", "fees"),
                row("PEPE", "revenue"),
                row("PEPE", "gone"),
            ],
            _ => vec![
                row("PEPE", "cap"),
                SeriesInfo {
                    dataset: "slow".into(),
                    ..SeriesInfo::of_market("market.slow", "Slow", "Test", Unit::Index)
                },
            ],
        }
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::daily(Duration::from_secs(3600))
    }

    async fn load(&self, dataset: &str, ctx: &Context) -> Result<Loaded, Error> {
        self.calls.fetch_add(1, SeqCst);
        if dataset == "slow" {
            std::future::pending::<()>().await;
        }
        match self.status.load(SeqCst) {
            0 => {}
            429 => {
                return Err(Error::RateLimited {
                    source_name: "first".into(),
                    retry_after: Some(Duration::from_secs(7)),
                })
            }
            _ => return Err(ctx.failed("HTTP 500")),
        }
        let flow = |history: &[Point]| Points::new(Step::Day, Shape::Flow, history.to_vec());
        let mut fees = flow(&[(DAY, 10.0), (2 * DAY, 30.0)]);
        fees.parts = [("a", 1.0), ("b", 29.0)]
            .map(|(name, value)| Part {
                name: name.into(),
                value,
            })
            .into();
        Ok(Loaded {
            series: HashMap::from([
                ("fees".into(), fees),
                ("cap".into(), flow(&[(DAY, 1_000.0), (3 * DAY, 5.0)])),
                // Earns nothing, ever.
                ("revenue".into(), flow(&[(DAY, 0.0), (2 * DAY, 0.0)])),
            ]),
            fetched_at: (self.id == "first").then_some(5),
            stale: false,
        })
    }
}

/// Multiples, and one that reads another computed series.
struct Computed;

#[async_trait]
impl Provider for Computed {
    fn source(&self) -> Source {
        Source {
            id: "ferris",
            name: "Lattice",
            url: "",
            credit: "",
            rate: Rate::Elsewhere,
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        let row = |measure: &str, inputs: &[&str]| SeriesInfo {
            inputs: inputs.iter().map(|id| id.to_string()).collect(),
            ..SeriesInfo::of_asset("PEPE", measure, measure, "Test", Unit::Ratio)
        };
        vec![
            row("cap-to-fees", &["asset.pepe.cap", "asset.pepe.fees"]),
            row("circle", &["asset.pepe.fees"]),
            row("impossible", &["asset.pepe.fees", "asset.pepe.unheard-of"]),
        ]
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::AT_HAND
    }

    async fn load(&self, dataset: &str, ctx: &Context) -> Result<Loaded, Error> {
        if dataset == "asset.pepe.circle" {
            ctx.series("asset.pepe.cap-to-fees").await?;
        }
        let (cap, fees) = (
            ctx.series("asset.pepe.cap").await?,
            ctx.series("asset.pepe.fees").await?,
        );
        let ratio = cap.history()[0].1 / fees.history()[0].1;
        let points = Points::new(Step::Day, Shape::Level, [(DAY, ratio)]);
        Ok(Loaded::one(dataset, points))
    }
}

/// Lists one market, a thousand PEPE.
struct Exchange;

fn kpepe() -> String {
    make_market_id("phoenix", UnifiedMarketType::Perp, None, None, "kPEPE").unwrap()
}

fn unsupported<T>() -> Result<T, ExchangeError> {
    Err(ExchangeError::UnsupportedFeature("test".into()))
}

#[async_trait]
impl MarketDataExchange for Exchange {
    fn id(&self) -> &'static str {
        "phoenix"
    }
    fn capabilities(&self) -> ExchangeDataCapabilities {
        ExchangeDataCapabilities::unsupported()
    }
    async fn fetch_trades(&self, _: FetchTradesParams) -> Result<Vec<CcxtTrade>, ExchangeError> {
        unsupported()
    }
    /// A candle a day since the epoch, three a page, with the day as its close.
    async fn fetch_ohlcv(&self, asked: FetchOhlcvParams) -> Result<Vec<CcxtOhlcv>, ExchangeError> {
        assert_eq!(asked.timeframe.as_deref(), Some("1d"));
        let first = (asked.since.unwrap() as i64 + DAY - 1) / DAY;
        let today = crate::proxy_cache::now_ms() as i64 / DAY;
        let days = (first..=today).take(3);
        Ok(days
            .map(|day| ((day * DAY) as u64, 0.0, 0.0, 0.0, day as f64, None))
            .collect())
    }
    async fn fetch_order_book(
        &self,
        _: FetchOrderBookParams,
    ) -> Result<CcxtOrderBook, ExchangeError> {
        unsupported()
    }
    async fn fetch_markets(&self, _: FetchMarketsParams) -> Result<MarketCatalog, ExchangeError> {
        let market = json!({
            "exchange": "phoenix", "symbol": "kPEPE/USD", "base": "kPEPE", "quote": "USD",
            "type": "perp", "assetClass": null, "expiry": null, "active": true, "info": {},
            "marketId": kpepe(), "exchangeMarketId": "kPEPE", "category": null, "dex": null,
            "contractType": null, "settle": null, "settlementAssetId": null,
        });
        Ok(MarketCatalog {
            markets: vec![serde_json::from_value(market).unwrap()],
            timestamp: 0,
        })
    }
}

async fn deps(config: SeriesConfig) -> Deps {
    let mut registry = ExchangeRegistry::new();
    registry.register(Arc::new(Exchange));
    Deps {
        config,
        defillama: DefiLlamaService::new(Default::default()).unwrap(),
        fear_greed: FearGreedService::new(Default::default()).unwrap(),
        mempool_space: MempoolSpaceService::new(Default::default()).unwrap(),
        recorder: Recorder::start(RecorderConfig::default()).await,
        registry: Arc::new(registry),
    }
}

struct App {
    service: SeriesService,
    base: String,
    calls: Arc<AtomicU32>,
    status: Arc<AtomicU32>,
}

impl App {
    async fn new(config: SeriesConfig) -> Self {
        let (calls, status) = <(Arc<AtomicU32>, Arc<AtomicU32>)>::default();
        let fake = |id| -> Box<dyn Provider> {
            Box::new(Fake {
                id,
                calls: calls.clone(),
                status: status.clone(),
            })
        };
        let providers = vec![Box::new(Computed) as _, fake("first"), fake("second")];
        let service = SeriesService::with(providers, deps(config).await).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = router(service.clone());
        tokio::spawn(async move { axum::serve(listener, app).await });
        Self {
            base,
            service,
            calls,
            status,
        }
    }

    async fn get(&self, path: &str) -> (StatusCode, Value, Option<String>) {
        let response = reqwest::get(format!("{}{path}", self.base)).await.unwrap();
        let retry_after = response.headers().get("retry-after");
        let retry_after = retry_after.map(|wait| wait.to_str().unwrap().to_string());
        (
            response.status(),
            response.json().await.unwrap(),
            retry_after,
        )
    }

    async fn ids(&self, query: &str) -> Vec<String> {
        let (_, body, _) = self.get(&format!("/v1/series{query}")).await;
        let rows = body["series"].as_array().unwrap().iter();
        let ids = rows.map(|row| {
            row["id"]
                .as_str()
                .unwrap()
                .trim_start_matches("asset.pepe.")
        });
        ids.map(String::from).collect()
    }
}

#[tokio::test]
async fn a_dataset_is_loaded_once_and_what_it_lacks_is_no_longer_listed() {
    let app = App::new(SeriesConfig::default()).await;
    // Of no coin first; what cannot be computed is not there.
    assert_eq!(
        app.ids("").await,
        [
            "market.slow",
            "fees",
            "revenue",
            "gone",
            "cap",
            "cap-to-fees",
            "circle"
        ]
    );
    let (one, two) = tokio::join!(
        app.get("/v1/series/asset.pepe.fees"),
        app.get("/v1/series/asset.KPEPE.fees")
    );
    assert_eq!(one.1, two.1);
    assert_eq!(one.1["id"], "asset.pepe.fees");
    assert_eq!(one.1["history"], json!([[DAY, 10.0], [2 * DAY, 30.0]]));
    assert_eq!(one.1["parts"][0], json!({"name": "b", "value": 29.0}));
    for id in ["revenue", "gone"] {
        let (status, body, _) = app.get(&format!("/v1/series/asset.pepe.{id}")).await;
        assert_eq!(
            (status, &body["code"]),
            (StatusCode::NOT_FOUND, &json!("SERIES_NOT_FOUND"))
        );
    }
    assert_eq!(app.calls.load(SeqCst), 1);
    let listed = app.ids("?group=test&asset=1000pepe").await;
    assert_eq!(listed, ["fees", "cap", "cap-to-fees", "circle"]);
}

#[tokio::test]
async fn a_market_says_which_coin_is_meant() {
    let app = App::new(SeriesConfig::default()).await;
    let market = kpepe().replace('"', "%22").replace(['[', ']'], "");
    let path = format!("/v1/series?marketId=%5B{market}%5D&asset=BTC");
    let (_, body, _) = app.get(&path).await;
    assert_eq!(
        (&body["asset"], &body["total"]),
        (&json!("pepe"), &json!(6))
    );
    assert_eq!(body["series"][0]["pattern"], "asset.*.fees");
    // Known, but without a series here; not known; both a coin and a stock.
    for (asset, understood) in [
        ("BTC", json!("btc")),
        ("XYZ-MSTR", Value::Null),
        ("STX", Value::Null),
    ] {
        let (_, body, _) = app.get(&format!("/v1/series?asset={asset}")).await;
        assert_eq!(
            (&body["asset"], &body["total"]),
            (&understood, &json!(0)),
            "{asset}"
        );
    }
    let (status, ..) = app
        .get("/v1/series?marketId=%5B%22phoenix%22,%22perp%22,null,null,%22X%22%5D")
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn a_computed_series_is_credited_to_what_it_read_and_as_old() {
    let app = App::new(SeriesConfig::default()).await;
    let (status, body, _) = app.get("/v1/series/asset.pepe.cap-to-fees").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["history"], json!([[DAY, 100.0]]));
    assert_eq!(
        (&body["source"], &body["sourceName"]),
        (&json!("ferris"), &json!("second and first"))
    );
    assert_eq!(body["credit"], "Data: Second; Data: First, CC BY 4.0");
    assert_eq!(
        (&body["fetchedAt"], &body["stale"]),
        (&json!(5), &json!(false))
    );
    let (status, ..) = app.get("/v1/series/asset.pepe.circle").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);

    // Without one of its sources it is not there either.
    let app = App::new(SeriesConfig {
        is_off: |source| source == "second",
        ..SeriesConfig::default()
    })
    .await;
    assert_eq!(app.ids("").await, ["fees", "revenue", "gone", "circle"]);
    let (status, ..) = app.get("/v1/series/asset.pepe.cap").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_source_that_fails_leaves_the_old_value_marked_stale() {
    let config = || SeriesConfig {
        ttl: Some(Duration::ZERO),
        failure_backoff: Duration::ZERO,
        ..SeriesConfig::default()
    };
    let app = App::new(config()).await;
    app.get("/v1/series/asset.pepe.fees").await;
    app.status.store(500, SeqCst);
    let (status, body, _) = app.get("/v1/series/asset.pepe.fees").await;
    assert_eq!((status, &body["stale"]), (StatusCode::OK, &json!(true)));
    let (_, body, _) = app
        .get("/v1/series/latest?ids=asset.pepe.fees,market.no")
        .await;
    assert_eq!(
        (&body["series"][0]["value"], &body["series"][0]["stale"]),
        (&json!(30.0), &json!(true))
    );

    let app = App::new(config()).await;
    app.status.store(429, SeqCst);
    let (status, body, retry_after) = app.get("/v1/series/asset.pepe.fees").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "UPSTREAM_RATE_LIMITED");
    assert_eq!(retry_after.as_deref(), Some("7"));
    app.status.store(500, SeqCst);
    let (status, body, _) = app.get("/v1/series/asset.pepe.cap-to-fees").await;
    assert_eq!(
        (status, &body["code"]),
        (StatusCode::BAD_GATEWAY, &json!("UPSTREAM_REQUEST_FAILED"))
    );
}

#[tokio::test]
async fn nobody_waits_for_ever() {
    let app = App::new(SeriesConfig {
        patience: Duration::from_millis(50),
        ..SeriesConfig::default()
    })
    .await;
    let (status, body, retry_after) = app.get("/v1/series/market.slow").await;
    assert_eq!(
        (status, retry_after.as_deref()),
        (StatusCode::SERVICE_UNAVAILABLE, Some("10"))
    );
    assert_eq!(body["message"], "`market.slow` is still loading");
    let (status, ..) = app.get("/v1/series/asset.pepe.cap").await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn closes_are_paged_up_to_today() {
    let app = App::new(SeriesConfig::default()).await;
    let ctx = Context {
        service: app.service.clone(),
        source: app.service.inner.providers[1].source,
        turn: app.service.inner.providers[1].turn.clone(),
        is_computed: false,
        inputs: Mutex::default(),
    };
    let today = crate::proxy_cache::now_ms() as i64 / DAY;
    let closes = ctx
        .closes("phoenix", "BTC/USD", Value::Null, (today - 7) * DAY + 1)
        .await
        .unwrap();
    let days: Vec<_> = (today - 6..=today)
        .map(|day| (day * DAY, day as f64))
        .collect();
    assert_eq!(closes, days);
    let nowhere = ctx.closes("nowhere", "BTC/USD", Value::Null, 0).await;
    assert!(matches!(nowhere, Err(Error::InvalidExchange(_))));
}
