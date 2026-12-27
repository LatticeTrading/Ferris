//! `/v1/series` over mocks, for the tests of its providers.
//!
//! [`Setup::new`] has every source on a port that answers nothing, so a test
//! names the ones it needs: `setup.set("COINMETRICS_BASE_URL", &mock.base)`.

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU16, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use axum::{
    extract::State,
    http::{header, HeaderMap, StatusCode, Uri},
    response::{IntoResponse, Response},
    Router,
};
use ferris_market_data_backend::{
    defillama::{DefiLlamaConfig, DefiLlamaService},
    exchanges::registry::ExchangeRegistry,
    fear_greed::{FearGreedConfig, FearGreedService},
    mempool_space::{MempoolSpaceConfig, MempoolSpaceService},
    recorder::{Recorder, RecorderConfig},
    series::{self, Deps, SeriesConfig, SeriesService},
};
use serde_json::Value;

const NOWHERE: &str = "http://127.0.0.1:1";

type Answer = dyn Fn(&str) -> Option<String> + Send + Sync;

/// A source. It counts what it is asked.
pub struct Upstream {
    pub base: String,
    calls: Mutex<Vec<String>>,
    /// The headers of the last request.
    headers: Mutex<HeaderMap>,
    forced_status: AtomicU16,
    /// Nothing is answered while a test holds this for writing.
    pub gate: tokio::sync::RwLock<()>,
    answer: Box<Answer>,
}

impl Upstream {
    /// `answer` gets path and query as in `/fng/?limit=0` and gives the body;
    /// `None` is a 404.
    pub async fn start(
        answer: impl Fn(&str) -> Option<String> + Send + Sync + 'static,
    ) -> Arc<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = Arc::new(Self {
            base: format!("http://{}", listener.local_addr().unwrap()),
            calls: Mutex::default(),
            headers: Mutex::default(),
            forced_status: AtomicU16::new(0),
            gate: Default::default(),
            answer: Box::new(answer),
        });
        let app = Router::new().fallback(respond).with_state(upstream.clone());
        tokio::spawn(async move { axum::serve(listener, app).await });
        upstream
    }

    /// Everything asked so far, in order.
    pub fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    /// A header of the last request.
    pub fn header(&self, name: &str) -> Option<String> {
        let headers = self.headers.lock().unwrap();
        Some(headers.get(name)?.to_str().unwrap().to_string())
    }

    /// Answers everything with this status; 0 ends it. 429 asks for 7 seconds.
    pub fn fail_with(&self, status: u16) {
        self.forced_status.store(status, Ordering::SeqCst);
    }
}

async fn respond(State(upstream): State<Arc<Upstream>>, uri: Uri, headers: HeaderMap) -> Response {
    *upstream.headers.lock().unwrap() = headers;
    let asked = uri.path_and_query().unwrap().to_string();
    upstream.calls.lock().unwrap().push(asked.clone());
    let _open = upstream.gate.read().await;
    match upstream.forced_status.load(Ordering::SeqCst) {
        0 => match (upstream.answer)(&asked) {
            Some(body) => body.into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        },
        429 => (StatusCode::TOO_MANY_REQUESTS, [(header::RETRY_AFTER, "7")]).into_response(),
        status => StatusCode::from_u16(status).unwrap().into_response(),
    }
}

pub struct Setup {
    pub config: SeriesConfig,
    pub defillama: DefiLlamaConfig,
    pub fear_greed: FearGreedConfig,
    pub mempool_space: MempoolSpaceConfig,
    pub recorder: Option<Recorder>,
    pub registry: ExchangeRegistry,
}

impl Setup {
    pub fn new() -> Self {
        let settings = [
            "CFTC_BASE_URL",
            "COINBASE_BASE_URL",
            "COINGECKO_BASE_URL",
            "COINMETRICS_BASE_URL",
            "ETHBEAT_BASE_URL",
            "EXPLORE21_BASE_URL",
            "FEDERALRESERVE_BASE_URL",
            "FISCALDATA_BASE_URL",
            "FRANKFURTER_BASE_URL",
            "HACKER_NEWS_BASE_URL",
            "NEWYORKFED_BASE_URL",
            "SEC_BASE_URL",
            "SEC_DATA_BASE_URL",
            "TREASURY_BASE_URL",
            "UPBIT_BASE_URL",
            "WIKIMEDIA_BASE_URL",
        ]
        .map(|name| (name.to_string(), NOWHERE.to_string()));
        Self {
            config: SeriesConfig {
                settings: HashMap::from(settings),
                request_timeout: Duration::from_secs(5),
                ..SeriesConfig::default()
            },
            defillama: DefiLlamaConfig {
                base_url: NOWHERE.into(),
                stablecoins_base_url: NOWHERE.into(),
                ..DefiLlamaConfig::default()
            },
            fear_greed: FearGreedConfig {
                base_url: NOWHERE.into(),
                ..FearGreedConfig::default()
            },
            mempool_space: MempoolSpaceConfig {
                base_url: NOWHERE.into(),
                ..MempoolSpaceConfig::default()
            },
            recorder: None,
            registry: ExchangeRegistry::new(),
        }
    }

    /// A setting of the environment.
    pub fn set(&mut self, name: &str, value: &str) {
        self.config.settings.insert(name.into(), value.into());
    }

    pub async fn start(self) -> Harness {
        let defillama = DefiLlamaService::new(self.defillama).unwrap();
        let recorder = match self.recorder {
            Some(recorder) => recorder,
            None => Recorder::start(RecorderConfig::default()).await,
        };
        let service = SeriesService::new(Deps {
            config: self.config,
            defillama: defillama.clone(),
            fear_greed: FearGreedService::new(self.fear_greed).unwrap(),
            mempool_space: MempoolSpaceService::new(self.mempool_space).unwrap(),
            recorder,
            registry: Arc::new(self.registry),
        })
        .unwrap();
        let app =
            series::router(service).merge(ferris_market_data_backend::defillama::router(defillama));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Harness { base, task }
    }
}

/// `setup` with the real sources that a setting names.
pub async fn live(mut setup: Setup) -> Harness {
    setup.config.settings.clear();
    setup.config.request_timeout = Duration::from_secs(20);
    setup.start().await
}

/// The routes of `/v1/series`, and DefiLlama's.
pub struct Harness {
    pub base: String,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Harness {
    pub async fn get(&self, path: &str) -> (StatusCode, Value, HeaderMap) {
        let response = reqwest::get(format!("{}{path}", self.base)).await.unwrap();
        let (status, headers) = (response.status(), response.headers().clone());
        (status, response.json().await.unwrap(), headers)
    }

    /// The body of a 200.
    pub async fn body(&self, path: &str) -> Value {
        let (status, body, _) = self.get(path).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        body
    }

    /// The ids the catalog lists for a query such as `?asset=HYPE`.
    pub async fn ids(&self, query: &str) -> Vec<String> {
        let body = self.body(&format!("/v1/series{query}")).await;
        let rows = body["series"].as_array().unwrap().iter();
        rows.map(|row| row["id"].as_str().unwrap().to_string())
            .collect()
    }
}

/// `[[ms, value]]` of a reply.
pub fn points(body: &Value) -> Vec<(i64, f64)> {
    serde_json::from_value(body["history"].clone()).unwrap()
}
