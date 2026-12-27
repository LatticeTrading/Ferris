//! Series: published figures over time from many sources, under one catalog.
//!
//! `GET /v1/series` lists them, `/v1/series/{id}` has one with its past, and
//! `/v1/series/latest` the newest values of several. Nothing is fetched before
//! somebody asks, and then a dataset is kept for as long as its provider says.
//!
//! # To add a source
//!
//! 1. Copy `providers/fear_greed.rs` (a service that exists) or
//!    `providers/defillama.rs` to `providers/<source>.rs`, and implement
//!    [`Provider`]: `source`, `series`, `refresh`, `load`.
//! 2. Name it in `providers.rs`: its `mod` line and its line in `all`.
//! 3. Make each catalog row with [`SeriesInfo::of_market`] or
//!    [`SeriesInfo::of_asset`], and change what is not a daily level with
//!    `SeriesInfo { shape: Shape::Flow, ..row }`. Series that come in one reply
//!    share a `dataset`; `key` tells them apart in it.
//! 4. In `load`, ask with [`Context::json`] or [`Context::get`] (budget, limits
//!    and errors are theirs) and hand the values to [`Points::new`], which
//!    sorts them, puts them at the start of their period and drops the running
//!    one of a flow. Leave out what is missing: no zeros, no filled gaps.
//! 5. The address comes from [`Deps::base_url`], which tests replace, any other
//!    setting from [`Deps::setting`].
//! 6. Test it with `tests/support/series.rs` against a mock, as
//!    `tests/series.rs` does. A figure computed from two sources goes into
//!    `providers/derived.rs`, names its `inputs` and reads [`Context::series`].

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::time::Instant;

use crate::{
    coins,
    defillama::DefiLlamaService,
    exchanges::registry::ExchangeRegistry,
    fear_greed::FearGreedService,
    mempool_space::MempoolSpaceService,
    proxy_cache::{self, Downloads, Policy},
    recorder::Recorder,
    sources,
};

mod catalog;
mod context;
mod providers;
mod routes;
#[cfg(test)]
mod tests;
mod types;

pub use context::{off_the_workers, Context};
pub(crate) use routes::coin_of;
pub use routes::router;
pub use types::{
    Fact, Loaded, Part, Point, Points, Rate, Refresh, SeriesError, SeriesInfo, Shape, Source, Step,
    Unit,
};

use catalog::{Catalog, Credits, Row};
use context::{Inputs, Turn};

const MAX_DATASETS: usize = 256;
/// The recorder's coins come and go, everything else stays.
const CATALOG_TTL: Duration = Duration::from_secs(60);

/// A source of series.
#[async_trait]
pub trait Provider: Send + Sync {
    fn source(&self) -> Source;

    /// Every row of the catalog it adds, from memory.
    fn series(&self) -> Vec<SeriesInfo>;

    /// Series that are too many for the catalog, found by words in lower case
    /// that each have to be in the name or the id.
    async fn search(&self, _words: &[&str]) -> Result<Vec<SeriesInfo>, SeriesError> {
        Ok(Vec::new())
    }

    /// One of those, by its id in lower case. `None`: not one of this source's.
    async fn find(&self, _id: &str) -> Result<Option<SeriesInfo>, SeriesError> {
        Ok(None)
    }

    fn refresh(&self, dataset: &str) -> Refresh;

    /// One dataset, which may hold many series.
    async fn load(&self, dataset: &str, ctx: &Context) -> Result<Loaded, SeriesError>;

    /// Datasets loaded side by side.
    fn at_once(&self) -> usize {
        2
    }
}

#[derive(Clone)]
pub struct SeriesConfig {
    /// The environment: `COINMETRICS_BASE_URL`, `EXPLORE21_KEY`. Providers read
    /// it through [`Deps`].
    pub settings: HashMap<String, String>,
    /// Instead of each dataset's own time to live.
    pub ttl: Option<Duration>,
    /// Wait after a failed refresh before the same dataset is tried again.
    pub failure_backoff: Duration,
    pub request_timeout: Duration,
    /// The longest a viewer waits. The load goes on, and the next request has
    /// it.
    pub patience: Duration,
    /// Which sources the operator switched off.
    pub is_off: fn(&str) -> bool,
}

impl Default for SeriesConfig {
    fn default() -> Self {
        Self {
            settings: HashMap::new(),
            ttl: None,
            failure_backoff: Duration::from_secs(30),
            request_timeout: Duration::from_secs(20),
            patience: Duration::from_secs(30),
            is_off: sources::is_off,
        }
    }
}

impl SeriesConfig {
    pub fn from_env() -> Result<Self, SeriesError> {
        let settings: HashMap<_, _> = std::env::vars_os()
            .filter_map(|(name, value)| Some((name.into_string().ok()?, value.into_string().ok()?)))
            .collect();
        let ttl = settings.get("SERIES_CACHE_TTL_SECONDS");
        let ttl = ttl.map(|seconds| {
            seconds
                .trim()
                .parse()
                .map(Duration::from_secs)
                .map_err(|_| {
                    SeriesError::Internal(format!(
                        "invalid SERIES_CACHE_TTL_SECONDS value: {seconds}"
                    ))
                })
        });
        Ok(Self {
            ttl: ttl.transpose()?,
            settings,
            ..Self::default()
        })
    }
}

/// What providers are made of.
#[derive(Clone)]
pub struct Deps {
    pub config: SeriesConfig,
    pub defillama: DefiLlamaService,
    pub fear_greed: FearGreedService,
    pub mempool_space: MempoolSpaceService,
    pub recorder: Recorder,
    pub registry: Arc<ExchangeRegistry>,
}

impl Deps {
    /// A setting that is there and not empty.
    pub fn setting(&self, name: &str) -> Option<&str> {
        let value = self.config.settings.get(name)?.trim();
        (!value.is_empty()).then_some(value)
    }

    /// The root of a source's API: the setting `name`, or `default`.
    pub fn base_url(&self, name: &str, default: &str) -> Result<reqwest::Url, SeriesError> {
        reqwest::Url::parse(self.setting(name).unwrap_or(default))
            .ok()
            .filter(|url| !url.cannot_be_a_base())
            .ok_or_else(|| SeriesError::Internal(format!("{name} is not a valid URL")))
    }
}

struct Registered {
    provider: Box<dyn Provider>,
    source: Source,
    turn: Arc<Turn>,
    /// One for each: a computed series waits for others while it holds its
    /// own.
    downloads: Downloads,
}

/// A dataset as it is kept.
struct Dataset {
    series: HashMap<String, Points>,
    fetched_at: Option<u64>,
    stale: bool,
}

type Slot = proxy_cache::Slot<Dataset, SeriesError>;

struct Entry {
    slot: Arc<Slot>,
    last_used: Instant,
}

struct Kept {
    made: Instant,
    /// The recorder had its first round, and so its coins.
    has_figures: bool,
    catalog: Arc<Catalog>,
}

struct Inner {
    providers: Vec<Registered>,
    client: reqwest::Client,
    recorder: Recorder,
    registry: Arc<ExchangeRegistry>,
    config: SeriesConfig,
    datasets: Mutex<HashMap<String, Entry>>,
    catalog: Mutex<Option<Kept>>,
    /// Series whose source answered without them, or with nothing but zeros.
    /// They are not listed until it has something.
    blank: Mutex<HashSet<String>>,
}

#[derive(Clone)]
pub struct SeriesService {
    inner: Arc<Inner>,
}

/// A series with its past.
pub struct Series {
    row: Arc<Row>,
    data: Arc<Dataset>,
    read_at: u64,
    stale: bool,
}

impl Series {
    pub fn points(&self) -> &Points {
        &self.data.series[&self.row.info.key]
    }

    /// Oldest first, ms.
    pub fn history(&self) -> &[Point] {
        self.points().history()
    }

    pub fn is_stale(&self) -> bool {
        self.stale || self.data.stale
    }

    pub fn fetched_at(&self) -> u64 {
        self.data.fetched_at.unwrap_or(self.read_at)
    }

    fn info(&self) -> &SeriesInfo {
        &self.row.info
    }

    fn name(&self) -> &str {
        self.points().name.as_ref().unwrap_or(&self.info().name)
    }
}

impl SeriesService {
    pub fn new(deps: Deps) -> Result<Self, SeriesError> {
        Self::with(providers::all(&deps)?, deps)
    }

    fn with(providers: Vec<Box<dyn Provider>>, deps: Deps) -> Result<Self, SeriesError> {
        let timeout = deps.config.request_timeout;
        let providers = providers.into_iter().map(|provider| {
            let source = provider.source();
            Registered {
                turn: Arc::new(Turn::new(source.rate)),
                downloads: Downloads::new(provider.at_once(), timeout),
                source,
                provider,
            }
        });
        let client = reqwest::Client::builder()
            .user_agent("ferris-market-data-backend/series")
            .timeout(timeout)
            .build()
            .map_err(|error| SeriesError::Internal(error.to_string()))?;
        Ok(Self {
            inner: Arc::new(Inner {
                providers: providers.collect(),
                client,
                recorder: deps.recorder,
                registry: deps.registry,
                config: deps.config,
                datasets: Default::default(),
                catalog: Default::default(),
                blank: Default::default(),
            }),
        })
    }

    /// The providers that are not switched off.
    fn providers(&self) -> impl Iterator<Item = (usize, &Registered)> {
        let is_off = self.inner.config.is_off;
        let all = self.inner.providers.iter().enumerate();
        all.filter(move |(_, registered)| !is_off(registered.source.id))
    }

    fn catalog(&self) -> Arc<Catalog> {
        let mut kept = self.inner.catalog.lock();
        let has_figures = self.inner.recorder.latest_figures().is_some();
        if let Some(kept) = &*kept {
            if kept.made.elapsed() < CATALOG_TTL && kept.has_figures == has_figures {
                return kept.catalog.clone();
            }
        }
        let listed = self
            .providers()
            .map(|(at, registered)| (at, registered.source, registered.provider.series()));
        let catalog = Arc::new(Catalog::new(listed.collect()));
        *kept = Some(Kept {
            made: Instant::now(),
            has_figures,
            catalog: catalog.clone(),
        });
        catalog
    }

    /// The series an id names, in any spelling of its coin.
    async fn find(&self, id: &str) -> Result<Arc<Row>, SeriesError> {
        let id = id.trim().to_lowercase();
        let catalog = self.catalog();
        if let Some(row) = catalog.get(&id) {
            return Ok(row.clone());
        }
        let asset = id.strip_prefix("asset.").and_then(|id| id.rsplit_once('.'));
        if let Some((coin, measure)) = asset {
            let coin = coins::typed(coin).map(|coin| coin.to_lowercase());
            let row = coin.and_then(|coin| catalog.get(&format!("asset.{coin}.{measure}")));
            return row.cloned().ok_or(SeriesError::NotFound(id));
        }
        for (provider, registered) in self.providers() {
            if let Some(info) = registered.provider.find(&id).await? {
                return Ok(Arc::new(Row {
                    info,
                    provider,
                    credits: Credits::of(registered.source),
                }));
            }
        }
        Err(SeriesError::NotFound(id))
    }

    fn slot(&self, key: &str) -> Arc<Slot> {
        let mut entries = self.inner.datasets.lock();
        let now = Instant::now();
        if let Some(entry) = entries.get_mut(key) {
            entry.last_used = now;
            return entry.slot.clone();
        }
        if entries.len() >= MAX_DATASETS {
            // A slot some request still holds stays, so its waiters keep
            // sharing one refresh.
            let idle = entries
                .iter()
                .filter(|(_, entry)| Arc::strong_count(&entry.slot) == 1)
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(key, _)| key.clone());
            if let Some(idle) = idle {
                entries.remove(&idle);
            }
        }
        let slot = Arc::<Slot>::default();
        entries.insert(
            key.to_string(),
            Entry {
                slot: slot.clone(),
                last_used: now,
            },
        );
        slot
    }

    async fn read(&self, row: Arc<Row>) -> Result<Series, SeriesError> {
        let config = &self.inner.config;
        let registered = &self.inner.providers[row.provider];
        let dataset = &row.info.dataset;
        let refresh = registered.provider.refresh(dataset);
        let policy = Policy {
            source: registered.source.name,
            ttl: config.ttl.unwrap_or(refresh.ttl),
            failure_backoff: config.failure_backoff,
            max_stale: refresh.max_stale,
        };
        let key = format!("{}/{dataset}", row.provider);
        let slot = self.slot(&key);
        let snapshot = proxy_cache::read(&slot, &registered.downloads, policy, &key, || {
            let (service, dataset, provider) = (self.clone(), dataset.clone(), row.provider);
            let is_computed = !row.info.inputs.is_empty();
            async move { service.load(provider, &dataset, is_computed).await }
        })
        .await?;
        if !snapshot.data.series.contains_key(&row.info.key) {
            return Err(SeriesError::NotFound(row.info.id.clone()));
        }
        Ok(Series {
            data: snapshot.data,
            read_at: snapshot.fetched_at,
            stale: snapshot.stale,
            row,
        })
    }

    async fn load(
        &self,
        provider: usize,
        dataset: &str,
        is_computed: bool,
    ) -> Result<Dataset, SeriesError> {
        let registered = &self.inner.providers[provider];
        let ctx = Context {
            service: self.clone(),
            source: registered.source,
            turn: registered.turn.clone(),
            is_computed,
            inputs: Arc::default(),
        };
        let loaded = registered.provider.load(dataset, &ctx).await;
        if matches!(loaded, Err(SeriesError::NotFound(_))) {
            self.note_blank(provider, dataset, &HashMap::new());
        }
        let Loaded {
            mut series,
            fetched_at,
            stale,
        } = loaded?;
        if series.values().all(|points| points.history().is_empty()) {
            return Err(ctx.unexpected("not one value"));
        }
        series.retain(|_, points| !points.is_blank());
        for points in series.values_mut() {
            points.parts.sort_by(|a, b| b.value.total_cmp(&a.value));
        }
        self.note_blank(provider, dataset, &series);
        let inputs: Inputs = std::mem::take(&mut *ctx.inputs.lock());
        Ok(Dataset {
            series,
            fetched_at: fetched_at.or(inputs.fetched_at),
            stale: stale || inputs.stale,
        })
    }

    /// Remembers which series of a dataset its source has nothing for.
    fn note_blank(&self, provider: usize, dataset: &str, series: &HashMap<String, Points>) {
        let catalog = self.catalog();
        let of_dataset = catalog
            .rows
            .iter()
            .filter(|row| row.provider == provider && row.info.dataset == dataset);
        let mut blank = self.inner.blank.lock();
        for row in of_dataset {
            match series.contains_key(&row.info.key) {
                true => blank.remove(&row.info.id),
                false => blank.insert(row.info.id.clone()),
            };
        }
    }
}
