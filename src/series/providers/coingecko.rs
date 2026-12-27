//! CoinGecko's free API: `GET /coins/{id}/market_chart` and
//! `/exchanges/{id}/volume_chart` on https://api.coingecko.com/api/v3, no key,
//! 365 days at most.
//!
//! An exchange's volume comes in bitcoin, at each midnight that of the 24 hours
//! before: OKX's perpetuals follow its own daily candles so, and not the day
//! that begins (correlation over 100 days 0.99 against 0.54, 2026-12-27). It is
//! put on the day it is of, at the price that day closed with.
//!
//! It refuses the third or fourth of a few quick requests, so they are spread
//! out: one waits up to 15 seconds for each that is before it. Its terms ask
//! for "Data provided by CoinGecko" with a link beside the data.

use std::{collections::HashMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use serde::Deserialize;

use crate::{
    coins::{self, Coin, ExchangeVolume},
    proxy_cache::{self, Downloads, Policy},
    recorder::DAY,
    series::{
        Context, Deps, Loaded, Point, Points, Provider, Rate, Refresh, SeriesError, SeriesInfo,
        Shape, Source, Step, Unit,
    },
};

/// The most the free plan gives.
const DAYS: &str = "365";

/// By the id of its spot markets.
const EXCHANGES: [(&str, &str); 6] = [
    ("binance", "Binance"),
    ("bitget", "Bitget"),
    ("crypto_com", "Crypto.com"),
    ("gate", "Gate"),
    ("kucoin", "KuCoin"),
    ("okex", "OKX"),
];

/// Every exchange with a token, with what people call it.
pub(super) fn exchanges(
) -> impl Iterator<Item = (&'static Coin, &'static ExchangeVolume, &'static str)> {
    coins::all().iter().filter_map(|coin| {
        let ids = coin.exchange_volume.as_ref()?;
        let name = EXCHANGES.iter().find(|(id, _)| *id == ids.spot)?.1;
        Some((coin, ids, name))
    })
}

pub(super) const SPOT_VOLUME: &str = "exchange-spot-volume";
pub(super) const FUTURES_VOLUME: &str = "exchange-futures-volume";

/// Bitcoin's price at each midnight.
type Prices = HashMap<i64, f64>;

pub struct CoinGecko {
    base_url: reqwest::Url,
    bitcoin: Arc<proxy_cache::Slot<Prices, SeriesError>>,
    /// Of [`Self::bitcoin`] alone.
    downloads: Downloads,
}

const KEPT: Refresh = Refresh::daily(Duration::from_secs(12 * 3600));

impl CoinGecko {
    pub fn new(deps: &Deps) -> Result<Self, SeriesError> {
        Ok(Self {
            base_url: deps.base_url("COINGECKO_BASE_URL", "https://api.coingecko.com/api/v3")?,
            bitcoin: Arc::default(),
            downloads: Downloads::new(1, Duration::from_secs(120)),
        })
    }

    fn url(&self, segments: &[&str], query: &[(&str, &str)]) -> reqwest::Url {
        let mut url = self.base_url.clone();
        url.path_segments_mut()
            .expect("checked at the start")
            .pop_if_empty()
            .extend(segments);
        url.query_pairs_mut().extend_pairs(query);
        url
    }

    fn chart_url(&self, id: &str) -> reqwest::Url {
        let query = [
            ("vs_currency", "usd"),
            ("days", DAYS),
            ("interval", "daily"),
        ];
        self.url(&["coins", id, "market_chart"], &query)
    }

    /// Market caps at each midnight, and now.
    async fn market_cap(&self, id: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        let chart: Chart = ctx.json(self.chart_url(id)).await?;
        let points = Points {
            url: Some(format!("https://www.coingecko.com/en/coins/{id}")),
            ..Points::new(Step::Day, Shape::Level, known(chart.market_caps))
        };
        Ok(Loaded::one("", points))
    }

    async fn prices(&self, ctx: &Context) -> Result<Arc<Prices>, SeriesError> {
        let policy = Policy {
            source: "CoinGecko",
            ttl: KEPT.ttl,
            failure_backoff: Duration::from_secs(30),
            max_stale: KEPT.max_stale,
        };
        let prices = proxy_cache::read(&self.bitcoin, &self.downloads, policy, "bitcoin", || {
            let (ctx, url) = (ctx.clone(), self.chart_url("bitcoin"));
            async move {
                let chart: Chart = ctx.json(url).await?;
                let prices: Prices = known(chart.prices).collect();
                match prices.is_empty() {
                    true => Err(ctx.unexpected("no price of bitcoin")),
                    false => Ok(prices),
                }
            }
        });
        Ok(prices.await?.data)
    }

    /// Of one exchange id, in dollars.
    async fn volume(&self, id: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        let prices = self.prices(ctx).await?;
        let url = self.url(&["exchanges", id, "volume_chart"], &[("days", DAYS)]);
        // The amounts are texts, and there are holes.
        let volumes: Vec<(f64, Option<String>)> = ctx.json(url).await?;
        let volumes = volumes.into_iter().map(|(time, bitcoin)| {
            let bitcoin = bitcoin.and_then(|bitcoin| bitcoin.parse().ok());
            (time, bitcoin)
        });
        let dollars = known(volumes).filter_map(|(midnight, bitcoin)| {
            let close = prices.get(&midnight)?;
            Some((midnight - DAY, bitcoin * close))
        });
        let points = Points {
            url: Some(format!("https://www.coingecko.com/en/exchanges/{id}")),
            ..Points::new(Step::Day, Shape::Flow, dollars)
        };
        Ok(Loaded::one("", points))
    }
}

#[derive(Deserialize)]
struct Chart {
    #[serde(default)]
    prices: Vec<(f64, Option<f64>)>,
    #[serde(default)]
    market_caps: Vec<(f64, Option<f64>)>,
}

/// It writes 0 for what it does not know.
fn known(values: impl IntoIterator<Item = (f64, Option<f64>)>) -> impl Iterator<Item = Point> {
    let values = values.into_iter();
    values.filter_map(|(time, value)| Some((time as i64, value.filter(|value| *value > 0.0)?)))
}

#[async_trait]
impl Provider for CoinGecko {
    fn source(&self) -> Source {
        Source {
            id: "coingecko",
            name: "CoinGecko",
            url: "https://www.coingecko.com",
            credit: "Data provided by CoinGecko",
            rate: Rate::Paced(4),
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        let coins = coins::all().iter();
        let caps = coins.filter_map(|coin| {
            let id = coin.gecko_id.as_deref()?;
            Some(SeriesInfo {
                dataset: format!("cap/{id}"),
                key: String::new(),
                note: Some("One year, the most the source gives.".into()),
                ..SeriesInfo::of_asset(
                    &coin.coin,
                    "market-cap",
                    format!("{} market cap", coin.name()),
                    "Market cap",
                    Unit::Usd,
                )
            })
        });
        let volumes = exchanges().flat_map(|(coin, ids, name)| {
            let kinds = [
                (SPOT_VOLUME, "spot", &ids.spot),
                (FUTURES_VOLUME, "futures", &ids.futures),
            ];
            kinds.map(|(measure, kind, id)| SeriesInfo {
                shape: Shape::Flow,
                dataset: format!("volume/{id}"),
                key: String::new(),
                note: Some("As the exchange reports it to CoinGecko. One year.".into()),
                ..SeriesInfo::of_asset(
                    &coin.coin,
                    measure,
                    format!("{name} {kind} volume"),
                    "Exchange volume",
                    Unit::Usd,
                )
            })
        });
        caps.chain(volumes).collect()
    }

    fn refresh(&self, _: &str) -> Refresh {
        KEPT
    }

    async fn load(&self, dataset: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        match dataset.split_once('/') {
            Some(("cap", id)) => self.market_cap(id, ctx).await,
            Some(("volume", id)) => self.volume(id, ctx).await,
            _ => Err(SeriesError::NotFound(dataset.into())),
        }
    }

    /// They queue for their turn, not for each other.
    fn at_once(&self) -> usize {
        16
    }
}
