//! How far Coinbase's price in dollars is from Binance's in USDT.
//!
//! Candles of <https://docs.cdp.coinbase.com/exchange/reference/exchangerestapi_getproductcandles>,
//! no key, 10 requests a second, 300 candles each. A price in USDT is no price
//! in dollars: Binance's is multiplied by what Coinbase pays for a USDT.
//! Without that the dollar's own premium would look like the coin's.
//!
//! Coinbase's cache gives a request that names no times an answer up to five
//! minutes old. One that ends now is new.

use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat};
use serde_json::json;

use super::past::{by_day, newest, Past, Span};
use crate::{
    coins,
    recorder::DAY,
    series::{
        Context, Deps, Loaded, Point, Points, Provider, Rate, Refresh, SeriesError, SeriesInfo,
        Shape, Source, Step, Unit,
    },
};

const MEASURE: &str = "coinbase-premium";
const BINANCE: &str = "binance";
/// 2021-05-04, the first day of USDT on Coinbase.
const SINCE: i64 = 1_620_086_400_000;
/// Candles of a request.
const PAGE: i64 = 300;
const USDT: &str = "USDT-USD";

/// Coin, and its markets on Coinbase and Binance.
type Pair = (&'static str, &'static str, &'static str);

const PAIRS: [Pair; 3] = [
    ("btc", "BTC-USD", "BTC/USDT"),
    ("eth", "ETH-USD", "ETH/USDT"),
    ("sol", "SOL-USD", "SOL/USDT"),
];

pub struct Coinbase {
    base: reqwest::Url,
    is_off: fn(&str) -> bool,
    past: Past,
}

impl Coinbase {
    pub fn new(deps: &Deps) -> Result<Self, SeriesError> {
        Ok(Self {
            base: deps.base_url("COINBASE_BASE_URL", "https://api.exchange.coinbase.com")?,
            is_off: deps.config.is_off,
            past: Past::default(),
        })
    }

    async fn candles(
        &self,
        product: &str,
        span: Span,
        ctx: &Context,
    ) -> Result<Vec<Point>, SeriesError> {
        /// Start in seconds, low, high, open, close, volume.
        type Candle = (i64, f64, f64, f64, f64, f64);
        let mut closes = Vec::new();
        let mut since = span.since;
        while since < span.until {
            // Both ends count.
            let until = span.until.min(since + (PAGE - 1) * DAY);
            let mut url = self.base.clone();
            url.path_segments_mut()
                .expect("the base URL was checked")
                .pop_if_empty()
                .extend(["products", product, "candles"]);
            let time = |ms| {
                let time = DateTime::from_timestamp_millis(ms).expect("a day of ours");
                time.to_rfc3339_opts(SecondsFormat::Secs, true)
            };
            url.query_pairs_mut()
                .append_pair("granularity", "86400")
                .append_pair("start", &time(since))
                .append_pair("end", &time(until));
            let page: Vec<Candle> = ctx.json(url).await?;
            closes.extend(page.iter().map(|candle| (candle.0 * 1_000, candle.4)));
            since += PAGE * DAY;
        }
        Ok(closes)
    }

    async fn premium(
        &self,
        (_, product, symbol): Pair,
        ctx: &Context,
    ) -> Result<Vec<Point>, SeriesError> {
        let page = newest(PAGE);
        let here = |product| move |span| self.candles(product, span, ctx);
        let there = |since| ctx.closes(BINANCE, symbol, json!({"type": "spot"}), since);
        let coinbase = self
            .past
            .before(page, product, SINCE, here(product))
            .await?;
        let usdt = self.past.before(page, USDT, SINCE, here(USDT)).await?;
        let binance = self
            .past
            .before(page, symbol, SINCE, |span| there(span.since))
            .await?;
        // Side by side, for prices of the same moment. The past took its time.
        let page = newest(PAGE);
        let (new_coinbase, new_usdt, new_binance) = tokio::try_join!(
            self.candles(product, page, ctx),
            self.candles(USDT, page, ctx),
            there(page.since),
        )?;
        let usdt = by_day(&usdt, &new_usdt);
        let binance = by_day(&binance, &new_binance);
        let premium = by_day(&coinbase, &new_coinbase)
            .into_iter()
            .filter_map(|(day, price)| {
                let dollars = binance.get(&day)? * usdt.get(&day)?;
                Some((day, basis_points(price, dollars)))
            });
        Ok(premium.collect())
    }
}

/// How far `price` is above `from`, to a hundredth.
fn basis_points(price: f64, from: f64) -> f64 {
    ((price / from - 1.0) * 1e6).round() / 100.0
}

#[async_trait]
impl Provider for Coinbase {
    fn source(&self) -> Source {
        Source {
            id: "coinbase",
            name: "Coinbase",
            url: "https://www.coinbase.com",
            credit: "Data: Coinbase, Binance",
            rate: Rate::Paced(300),
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        if (self.is_off)(BINANCE) {
            return Vec::new();
        }
        let row = |(coin, ..): &Pair| {
            let symbol = coin.to_uppercase();
            let name = coins::entry(&symbol).map_or(&*symbol, |line| line.name());
            SeriesInfo {
                baseline: Some(0.0),
                note: Some(
                    "Coinbase's dollar price against Binance's in USDT, turned into dollars at \
                     Coinbase's price of USDT. Closes of the same UTC day, and now for today."
                        .into(),
                ),
                dataset: coin.to_string(),
                ..SeriesInfo::of_asset(
                    coin,
                    MEASURE,
                    format!("{name} premium on Coinbase"),
                    "Premiums",
                    Unit::Bp,
                )
            }
        };
        PAIRS.iter().map(row).collect()
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::daily(std::time::Duration::from_secs(300))
    }

    async fn load(&self, coin: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        let pair = PAIRS.iter().find(|pair| pair.0 == coin);
        let pair = pair.ok_or_else(|| SeriesError::NotFound(coin.into()))?;
        let premium = self.premium(*pair, ctx).await?;
        Ok(Loaded::one(
            format!("asset.{coin}.{MEASURE}"),
            Points::new(Step::Day, Shape::Level, premium),
        ))
    }
}
