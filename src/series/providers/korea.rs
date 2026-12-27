//! How far the price in Korea is from the world's: Upbit's in won against
//! Binance's in USDT and the exchange rate.
//!
//! Candles of <https://docs.upbit.com/kr/reference/list-candles-days>, no key,
//! 10 requests a second, 200 candles each; a day starts at 00:00 UTC. The
//! exchange rate is the ECB's, one each business day at about 15:00 UTC, from
//! <https://frankfurter.dev>, free for any use.

use std::collections::BTreeMap;

use async_trait::async_trait;
use chrono::{DateTime, NaiveDate, SecondsFormat};
use serde::Deserialize;
use serde_json::json;

use super::{
    derived::known_at,
    past::{by_day, newest, Past, Span},
};
use crate::{
    coins,
    series::{
        Context, Deps, Fact, Loaded, Point, Points, Provider, Rate, Refresh, SeriesError,
        SeriesInfo, Shape, Source, Step, Unit,
    },
};

const MEASURE: &str = "korea-premium";
const BINANCE: &str = "binance";
const FRANKFURTER: &str = "frankfurter";
/// 2017-09-25, Upbit's first day.
const SINCE: i64 = 1_506_297_600_000;
/// Candles of a request.
const PAGE: i64 = 200;
/// More pages than there are days of Upbit for the next decades.
const MOST_PAGES: usize = 100;
const RATE: &str = "USD/KRW";

/// Coin, its market on Upbit, and the one on Binance. USDT is held against the
/// dollar itself.
type Pair = (&'static str, &'static str, Option<&'static str>);

const PAIRS: [Pair; 4] = [
    ("btc", "KRW-BTC", Some("BTC/USDT")),
    ("eth", "KRW-ETH", Some("ETH/USDT")),
    ("xrp", "KRW-XRP", Some("XRP/USDT")),
    ("usdt", "KRW-USDT", None),
];

pub struct Korea {
    upbit: reqwest::Url,
    frankfurter: reqwest::Url,
    is_off: fn(&str) -> bool,
    past: Past,
}

#[derive(Deserialize)]
struct Candle {
    /// `2026-12-27T00:00:00`, the start of the day.
    candle_date_time_utc: String,
    trade_price: f64,
}

#[derive(Deserialize)]
struct Rates {
    /// By day: `2026-12-24`.
    rates: BTreeMap<String, Won>,
}

#[derive(Deserialize)]
struct Won {
    #[serde(rename = "KRW")]
    krw: f64,
}

/// The start of the day a text begins with, ms.
fn day(text: &str) -> Option<i64> {
    let date: NaiveDate = text.get(..10)?.parse().ok()?;
    let start = date.and_time(Default::default()).and_utc();
    Some(start.timestamp_millis())
}

impl Korea {
    pub fn new(deps: &Deps) -> Result<Self, SeriesError> {
        Ok(Self {
            upbit: deps.base_url("UPBIT_BASE_URL", "https://api.upbit.com/v1")?,
            frankfurter: deps.base_url("FRANKFURTER_BASE_URL", "https://api.frankfurter.dev/v1")?,
            is_off: deps.config.is_off,
            past: Past::default(),
        })
    }

    /// Pages go back from the end of `span` to its start or the market's first
    /// day.
    async fn candles(
        &self,
        market: &str,
        span: Span,
        ctx: &Context,
    ) -> Result<Vec<Point>, SeriesError> {
        let mut closes: Vec<Point> = Vec::new();
        let mut until = span.until;
        for _ in 0..MOST_PAGES {
            let mut url = self.upbit.clone();
            url.path_segments_mut()
                .expect("the base URL was checked")
                .pop_if_empty()
                .extend(["candles", "days"]);
            let to = DateTime::from_timestamp_millis(until).expect("a day of ours");
            url.query_pairs_mut()
                .append_pair("market", market)
                .append_pair("count", &PAGE.to_string())
                // Exclusive.
                .append_pair("to", &to.to_rfc3339_opts(SecondsFormat::Secs, true));
            let page: Vec<Candle> = ctx.json(url).await?;
            let is_last = page.len() < PAGE as usize;
            for candle in page {
                let day = day(&candle.candle_date_time_utc);
                let day = day.ok_or_else(|| ctx.unexpected("a candle without its day"))?;
                closes.push((day, candle.trade_price));
            }
            let oldest = closes.last().map_or(span.since, |close| close.0);
            if is_last || oldest <= span.since {
                return Ok(closes);
            }
            if oldest >= until {
                break;
            }
            until = oldest;
        }
        Err(ctx.unexpected(format!("the candles of {market} have no end")))
    }

    /// Won for a dollar since a day, or the last business day before it.
    async fn rates(&self, since: i64, ctx: &Context) -> Result<Vec<Point>, SeriesError> {
        let since = DateTime::from_timestamp_millis(since).expect("a day of ours");
        let mut url = self.frankfurter.clone();
        url.path_segments_mut()
            .expect("the base URL was checked")
            .pop_if_empty()
            .push(&format!("{}..", since.format("%Y-%m-%d")));
        url.query_pairs_mut()
            .append_pair("base", "USD")
            .append_pair("symbols", "KRW");
        let answer: Rates = ctx.json(url).await?;
        let rates = answer.rates.iter();
        let rates = rates.map(|(date, won)| Some((day(date)?, won.krw)));
        let rates: Option<_> = rates.collect();
        rates.ok_or_else(|| ctx.unexpected("a rate without its day"))
    }

    async fn premium(&self, pair: Pair, ctx: &Context) -> Result<Points, SeriesError> {
        let (_, market, symbol) = pair;
        let there = |symbol, since| ctx.closes(BINANCE, symbol, json!({"type": "spot"}), since);
        let page = newest(PAGE);
        let korea = self
            .past
            .before(page, market, SINCE, |span| self.candles(market, span, ctx));
        let korea = korea.await?;
        let rates = self
            .past
            .before(page, RATE, SINCE, |span| self.rates(span.since, ctx))
            .await?;
        let binance = match symbol {
            Some(symbol) => Some(
                self.past
                    .before(page, symbol, SINCE, |span| there(symbol, span.since))
                    .await?,
            ),
            None => None,
        };
        // Side by side, for prices of the same moment. The past took its time.
        let page = newest(PAGE);
        let (new_korea, new_rates, new_binance) = tokio::try_join!(
            self.candles(market, page, ctx),
            self.rates(page.since, ctx),
            async {
                match symbol {
                    Some(symbol) => there(symbol, page.since).await,
                    None => Ok(Vec::new()),
                }
            },
        )?;
        let mut rates: Vec<Point> = by_day(&rates, &new_rates).into_iter().collect();
        rates.sort_unstable_by_key(|rate| rate.0);
        let binance = binance.map(|past| by_day(&past, &new_binance));
        let premium = by_day(&korea, &new_korea)
            .into_iter()
            .filter_map(|(day, won)| {
                let dollars = match &binance {
                    Some(closes) => *closes.get(&day)?,
                    None => 1.0,
                };
                // None at weekends: the last one holds.
                let fair = dollars * known_at(&rates, day)?;
                Some((day, ((won / fair - 1.0) * 1e6).round() / 1e6))
            });
        let rate = rates.last().and_then(|(day, won)| {
            let date = DateTime::from_timestamp_millis(*day)?;
            Some(Fact {
                label: RATE.into(),
                value: format!("{won} of {}", date.format("%-d %b %Y")),
            })
        });
        Ok(Points {
            facts: rate.into_iter().collect(),
            ..Points::new(Step::Day, Shape::Level, premium)
        })
    }
}

#[async_trait]
impl Provider for Korea {
    fn source(&self) -> Source {
        Source {
            id: "upbit",
            name: "Upbit",
            url: "https://upbit.com",
            credit: "Data: Upbit, Binance, Frankfurter (ECB)",
            // Eight a second.
            rate: Rate::Paced(480),
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        if (self.is_off)(FRANKFURTER) {
            return Vec::new();
        }
        let pairs = PAIRS
            .iter()
            .filter(|(_, _, symbol)| symbol.is_none() || !(self.is_off)(BINANCE));
        let row = |(coin, _, symbol): &Pair| {
            let symbol_there = coin.to_uppercase();
            let name = coins::entry(&symbol_there).map_or(&*symbol_there, |line| line.name());
            let note = match symbol {
                Some(_) => {
                    "Upbit's price in won against Binance's in USDT at the day's exchange rate. \
                     Where USDT has the same premium in Korea, it is the dollar's and not the \
                     coin's."
                }
                None => {
                    "What a USDT costs on Upbit against the day's exchange rate of the dollar. \
                     The premium of a coin beyond this one is its own."
                }
            };
            SeriesInfo {
                baseline: Some(0.0),
                note: Some(note.into()),
                dataset: coin.to_string(),
                ..SeriesInfo::of_asset(
                    coin,
                    MEASURE,
                    format!("{name} premium in Korea"),
                    "Premiums",
                    Unit::Percent,
                )
            }
        };
        pairs.map(row).collect()
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::daily(std::time::Duration::from_secs(300))
    }

    async fn load(&self, coin: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        let pair = PAIRS.iter().find(|pair| pair.0 == coin);
        let pair = pair.ok_or_else(|| SeriesError::NotFound(coin.into()))?;
        let points = self.premium(*pair, ctx).await?;
        Ok(Loaded::one(format!("asset.{coin}.{MEASURE}"), points))
    }
}
