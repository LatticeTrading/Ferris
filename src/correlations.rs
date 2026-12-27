//! `GET /v1/correlations`: how much an exchange's large perpetuals moved like
//! one market, from the daily closes that [`DailyCloses`] keeps.

use std::{
    collections::HashMap,
    sync::{Arc, LazyLock},
};

use axum::{
    extract::{rejection::QueryRejection, Query, State},
    http::{header, HeaderValue},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::{
    daily_closes::{closed_until, DailyCloses, Known},
    exchanges::{registry::ExchangeRegistry, traits::ExchangeError},
    models::UnifiedMarketType,
    proxy_cache::now_ms,
    recorder::{read::Point, six_digits, Market, Recorder, RouteError, StoreError, DAY},
};

const MARKETS: usize = 150;
const DAYS: std::ops::RangeInclusive<i64> = 30..=365;
const DEFAULT_DAYS: i64 = 90;
/// Fewer shared days give no figure.
const MIN_SAMPLES: usize = 20;

/// The close of each day; `None` where the market had no candle.
type Row = Vec<Option<f64>>;

/// The returns of the days after `from`: ln of each close over the one before.
fn returns(points: &[Point], from: i64, days: i64) -> Row {
    let mut closes: Row = vec![None; days as usize + 1];
    for point in points {
        let place = usize::try_from((point.time - from).div_euclid(DAY)).ok();
        if let Some(close) = place.and_then(|place| closes.get_mut(place)) {
            *close = Some(point.value);
        }
    }
    let returned = |pair: &[Option<f64>]| Some((pair[1]? / pair[0]?).ln());
    closes.windows(2).map(returned).collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Default)]
struct Likeness {
    correlation: Option<f64>,
    /// How far the other moved when `base` moved by one.
    beta: Option<f64>,
    samples: usize,
}

fn compare(base: &Row, other: &Row) -> Likeness {
    let pairs = || base.iter().zip(other).filter_map(|(x, y)| (*x).zip(*y));
    let samples = pairs().count();
    if samples < MIN_SAMPLES {
        return Likeness {
            samples,
            ..Likeness::default()
        };
    }
    let count = samples as f64;
    let (x, y) = pairs().fold((0.0, 0.0), |sum, (x, y)| (sum.0 + x, sum.1 + y));
    let (mean_x, mean_y) = (x / count, y / count);
    let (mut xx, mut yy, mut xy) = (0.0, 0.0, 0.0);
    for (x, y) in pairs() {
        let (x, y) = (x - mean_x, y - mean_y);
        xx += x * x;
        yy += y * y;
        xy += x * y;
    }
    // A price that never moved is like nothing.
    let ratio = |below: f64| (below > 0.0).then(|| xy / below);
    Likeness {
        correlation: ratio((xx * yy).sqrt()).map(|value| six_digits(value.clamp(-1.0, 1.0))),
        beta: ratio(xx).map(six_digits),
        samples,
    }
}

/// The largest perpetuals of `exchange` by the volume of 24 hours.
async fn largest(recorder: &Recorder, exchange: &str) -> Result<Vec<Arc<Market>>, StoreError> {
    let figures = recorder.figures().await?;
    let mut markets: Vec<_> = figures
        .markets
        .iter()
        .filter(|row| {
            let ids = &row.market.identity;
            ids.exchange == exchange && ids.market_type == UnifiedMarketType::Perp
        })
        .collect();
    let volume = |volume: Option<f64>| volume.unwrap_or(0.0);
    markets.sort_by(|a, b| volume(b.volume_24h_usd).total_cmp(&volume(a.volume_24h_usd)));
    markets.truncate(MARKETS);
    Ok(markets.into_iter().map(|row| row.market.clone()).collect())
}

/// The largest markets of a day, in ms.
type Chosen = (i64, Arc<Vec<Arc<Market>>>);

struct Routes {
    registry: Arc<ExchangeRegistry>,
    closes: DailyCloses,
    /// By exchange. Chosen once a day: their order changes all the time, and
    /// each newcomer has to be loaded first.
    chosen: Mutex<HashMap<String, Chosen>>,
}

impl Routes {
    async fn markets(&self, exchange: &str, day: i64) -> Result<Arc<Vec<Arc<Market>>>, StoreError> {
        let chosen = self.chosen.lock().get(exchange).cloned();
        if let Some((_, markets)) = chosen.filter(|(chosen_on, _)| *chosen_on == day) {
            return Ok(markets);
        }
        let markets = Arc::new(largest(self.closes.recorder(), exchange).await?);
        // Without a round yet there is nothing to choose from.
        if !markets.is_empty() {
            let chosen = (day, markets.clone());
            self.chosen.lock().insert(exchange.to_string(), chosen);
        }
        Ok(markets)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CorrelationsQuery {
    exchange: String,
    market: String,
    days: Option<i64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Asked<'a> {
    market_id: &'a str,
    symbol: &'a str,
    base: &'a str,
}

impl<'a> Asked<'a> {
    fn new(market: &'a Market) -> Self {
        let ids = &market.identity;
        Self {
            market_id: &ids.market_id,
            symbol: &ids.symbol,
            base: &ids.base,
        }
    }
}

#[derive(Serialize)]
struct Compared<'a> {
    #[serde(flatten)]
    market: Asked<'a>,
    correlation: Option<f64>,
    beta: Option<f64>,
    samples: usize,
}

#[derive(Serialize)]
struct CorrelationsResponse<'a> {
    exchange: &'a str,
    market: Asked<'a>,
    days: i64,
    through: Option<i64>,
    loaded: usize,
    of: usize,
    rows: Vec<Compared<'a>>,
}

async fn get_correlations(
    State(routes): State<Arc<Routes>>,
    query: Result<Query<CorrelationsQuery>, QueryRejection>,
) -> Result<Response, RouteError> {
    let recorder = routes.closes.recorder();
    if !recorder.is_on() {
        return Err(StoreError::Off.into());
    }
    let Query(query) = query.map_err(|error| RouteError::Validation(error.body_text()))?;
    let days = query.days.unwrap_or(DEFAULT_DAYS);
    if !DAYS.contains(&days) {
        let (least, most) = (DAYS.start(), DAYS.end());
        let message = format!("`days` must be {least} to {most}");
        return Err(RouteError::Validation(message));
    }
    let exchange = query.exchange.trim().to_ascii_lowercase();
    if routes.registry.get(&exchange).is_none() {
        return Err(RouteError::InvalidExchange(exchange));
    }
    if !routes.closes.has(&exchange) {
        let message = format!("{exchange} has no candles");
        return Err(ExchangeError::UnsupportedFeature(message).into());
    }
    let asked = recorder
        .market(&query.market)
        .filter(|market| market.identity.exchange == exchange)
        .ok_or_else(|| {
            let message = format!("no perpetual or future `{}` was recorded", query.market);
            ExchangeError::BadSymbol(message)
        })?;

    let until = closed_until(now_ms() as i64);
    let largest = routes.markets(&exchange, until).await?;
    let asked_id = &asked.identity.market_id;
    let others = || largest.iter().filter(|market| market.id != asked.id);
    // One more close than returns.
    let needed = DAYS.end() + 1;
    routes.closes.want_first(&exchange, asked_id, needed);
    let ids = || others().map(|market| market.identity.market_id.as_str());
    routes.closes.want(&exchange, ids(), needed);

    let all = ids().map(String::from).chain([asked_id.clone()]);
    let known = routes.closes.read(&exchange, all.collect(), needed).await?;
    static NONE: LazyLock<Known> = LazyLock::new(Known::default);
    let known = |market: &Market| known.get(&market.identity.market_id).unwrap_or(&NONE);
    let points = &known(&asked).closes.points;
    let through = points.last().map(|point| point.time);
    let from = through.unwrap_or(until) - days * DAY;
    let base = returns(points, from, days);
    let mut rows: Vec<_> = others()
        .map(|market| {
            let other = returns(&known(market).closes.points, from, days);
            let likeness = compare(&base, &other);
            Compared {
                market: Asked::new(market),
                correlation: likeness.correlation,
                beta: likeness.beta,
                samples: likeness.samples,
            }
        })
        .collect();
    let rank = |row: &Compared| row.correlation.unwrap_or(f64::NEG_INFINITY);
    rows.sort_by(|a, b| rank(b).total_cmp(&rank(a)));

    let loaded = others().filter(|market| known(market).settled).count();
    let loaded = loaded + usize::from(known(&asked).settled);
    let of = rows.len() + 1;
    let cache = HeaderValue::from_static(match loaded < of {
        true => "public, max-age=10",
        false => "public, max-age=300",
    });
    let body = Json(CorrelationsResponse {
        exchange: &exchange,
        market: Asked::new(&asked),
        days,
        through,
        loaded,
        of,
        rows,
    });
    Ok(([(header::CACHE_CONTROL, cache)], body).into_response())
}

pub fn router(registry: Arc<ExchangeRegistry>, closes: DailyCloses) -> Router {
    Router::new()
        .route("/v1/correlations", get(get_correlations))
        .with_state(Arc::new(Routes {
            registry,
            closes,
            chosen: Mutex::default(),
        }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn closes(values: &[f64]) -> Vec<Point> {
        let days = (0..).map(|day| day * DAY);
        let points = days.zip(values);
        points
            .map(|(time, value)| Point {
                time,
                value: *value,
            })
            .collect()
    }

    /// Closes that move by these returns.
    fn moved(returns: impl Iterator<Item = f64>) -> Vec<Point> {
        let mut close = 100.0;
        let after = returns.map(|value: f64| {
            close *= value.exp();
            close
        });
        closes(&std::iter::once(100.0).chain(after).collect::<Vec<_>>())
    }

    fn close_to(value: Option<f64>, expected: f64) -> bool {
        value.is_some_and(|value| (value - expected).abs() < 1e-4)
    }

    #[test]
    fn beta_is_how_far_the_other_moves_and_days_are_matched_by_date() {
        let swing = |day: i32| if day % 2 == 0 { 0.02 } else { -0.01 };
        let base = returns(&moved((0..40).map(swing)), 0, 40);
        let twice = moved((0..40).map(|day| 2.0 * swing(day)));
        let likeness = compare(&base, &returns(&twice, 0, 40));
        assert!(close_to(likeness.beta, 2.0) && close_to(likeness.correlation, 1.0));
        assert_eq!(likeness.samples, 40);
        let against = returns(&moved((0..40).map(|day| -swing(day))), 0, 40);
        assert!(close_to(compare(&base, &against).correlation, -1.0));

        // A missing day costs both returns that need it, and shifts nothing.
        let mut gap = twice.clone();
        gap.remove(10);
        let likeness = compare(&base, &returns(&gap, 0, 40));
        assert_eq!(likeness.samples, 38);
        assert!(close_to(likeness.beta, 2.0) && close_to(likeness.correlation, 1.0));
    }

    #[test]
    fn too_few_days_or_a_price_that_stands_still_give_no_figure() {
        let base = returns(&moved((0..40).map(|day| f64::from(day % 3) / 100.0)), 0, 40);
        let new = returns(&moved((0..19).map(|day| f64::from(day % 3) / 100.0)), 0, 40);
        let likeness = compare(&base, &new);
        assert_eq!((likeness.correlation, likeness.beta), (None, None));
        assert_eq!(likeness.samples, 19);

        let still = returns(&closes(&[5.0; 41]), 0, 40);
        assert_eq!(compare(&base, &still).correlation, None);
        assert_eq!(compare(&still, &base).beta, None);
    }
}
