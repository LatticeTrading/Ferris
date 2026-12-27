//! Walks an exchange's pages, thins them to the interval that was asked for
//! and joins them with what the recorder has.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use futures_util::future::{join_all, BoxFuture};
use serde::Serialize;
use serde_json::json;

use super::{
    liquidations, long_short, margin_positions, offer::Offer, open_interest, premium, HistoryError,
    Market, MarketHistory, Upstream, Values,
};
use crate::{
    models::HistoryMetric,
    proxy_cache::{self, Policy},
    recorder::{read::Span, Recorder, DAY, MINUTE},
};

/// Pages read for one request. A longer stretch takes another one.
pub(super) const MAX_PAGES: i64 = 4;
/// So long after its end a page has all of its values.
const COMPLETE_AFTER: i64 = 10 * MINUTE;
/// Exchanges publish a bucket's value up to this long after its end. A page
/// fetched in that time may lack it.
const PUBLISHED_AFTER: i64 = 5 * MINUTE;
/// This long without a value, and a market has nothing older.
pub(super) const NOTHING_OLDER: i64 = 4 * DAY;
const CLOSED_TTL: Duration = Duration::from_secs(86_400);
const SHORTEST_TTL: Duration = Duration::from_secs(60);

/// Values as an exchange gives them, labelled with the start of their bucket
/// or the time of their settlement, ms.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Row {
    pub time: i64,
    pub values: Values,
}

/// One answer of an exchange, or a few of them.
pub(super) struct Page {
    pub rows: Vec<Row>,
}

/// What a page has to cover: the buckets, or settlements, from `from` until
/// before `until`.
#[derive(Debug, Clone, Copy)]
pub(super) struct Window {
    pub from: i64,
    pub until: i64,
    pub step: i64,
    pub now: i64,
}

impl Window {
    /// First and last time to ask for, both inclusive, of rows that carry the
    /// start of their bucket or the time they settled at.
    pub fn starts(&self) -> (i64, i64) {
        (self.from, (self.until - 1).min(self.now))
    }

    /// The same of snapshots, each of which ends the bucket before it.
    /// `None` while there can be none.
    pub fn marks(&self) -> Option<(i64, i64)> {
        let (first, last) = (self.from + self.step, self.until.min(self.now));
        (first <= last).then_some((first, last))
    }
}

pub(super) type Rows<'a> = BoxFuture<'a, Result<Vec<Row>, HistoryError>>;
/// Asks for one page. Rows may come in any order.
pub(super) type Fetch = for<'a> fn(&'a Upstream, &'a Market, Window) -> Rows<'a>;

/// The pages of an exchange that hold a metric. Metrics that stand in the same
/// answers name the same feed and share its pages.
pub(super) struct Feed {
    pub name: &'static str,
    /// Between two rows, ms.
    pub step: i64,
    /// Length of a page, ms.
    pub page: i64,
    /// From the start of a row's bucket to the time the row carries, ms.
    pub late: i64,
    /// Whether the newest row is of a bucket that still runs, so that its
    /// value moves.
    pub runs: bool,
    pub fetch: Fetch,
    /// The metric's values from those of a row.
    pub read: fn(&Values) -> Values,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum By {
    Venue,
    Recorder,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Point {
    pub time: i64,
    pub values: Values,
    pub by: By,
}

pub(super) struct Wanted {
    pub metric: HistoryMetric,
    pub step: Option<i64>,
    /// ms, exclusive, and not after now.
    pub until: i64,
    pub limit: usize,
    pub now: i64,
}

pub(super) struct Series {
    /// Oldest first, one per time.
    pub points: Vec<Point>,
    pub older: Option<i64>,
    pub available_from: Option<i64>,
    pub fetched_at: i64,
    pub stale: bool,
    /// Whether some values may be too small.
    pub partial: bool,
}

pub(super) fn floor(time: i64, step: i64) -> i64 {
    time.div_euclid(step) * step
}

fn has_value(values: &Values) -> bool {
    values.iter().any(Option::is_some)
}

fn feed(metric: HistoryMetric, market: &Market, step: i64) -> Option<Feed> {
    match metric {
        HistoryMetric::OpenInterest => open_interest::feed(market, step),
        HistoryMetric::Premium => premium::feed(market, step),
        HistoryMetric::LongShortAccounts
        | HistoryMetric::LongShortTopAccounts
        | HistoryMetric::LongShortTopPositions => long_short::feed(metric, market, step),
        HistoryMetric::MarginPositions => Some(margin_positions::feed(step)),
        _ => None,
    }
}

async fn recorded(
    metric: HistoryMetric,
    recorder: &Recorder,
    market: &Market,
    span: Span,
) -> Result<Vec<Row>, HistoryError> {
    match metric {
        HistoryMetric::OpenInterest => open_interest::recorded(recorder, market, span).await,
        HistoryMetric::Premium => premium::recorded(recorder, market, span).await,
        HistoryMetric::LongShortAccounts
        | HistoryMetric::LongShortTopAccounts
        | HistoryMetric::LongShortTopPositions => {
            long_short::recorded(metric, recorder, market, span).await
        }
        _ => Ok(Vec::new()),
    }
}

/// How long the newest page is kept: until its next bucket is out, or shortly
/// if it holds the running one.
pub(super) fn fresh_for(feed: &Feed, now: i64) -> Duration {
    let into = now.rem_euclid(feed.step);
    let left = Duration::from_millis((feed.step - into) as u64);
    if feed.runs || into < PUBLISHED_AFTER.min(feed.step / 5) {
        SHORTEST_TTL
    } else {
        left.max(SHORTEST_TTL)
    }
}

struct Pages {
    /// The oldest first.
    pub rows: Vec<Row>,
    pub fetched_at: i64,
    pub stale: bool,
    /// Everything since then is in `rows`.
    pub from: i64,
}

impl MarketHistory {
    pub(super) async fn page(
        &self,
        market: &Arc<Market>,
        feed: &Feed,
        index: i64,
        now: i64,
    ) -> Result<proxy_cache::Snapshot<Page>, HistoryError> {
        let from = index * feed.page;
        let window = Window {
            from,
            until: from + feed.page,
            step: feed.step,
            now,
        };
        let is_closed = now >= window.until + COMPLETE_AFTER;
        // A key of its own for the closed page, so that it never answers with
        // what was there before its last buckets.
        let key = json!([market.id, feed.name, feed.step, index, is_closed]).to_string();
        let ttl = match is_closed {
            true => CLOSED_TTL,
            false => fresh_for(feed, now),
        };
        let policy = Policy {
            source: "market history",
            ttl,
            failure_backoff: Duration::from_secs(10),
            max_stale: ttl.saturating_mul(10).max(Duration::from_secs(3_600)),
        };
        let (history, fetch, asked) = (self.clone(), feed.fetch, market.clone());
        proxy_cache::read_refreshed(
            &self.slot(&key),
            &self.inner.downloads[&market.exchange],
            policy,
            &key,
            || async move {
                let mut rows = fetch(&history.inner.upstream, &asked, window).await?;
                rows.retain(|row| (window.from..window.until).contains(&row.time));
                rows.sort_by_key(|row| row.time);
                rows.dedup_by_key(|row| row.time);
                Ok(Page { rows })
            },
        )
        .await
    }

    /// The pages from `first` to `last`. One that fails cuts off those before
    /// it; only without the newest there is no answer.
    async fn pages(
        &self,
        market: &Arc<Market>,
        feed: &Feed,
        first: i64,
        last: i64,
        now: i64,
    ) -> Result<Pages, HistoryError> {
        let pages = (first..=last)
            .rev()
            .map(|index| self.page(market, feed, index, now));
        let mut all = Pages {
            rows: Vec::new(),
            fetched_at: 0,
            stale: false,
            from: (last + 1) * feed.page,
        };
        for page in join_all(pages).await {
            let page = match page {
                Ok(page) => page,
                Err(error) if all.fetched_at == 0 => return Err(error),
                Err(_) => break,
            };
            if all.fetched_at == 0 {
                all.fetched_at = page.fetched_at as i64;
            }
            all.stale |= page.stale;
            all.from -= feed.page;
            all.rows.extend(page.data.rows.iter().rev());
        }
        all.rows.reverse();
        Ok(all)
    }

    pub(super) async fn series(
        &self,
        market: &Arc<Market>,
        offer: &Offer,
        wanted: Wanted,
    ) -> Result<Series, HistoryError> {
        match wanted.step {
            Some(step) if wanted.metric == HistoryMetric::Liquidations => {
                liquidations::series(&self.inner.recorder, market, step, &wanted).await
            }
            Some(step) => self.buckets(market, offer, step, &wanted).await,
            None => self.settlements(market, offer, &wanted).await,
        }
    }

    async fn buckets(
        &self,
        market: &Arc<Market>,
        offer: &Offer,
        step: i64,
        wanted: &Wanted,
    ) -> Result<Series, HistoryError> {
        let recorder = &self.inner.recorder;
        let records = offer.recorded && recorder.is_on();
        let own = offer.own.as_ref().filter(|own| own.steps.contains(&step));
        let own = own.and_then(|own| Some((own.since(step), feed(wanted.metric, market, step)?)));
        if own.is_none() && !records {
            return Err(match offer.recorded {
                true => HistoryError::RecorderOff,
                false => HistoryError::Unsupported(offer.too_fine(market, step)),
            });
        }
        // Buckets that start before `until`.
        let end = floor(wanted.until - 1, step) + step;
        let is_newest = end > wanted.now;
        // The running bucket has no value yet where only snapshots are taken.
        let mut from = end - (wanted.limit as i64 + i64::from(is_newest)) * step;
        let mut series = Series {
            points: Vec::new(),
            older: None,
            available_from: None,
            fetched_at: wanted.now,
            stale: false,
            partial: false,
        };
        let mut points = BTreeMap::new();

        let mut start = None;
        let mut since = None;
        if let Some((oldest, feed)) = &own {
            let begins = oldest.at(wanted.now).max(market.listed_at.unwrap_or(0));
            start = Some(begins);
            if market.listed_at.is_some() || oldest.is_sliding() {
                series.available_from = Some(begins);
            }
            if begins < end {
                let last = (end - 1 + feed.late).div_euclid(feed.page);
                let needed = (from.max(begins) + feed.late).div_euclid(feed.page);
                let first = needed.max(last + 1 - MAX_PAGES);
                let pages = self.pages(market, feed, first, last, wanted.now).await?;
                if first > needed || pages.from > first * feed.page {
                    from = pages.from - feed.late;
                }
                series.fetched_at = pages.fetched_at;
                series.stale = pages.stale;
                for row in &pages.rows {
                    let time = floor(row.time - feed.late, step);
                    let values = (feed.read)(&row.values);
                    if (from..end).contains(&time) && has_value(&values) {
                        // The rows are in order: the last of a bucket stays.
                        points.insert(time, (values, By::Venue));
                    }
                }
            }
        }
        if records {
            let span = Span {
                from,
                until: end,
                step,
            };
            for row in recorded(wanted.metric, recorder, market, span).await? {
                points.entry(row.time).or_insert((row.values, By::Recorder));
            }
            since = match wanted.metric {
                HistoryMetric::LongShortAccounts
                | HistoryMetric::LongShortTopAccounts
                | HistoryMetric::LongShortTopPositions => {
                    long_short::recorded_since(wanted.metric, recorder, market).await?
                }
                _ => self.recorded_since(market, offer).await?,
            };
            series.available_from = match (series.available_from, since) {
                (known, None) => known,
                (None, Some(_)) if own.is_some() => None,
                (known, Some(since)) => Some(known.map_or(since, |known| known.min(since))),
            };
            // Without a market nothing older will come out of the recorder.
            start = match (start, since) {
                (Some(start), since) => Some(since.map_or(start, |since| start.min(since))),
                (None, since) => Some(since.unwrap_or(wanted.now)),
            };
            if own.is_none() {
                series.stale = end + MINUTE > wanted.now && recorder.is_behind(wanted.now);
            }
        }

        series.points = points
            .into_iter()
            .map(|(time, (values, by))| Point { time, values, by })
            .collect();
        let first = series.points.first().map(|point| point.time);
        let silence = NOTHING_OLDER.max(10 * step);
        // A silence of the recorder's own is only a gap.
        let records_older = since.is_some_and(|since| since < first.unwrap_or(end));
        let ends_here = !records_older
            && match first {
                Some(first) => first - from >= silence,
                None => !is_newest && end - from >= silence,
            };
        let covered = start.is_some_and(|start| from <= start);
        series.older = (!covered && !ends_here).then(|| first.unwrap_or(from));
        if ends_here && !covered {
            series.available_from = first.or(series.available_from);
        }
        if series.points.len() > wanted.limit {
            series.points.remove(0);
            series.older = series.points.first().map(|point| point.time);
        }
        Ok(series)
    }

    /// The first time the recorder has of a market.
    pub(super) async fn recorded_since(
        &self,
        market: &Market,
        offer: &Offer,
    ) -> Result<Option<i64>, HistoryError> {
        let recorder = &self.inner.recorder;
        let Some(known) = recorder.market(&market.id) else {
            return Ok(None);
        };
        let mut since = known.first_seen;
        // What an exchange keeps for a short time was fetched before it went.
        if offer.own.as_ref().is_some_and(|own| own.since.is_sliding()) {
            let field = crate::recorder::Field::OpenInterest;
            let fetched = recorder.backfills(&market.exchange, field).await?;
            let oldest = fetched.get(&market.id).and_then(|past| past.oldest);
            // The finest bucket that value ended.
            let oldest = oldest.map(|oldest| oldest - 5 * MINUTE);
            since = since.min(oldest.unwrap_or(since));
        }
        Ok(Some(since))
    }
}
