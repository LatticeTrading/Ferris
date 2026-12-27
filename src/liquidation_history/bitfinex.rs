//! Bitfinex: `/v2/liquidations/hist` has every liquidation since 2019-07-28,
//! futures and margin positions alike, in pages of 500 rows from the newest.
//!
//! A position has several rows with one id: the first says what is being
//! closed (`IS_MATCH` 0), one for each trade follows with what is still open
//! before it, and a last one may say what the exchange took over itself. (Until
//! 2023 the trades' rows had their own sizes.) Counted is the first row, once,
//! at the average price of the others.
//!
//! What is new is asked for every minute, and between that a page of the past.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use serde_json::Value;

use super::{
    answer, client,
    store::{cover, last_covered, rows, save, Covered, Row},
    Pace, SourceError,
};
use crate::{
    exchanges::ccxt::{CatalogScope, CcxtService, Execution, LiquidationMarkets, Venue},
    proxy_cache::now_ms,
    recorder::{Store, DAY, HOUR, MINUTE},
};

pub(super) const SOURCE: &str = "bitfinex";
/// Bitfinex allows 3 requests a minute.
const PACE: Duration = Duration::from_secs(21);
/// Bitfinex may send a few less than it has, so only an empty page is the end.
const PAGE: usize = 500;
const NEWS_EVERY: i64 = MINUTE;
/// Read again with what is new: a position can take hours to close.
const AGAIN: i64 = 6 * HOUR;
/// Asked for before that, so that the first row of a position is there with its
/// last one, which looks like a first one too.
const BEFORE: i64 = DAY;
/// How far a page reaches into the one after it, for the trades of the
/// positions that began just before that.
const OVERLAP: i64 = 10 * MINUTE;
/// 2019-07-28, when it begins.
pub(super) const BEGINNING: i64 = 1_564_272_000_000;

pub(super) async fn run(ccxt: CcxtService, store: Store, base: String) {
    let reader = match client() {
        Ok(client) => Reader {
            store,
            client,
            url: format!("{base}/v2/liquidations/hist"),
        },
        Err(error) => {
            tracing::error!(%error, "Bitfinex's liquidations are not recorded");
            return;
        }
    };
    let mut news = None;
    let mut pace = Pace::new(SOURCE, PACE);
    loop {
        let step = match markets(&ccxt).await {
            Ok(markets) => reader.step(&markets, &mut news).await,
            Err(error) => Err(error),
        };
        if !pace.next(step).await {
            return;
        }
    }
}

async fn markets(ccxt: &CcxtService) -> Result<Arc<LiquidationMarkets>, SourceError> {
    let markets = ccxt.liquidation_markets(Venue::Bitfinex, CatalogScope::Default);
    let markets = markets.await;
    markets.map_err(|error| SourceError::Upstream(error.to_string()))
}

pub(super) struct Reader {
    pub store: Store,
    pub client: reqwest::Client,
    pub url: String,
}

/// Where a walk back in time is.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Walk {
    /// Positions that began up to here are still to come.
    pub positions: i64,
    /// Rows up to here are asked for.
    pub rows: i64,
    /// Nothing that began up to here is wanted.
    pub until: i64,
}

/// On the way back to what is known already.
pub(super) struct News {
    started: i64,
    walk: Walk,
    /// The stretch it belongs to once it gets there.
    since: Option<i64>,
}

impl Reader {
    /// One request: the next page of what is new, or of the past.
    pub async fn step(
        &self,
        markets: &LiquidationMarkets,
        news: &mut Option<News>,
    ) -> Result<Duration, SourceError> {
        let known = self.store.read(|db| last_covered(db, SOURCE)).await?;
        let now = now_ms() as i64;
        if news.is_none() && known.is_none_or(|known| now - known.until >= NEWS_EVERY) {
            *news = Some(News {
                started: now,
                walk: Walk {
                    positions: now,
                    rows: now,
                    until: known.map_or(i64::MIN, |known| known.until - AGAIN),
                },
                since: known.map(|known| known.since),
            });
        }
        if let Some(News {
            started,
            walk,
            since,
        }) = news
        {
            let page = self.page(*walk, markets).await?;
            // The first time one page is enough: the past goes on from it.
            let reached = page.reached.unwrap_or(walk.until.max(BEGINNING));
            let is_done = since.is_none() || reached <= walk.until;
            let span = is_done.then_some(Covered {
                since: since.unwrap_or(reached),
                until: *started,
            });
            self.save(page.found, span).await?;
            match page.next {
                Some(next) if span.is_none() => *walk = next,
                _ => *news = None,
            }
            return Ok(PACE);
        }
        let Some(known) = known.filter(|known| known.since > BEGINNING) else {
            return Ok(Duration::from_millis(NEWS_EVERY as u64));
        };
        let overlapping = Walk {
            positions: known.since,
            rows: known.since + OVERLAP,
            until: i64::MIN,
        };
        let mut page = self.page(overlapping, markets).await?;
        if page.reached.is_some_and(|reached| reached >= known.since) {
            // The overlap alone filled the page.
            page = self
                .page(
                    Walk {
                        rows: known.since,
                        ..overlapping
                    },
                    markets,
                )
                .await?;
        }
        // A thousand rows in one millisecond do not hold it up for ever.
        let since = page.reached.unwrap_or(BEGINNING).min(known.since - 1);
        self.move_start(page.found, known, since).await?;
        Ok(PACE)
    }

    async fn page(&self, walk: Walk, markets: &LiquidationMarkets) -> Result<Page, SourceError> {
        let start = walk.until.saturating_sub(BEFORE).max(0);
        let request = self.client.get(&self.url).query(&[
            ("limit", PAGE as i64),
            ("start", start),
            ("end", walk.rows),
        ]);
        let answer: Value = answer(request).await?;
        page(&answer, walk, markets).map_err(SourceError::Upstream)
    }

    async fn save(&self, found: Vec<Row>, span: Option<Covered>) -> Result<(), SourceError> {
        let write = self.store.write(move |db| {
            replace(db, &found)?;
            span.map_or(Ok(()), |span| cover(db, SOURCE, span))
        });
        Ok(write.await?)
    }

    async fn move_start(
        &self,
        found: Vec<Row>,
        known: Covered,
        since: i64,
    ) -> Result<(), SourceError> {
        let write = self.store.write(move |db| {
            replace(db, &found)?;
            db.execute(
                "UPDATE liquidation_span SET since = ?3 WHERE source = ?1 AND since = ?2",
                (SOURCE, known.since, since),
            )
        });
        write.await?;
        Ok(())
    }
}

/// A position whose first row was on the next page was stored by its last one.
fn replace(db: &rusqlite::Transaction, found: &[Row]) -> rusqlite::Result<()> {
    let mut delete = db.prepare_cached(
        "DELETE FROM liquidation WHERE key = ?3 AND time BETWEEN ?4 - 86400000 AND ?4 + 86400000
         AND market = (SELECT id FROM liquidation_market WHERE exchange = ?1 AND native_id = ?2)",
    )?;
    for row in found {
        delete.execute((
            &row.market.exchange,
            &row.market.native_id,
            row.key,
            row.time,
        ))?;
    }
    save(db, found)
}

pub(super) struct Page {
    pub found: Vec<Row>,
    /// All that began after this has been found; `None` if nothing is left.
    pub reached: Option<i64>,
    pub next: Option<Walk>,
}

/// One row: `["pos", ID, TIME, _, SYMBOL, AMOUNT, BASE_PRICE, _, IS_MATCH,
/// IS_MARKET_SOLD, _, PRICE]`. A long has a positive amount.
struct Entry<'a> {
    time: i64,
    symbol: &'a str,
    amount: f64,
    is_trade: bool,
    price: Option<f64>,
}

fn entry(row: &Value) -> Option<(i64, Entry<'_>)> {
    let row = row.get(0)?;
    let entry = Entry {
        time: row.get(2)?.as_i64()?,
        symbol: row.get(4)?.as_str()?,
        amount: row.get(5)?.as_f64()?,
        is_trade: row.get(8)?.as_i64()? == 1,
        price: row.get(11)?.as_f64().filter(|price| *price > 0.0),
    };
    Some((row.get(1)?.as_i64()?, entry))
}

/// The positions of a page that began by `walk.positions`.
pub(super) fn page(
    answer: &Value,
    walk: Walk,
    markets: &LiquidationMarkets,
) -> Result<Page, String> {
    let answer = answer.as_array().ok_or("an answer that is no list")?;
    let mut positions: BTreeMap<i64, Vec<Entry>> = BTreeMap::new();
    let mut oldest = None;
    let mut newest = 0;
    // The newest comes first, also within a millisecond.
    for row in answer.iter().rev() {
        let (id, entry) = entry(row).ok_or_else(|| format!("an unknown kind of row: {row}"))?;
        oldest.get_or_insert(entry.time);
        newest = entry.time;
        positions.entry(id).or_default().push(entry);
    }
    // A page far from full reaches back to the start of what is new. In the
    // past it is the last one if it has nothing older than is known.
    let is_last = walk.until > i64::MIN || oldest.is_some_and(|oldest| oldest >= walk.positions);
    let is_whole = is_last && answer.len() < PAGE / 2;
    // More may have begun at the oldest time, unless there is no other.
    let reached = oldest.filter(|_| !is_whole);
    let reached = reached.map(|oldest| oldest - i64::from(oldest == newest));
    let mut found = Vec::new();
    for (id, entries) in positions {
        let Some(first) = entries.iter().find(|entry| !entry.is_trade) else {
            continue; // it began on a page further back
        };
        let is_wanted = (walk.until.max(reached.unwrap_or(i64::MIN)) + 1..=walk.positions)
            .contains(&first.time);
        // Bitfinex's own test markets.
        if !is_wanted || first.amount == 0.0 || first.symbol.starts_with("tTEST") {
            continue;
        }
        found.push(markets.execution(Execution {
            exchange_market_id: first.symbol.to_string(),
            side: if first.amount > 0.0 { "sell" } else { "buy" },
            price: average_price(&entries),
            amount: first.amount.abs(),
            timestamp: first.time as u64,
            id: id.to_string(),
        }));
    }
    let next = reached.map(|reached| {
        Walk {
            positions: reached,
            // Never so far that the same page comes again.
            rows: reached + OVERLAP.min((newest - reached) / 2),
            ..walk
        }
    });
    Ok(Page {
        found: rows(&found),
        reached,
        next,
    })
}

/// What the position was closed at, of the rows that have a price. `None` in
/// 2019, when they had none.
fn average_price(entries: &[Entry]) -> Option<f64> {
    let priced: Vec<(f64, f64)> = entries
        .iter()
        .filter_map(|entry| Some((entry.amount.abs(), entry.price?)))
        .collect();
    let whole = entries.iter().map(|e| e.amount.abs()).fold(0.0, f64::max);
    let total: f64 = priced.iter().map(|(amount, _)| amount).sum();
    // Sizes that add up to more than the position are what was left of it.
    let is_rest = total > whole * 1.000_001 && priced.windows(2).all(|pair| pair[0].0 >= pair[1].0);
    let mut value = 0.0;
    let mut size = 0.0;
    for (index, (amount, price)) in priced.iter().enumerate() {
        let rest = priced.get(index + 1).filter(|_| is_rest);
        let traded = amount - rest.map_or(0.0, |(rest, _)| *rest);
        value += traded * price;
        size += traded;
    }
    (size > 0.0).then_some(value / size)
}
