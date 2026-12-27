//! DVOL, Deribit's index of expected volatility, beside what the price did.
//!
//! https://docs.deribit.com/#public-get_volatility_index_data and
//! https://docs.deribit.com/#public-get_tradingview_chart_data

use std::{collections::BTreeMap, sync::Arc};

use serde::Deserialize;

use super::{
    deribit::{Deribit, Reply},
    math::decimals,
    upstream::{Loose, Slot},
    OptionsConfig, OptionsError,
};
use crate::proxy_cache::{self, now_ms, Downloads, Snapshot};

/// The coins Deribit has a DVOL of.
pub(super) const COINS: [&str; 2] = ["BTC", "ETH"];
pub(super) const WINDOW_DAYS: usize = 30;
const DAY_MS: u64 = 86_400_000;
/// 2021-01-01. DVOL starts on 24 March, and its first day looks back a month.
const START: &str = "1609459200000";
/// Of 1,000 days each. There are three.
const MAX_PAGES: usize = 20;

#[derive(Deserialize)]
pub(super) struct Page {
    /// Start, open, high, low, close; oldest first.
    pub data: Vec<(u64, Loose, Loose, Loose, Loose)>,
    /// Where the page before this one ends.
    continuation: Option<u64>,
}

#[derive(Deserialize)]
pub(super) struct Candles {
    /// Starts of the days, at 08:00 UTC.
    ticks: Vec<u64>,
    close: Vec<Loose>,
}

/// Start of the day (UTC), DVOL's close, realised volatility; in percent.
pub(super) type Day = (u64, f64, Option<f64>);

/// `now` is when the prices were read.
pub(super) fn project(pages: &[Page], candles: &Candles, now: u64) -> Vec<Day> {
    let ends = candles.ticks.iter().map(|start| start + DAY_MS);
    let closes: BTreeMap<u64, f64> = ends
        .zip(&candles.close)
        .filter(|(end, _)| *end <= now)
        .filter_map(|(end, close)| Some((end, close.positive()?)))
        .collect();
    let days: BTreeMap<u64, f64> = pages
        .iter()
        .flat_map(|page| &page.data)
        .filter_map(|(start, .., close)| Some((*start, close.positive()?)))
        .collect();
    days.into_iter()
        .map(|(start, dvol)| (start, dvol, realized(&closes, start + DAY_MS)))
        .collect()
}

/// From the 30 daily returns that end with the newest close until `until`.
/// `None` where one of them is missing.
fn realized(closes: &BTreeMap<u64, f64>, until: u64) -> Option<f64> {
    let last = *closes.range(..=until).next_back()?.0;
    // A gap in the closes must not make an old one the newest.
    if until - last > 2 * DAY_MS {
        return None;
    }
    let mut sum = 0.0;
    for day in 0..WINDOW_DAYS as u64 {
        let end = last - day * DAY_MS;
        let change = (closes.get(&end)? / closes.get(&(end - DAY_MS))?).ln();
        sum += change * change;
    }
    Some(decimals(
        (365.0 / WINDOW_DAYS as f64 * sum).sqrt() * 100.0,
        2,
    ))
}

pub(super) struct Volatility {
    deribit: Arc<Deribit>,
    config: OptionsConfig,
    /// One for each of [`COINS`].
    slots: [Arc<Slot<Vec<Day>>>; 2],
    downloads: Downloads,
}

impl Volatility {
    pub fn new(deribit: Arc<Deribit>, config: &OptionsConfig) -> Self {
        Self {
            deribit,
            config: config.clone(),
            slots: Default::default(),
            downloads: Downloads::new(2, config.request_timeout),
        }
    }

    /// `None` for a coin without a DVOL.
    pub async fn history(
        self: &Arc<Self>,
        coin: &str,
    ) -> Result<Option<Snapshot<Vec<Day>>>, OptionsError> {
        let Some(at) = COINS.iter().position(|one| *one == coin) else {
            return Ok(None);
        };
        let coin = COINS[at];
        let policy = self.config.list_policy("Deribit's DVOL");
        let read = proxy_cache::read(&self.slots[at], &self.downloads, policy, coin, || {
            let volatility = self.clone();
            async move { volatility.fetch(coin).await }
        });
        read.await.map(Some)
    }

    async fn fetch(&self, coin: &str) -> Result<Vec<Day>, OptionsError> {
        let now = now_ms();
        let perpetual = format!("{coin}-PERPETUAL");
        let until = now.to_string();
        let query = [
            ("instrument_name", &*perpetual),
            ("start_timestamp", START),
            ("end_timestamp", &until),
            ("resolution", "1D"),
        ];
        let candles = self
            .deribit
            .upstream
            .get::<Reply<Candles>>("/public/get_tradingview_chart_data", &query);
        let (pages, candles) = tokio::try_join!(self.pages(coin, now), candles)?;
        let days = project(&pages, &candles.result, now);
        if days.is_empty() {
            return Err(self.deribit.upstream.unexpected("no DVOL"));
        }
        Ok(days)
    }

    /// The newest page first.
    async fn pages(&self, coin: &str, now: u64) -> Result<Vec<Page>, OptionsError> {
        let (mut pages, mut until) = (Vec::new(), now);
        for _ in 0..MAX_PAGES {
            let end = until.to_string();
            let query = [
                ("currency", coin),
                ("start_timestamp", START),
                ("end_timestamp", &end),
                ("resolution", "1D"),
            ];
            let page: Reply<Page> = self
                .deribit
                .upstream
                .get("/public/get_volatility_index_data", &query)
                .await?;
            let before = page.result.continuation;
            pages.push(page.result);
            match before {
                Some(before) => until = before,
                None => return Ok(pages),
            }
        }
        Err(self.deribit.upstream.unexpected("DVOL does not end"))
    }
}
