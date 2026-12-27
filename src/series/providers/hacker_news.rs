//! Stories on Hacker News with a coin's name in the title, counted by week,
//! from Algolia's search (<https://hn.algolia.com/api>, no key, 10,000 requests
//! an hour).
//!
//! Only for Bitcoin and Ethereum: other coins get a few stories in months, and
//! names such as Near or Stellar mostly mean something else.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use futures_util::{stream, StreamExt, TryStreamExt};
use parking_lot::Mutex;
use serde::Deserialize;

use crate::{
    proxy_cache::now_ms,
    series::{
        Context, Deps, Loaded, Point, Points, Provider, Rate, Refresh, SeriesError, SeriesInfo,
        Shape, Source, Step, Unit,
    },
};

/// Coin, the word in the title, and the start of a year before its first story:
/// 2009 and the end of 2013.
const COINS: [(&str, &str, i64); 2] = [
    ("btc", "Bitcoin", 1_230_768_000),
    ("eth", "Ethereum", 1_230_768_000 + 5 * YEAR),
];
const DAY: i64 = 86_400;
const WEEK: i64 = 7 * DAY;
/// Monday, 29 December 1969.
const FIRST_MONDAY: i64 = -3 * DAY;
/// The past is asked for in years side by side: page after page took over 30
/// seconds for Bitcoin's 24,000 stories.
const YEAR: i64 = 365 * DAY;
const AT_ONCE: usize = 4;
/// The most a reply holds, whatever page is asked for.
const PAGE: usize = 1_000;
/// Of a year. Bitcoin's most had four.
const MOST_PAGES: usize = 20;

pub struct HackerNews {
    base: reqwest::Url,
    /// When the stories of a year that is over were posted, by word and the
    /// year's start. They are read once, so a refresh asks for one year only,
    /// and a load that failed goes on where it was.
    past: Mutex<HashMap<(String, i64), Times>>,
}

/// Seconds, of each story.
type Times = Arc<[i64]>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Reply {
    hits: Vec<Story>,
    nb_hits: usize,
}

#[derive(Deserialize)]
struct Story {
    #[serde(rename = "objectID")]
    id: String,
    /// Seconds.
    created_at_i: i64,
}

impl HackerNews {
    pub fn new(deps: &Deps) -> Result<Self, SeriesError> {
        let default = "https://hn.algolia.com/api/v1";
        Ok(Self {
            base: deps.base_url("HACKER_NEWS_BASE_URL", default)?,
            past: Mutex::default(),
        })
    }

    /// The newest stories from `from` up to `until`. Without the flags a word also finds
    /// longer ones that begin with it, and similar ones.
    fn page(&self, word: &str, from: i64, until: i64) -> reqwest::Url {
        let mut url = self.base.clone();
        if let Ok(mut path) = url.path_segments_mut() {
            path.pop_if_empty().push("search_by_date");
        }
        url.query_pairs_mut()
            .append_pair("query", word)
            .append_pair("tags", "story")
            .append_pair("restrictSearchableAttributes", "title")
            .append_pair("queryType", "prefixNone")
            .append_pair("typoTolerance", "false")
            .append_pair("advancedSyntax", "true")
            .append_pair("hitsPerPage", &PAGE.to_string())
            .append_pair("attributesToRetrieve", "created_at_i")
            .append_pair("attributesToHighlight", "none")
            .append_pair(
                "numericFilters",
                &format!("created_at_i>={from},created_at_i<={until}"),
            );
        url
    }

    /// When the stories of the year from `from` were posted.
    async fn year(
        &self,
        word: &str,
        from: i64,
        now: i64,
        ctx: &Context,
    ) -> Result<Times, SeriesError> {
        let key = (word.to_string(), from);
        if let Some(times) = self.past.lock().get(&key) {
            return Ok(times.clone());
        }
        let last = from + YEAR - 1;
        let times: Times = self.times(word, from, last.min(now), ctx).await?.into();
        // The search takes a while to have the newest.
        if last + DAY < now {
            self.past.lock().insert(key, times.clone());
        }
        Ok(times)
    }

    /// When the stories from `from` up to `until` were posted.
    async fn times(
        &self,
        word: &str,
        from: i64,
        mut until: i64,
        ctx: &Context,
    ) -> Result<Vec<i64>, SeriesError> {
        let mut seen = HashSet::new();
        let mut times = Vec::new();
        for _ in 0..MOST_PAGES {
            let Reply { hits, nb_hits } = ctx.json(self.page(word, from, until)).await?;
            let is_last = nb_hits <= hits.len();
            let known = times.len();
            // The last second of a page is the first of the next one.
            until = hits.last().map_or(until, |story| story.created_at_i);
            times.extend(
                hits.into_iter()
                    .filter_map(|story| seen.insert(story.id).then_some(story.created_at_i)),
            );
            if is_last {
                return Ok(times);
            }
            if times.len() == known {
                return Err(ctx.unexpected("a page without a new story"));
            }
        }
        Err(ctx.unexpected("too many pages"))
    }
}

#[async_trait]
impl Provider for HackerNews {
    fn source(&self) -> Source {
        Source {
            id: "hacker-news",
            name: "Hacker News",
            url: "https://news.ycombinator.com",
            credit: "Data: Hacker News, search by Algolia",
            rate: Rate::PerMinute(100),
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        let row = |(coin, name, _): (&str, &str, i64)| SeriesInfo {
            step: Step::Week,
            shape: Shape::Flow,
            note: Some(format!(
                "Stories a week, from Monday, with \u{201c}{name}\u{201d} in the title."
            )),
            dataset: coin.into(),
            key: String::new(),
            ..SeriesInfo::of_asset(
                coin,
                "hacker-news-stories",
                format!("{name} stories on Hacker News"),
                "Attention",
                Unit::Count,
            )
        };
        COINS.map(row).into()
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh {
            ttl: Duration::from_secs(6 * 3600),
            ..Refresh::WEEKLY
        }
    }

    async fn load(&self, dataset: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        let coin = COINS.into_iter().find(|(coin, ..)| *coin == dataset);
        let (_, name, start) = coin.ok_or_else(|| SeriesError::NotFound(dataset.into()))?;
        let word = &name.to_lowercase();
        let now = now_ms() as i64 / 1000;
        let years = (start..now)
            .step_by(YEAR as usize)
            .map(|from| self.year(word, from, now, ctx));
        let years: Vec<Times> = stream::iter(years)
            .buffer_unordered(AT_ONCE)
            .try_collect()
            .await?;
        let points = Points {
            url: Some(format!("https://hn.algolia.com/?query={word}&type=story")),
            ..Points::new(Step::Week, Shape::Flow, weeks(&years))
        };
        Ok(Loaded::one("", points))
    }
}

/// How many of the times are in each week, from the first one's to the last
/// one's. A week between them without a story is 0: every story was read.
fn weeks(years: &[Times]) -> Vec<Point> {
    let mut counts: BTreeMap<i64, u32> = BTreeMap::new();
    for time in years.iter().flat_map(|times| times.iter()) {
        *counts
            .entry((time - FIRST_MONDAY).div_euclid(WEEK))
            .or_default() += 1;
    }
    let (Some((&first, _)), Some((&last, _))) = (counts.first_key_value(), counts.last_key_value())
    else {
        return Vec::new();
    };
    let point = |week: i64| {
        let count = counts.get(&week).copied().unwrap_or_default();
        ((FIRST_MONDAY + week * WEEK) * 1000, f64::from(count))
    };
    (first..=last).map(point).collect()
}
