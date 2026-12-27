//! Stories on Hacker News with a coin's name in the title, counted by week,
//! from Algolia's search (<https://hn.algolia.com/api>, no key, 10,000 requests
//! an hour).
//!
//! Only for Bitcoin and Ethereum: other coins get a few stories in months, and
//! names such as Near or Stellar mostly mean something else.

use std::{
    collections::{BTreeMap, HashSet},
    time::Duration,
};

use async_trait::async_trait;
use serde::Deserialize;

use crate::series::{
    Context, Deps, Loaded, Point, Points, Provider, Rate, Refresh, SeriesError, SeriesInfo, Shape,
    Source, Step, Unit,
};

const COINS: [(&str, &str); 2] = [("btc", "Bitcoin"), ("eth", "Ethereum")];
const DAY: i64 = 86_400;
const WEEK: i64 = 7 * DAY;
/// Monday, 29 December 1969.
const FIRST_MONDAY: i64 = -3 * DAY;
/// The most a reply holds, whatever page is asked for.
const PAGE: usize = 1_000;
/// Bitcoin had 24,000 stories at the end of 2026.
const MOST_PAGES: usize = 50;

pub struct HackerNews {
    base: reqwest::Url,
}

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
        })
    }

    /// The newest stories up to `until`. Without the flags a word also finds
    /// longer ones that begin with it, and similar ones.
    fn page(&self, word: &str, until: Option<i64>) -> reqwest::Url {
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
            .append_pair("attributesToHighlight", "none");
        if let Some(until) = until {
            let filter = format!("created_at_i<={until}");
            url.query_pairs_mut().append_pair("numericFilters", &filter);
        }
        url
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
        let row = |(coin, name): (&str, &str)| SeriesInfo {
            step: Step::Week,
            shape: Shape::Flow,
            note: Some(format!(
                "Stories a week, from Monday, with \u{201c}{name}\u{201d} in the title."
            )),
            dataset: name.to_lowercase(),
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

    async fn load(&self, word: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        let mut seen = HashSet::new();
        let mut times = Vec::new();
        let mut until = None;
        for _ in 0..MOST_PAGES {
            let Reply { hits, nb_hits } = ctx.json(self.page(word, until)).await?;
            let is_last = nb_hits <= hits.len();
            let known = times.len();
            until = hits.last().map(|story| story.created_at_i);
            // The last second of a page is the first of the next one.
            times.extend(
                hits.into_iter()
                    .filter_map(|story| seen.insert(story.id).then_some(story.created_at_i)),
            );
            if is_last {
                let points = Points {
                    url: Some(format!("https://hn.algolia.com/?query={word}&type=story")),
                    ..Points::new(Step::Week, Shape::Flow, weeks(&times))
                };
                return Ok(Loaded::one("", points));
            }
            if times.len() == known {
                return Err(ctx.unexpected("a page without a new story"));
            }
        }
        Err(ctx.unexpected("too many pages"))
    }
}

/// How many of `times` are in each week, from the first one's to the last
/// one's. A week between them without a story is 0: every story was read.
fn weeks(times: &[i64]) -> Vec<Point> {
    let mut counts: BTreeMap<i64, u32> = BTreeMap::new();
    for time in times {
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
