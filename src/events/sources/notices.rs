//! What exchanges announce. The three that have an interface for it:
//!
//! - [`Lighter`], `/api/v1/announcement`: everything since 2025 in one reply,
//!   short texts under titles that repeat, without links.
//! - [`Bybit`], <https://bybit-exchange.github.io/docs/v5/announcement>.
//! - [`KuCoin`], <https://www.kucoin.com/docs-new/rest/spot-trading/market-data/get-announcements>:
//!   the last month.
//!
//! Only title, time and link are taken; Lighter's titles need their text. What
//! an exchange advertises is left out. A time is read only where it is written
//! as an exact one, and a coin only where it is written as a ticker, so a
//! notice about "multiple contracts" names none.

use std::{collections::HashMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use chrono::{DateTime, Datelike, NaiveDate, Weekday};
use reqwest::Url;
use serde::Deserialize;
use serde_json::Value;

use super::{base_url, client, endpoint, fetch, fingerprint, Reach, Reader, Source, SourceError};
use crate::{
    coins,
    events::{
        record::{Importance, Kind, Precision, Record},
        time,
    },
    exchanges::budget::{self, Budget},
};

/// Of Lighter's texts.
const MOST_DETAIL: usize = 200;
/// Of the newest a page has.
const PAGE: &str = "50";

/// Words of titles that advertise, or that are about a company's earnings.
const LEFT_OUT: [&str; 14] = [
    "airdrop",
    "campaign",
    "challenge",
    "competition",
    "contest",
    "earn",
    "earnings",
    "giveaway",
    "points",
    "rebate",
    "rebates",
    "referral",
    "reward",
    "rewards",
];

fn is_left_out(title: &str) -> bool {
    let title = title.to_lowercase();
    let mut words = title.split(|c: char| !c.is_alphanumeric());
    words.any(|word| LEFT_OUT.contains(&word))
}

/// Ferris's id of an exchange, and what its notice is about.
struct Notice<'a> {
    source: &'static str,
    exchange: &'static str,
    id: String,
    topic: &'static str,
    title: &'a str,
    published_at: u64,
}

impl Notice<'_> {
    /// `text` is where time and coins are looked for beside the title.
    fn record(self, text: &str) -> Record {
        let title = self.title.split_whitespace().collect::<Vec<_>>().join(" ");
        let (at, precision) = match stated_time(text, self.published_at) {
            Some(at) => (Some(at), Precision::Minute),
            None => match date_in_brackets(&title) {
                Some(day) => (Some(day), Precision::Day),
                None => (None, Precision::Minute),
            },
        };
        let mut assets = Vec::new();
        for coin in tickers(&title).chain(tickers(text)) {
            let coin = named(self.exchange, coin);
            if !assets.contains(&coin) {
                assets.push(coin);
            }
        }
        Record {
            topic: Some(self.topic.into()),
            importance: match self.topic {
                "maintenance" | "delisting" => Importance::Medium,
                _ => Importance::Low,
            },
            at,
            precision,
            published_at: Some(self.published_at),
            exchange: Some(self.exchange.into()),
            assets,
            ..Record::new(
                format!("{}:{}", self.source, self.id),
                self.source,
                Kind::Notice,
                title,
            )
        }
    }
}

/// `Sunday, December 27 at 13:00 UTC`, `November 1 at 12:00 PM UTC`, `May 4,
/// 2026 at 8:00 PM UTC`. `None` for a text with two times, or a weekday that
/// is another day's.
fn stated_time(text: &str, published_at: u64) -> Option<u64> {
    let mut times = text.match_indices(" at ").filter_map(|(at, between)| {
        let after: Vec<&str> = text[at + between.len()..].split_whitespace().collect();
        let is_utc = |word: &str| word.trim_end_matches(|c: char| !c.is_alphanumeric()) == "UTC";
        let clock = match after[..] {
            [clock, utc, ..] if is_utc(utc) => clock.to_string(),
            [clock, half, utc, ..] if is_utc(utc) => format!("{clock} {half}"),
            _ => return None,
        };
        let clock = time::clock(&clock).or_else(|| clock.parse().ok())?;

        let mut before = text[..at].split_whitespace().rev().peekable();
        let year = before.next_if(|word| word.len() == 4);
        let year: Option<i32> = match year {
            Some(year) => Some(year.parse().ok()?),
            None => None,
        };
        let day = before.next()?.trim_end_matches(',');
        let day = day.trim_end_matches(|c: char| c.is_ascii_alphabetic());
        let (day, month) = (day.parse().ok()?, time::month(before.next()?)?);
        let published = DateTime::from_timestamp_millis(published_at as i64)?.date_naive();
        let date = match year {
            Some(year) => NaiveDate::from_ymd_opt(year, month, day)?,
            // The one nearest to the notice: December speaks of January.
            None => (published.year() - 1..=published.year() + 1)
                .filter_map(|year| NaiveDate::from_ymd_opt(year, month, day))
                .min_by_key(|date| (*date - published).num_days().abs())?,
        };
        let weekday = before.next().and_then(|word| word.strip_suffix(','));
        let weekday = weekday.and_then(|word| word.parse::<Weekday>().ok());
        if weekday.is_some_and(|weekday| weekday != date.weekday()) {
            return None;
        }
        u64::try_from(date.and_time(clock).and_utc().timestamp_millis()).ok()
    });
    let first = times.next()?;
    times.all(|time| time == first).then_some(first)
}

/// `(2026-12-25)`, `(Dec 24, 2026)`
fn date_in_brackets(title: &str) -> Option<u64> {
    let mut brackets = super::text::between(title, "(", ")");
    let date = brackets.find_map(|text| text.parse().ok().or_else(|| time::date(text)));
    time::midnight(date?)
}

/// `$CRO`, `FLEXUSDT`, `Power Protocol (POWER)`.
fn tickers(text: &str) -> impl Iterator<Item = &str> {
    let words = text.split(|c: char| c.is_whitespace() || "/,;:".contains(c));
    words.filter_map(|word| {
        let word = word.trim_end_matches(|c: char| !c.is_alphanumeric() && c != ')');
        let is_ticker = |name: &str| {
            let small_k = name.strip_prefix('k').unwrap_or(name);
            small_k.chars().any(|c| c.is_ascii_uppercase())
                && small_k
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
        };
        let name = if let Some(name) = word.strip_prefix('$') {
            // `$50M` is an amount.
            (!name.starts_with(|c: char| c.is_ascii_digit())).then_some(name)
        } else if let Some(name) = word.strip_prefix('(').and_then(|w| w.strip_suffix(')')) {
            Some(name)
        } else {
            ["USDT", "USDC"]
                .iter()
                .find_map(|quote| word.strip_suffix(quote))
        };
        name.filter(|name| is_ticker(name))
    })
}

/// The coin a ticker of `exchange` is of, by the rule of the whole server.
fn named(exchange: &str, ticker: &str) -> String {
    match coins::find(ticker) {
        Some(line) => line.coin.clone(),
        None => coins::of(exchange, "", ticker, None).coin,
    }
}

pub struct Lighter {
    client: reqwest::Client,
    url: Url,
    budget: Arc<Budget>,
}

#[derive(Deserialize)]
struct LighterReply {
    announcements: Vec<Value>,
}

#[derive(Deserialize)]
struct LighterNotice {
    title: String,
    content: String,
    /// Seconds.
    created_at: u64,
}

impl Lighter {
    const SOURCE: Source = Source {
        id: "lighter",
        part: "notices",
        name: "Lighter",
        url: "https://lighter.xyz",
        every: Duration::from_secs(60),
        // The reply is the whole list, so what left it was withdrawn.
        reach: Reach::Ahead,
    };

    pub fn from_env() -> Result<Self, SourceError> {
        let default = "https://mainnet.zklighter.elliot.ai";
        Self::new(&base_url("LIGHTER_REST_BASE_URL", default))
    }

    pub fn new(base_url: &str) -> Result<Self, SourceError> {
        Ok(Self {
            client: client(Self::SOURCE.id)?,
            url: endpoint(base_url, &["api", "v1", "announcement"])?,
            budget: budget::lighter(base_url),
        })
    }

    /// From fixed words of its titles: it has no types.
    fn topic(title: &str) -> &'static str {
        let title = title.to_lowercase();
        let words = [
            ("network upgrade", "maintenance"),
            ("maintenance", "maintenance"),
            ("deployment", "maintenance"),
            ("delisting", "delisting"),
            ("listing", "listing"),
            ("new coins", "listing"),
            ("leverage", "leverage"),
        ];
        let found = words.iter().find(|(word, _)| title.contains(word));
        found.map_or("other", |(_, topic)| topic)
    }
}

#[async_trait]
impl Reader for Lighter {
    fn source(&self) -> Source {
        Self::SOURCE
    }

    async fn read(&self) -> Result<Vec<Record>, SourceError> {
        self.budget.background().await;
        let reply: LighterReply = fetch(self.client.get(self.url.clone())).await?;
        // Newest first. Two can be of one second and there is no id, so they are
        // counted from the oldest: a later one leaves their numbers alone. The
        // text is not in the id, because a corrected notice is the same one.
        let mut same_second: HashMap<u64, u32> = HashMap::new();
        let notices = reply.announcements.into_iter().rev().filter_map(|notice| {
            let LighterNotice {
                title,
                content,
                created_at,
            } = serde_json::from_value(notice).ok()?;
            let count = same_second.entry(created_at).or_default();
            *count += 1;
            if is_left_out(&title) {
                return None;
            }
            let notice = Notice {
                source: Self::SOURCE.id,
                exchange: "lighterxyz",
                id: match count {
                    1 => created_at.to_string(),
                    count => format!("{created_at}:{count}"),
                },
                topic: Self::topic(&title),
                title: &title,
                published_at: created_at * 1000,
            };
            let text = content.split_whitespace().collect::<Vec<_>>().join(" ");
            Some(Record {
                url: Some(Self::SOURCE.url.into()),
                detail: (!text.is_empty()).then(|| shortened(&text)),
                ..notice.record(&text)
            })
        });
        or_none(notices.collect())
    }
}

fn shortened(text: &str) -> String {
    match text.char_indices().nth(MOST_DETAIL) {
        None => text.to_string(),
        Some(_) => {
            let start: String = text.chars().take(MOST_DETAIL - 1).collect();
            format!("{}\u{2026}", start.trim_end())
        }
    }
}

/// Each has some at any time, so nothing at all is a reply that changed.
fn or_none(records: Vec<Record>) -> Result<Vec<Record>, SourceError> {
    match records.is_empty() {
        true => Err(SourceError::Data("no notices".into())),
        false => Ok(records),
    }
}

/// An exchange's own type of a notice, and the topic it is here.
type Type = (&'static str, &'static str);

pub struct Bybit {
    client: reqwest::Client,
    url: Url,
}

#[derive(Deserialize)]
struct BybitReply {
    result: BybitPage,
}

#[derive(Deserialize)]
struct BybitPage {
    list: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BybitNotice {
    title: String,
    url: String,
    /// The documentation's example has only the author's time.
    publish_time: Option<u64>,
    date_timestamp: Option<u64>,
}

impl Bybit {
    const SOURCE: Source = Source {
        id: "bybit",
        part: "notices",
        name: "Bybit",
        url: "https://announcements.bybit.com",
        every: Duration::from_secs(120),
        reach: Reach::Past,
    };
    const TYPES: [Type; 3] = [
        ("delistings", "delisting"),
        ("new_crypto", "listing"),
        ("maintenance_updates", "maintenance"),
    ];

    pub fn from_env() -> Result<Self, SourceError> {
        Self::new(&base_url("BYBIT_BASE_URL", "https://api.bybit.com"))
    }

    pub fn new(base_url: &str) -> Result<Self, SourceError> {
        Ok(Self {
            client: client(Self::SOURCE.id)?,
            url: endpoint(base_url, &["v5", "announcements", "index"])?,
        })
    }
}

#[async_trait]
impl Reader for Bybit {
    fn source(&self) -> Source {
        Self::SOURCE
    }

    async fn read(&self) -> Result<Vec<Record>, SourceError> {
        let mut records: Vec<Record> = Vec::new();
        for (name, topic) in Self::TYPES {
            let query = [("locale", "en-US"), ("type", name), ("limit", PAGE)];
            let request = self.client.get(self.url.clone()).query(&query);
            let reply: BybitReply = fetch(request).await?;
            for notice in reply.result.list {
                let Ok(notice) = serde_json::from_value::<BybitNotice>(notice) else {
                    continue;
                };
                let published_at = notice.publish_time.or(notice.date_timestamp);
                let Some(published_at) = published_at.filter(|_| !is_left_out(&notice.title))
                else {
                    continue;
                };
                // Its address is all that tells one from another. It ends in
                // `…-title--bltf662314c211a8616/`, and the title may change.
                let address = notice.url.split('?').next().unwrap_or_default();
                let own = address.rsplit("--").next().unwrap_or_default();
                let id = format!("{:016x}", fingerprint(&[own.trim_end_matches('/')]));
                let record = Notice {
                    source: Self::SOURCE.id,
                    exchange: "bybit",
                    id,
                    topic,
                    title: &notice.title,
                    published_at,
                };
                records.push(Record {
                    url: Some(notice.url),
                    ..record.record(&notice.title)
                });
            }
        }
        or_none(records)
    }
}

pub struct KuCoin {
    client: reqwest::Client,
    url: Url,
}

#[derive(Deserialize)]
struct KuCoinReply {
    data: KuCoinPage,
}

#[derive(Deserialize)]
struct KuCoinPage {
    items: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct KuCoinNotice {
    ann_id: u64,
    ann_title: String,
    ann_type: Vec<String>,
    ann_url: String,
    c_time: u64,
}

impl KuCoin {
    const SOURCE: Source = Source {
        id: "kucoin",
        part: "notices",
        name: "KuCoin",
        url: "https://www.kucoin.com/announcement",
        every: Duration::from_secs(120),
        reach: Reach::Past,
    };
    const TYPES: [Type; 3] = [
        ("delistings", "delisting"),
        ("new-listings", "listing"),
        ("maintenance-updates", "maintenance"),
    ];

    pub fn from_env() -> Result<Self, SourceError> {
        Self::new(&base_url("KUCOIN_REST_BASE_URL", "https://api.kucoin.com"))
    }

    pub fn new(base_url: &str) -> Result<Self, SourceError> {
        Ok(Self {
            client: client(Self::SOURCE.id)?,
            url: endpoint(base_url, &["api", "v3", "announcements"])?,
        })
    }
}

#[async_trait]
impl Reader for KuCoin {
    fn source(&self) -> Source {
        Self::SOURCE
    }

    async fn read(&self) -> Result<Vec<Record>, SourceError> {
        let mut records: Vec<Record> = Vec::new();
        for (name, topic) in Self::TYPES {
            let query = [("annType", name), ("lang", "en_US"), ("pageSize", PAGE)];
            let request = self.client.get(self.url.clone()).query(&query);
            let reply: KuCoinReply = fetch(request).await?;
            for notice in reply.data.items {
                let Ok(notice) = serde_json::from_value::<KuCoinNotice>(notice) else {
                    continue;
                };
                let is_campaign = notice.ann_type.iter().any(|name| name == "activities");
                let id = notice.ann_id.to_string();
                let is_known = |record: &Record| record.id.ends_with(&format!(":{id}"));
                // One notice can be of several types. The first one names it.
                if is_campaign || is_left_out(&notice.ann_title) || records.iter().any(is_known) {
                    continue;
                }
                let record = Notice {
                    source: Self::SOURCE.id,
                    exchange: "kucoin",
                    id,
                    topic,
                    title: &notice.ann_title,
                    published_at: notice.c_time,
                };
                records.push(Record {
                    url: Some(notice.ann_url),
                    ..record.record(&notice.ann_title)
                });
            }
        }
        or_none(records)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 23 December 2026, 22:46 UTC.
    const PUBLISHED: u64 = 1_798_065_986_000;

    #[test]
    fn a_time_is_read_only_where_it_is_exact() {
        let utc = |text: &str| {
            let at = stated_time(text, PUBLISHED)?;
            let at = DateTime::from_timestamp_millis(at as i64)?;
            Some(at.format("%Y-%m-%d %H:%M").to_string())
        };
        for (text, time) in [
            (
                "an upgrade on Sunday, December 27 at 13:00 UTC. Expected",
                "2026-12-27 13:00",
            ),
            ("delisted on January 4 at 12:00 PM UTC.", "2027-01-04 12:00"),
            ("on May 4, 2026 at 8:00 PM UTC. All", "2026-05-04 20:00"),
        ] {
            assert_eq!(utc(text).as_deref(), Some(time), "{text}");
        }
        for text in [
            "today at 17:15 UTC",
            "tomorrow at 7:00 PM UTC",
            "Monday, December 27 at 13:00 UTC",
            "from August 7 at 00:00 UTC to August 16 at 23:59 UTC",
            "December 27 at 13:00",
            "February 30 at 13:00 UTC",
            "at  UTC",
        ] {
            assert_eq!(utc(text), None, "{text}");
        }
        assert_eq!(
            date_in_brackets("Delists it (2026-12-29)"),
            Some(1_798_502_400_000)
        );
        assert_eq!(
            date_in_brackets("Upgrade (Dec 29, 2026)"),
            Some(1_798_502_400_000)
        );
        assert_eq!(date_in_brackets("MANTRA (MANTRA) on 2026-12-29"), None);
    }

    #[test]
    fn tickers_are_told_from_words_and_amounts() {
        let of = |text: &'static str| tickers(text).collect::<Vec<_>>();
        assert_eq!(of("$PROVE and $EDGE, $kNOT."), ["PROVE", "EDGE", "kNOT"]);
        assert_eq!(of("caps of $50M in USDT on $XAUT/USDC"), ["XAUT"]);
        assert_eq!(
            of("the HEIUSDT and 1000BONKUSDT Perpetual (NEW)"),
            ["HEI", "1000BONK", "NEW"]
        );
        assert_eq!(
            of("KuCoin API Upgrade (2026-12-23) (UTC+8) (edit)"),
            [""; 0]
        );
        assert_eq!(named("bybit", "1000PEPE"), "PEPE");
        assert_eq!(named("lighterxyz", "kNOT"), "NOT");
        // A coin and a stock have this name, and nobody said which.
        assert_eq!(named("bybit", "CVX"), "CVX@bybit");
    }
}
