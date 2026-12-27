//! Press releases as RSS: the Fed's and the SEC's. Both offices put what they
//! write in the public domain and ask to be cited.

use std::time::Duration;

use async_trait::async_trait;
use chrono::DateTime;
use quick_xml::{events::Event, Reader as Xml};
use reqwest::Url;

use super::{
    base_url, client, contact, endpoint, federal_reserve, fetch_text, text, Reach, Reader, Source,
    SourceError,
};
use crate::events::record::{Importance, Kind, Record};

const SEC_SITE: &str = "https://www.sec.gov";

pub struct Press {
    source: Source,
    client: reqwest::Client,
    url: Url,
}

impl Press {
    /// `/feeds/press_all.xml`, the last 20.
    pub fn federal_reserve(base_url: &str) -> Result<Self, SourceError> {
        let source = Source {
            id: federal_reserve::ID,
            part: "press",
            name: federal_reserve::NAME,
            url: federal_reserve::MEETINGS_PAGE,
            every: Duration::from_secs(60),
            reach: Reach::Past,
        };
        Self::new(source, endpoint(base_url, &["feeds", "press_all.xml"])?)
    }

    /// `/news/pressreleases.rss`, the last 25. The SEC wants to know who asks
    /// (<https://www.sec.gov/os/accessing-edgar-data>), at most 10 times a
    /// second.
    pub fn sec(base_url: &str) -> Result<Self, SourceError> {
        let source = Source {
            id: "sec",
            part: "press",
            name: "U.S. Securities and Exchange Commission",
            url: "https://www.sec.gov/newsroom/press-releases",
            every: Duration::from_secs(300),
            reach: Reach::Past,
        };
        Self::new(source, endpoint(base_url, &["news", "pressreleases.rss"])?)
    }

    fn new(source: Source, url: Url) -> Result<Self, SourceError> {
        Ok(Self {
            client: client(source.id)?,
            source,
            url,
        })
    }

    /// The SEC only where the operator says how to be reached.
    pub(super) fn from_env() -> Result<Vec<Self>, SourceError> {
        let site = base_url("FEDERAL_RESERVE_BASE_URL", federal_reserve::SITE);
        let mut feeds = vec![Self::federal_reserve(&site)?];
        if contact().is_some() {
            feeds.push(Self::sec(&base_url("SEC_BASE_URL", SEC_SITE))?);
        }
        Ok(feeds)
    }
}

#[async_trait]
impl Reader for Press {
    fn source(&self) -> Source {
        self.source
    }

    async fn read(&self) -> Result<Vec<Record>, SourceError> {
        let feed = fetch_text(self.client.get(self.url.clone())).await?;
        let releases = items(&feed)?.into_iter().filter_map(|item| {
            let published = DateTime::parse_from_rfc2822(&item.published).ok()?;
            let id = item.id.trim_end_matches(".htm").rsplit('/').next()?;
            if item.title.is_empty() || id.is_empty() {
                return None;
            }
            Some(Record {
                importance: match item.category.as_str() {
                    "Monetary Policy" => Importance::Medium,
                    _ => Importance::Low,
                },
                published_at: published.timestamp_millis().try_into().ok(),
                url: Some(item.link),
                ..Record::new(
                    format!("{}:{id}", self.source.id),
                    self.source.id,
                    Kind::Regulator,
                    item.title,
                )
            })
        });
        let releases: Vec<_> = releases.collect();
        match releases.is_empty() {
            true => Err(SourceError::Data("no press releases".into())),
            false => Ok(releases),
        }
    }
}

#[derive(Debug, Default)]
struct Item {
    title: String,
    link: String,
    id: String,
    category: String,
    published: String,
}

/// The `item`s of an RSS 2.0 feed.
fn items(feed: &str) -> Result<Vec<Item>, SourceError> {
    let broken = |error: String| SourceError::Data(format!("not a feed: {error}"));
    let mut xml = Xml::from_str(feed);
    let mut items = Vec::new();
    let mut item: Option<Item> = None;
    let mut words = String::new();
    loop {
        match xml.read_event().map_err(|e| broken(e.to_string()))? {
            Event::Start(tag) => {
                words.clear();
                if tag.name().as_ref() == "item" {
                    item = Some(Item::default());
                }
            }
            Event::Text(piece) => words += &piece,
            Event::CData(piece) => words += &piece,
            // `&amp;`, which comes apart from the text around it.
            Event::GeneralRef(name) => {
                words += &format!("&{};", &*name);
            }
            Event::End(tag) => {
                let name = tag.name();
                if name.as_ref() == "item" {
                    items.extend(item.take());
                } else if let Some(item) = &mut item {
                    let text = text::plain(&words);
                    match name.as_ref() {
                        "title" => item.title = text,
                        "link" => item.link = text,
                        "guid" => item.id = text,
                        "category" => item.category = text,
                        "pubDate" => item.published = text,
                        _ => {}
                    }
                }
                words.clear();
            }
            Event::Eof => break,
            _ => {}
        }
    }
    Ok(items)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_feed_is_read_with_its_entities() {
        let feed = "<rss><channel><title>All</title><item><title> A &amp; B&#39;s\n</title>\
            <guid>x</guid><link><![CDATA[https://a.example/?b&c]]></link></item></channel></rss>";
        let items = items(feed).unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].title, "A & B's");
        assert_eq!(items[0].link, "https://a.example/?b&c");
        assert!(super::items("<rss><item></rss>").is_err());
    }
}
