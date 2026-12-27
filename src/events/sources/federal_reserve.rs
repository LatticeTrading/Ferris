//! The Federal Reserve Board. What it publishes is in the public domain unless
//! it is marked; it asks to be cited.
//!
//! [`Calendar`] reads two of its pages:
//!
//! - `/monetarypolicy/fomccalendars.htm` has the meetings of this and the next
//!   year and of five before, with links to what came of them: whether there
//!   was a press conference, and when the minutes were released. A decision
//!   comes on the last day at 14:00 in New York.
//! - `/json/calendar.json` has minutes, press conferences and speeches with
//!   their times, since 2017 and a few weeks ahead. It begins with a byte-order
//!   mark, its texts are HTML inside JSON, and rows without a month are left
//!   over from old pages.

use std::time::Duration;

use async_trait::async_trait;
use chrono::{NaiveDate, NaiveTime};
use serde::Deserialize;
use serde_json::Value;

use super::{
    base_url, client, endpoint, fetch, fetch_text, text, Reach, Reader, Source, SourceError,
};
use crate::{
    events::{
        record::{Importance, Kind, Precision, Record},
        time,
    },
    proxy_cache::now_ms,
};

const ID: &str = "federal-reserve";
const NAME: &str = "Federal Reserve Board";
const SITE: &str = "https://www.federalreserve.gov";
const MEETINGS_PAGE: &str = "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm";
const CALENDAR_PAGE: &str = "https://www.federalreserve.gov/newsevents/calendar.htm";
const CALENDAR: Source = Source {
    id: ID,
    part: "calendar",
    name: NAME,
    url: MEETINGS_PAGE,
    every: Duration::from_secs(6 * 3600),
    reach: Reach::Calendar,
};

pub struct Calendar {
    client: reqwest::Client,
    base: String,
}

impl Calendar {
    pub fn from_env() -> Result<Self, SourceError> {
        Self::new(&base_url("FEDERAL_RESERVE_BASE_URL", SITE))
    }

    pub fn new(base_url: &str) -> Result<Self, SourceError> {
        endpoint(base_url, &[])?;
        Ok(Self {
            client: client(ID)?,
            base: base_url.to_string(),
        })
    }
}

#[async_trait]
impl Reader for Calendar {
    fn source(&self) -> Source {
        CALENDAR
    }

    async fn read(&self) -> Result<Vec<Record>, SourceError> {
        let page = endpoint(&self.base, &["monetarypolicy", "fomccalendars.htm"])?;
        let page = fetch_text(self.client.get(page)).await?;
        let now = now_ms();
        let meetings = meetings(&page)?;
        let mut records = decisions(&meetings, now);
        let since = records.iter().filter_map(|record| record.at).min();
        if !records.iter().any(|record| record.at > Some(now)) {
            return Err(SourceError::Data("no meeting ahead".into()));
        }
        records.extend(meetings.iter().flat_map(followed));
        let calendar = endpoint(&self.base, &["json", "calendar.json"])?;
        let calendar: Dates = fetch(self.client.get(calendar)).await?;
        let dates = calendar.events.into_iter();
        let dates = dates.filter_map(|row| serde_json::from_value(row).ok());
        let mut found = 0;
        for record in dates.flat_map(dated) {
            found += 1;
            // Two rows of one day may be the same.
            if record.at >= since && !records.iter().any(|known| known.id == record.id) {
                records.push(record);
            }
        }
        if found == 0 {
            return Err(SourceError::Data("nothing in calendar.json".into()));
        }
        Ok(records)
    }
}

/// A scheduled meeting.
struct Meeting {
    last_day: NaiveDate,
    /// `December 8-9`
    days: String,
    /// The page of its press conference, once there was one.
    conference: Option<String>,
    /// Date and page of its minutes, once they are out.
    minutes: Option<(NaiveDate, String)>,
}

/// In order.
fn meetings(page: &str) -> Result<Vec<Meeting>, SourceError> {
    let mut all = Vec::new();
    let mut sections = page.split(" FOMC Meetings</a>");
    let year_of = |section: &str| section.get(section.len().checked_sub(4)?..)?.parse().ok();
    let mut year: Option<i32> = sections.next().and_then(year_of);
    for section in sections {
        let of = year.ok_or_else(|| SourceError::Data("a year is missing".into()))?;
        for meeting in section.split("fomc-meeting__month").skip(1) {
            let inner = |cell: Option<&str>| {
                let text = cell.and_then(|cell| cell.split_once('>'));
                text::plain(text.map_or("", |(_, text)| text))
            };
            let month = inner(meeting.split("</div>").next());
            let date = inner(text::between(meeting, "fomc-meeting__date", "</div>").next());
            // `22 (notation vote)`, `(unscheduled)`, `(cancelled)`
            if date.contains('(') {
                continue;
            }
            // `Apr/May`, `30-1`; a star marks one with projections.
            let date = date.trim_end_matches('*');
            let last_month = month.rsplit('/').next().and_then(time::month);
            let last_day = date.rsplit('-').next();
            let last_day = last_day.and_then(|day| day.trim().parse().ok());
            let day = last_month
                .zip(last_day)
                .and_then(|(month, day)| NaiveDate::from_ymd_opt(of, month, day))
                .ok_or_else(|| SourceError::Data(format!("not a meeting: {month} {date} {of}")))?;
            let days = match (month.split_once('/'), date.split_once('-')) {
                (Some((first, last)), Some((from, to))) => format!("{first} {from} - {last} {to}"),
                _ => format!("{month} {date}"),
            };
            let link = |part: &str| {
                let mut links = text::between(meeting, "<a href=\"", "\"");
                links.find(|link| link.contains(part) && link.ends_with(".htm"))
            };
            let released = text::between(meeting, "(Released ", ")").next();
            let minutes = released.and_then(time::date).zip(link("fomcminutes"));
            all.push(Meeting {
                last_day: day,
                days,
                // `fomcpresconf20261209.htm`, once `fomcpressconf`
                conference: link("conf20").map(|link| format!("{SITE}{link}")),
                minutes: minutes.map(|(date, link)| (date, format!("{SITE}{link}"))),
            });
        }
        year = year_of(section);
    }
    all.sort_unstable_by_key(|meeting| meeting.last_day);
    Ok(all)
}

fn afternoon(day: NaiveDate, hour: u32, minute: u32) -> Option<u64> {
    time::new_york(day, NaiveTime::from_hms_opt(hour, minute, 0)?)
}

fn decisions(meetings: &[Meeting], now: u64) -> Vec<Record> {
    let mut before = None;
    let decision = |meeting: &Meeting| {
        let at = afternoon(meeting.last_day, 14, 0);
        // "Each meeting date is tentative until confirmed at the meeting
        // immediately preceding it."
        let tentative = before.is_some_and(|before| before > now);
        before = at;
        let id = format!("fed:decision:{}", meeting.last_day.format("%Y-%m"));
        Record {
            topic: Some("decision".into()),
            importance: Importance::High,
            at,
            tentative,
            url: Some(MEETINGS_PAGE.into()),
            ..Record::new(id, ID, Kind::Fed, "Fed decision".into())
        }
    };
    meetings.iter().map(decision).collect()
}

fn fed(id: String, topic: &'static str, importance: Importance, title: String) -> Record {
    Record {
        topic: Some(topic.into()),
        importance,
        ..Record::new(id, ID, Kind::Fed, title)
    }
}

fn minutes_of(days: &str) -> String {
    format!("Fed minutes, meeting of {days}")
}

/// The press conference and the minutes of a meeting that is over, with the
/// ids they had in the other page.
fn followed(meeting: &Meeting) -> Vec<Record> {
    let conference = meeting.conference.as_ref().map(|page| Record {
        // `calendar.json` has the times since September 2025: always 14:30.
        at: afternoon(meeting.last_day, 14, 30),
        url: Some(page.clone()),
        ..fed(
            format!("fed:press-conference:{}", meeting.last_day),
            "press-conference",
            Importance::Medium,
            "Fed press conference".into(),
        )
    });
    let minutes = meeting.minutes.as_ref().map(|(date, page)| Record {
        at: afternoon(*date, 14, 0),
        url: Some(page.clone()),
        ..fed(
            format!("fed:minutes:{date}"),
            "minutes",
            Importance::Medium,
            minutes_of(&meeting.days),
        )
    });
    conference.into_iter().chain(minutes).collect()
}

#[derive(Deserialize)]
struct Dates {
    events: Vec<Value>,
}

#[derive(Deserialize)]
struct Row {
    /// `2026-12`
    month: String,
    /// `30`, or `5, 12, 19` for what comes back.
    days: String,
    /// `2:00 p.m.`, or nothing.
    #[serde(default)]
    time: String,
    title: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    location: String,
    #[serde(rename = "type")]
    kind: String,
}

/// What of it is an event here, on each of its days.
fn dated(row: Row) -> Vec<Record> {
    // HTML inside of HTML.
    let plain = |html: &str| text::plain(&text::decoded(html));
    let title = plain(&row.title);
    let about = plain(&row.description);
    let fed = |topic, importance, title| fed(String::from(topic), topic, importance, title);
    let record = match (row.kind.as_str(), title.as_str()) {
        // The decisions come from the other page, which has them for a year.
        ("FOMC", "FOMC Minutes") => {
            let meeting = about.strip_prefix("Meeting of ");
            let title = meeting.map_or("Fed minutes".into(), minutes_of);
            fed("minutes", Importance::Medium, title)
        }
        ("FOMC", "FOMC Press Conference") => fed(
            "press-conference",
            Importance::Medium,
            "Fed press conference".into(),
        ),
        ("Beige", _) => fed("other", Importance::Low, "Fed Beige Book".into()),
        ("Speeches" | "Testimony", _) => {
            let place = plain(&row.location);
            let detail = [about, place].into_iter().filter(|text| !text.is_empty());
            let detail = detail.collect::<Vec<_>>().join(". ");
            let id = format!("speech:{:016x}", fingerprint(&[&title, &detail]));
            Record {
                detail: (!detail.is_empty()).then_some(detail),
                ..Record::new(id, ID, Kind::Speech, title)
            }
        }
        _ => return Vec::new(),
    };
    let days = row.days.split(',').filter_map(|day| {
        let day = format!("{}-{:0>2}", row.month, day.trim());
        let date: NaiveDate = day.parse().ok()?;
        let clock = time::clock(&row.time);
        let at = match clock {
            Some(clock) => time::new_york(date, clock),
            None => time::midnight(date),
        };
        let name = &record.id;
        Some(Record {
            id: format!("fed:{name}:{day}"),
            at: Some(at?),
            precision: clock.map_or(Precision::Day, |_| Precision::Minute),
            url: Some(CALENDAR_PAGE.into()),
            ..record.clone()
        })
    });
    days.collect()
}

/// The same for the same words, in every version of this program.
fn fingerprint(words: &[&str]) -> u64 {
    // FNV-1a
    let bytes = words.iter().flat_map(|word| word.bytes().chain([0]));
    bytes.fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const PAGE: &str = include_str!("../../../tests/fixtures/events/fed_meetings.htm");

    #[test]
    fn a_decision_comes_on_the_last_day_and_unscheduled_ones_are_no_meetings() {
        let days = meetings(PAGE).unwrap();
        let days = days.iter().map(|meeting| meeting.last_day.to_string());
        let days: Vec<_> = days.collect();
        assert_eq!(
            days,
            [
                // "Apr/May", 30-1
                "2024-05-01",
                "2024-06-12",
                "2025-09-17",
                "2026-01-28",
                "2026-12-09",
                "2027-01-27",
                "2027-03-17"
            ]
        );
    }

    #[test]
    fn what_followed_a_meeting_is_known_from_its_links() {
        let meetings = meetings(PAGE).unwrap();
        let events: Vec<_> = meetings.iter().flat_map(followed).collect();
        let find = |id: &str| events.iter().find(|event| event.id == id).unwrap();
        let minutes = find("fed:minutes:2026-02-18");
        assert_eq!(minutes.title, "Fed minutes, meeting of January 27-28");
        // 14:00 in New York, and 14:30 for the conference.
        assert_eq!(minutes.at, Some(1_771_441_200_000));
        assert_eq!(
            minutes.url.as_deref(),
            Some("https://www.federalreserve.gov/monetarypolicy/fomcminutes20260128.htm")
        );
        let conference = find("fed:press-conference:2026-01-28");
        assert_eq!(conference.at, Some(1_769_628_600_000));
        let titles: Vec<_> = events.iter().map(|event| &*event.title).collect();
        assert!(titles.contains(&"Fed minutes, meeting of Apr 30 - May 1"));
        // Of December's meeting they are not out, and 2027 is ahead.
        let last = &meetings[4..];
        assert_eq!(last.iter().flat_map(followed).count(), 1);
    }

    #[test]
    fn a_meeting_is_sure_once_the_one_before_it_is_over() {
        let decisions = decisions(&meetings(PAGE).unwrap(), 1_798_345_000_000);
        let tentative = decisions.iter().filter(|decision| decision.tentative);
        let ids: Vec<_> = tentative.map(|decision| &*decision.id).collect();
        assert_eq!(ids, ["fed:decision:2027-03"]);
    }

    #[test]
    fn speeches_have_their_place_and_leftovers_are_no_events() {
        let page = include_str!("../../../tests/fixtures/events/fed_calendar.json");
        let page: Dates = serde_json::from_str(page.trim_start_matches('\u{feff}')).unwrap();
        let rows = page.events.into_iter();
        let rows = rows.filter_map(|row| serde_json::from_value(row).ok());
        let events: Vec<_> = rows.flat_map(dated).collect();
        let speech = events.iter().find(|event| event.kind == Kind::Speech);
        let speech = speech.unwrap();
        let title = "Panel Discussion - Vice Chair for Supervision Michelle W. Bowman";
        assert_eq!(speech.title, title);
        assert!(speech
            .detail
            .as_ref()
            .unwrap()
            .contains("Little Rock, Ark."));
        // 11:00 in New York.
        assert_eq!(speech.at, Some(1_797_609_600_000));
        // Minutes, a press conference, two appearances, and the Beige Book.
        assert_eq!(events.len(), 5);
    }
}
