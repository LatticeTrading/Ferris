//! What is traded on all DEXs and launchpads, and what launchpads earn.
//!
//! `/overview/dexs` and `/overview/fees` with their daily breakdown are 23 and
//! 35 MB: a figure per protocol and day. They are taken apart without building
//! them. A row marked `doublecounted` repeats what another row has.

use std::{collections::HashMap, fmt};

use serde::{
    de::{DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor},
    Deserialize, Deserializer,
};

use crate::{
    defillama::{DefiLlamaService, Host},
    proxy_cache::now_ms,
    recorder::DAY,
    series::{Loaded, Part, Points, SeriesError, SeriesInfo, Shape, Step, Unit},
};

const GROUP: &str = "DEXs and launchpads";
const MOST_PARTS: usize = 20;
/// A day is not complete while protocols are missing that had more than this
/// part of the day before.
const MAY_LACK: f64 = 0.01;

struct Kind {
    id: &'static str,
    name: &'static str,
    section: &'static str,
    /// DefiLlama's.
    category: &'static str,
    page: &'static str,
}

const KINDS: [Kind; 3] = [
    Kind {
        id: "dex.volume",
        name: "DEX volume",
        section: "dexs",
        category: "Dexs",
        page: "https://defillama.com/dexs",
    },
    Kind {
        id: "launchpad.volume",
        name: "Launchpad volume",
        section: "dexs",
        category: "Launchpad",
        page: "https://defillama.com/dexs",
    },
    Kind {
        id: "launchpad.fees",
        name: "Launchpad fees",
        section: "fees",
        category: "Launchpad",
        page: "https://defillama.com/fees",
    },
];

pub(super) fn series() -> Vec<SeriesInfo> {
    let rows = KINDS.iter().map(|kind| SeriesInfo {
        shape: Shape::Flow,
        dataset: format!("activity/{}", kind.section),
        note: Some(
            match kind.category {
                "Launchpad" => "Until a coin moves on to an exchange.",
                _ => "Spot. What two protocols both report counts once.",
            }
            .into(),
        ),
        ..SeriesInfo::of_market(kind.id, kind.name, GROUP, Unit::Usd)
    });
    rows.collect()
}

#[derive(Deserialize)]
struct Listed {
    protocols: Vec<Protocol>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Protocol {
    name: String,
    display_name: Option<String>,
    category: Option<String>,
    doublecounted: Option<bool>,
}

/// The protocols that count: their names, and for each the place of its kind
/// among those of the section.
struct Counted {
    names: Vec<String>,
    kinds: Vec<usize>,
    places: HashMap<String, usize>,
}

impl Counted {
    fn of(listed: Listed, kinds: &[&Kind]) -> Self {
        let mut counted = Self {
            names: Vec::new(),
            kinds: Vec::new(),
            places: HashMap::new(),
        };
        for protocol in listed.protocols {
            let category = protocol.category.as_deref();
            let kind = kinds
                .iter()
                .position(|kind| Some(kind.category) == category);
            let Some(kind) = kind.filter(|_| protocol.doublecounted != Some(true)) else {
                continue;
            };
            // The breakdown has the name that is shown.
            let name = protocol.display_name.unwrap_or(protocol.name);
            counted.places.insert(name.clone(), counted.names.len());
            counted.names.push(name);
            counted.kinds.push(kind);
        }
        counted
    }
}

/// When it began, ms, and the dollars of each protocol by its place.
type Day = (i64, Vec<(usize, f64)>);

/// Reads the breakdown out of an overview, and of it only the protocols in
/// `places`.
struct Breakdown<'a>(&'a HashMap<String, usize>);

impl<'de> DeserializeSeed<'de> for Breakdown<'_> {
    type Value = Vec<Day>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Vec<Day>, D::Error> {
        deserializer.deserialize_map(self)
    }
}

impl<'de> Visitor<'de> for Breakdown<'_> {
    type Value = Vec<Day>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an overview")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Vec<Day>, A::Error> {
        let mut days = Vec::new();
        while let Some(member) = map.next_key::<String>()? {
            match member.as_str() {
                "totalDataChartBreakdown" => days = map.next_value_seed(Days(self.0))?,
                _ => drop(map.next_value::<IgnoredAny>()?),
            }
        }
        Ok(days)
    }
}

struct Days<'a>(&'a HashMap<String, usize>);

impl<'de> DeserializeSeed<'de> for Days<'_> {
    type Value = Vec<Day>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Vec<Day>, D::Error> {
        deserializer.deserialize_seq(self)
    }
}

impl<'de> Visitor<'de> for Days<'_> {
    type Value = Vec<Day>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a list of days")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut list: A) -> Result<Vec<Day>, A::Error> {
        let mut days = Vec::new();
        while let Some(day) = list.next_element_seed(OneDay(self.0))? {
            days.push(day);
        }
        Ok(days)
    }
}

/// `[seconds, {name: dollars}]`.
struct OneDay<'a>(&'a HashMap<String, usize>);

impl<'de> DeserializeSeed<'de> for OneDay<'_> {
    type Value = Day;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Day, D::Error> {
        deserializer.deserialize_seq(self)
    }
}

impl<'de> Visitor<'de> for OneDay<'_> {
    type Value = Day;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a time and dollars by protocol")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut day: A) -> Result<Day, A::Error> {
        let missing = |at| serde::de::Error::invalid_length(at, &"a time and its dollars");
        let seconds: f64 = day.next_element()?.ok_or_else(|| missing(0))?;
        let dollars = day.next_element_seed(Dollars(self.0))?;
        let dollars = dollars.ok_or_else(|| missing(1))?;
        Ok(((seconds * 1000.0) as i64, dollars))
    }
}

struct Dollars<'a>(&'a HashMap<String, usize>);

impl<'de> DeserializeSeed<'de> for Dollars<'_> {
    type Value = Vec<(usize, f64)>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_map(self)
    }
}

impl<'de> Visitor<'de> for Dollars<'_> {
    type Value = Vec<(usize, f64)>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("dollars by protocol")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut dollars = Vec::new();
        while let Some(place) = map.next_key_seed(Place(self.0))? {
            match place {
                Some(place) => {
                    if let Some(usd) = map.next_value::<Option<f64>>()? {
                        dollars.push((place, usd));
                    }
                }
                None => drop(map.next_value::<IgnoredAny>()?),
            }
        }
        Ok(dollars)
    }
}

/// A name's place, without keeping the name: there are seven million of them.
struct Place<'a>(&'a HashMap<String, usize>);

impl<'de> DeserializeSeed<'de> for Place<'_> {
    type Value = Option<usize>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl Visitor<'_> for Place<'_> {
    type Value = Option<usize>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a protocol's name")
    }

    fn visit_str<E>(self, name: &str) -> Result<Option<usize>, E> {
        Ok(self.0.get(name).copied())
    }
}

/// One kind's days, oldest first, up to the last that is complete. Protocols
/// report at different hours: pump.fun is most of all launchpad volume and can
/// be a day behind the others.
fn complete(days: &[Day], kinds: &[usize], kind: usize, today: i64) -> Vec<Day> {
    let of_kind = |day: &Day| -> Day {
        let its = day.1.iter().filter(|(place, _)| kinds[*place] == kind);
        (day.0, its.copied().collect())
    };
    let mut days: Vec<Day> = days
        .iter()
        .filter(|day| day.0 < today)
        .map(of_kind)
        .filter(|day| !day.1.is_empty())
        .collect();
    days.sort_by_key(|day| day.0);
    while let [.., before, last] = &days[..] {
        let has = |place| last.1.iter().any(|(other, _)| *other == place);
        let all: f64 = before.1.iter().map(|(_, usd)| usd).sum();
        let lacking = before.1.iter().filter(|(place, _)| !has(*place));
        let lacking: f64 = lacking.map(|(_, usd)| usd).sum();
        if lacking <= all * MAY_LACK {
            break;
        }
        days.pop();
    }
    days
}

fn project(
    body: &[u8],
    kinds: &[&Kind],
    today: i64,
) -> serde_json::Result<HashMap<String, Points>> {
    // The protocols come last, so the body is gone through twice.
    let counted = Counted::of(serde_json::from_slice(body)?, kinds);
    let breakdown = Breakdown(&counted.places);
    let days = breakdown.deserialize(&mut serde_json::Deserializer::from_slice(body))?;
    let series = kinds.iter().enumerate().map(|(at, kind)| {
        let days = complete(&days, &counted.kinds, at, today);
        let parts = days.last().map(|day| {
            let mut parts = day.1.clone();
            parts.retain(|(_, usd)| *usd > 0.0);
            parts.sort_by(|a, b| b.1.total_cmp(&a.1));
            let parts = parts.into_iter().take(MOST_PARTS);
            let named = parts.map(|(place, value)| Part {
                name: counted.names[place].clone(),
                value,
            });
            named.collect()
        });
        let sums = days.iter().map(|(time, protocols)| {
            let sum: f64 = protocols.iter().map(|(_, usd)| usd).sum();
            (*time, sum)
        });
        let points = Points {
            parts: parts.unwrap_or_default(),
            url: Some(kind.page.into()),
            ..Points::new(Step::Day, Shape::Flow, sums)
        };
        (kind.id.to_string(), points)
    });
    Ok(series.collect())
}

pub(super) async fn load(
    defillama: &DefiLlamaService,
    section: &str,
) -> Result<Loaded, SeriesError> {
    let kinds: Vec<&Kind> = KINDS
        .iter()
        .filter(|kind| kind.section == section)
        .collect();
    let today = now_ms() as i64 / DAY * DAY;
    let series = defillama
        .read_with(
            Host::Api,
            &["overview", section],
            &[("excludeTotalDataChart", "true")],
            move |body| project(body, &kinds, today),
        )
        .await?;
    Ok(Loaded {
        series,
        ..Loaded::default()
    })
}
