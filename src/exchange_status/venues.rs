//! The exchanges that publish their state, and what their words mean.
//!
//! Aster and Extended publish none, and Phoenix only one of each market. Their
//! names are not here, so the route says that nothing is reported.
//! `aster.statuspage.io` and `apex.statuspage.io` belong to other companies:
//! never guess an address.

use serde::Deserialize;
use serde_json::Value;

use super::{
    transfers::Moved,
    watch::{Change, State},
    Http,
};
use crate::events::{
    record::{Importance, Kind, Record},
    sources::SourceError,
};

/// Of a message.
const MOST_MESSAGE: usize = 200;

pub(super) struct Venue {
    /// Ferris's id.
    pub id: &'static str,
    /// Its id among the sources of events.
    pub source: &'static str,
    pub name: &'static str,
    pub url: &'static str,
    /// Its status for people.
    page: &'static str,
    pub has_transfers: bool,
}

const fn venue(
    id: &'static str,
    name: &'static str,
    url: &'static str,
    page: &'static str,
) -> Venue {
    Venue {
        id,
        source: id,
        name,
        url,
        page,
        has_transfers: false,
    }
}

const fn with_transfers(venue: Venue) -> Venue {
    Venue {
        has_transfers: true,
        ..venue
    }
}

pub(super) static VENUES: [Venue; 10] = [
    venue(
        "binance",
        "Binance",
        "https://www.binance.com",
        "https://www.binance.com",
    ),
    venue(
        "bybit",
        "Bybit",
        "https://www.bybit.com",
        "https://www.bybit.com",
    ),
    venue(
        "hyperliquid",
        "Hyperliquid",
        "https://app.hyperliquid.xyz",
        "https://hyperliquid.statuspage.io",
    ),
    with_transfers(venue(
        "kucoin",
        "KuCoin",
        "https://www.kucoin.com",
        "https://www.kucoin.com",
    )),
    with_transfers(venue(
        "bitfinex",
        "Bitfinex",
        "https://www.bitfinex.com",
        "https://bitfinex.statuspage.io",
    )),
    Venue {
        source: "lighter",
        ..venue(
            "lighterxyz",
            "Lighter",
            "https://lighter.xyz",
            "https://status.lighter.xyz",
        )
    },
    with_transfers(venue(
        "apex",
        "Apex",
        "https://omni.apex.exchange",
        "https://apexomni.statuspage.io",
    )),
    with_transfers(venue(
        "nado",
        "Nado",
        "https://www.nado.xyz",
        "https://nado-xyz.betteruptime.com",
    )),
    venue(
        "txflow",
        "TxFlow",
        "https://txflow.com",
        "https://txflow.statuspage.io",
    ),
    venue(
        "variational",
        "Variational",
        "https://variational.io",
        "https://status.variational.io",
    ),
];

/// What an exchange says of itself.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Reading {
    pub state: State,
    /// Why it is not normal, in the exchange's words where it has some.
    pub message: Option<String>,
}

impl Reading {
    /// A message without the state's reason is none.
    fn new(state: State, message: Option<String>) -> Self {
        let message = message.map(|message| {
            let words: Vec<_> = message.split_whitespace().collect();
            words.join(" ").chars().take(MOST_MESSAGE).collect()
        });
        Self {
            state,
            message: message.filter(|message: &String| !message.is_empty()),
        }
    }
}

fn unknown(word: impl std::fmt::Display) -> SourceError {
    SourceError::Data(format!("a state it did not have before: {word}"))
}

impl Venue {
    pub async fn read(&self, http: &Http, now: u64) -> Result<Reading, SourceError> {
        match self.id {
            "binance" => binance(http).await,
            "bybit" => bybit(http, now).await,
            "kucoin" => kucoin(http).await,
            "bitfinex" => bitfinex(http).await,
            "nado" => nado(http).await,
            "lighterxyz" | "variational" => better_stack(http, self.page, now).await,
            _ => statuspage(http, self.page).await,
        }
    }

    pub fn changed(&self, change: Change) -> Record {
        let name = self.name;
        let (word, importance, title) = match change.state {
            State::Normal => (
                "normal",
                Importance::Medium,
                format!("{name} works normally again"),
            ),
            State::Limited => (
                "limited",
                Importance::Medium,
                format!("{name} works only in part"),
            ),
            State::Maintenance | State::Unknown => (
                "maintenance",
                Importance::High,
                format!("{name} is not available"),
            ),
        };
        Record {
            topic: Some(word.into()),
            importance,
            detail: change.message,
            at: Some(change.at),
            exchange: Some(self.id.into()),
            url: Some(self.page.into()),
            ..Record::new(
                format!("{}:status:{}", self.source, change.at),
                self.source,
                Kind::Status,
                title,
            )
        }
    }

    /// Coins that changed together on one network are one event.
    pub fn moved(
        &self,
        changes: Vec<Moved>,
        traded: &std::collections::BTreeSet<String>,
        now: u64,
    ) -> Vec<Record> {
        let changes = changes.into_iter().filter_map(|mut change| {
            change.coins.retain(|coin| traded.contains(coin));
            (!change.coins.is_empty()).then_some(change)
        });
        changes
            .map(|change| {
                let what = match (change.deposit, change.withdraw) {
                    (true, false) => "deposits",
                    (false, true) => "withdrawals",
                    _ => "deposits and withdrawals",
                };
                let (verb, topic, importance) = match change.resumed {
                    true => ("resumed", "resumed", Importance::Low),
                    false => ("stopped", "halted", Importance::Medium),
                };
                let (shown, rest) = change.coins.split_at(change.coins.len().min(3));
                let mut names = shown.join(", ");
                if !rest.is_empty() {
                    names.push_str(&format!(" and {} more", rest.len()));
                }
                let (name, network) = (self.name, &change.network);
                let assets = change
                    .coins
                    .iter()
                    .map(|coin| crate::coins::of(self.id, "", coin, None).coin);
                Record {
                    topic: Some(topic.into()),
                    importance,
                    detail: (!rest.is_empty()).then(|| change.coins.join(", ")),
                    at: Some(now),
                    exchange: Some(self.id.into()),
                    assets: assets.collect(),
                    url: Some(self.url.into()),
                    ..Record::new(
                        format!("{}:transfer:{now}:{topic}:{what}:{network}", self.source),
                        self.source,
                        Kind::Transfer,
                        format!("{name} {verb} {what} of {names} on {network}"),
                    )
                }
            })
            .collect()
    }
}

async fn binance(http: &Http) -> Result<Reading, SourceError> {
    #[derive(Deserialize)]
    struct Reply {
        status: i64,
        msg: Option<String>,
    }
    let reply: Reply = http
        .get("https://api.binance.com/sapi/v1/system/status")
        .await?;
    match reply.status {
        0 => Ok(Reading::new(State::Normal, None)),
        1 => Ok(Reading::new(State::Maintenance, reply.msg)),
        other => Err(unknown(other)),
    }
}

/// Lists what is planned too, so an entry counts only while it goes on.
async fn bybit(http: &Http, now: u64) -> Result<Reading, SourceError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Reply {
        ret_code: i64,
        result: List,
    }
    #[derive(Deserialize)]
    struct List {
        list: Vec<Item>,
    }
    #[derive(Deserialize)]
    struct Item {
        title: String,
        /// `scheduled`, `ongoing`, `completed`, `canceled`
        state: String,
        begin: Value,
        end: Value,
        /// 1 production, 2 its demo
        #[serde(default)]
        env: Value,
    }
    let time = |value: &Value| {
        let text = value.as_str().and_then(|text| text.parse().ok());
        value.as_u64().or(text).filter(|time| *time > 0)
    };
    let reply: Reply = http.get("https://api.bybit.com/v5/system/status").await?;
    if reply.ret_code != 0 {
        return Err(SourceError::Data(format!("retCode {}", reply.ret_code)));
    }
    let going_on = reply.result.list.into_iter().find(|item| {
        let is_over = matches!(item.state.as_str(), "completed" | "canceled");
        let has_begun = time(&item.begin).is_some_and(|begin| begin <= now);
        let has_ended = time(&item.end).is_some_and(|end| end <= now);
        let is_demo = item.env.to_string().trim_matches('"') == "2";
        !is_demo && !is_over && (item.state == "ongoing" || (has_begun && !has_ended))
    });
    Ok(match going_on {
        Some(item) => Reading::new(State::Maintenance, Some(item.title)),
        None => Reading::new(State::Normal, None),
    })
}

/// Spot and futures say it apart. The worse of the two counts.
async fn kucoin(http: &Http) -> Result<Reading, SourceError> {
    #[derive(Deserialize)]
    struct Reply {
        code: String,
        data: Status,
    }
    #[derive(Deserialize)]
    struct Status {
        status: String,
        msg: Option<String>,
    }
    let read = async |host: &str| {
        let url = format!("https://{host}/api/v1/status");
        let reply: Reply = http.get(&url).await?;
        if reply.code != "200000" {
            return Err(SourceError::Data(format!("code {}", reply.code)));
        }
        let (state, word) = match reply.data.status.as_str() {
            "open" => return Ok((State::Normal, None)),
            "cancelonly" => (State::Limited, "cancel only"),
            "close" => (State::Maintenance, "closed"),
            other => return Err(unknown(other)),
        };
        let said = reply.data.msg.filter(|msg| !msg.trim().is_empty());
        Ok((state, Some(said.unwrap_or(word.into()))))
    };
    let (spot, futures) = tokio::try_join!(read("api.kucoin.com"), read("api-futures.kucoin.com"))?;
    let has = |state| spot.0 == state || futures.0 == state;
    let state = [State::Maintenance, State::Limited]
        .into_iter()
        .find(|state| has(*state))
        .unwrap_or(State::Normal);
    let parts = [("Spot", spot.1), ("Futures", futures.1)];
    let parts = parts.map(|(name, said)| said.map(|said| format!("{name}: {said}")));
    let message = parts.into_iter().flatten().collect::<Vec<_>>().join(". ");
    Ok(Reading::new(state, Some(message)))
}

async fn bitfinex(http: &Http) -> Result<Reading, SourceError> {
    let reply: Vec<i64> = http
        .get("https://api-pub.bitfinex.com/v2/platform/status")
        .await?;
    match reply[..] {
        [1] => Ok(Reading::new(State::Normal, None)),
        [0] => Ok(Reading::new(State::Maintenance, Some("Maintenance".into()))),
        _ => Err(unknown(format!("{reply:?}"))),
    }
}

async fn nado(http: &Http) -> Result<Reading, SourceError> {
    #[derive(Deserialize)]
    struct Reply {
        status: String,
        data: String,
    }
    let reply: Reply = http
        .get("https://gateway.prod.nado.xyz/v1/query?type=status")
        .await?;
    if reply.status != "success" {
        return Err(SourceError::Data(format!("status {}", reply.status)));
    }
    Ok(match reply.data.as_str() {
        "active" => Reading::new(State::Normal, None),
        // Its sequencer has many words for not running.
        other => Reading::new(State::Maintenance, Some(other.replace('_', " "))),
    })
}

/// Pages by Atlassian. <https://hyperliquid.statuspage.io/api/v2>
async fn statuspage(http: &Http, page: &str) -> Result<Reading, SourceError> {
    #[derive(Deserialize)]
    struct Summary {
        status: Status,
        #[serde(default)]
        incidents: Vec<Entry>,
        #[serde(default)]
        scheduled_maintenances: Vec<Entry>,
    }
    #[derive(Deserialize)]
    struct Status {
        indicator: String,
        description: String,
    }
    #[derive(Deserialize)]
    struct Entry {
        name: String,
        status: String,
    }
    let summary: Summary = http.get(&format!("{page}/api/v2/summary.json")).await?;
    let state = match summary.status.indicator.as_str() {
        "none" => return Ok(Reading::new(State::Normal, None)),
        "minor" | "major" => State::Limited,
        "critical" | "maintenance" => State::Maintenance,
        other => return Err(unknown(other)),
    };
    let mut incidents = summary.incidents.into_iter();
    let incident = incidents.find(|entry| !matches!(&*entry.status, "resolved" | "postmortem"));
    let mut planned = summary.scheduled_maintenances.into_iter();
    let planned = planned.find(|entry| matches!(&*entry.status, "in_progress" | "verifying"));
    let entry = incident.or(planned).map(|entry| entry.name);
    let message = entry.unwrap_or(summary.status.description);
    Ok(Reading::new(state, Some(message)))
}

/// Pages by Better Stack. <https://status.lighter.xyz/index.json>
async fn better_stack(http: &Http, page: &str, now: u64) -> Result<Reading, SourceError> {
    #[derive(Deserialize)]
    struct Reply {
        data: Page,
        #[serde(default)]
        included: Vec<Part>,
    }
    #[derive(Deserialize)]
    struct Page {
        attributes: Attributes,
    }
    #[derive(Deserialize)]
    struct Attributes {
        aggregate_state: String,
    }
    #[derive(Deserialize)]
    struct Part {
        #[serde(rename = "type")]
        kind: String,
        #[serde(default)]
        attributes: Value,
    }
    let reply: Reply = http.get(&format!("{page}/index.json")).await?;
    let word = reply.data.attributes.aggregate_state;
    let state = match word.as_str() {
        "operational" => return Ok(Reading::new(State::Normal, None)),
        "degraded" => State::Limited,
        "maintenance" | "downtime" => State::Maintenance,
        _ => return Err(unknown(word)),
    };
    let of = |kind: &'static str| {
        let parts = reply.included.iter();
        let parts = parts.filter(move |part| part.kind == kind);
        parts.map(|part| &part.attributes)
    };
    let time = |value: &Value| {
        let time = chrono::DateTime::parse_from_rfc3339(value.as_str()?).ok()?;
        u64::try_from(time.timestamp_millis()).ok()
    };
    let report = of("status_report").find(|report| {
        report["aggregate_state"] != "resolved"
            && time(&report["starts_at"]).is_none_or(|start| start <= now)
            && time(&report["ends_at"]).is_none_or(|end| end > now)
    });
    let title = report.and_then(|report| report["title"].as_str());
    // Variational announces work during which everything goes on.
    let mut resources = of("status_page_resource").peekable();
    let all_work =
        resources.peek().is_some() && resources.all(|resource| resource["status"] == "operational");
    let state = match word == "maintenance" && all_work {
        true => State::Normal,
        false => state,
    };
    Ok(Reading::new(state, Some(title.unwrap_or(&word).into())))
}
