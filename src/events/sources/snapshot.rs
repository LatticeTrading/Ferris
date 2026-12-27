//! Votes on protocols, from Snapshot (<https://snapshot.box>), where holders of
//! a token vote without a transaction. API: <https://docs.snapshot.box/tools/api>
//! (GraphQL at `https://hub.snapshot.org/graphql`, no key, 100 requests a
//! minute).
//!
//! A vote here often only takes the temperature: the binding one may follow on
//! chain. Anyone can open a space under any name, so [`SPACES`] is kept by hand.

use std::time::Duration;

use async_trait::async_trait;
use reqwest::Url;
use serde::Deserialize;
use serde_json::{json, Value};

use super::{base_url, client, endpoint, fetch, Reach, Reader, Source, SourceError};
use crate::events::record::{Importance, Kind, Precision, Record};

const SOURCE: Source = Source {
    id: "snapshot",
    part: "",
    name: "Snapshot",
    url: SITE,
    every: Duration::from_secs(600),
    reach: Reach::Ahead,
};
const SITE: &str = "https://snapshot.box";
const DEFAULT_BASE_URL: &str = "https://hub.snapshot.org";

/// Space and coin. All answered on 27 December 2026, each marked `verified`.
/// Not listed: Shiba Inu's (`shiba-swap.eth`), which is not verified.
const SPACES: [(&str, &str); 21] = [
    ("aavedao.eth", "AAVE"),
    ("apecoin.eth", "APE"),
    ("arbitrumfoundation.eth", "ARB"),
    ("bnbchain-dao.eth", "BNB"),
    ("comp-vote.eth", "COMP"),
    ("cow.eth", "COW"),
    ("curve.eth", "CRV"),
    ("dydxgov.eth", "DYDX"),
    ("ens.eth", "ENS"),
    ("ethenagovernance.eth", "ENA"),
    ("etherfi-dao.eth", "ETHFI"),
    ("gmx.eth", "GMX"),
    ("lido-snapshot.eth", "LDO"),
    ("morpho.eth", "MORPHO"),
    ("opcollective.eth", "OP"),
    ("safe.eth", "SAFE"),
    ("starknet.eth", "STRK"),
    ("stgdao.eth", "STG"),
    ("sushigov.eth", "SUSHI"),
    ("uniswapgovernance.eth", "UNI"),
    ("worldlibertyfinancial.com", "WLFI"),
];

/// The 100 newest, open and closed: `where` has no filter for several states.
/// On 27 December 2026 they reached four months back.
const QUERY: &str = "query ($spaces: [String]) {
  proposals(first: 100, where: {space_in: $spaces, flagged: false}, orderBy: \"created\", orderDirection: desc) {
    id title created start end space { id }
  }
}";

pub struct Snapshot {
    client: reqwest::Client,
    url: Url,
}

/// A failed query answers without `data`.
#[derive(Deserialize)]
struct Reply {
    data: Option<Data>,
}

#[derive(Deserialize)]
struct Data {
    proposals: Vec<Value>,
}

/// Times are Unix seconds.
#[derive(Deserialize)]
struct Proposal {
    id: String,
    title: String,
    created: u64,
    start: u64,
    end: u64,
    space: Space,
}

#[derive(Deserialize)]
struct Space {
    id: String,
}

impl Snapshot {
    pub fn from_env() -> Result<Self, SourceError> {
        Self::new(&base_url("SNAPSHOT_BASE_URL", DEFAULT_BASE_URL))
    }

    pub fn new(base_url: &str) -> Result<Self, SourceError> {
        Ok(Self {
            client: client(SOURCE.id)?,
            url: endpoint(base_url, &["graphql"])?,
        })
    }
}

#[async_trait]
impl Reader for Snapshot {
    fn source(&self) -> Source {
        SOURCE
    }

    /// The newest votes, closed ones included. An older one that is missing
    /// was only pushed out by newer ones.
    async fn read(&self) -> Result<Vec<Record>, SourceError> {
        let spaces = SPACES.map(|(space, _)| space);
        let body = json!({ "query": QUERY, "variables": { "spaces": spaces } });
        let reply: Reply = fetch(self.client.post(self.url.clone()).json(&body)).await?;
        let proposals = reply.data.map(|data| data.proposals).unwrap_or_default();
        let records: Vec<_> = proposals
            .into_iter()
            .filter_map(|proposal| record(serde_json::from_value(proposal).ok()?))
            .collect();
        if records.is_empty() {
            return Err(SourceError::Data("no votes".into()));
        }
        Ok(records)
    }
}

fn record(proposal: Proposal) -> Option<Record> {
    let space = proposal.space.id;
    let (_, coin) = SPACES.iter().find(|(id, _)| *id == space)?;
    let title = proposal.title.trim();
    if title.is_empty() {
        return None;
    }
    Some(Record {
        id: format!("{}:{}", SOURCE.id, proposal.id),
        source: SOURCE.id.into(),
        topic: None,
        exchange: None,
        kind: Kind::Vote,
        importance: Importance::Low,
        title: title.to_string(),
        detail: None,
        at: Some(proposal.start * 1000),
        until: Some(proposal.end * 1000),
        precision: Precision::Minute,
        tentative: false,
        published_at: Some(proposal.created * 1000),
        assets: vec![coin.to_string()],
        url: Some(format!("{SITE}/#/s:{space}/proposal/{}", proposal.id)),
        amount_usd: None,
    })
}
