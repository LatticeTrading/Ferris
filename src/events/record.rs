//! One event, in the words of `GET /v1/events`.

use std::borrow::Cow;

use serde::{Deserialize, Serialize};

/// The words a source is written with, or what the database had of them.
pub type Word = Cow<'static, str>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    /// Economic figures being published.
    Release,
    /// The Fed's decisions, minutes and press conferences.
    Fed,
    /// One of the Fed's speaks.
    Speech,
    /// A press release of the Fed's or the SEC's.
    Regulator,
    /// What an exchange announces.
    Notice,
    /// An exchange stopped trading, or trades again.
    Status,
    /// A coin can no longer be moved to or from an exchange, or can again.
    Transfer,
    /// A network's upgrade.
    Upgrade,
    /// A vote on a protocol.
    Vote,
    /// An issuer made or destroyed a large amount.
    Stablecoin,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Importance {
    Low,
    Medium,
    High,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Precision {
    Minute,
    /// `at` is 00:00 UTC of the date, which is all that is known.
    Day,
}

/// What a source says of one event. When Ferris first had it, and when it
/// changed, is not the source's to say. Times are milliseconds since the epoch.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Record {
    /// Made from the source's own id, so the same event read again, however it
    /// changed, keeps it.
    pub id: String,
    /// The id of its [`super::sources::Source`].
    pub source: Word,
    pub kind: Kind,
    /// `cpi`, `decision`, `delisting`: the contract lists them.
    pub topic: Option<Word>,
    pub importance: Importance,
    pub title: String,
    pub detail: Option<String>,
    pub at: Option<u64>,
    pub until: Option<u64>,
    pub precision: Precision,
    /// The date may still move.
    pub tentative: bool,
    pub published_at: Option<u64>,
    /// Ferris's id of the exchange it is about.
    pub exchange: Option<Word>,
    /// Coins, by the names of [`crate::coins`].
    pub assets: Vec<String>,
    pub url: Option<String>,
    /// Only of [`Kind::Stablecoin`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub amount_usd: Option<f64>,
}

impl Record {
    /// One of low importance without a time, to change with
    /// `Record { at, ..Record::new(…) }`.
    pub fn new(id: String, source: &'static str, kind: Kind, title: String) -> Self {
        Self {
            id,
            source: source.into(),
            kind,
            topic: None,
            importance: Importance::Low,
            title,
            detail: None,
            at: None,
            until: None,
            precision: Precision::Minute,
            tentative: false,
            published_at: None,
            exchange: None,
            assets: Vec::new(),
            url: None,
            amount_usd: None,
        }
    }

    /// The time it is listed by.
    pub fn time(&self) -> Option<u64> {
        self.at.or(self.published_at)
    }
}

/// One figure of a release.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Figure {
    pub name: Word,
    /// `percent` or `thousand`.
    pub unit: Word,
    /// As it was read when it came out.
    pub actual: Option<f64>,
    pub previous: Option<f64>,
    /// The source says something else today, or it was first read long after it
    /// came out.
    pub revised: bool,
}
