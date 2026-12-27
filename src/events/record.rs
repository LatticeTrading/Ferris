//! One event, in the words of `GET /v1/events`.

use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Upgrade,
    Vote,
    /// An issuer made or destroyed a large amount.
    Stablecoin,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Importance {
    Low,
    Medium,
    High,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Precision {
    Minute,
    /// `at` is 00:00 UTC of the date, which is all that is known.
    Day,
}

/// What a source says of one event. When Ferris first had it, and when it
/// changed, is not the source's to say. Times are milliseconds since the epoch.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Record {
    /// Made from the source's own id, so the same event read again, however it
    /// changed, keeps it.
    pub id: String,
    /// The id of its [`super::sources::Source`].
    pub source: &'static str,
    pub kind: Kind,
    pub importance: Importance,
    pub title: String,
    pub detail: Option<String>,
    pub at: Option<u64>,
    pub until: Option<u64>,
    pub precision: Precision,
    /// The date may still move.
    pub tentative: bool,
    pub published_at: Option<u64>,
    /// Coins, by the names of [`crate::coins`].
    pub assets: Vec<String>,
    pub url: Option<String>,
    /// Only of [`Kind::Stablecoin`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub amount_usd: Option<f64>,
}
