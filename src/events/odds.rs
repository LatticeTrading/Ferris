//! What people pay for the Fed's next decision on Hyperliquid's outcome
//! markets ([`crate::hyperliquid::outcomes`]), as odds of its three results.
//!
//! There is a market for the next meeting only. It says the direction and not
//! by how much. Its volume is not shown: in four samples one wallet was in
//! every trade.

use std::time::Duration;

use serde::Serialize;

use super::record::Record;
use crate::hyperliquid::{
    info::InfoError,
    outcomes::{Kind, Market as Question, OutcomesService},
};

/// Costs about 14 of the address's 1,200 weight a minute.
pub(super) const EVERY: Duration = Duration::from_secs(120);
/// As Hyperliquid names it. It may have markets on other central banks too.
const FED: &str = "Federal Open Market Committee";
/// Older odds are none.
const MAX_AGE: u64 = 10 * 60_000;

/// Shares of one, which add up to it.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Odds {
    increase: f64,
    hold: f64,
    decrease: f64,
    source: &'static str,
    fetched_at: u64,
}

/// The odds of the decision due at `at`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Market {
    at: u64,
    odds: Odds,
}

impl Market {
    /// `None` for one that is not on the Fed, or has no price on each result.
    fn new(question: &Question, fetched_at: u64) -> Option<Self> {
        let [increase, hold, decrease] = &question.outcomes[..] else {
            return None;
        };
        let mids = [increase.mid?, hold.mid?, decrease.mid?];
        let sum: f64 = mids.iter().sum();
        let is_feds = question.institution.as_deref() == Some(FED);
        if question.kind != Kind::Decision || !is_feds || sum <= 0.0 {
            return None;
        }
        let [increase, hold, decrease] = mids.map(|mid| mid / sum);
        Some(Self {
            at: question.expires_at?.try_into().ok()?,
            odds: Odds {
                increase,
                hold,
                decrease,
                source: "Hyperliquid",
                fetched_at,
            },
        })
    }

    /// For the event they are about.
    pub fn of(&self, record: &Record, now: u64) -> Option<Odds> {
        let is_it = record.topic.as_deref() == Some("decision") && record.at == Some(self.at);
        let is_recent = now.saturating_sub(self.odds.fetched_at) <= MAX_AGE;
        (is_it && is_recent && now < self.at).then_some(self.odds)
    }
}

/// The markets on the Fed's decisions. They are read as if a viewer asked:
/// viewers of `/v1/outcomes` share the answer, and would share a refusal.
pub(super) async fn read(outcomes: &OutcomesService) -> Result<Vec<Market>, InfoError> {
    let markets = outcomes.markets().await?;
    let questions = markets.data.list.iter();
    let priced = questions.filter_map(|question| Market::new(question, markets.fetched_at));
    Ok(priced.collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        events::record::{Kind as EventKind, Record},
        hyperliquid::outcomes::{Group, Outcome},
    };

    const NOW: u64 = 1_798_345_000_000;
    const DUE: u64 = 1_801_076_400_000;

    fn question(mids: [Option<f64>; 3]) -> Question {
        let outcomes = mids.map(|mid| Outcome {
            id: "1".into(),
            name: "x".into(),
            probability: None,
            mid,
            change24h: None,
            volume24h: None,
            shares: None,
        });
        Question {
            id: "q816".into(),
            group: Group::Rates,
            kind: Kind::Decision,
            institution: Some(FED.into()),
            title: "x".into(),
            asset: None,
            perp: None,
            level: None,
            low: None,
            high: None,
            implied_price: None,
            expires_at: Some(DUE as i64),
            outcomes: outcomes.into(),
        }
    }

    fn event(topic: &'static str, at: u64) -> Record {
        Record {
            topic: Some(topic.into()),
            at: Some(at),
            ..Record::new("fed".into(), "federal-reserve", EventKind::Fed, "x".into())
        }
    }

    #[test]
    fn odds_are_of_one_decision_and_recent() {
        let market = Market::new(&question([Some(0.88), Some(0.1), Some(0.02)]), NOW).unwrap();
        let decision = event("decision", DUE);
        let odds = market.of(&decision, NOW + MAX_AGE).unwrap();
        assert!((odds.increase - 0.88).abs() < 1e-9);
        assert_eq!(market.of(&decision, NOW + MAX_AGE + 1), None);
        assert_eq!(market.of(&event("press-conference", DUE), NOW), None);
        assert_eq!(market.of(&event("decision", DUE + 1), NOW), None);
    }

    #[test]
    fn a_result_without_a_price_leaves_no_odds() {
        assert_eq!(
            Market::new(&question([Some(0.9), None, Some(0.1)]), NOW),
            None
        );
        assert_eq!(Market::new(&question([Some(0.0); 3]), NOW), None);
        let other = Question {
            kind: Kind::Bucket,
            ..question([Some(0.3); 3])
        };
        assert_eq!(Market::new(&other, NOW), None);
        // The European Central Bank's, which may come first.
        let other = Question {
            institution: Some("Governing Council".into()),
            ..question([Some(0.3); 3])
        };
        assert_eq!(Market::new(&other, NOW), None);
    }
}
