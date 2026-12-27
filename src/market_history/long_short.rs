//! `longShortAccounts`, `longShortTopAccounts`, `longShortTopPositions`: the
//! share that is long, in percent.

use super::offer::{about, Offer};
use crate::models::HistoryMetric;

pub(super) fn offer(metric: HistoryMetric, exchange: &str) -> Result<Offer, String> {
    Err(match (exchange, metric) {
        ("binance", _) | ("bybit", HistoryMetric::LongShortAccounts) => format!(
            "Ferris has no long/short ratios of {} yet",
            about(exchange).0
        ),
        ("bybit", _) => "Bybit publishes the ratio of all accounts only".into(),
        _ => format!("{} publishes no long/short ratio", about(exchange).0),
    })
}
