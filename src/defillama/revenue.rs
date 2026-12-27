//! What Hyperliquid earned, for `GET /v1/hyperliquid/network`:
//! `/summary/fees/hyperliquid?dataType=dailyRevenue`, one figure per UTC day.

use super::*;

const DAY_MS: u64 = 86_400_000;
const MONTH_DAYS: u64 = 30;

/// Of the last full UTC day, which starts at `day` (ms), and of the 30 days
/// that end with it. US dollars.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Revenue {
    source: &'static str,
    day: u64,
    day_usd: f64,
    /// `None` when DefiLlama lacks one of the days.
    days_30_usd: Option<f64>,
}

#[derive(Deserialize)]
struct UpstreamSummary {
    #[serde(default, rename = "totalDataChart")]
    days: Vec<(UpstreamAmount, UpstreamAmount)>,
}

fn project(summary: UpstreamSummary) -> Result<Revenue, DefiLlamaError> {
    let days = summary.days.into_iter();
    let mut days: Vec<(u64, f64)> = days
        .filter_map(|(day, usd)| Some((seconds_to_ms(day.0?)?, usd.0?)))
        .collect();
    days.sort_by_key(|(day, _)| *day);
    days.dedup_by_key(|(day, _)| *day);
    // Still running: it has a point from its first hour on, at first of 0.
    days.pop();
    let Some(&(day, day_usd)) = days.last() else {
        return Err(empty("the revenue"));
    };
    let from = day.saturating_sub((MONTH_DAYS - 1) * DAY_MS);
    let month = &days[days.partition_point(|(day, _)| *day < from)..];
    let is_whole = month.len() as u64 == MONTH_DAYS;
    Ok(Revenue {
        source: SOURCE,
        day,
        day_usd,
        days_30_usd: is_whole.then(|| month.iter().map(|(_, usd)| usd).sum()),
    })
}

impl DefiLlamaService {
    pub(crate) async fn hyperliquid_revenue(&self) -> Result<Snapshot<Revenue>, DefiLlamaError> {
        self.ensure_on()?;
        self.part(
            &self.inner.hyperliquid_revenue,
            self.inner.config.protocol_ttl,
            "revenue of Hyperliquid",
            (
                Host::Api,
                &["summary", "fees", "hyperliquid"],
                &[
                    ("dataType", "dailyRevenue"),
                    ("excludeTotalDataChartBreakdown", "true"),
                ],
            ),
            project,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn revenue(days: Vec<(u64, f64)>) -> Result<Revenue, DefiLlamaError> {
        let days: Vec<_> = days.iter().map(|(day, usd)| (day * 86_400, usd)).collect();
        project(serde_json::from_value(json!({"totalDataChart": days})).unwrap())
    }

    #[test]
    fn the_running_day_is_left_out_and_a_month_needs_all_its_days() {
        let mut days: Vec<_> = (100..=140).map(|day| (day, day as f64)).collect();
        let whole = revenue(days.clone()).unwrap();
        assert_eq!((whole.day, whole.day_usd), (139 * DAY_MS, 139.0));
        let month: u64 = (110..=139).sum();
        assert_eq!(whole.days_30_usd, Some(month as f64));

        days.retain(|(day, _)| *day != 120);
        let gap = revenue(days).unwrap();
        assert_eq!((gap.day_usd, gap.days_30_usd), (139.0, None));

        // Only the running day: nothing to show.
        assert!(revenue(vec![(100, 1.0)]).is_err());
    }
}
