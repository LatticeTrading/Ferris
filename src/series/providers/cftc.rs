//! Who holds CME's bitcoin and ether futures, from the CFTC's weekly report
//! Traders in Financial Futures.
//!
//! https://publicreporting.cftc.gov/d/gpe5-46if (futures only)
//!
//! One request has a contract's whole past, 0.2 MB. A work of the US
//! government; the CFTC asks for no key, and not to overuse the service.

use std::collections::HashMap;

use async_trait::async_trait;
use serde::Deserialize;

use super::newyorkfed::day;
use crate::series::{
    Context, Deps, Fact, Loaded, Point, Points, Provider, Rate, Refresh, SeriesError, SeriesInfo,
    Shape, Source, Step, Unit,
};

/// A standard contract. The micro futures and those of other exchanges are
/// reports of their own.
struct Contract {
    /// Its key in [`crate::coins`], which is also the dataset.
    coin: &'static str,
    name: &'static str,
    code: &'static str,
    coins: f64,
}

const CONTRACTS: [Contract; 2] = [
    Contract {
        coin: "BTC",
        name: "Bitcoin",
        code: "133741",
        coins: 5.0,
    },
    Contract {
        coin: "ETH",
        name: "Ether",
        code: "146021",
        coins: 50.0,
    },
];

const OPEN_INTEREST: &str = "cme-open-interest";
/// A trader group: its measure, its name, who is in it, and its three columns.
type Group = (&'static str, &'static str, &'static str, [&'static str; 3]);
const GROUPS: [Group; 3] = [
    (
        "cme-leveraged-net",
        "leveraged funds",
        "Hedge funds and others that trade with borrowed money.",
        [
            "lev_money_positions_long",
            "lev_money_positions_short",
            "lev_money_positions_spread",
        ],
    ),
    (
        "cme-asset-manager-net",
        "asset managers",
        "Pension funds, insurers, mutual funds and other institutions.",
        [
            "asset_mgr_positions_long",
            "asset_mgr_positions_short",
            "asset_mgr_positions_spread",
        ],
    ),
    (
        "cme-dealer-net",
        "dealers",
        "Banks and others that sell the product and hedge it.",
        [
            "dealer_positions_long_all",
            "dealer_positions_short_all",
            "dealer_positions_spread_all",
        ],
    ),
];
const DATE: &str = "report_date_as_yyyy_mm_dd";
const ALL: &str = "open_interest_all";
/// More weeks than there will be: the service sends 1,000 unless asked.
const LIMIT: &str = "5000";

/// Every value of the source is text.
#[derive(Deserialize)]
struct Report(HashMap<String, String>);

impl Report {
    fn time(&self) -> Option<i64> {
        // `2026-12-21T00:00:00.000`
        day(self.0.get(DATE)?.get(..10)?)
    }

    fn contracts(&self, column: &str) -> Option<f64> {
        self.0.get(column)?.trim().parse().ok()
    }
}

pub struct Cftc {
    base: reqwest::Url,
}

impl Cftc {
    pub fn new(deps: &Deps) -> Result<Self, SeriesError> {
        Ok(Self {
            base: deps.base_url("CFTC_BASE_URL", "https://publicreporting.cftc.gov")?,
        })
    }
}

/// `-21,185 BTC`.
fn amount(coins: f64, coin: &str) -> String {
    let digits = format!("{:.0}", coins.abs());
    let mut text = String::from(if coins < 0.0 { "-" } else { "" });
    for (at, digit) in digits.chars().enumerate() {
        if at > 0 && (digits.len() - at) % 3 == 0 {
            text.push(',');
        }
        text.push(digit);
    }
    format!("{text} {coin}")
}

#[async_trait]
impl Provider for Cftc {
    fn source(&self) -> Source {
        Source {
            id: "cftc",
            name: "CFTC",
            url: "https://www.cftc.gov/MarketReports/CommitmentsofTraders/index.htm",
            credit: "Data: CFTC Commitments of Traders",
            rate: Rate::PerMinute(10),
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        let mut series = Vec::new();
        for Contract {
            coin, name, coins, ..
        } in &CONTRACTS
        {
            let info = |measure: &str, name: String, baseline, says: &str| SeriesInfo {
                dataset: (*coin).into(),
                key: measure.into(),
                step: Step::Week,
                baseline,
                note: Some(format!(
                    "{says} Each point has the date of its report, which comes out about three \
                     days later. Standard contracts of {coins} {coin} only, without the micro \
                     futures."
                )),
                ..SeriesInfo::of_asset(coin, measure, name, "Positioning", Unit::Coins)
            };
            series.extend(GROUPS.iter().map(|(measure, group, who, _)| {
                info(
                    measure,
                    format!("{name}, CME {group}, net"),
                    Some(0.0),
                    &format!("Long less short positions. {who}"),
                )
            }));
            series.push(info(
                OPEN_INTEREST,
                format!("{name}, CME open interest"),
                None,
                "All open futures contracts.",
            ));
        }
        series
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::WEEKLY
    }

    async fn load(&self, dataset: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        let contract = CONTRACTS
            .iter()
            .find(|contract| contract.coin == dataset)
            .ok_or_else(|| SeriesError::NotFound(dataset.into()))?;
        let mut columns = vec![DATE, ALL];
        columns.extend(GROUPS.iter().flat_map(|group| group.3));
        let mut url = self.base.clone();
        url.path_segments_mut()
            .expect("the base URL was checked")
            .pop_if_empty()
            .extend(["resource", "gpe5-46if.json"]);
        url.query_pairs_mut()
            .append_pair("cftc_contract_market_code", contract.code)
            .append_pair("$select", &columns.join(","))
            .append_pair("$order", DATE)
            .append_pair("$limit", LIMIT);
        let reports: Vec<Report> = ctx.json(url).await?;

        let history = |value: &dyn Fn(&Report) -> Option<f64>| -> Points {
            let points = reports
                .iter()
                .filter_map(|report| Some((report.time()?, value(report)? * contract.coins)));
            Points::new(Step::Week, Shape::Level, points.collect::<Vec<Point>>())
        };
        let mut series = HashMap::from([(
            OPEN_INTEREST.to_string(),
            history(&|report| report.contracts(ALL)),
        )]);
        let latest = reports.iter().max_by_key(|report| report.time());
        for (measure, _, _, [long, short, spread]) in GROUPS {
            let points =
                history(&|report| Some(report.contracts(long)? - report.contracts(short)?));
            let facts = [("Long", long), ("Short", short), ("Spread", spread)];
            let facts = facts.into_iter().filter_map(|(label, column)| {
                let coins = latest?.contracts(column)? * contract.coins;
                Some(Fact {
                    label: label.into(),
                    value: amount(coins, contract.coin),
                })
            });
            let points = Points {
                facts: facts.collect(),
                ..points
            };
            series.insert(measure.to_string(), points);
        }
        Ok(Loaded {
            series,
            ..Loaded::default()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::amount;

    #[test]
    fn amounts_are_grouped_by_thousands() {
        assert_eq!(amount(0.0, "BTC"), "0 BTC");
        assert_eq!(amount(-450.0, "BTC"), "-450 BTC");
        assert_eq!(amount(1_091_450.0, "ETH"), "1,091,450 ETH");
    }
}
