//! The Treasury's account at the Fed, from its Daily Treasury Statement.
//!
//! https://fiscaldata.treasury.gov/datasets/daily-treasury-statement/operating-cash-balance
//!
//! A work of the US government, free to use. The statement changed twice, and
//! each time the account got another name; since April 2022 its closing balance
//! stands in the column of the opening one, in a row of its own.

use async_trait::async_trait;
use serde::Deserialize;

use super::newyorkfed::day;
use crate::series::{
    Context, Deps, Loaded, Points, Provider, Rate, Refresh, SeriesError, SeriesInfo, Shape, Source,
    Step, Unit,
};

const ACCOUNT: &str = "us.treasury-account";
const CLOSING_ROW: &str = "Treasury General Account (TGA) Closing Balance";
/// Its names before October 2021 and since April 2022, and the one between. A
/// list that holds that one too finds nothing for it: its brackets end the list.
const ACCOUNTS: [&str; 2] = [
    "account_type:in:(Federal Reserve Account,Treasury General Account (TGA) Closing Balance)",
    "account_type:eq:Treasury General Account (TGA)",
];
/// The API's most in a page: 40 years of business days.
const PAGE: &str = "10000";

pub struct FiscalData {
    base: reqwest::Url,
}

impl FiscalData {
    pub fn new(deps: &Deps) -> Result<Self, SeriesError> {
        Ok(Self {
            base: deps.base_url(
                "FISCALDATA_BASE_URL",
                "https://api.fiscaldata.treasury.gov/services/api/fiscal_service",
            )?,
        })
    }

    async fn rows(&self, accounts: &str, ctx: &Context) -> Result<Vec<Row>, SeriesError> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .expect("the base URL was checked")
            .pop_if_empty()
            .extend(["v1", "accounting", "dts", "operating_cash_balance"]);
        url.query_pairs_mut()
            .append_pair(
                "fields",
                "record_date,account_type,open_today_bal,close_today_bal",
            )
            .append_pair("filter", accounts)
            // The newest first, so that a full page would lose the oldest.
            .append_pair("sort", "-record_date")
            .append_pair("page[size]", PAGE);
        let statement: Statement = ctx.json(url).await?;
        Ok(statement.data)
    }
}

#[derive(Deserialize)]
struct Statement {
    data: Vec<Row>,
}

/// Balances are text in millions; a missing one is the text `null`.
#[derive(Deserialize)]
struct Row {
    record_date: String,
    account_type: String,
    open_today_bal: Option<String>,
    close_today_bal: Option<String>,
}

impl Row {
    fn closing_usd(&self) -> Option<f64> {
        let balance = match self.account_type == CLOSING_ROW {
            true => &self.open_today_bal,
            false => &self.close_today_bal,
        };
        let millions: f64 = balance.as_deref()?.parse().ok()?;
        Some(millions * 1e6)
    }
}

#[async_trait]
impl Provider for FiscalData {
    fn source(&self) -> Source {
        Source {
            id: "fiscaldata",
            name: "US Treasury Fiscal Data",
            url: "https://fiscaldata.treasury.gov",
            credit: "Data: US Treasury Fiscal Data",
            rate: Rate::PerMinute(10),
        }
    }

    fn series(&self) -> Vec<SeriesInfo> {
        vec![SeriesInfo {
            note: Some(
                "What the Treasury has in its account at the Fed at the end of the day. Published \
                 the next business day."
                    .into(),
            ),
            ..SeriesInfo::of_market(
                ACCOUNT,
                "US Treasury account at the Fed",
                "US macro",
                Unit::Usd,
            )
        }]
    }

    fn refresh(&self, _: &str) -> Refresh {
        Refresh::daily(std::time::Duration::from_secs(3600))
    }

    async fn load(&self, _: &str, ctx: &Context) -> Result<Loaded, SeriesError> {
        let [now, between] = ACCOUNTS;
        let (now, between) = tokio::try_join!(self.rows(now, ctx), self.rows(between, ctx))?;
        let rows = now.iter().chain(&between);
        let history = rows.filter_map(|row| Some((day(&row.record_date)?, row.closing_usd()?)));
        let points = Points {
            partial: false,
            ..Points::new(Step::Day, Shape::Level, history)
        };
        Ok(Loaded::one(ACCOUNT, points))
    }
}
