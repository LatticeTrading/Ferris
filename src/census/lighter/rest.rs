//! What the census asks Lighter's REST for, one request after the other: missed
//! trades, the list of markets, the 30-day profits, and accounts.

use std::{collections::HashMap, time::Duration};

use tokio::time::Instant;

use super::{
    book::Print,
    wire::{self, Accounts, Markets, Ranking, Trades},
    Lighter,
};
use crate::{
    census::{now, Handle, Stop},
    recorder::DAY,
};

const LIST_EVERY: Duration = Duration::from_secs(6 * 3_600);
/// After a failure of what is asked for rarely.
const RETRY: Duration = Duration::from_secs(300);
/// Of 100 addresses each.
const RANKING_PAGES: usize = 20;
const RANKING_PAGE: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Job {
    /// Trades after this one.
    Trades(i64),
    Markets,
    /// A page of the profits.
    Profits(usize),
    Account(i64),
}

/// What is under way over more than one request.
struct Plan {
    markets_due: Instant,
    profits_from: Instant,
    /// The pages read so far.
    profits: Vec<HashMap<String, f64>>,
}

impl Lighter {
    pub(super) async fn ask(&self, census: &Handle, mut stop: Stop) {
        let now = Instant::now();
        let mut plan = Plan {
            markets_due: now,
            profits_from: now,
            profits: Vec::new(),
        };
        loop {
            let turn = async {
                match self.job(&plan) {
                    Some(job) => {
                        self.pace.background().await;
                        self.limit.background().await;
                        self.work(job, &mut plan, census).await;
                    }
                    None => tokio::time::sleep(self.config.look_every).await,
                }
            };
            tokio::select! {
                () = stop.stopped() => return,
                () = turn => {}
            }
        }
    }

    fn job(&self, plan: &Plan) -> Option<Job> {
        let clock = Instant::now();
        let book = self.book.lock();
        if let Some(after) = book.next_page() {
            return Some(Job::Trades(after));
        }
        if clock >= plan.markets_due {
            return Some(Job::Markets);
        }
        if now() - book.profits_at >= DAY && clock >= plan.profits_from {
            return Some(Job::Profits(plan.profits.len()));
        }
        book.next_account(now()).map(Job::Account)
    }

    async fn work(&self, job: Job, plan: &mut Plan, census: &Handle) {
        let done = match job {
            Job::Trades(after) => self.trades(after, census).await,
            Job::Markets => {
                let done = self.markets().await;
                plan.markets_due = Instant::now() + if done.is_ok() { LIST_EVERY } else { RETRY };
                done
            }
            Job::Profits(page) => {
                let done = self.profits(page, &mut plan.profits).await;
                if done.is_err() {
                    plan.profits_from = Instant::now() + RETRY;
                }
                done
            }
            Job::Account(account) => self.account(account).await,
        };
        if let Err(error) = done {
            tracing::warn!(?job, error = %format!("{error:#}"), "Lighter did not answer the census");
        }
    }

    async fn get(&self, path: &str) -> anyhow::Result<String> {
        let url = format!("{}/api/v1/{path}", self.config.rest_url);
        let answer = self
            .http
            .get(url)
            .timeout(Duration::from_secs(20))
            .send()
            .await?;
        let status = answer.status();
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            let after = answer.headers().get(reqwest::header::RETRY_AFTER);
            let after = after.and_then(|it| it.to_str().ok()?.parse().ok());
            let wait = self.limit.refused(after.map(Duration::from_secs));
            anyhow::bail!("refused for its rate; the next request goes in {wait:?}");
        }
        self.limit.answered();
        anyhow::ensure!(status.is_success(), "HTTP {status}");
        Ok(answer.text().await?)
    }

    async fn trades(&self, after: i64, census: &Handle) -> anyhow::Result<()> {
        let path = format!("trades?sort_by=trade_id&sort_dir=asc&limit=100&from={after}");
        let answer = self.get(&path).await;
        let answer = answer.and_then(|text| {
            let raw: Trades = serde_json::from_str(&text)?;
            let mut book = self.book.lock();
            let prints = wire::prints(&mut book, &raw.trades.unwrap_or_default());
            // Its ids follow each other, or the answer is to another question.
            let ids = prints.iter().map(|print| print.trade.id);
            let fits = ids.zip(after + 1..).all(|(id, next)| id == next);
            anyhow::ensure!(fits, "trades that do not follow {after}");
            Ok(prints)
        });
        let prints: &[Print] = answer.as_deref().unwrap_or_default();
        let changes = self.book.lock().page(after, prints);
        for change in changes {
            census.trade(change);
        }
        answer.map(drop)
    }

    async fn markets(&self) -> anyhow::Result<()> {
        let text = self.get("orderBookDetails").await?;
        let list: Markets = serde_json::from_str(&text)?;
        let markets = list.order_book_details.iter();
        let markets: Vec<_> = markets
            .map(|it| {
                (
                    it.market_id,
                    it.supported_size_decimals,
                    it.status == "active",
                )
            })
            .collect();
        anyhow::ensure!(!markets.is_empty(), "an empty list of markets");
        self.book.lock().list(&markets);
        Ok(())
    }

    /// By account value, not by profit: that finds the holders of large
    /// positions, whether they won or lost.
    async fn profits(
        &self,
        page: usize,
        pages: &mut Vec<HashMap<String, f64>>,
    ) -> anyhow::Result<()> {
        let offset = page * RANKING_PAGE;
        let path = format!(
            "pnlLeaderboard?time_window=30d&sort_by=account_value&sort_dir=desc\
             &limit={RANKING_PAGE}&offset={offset}"
        );
        let text = self.get(&path).await?;
        let ranking: Ranking = serde_json::from_str(&text)?;
        let is_last = ranking.entries.len() < RANKING_PAGE || page + 1 == RANKING_PAGES;
        let entries = ranking.entries.into_iter();
        pages.push(
            entries
                .map(|it| (it.l1_address.to_lowercase(), it.pnl))
                .collect(),
        );
        if is_last {
            let all: HashMap<_, _> = pages.drain(..).flatten().collect();
            anyhow::ensure!(!all.is_empty(), "an empty ranking");
            self.book.lock().profits(all, now());
        }
        Ok(())
    }

    async fn account(&self, account: i64) -> anyhow::Result<()> {
        let (head, at) = {
            let mut book = self.book.lock();
            book.asked(account, now());
            (book.head(), now())
        };
        let path = format!("account?by=index&value={account}&active_only=true");
        let text = self.get(&path).await?;
        let answer: Accounts = serde_json::from_str(&text)?;
        let found = answer.accounts.iter().find(|it| it.index == account);
        let found = found.ok_or_else(|| anyhow::anyhow!("another account"))?;
        let mut book = self.book.lock();
        let positions = wire::positions(&mut book, found.positions.iter());
        match book.is_live(account) {
            true => book.refresh(account, &positions),
            false => book.reading(account, head, at, true, &positions),
        }
        book.owner(
            account,
            found.l1_address.to_string(),
            found.name.to_string(),
            found.total_asset_value.parse().ok(),
        );
        Ok(())
    }
}
