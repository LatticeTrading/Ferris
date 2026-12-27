//! Counts what stock CCXT asks of Hyperliquid in the process's [`budget`]. Every
//! call goes through `Provider`, which begins an entry before it and ends it with
//! the result. None is refused here: a viewer waits for it, or background work has
//! asked before.

use std::sync::atomic::{AtomicU32, Ordering};

use ccxt::{types::Market, value::get_value_k, Value};
use parking_lot::Mutex;

use crate::hyperliquid::budget::{budget, weight, Spent};

/// The requests Ferris makes by their `type`.
const KINDS: [&str; 3] = ["recentTrades", "perpCategories", "spotMetaAndAssetCtxs"];

/// Weight of a request for candles or trades without its rows: what stock takes
/// from its rate limiter for one, of the 1,200 it refills a minute.
pub(super) const BASE: u32 = 20;

/// Beyond [`BASE`], a request takes what its rows cost from the limiter. That has
/// to happen before the reply says how many there are, so it takes the most, and
/// a later request is let off what was too much.
struct Rows {
    /// Weight taken too much; below 0, too little.
    ahead: i64,
}

impl Rows {
    /// So much is remembered: a request of 5,000 candles that brought none.
    const MOST_AHEAD: i64 = 84;

    const fn new() -> Self {
        Self { ahead: 0 }
    }

    /// What a request that costs `most` at most takes beyond [`BASE`].
    fn take(&mut self, most: u32) -> u32 {
        let rows = i64::from(most.saturating_sub(BASE));
        let let_off = self.ahead.min(rows);
        self.ahead -= let_off;
        (rows - let_off) as u32
    }

    fn settle(&mut self, most: u32, real: u32) {
        let ahead = self.ahead + i64::from(most) - i64::from(real);
        self.ahead = ahead.min(Self::MOST_AHEAD);
    }
}

static ROWS: Mutex<Rows> = Mutex::new(Rows::new());

pub(in crate::exchanges::ccxt) struct Call {
    kind: &'static str,
    /// The weight it was counted with.
    most: u32,
    spent: Spent,
}

impl Call {
    /// `None` for a method that sends nothing.
    pub fn begin(method: &str, args: &[Value]) -> Option<Self> {
        // What it asks for at most, until the reply shows how much there was.
        let (kind, rows) = match method {
            "fetch_ohlcv" => ("candleSnapshot", args.get(3).and_then(Value::as_i64)),
            "fetch_order_book" => ("l2Book", None),
            "public_post_info" => {
                let kind = get_value_k(args.first()?, "type");
                let known = |known: &&&str| kind.as_str() == Some(**known);
                (KINDS.iter().find(known).copied().unwrap_or("other"), None)
            }
            _ => return None,
        };
        let rows = rows.and_then(|rows| usize::try_from(rows).ok());
        let most = weight(kind, rows.unwrap_or(0));
        let spent = budget().ccxt(kind, most);
        Some(Self { kind, most, spent })
    }

    /// What it has to take from the rate limiter beside what stock takes.
    pub fn for_rows(&self) -> u32 {
        match self.kind {
            "candleSnapshot" | "recentTrades" => ROWS.lock().take(self.most),
            _ => 0,
        }
    }

    pub fn end(self, result: &ccxt::Result<Value>) {
        match result {
            Ok(Value::Arr(rows)) => {
                let real = weight(self.kind, rows.len());
                self.spent.correct(real);
                ROWS.lock().settle(self.most, real);
            }
            Ok(_) => {}
            Err(error) => report(error),
        }
    }
}

/// Builder exchanges the last catalog load asked for. Until there was one, the
/// ten there were on 2026-12-27.
static BUILDER_EXCHANGES: AtomicU32 = AtomicU32::new(10);

/// A catalog load: `spotMeta`, `perpDexs`, `spotMetaAndAssetCtxs`, and
/// `metaAndAssetCtxs` for the main exchange and each builder exchange, one after
/// the other. They are counted together when the load starts.
pub(in crate::exchanges::ccxt) struct Load {
    contexts: Spent,
}

impl Load {
    pub fn begin() -> Self {
        let budget = budget();
        for kind in ["spotMeta", "perpDexs", "spotMetaAndAssetCtxs"] {
            drop(budget.viewer(kind, weight(kind, 0)));
        }
        let kind = "metaAndAssetCtxs";
        let requests = 1 + BUILDER_EXCHANGES.load(Ordering::Relaxed);
        Self {
            contexts: budget.viewer_requests(kind, weight(kind, 0), requests),
        }
    }

    pub fn end(self, result: &ccxt::Result<Vec<Market>>) {
        match result {
            Ok(markets) => {
                let mut builders: Vec<_> = markets
                    .iter()
                    .map(|market| get_value_k(&get_value_k(&market.raw, "info"), "dex"))
                    .filter_map(|dex| dex.as_str().map(str::to_string))
                    .filter(|dex| !dex.is_empty())
                    .collect();
                builders.sort_unstable();
                builders.dedup();
                let builders = builders.len() as u32;
                BUILDER_EXCHANGES.store(builders, Ordering::Relaxed);
                self.contexts.correct_requests(1 + builders);
            }
            Err(error) => report(error),
        }
    }
}

fn report(error: &ccxt::ExchangeError) {
    if error.is("RateLimitExceeded") || error.is("DDoSProtection") {
        budget().rate_limited();
    }
}

#[cfg(test)]
mod tests;
