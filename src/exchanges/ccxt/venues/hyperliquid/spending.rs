//! Counts what stock CCXT asks of Hyperliquid in the process's [`budget`]. Every
//! call goes through `Provider`, which begins an entry before it and ends it with
//! the result. None is refused here: a viewer waits for it, or background work has
//! asked before.

use std::sync::atomic::{AtomicU32, Ordering};

use ccxt::{types::Market, value::get_value_k, Value};

use crate::hyperliquid::budget::{budget, weight, Spent};

/// Requests stock can make for one call, by `type`.
const KINDS: [&str; 4] = [
    "l2Book",
    "candleSnapshot",
    "recentTrades",
    "spotMetaAndAssetCtxs",
];

pub(in crate::exchanges::ccxt) struct Call {
    kind: &'static str,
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
                (*KINDS.iter().find(known)?, None)
            }
            _ => return None,
        };
        let rows = rows.and_then(|rows| usize::try_from(rows).ok());
        let spent = budget().ccxt(kind, weight(kind, rows.unwrap_or(0)));
        Some(Self { kind, spent })
    }

    pub fn end(self, result: &ccxt::Result<Value>) {
        match result {
            Ok(Value::Arr(rows)) => self.spent.correct(weight(self.kind, rows.len())),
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
