//! The list of sources. A new one is a file here, its `mod` line, and a line
//! in [`all`].

use super::{Deps, Provider, SeriesError};

mod breadth;
mod cftc;
mod coinbase;
mod coingecko;
mod coinmetrics;
mod defillama;
mod derived;
mod ethbeat;
mod explore21;
mod fear_greed;
mod federalreserve;
mod fiscaldata;
mod hacker_news;
mod hyperliquid;
mod korea;
mod mempool;
mod newyorkfed;
mod past;
mod recorder;
mod sec_treasuries;
mod treasury;
mod wikimedia;

/// Their order is the order of the app's list.
pub(super) fn all(deps: &Deps) -> Result<Vec<Box<dyn Provider>>, SeriesError> {
    Ok(vec![
        Box::new(fear_greed::FearGreed::new(deps)),
        Box::new(defillama::DefiLlama::new(deps)),
        Box::new(coingecko::CoinGecko::new(deps)?),
        Box::new(wikimedia::Wikimedia::new(deps)?),
        Box::new(hacker_news::HackerNews::new(deps)?),
        Box::new(ethbeat::Ethbeat::new(deps)?),
        Box::new(coinmetrics::CoinMetrics::new(deps)?),
        Box::new(coinbase::Coinbase::new(deps)?),
        Box::new(korea::Korea::new(deps)?),
        Box::new(explore21::Explore21::new(deps)?),
        Box::new(recorder::Recorded::new(deps)),
        Box::new(breadth::Breadth::new(deps)),
        Box::new(mempool::Mempool::new(deps)),
        Box::new(hyperliquid::Hyperliquid::new(deps)),
        Box::new(treasury::Treasury::new(deps)?),
        Box::new(newyorkfed::NewYorkFed::new(deps)?),
        Box::new(fiscaldata::FiscalData::new(deps)?),
        Box::new(federalreserve::FederalReserve::new(deps)?),
        Box::new(derived::Derived),
        Box::new(cftc::Cftc::new(deps)?),
        Box::new(sec_treasuries::SecTreasuries::new(deps)?),
    ])
}
