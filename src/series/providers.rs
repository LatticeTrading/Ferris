//! The list of sources. A new one is a file here, its `mod` line, and a line
//! in [`all`].

use super::{Deps, Provider, SeriesError};

mod cftc;
mod defillama;
mod derived;
mod fear_greed;
mod federalreserve;
mod fiscaldata;
mod hyperliquid;
mod mempool;
mod newyorkfed;
mod recorder;
mod sec_treasuries;
mod treasury;

/// Their order is the order of the app's list.
pub(super) fn all(deps: &Deps) -> Result<Vec<Box<dyn Provider>>, SeriesError> {
    Ok(vec![
        Box::new(fear_greed::FearGreed::new(deps)),
        Box::new(defillama::DefiLlama::new(deps)),
        Box::new(hyperliquid::Hyperliquid::new(deps)),
        Box::new(recorder::Recorded::new(deps)),
        Box::new(mempool::Mempool::new(deps)),
        Box::new(treasury::Treasury::new(deps)?),
        Box::new(newyorkfed::NewYorkFed::new(deps)?),
        Box::new(fiscaldata::FiscalData::new(deps)?),
        Box::new(federalreserve::FederalReserve::new(deps)?),
        Box::new(derived::Derived),
        Box::new(cftc::Cftc::new(deps)?),
        Box::new(sec_treasuries::SecTreasuries::new(deps)?),
    ])
}
