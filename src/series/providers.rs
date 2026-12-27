//! The list of sources. A new one is a file here, its `mod` line, and a line
//! in [`all`].

use super::{Deps, Provider, SeriesError};

mod defillama;
mod fear_greed;
mod hyperliquid;
mod treasury;

/// Their order is the order of the app's list.
pub(super) fn all(deps: &Deps) -> Result<Vec<Box<dyn Provider>>, SeriesError> {
    Ok(vec![
        Box::new(fear_greed::FearGreed::new(deps)),
        Box::new(defillama::DefiLlama::new(deps)),
        Box::new(hyperliquid::Hyperliquid::new(deps)),
        Box::new(treasury::Treasury::new(deps)?),
    ])
}
