//! The list of sources. A new one is a file here, its `mod` line, and a line
//! in [`all`].

use super::{Deps, Provider, SeriesError};

mod defillama;
mod fear_greed;
mod hacker_news;
mod mempool;
mod recorder;
mod treasury;
mod wikimedia;

/// Their order is the order of the app's list.
pub(super) fn all(deps: &Deps) -> Result<Vec<Box<dyn Provider>>, SeriesError> {
    Ok(vec![
        Box::new(fear_greed::FearGreed::new(deps)),
        Box::new(defillama::DefiLlama::new(deps)),
        Box::new(wikimedia::Wikimedia::new(deps)?),
        Box::new(hacker_news::HackerNews::new(deps)?),
        Box::new(recorder::Recorded::new(deps)),
        Box::new(mempool::Mempool::new(deps)),
        Box::new(treasury::Treasury::new(deps)?),
    ])
}
