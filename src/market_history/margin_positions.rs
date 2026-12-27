//! `marginPositions`: longs and shorts open on margin, in the base.

use super::offer::{about, Offer};

pub(super) fn offer(exchange: &str) -> Result<Offer, String> {
    Err(match exchange {
        "bitfinex" => "Ferris has no margin positions of Bitfinex yet".into(),
        _ => format!("{} publishes no margin positions", about(exchange).0),
    })
}
