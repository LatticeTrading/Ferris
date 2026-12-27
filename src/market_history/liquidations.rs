//! `liquidations`: what was closed by force in each bucket, in the quote.

use super::offer::{about, Offer};

pub(super) fn offer(exchange: &str) -> Result<Offer, String> {
    let name = about(exchange).0;
    Err(match exchange {
        "binance" | "bybit" | "bitfinex" | "nado" | "lighterxyz" => {
            format!("Ferris has no liquidation history of {name} yet")
        }
        _ => format!("{name} publishes no liquidations of all its users"),
    })
}
