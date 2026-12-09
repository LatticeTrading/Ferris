//! Liquidations channel and forced-trade marker coverage.
//!
//! `extended` drives the public `/v1/ws` and REST contract against a loopback
//! venue fixture. The Binance and Bybit stock watchers are covered against a
//! loopback peer in `src/exchanges/ccxt/venue/tests/liquidations.rs` (their
//! websocket URLs are not configurable from outside the crate). `live` and
//! `stock_probe` are opt-in and talk to the real venues.

#[path = "liquidations/extended.rs"]
mod extended;
#[path = "liquidations/lighter.rs"]
mod lighter;
#[path = "liquidations/live.rs"]
mod live;
#[path = "liquidations/stock_probe.rs"]
mod stock_probe;
