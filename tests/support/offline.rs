use std::process::Command;

/// The real executable with every venue on an unroutable loopback port. It asks
/// them all at start, and no test may reach a production endpoint.
pub fn backend(port: u16) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ferris-market-data-backend"));
    command
        .env("HOST", "127.0.0.1")
        .env("PORT", port.to_string())
        .env("EXTENDED_REST_BASE_URL", "http://127.0.0.1:1/api/v1")
        .env("APEX_REST_BASE_URL", "http://127.0.0.1:1/api");
    for name in [
        "HYPERLIQUID_BASE_URL",
        "BINANCE_BASE_URL",
        "BYBIT_BASE_URL",
        "ASTER_BASE_URL",
        "LIGHTER_REST_BASE_URL",
        "BITFINEX_REST_BASE_URL",
        "KUCOIN_REST_BASE_URL",
        "KUCOIN_FUTURES_REST_BASE_URL",
        "NADO_GATEWAY_BASE_URL",
        "NADO_ARCHIVE_BASE_URL",
    ] {
        command.env(name, "http://127.0.0.1:1");
    }
    command
}
