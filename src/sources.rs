//! Sources the operator switched off: `SOURCES_OFF=coingecko,ethos`.
//!
//! For the day a source asks us to stop. Whoever fetches, stores or lists
//! something of a source asks [`is_off`] first, by the exchange's id or the
//! source's name in lower case. Nothing is off to begin with.

use std::{collections::BTreeSet, sync::LazyLock};

static OFF: LazyLock<BTreeSet<String>> =
    LazyLock::new(|| parse(&std::env::var("SOURCES_OFF").unwrap_or_default()));

fn parse(names: &str) -> BTreeSet<String> {
    names
        .split(',')
        .map(|name| name.trim().to_ascii_lowercase())
        .filter(|name| !name.is_empty())
        .collect()
}

pub fn is_off(source: &str) -> bool {
    OFF.contains(source)
}

/// All of them, for the log.
pub fn off() -> impl Iterator<Item = &'static str> {
    OFF.iter().map(String::as_str)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_read_with_spaces_and_capitals() {
        let off = parse(" CoinGecko, ethos,,binance ");
        assert_eq!(
            off,
            ["binance", "coingecko", "ethos"].map(String::from).into()
        );
        assert!(parse("").is_empty());
    }
}
