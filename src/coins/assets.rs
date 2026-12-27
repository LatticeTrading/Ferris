//! What is traded beside coins: stocks, indexes, commodities, currencies.
//!
//! `data/assets.json` has one line for each, with the class that the exchanges
//! which file it agree on and the other names it goes by. Prices were compared
//! on all exchanges on 2026-12-27. An asset that is filed as a coin somewhere
//! is not in it.

use std::{collections::HashMap, sync::LazyLock};

use serde::Deserialize;

use super::{Table, DOUBLE_TICKERS, TABLE};
use crate::models::AssetClass;

static ASSETS: LazyLock<Assets> = LazyLock::new(|| {
    Assets::parse(include_str!("../data/assets.json"), &TABLE).expect("src/data/assets.json")
});

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Asset {
    asset: String,
    class: AssetClass,
    /// Its names on other exchanges.
    #[serde(default)]
    names: Vec<String>,
    /// Native ids of markets that carry one of `names` but count in another
    /// unit, which nobody states.
    #[serde(default)]
    not: Vec<String>,
}

pub(super) struct Assets {
    assets: Vec<Asset>,
    /// By asset.
    classes: HashMap<String, usize>,
    /// By second name.
    names: HashMap<String, usize>,
}

impl Assets {
    fn parse(text: &str, coins: &Table) -> Result<Self, String> {
        let assets: Vec<Asset> = serde_json::from_str(text).map_err(|error| error.to_string())?;
        let mut classes = HashMap::with_capacity(assets.len());
        let mut names = HashMap::new();
        for (index, line) in assets.iter().enumerate() {
            if classes.insert(line.asset.clone(), index).is_some() {
                return Err(format!("{} is listed twice", line.asset));
            }
            for name in &line.names {
                if names.insert(name.clone(), index).is_some() {
                    return Err(format!("{name} is listed twice"));
                }
            }
        }
        for name in classes.keys().chain(names.keys()) {
            // `BB` is both, and says so in its key.
            let double = classes.contains_key(name) && DOUBLE_TICKERS.contains(&name.as_str());
            if coins.named(name).is_some() && !double {
                return Err(format!("{name} is a coin as well"));
            }
        }
        if let Some(name) = names.keys().find(|name| classes.contains_key(*name)) {
            return Err(format!("{name} is listed twice"));
        }
        Ok(Self {
            assets,
            classes,
            names,
        })
    }
}

/// The asset that `name` is a second name of.
pub(super) fn renamed(native_id: &str, name: &str) -> Option<&'static str> {
    let line = &ASSETS.assets[*ASSETS.names.get(name)?];
    (!line.not.iter().any(|id| id == native_id)).then_some(&line.asset)
}

/// The class of a key that [`super::of`] gave.
pub(super) fn class(key: &str) -> Option<AssetClass> {
    let asset = match key.strip_suffix(".stock") {
        Some(double) => double,
        // On its own, a double ticker does not say which one it is.
        None if DOUBLE_TICKERS.contains(&key) => return None,
        None => key,
    };
    let line = ASSETS.classes.get(asset)?;
    Some(ASSETS.assets[*line].class)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_listed_twice_or_a_coin_is_refused() {
        let coins = Table::parse(r#"[{"coin":"BTC","aliases":["XBT"]},{"coin":"BB"}]"#).unwrap();
        let error = |text: &str| Assets::parse(text, &coins).err().unwrap_or_default();
        let gold = r#"{"asset":"XAU","class":"commodity","names":["GOLD"]}"#;
        for (other, expected) in [
            (r#"{"asset":"XAU","class":"stock"}"#, "XAU is listed twice"),
            (
                r#"{"asset":"GOLD","class":"stock"}"#,
                "GOLD is listed twice",
            ),
            (
                r#"{"asset":"B","class":"stock","names":["GOLD"]}"#,
                "GOLD is listed twice",
            ),
            (
                r#"{"asset":"BTC","class":"stock"}"#,
                "BTC is a coin as well",
            ),
            (
                r#"{"asset":"B","class":"stock","names":["XBT"]}"#,
                "XBT is a coin as well",
            ),
            (
                r#"{"asset":"B","class":"stock","names":["BB"]}"#,
                "BB is a coin as well",
            ),
            (r#"{"asset":"BB","class":"stock","names":["BBX"]}"#, ""),
        ] {
            assert_eq!(error(&format!("[{gold},{other}]")), expected, "{other}");
        }
    }

    #[test]
    fn the_table_holds_together() {
        for line in &ASSETS.assets {
            assert_ne!(line.class, AssetClass::Crypto, "{}", line.asset);
            for name in std::iter::once(&line.asset).chain(&line.names) {
                assert_eq!(*name, name.to_ascii_uppercase());
            }
        }
    }
}
