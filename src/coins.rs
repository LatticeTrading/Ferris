//! Which coin a market is of, and what is known of each coin.
//!
//! Venues write one coin many ways: `1000PEPE`, `kPEPE` and `PEPE` are the same
//! coin in other units, `xyz:TSLA` and `TSLA` the same stock. [`of`] gives every
//! market a key that means the same on every exchange. Nine tickers are a coin
//! on one market and a stock on another; for those the key says which.
//!
//! `data/coins.json` has one line per coin with its names at other sources. A
//! member that is missing there does not exist for that coin. What is no coin
//! has its names and its class in `data/assets.json`.

use std::{collections::HashMap, sync::LazyLock};

use serde::{Deserialize, Serialize};

use crate::models::{AssetClass, UnifiedMarketType};

mod assets;

/// Tickers that are both a coin and a stock on the exchanges Ferris reads.
/// Compared by class and price over all of them on 2026-12-27.
const DOUBLE_TICKERS: [&str; 9] = ["BB", "C", "CAT", "CVX", "FORM", "ON", "PURR", "QNT", "STX"];

/// Coins counted in the unit a name starts with. The longest comes first.
const UNIT_PREFIXES: [(&str, f64); 4] = [
    ("1000000", 1_000_000.0),
    ("10000", 10_000.0),
    ("1000", 1_000.0),
    ("1M", 1_000_000.0),
];

static TABLE: LazyLock<Table> =
    LazyLock::new(|| Table::parse(include_str!("data/coins.json")).expect("src/data/coins.json"));

/// Changes with every edit of the table.
pub fn version() -> u32 {
    static VERSION: LazyLock<u32> = LazyLock::new(|| {
        // FNV-1a.
        include_bytes!("data/coins.json")
            .iter()
            .fold(0x811c_9dc5, |hash, byte| {
                (hash ^ u32::from(*byte)).wrapping_mul(0x0100_0193)
            })
    });
    *VERSION
}

/// The coin of a market.
#[derive(Debug, Clone, PartialEq)]
pub struct CoinOf {
    /// `PEPE`, or for a double ticker `CVX.stock` (not a coin) and
    /// `CVX@aster` (the venue does not say). Only a plain key can have a line
    /// in the table, see [`entry`].
    pub coin: String,
    /// How many of the coin one unit of the market's base is.
    pub units: f64,
}

/// A line of the table.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Coin {
    pub coin: String,
    /// Other tickers of the same coin in the same unit.
    #[serde(default)]
    pub aliases: Vec<String>,
    pub sector: Option<Sector>,
    /// CoinGecko's id.
    pub gecko_id: Option<String>,
    pub llama: Option<Llama>,
    /// The exchange this coin belongs to.
    pub exchange_volume: Option<ExchangeVolume>,
    /// The ETHBEAT project whose token this is.
    pub ethbeat: Option<String>,
    /// Title of the English article, where enough people read it.
    pub wikipedia: Option<String>,
    /// The project first, then its founders.
    #[serde(default)]
    pub ethos: Vec<EthosAccount>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Sector {
    Layer1,
    DeFi,
    Ai,
}

/// Slugs at DefiLlama.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Llama {
    /// For `/summary/fees/{slug}`. Some of these earn fees but no revenue.
    pub fees: Option<String>,
    /// Which of `revenue` and `holders-revenue` it has only zeros for, or
    /// nothing. Looked up for every coin on 2026-12-27.
    #[serde(default)]
    pub without: Vec<String>,
    /// The coin's venues in `/overview/open-interest`, by their slugs in
    /// `/v2/metrics/open-interest`, with those that came before.
    #[serde(default)]
    pub perp_dexes: Vec<String>,
}

/// Ids of an exchange at CoinGecko, for `/exchanges/{id}/volume_chart`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExchangeVolume {
    pub spot: String,
    pub futures: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EthosAccount {
    pub role: EthosRole,
    /// The role in words, such as `Co-founder`. Not for a project.
    pub role_name: Option<String>,
    /// The name of the project or the person.
    pub name: String,
    /// Numeric X id, which survives a rename.
    pub x_id: String,
    /// The day somebody confirmed the account, such as `2026-12-27`.
    pub checked_on: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum EthosRole {
    Project,
    Founder,
}

impl Coin {
    /// What people call it, where the table knows: `Hyperliquid`, else `HYPE`.
    pub fn name(&self) -> &str {
        let project = self.ethos.iter().find(|one| one.role == EthosRole::Project);
        // `Solana (blockchain platform)`
        let article = self.wikipedia.as_deref().and_then(|t| t.split(" (").next());
        project
            .map(|project| project.name.as_str())
            .or(article)
            .unwrap_or(&self.coin)
    }
}

/// Every line of the table.
pub fn all() -> &'static [Coin] {
    &TABLE.coins
}

struct Table {
    coins: Vec<Coin>,
    /// Every name and alias.
    names: HashMap<String, usize>,
}

impl Table {
    fn parse(text: &str) -> Result<Self, String> {
        let coins: Vec<Coin> = serde_json::from_str(text).map_err(|error| error.to_string())?;
        let mut names = HashMap::with_capacity(coins.len() * 2);
        for (index, line) in coins.iter().enumerate() {
            for name in std::iter::once(&line.coin).chain(&line.aliases) {
                if names.insert(name.clone(), index).is_some() {
                    return Err(format!("{name} is listed twice"));
                }
            }
        }
        Ok(Self { coins, names })
    }

    fn named(&self, name: &str) -> Option<&Coin> {
        self.names.get(name).map(|index| &self.coins[*index])
    }
}

/// The coin of a market, from what its catalog row says: `exchangeMarketId`,
/// `base` and `assetClass`.
pub fn of(exchange: &str, native_id: &str, base: &str, asset_class: Option<AssetClass>) -> CoinOf {
    let name = written_name(exchange, native_id, base, asset_class);
    // Only coins are counted in other units: `10Y` is a yield, `HK0700` a stock.
    let coin_like = matches!(asset_class, None | Some(AssetClass::Crypto));
    let (name, units) = if coin_like && TABLE.named(name).is_none() {
        split_units(name)
    } else {
        (name, 1.0)
    };
    let mut coin = name.to_ascii_uppercase();
    let mut units = units;
    // Nado's ids are numbers and its bases are in capitals, so `KPEPE` can only
    // be told from a coin that starts with K by the table.
    if exchange == "nado" && units == 1.0 && TABLE.named(&coin).is_none() {
        if let Some(line) = coin.strip_prefix('K').and_then(|rest| TABLE.named(rest)) {
            (coin, units) = (line.coin.clone(), 1_000.0);
        }
    }
    if asset_class != Some(AssetClass::Crypto) {
        if let Some(asset) = assets::renamed(native_id, &coin) {
            // The other name of a double ticker is the stock's alone: `BBX`.
            let mark = match DOUBLE_TICKERS.contains(&asset) {
                true => ".stock",
                false => "",
            };
            let coin = format!("{asset}{mark}");
            return CoinOf { coin, units };
        }
    }
    let double = DOUBLE_TICKERS.contains(&coin.as_str());
    let line = TABLE.named(&coin);
    match (asset_class, line) {
        (None, _) if double => {
            coin.push('@');
            coin.push_str(exchange);
        }
        (Some(AssetClass::Commodity), _) if double => coin.push_str(".stock"),
        // Gold tokens are coins on most venues and metal on some.
        (None | Some(AssetClass::Crypto | AssetClass::Commodity), Some(line)) => {
            coin.clone_from(&line.coin);
        }
        (None | Some(AssetClass::Crypto | AssetClass::Commodity), None) => {}
        // Also for a stock listed tomorrow under the ticker of a coin.
        (Some(_), line) if double || line.is_some() => coin.push_str(".stock"),
        (Some(_), _) => {}
    }
    CoinOf { coin, units }
}

/// The class of a market whose venue does not say: `Crypto` if its name is a
/// coin of the table, else the class other venues file it under. A double
/// ticker and a name that neither table knows stay unknown. [`of`] gives the
/// same key with this class as without one.
pub fn class_of(
    exchange: &str,
    native_id: &str,
    base: &str,
    market_type: UnifiedMarketType,
) -> Option<AssetClass> {
    let CoinOf { coin, units } = of(exchange, native_id, base, None);
    if entry(&coin).is_some() {
        return Some(AssetClass::Crypto);
    }
    // A token on a spot market may be called anything. Prices were compared on
    // perpetuals only.
    let listed = market_type != UnifiedMarketType::Spot && units == 1.0;
    listed.then(|| assets::class(&coin)).flatten()
}

/// The line of a key that [`of`] gave. Marked double tickers have none.
pub fn entry(coin: &str) -> Option<&'static Coin> {
    TABLE.named(coin).filter(|line| line.coin == coin)
}

/// The line for a symbol somebody typed: exact names and aliases first, then
/// without the units (`1000PEPE`, `kPEPE`, `KPEPE`, `SHIB1000`). A double
/// ticker finds nothing, because nobody said which of the two is meant.
pub fn find(symbol: &str) -> Option<&'static Coin> {
    let line = |name: &str| TABLE.named(&name.to_ascii_uppercase());
    let symbol = symbol.trim();
    line(symbol)
        .or_else(|| line(split_units(symbol).0))
        // Ferris's bases on Hyperliquid have lost the small k.
        .or_else(|| line(symbol.strip_prefix(['k', 'K'])?))
        .filter(|line| !DOUBLE_TICKERS.contains(&line.coin.as_str()))
}

/// The key a typed symbol means, also of what is not in the table: `XYZ-MSTR`,
/// a base of Hyperliquid's builder markets, is `MSTR`. `None` for a double
/// ticker, as [`find`].
pub fn typed(symbol: &str) -> Option<String> {
    let symbol = symbol.trim().rsplit(['-', ':']).next()?;
    if let Some(line) = find(symbol) {
        return Some(line.coin.clone());
    }
    let name = split_units(symbol).0.to_ascii_uppercase();
    (!name.is_empty() && !DOUBLE_TICKERS.contains(&&*name)).then_some(name)
}

/// A market's ticker as the venue writes it, without what is not part of it.
fn written_name<'a>(
    exchange: &str,
    native_id: &'a str,
    base: &'a str,
    asset_class: Option<AssetClass>,
) -> &'a str {
    match exchange {
        // `base` has lost the small k and joins builder and name. Spot ids are
        // pair numbers.
        "hyperliquid" if !native_id.starts_with('@') && !native_id.is_empty() => native_id
            .split_once(':')
            .map_or(native_id, |(_builder, name)| name),
        // Stocks whose ticker a coin already had: `CVXSTOCK`.
        "bybit" if asset_class != Some(AssetClass::Crypto) => base
            .strip_suffix("STOCK")
            .filter(|ticker| !ticker.is_empty())
            .unwrap_or(base),
        // `kFLOKI-USD`; `TSLA_24_5` is Tesla, traded round the clock on weekdays.
        "extended" => {
            let name = native_id
                .strip_suffix("-USD")
                .filter(|name| small_k(name).is_some())
                .unwrap_or(base);
            name.strip_suffix("_24_5").unwrap_or(name)
        }
        _ => base,
    }
}

/// `kPEPE` to `PEPE`: a small k before a capital is a thousand.
fn small_k(name: &str) -> Option<&str> {
    name.strip_prefix('k')
        .filter(|rest| rest.starts_with(|c: char| c.is_ascii_uppercase()))
}

/// Split the units from a name: `1000PEPE`, `1MBABYDOGE`, `kPEPE`, `SHIB1000`.
fn split_units(name: &str) -> (&str, f64) {
    if let Some(rest) = small_k(name) {
        return (rest, 1_000.0);
    }
    // One letter is no ticker with units: `1000X` is a coin of its own.
    let ticker = |rest: &str| rest.len() > 1 && rest.starts_with(|c: char| c.is_ascii_alphabetic());
    for (prefix, units) in UNIT_PREFIXES {
        if let Some(rest) = name.strip_prefix(prefix).filter(|rest| ticker(rest)) {
            return (rest, units);
        }
    }
    match name.strip_suffix("1000") {
        Some(rest) if ticker(rest) && !rest.ends_with(|c: char| c.is_ascii_digit()) => {
            (rest, 1_000.0)
        }
        _ => (name, 1.0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::UnifiedMarketType::{Perp, Spot};
    use AssetClass::*;

    fn coin(exchange: &str, native: &str, base: &str, class: Option<AssetClass>) -> (String, f64) {
        let CoinOf { coin, units } = of(exchange, native, base, class);
        (coin, units)
    }

    #[test]
    fn units_are_split_from_a_coin_wherever_a_venue_puts_them() {
        for (exchange, native, base, class, expected, units) in [
            (
                "bybit",
                "1000PEPEUSDT",
                "1000PEPE",
                Some(Crypto),
                "PEPE",
                1e3,
            ),
            ("lighterxyz", "4", "1000PEPE", None, "PEPE", 1e3),
            ("hyperliquid", "kPEPE", "KPEPE", Some(Crypto), "PEPE", 1e3),
            ("phoenix", "kPEPE", "kPEPE", None, "PEPE", 1e3),
            ("nado", "38", "KPEPE", None, "PEPE", 1e3),
            (
                "extended",
                "kFLOKI-USD",
                "KFLOKI",
                Some(Crypto),
                "FLOKI",
                1e3,
            ),
            (
                "bybit",
                "SHIB1000USDT",
                "SHIB1000",
                Some(Crypto),
                "SHIB",
                1e3,
            ),
            (
                "kucoin",
                "10000SATSUSDTM",
                "10000SATS",
                Some(Crypto),
                "SATS",
                1e4,
            ),
            (
                "binance",
                "1000000MOGUSDT",
                "1000000MOG",
                Some(Crypto),
                "MOG",
                1e6,
            ),
            (
                "binance",
                "1MBABYDOGEUSDT",
                "1MBABYDOGE",
                Some(Crypto),
                "BABYDOGE",
                1e6,
            ),
            // Units and another name at once.
            (
                "bybit",
                "1000NEIROCTOUSDT",
                "1000NEIROCTO",
                Some(Crypto),
                "NEIRO",
                1e3,
            ),
        ] {
            assert_eq!(
                coin(exchange, native, base, class),
                (expected.to_string(), units),
                "{exchange} {native}"
            );
        }
    }

    #[test]
    fn a_name_that_only_looks_like_units_stays_whole() {
        for (exchange, native, base, class, expected) in [
            ("hyperliquid", "KAS", "KAS", Some(Crypto), "KAS"),
            ("nado", "1", "KAITO", None, "KAITO"),
            ("nado", "1", "KSM", None, "KSM"),
            ("binance", "1INCHUSDT", "1INCH", Some(Crypto), "1INCH"),
            ("binance", "0GUSDT", "0G", Some(Crypto), "0G"),
            ("binance", "1000XUSDT", "1000X", None, "1000X"),
            ("hyperliquid", "para:10Y", "PARA-10Y", Some(Rates), "10Y"),
            ("extended", "X-USD", "US1000", Some(Index), "US1000"),
            (
                "binance",
                "币安人生USDT",
                "币安人生",
                Some(Crypto),
                "币安人生",
            ),
        ] {
            assert_eq!(
                coin(exchange, native, base, class),
                (expected.to_string(), 1.0),
                "{exchange} {native}"
            );
        }
    }

    #[test]
    fn builder_prefixes_suffixes_and_other_names_go() {
        for (exchange, native, base, class, expected) in [
            ("hyperliquid", "xyz:TSLA", "XYZ-TSLA", Some(Stock), "TSLA"),
            ("bybit", "NIOSTOCKUSDT", "NIOSTOCK", Some(Stock), "NIO"),
            (
                "extended",
                "TSLA_24_5-USD",
                "TSLA_24_5",
                Some(Stock),
                "TSLA",
            ),
            ("bybit", "PUMPFUNUSDT", "PUMPFUN", Some(Crypto), "PUMP"),
            ("variational", "ALLORA-PERP", "ALLORA", None, "ALLO"),
            ("binance", "ALLOUSDT", "ALLO", Some(Crypto), "ALLO"),
            (
                "kucoin",
                "ALTUSDTM",
                "APTOSLAUNCHTOKEN",
                Some(Crypto),
                "ALT",
            ),
            ("hyperliquid", "@0", "HFUN", None, "HFUN"),
            // One venue files gold tokens as metal, the others as coins.
            ("kucoin", "PAXGUSDTM", "PAXG", Some(Commodity), "PAXG"),
            // A stock never takes the name of a coin.
            ("binance", "TONUSDT", "TON", Some(Stock), "TON.stock"),
        ] {
            assert_eq!(
                coin(exchange, native, base, class),
                (expected.to_string(), 1.0),
                "{exchange} {native}"
            );
        }
    }

    #[test]
    fn double_tickers_say_which_one_they_are() {
        for (exchange, native, base, class, expected) in [
            ("binance", "STXUSDT", "STX", Some(Crypto), "STX"),
            (
                "hyperliquid",
                "xyz:STX",
                "XYZ-STX",
                Some(Stock),
                "STX.stock",
            ),
            (
                "bybit",
                "CVXSTOCKUSDT",
                "CVXSTOCK",
                Some(Stock),
                "CVX.stock",
            ),
            ("aster", "CVXUSDT", "CVX", None, "CVX@aster"),
            ("x", "CAT", "CAT", Some(Commodity), "CAT.stock"),
        ] {
            assert_eq!(coin(exchange, native, base, class).0, expected);
        }
        let (cat, units) = coin("aster", "1000CATUSDT", "1000CAT", None);
        assert_eq!((cat.as_str(), units), ("CAT@aster", 1e3));
        assert!(entry("CVX").is_some());
        for ticker in DOUBLE_TICKERS {
            assert!(entry(&coin("x", ticker, ticker, Some(Stock)).0).is_none());
            assert!(entry(&coin("x", ticker, ticker, None).0).is_none());
            assert!(find(ticker).is_none(), "{ticker}");
        }
    }

    #[test]
    fn a_silent_venue_gets_the_class_of_a_coin_the_table_knows() {
        for (exchange, native, base) in [
            ("lighterxyz", "1", "BTC"),
            ("lighterxyz", "4", "1000PEPE"),
            ("phoenix", "kBONK", "kBONK"),
            ("nado", "38", "KPEPE"),
            ("variational", "LIGHTER-PERP", "LIGHTER"),
            ("variational", "ALLORA-PERP", "ALLORA"),
            ("bitfinex", "tALGF0:USTF0", "ALG"),
            ("bitfinex", "tTONF0:USTF0", "TON"),
            ("bybit", "BTC-15JAN27-30000-C-USDT", "BTC"),
            ("hyperliquid", "@142", "BTC"),
        ] {
            let class = class_of(exchange, native, base, Perp);
            assert_eq!(class, Some(Crypto), "{exchange} {native}");
        }
        for (exchange, native, base) in [
            ("lighterxyz", "9", "NOSUCH"),
            ("variational", "C-PERP", "C"),
            ("aster", "1000CATUSDT", "1000CAT"),
            ("lighterxyz", "9", "1000TSLA"),
        ] {
            assert_eq!(
                class_of(exchange, native, base, Perp),
                None,
                "{exchange} {native}"
            );
        }
        for ticker in DOUBLE_TICKERS {
            assert_eq!(class_of("apex", ticker, ticker, Perp), None);
            assert_eq!(
                coin("apex", ticker, ticker, None).0,
                format!("{ticker}@apex")
            );
        }
    }

    #[test]
    fn a_silent_venue_gets_the_class_that_others_agree_on() {
        for (exchange, native, base, class, key) in [
            ("lighterxyz", "9", "TSLA", Stock, "TSLA"),
            ("lighterxyz", "9", "BRENTOIL", Commodity, "BZ"),
            ("phoenix", "GOLD", "GOLD", Commodity, "XAU"),
            ("variational", "US500-SWAP", "US500", Index, "SP500"),
            ("nado", "9", "EURUSD", Fx, "EUR"),
            ("variational", "OPENAI-PERP", "OPENAI", PreIpo, "OPENAI"),
            ("nado", "9", "BBX", Stock, "BB.stock"),
            ("variational", "VISA-PERP", "VISA", Stock, "V"),
        ] {
            let found = class_of(exchange, native, base, Perp);
            assert_eq!(found, Some(class), "{exchange} {base}");
            for class in [None, found] {
                let expected = (key.to_string(), 1.0);
                assert_eq!(coin(exchange, native, base, class), expected);
            }
            // A token may be called like a stock.
            assert_eq!(class_of(exchange, native, base, Spot), None, "{base}");
        }
        assert_eq!(class_of("kucoin", "FIL-USDT", "FIL", Spot), Some(Crypto));
    }

    #[test]
    fn a_second_name_leads_to_the_asset_unless_the_market_is_a_coin() {
        for (exchange, native, base, class, expected) in [
            (
                "hyperliquid",
                "xyz:GOLD",
                "XYZ-GOLD",
                Some(Commodity),
                "XAU",
            ),
            ("hyperliquid", "para:ANTH", "PARA-ANTH", Some(Stock), "ANT"),
            ("extended", "SPX500m-USD", "SPX500M", Some(Index), "SP500"),
            ("bybit", "BBXUSDT", "BBX", Some(Stock), "BB.stock"),
            ("aster", "GOLDUSDT", "GOLD", Some(Crypto), "GOLD"),
            // They count in another unit.
            ("hyperliquid", "io:ANTH", "IO-ANTH", Some(Stock), "ANTH"),
            ("variational", "US500-PERP", "US500", None, "US500"),
            // Tokens of gold, a memecoin and other tokenized shares are not.
            ("lighterxyz", "9", "XAUT", None, "XAUT"),
            ("lighterxyz", "9", "SPX", None, "SPX"),
            ("binance", "STXXUSDT", "STXX", Some(Stock), "STXX"),
        ] {
            let found = coin(exchange, native, base, class).0;
            assert_eq!(found, expected, "{exchange} {native}");
        }
        assert_eq!(class_of("variational", "US500-PERP", "US500", Perp), None);
    }

    #[test]
    fn a_class_from_the_table_changes_no_key() {
        for line in &TABLE.coins {
            for name in std::iter::once(&line.coin).chain(&line.aliases) {
                for written in [name.clone(), format!("1000{name}"), format!("k{name}")] {
                    for exchange in ["lighterxyz", "nado", "aster", "bybit", "extended"] {
                        let silent = coin(exchange, "7", &written, None);
                        let class = class_of(exchange, "7", &written, Perp);
                        assert_eq!(coin(exchange, "7", &written, class), silent, "{written}");
                    }
                }
            }
        }
    }

    #[test]
    fn a_typed_symbol_finds_its_line_by_name_alias_and_units() {
        for (symbol, expected) in [
            ("PEPE", "PEPE"),
            ("pepe", "PEPE"),
            ("1000PEPE", "PEPE"),
            ("kPEPE", "PEPE"),
            ("kpepe", "PEPE"),
            ("SHIB1000", "SHIB"),
            ("XBT", "BTC"),
            ("TON", "GRAM"),
            ("KAS", "KAS"),
        ] {
            assert_eq!(find(symbol).unwrap().coin, expected, "{symbol}");
        }
        for unknown in ["", "k", "1000", "TSLA", "GOLD", "STX.stock"] {
            assert!(find(unknown).is_none(), "{unknown}");
        }
        assert!(entry("XBT").is_none(), "keys are never aliases");
        for (symbol, key) in [
            ("KPEPE", Some("PEPE")),
            ("XYZ-MSTR", Some("MSTR")),
            ("xyz:TSLA", Some("TSLA")),
            ("mstr", Some("MSTR")),
            ("STX", None),
            ("XYZ-STX", None),
            ("", None),
        ] {
            assert_eq!(typed(symbol).as_deref(), key, "{symbol}");
        }
    }

    #[test]
    fn a_coin_listed_twice_is_refused() {
        let twice = |text| Table::parse(text).err();
        assert_eq!(
            twice(r#"[{"coin":"BTC"},{"coin":"ETH"},{"coin":"BTC"}]"#),
            Some("BTC is listed twice".into())
        );
        assert_eq!(
            twice(r#"[{"coin":"BTC","aliases":["XBT"]},{"coin":"XBT"}]"#),
            Some("XBT is listed twice".into())
        );
        assert!(twice(r#"[{"coin":"BTC","geckoID":"bitcoin"}]"#).is_some());
    }

    #[test]
    fn the_table_holds_together() {
        let table = &*TABLE;
        let mut accounts = HashMap::new();
        let mut gecko = HashMap::new();
        for line in &table.coins {
            let name = &line.coin;
            for name in std::iter::once(name).chain(&line.aliases) {
                assert_eq!(*name, name.to_ascii_uppercase());
                assert_eq!(split_units(name).1, 1.0, "{name} is a unit of a coin");
            }
            if let Some(id) = &line.gecko_id {
                assert_eq!(gecko.insert(id, name), None, "{id}");
            }
            if let Some(llama) = &line.llama {
                let any = llama.fees.is_some() || !llama.perp_dexes.is_empty();
                assert!(any, "{name}");
                let known = ["revenue", "holders-revenue"];
                assert!(llama
                    .without
                    .iter()
                    .all(|one| known.contains(&one.as_str())));
            }
            assert!(line.ethos.len() <= 5, "{name} costs five requests at most");
            for (index, account) in line.ethos.iter().enumerate() {
                assert!(account.x_id.bytes().all(|b| b.is_ascii_digit()), "{name}");
                assert_eq!(accounts.insert(&account.x_id, name), None, "{name}");
                assert_eq!(account.role == EthosRole::Project, index == 0, "{name}");
                assert_eq!(account.role_name.is_none(), index == 0, "{name}");
            }
        }
    }
}
