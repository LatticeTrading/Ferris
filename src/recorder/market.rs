//! What the recorder knows of a market: which coin it is, and in which unit
//! its numbers are stored.

use std::{collections::HashMap, sync::Arc};

use rusqlite::{params, Connection, Row};

use super::{
    store::{counts_volume_once, VOLUME_WAS_DOUBLED},
    Field, Reading, RoundRow,
};
use crate::{
    coins::{self, CoinOf},
    models::{
        AssetClass, MarketStatsField, MarketStatsFieldName, MarketStatsFieldState, MarketStatsRow,
        MarketStatsValue, UnifiedMarketType,
    },
};

/// What a stored amount counts. It is kept as it was received and converted
/// when it is read, so that a mistake can be put right for the whole past.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unit {
    /// Units of the market's base: 1,000 PEPE each on `1000PEPE`.
    Coins,
    Dollars,
}

/// How often the stored open interest counts a contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sides {
    One,
    /// The exchange does not say. Read like `One`.
    Unknown,
    /// Both sides, in every value before this time (ms). Only ever set by
    /// hand, for a past found to be doubled; reading halves it.
    BothUntil(i64),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Identity {
    pub market_id: String,
    pub exchange: String,
    pub native_id: String,
    pub symbol: String,
    pub market_type: UnifiedMarketType,
    pub base: String,
    pub quote: String,
    pub settle: Option<String>,
    /// Decides the coin only; it is not stored.
    pub asset_class: Option<AssetClass>,
}

impl Identity {
    /// Margin in the coin: a contract is worth a number of dollars.
    pub(super) fn is_inverse(&self) -> bool {
        is_dollar(&self.quote) && self.settle.as_deref().is_some_and(|s| !is_dollar(s))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Market {
    /// Its number in the database, small and dense.
    pub id: u32,
    pub identity: Identity,
    /// The key all markets of one coin share. A market whose price says that
    /// it is something else has a key of its own, such as `PRL@lighterxyz`.
    pub coin: String,
    /// Coins in one unit of the base.
    pub coin_units: f64,
    /// Of the stored open interest; `None` until there is one.
    pub oi_unit: Option<Unit>,
    pub volume_unit: Option<Unit>,
    pub oi_sides: Sides,
    /// The stored volume counts what was bought and what was sold in every
    /// value before this time (ms); reading halves it.
    pub volume_both_until: Option<i64>,
    pub first_seen: i64,
}

impl Market {
    /// Before when the stored values of `field` count each contract twice.
    pub(super) fn both_until(&self, field: Field) -> Option<i64> {
        match (field, self.oi_sides) {
            (Field::OpenInterest, Sides::BothUntil(until)) => Some(until),
            (Field::Volume, _) => self.volume_both_until,
            _ => None,
        }
    }

    /// The part of a stored value of the time `at` that counts each contract
    /// once.
    pub(super) fn one_side(&self, field: Field, value: f32, at: i64) -> f32 {
        match self.both_until(field) {
            Some(until) if at < until => value / 2.0,
            _ => value,
        }
    }

    /// The coin the price check took this market out of.
    pub(super) fn split_from(&self) -> Option<String> {
        split_from(&self.coin, &self.identity)
    }

    /// The key this market gets when its price disagrees with its coin's.
    pub(super) fn own_coin(&self) -> String {
        own_coin(&self.coin, &self.identity)
    }
}

fn split_from(coin: &str, identity: &Identity) -> Option<String> {
    // Some tickers have such a key from the table of coins.
    let named = coins::of(
        &identity.exchange,
        &identity.native_id,
        &identity.base,
        identity.asset_class,
    );
    if named.coin == coin {
        return None;
    }
    let of_exchange = format!("@{}", identity.exchange);
    let parent = match coin.strip_suffix(&format!("/{}", identity.native_id)) {
        Some(parent) => parent.ends_with(&of_exchange).then_some(parent),
        None => coin.strip_suffix(&of_exchange),
    };
    parent.map(String::from)
}

fn own_coin(coin: &str, identity: &Identity) -> String {
    let own = format!("{coin}@{}", identity.exchange);
    if coin.ends_with(&own[coin.len()..]) {
        // Two markets of one exchange that already share such a key.
        format!("{coin}/{}", identity.native_id)
    } else {
        own
    }
}

/// A coin's key without the mark that tells it from a namesake.
fn ticker(coin: &str) -> &str {
    let coin = coin.split('@').next().unwrap_or(coin);
    coin.strip_suffix(".stock").unwrap_or(coin)
}

/// Whether `stored` is a key the price check gave a market of `coin`.
fn is_own_coin(stored: &str, coin: &str, identity: &Identity) -> bool {
    let own = own_coin(coin, identity);
    stored == own || stored == own_coin(&own, identity)
}

const DOLLARS: [&str; 4] = ["USD", "USDT", "USDC", "USDT0"];
const OTHER_DOLLARS: [&str; 8] = ["USD1", "U", "USDE", "USDH", "USDG", "FDUSD", "BUSD", "DAI"];

/// The quotes a coin's price is taken from.
pub(super) fn is_main_dollar(asset: &str) -> bool {
    DOLLARS.contains(&asset)
}

pub(crate) fn is_dollar(asset: &str) -> bool {
    is_main_dollar(asset) || OTHER_DOLLARS.contains(&asset)
}

/// An amount as an exchange gives it: in coins, in dollars or both.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Amount {
    pub coins: Option<f64>,
    pub dollars: Option<f64>,
    pub received_at: i64,
}

impl Amount {
    fn get(&self, unit: Unit) -> Option<f64> {
        match unit {
            Unit::Coins => self.coins,
            Unit::Dollars => self.dollars,
        }
    }

    /// The number to store. A market keeps the unit of its first one;
    /// `preferred` decides that where the exchange gives both.
    pub(super) fn pick(&self, stored: Option<Unit>, preferred: Unit) -> Option<(Unit, Reading)> {
        let other = match preferred {
            Unit::Coins => Unit::Dollars,
            Unit::Dollars => Unit::Coins,
        };
        let unit = stored.or_else(|| {
            [preferred, other]
                .into_iter()
                .find(|unit| self.get(*unit).is_some())
        })?;
        self.get(unit).map(|value| {
            let received_at = self.received_at;
            (unit, Reading { value, received_at })
        })
    }
}

fn observed(
    row: &MarketStatsRow,
    name: MarketStatsFieldName,
) -> Option<(&MarketStatsValue, i64, &MarketStatsField)> {
    let field = row.fields.get(&name)?;
    if field.state != MarketStatsFieldState::Available {
        return None;
    }
    let received_at = field.received_timestamp?;
    Some((field.value.as_ref()?, received_at as i64, field))
}

impl RoundRow {
    /// The recorder's part of a statistics row: `None` for spot, options and
    /// test markets.
    pub fn from_stats(row: &MarketStatsRow) -> Option<Self> {
        let market = &row.market;
        let ids = market.identity.as_ref()?;
        if !matches!(
            market.market_type,
            UnifiedMarketType::Perp | UnifiedMarketType::Future
        ) || market.quote.starts_with("TEST")
        {
            return None;
        }
        let dollar_quote = is_dollar(&market.quote);
        // Margin in the coin: a contract is worth a number of dollars.
        let inverse = dollar_quote && ids.settle.as_deref().is_some_and(|s| !is_dollar(s));

        let price = |name| match observed(row, name)? {
            (MarketStatsValue::Price(price), received_at, _) => Some(Reading {
                value: price.amount.parse().ok()?,
                received_at,
            }),
            _ => None,
        };
        let funding = match observed(row, MarketStatsFieldName::Funding) {
            Some((MarketStatsValue::Funding(funding), received_at, _)) => funding
                .equivalents
                .as_ref()
                .and_then(|rates| rates.annualized_percent.parse().ok())
                .map(|value| Reading { value, received_at }),
            _ => None,
        };
        let oi = match observed(row, MarketStatsFieldName::OpenInterest) {
            Some((MarketStatsValue::OpenInterest(oi), received_at, _)) => Some(Amount {
                coins: oi.open_interest_amount.filter(|_| !inverse),
                dollars: oi.open_interest_value.filter(|_| dollar_quote),
                received_at,
            }),
            _ => None,
        };
        let volume = match observed(row, MarketStatsFieldName::Volume24h) {
            Some((MarketStatsValue::Volume24h(volume), received_at, _)) => {
                let (coins, dollars) = match market.exchange.as_str() {
                    // Its base slot counts contracts of a dollar or more, its
                    // quote slot coins: 2,952,842 contracts against 59.868
                    // BTC × $49,327.5 = $2,953,141 on XBTUSDM, 2026-12-27.
                    "kucoin" if inverse => (
                        None,
                        volume
                            .base_volume
                            .zip(market.contract_size)
                            .map(|(contracts, size)| contracts * size),
                    ),
                    // Its quote slot is not a quote volume.
                    "extended" => (volume.base_volume, None),
                    _ => (
                        volume.base_volume,
                        volume.quote_volume.filter(|_| dollar_quote),
                    ),
                };
                Some(Amount {
                    coins,
                    dollars,
                    received_at,
                })
            }
            _ => None,
        };
        Some(Self {
            identity: Identity {
                market_id: ids.market_id.clone(),
                exchange: market.exchange.clone(),
                native_id: ids.exchange_market_id.clone(),
                symbol: market.symbol.clone(),
                market_type: market.market_type,
                base: market.base.clone(),
                quote: market.quote.clone(),
                settle: ids.settle.clone(),
                asset_class: market.asset_class,
            },
            // Statistics count one side. For KuCoin that could not be settled:
            // neither its documentation nor its numbers say.
            oi_sides: match market.exchange.as_str() {
                "kucoin" => Sides::Unknown,
                _ => Sides::One,
            },
            open_interest: oi,
            mark: price(MarketStatsFieldName::MarkPrice),
            index: price(MarketStatsFieldName::IndexPrice),
            funding,
            volume,
        })
    }
}

/// Every market ever recorded, by id, by the catalog's id and by coin.
#[derive(Default)]
pub(super) struct Markets {
    by_id: Vec<Option<Arc<Market>>>,
    /// The last round that had a value, ms, by id.
    last_seen: Vec<i64>,
    ids: HashMap<String, u32>,
}

impl Markets {
    /// One more than the largest id: the length of a list by id.
    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    pub fn next_id(&self) -> u32 {
        // SQLite counts from 1 as well.
        self.by_id.len().max(1) as u32
    }

    /// Gives no number below `next_id` to a new market.
    pub fn reserve(&mut self, next_id: u32) {
        let len = self.by_id.len().max(next_id as usize);
        self.by_id.resize(len, None);
        self.last_seen.resize(len, 0);
    }

    pub fn get(&self, id: u32) -> Option<&Arc<Market>> {
        self.by_id.get(id as usize)?.as_ref()
    }

    pub fn find(&self, market_id: &str) -> Option<&Arc<Market>> {
        self.get(*self.ids.get(market_id)?)
    }

    pub fn iter(&self) -> impl Iterator<Item = &Arc<Market>> {
        self.by_id.iter().flatten()
    }

    pub fn insert(&mut self, market: Market) {
        let id = market.id as usize;
        if self.by_id.len() <= id {
            self.by_id.resize(id + 1, None);
            self.last_seen.resize(id + 1, 0);
        }
        self.ids
            .insert(market.identity.market_id.clone(), market.id);
        self.by_id[id] = Some(Arc::new(market));
    }

    pub fn seen(&mut self, id: u32, at: i64) {
        if let Some(last) = self.last_seen.get_mut(id as usize) {
            *last = at.max(*last);
        }
    }

    pub fn last_seen(&self, id: u32) -> i64 {
        self.last_seen.get(id as usize).copied().unwrap_or(0)
    }

    pub fn load(conn: &Connection) -> rusqlite::Result<Self> {
        let mut markets = Self::default();
        // Another process's database may be from before the column.
        let volume = if counts_volume_once(conn)? {
            "volume_both_until".into()
        } else {
            format!("CASE WHEN {VOLUME_WAS_DOUBLED} THEN {} END", i64::MAX)
        };
        let mut query = conn.prepare(&format!(
            "SELECT id, market_id, exchange, native_id, symbol, type, base, quote, settle, coin,
                    coin_units, oi_unit, volume_unit, oi_sides, oi_both_until, first_seen, last_seen,
                    {volume}
             FROM market",
        ))?;
        let mut rows = query.query([])?;
        while let Some(row) = rows.next()? {
            let market = market(row)?;
            let id = market.id;
            markets.insert(market);
            markets.seen(id, row.get(16)?);
        }
        Ok(markets)
    }
}

fn market(row: &Row) -> rusqlite::Result<Market> {
    let unit = |column| -> rusqlite::Result<Option<Unit>> {
        let unit: Option<String> = row.get(column)?;
        Ok(match unit.as_deref() {
            Some("coins") => Some(Unit::Coins),
            Some("dollars") => Some(Unit::Dollars),
            _ => None,
        })
    };
    let market_type: String = row.get(5)?;
    let sides: String = row.get(13)?;
    Ok(Market {
        id: row.get(0)?,
        identity: Identity {
            market_id: row.get(1)?,
            exchange: row.get(2)?,
            native_id: row.get(3)?,
            symbol: row.get(4)?,
            market_type: match market_type.as_str() {
                "future" => UnifiedMarketType::Future,
                _ => UnifiedMarketType::Perp,
            },
            base: row.get(6)?,
            quote: row.get(7)?,
            settle: row.get(8)?,
            asset_class: None,
        },
        coin: row.get(9)?,
        coin_units: row.get(10)?,
        oi_unit: unit(11)?,
        volume_unit: unit(12)?,
        oi_sides: match sides.as_str() {
            "one" => Sides::One,
            // Without a date all of it counts both sides.
            "both" => Sides::BothUntil(row.get::<_, Option<i64>>(14)?.unwrap_or(i64::MAX)),
            _ => Sides::Unknown,
        },
        first_seen: row.get(15)?,
        volume_both_until: row.get(17)?,
    })
}

pub(super) fn save(conn: &Connection, market: &Market, last_seen: i64) -> rusqlite::Result<()> {
    let unit = |unit| match unit {
        Some(Unit::Coins) => Some("coins"),
        Some(Unit::Dollars) => Some("dollars"),
        None => None,
    };
    let (sides, until) = match market.oi_sides {
        Sides::One => ("one", None),
        Sides::Unknown => ("unknown", None),
        Sides::BothUntil(until) => ("both", Some(until)),
    };
    let identity = &market.identity;
    // Not REPLACE: that would hide two ids for one market.
    conn.prepare_cached(
        "INSERT INTO market (id, market_id, exchange, native_id, symbol, type, base, quote, settle,
                             coin, coin_units, oi_unit, volume_unit, oi_sides, oi_both_until,
                             first_seen, last_seen, volume_both_until)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)
         ON CONFLICT (id) DO UPDATE SET
             exchange = ?3, native_id = ?4, symbol = ?5, type = ?6, base = ?7, quote = ?8,
             settle = ?9, coin = ?10, coin_units = ?11, oi_unit = ?12, volume_unit = ?13,
             oi_sides = ?14, oi_both_until = ?15, last_seen = ?17, volume_both_until = ?18",
    )?
    .execute(params![
        market.id,
        identity.market_id,
        identity.exchange,
        identity.native_id,
        identity.symbol,
        match identity.market_type {
            UnifiedMarketType::Future => "future",
            _ => "perp",
        },
        identity.base,
        identity.quote,
        identity.settle,
        market.coin,
        market.coin_units,
        unit(market.oi_unit),
        unit(market.volume_unit),
        sides,
        until,
        market.first_seen,
        last_seen,
        market.volume_both_until,
    ])?;
    Ok(())
}

/// The market a round's row describes, as it has to be stored: `None` when
/// nothing about `known` changes.
pub(super) fn described(
    known: Option<&Market>,
    row: &RoundRow,
    next_id: u32,
    at: i64,
) -> Option<Market> {
    let identity = Identity {
        asset_class: None,
        ..row.identity.clone()
    };
    let CoinOf {
        coin,
        units: coin_units,
    } = coins::of(
        &identity.exchange,
        &identity.native_id,
        &identity.base,
        row.identity.asset_class,
    );
    let unit = |amount: &Option<Amount>, stored: Option<Unit>, preferred| {
        stored.or_else(|| Some(amount.as_ref()?.pick(None, preferred)?.0))
    };
    let market = Market {
        id: known.map_or(next_id, |known| known.id),
        coin: match known {
            Some(known) if is_own_coin(&known.coin, &coin, &identity) => known.coin.clone(),
            // The exchange named the class before and does not this time: the
            // market did not become another one.
            Some(known)
                if row.identity.asset_class.is_none() && ticker(&known.coin) == ticker(&coin) =>
            {
                known.coin.clone()
            }
            _ => coin,
        },
        coin_units,
        oi_unit: unit(
            &row.open_interest,
            known.and_then(|known| known.oi_unit),
            Unit::Coins,
        ),
        volume_unit: unit(
            &row.volume,
            known.and_then(|known| known.volume_unit),
            Unit::Dollars,
        ),
        oi_sides: match known.map(|known| known.oi_sides) {
            Some(by_hand @ Sides::BothUntil(_)) => by_hand,
            _ => row.oi_sides,
        },
        volume_both_until: known.and_then(|known| known.volume_both_until),
        first_seen: known.map_or(at, |known| known.first_seen),
        identity,
    };
    (known != Some(&market)).then_some(market)
}
