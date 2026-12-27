//! Finds the market a request names, with what its exchange's requests need.

use std::sync::Arc;

use serde_json::Value;

use super::{HistoryError, MarketHistory};
use crate::{
    exchanges::ccxt::{CatalogMarket, CatalogSnapshot, Venue},
    models::{FetchMarketsParams, UnifiedMarket, UnifiedMarketType},
    orderbook::{AmountUnit, BookPolicy},
};

pub(super) struct Market {
    /// The catalog's id.
    pub id: String,
    pub exchange: String,
    /// The exchange's own.
    pub native_id: String,
    /// Margin in the coin.
    pub is_inverse: bool,
    /// What the exchange's amounts count.
    pub amounts: BookPolicy,
    /// The perpetual on the same index: the market itself unless it is dated.
    pub perp: String,
    /// The other name some requests want: the index pair on Binance and Aster,
    /// `BTC-USDT` for `BTCUSDT` on Apex.
    pub pair: Option<String>,
    /// When trading began, ms, where the exchange says so.
    pub listed_at: Option<i64>,
    /// Between two settlements at present, ms, where the exchange says so.
    pub settles_every: Option<i64>,
}

/// A market's row in the catalog, and what the exchange itself said of it.
pub(crate) struct Listing {
    pub market: UnifiedMarket,
    /// The exchange's own row.
    pub info: Value,
    pub is_inverse: bool,
    /// As [`Market::perp`].
    pub perp: String,
    /// As [`Market::listed_at`].
    pub listed_at: Option<i64>,
    /// When the exchange sent the catalog, ms.
    pub fetched_at: u64,
}

/// The product and category in one of Ferris's market ids.
fn parts(exchange: &str, market_id: &str) -> Option<(UnifiedMarketType, Option<String>)> {
    type Parts = (
        String,
        UnifiedMarketType,
        Option<String>,
        Option<String>,
        String,
    );
    let (of, product, category, ..) = serde_json::from_str::<Parts>(market_id).ok()?;
    (of == exchange).then_some((product, category))
}

fn unknown(exchange: &str, market_id: &str) -> HistoryError {
    HistoryError::BadSymbol(format!(
        "`{market_id}` is not a `marketId` that {exchange} has now"
    ))
}

/// Read from the id, so that a product without a past costs no catalog.
pub(super) fn product_of(
    exchange: &str,
    market_id: &str,
) -> Result<UnifiedMarketType, HistoryError> {
    let parts = parts(exchange, market_id).ok_or_else(|| unknown(exchange, market_id))?;
    Ok(parts.0)
}

fn integer(value: &Value) -> Option<i64> {
    let number = value
        .as_i64()
        .or_else(|| value.as_str()?.trim().parse().ok());
    number.filter(|number| *number > 0)
}

/// ms.
fn listed_at(venue: Venue, info: &Value) -> Option<i64> {
    integer(match venue {
        Venue::Binance | Venue::Aster => &info["onboardDate"],
        Venue::Bybit => &info["launchTime"],
        Venue::Kucoin => &info["firstOpenDate"],
        Venue::Lighter => &info["created_at"],
        _ => return None,
    })
}

fn settles_every(venue: Venue, info: &Value) -> Option<i64> {
    match venue {
        Venue::Bybit => Some(integer(&info["fundingInterval"])? * 60_000),
        Venue::Kucoin => integer(&info["fundingRateGranularity"]),
        _ => None,
    }
}

fn is_perp_of(perp: &CatalogMarket, dated: &CatalogMarket) -> bool {
    let settle = |market: &CatalogMarket| {
        let identity = market.market.identity.as_ref();
        identity.and_then(|identity| identity.settle.clone())
    };
    perp.market.market_type == UnifiedMarketType::Perp
        && perp.market.base == dated.market.base
        && perp.market.quote == dated.market.quote
        && perp.inverse == dated.inverse
        && settle(perp) == settle(dated)
}

/// The row with this very id: the catalog knows markets by other names too.
fn find<'a>(
    snapshot: &'a CatalogSnapshot,
    exchange: &str,
    market_id: &str,
) -> Result<(&'a CatalogMarket, &'a str), HistoryError> {
    let found = snapshot.catalog.resolve(market_id, &Value::Null)?;
    let identity = found.market.identity.as_ref();
    let identity = identity
        .filter(|identity| identity.market_id == market_id)
        .ok_or_else(|| unknown(exchange, market_id))?;
    Ok((found, &identity.exchange_market_id))
}

/// The perpetual on the same index as this market.
fn perp_of(snapshot: &CatalogSnapshot, found: &CatalogMarket, native_id: &str) -> String {
    let perp = match found.market.market_type {
        UnifiedMarketType::Future => snapshot
            .catalog
            .entries()
            .iter()
            .filter(|market| is_perp_of(market, found))
            .find_map(|market| Some(market.market.identity.as_ref()?.exchange_market_id.clone())),
        _ => None,
    };
    perp.unwrap_or_else(|| native_id.into())
}

impl MarketHistory {
    /// The catalog that lists this market. `None` for an exchange that is not
    /// read through CCXT.
    async fn snapshot(
        &self,
        exchange: &str,
        market_id: &str,
    ) -> Result<Option<(Venue, Arc<CatalogSnapshot>)>, HistoryError> {
        let (product, category) =
            parts(exchange, market_id).ok_or_else(|| unknown(exchange, market_id))?;
        let Some(venue) = Venue::from_public_id(exchange) else {
            return Ok(None);
        };
        let ccxt = &self.inner.ccxt;
        let mut snapshot = ccxt.catalog_of(venue, product, category.as_deref()).await?;
        let is_contract = matches!(product, UnifiedMarketType::Perp | UnifiedMarketType::Future);
        if venue == Venue::Binance
            && is_contract
            && snapshot.catalog.resolve(market_id, &Value::Null).is_err()
        {
            // Its ids do not say which of its two futures exchanges they are of.
            snapshot = ccxt.catalog_of(venue, product, Some("inverse")).await?;
        }
        Ok(Some((venue, snapshot)))
    }

    pub(super) async fn market(
        &self,
        exchange: &str,
        market_id: &str,
    ) -> Result<Market, HistoryError> {
        let Some((venue, snapshot)) = self.snapshot(exchange, market_id).await? else {
            return self.native_market(exchange, market_id).await;
        };
        let (found, native_id) = find(&snapshot, exchange, market_id)?;
        let info = &found.raw["info"];
        Ok(Market {
            id: market_id.into(),
            exchange: exchange.into(),
            native_id: native_id.into(),
            is_inverse: found.inverse == Some(true),
            amounts: found.amounts(venue),
            perp: perp_of(&snapshot, found, native_id),
            pair: match venue {
                Venue::Apex => info["symbol"].as_str(),
                _ => info["pair"].as_str(),
            }
            .map(String::from),
            listed_at: listed_at(venue, info),
            settles_every: settles_every(venue, info),
        })
    }

    /// The market's whole row, for `GET /v1/contract`.
    pub(crate) async fn listing(
        &self,
        exchange: &str,
        market_id: &str,
    ) -> Result<Listing, HistoryError> {
        let Some((venue, snapshot)) = self.snapshot(exchange, market_id).await? else {
            let (mut market, native_id, fetched_at) = self.native_row(exchange, market_id).await?;
            return Ok(Listing {
                info: market.info.native.take().unwrap_or_default(),
                market,
                is_inverse: false,
                perp: native_id,
                listed_at: None,
                fetched_at,
            });
        };
        let (found, native_id) = find(&snapshot, exchange, market_id)?;
        let info = &found.raw["info"];
        Ok(Listing {
            market: found.market.clone(),
            info: info.clone(),
            is_inverse: found.inverse == Some(true),
            perp: perp_of(&snapshot, found, native_id),
            listed_at: listed_at(venue, info),
            fetched_at: snapshot.timestamp,
        })
    }

    /// A row, its native id and when the catalog was read, of an exchange that is not read through CCXT.
    async fn native_row(
        &self,
        exchange: &str,
        market_id: &str,
    ) -> Result<(UnifiedMarket, String, u64), HistoryError> {
        let adapter = self.inner.registry.get(exchange);
        let adapter = adapter.ok_or_else(|| HistoryError::InvalidExchange(exchange.into()))?;
        let params = FetchMarketsParams {
            include_inactive: true,
            params: Value::Null,
        };
        let catalog = adapter.fetch_markets(params).await?;
        catalog
            .markets
            .into_iter()
            .find_map(|market| {
                let identity = market.identity.as_ref()?;
                let is_it = identity.market_id == market_id;
                let native_id = is_it.then(|| identity.exchange_market_id.clone())?;
                Some((market, native_id, catalog.timestamp))
            })
            .ok_or_else(|| unknown(exchange, market_id))
    }

    async fn native_market(&self, exchange: &str, market_id: &str) -> Result<Market, HistoryError> {
        let (market, native_id, _) = self.native_row(exchange, market_id).await?;
        let base = market.base;
        Ok(Market {
            id: market_id.into(),
            exchange: exchange.into(),
            perp: native_id.clone(),
            native_id,
            is_inverse: false,
            amounts: match exchange {
                "phoenix" => BookPolicy::base(&base, "phoenix:stats"),
                _ => BookPolicy::unavailable(AmountUnit::Unknown, &base, "", "not_published"),
            },
            pair: None,
            listed_at: None,
            settles_every: None,
        })
    }
}

impl Market {
    pub fn bybit_category(&self) -> &'static str {
        match self.is_inverse {
            true => "inverse",
            false => "linear",
        }
    }
}
