//! What each exchange says of its contracts, and where.

use serde_json::{json, Value};

use super::{is_contract, tiers, Balance, Contracts, Facts, Fund, Part, Unit};
use crate::{
    exchanges::{open_interest::number, txflow},
    market_history::{
        tidy,
        upstream::{Upstream, Verdict},
        HistoryError, Listing,
    },
    models::{FetchMarketStatsRequest, MarketStatsFieldName, MarketStatsValue, UnifiedMarketType},
    recorder::HOUR,
};

/// Binance and Aster write this for "never".
const NEVER: i64 = 4_133_404_800_000;

type Answer<T> = Result<Option<T>, HistoryError>;

fn native_id(listing: &Listing) -> &str {
    let identity = listing.market.identity.as_ref();
    identity.map_or("", |identity| &identity.exchange_market_id)
}

fn settle(listing: &Listing) -> &str {
    let identity = listing.market.identity.as_ref();
    identity
        .and_then(|identity| identity.settle.as_deref())
        .unwrap_or_default()
}

/// The page where a market is traded, where its address is known.
pub(super) fn page(exchange: &str, listing: &Listing) -> Option<String> {
    let id = native_id(listing);
    if !is_contract(listing) {
        return None;
    }
    Some(match (exchange, listing.is_inverse) {
        ("hyperliquid", _) => format!("https://app.hyperliquid.xyz/trade/{id}"),
        ("binance", false) => format!("https://www.binance.com/en/futures/{id}"),
        ("binance", true) => format!("https://www.binance.com/en/delivery/{}", id.to_lowercase()),
        ("bybit", false) if settle(listing) == "USDT" => {
            format!("https://www.bybit.com/trade/usdt/{id}")
        }
        ("bybit", true) => format!("https://www.bybit.com/trade/inverse/{id}"),
        ("kucoin", _) => format!("https://www.kucoin.com/trade/futures/{id}"),
        ("bitfinex", _) => {
            let pair = id.strip_prefix('t').unwrap_or(id);
            format!("https://trading.bitfinex.com/t/{pair}")
        }
        ("lighterxyz", _) => {
            let symbol = listing.info["symbol"].as_str()?;
            format!("https://app.lighter.xyz/trade/{symbol}")
        }
        _ => return None,
    })
}

/// A number, or its text, above 0.
fn moment(value: &Value) -> Option<i64> {
    number(value)
        .map(|at| at as i64)
        .filter(|at| (1..NEVER).contains(at))
}

/// Percent, as a fraction.
fn percent(value: &Value) -> Option<f64> {
    Some(tidy(number(value)? / 100.0))
}

pub(super) async fn facts(contracts: &Contracts, exchange: &str, listing: Listing) -> Facts {
    let mut facts = Facts::of(exchange, &listing);
    if !is_contract(&listing) {
        return facts;
    }
    let upstream = contracts.inner.history.upstream();
    match exchange {
        "hyperliquid" => hyperliquid(contracts, upstream, &listing, &mut facts).await,
        "binance" => binance(contracts, upstream, &listing, &mut facts).await,
        "aster" => aster(contracts, upstream, &listing, &mut facts).await,
        "bybit" => bybit(contracts, upstream, &listing, &mut facts).await,
        "kucoin" => kucoin(upstream, &listing, &mut facts).await,
        "extended" => extended(&listing, &mut facts),
        "lighterxyz" => lighter(&listing, &mut facts),
        "apex" => apex(&listing, &mut facts),
        "bitfinex" => bitfinex(contracts, upstream, &listing, &mut facts).await,
        "nado" => nado(contracts, upstream, &listing, &mut facts).await,
        "phoenix" => phoenix(upstream, &listing, &mut facts).await,
        "txflow" => txflow(upstream, &listing, &mut facts).await,
        "variational" => variational(contracts, &listing, &mut facts).await,
        _ => {}
    }
    if listing.market.market_type == UnifiedMarketType::Future {
        // Only perpetuals pay funding.
        facts.funding_interval_ms = None;
        facts.funding_cap = None;
        facts
            .failed
            .retain(|part| !matches!(*part, "fundingIntervalMs" | "fundingCap"));
    }
    facts
}

async fn hyperliquid(
    contracts: &Contracts,
    upstream: &Upstream,
    listing: &Listing,
    facts: &mut Facts,
) {
    let identity = listing.market.identity.as_ref();
    let dex = identity.and_then(|identity| identity.dex.clone());
    let dex = dex.filter(|dex| !dex.is_empty());
    facts.funding_interval_ms = Some(HOUR);
    // Who runs a builder's exchange can scale its funding.
    // <https://hyperliquid.gitbook.io/hyperliquid-docs/trading/funding>
    facts.funding_cap = dex.is_none().then_some(0.005);
    let question = format!("hyperliquid meta {}", dex.as_deref().unwrap_or_default());
    let meta = contracts.shared(question, || {
        let upstream = upstream.clone();
        let mut body = json!({"type": "meta"});
        if let Some(dex) = dex {
            body["dex"] = dex.into();
        }
        async move { upstream.ask_hyperliquid(&body, 20).await }
    });
    let table = meta
        .await
        .and_then(|meta| tiers::hyperliquid(&meta, native_id(listing)));
    facts.tiers = facts.part(&["tiers"], table);
}

/// Names with weights, from a list whose rows call the market by `symbol`.
fn parts(rows: &Value, symbol: &str) -> Option<Vec<Part>> {
    let part = |row: &Value| {
        Some(Part {
            exchange: row["exchange"].as_str()?.to_lowercase(),
            symbol: row[symbol].as_str().map(String::from),
            weight: number(&row["weight"]),
        })
    };
    let parts: Vec<_> = rows.as_array()?.iter().filter_map(part).collect();
    (!parts.is_empty()).then_some(parts)
}

/// Binance's and Aster's errors are `{code, msg}`, at a status of their own.
fn fine(_: &Value) -> Verdict {
    Verdict::Fine
}

/// Binance and Aster say "Invalid symbol" of a market they trade when they
/// have no such figure of it.
fn or_none(answer: Result<Value, HistoryError>) -> Result<Value, HistoryError> {
    match answer {
        Err(HistoryError::UpstreamRequest(message)) if message.contains("Invalid symbol") => {
            Ok(Value::Null)
        }
        answer => answer,
    }
}

async fn binance(contracts: &Contracts, upstream: &Upstream, listing: &Listing, facts: &mut Facts) {
    let id = native_id(listing);
    let (base, prefix) = match listing.is_inverse {
        true => (&upstream.binance_inverse_url, "dapi"),
        false => (&upstream.binance_url, "fapi"),
    };
    let adjusted = contracts.shared(format!("binance {prefix} fundingInfo"), || {
        let upstream = upstream.clone();
        let url = format!("{base}/{prefix}/v1/fundingInfo");
        async move {
            let request = upstream.client.get(url);
            upstream.ask(&upstream.binance_funding, request, fine).await
        }
    });
    // An index has the name of the pair, which a dated future shares.
    let index_name = listing.info["pair"].as_str().unwrap_or(id);
    let index = async {
        let url = format!("{base}/{prefix}/v1/constituents");
        let request = upstream.client.get(url).query(&[("symbol", index_name)]);
        let body = or_none(upstream.ask(&upstream.binance_candles, request, fine).await)?;
        Answer::Ok(parts(&body["constituents"], "symbol"))
    };
    let fund = async {
        if listing.is_inverse {
            // COIN-M has no such answer.
            return Answer::Ok(None);
        }
        let url = format!("{base}/{prefix}/v1/insuranceBalance");
        let request = upstream.client.get(url).query(&[("symbol", id)]);
        let body = or_none(upstream.ask(&upstream.binance_candles, request, fine).await)?;
        let balance = |row: &Value| {
            Some(Balance {
                asset: row["asset"].as_str()?.into(),
                amount: number(&row["marginBalance"])?,
            })
        };
        let rows = body["assets"].as_array();
        Ok(rows.and_then(|rows| Fund::of(rows.iter().filter_map(balance).collect())))
    };
    let (adjusted, index, fund) = tokio::join!(adjusted, index, fund);
    let adjusted = facts.part(&["fundingIntervalMs", "fundingCap"], adjusted.map(Some));
    if let Some(adjusted) = adjusted {
        let row = row_of(&adjusted, id);
        facts.funding_cap = row.and_then(|row| number(&row["adjustedFundingRateCap"]));
        // It lists only the markets that are not as they all began.
        facts.funding_interval_ms = match row {
            Some(row) => hours(&row["fundingIntervalHours"]),
            None => Some(8 * HOUR),
        };
    }
    facts.index = facts.part(&["index"], index);
    facts.insurance_fund = facts.part(&["insuranceFund"], fund);
    facts.delists_at = facts.delists_at.or(moment(&listing.info["deliveryDate"]));
    facts.reasons.insert(
        "tiers",
        "Binance shows its leverage tiers only to an account's key, and this server has none",
    );
}

fn row_of<'a>(rows: &'a Value, symbol: &str) -> Option<&'a Value> {
    rows.as_array()?.iter().find(|row| row["symbol"] == symbol)
}

fn hours(value: &Value) -> Option<i64> {
    Some((number(value)? * HOUR as f64) as i64).filter(|every| *every > 0)
}

async fn aster(contracts: &Contracts, upstream: &Upstream, listing: &Listing, facts: &mut Facts) {
    let id = native_id(listing);
    let funding = contracts.shared("aster fundingInfo".into(), || {
        let upstream = upstream.clone();
        async move {
            let url = format!("{}/fapi/v1/fundingInfo", upstream.aster_url);
            let request = upstream.client.get(url);
            upstream.ask(&upstream.aster_funding, request, fine).await
        }
    });
    let index = async {
        let url = format!("{}/fapi/v3/indexreferences", upstream.aster_url);
        let request = upstream.client.get(url).query(&[("symbol", id)]);
        let body = or_none(upstream.ask(&upstream.aster_candles, request, fine).await)?;
        Answer::Ok(parts(&body["references"], "symbol"))
    };
    let (funding, index) = tokio::join!(funding, index);
    let funding = facts.part(&["fundingIntervalMs", "fundingCap"], funding.map(Some));
    let row = funding.as_deref().and_then(|rows| row_of(rows, id));
    facts.funding_interval_ms = row.and_then(|row| hours(&row["fundingIntervalHours"]));
    facts.funding_cap = row.and_then(|row| number(&row["fundingFeeCap"]));
    facts.index = facts.part(&["index"], index);
    facts.delists_at = facts.delists_at.or(moment(&listing.info["deliveryDate"]));
    facts.reasons.insert(
        "tiers",
        "Aster shows its leverage tiers only to an account's key",
    );
}

async fn bybit(contracts: &Contracts, upstream: &Upstream, listing: &Listing, facts: &mut Facts) {
    let (id, info) = (native_id(listing), &listing.info);
    let list = |mut body: Value| match body["list"].take() {
        Value::Array(rows) => rows,
        _ => Vec::new(),
    };
    let table = async {
        let category = if listing.is_inverse {
            "inverse"
        } else {
            "linear"
        };
        let url = format!("{}/v5/market/risk-limit", upstream.bybit_url);
        let query = [("category", category), ("symbol", id)];
        let body = upstream.ask_bybit(upstream.client.get(url).query(&query));
        tiers::bybit(&list(body.await?))
    };
    let index = async {
        let url = format!("{}/v5/market/index-price-components", upstream.bybit_url);
        // An index has the name of its perpetual.
        let request = upstream
            .client
            .get(url)
            .query(&[("indexName", &listing.perp)]);
        let verdict = |body: &Value| match body["retCode"].as_i64() {
            // 12814: there is no index of this name.
            Some(0 | 12_814) => Verdict::Fine,
            Some(10_006 | 10_018) => Verdict::Refused,
            _ => Verdict::Failed(format!("{}: {}", body["retCode"], body["retMsg"])),
        };
        let body = upstream.ask(&upstream.bybit, request, verdict).await?;
        Answer::Ok(parts(&body["result"]["components"], "spotPair"))
    };
    let coin = settle(listing);
    let funds = contracts.shared(format!("bybit insurance {coin}"), || {
        let upstream = upstream.clone();
        let url = format!("{}/v5/market/insurance", upstream.bybit_url);
        let request = upstream.client.get(url).query(&[("coin", coin)]);
        async move { upstream.ask_bybit(request).await }
    });
    let (table, index, funds) = tokio::join!(table, index, funds);
    facts.tiers = facts.part(&["tiers"], table);
    facts.index = facts.part(&["index"], index);
    let funds = facts.part(&["insuranceFund"], funds.map(Some));
    facts.insurance_fund = funds.and_then(|funds| {
        // Each pool stands for the markets it names.
        let pool = funds["list"].as_array()?.iter().find(|pool| {
            let symbols = pool["symbols"].as_str().unwrap_or_default();
            symbols.split(',').any(|symbol| symbol == id)
        })?;
        Fund::of(vec![Balance {
            asset: pool["coin"].as_str()?.into(),
            amount: number(&pool["balance"])?,
        }])
    });
    facts.funding_interval_ms = moment(&info["fundingInterval"]).map(|minutes| minutes * 60_000);
    facts.funding_cap = number(&info["upperFundingRate"]).filter(|cap| *cap > 0.0);
    facts.delists_at = facts.delists_at.or(moment(&info["deliveryTime"]));
}

async fn kucoin(upstream: &Upstream, listing: &Listing, facts: &mut Facts) {
    let (id, info) = (native_id(listing), &listing.info);
    let table = async {
        let base = &upstream.kucoin_futures_url;
        let url = format!("{base}/api/v1/contracts/risk-limit/{id}");
        let rows = upstream.ask_kucoin(upstream.client.get(url)).await?;
        tiers::kucoin(&rows)
    };
    let fund = async {
        let url = format!("{}/api/ua/v2/market/insurance-fund", upstream.kucoin_url);
        let request = upstream.client.get(url).query(&[("symbol", id)]);
        let pools: Vec<Value> = upstream.ask_kucoin(request).await?;
        let balance = |pool: &Value| {
            Some(Balance {
                asset: pool["settleCcy"].as_str()?.into(),
                amount: number(&pool["balance"])?,
            })
        };
        Answer::Ok(Fund::of(pools.iter().filter_map(balance).collect()))
    };
    let (table, fund) = tokio::join!(table, fund);
    facts.tiers = facts.part(&["tiers"], table);
    facts.insurance_fund = facts.part(&["insuranceFund"], fund);
    let sources = info["sourceExchanges"].as_array();
    facts.index = sources.map(|names| {
        let part = |name: &Value| {
            Some(Part {
                exchange: name.as_str()?.to_lowercase(),
                symbol: None,
                weight: None,
            })
        };
        names.iter().filter_map(part).collect()
    });
    facts.index.take_if(|parts| parts.is_empty());
    facts.funding_interval_ms = moment(&info["fundingRateGranularity"]);
    facts.funding_cap = number(&info["fundingRateCap"]).filter(|cap| *cap > 0.0);
    let ends = moment(&info["expireDate"]).or(moment(&info["settleDate"]));
    facts.delists_at = facts.delists_at.or(ends);
}

fn extended(listing: &Listing, facts: &mut Facts) {
    facts.funding_interval_ms = Some(HOUR);
    facts.funding_cap = percent(&listing.info["tradingConfig"]["hourlyFundingRateCap"]);
    facts.tiers = facts.part(&["tiers"], tiers::extended(&listing.info));
}

fn lighter(listing: &Listing, facts: &mut Facts) {
    facts.funding_interval_ms = Some(HOUR);
    // Percent of eight hours, an eighth of which is paid every hour:
    // <https://docs.lighter.xyz/trading/funding>
    let cap = percent(&listing.info["funding_clamp_big"]);
    facts.funding_cap = cap.map(|cap| tidy(cap / 8.0));
    facts.tiers = facts.part(&["tiers"], tiers::lighter(&listing.info));
}

fn apex(listing: &Listing, facts: &mut Facts) {
    facts.funding_interval_ms = Some(HOUR);
    facts.funding_cap = number(&listing.info["fundingMaxRate"]).filter(|cap| *cap > 0.0);
    facts.tiers = facts.part(&["tiers"], tiers::apex(&listing.info));
}

async fn bitfinex(
    contracts: &Contracts,
    upstream: &Upstream,
    listing: &Listing,
    facts: &mut Facts,
) {
    // `tBTCF0:USTF0` in requests, without the `t` in the tables.
    let id = native_id(listing);
    let pair = id.strip_prefix('t').unwrap_or(id);
    let tables = contracts.shared("bitfinex futures".into(), || {
        let upstream = upstream.clone();
        async move {
            let url = format!(
                "{}/v2/conf/pub:info:pair:futures,pub:spec:futures",
                upstream.bitfinex_url
            );
            let request = upstream.client.get(url);
            upstream.ask(&upstream.bitfinex, request, fine).await
        }
    });
    let clamp = async {
        let url = format!("{}/v2/status/deriv", upstream.bitfinex_url);
        let key = format!("t{pair}");
        let request = upstream.client.get(url).query(&[("keys", key)]);
        let rows: Value = upstream.ask(&upstream.bitfinex, request, fine).await?;
        // <https://docs.bitfinex.com/reference/rest-public-derivatives-status>
        Answer::Ok(number(&rows[0][23]))
    };
    let (tables, clamp) = tokio::join!(tables, clamp);
    facts.funding_interval_ms = Some(8 * HOUR);
    facts.funding_cap = facts.part(&["fundingCap"], clamp);
    let Some(tables) = facts.part(&["tiers", "listedAt"], tables.map(Some)) else {
        return;
    };
    let rows = tables[0].as_array().map(Vec::as_slice).unwrap_or_default();
    let info = rows.iter().find(|row| row[0] == pair).map(|row| &row[1]);
    let info = info.unwrap_or(&Value::Null);
    // The first trade.
    facts.listed_at = moment(&info[0]);
    let table = tiers::bitfinex(info, &tables[1]["conf"], pair);
    facts.tiers = facts.part(&["tiers"], table);
    facts.tier_unit = Unit::Base;
}

async fn nado(contracts: &Contracts, upstream: &Upstream, listing: &Listing, facts: &mut Facts) {
    facts.funding_interval_ms = Some(HOUR);
    // 2% a day: <https://docs.nado.xyz/core/funding-rates>
    facts.funding_cap = Some(tidy(0.02 / 24.0));
    facts.tiers = facts.part(&["tiers"], tiers::nado(&listing.info));
    let fund = contracts.shared("nado insurance".into(), || {
        let upstream = upstream.clone();
        async move {
            let url = format!("{}/v1/query", upstream.nado_gateway_url);
            let request = upstream.client.get(url).query(&[("type", "insurance")]);
            let verdict = |body: &Value| match body["status"].as_str() {
                Some("success") => Verdict::Fine,
                _ => Verdict::Failed(body["error"].to_string()),
            };
            upstream.ask(&upstream.nado_gateway, request, verdict).await
        }
    });
    let fund = facts.part(&["insuranceFund"], fund.await.map(Some));
    facts.insurance_fund = fund.and_then(|body| {
        Fund::of(vec![Balance {
            asset: "USDT0".into(),
            amount: tidy(number(&body["data"]["insurance"])? / 1e18),
        }])
    });
}

async fn phoenix(upstream: &Upstream, listing: &Listing, facts: &mut Facts) {
    let url = format!(
        "{}/v1/view/exchange/market/{}",
        upstream.phoenix_url,
        native_id(listing)
    );
    let request = upstream.client.get(url);
    let market = upstream.ask(&upstream.phoenix, request, fine).await;
    let names = ["tiers", "fundingIntervalMs", "fundingCap"];
    let market: Option<Value> = facts.part(&names, market.map(Some));
    let Some(market) = market else { return };
    let seconds = moment(&market["fundingIntervalSeconds"]);
    facts.funding_interval_ms = seconds.map(|seconds| seconds * 1_000);
    facts.funding_cap = percent(&market["maxFundingRatePerIntervalPercentage"]);
    facts.tiers = facts.part(&["tiers"], tiers::phoenix(&market));
    facts.tier_unit = Unit::Base;
}

async fn txflow(upstream: &Upstream, listing: &Listing, facts: &mut Facts) {
    facts.funding_interval_ms = Some(HOUR);
    facts.tier_unit = Unit::Base;
    let meta = &listing.info["perpMeta"];
    if meta["useNotionalMargin"] != false {
        // Its tiers go by value, but the table it gives out is often one of
        // sizes, with another leverage than the market has.
        facts.reasons.insert(
            "tiers",
            "TxFlow does not say whether the table it gives out is the one in force for this market",
        );
        return;
    }
    let request = upstream
        .client
        .post(format!("{}/info", upstream.txflow_url))
        .header("x-api-version", txflow::API_VERSION)
        .json(&json!({"type": "perpMetaDetail", "assetName": meta["baseCurrency"]}));
    let verdict = |body: &Value| match body["success"].as_bool() {
        Some(true) => Verdict::Fine,
        _ => Verdict::Failed(body["code"].to_string()),
    };
    let answer = upstream.ask(&upstream.txflow, request, verdict).await;
    let table = answer.and_then(|body: Value| {
        let markets = body["data"]["instruments"].as_array();
        let market = markets.and_then(|markets| {
            let is_it = |market: &&Value| market["perp"]["name"] == meta["name"];
            markets.iter().find(is_it)
        });
        let rows = market.and_then(|market| market["marginTable"]["tiers"].as_array());
        tiers::txflow(rows.map(Vec::as_slice).unwrap_or_default())
    });
    facts.tiers = facts.part(&["tiers"], table);
}

async fn variational(contracts: &Contracts, listing: &Listing, facts: &mut Facts) {
    facts.reasons.insert(
        "tiers",
        "Variational publishes its leverage tiers only as a page of text",
    );
    if native_id(listing).ends_with("-SWAP") {
        facts.reasons.insert(
            "fundingIntervalMs",
            "Variational's swaps pay by a calendar, not every so many hours",
        );
        return;
    }
    let identity = listing.market.identity.as_ref();
    let request = FetchMarketStatsRequest {
        exchange: "variational".into(),
        market_ids: identity.map(|identity| vec![identity.market_id.clone()]),
        fields: Some(vec![MarketStatsFieldName::Funding]),
        params: Value::Null,
    };
    let every = match contracts.inner.statistics.snapshot(request).await {
        Ok(snapshot) => {
            let row = snapshot.markets.first();
            let field = row.and_then(|row| row.fields.get(&MarketStatsFieldName::Funding));
            match field.and_then(|field| field.value.as_ref()) {
                Some(MarketStatsValue::Funding(funding)) => Ok(funding.payment_interval_ms),
                _ => Err(HistoryError::UpstreamData(
                    "Variational did not say how this market settles".into(),
                )),
            }
        }
        Err(error) => Err(HistoryError::UpstreamRequest(error.to_string())),
    };
    let every = facts.part(&["fundingIntervalMs", "fundingCap"], every);
    facts.funding_interval_ms = every.map(|every| every as i64);
    // 2% an hour: <https://docs.variational.io/omni/trading/funding-rates>
    facts.funding_cap = every.map(|every| tidy(0.02 * every as f64 / HOUR as f64));
}
