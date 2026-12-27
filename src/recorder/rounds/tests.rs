use std::collections::{BTreeSet, VecDeque};

use async_trait::async_trait;
use axum::{routing::get, Json, Router};
use parking_lot::Mutex;

use super::*;
use crate::{
    exchanges::{
        open_interest::{Market, Plan},
        traits::MarketStatsSource,
    },
    models::{
        CcxtOhlcv, CcxtOrderBook, CcxtTrade, ExchangeDataCapabilities, FetchMarketStatsRequest,
        FetchOhlcvParams, FetchOrderBookParams, FetchTradesParams, MarketCatalog, MarketIdentity,
        MarketStatsCapabilities, MarketStatsField, MarketStatsFieldName, MarketStatsFieldState,
        MarketStatsSourceFailure, MarketStatsValue, PriceValue, UnifiedMarket, UnifiedMarketInfo,
        UnifiedMarketType,
    },
    realtime::StatisticsRowUpdate,
};

/// Answers what it was given, then a price that counts the calls.
#[derive(Default)]
struct Fake {
    answers: Mutex<VecDeque<Result<MarketStatsSourceSnapshot, ExchangeError>>>,
    calls: Mutex<Vec<FetchMarketStatsParams>>,
    sweep: Option<Sweep>,
}

fn price(amount: f64) -> MarketStatsField {
    MarketStatsField {
        state: MarketStatsFieldState::Available,
        value: Some(MarketStatsValue::Price(PriceValue {
            amount: amount.to_string(),
            base_asset: "BTC".into(),
            quote_asset: "USDT".into(),
        })),
        reason: None,
        exchange_timestamp: None,
        received_timestamp: Some(now_ms()),
        source: None,
    }
}

fn market(native_id: &str) -> UnifiedMarket {
    UnifiedMarket {
        exchange: "phoenix".into(),
        symbol: "BTC/USDT".into(),
        base: "BTC".into(),
        quote: "USDT".into(),
        market_type: UnifiedMarketType::Perp,
        active: true,
        min_order_size: None,
        tick_size: None,
        contract_size: None,
        asset_class: None,
        expiry: None,
        fees: None,
        info: UnifiedMarketInfo::default(),
        identity: Some(MarketIdentity {
            market_id: format!("[\"phoenix\",\"perp\",null,null,\"{native_id}\"]"),
            exchange_market_id: native_id.into(),
            category: None,
            dex: None,
            contract_type: None,
            settle: Some("USDT".into()),
            settlement_asset_id: None,
        }),
    }
}

fn answer(mark: f64) -> MarketStatsSourceSnapshot {
    let now = Instant::now();
    MarketStatsSourceSnapshot {
        rows: vec![MarketStatsRow {
            market: market("BTC"),
            fields: BTreeMap::from([(MarketStatsFieldName::MarkPrice, price(mark))]),
        }],
        catalog_known: true,
        complete_catalogs: BTreeSet::from([UnifiedMarketType::Perp]),
        contexts_valid: true,
        received_at: Some(now),
        field_received_at: HashMap::new(),
        next_poll_at: now + Duration::from_secs(3_600),
        source_failures: Vec::new(),
    }
}

#[async_trait]
impl MarketStatsSource for Fake {
    fn capabilities(&self) -> MarketStatsCapabilities {
        let reason = String::new();
        MarketStatsCapabilities::Unsupported { reason }
    }

    fn open_interest_sweep(&self, _params: &Value) -> Option<&Sweep> {
        self.sweep.as_ref()
    }

    async fn fetch_market_stats(
        &self,
        params: FetchMarketStatsParams,
    ) -> Result<MarketStatsSourceSnapshot, ExchangeError> {
        let mut calls = self.calls.lock();
        calls.push(params);
        let next = self.answers.lock().pop_front();
        next.unwrap_or_else(|| Ok(answer(calls.len() as f64)))
    }
}

#[async_trait]
impl MarketDataExchange for Fake {
    fn id(&self) -> &'static str {
        "phoenix"
    }

    fn capabilities(&self) -> ExchangeDataCapabilities {
        ExchangeDataCapabilities::unsupported()
    }

    fn market_stats_source(&self) -> Option<&dyn MarketStatsSource> {
        Some(self)
    }

    async fn fetch_trades(&self, _: FetchTradesParams) -> Result<Vec<CcxtTrade>, ExchangeError> {
        unreachable!()
    }

    async fn fetch_ohlcv(&self, _: FetchOhlcvParams) -> Result<Vec<CcxtOhlcv>, ExchangeError> {
        unreachable!()
    }

    async fn fetch_order_book(
        &self,
        _: FetchOrderBookParams,
    ) -> Result<CcxtOrderBook, ExchangeError> {
        unreachable!()
    }

    async fn fetch_markets(&self, _: FetchMarketsParams) -> Result<MarketCatalog, ExchangeError> {
        unreachable!()
    }
}

fn poller(fake: &Arc<Fake>, every: i64) -> Poller {
    let mut registry = ExchangeRegistry::new();
    registry.register(fake.clone());
    let request = Request {
        every,
        also: vec![Value::Null],
        ..request(json!({}))
    };
    let statistics = MarketStatsCoordinator::new(Arc::new(registry));
    Poller::new(fake.clone(), statistics, vec![request], Arc::default())
}

fn minute(minutes: i64) -> i64 {
    29_973_600 * MINUTE + minutes * MINUTE
}

fn marks(outcome: &Outcome) -> Vec<f64> {
    let marks = outcome.rows.iter().filter_map(|row| row.mark);
    marks.map(|mark| mark.value).collect()
}

#[test]
fn rounds_start_at_their_place_in_the_minute() {
    let start = minute(0);
    let at = |now: i64, offset| {
        let (slot, wait) = next_round(now, offset);
        (slot - start, now - start + wait.as_millis() as i64)
    };
    assert_eq!(at(start + 1, 0), (MINUTE, MINUTE));
    assert_eq!(at(start - 1, 0), (0, 0));
    // This minute's turn is still to come; at that moment it is the next one's.
    assert_eq!(at(start + 1, 12_000), (0, 12_000));
    assert_eq!(at(start + 12_000, 12_000), (MINUTE, 72_000));
    // A round that took too long costs the minutes it ran into, no more.
    assert_eq!(at(start + 75_000, 12_000), (2 * MINUTE, 132_000));

    let plan = plan();
    let last = SPREAD * (plan.len() as i64 - 1) / plan.len() as i64;
    assert!(last < 40_000);
    let names: BTreeSet<_> = plan.iter().map(|(id, _)| *id).collect();
    assert_eq!(names.len(), 13);
}

#[tokio::test(start_paused = true)]
async fn a_viewers_observation_stands_for_a_round_for_45_seconds() {
    let fake = Arc::new(Fake::default());
    let mut poller = poller(&fake, 1);
    // A viewer who names no parameters, as Lattice does.
    let viewer = FetchMarketStatsRequest {
        exchange: "phoenix".into(),
        market_ids: None,
        fields: Some(vec![MarketStatsFieldName::MarkPrice]),
        params: Value::Null,
    };
    poller.statistics.snapshot(viewer).await.unwrap();
    assert_eq!(fake.calls.lock().len(), 1);

    tokio::time::advance(Duration::from_secs(45)).await;
    assert_eq!(marks(&poller.round(minute(0)).await), [1.0]);
    assert_eq!(fake.calls.lock().len(), 1);
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(marks(&poller.round(minute(1)).await), [2.0]);
    let calls = fake.calls.lock();
    assert_eq!(calls.len(), 2);
    assert!(calls[1].include_bulk && calls[1].open_interest_market_ids.is_empty());
    drop(calls);
    // The recorder's own request is no viewer: nobody polls for it.
    tokio::time::advance(Duration::from_secs(4_000)).await;
    tokio::task::yield_now().await;
    assert_eq!(fake.calls.lock().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_refusal_halves_the_requests_for_an_hour() {
    let refusals = [
        Err(ExchangeError::UpstreamRateLimited("nado".into())),
        Err(ExchangeError::UpstreamRequest(
            "Phoenix returned HTTP 429 Too Many Requests".into(),
        )),
        // Only a part of the answer was refused; the rest counts.
        Ok(MarketStatsSourceSnapshot {
            source_failures: vec![MarketStatsSourceFailure {
                source: "funding".into(),
                reason: "upstream-failure".into(),
                message: "upstream request failed: nado: [RateLimitExceeded] slow down".into(),
            }],
            ..answer(7.0)
        }),
    ];
    for refusal in refusals {
        let fake = Arc::new(Fake::default());
        let mut poller = poller(&fake, 1);
        let is_partial = refusal.is_ok();
        poller.round(minute(-1)).await;
        fake.answers.lock().push_back(refusal);
        let outcome = poller.round(minute(0)).await;
        assert_eq!(outcome.failures.len(), 1);
        assert_eq!(outcome.rows.len(), usize::from(is_partial));
        fake.calls.lock().clear();
        for minutes in 1..60 {
            let outcome = poller.round(minute(minutes)).await;
            // A minute without a request is empty, never a repeated value.
            assert_eq!(outcome.rows.len() as i64, 1 - minutes % 2);
            assert!(outcome.failures.is_empty());
        }
        assert_eq!(fake.calls.lock().len(), 29);
        poller.round(minute(60)).await;
        poller.round(minute(61)).await;
        assert_eq!(fake.calls.lock().len(), 31);
    }
}

#[tokio::test(start_paused = true)]
async fn nothing_is_asked_for_as_long_as_a_refusal_says() {
    let refusals = [
        (
            "binance: [DDoSProtection] binance 418 I'm a teapot; retry after 300s",
            true,
        ),
        (
            "nado: [RateLimitExceeded] nado 429; retry after 300s",
            false,
        ),
    ];
    for (message, is_ban) in refusals {
        let fake = Arc::new(Fake::default());
        let mut poller = poller(&fake, 1);
        let refusal = ExchangeError::UpstreamRequest(message.into());
        fake.answers.lock().push_back(Err(refusal));
        poller.round(minute(0)).await;
        assert_eq!(poller.ban.until().is_some(), is_ban);
        for minutes in 1..5 {
            tokio::time::advance(Duration::from_secs(60)).await;
            let outcome = poller.round(minute(minutes)).await;
            assert!(outcome.rows.is_empty());
            assert_eq!(outcome.failures.len(), usize::from(is_ban));
            assert_eq!(fake.calls.lock().len(), 1, "minute {minutes}");
        }
        tokio::time::advance(Duration::from_secs(120)).await;
        assert_eq!(poller.round(minute(6)).await.rows.len(), 1);
        assert_eq!(fake.calls.lock().len(), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn during_a_ban_viewers_go_on_and_their_figures_are_recorded() {
    let sweep = Sweep::new(Plan {
        source: "test:openInterest",
        url: "http://127.0.0.1:1".into(),
        largest: 0,
        timeout: Duration::from_secs(5),
    })
    .unwrap();
    let fake = Arc::new(Fake {
        sweep: Some(sweep.clone()),
        ..Fake::default()
    });
    let mut poller = poller(&fake, 1);
    poller.ban.banned(Some(Duration::from_secs(300)));
    assert!(sweep.is_held());
    let viewer = FetchMarketStatsRequest {
        exchange: "phoenix".into(),
        market_ids: None,
        fields: Some(vec![MarketStatsFieldName::MarkPrice]),
        params: Value::Null,
    };
    poller.statistics.snapshot(viewer).await.unwrap();
    assert_eq!(marks(&poller.round(minute(0)).await), [1.0]);
    assert_eq!(fake.calls.lock().len(), 1);
    assert!(!sweep.is_held());
    let viewers = sweep.hold();
    poller.round(minute(1)).await;
    assert!(sweep.is_held());
    drop(viewers);
    tokio::time::advance(Duration::from_secs(300)).await;
    poller.round(minute(5)).await;
    assert!(sweep.is_held());
}

#[tokio::test(start_paused = true)]
async fn another_failure_keeps_the_pace() {
    let fake = Arc::new(Fake::default());
    let mut poller = poller(&fake, 5);
    // Without an answer yet it does not wait for its turn.
    let outage = || Err(ExchangeError::UpstreamRequest("HTTP 503".into()));
    fake.answers.lock().extend([outage()]);
    assert_eq!(poller.round(minute(1)).await.failures.len(), 1);
    assert_eq!(poller.round(minute(2)).await.rows.len(), 1);
    for minutes in 3..15 {
        poller.round(minute(minutes)).await;
    }
    // Then in minutes 5 and 10.
    assert_eq!(fake.calls.lock().len(), 4);
}

#[tokio::test]
async fn open_interest_of_the_sweep_joins_every_round() {
    let body = json!({"openInterest": "12.5", "symbol": "BTC"});
    let app = Router::new().route("/oi", get(move || async move { Json(body) }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/oi", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    let sweep = Sweep::new(Plan {
        source: "test:openInterest",
        url,
        largest: 0,
        timeout: Duration::from_secs(5),
    })
    .unwrap();
    let fake = Arc::new(Fake {
        sweep: Some(sweep.clone()),
        ..Fake::default()
    });
    let mut poller = poller(&fake, 5);
    assert!(sweep.is_held());
    let first = poller.round(minute(0)).await;
    assert_eq!(first.rows[0].open_interest, None);
    sweep.list(vec![Market {
        id: "BTC".into(),
        volume: 1.0,
        usd_per_contract: None,
    }]);
    while sweep.reading("BTC").is_none() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // No request is due, and still the value goes into this minute.
    let second = poller.round(minute(1)).await;
    assert_eq!(fake.calls.lock().len(), 1);
    let read = second.rows[0].open_interest.unwrap();
    assert_eq!((read.coins, read.dollars), (Some(12.5), None));
    let received = sweep.reading("BTC").unwrap().received_timestamp;
    assert_eq!(read.received_at, received as i64);
    // The price is the one of the first round, with its receipt.
    assert_eq!(second.rows[0].mark, first.rows[0].mark);
    drop(poller);
    assert!(!sweep.is_held());
}

#[test]
fn values_from_a_socket_survive_a_new_list_of_markets() {
    let mut newest = Newest::default();
    let update = |native_id: &str, mark| StatisticsUpdate {
        rows: vec![StatisticsRowUpdate {
            market_id: market(native_id).identity.unwrap().market_id,
            fields: BTreeMap::from([(MarketStatsFieldName::MarkPrice, price(mark))]),
            received_at: Instant::now(),
        }],
    };
    newest.list(vec![market("BTC"), market("OLD")]);
    newest.update(&update("BTC", 1.0));
    newest.update(&update("NEW", 2.0));
    newest.list(vec![market("NEW"), market("BTC")]);
    newest.update(&update("NEW", 3.0));
    newest.update(&update("OLD", 4.0));
    let rows: Vec<_> = newest
        .rows
        .iter()
        .filter_map(RoundRow::from_stats)
        .collect();
    let mark = |place: usize| {
        let row = &rows[place];
        (row.identity.native_id.as_str(), row.mark.unwrap().value)
    };
    assert_eq!(
        (rows.len(), mark(0), mark(1)),
        (2, ("NEW", 3.0), ("BTC", 1.0))
    );
}
