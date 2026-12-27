use std::collections::HashMap;

use async_trait::async_trait;
use axum::http::Uri;
use serde_json::Value;

use super::*;
use crate::{
    events::Readers,
    exchanges::traits::{ExchangeError, MarketDataExchange},
    models::{
        CcxtOhlcv, CcxtOrderBook, CcxtTrade, ExchangeDataCapabilities, FetchOhlcvParams,
        FetchOrderBookParams, FetchTradesParams, MarketCatalog, UnifiedMarket, UnifiedMarketInfo,
        UnifiedMarketType,
    },
    recorder::RecorderConfig,
};

/// 27 December 2026, 13:05 UTC: five minutes into Lighter's upgrade.
const NOW: u64 = 1_798_376_700_000;

/// Bases with a market against USDT.
struct Exchange(&'static str, &'static [&'static str]);

#[async_trait]
impl MarketDataExchange for Exchange {
    fn id(&self) -> &'static str {
        self.0
    }

    fn capabilities(&self) -> ExchangeDataCapabilities {
        ExchangeDataCapabilities::unsupported()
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
        let markets = self.1.iter().map(|base| UnifiedMarket {
            exchange: self.0.into(),
            symbol: format!("{base}/USDT"),
            base: base.to_string(),
            quote: "USDT".into(),
            market_type: UnifiedMarketType::Spot,
            asset_class: None,
            expiry: None,
            active: true,
            min_order_size: None,
            tick_size: None,
            contract_size: None,
            fees: None,
            info: UnifiedMarketInfo::default(),
            identity: None,
        });
        Ok(MarketCatalog {
            markets: markets.collect(),
            timestamp: 1,
        })
    }
}

/// Every host at one address, by host and path.
#[derive(Clone, Default)]
struct Pages(Arc<Mutex<HashMap<String, String>>>);

impl Pages {
    async fn serve(&self) -> String {
        let pages = self.clone();
        let respond = move |uri: Uri| async move {
            let page = uri.path_and_query().map_or("", |path| path.as_str());
            let body = pages.0.lock().get(page.trim_start_matches('/')).cloned();
            body.ok_or(StatusCode::BAD_GATEWAY)
        };
        serve(Router::new().fallback(respond)).await
    }

    fn set(&self, page: &str, body: impl ToString) {
        self.0.lock().insert(page.into(), body.to_string());
    }
}

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    base
}

fn venue(id: &str) -> &'static Venue {
    VENUES.iter().find(|venue| venue.id == id).unwrap()
}

struct Bench {
    pages: Pages,
    events: Events,
    recorder: Recorder,
    status: ExchangeStatus,
    base: String,
}

impl Bench {
    async fn start(pages: Pages, config: RecorderConfig, on: bool) -> Self {
        let mut registry = ExchangeRegistry::new();
        registry.register(Arc::new(Exchange("kucoin", &["TON", "BTC"])));
        registry.register(Arc::new(Exchange("aster", &["BTC"])));
        registry.register(Arc::new(Exchange("bybit", &["BTC"])));
        let registry = Arc::new(registry);
        let recorder = Recorder::start(config).await;
        let readers = on.then(Readers::default);
        let events = Events::start(readers, &recorder, registry.clone()).await;
        let base = Some(pages.serve().await);
        let status = ExchangeStatus::new(&events, &recorder, registry, base).await;
        let status = status.unwrap();
        let app = router(status.clone()).merge(crate::events::router(events.clone()));
        Self {
            pages,
            events,
            recorder,
            status,
            base: serve(app).await,
        }
    }

    async fn read(&self, id: &str) -> bool {
        let read = venue(id).read(&self.status.inner.http, NOW).await;
        self.status.take_status(venue(id), read).await
    }

    async fn get(&self, path: &str) -> (u16, Value) {
        let url = format!("{}{path}", self.base);
        let response = reqwest::get(url).await.unwrap();
        (response.status().as_u16(), response.json().await.unwrap())
    }

    async fn exchange(&self, id: &str) -> Value {
        let (code, body) = self.get("/v1/exchange-status").await;
        assert_eq!(code, 200);
        let rows = body["exchanges"].as_array().unwrap();
        rows.iter()
            .find(|row| row["exchange"] == id)
            .unwrap()
            .clone()
    }

    async fn stop(self) {
        self.status.stop();
        self.events.stop().await;
        self.recorder.stop().await;
    }
}

const SPOT: &str = "api.kucoin.com/api/v1/status";
const FUTURES: &str = "api-futures.kucoin.com/api/v1/status";
const CURRENCIES: &str = "api.kucoin.com/api/v3/currencies";

fn says(status: &str, message: &str) -> Value {
    json!({"code": "200000", "data": {"status": status, "msg": message}})
}

#[tokio::test]
async fn kucoin_going_from_open_to_close_is_one_event() {
    let pages = Pages::default();
    pages.set(SPOT, says("open", ""));
    pages.set(FUTURES, says("open", ""));
    let bench = Bench::start(pages, RecorderConfig::default(), true).await;
    let kucoin = bench.exchange("kucoin").await;
    assert_eq!(
        (&kucoin["state"], &kucoin["reported"], &kucoin["checkedAt"]),
        (&json!("unknown"), &json!(true), &Value::Null)
    );
    assert!(bench.read("kucoin").await);
    let kucoin = bench.exchange("kucoin").await;
    assert_eq!(
        (&kucoin["state"], &kucoin["since"], &kucoin["message"]),
        (&json!("normal"), &Value::Null, &Value::Null)
    );

    bench
        .pages
        .set(FUTURES, says("close", "Upgrade of the matching engine"));
    assert!(!bench.read("kucoin").await, "the next read decides");
    assert_eq!(bench.exchange("kucoin").await["state"], "normal");
    for _ in 0..3 {
        assert!(bench.read("kucoin").await);
    }
    let kucoin = bench.exchange("kucoin").await;
    assert_eq!(kucoin["state"], "maintenance");
    assert_eq!(kucoin["message"], "Futures: Upgrade of the matching engine");
    let (_, body) = bench.get("/v1/events?kinds=status").await;
    let events = body["events"].as_array().unwrap();
    assert_eq!(events.len(), 1, "{events:?}");
    let event = &events[0];
    assert_eq!(event["title"], "KuCoin is not available");
    assert_eq!(event["detail"], "Futures: Upgrade of the matching engine");
    assert_eq!(
        (&event["exchange"], &event["topic"], &event["importance"]),
        (&json!("kucoin"), &json!("maintenance"), &json!("high"))
    );
    assert_eq!(event["at"], kucoin["since"]);
    assert!(event["seenAt"].is_u64());

    // Not reached is not closed, and not open either.
    bench.pages.0.lock().remove(SPOT);
    bench.read("kucoin").await;
    bench.read("kucoin").await;
    let kucoin = bench.exchange("kucoin").await;
    assert_eq!(
        (&kucoin["state"], &kucoin["message"]),
        (&json!("unknown"), &Value::Null)
    );
    let (_, body) = bench.get("/v1/events?kinds=status").await;
    assert_eq!(body["total"], 1);
    assert_eq!(body["sources"][0]["stale"], true);

    // One that publishes nothing is never called normal.
    let aster = bench.exchange("aster").await;
    assert_eq!(
        aster,
        json!({"exchange": "aster", "state": "unknown", "reported": false, "message": null,
            "since": null, "checkedAt": null, "lastDataAt": null, "transfers": null})
    );
    assert_eq!(bench.get("/v1/exchange-status?x=1").await.0, 400);
    bench.stop().await;

    let off = Bench::start(Pages::default(), RecorderConfig::default(), false).await;
    let (code, body) = off.get("/v1/exchange-status").await;
    assert_eq!((code, &body["code"]), (503, &json!("EVENTS_OFF")));
    off.stop().await;
}

fn currency(name: &str, network: &str, deposit: bool, withdraw: bool) -> Value {
    json!({"currency": name, "chains": [{"chainName": network,
        "isDepositEnabled": deposit, "isWithdrawEnabled": withdraw}]})
}

#[tokio::test]
async fn a_halted_coin_is_listed_and_said_once_also_over_a_restart() {
    let folder = std::env::temp_dir().join(format!("ferris-status-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&folder);
    let config = || RecorderConfig {
        path: Some(folder.clone()),
        ..RecorderConfig::default()
    };
    let list = |withdraw: bool| {
        json!({"code": "200000", "data": [
            currency("USDT", "TON", true, withdraw),
            currency("TON", "TON", true, withdraw),
            currency("BTC", "BTC", true, true),
            // No market has it any more.
            currency("LOKI", "TON", false, withdraw),
            {"currency": "GONE", "chains": null},
        ]})
    };
    let pages = Pages::default();
    pages.set(SPOT, says("open", ""));
    pages.set(FUTURES, says("open", ""));
    pages.set(CURRENCIES, list(true));
    let kucoin = venue("kucoin");
    let read = async |bench: &Bench, coins: &mut Coins| {
        let read = bench.status.read_transfers(kucoin).await;
        bench.status.take_transfers(kucoin, coins, read).await
    };

    let bench = Bench::start(pages.clone(), config(), true).await;
    let mut coins = Coins::default();
    assert!(read(&bench, &mut coins).await);
    bench.read("kucoin").await;
    let transfers = &bench.exchange("kucoin").await["transfers"];
    assert_eq!(
        (&transfers["stale"], &transfers["halted"]),
        (&json!(false), &json!([]))
    );
    pages.set(CURRENCIES, list(false));
    pages.set(SPOT, says("cancelonly", ""));
    assert!(!read(&bench, &mut coins).await);
    bench.stop().await;

    // It stopped for good while the server was away.
    let bench = Bench::start(pages.clone(), config(), true).await;
    let mut coins: Coins = bench.status.kept("kucoin/transfers").await.unwrap();
    for _ in 0..3 {
        read(&bench, &mut coins).await;
        bench.read("kucoin").await;
    }
    let row = bench.exchange("kucoin").await;
    assert_eq!(
        row["transfers"]["halted"],
        json!([
            {"asset": "TON", "network": "TON", "deposit": true, "withdraw": false},
            {"asset": "USDT", "network": "TON", "deposit": true, "withdraw": false},
        ])
    );
    assert_eq!(
        (&row["state"], &row["message"]),
        (&json!("limited"), &json!("Spot: cancel only"))
    );
    let (_, body) = bench.get("/v1/events?kinds=status,transfer").await;
    let events = body["events"].as_array().unwrap();
    let mut titles: Vec<_> = events.iter().map(|event| event["title"].as_str()).collect();
    titles.sort();
    assert_eq!(
        titles,
        [
            Some("KuCoin stopped withdrawals of TON, USDT on TON"),
            Some("KuCoin works only in part")
        ]
    );
    let transfer = events.iter().find(|event| event["kind"] == "transfer");
    // By the names of `crate::coins`: Toncoin was renamed.
    assert_eq!(transfer.unwrap()["assets"], json!(["GRAM", "USDT"]));

    // The list stays when the next read fails, and says so.
    pages.0.lock().remove(CURRENCIES);
    read(&bench, &mut coins).await;
    let transfers = &bench.exchange("kucoin").await["transfers"];
    assert_eq!(transfers["stale"], true);
    assert_eq!(transfers["halted"].as_array().unwrap().len(), 2);
    bench.stop().await;
    let _ = std::fs::remove_dir_all(&folder);
}

/// What each page says, from the words its exchange documents.
#[tokio::test]
async fn every_exchange_s_words_are_understood() {
    let pages = Pages::default();
    let http = Http {
        client: sources::client("test").unwrap(),
        base: Some(pages.serve().await),
    };
    let atlassian = |indicator: &str, incidents: Value, planned: Value| {
        json!({"status": {"indicator": indicator, "description": "Partial System Outage"},
            "incidents": incidents, "scheduled_maintenances": planned})
    };
    let better = |state: &str, resource: &str| {
        let report = |title: &str, start: &str, end: Value, state: &str| {
            json!({"type": "status_report", "attributes": {"title": title,
                "starts_at": start, "ends_at": end, "aggregate_state": state}})
        };
        json!({"data": {"attributes": {"aggregate_state": state}}, "included": [
            {"type": "status_page_section", "attributes": {"name": "Mainnet"}},
            {"type": "status_page_resource", "attributes": {"status": resource}},
            report("Next week", "2027-01-03T13:00:00.000Z", Value::Null, "maintenance"),
            report("Last week", "2026-12-23T17:15:00.000Z", json!("2026-12-23T17:17:00.000Z"),
                "resolved"),
            report("Network Upgrade", "2026-12-27T13:00:00.000Z",
                json!("2026-12-27T13:20:00.000Z"), "maintenance"),
        ]})
    };
    let bybit = |state: &str, begin: u64, end: u64| {
        json!({"retCode": 0, "result": {"list": [{"title": "Upgrade", "state": state,
            "begin": begin.to_string(), "end": end.to_string(), "env": 1}]}})
    };
    let hour = 3_600_000;
    let hyperliquid = "hyperliquid.statuspage.io/api/v2/summary.json";
    let lighter = "status.lighter.xyz/index.json";
    let variational = "status.variational.io/index.json";
    let bybit_page = "api.bybit.com/v5/system/status";
    let bitfinex = "api-pub.bitfinex.com/v2/platform/status";
    let nado = "gateway.prod.nado.xyz/v1/query?type=status";
    let binance = "api.binance.com/sapi/v1/system/status";
    let none = json!([]);
    use State::*;
    let cases: Vec<(&str, &str, Value, Option<(State, Option<&str>)>)> = vec![
        (
            "binance",
            binance,
            json!({"status": 0, "msg": "normal"}),
            Some((Normal, None)),
        ),
        (
            "binance",
            binance,
            json!({"status": 1, "msg": "system maintenance"}),
            Some((Maintenance, Some("system maintenance"))),
        ),
        ("binance", binance, json!({"status": 7, "msg": "?"}), None),
        (
            "bybit",
            bybit_page,
            json!({"retCode": 0, "result": {"list": []}}),
            Some((Normal, None)),
        ),
        (
            "bybit",
            bybit_page,
            bybit("ongoing", NOW - hour, NOW - 1),
            Some((Maintenance, Some("Upgrade"))),
        ),
        // Said in advance, and over.
        (
            "bybit",
            bybit_page,
            bybit("scheduled", NOW + hour, NOW + 2 * hour),
            Some((Normal, None)),
        ),
        (
            "bybit",
            bybit_page,
            bybit("completed", NOW - hour, NOW + hour),
            Some((Normal, None)),
        ),
        (
            "bybit",
            bybit_page,
            json!({"retCode": 10006, "result": {"list": []}}),
            None,
        ),
        ("bitfinex", bitfinex, json!([1]), Some((Normal, None))),
        (
            "bitfinex",
            bitfinex,
            json!([0]),
            Some((Maintenance, Some("Maintenance"))),
        ),
        (
            "bitfinex",
            bitfinex,
            json!(["error", 11010, "ratelimit"]),
            None,
        ),
        (
            "nado",
            nado,
            json!({"status": "success", "data": "active"}),
            Some((Normal, None)),
        ),
        (
            "nado",
            nado,
            json!({"status": "success", "data": "sequencer_initializing"}),
            Some((Maintenance, Some("sequencer initializing"))),
        ),
        (
            "hyperliquid",
            hyperliquid,
            atlassian("none", none.clone(), none.clone()),
            Some((Normal, None)),
        ),
        (
            "hyperliquid",
            hyperliquid,
            atlassian(
                "minor",
                json!([{"name": "Over", "status": "resolved"},
                {"name": "API delays", "status": "identified"}]),
                none.clone(),
            ),
            Some((Limited, Some("API delays"))),
        ),
        (
            "hyperliquid",
            hyperliquid,
            atlassian("critical", none.clone(), none.clone()),
            Some((Maintenance, Some("Partial System Outage"))),
        ),
        (
            "hyperliquid",
            hyperliquid,
            atlassian(
                "maintenance",
                none.clone(),
                json!([
                {"name": "Later", "status": "scheduled"}, {"name": "Now", "status": "in_progress"}]),
            ),
            Some((Maintenance, Some("Now"))),
        ),
        (
            "lighterxyz",
            lighter,
            better("operational", "operational"),
            Some((Normal, None)),
        ),
        (
            "lighterxyz",
            lighter,
            better("maintenance", "maintenance"),
            Some((Maintenance, Some("Network Upgrade"))),
        ),
        // Work during which everything goes on.
        (
            "variational",
            variational,
            better("maintenance", "operational"),
            Some((Normal, Some("Network Upgrade"))),
        ),
        (
            "variational",
            variational,
            better("degraded", "degraded"),
            Some((Limited, Some("Network Upgrade"))),
        ),
        (
            "variational",
            variational,
            better("???", "operational"),
            None,
        ),
    ];
    for (id, page, body, expected) in cases {
        pages.set(page, &body);
        let read = venue(id).read(&http, NOW).await.ok();
        let read = read.map(|read| (read.state, read.message));
        let expected = expected.map(|(state, message)| (state, message.map(String::from)));
        assert_eq!(read, expected, "{id}: {body}");
    }
}

#[tokio::test]
async fn coins_are_told_by_their_names_and_networks() {
    let pages = Pages::default();
    pages.set(
        "api-pub.bitfinex.com/v2/conf/\
            pub:info:tx:status,pub:map:tx:method,pub:map:currency:sym",
        json!([
            [
                ["TETHERUSE", 1, 0, null],
                ["ZCASH", 0, 0, null],
                ["NOBODYS", 0, 0]
            ],
            [["TETHERUSE", ["UST"]], ["ZCASH", ["ZEC"]]],
            [["UST", "USDt"]]
        ]),
    );
    pages.set(
        "omni.apex.exchange/api/v3/symbols",
        json!({"data": {"spotConfig": {"multiChain": {"chains": [
            {"chain": "TRON", "stopDeposit": true, "stopWithdraw": true,
                "tokens": [{"token": "USDT", "depositDisable": false, "withdrawEnable": true}]},
            {"chain": "Ethereum", "stopDeposit": false, "stopWithdraw": false,
                "tokens": [{"token": "ETH", "depositDisable": false, "withdrawEnable": true},
                    {"token": "MNT", "depositDisable": true, "withdrawEnable": true}]},
        ]}}}}),
    );
    pages.set(
        "gateway.prod.nado.xyz/v2/assets",
        json!([
            {"symbol": "USDT0", "market_type": null, "can_deposit": true, "can_withdraw": false},
            {"symbol": "BTC-PERP", "market_type": "perp", "can_deposit": false, "can_withdraw": false}
        ]),
    );
    let http = Http {
        client: sources::client("test").unwrap(),
        base: Some(pages.serve().await),
    };
    let mut found = Vec::new();
    for exchange in ["bitfinex", "apex", "nado"] {
        for ((coin, network), works) in transfers::read(&http, exchange).await.unwrap() {
            found.push(format!(
                "{coin} {network} {} {}",
                works.deposit, works.withdraw
            ));
        }
    }
    assert_eq!(
        found,
        [
            "USDT TETHERUSE true false",
            "ZEC ZCASH false false",
            "ETH Ethereum true true",
            "MNT Ethereum false true",
            "USDT TRON false false",
            "USDT0 Ink true false",
        ]
    );
}
