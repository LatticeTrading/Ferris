//! Ethos proxy coverage over a loopback fixture of the Ethos API v2. Payload
//! shapes follow the live API as observed on 2026-12-20.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use ferris_market_data_backend::{
    ethos::{self, EthosConfig, EthosService},
    exchanges::{
        registry::ExchangeRegistry,
        traits::{ExchangeError, MarketDataExchange},
    },
    models::{
        CcxtOhlcv, CcxtOrderBook, CcxtTrade, ExchangeDataCapabilities, FetchMarketsParams,
        FetchOhlcvParams, FetchOrderBookParams, FetchTradesParams, MarketCatalog,
    },
    recorder::{Recorder, RecorderConfig},
};
use serde_json::{json, Value};

#[derive(Default)]
struct Upstream {
    /// `path?query` of each request, and its `X-Ethos-Client` header.
    calls: Mutex<Vec<(String, Option<String>)>>,
    /// Requests are not answered while a test holds this for writing.
    gate: tokio::sync::RwLock<()>,
}

impl Upstream {
    fn paths(&self) -> Vec<String> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .map(|c| c.0.clone())
            .collect()
    }
}

fn user(profile_id: u64, name: &str, score: u32) -> Value {
    json!({
        "id": profile_id * 10, "profileId": profile_id, "displayName": name,
        "username": name.to_lowercase(), "avatarUrl": "https://example.com/a.jpg",
        "score": score, "status": "ACTIVE",
        "userkeys": [format!("profileId:{profile_id}"), format!("service:x.com:{profile_id}")],
        "xpTotal": 7039, "xpStreakDays": 5, "influenceFactor": 6,
        "influenceFactorPercentile": 1, "humanVerificationStatus": "VERIFIED",
        "links": {
            "profile": format!("https://app.ethos.network/profile/x/{name}"),
            "scoreBreakdown": format!("https://app.ethos.network/profile/x/{name}/score")
        },
        "stats": {
            "holdingsWei": "2500000000000000000",
            "review": {"received": {"negative": 1, "neutral": 2, "positive": 3}},
            "vouchTotals": [{
                "balance": {"given": "0", "received": "11800000000000000"},
                "count": {"given": 0, "received": 1},
                "token": {"address": null, "decimals": 18, "id": "eth"}
            }]
        }
    })
}

/// Somebody Ethos knows only by these keys.
fn without_profile(mut person: Value, userkeys: &[&str]) -> Value {
    person["profileId"] = Value::Null;
    person["userkeys"] = json!(userkeys);
    person
}

/// The market about the X account 77, which has no Ethos profile.
fn market_without_profile() -> Value {
    let mut market = market(13, 0, "Jeff", "1000000000000000000", "99000000000000000000");
    market["userkey"] = json!("service:x.com:77");
    market["subject"] = without_profile(
        user(0, "Jeff", 1997),
        &["service:x.com:77", "address:0xAbCd"],
    );
    market
}

fn market(id: u64, profile_id: u64, name: &str, volume_24h: &str, backing: &str) -> Value {
    json!({
        "id": id, "marketOnchainId": id, "userkey": format!("profileId:{profile_id}"),
        "subject": user(profile_id, name, 1406),
        "creatorAddress": "0xDf7d51D8B3D7d96165A4eE5BeD5c573A5F1Cc3ed",
        "trustPrice": "414499158014997374", "distrustPrice": "585500841985002625",
        "trustSupply": "114613370693262343728", "distrustSupply": "158589370393588856283",
        "poolBacking": backing, "volumeTotalCredits": "7081040208629956785798",
        "volume24hCredits": volume_24h, "priceChange24hPercent": -14.8,
        "createdAt": "2026-10-17T16:35:13.000Z"
    })
}

fn markets_page(cursor: Option<u64>) -> Value {
    match cursor {
        None => json!({
            "nextCursor": 2,
            "values": [
                market(20, 21086, "Brandon", "28990352557441974405", "48564680055170737464"),
                market(28, 23591, "Batu", "0", "43490080019130474000"),
            ]
        }),
        Some(_) => json!({
            "nextCursor": null,
            "values": [
                market(19, 28398, "Biti", "37354346503700088355", "33659789766109280989"),
                market_without_profile(),
            ]
        }),
    }
}

fn trade(id: u64) -> Value {
    json!({
        "id": id, "type": "SELL", "traderAddress": "0x77ff",
        "trader": user(32224, "ZET", 1820), "isPositive": false,
        "paymentAmount": "3000000000000000000", "tokenAmount": "6000000000000000000",
        "createdAt": "2026-12-19T21:11:26.000Z"
    })
}

fn not_found(message: &str, code: &str) -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({"message": message, "code": "NOT_FOUND", "data": {"code": code, "httpStatus": 404}})),
    )
        .into_response()
}

async fn mock(
    State(upstream): State<Arc<Upstream>>,
    Path(path): Path<String>,
    Query(query): Query<Vec<(String, String)>>,
    headers: HeaderMap,
) -> Response {
    let q: Vec<String> = query.iter().map(|(k, v)| format!("{k}={v}")).collect();
    let client = headers
        .get("x-ethos-client")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    upstream
        .calls
        .lock()
        .unwrap()
        .push((format!("/{path}?{}", q.join("&")), client));
    let _open = upstream.gate.read().await;
    let param = |name: &str| {
        query
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
    };
    let body = match path.as_str() {
        "markets-v2" => markets_page(param("cursor").and_then(|c| c.parse().ok())),
        "markets-v2/20" => market(20, 21086, "Brandon", "1", "2"),
        "markets-v2/20/holder-count" => json!({"count": 4}),
        "markets-v2/20/price-history" => json!({
            "duration": param("duration"), "metric": "price", "side": param("side"),
            "values": [
                {"timeBucket": "2026-12-18T00:00:00.000Z", "open": 0.5, "high": 0.6, "low": 0.4, "close": 0.55},
                {"timeBucket": "garbage", "open": 0.5, "high": 0.6, "low": 0.4, "close": 0.55},
                {"timeBucket": "2026-12-18T01:00:00.000Z", "open": 0.55, "high": 0.55, "low": 0.55, "close": 0.55}
            ]
        }),
        "markets-v2/20/trade-history" | "markets-v2/all-trade-history" => {
            json!({"nextCursor": 1375, "values": [trade(1376)]})
        }
        "exchange-rates/whuf-price-in-usd" => json!({"price": 0.643}),
        "exchange-rates/eth-price-in-usd" => json!({"price": 1551.7}),
        "stats/score-distribution" => json!({
            "distribution": [{"level": "known", "profileCount": 1631, "nonProfileCount": 1891}],
            "totals": {"totalUsers": 3522, "totalProfiles": 1631, "totalNonProfiles": 1891}
        }),
        "user/by/x/Brandon" | "user/by/profile-id/21086" => user(21086, "Brandon", 1406),
        "user/by/x/Jeff" => without_profile(user(0, "Jeff", 1997), &["service:x.com:77"]),
        "user/by/address/0xabcd" => without_profile(user(0, "Jeff", 1997), &["address:0xabcd"]),
        "user/by/x/Stranger" => without_profile(
            user(0, "Stranger", 1200),
            &["service:x.com:78", "address:0xef"],
        ),
        "user/by/profile-id/28398" => {
            let mut biti = user(28398, "Biti", 1406);
            biti["userkeys"] = json!([]);
            biti
        }
        // By their numeric ids, as the table of coins has them.
        "user/by/x/1527020295059648513" => without_profile(
            user(0, "HyperliquidX", 2096),
            &["service:x.com:1527020295059648513"],
        ),
        "user/by/x/1622260212798291972" | "user/by/x/984188226826010624" => {
            without_profile(user(0, "chameleon_jeff", 1997), &["service:x.com:77"])
        }
        "user/by/x/867100084248469505" | "user/by/x/952921795316912133" => {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
        "user/by/x/nobody" => return not_found("User not found", "USER_NOT_FOUND"),
        "score/history" => json!([
            {"date": "2026-12-13T06:00:00.000Z", "score": 1481},
            {"date": "2026-12-13T12:00:00.000Z", "score": 1406}
        ]),
        "users/search" if param("query").as_deref() == Some("br") => {
            return (
                StatusCode::TOO_MANY_REQUESTS,
                Json(
                    json!({"message": "Search took too long. Try a more specific query.",
                    "code": "TOO_MANY_REQUESTS", "data": {"code": "SEARCH_TIMED_OUT"}}),
                ),
            )
                .into_response();
        }
        "users/search" if param("query").as_deref() == Some("jeff") => {
            json!({"total": 2, "values": [
                without_profile(user(0, "Jeff", 1997), &["service:x.com:77"]),
                without_profile(user(0, "Stranger", 1200), &["service:x.com:78"]),
            ]})
        }
        "users/search" => json!({"total": 1, "values": [user(21086, "Brandon", 1406)]}),
        "markets" => json!({"values": [], "total": 243, "limit": 1, "offset": 0}),
        _ => return not_found("Not found", "NOT_FOUND"),
    };
    Json(body).into_response()
}

/// One coin's perpetual, and a stock's whose ticker is a coin's too.
struct Exchange;

fn unsupported<T>() -> Result<T, ExchangeError> {
    Err(ExchangeError::UnsupportedFeature("not here".into()))
}

fn listed(name: &str, class: &str) -> (String, Value) {
    let id = json!(["phoenix", "perp", null, null, name]).to_string();
    let market = json!({
        "exchange": "phoenix", "symbol": format!("{name}/USD"), "base": name, "quote": "USD",
        "type": "perp", "assetClass": class, "expiry": null, "active": true, "info": {},
        "marketId": id, "exchangeMarketId": name, "category": null, "dex": null,
        "contractType": null, "settle": null, "settlementAssetId": null,
    });
    (id, market)
}

#[async_trait]
impl MarketDataExchange for Exchange {
    fn id(&self) -> &'static str {
        "phoenix"
    }
    fn capabilities(&self) -> ExchangeDataCapabilities {
        ExchangeDataCapabilities::unsupported()
    }
    async fn fetch_trades(&self, _: FetchTradesParams) -> Result<Vec<CcxtTrade>, ExchangeError> {
        unsupported()
    }
    async fn fetch_ohlcv(&self, _: FetchOhlcvParams) -> Result<Vec<CcxtOhlcv>, ExchangeError> {
        unsupported()
    }
    async fn fetch_order_book(
        &self,
        _: FetchOrderBookParams,
    ) -> Result<CcxtOrderBook, ExchangeError> {
        unsupported()
    }
    async fn fetch_markets(&self, _: FetchMarketsParams) -> Result<MarketCatalog, ExchangeError> {
        let markets = [("HYPE", "crypto"), ("NEAR", "stock")];
        let markets = markets.map(|(name, class)| serde_json::from_value(listed(name, class).1));
        Ok(MarketCatalog {
            markets: markets.into_iter().map(Result::unwrap).collect(),
            timestamp: 0,
        })
    }
}

struct Harness {
    upstream: Arc<Upstream>,
    base: String,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Harness {
    async fn start() -> Self {
        Self::start_with(false).await
    }

    async fn start_with(off: bool) -> Self {
        let upstream = Arc::new(Upstream::default());
        let mock = Router::new()
            .route("/api/v2/*path", get(mock))
            .with_state(upstream.clone());
        let (upstream_base, upstream_task) = serve(mock).await;
        let service = EthosService::new(EthosConfig {
            base_url: format!("{upstream_base}/api/v2"),
            off,
            client_name: "ferris-test@1".into(),
            requests_per_minute: 1000,
            failure_backoff: Duration::from_secs(60),
            request_timeout: Duration::from_secs(2),
        })
        .unwrap();
        let mut registry = ExchangeRegistry::new();
        registry.register(Arc::new(Exchange));
        let recorder = Recorder::start(RecorderConfig::default()).await;
        let tokens = ethos::tokens::router(service.clone(), Arc::new(registry), recorder);
        let (base, task) = serve(ethos::router(service).merge(tokens)).await;
        Self {
            upstream,
            base,
            tasks: vec![upstream_task, task],
        }
    }

    async fn get(&self, path: &str, expected: StatusCode) -> Value {
        let response = reqwest::get(format!("{}{path}", self.base)).await.unwrap();
        let status = response.status();
        let value: Value = response.json().await.unwrap();
        assert_eq!(status, expected, "{path}: {value}");
        value
    }

    async fn body(&self, path: &str) -> Value {
        self.get(path, StatusCode::OK).await
    }

    fn calls_to(&self, prefix: &str) -> usize {
        self.upstream
            .paths()
            .iter()
            .filter(|p| p.starts_with(prefix))
            .count()
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

async fn serve(app: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (base, task)
}

fn close(a: &Value, b: f64) -> bool {
    (a.as_f64().unwrap() - b).abs() < 1e-9
}

#[tokio::test]
async fn markets_are_paged_projected_sorted_and_cached() {
    let harness = Harness::start().await;
    let body = harness.body("/v1/ethos/markets").await;
    assert_eq!(body["source"], "ethos");
    assert_eq!(body["stale"], false);
    assert_eq!(body["whufUsd"], 0.643);
    assert_eq!(body["total"], 4);
    assert_eq!(body["summary"]["markets"], 4);
    let ids: Vec<u64> = body["markets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_u64().unwrap())
        .collect();
    assert_eq!(ids, [19, 20, 13, 28], "largest 24h volume first");

    let first = &body["markets"][1];
    assert!(close(&first["volume24h"], 28.990352557441974));
    assert!(close(&first["trustPrice"], 0.414_499_158_014_997_4));
    assert_eq!(first["createdAt"], 1792254913000u64);
    assert_eq!(first["subject"]["userkey"], "profileId:21086");
    assert_eq!(first["subject"]["level"], "known");
    assert_eq!(first["subject"]["reviews"]["positive"], 3);

    let sorted = harness
        .body("/v1/ethos/markets?sort=backing&order=asc&limit=1")
        .await;
    assert_eq!(sorted["markets"][0]["id"], 19);
    assert_eq!(sorted["total"], 4);
    let searched = harness.body("/v1/ethos/markets?search=BAT").await;
    assert_eq!(searched["total"], 1);
    assert_eq!(searched["markets"][0]["id"], 28);

    // Two pages once, shared by every call above.
    assert_eq!(harness.calls_to("/markets-v2?"), 2);
    let paths = harness.upstream.paths();
    assert!(paths.contains(&"/markets-v2?limit=100&cursor=2".to_string()));
    let clients = harness.upstream.calls.lock().unwrap().clone();
    assert!(clients
        .iter()
        .all(|(_, client)| client.as_deref() == Some("ferris-test@1")));

    let error = harness
        .get("/v1/ethos/markets?sort=nope", StatusCode::BAD_REQUEST)
        .await;
    assert_eq!(error["code"], "VALIDATION_ERROR");
}

#[tokio::test]
async fn market_detail_candles_trades_and_holders() {
    let harness = Harness::start().await;
    let market = harness.body("/v1/ethos/markets/20").await;
    assert_eq!(market["market"]["holderCount"], 4);
    assert_eq!(
        market["sourceUrl"],
        "https://app.ethos.network/profile/x/Brandon"
    );

    let candles = harness
        .body("/v1/ethos/markets/20/candles?interval=1d&side=distrust&since=1797552000000")
        .await;
    assert_eq!(candles["interval"], "1d");
    assert_eq!(candles["side"], "distrust");
    // The bucket with an unreadable time is dropped, not zero-filled.
    assert_eq!(
        candles["candles"],
        json!([
            [1797552000000u64, 0.5, 0.6, 0.4, 0.55, null],
            [1797555600000u64, 0.55, 0.55, 0.55, 0.55, null]
        ])
    );
    assert!(harness.upstream.paths().contains(
        &"/markets-v2/20/price-history?duration=1d&from=2026-12-18T00:00:00.000Z&side=distrust"
            .to_string()
    ));

    let trades = harness.body("/v1/ethos/markets/20/trades?limit=5").await;
    let trade = &trades["trades"][0];
    assert_eq!(trades["nextCursor"], 1375);
    assert_eq!(trade["type"], "sell");
    assert_eq!(trade["side"], "distrust");
    assert!(close(&trade["amount"], 3.0));
    assert!(close(&trade["price"], 0.5));
    assert_eq!(trade["trader"]["level"], "reputable");

    for (path, status) in [
        ("/v1/ethos/markets/0", StatusCode::BAD_REQUEST),
        ("/v1/ethos/markets/abc/candles", StatusCode::BAD_REQUEST),
        (
            "/v1/ethos/markets/20/candles?interval=2h",
            StatusCode::BAD_REQUEST,
        ),
        (
            "/v1/ethos/markets/20/trades?limit=101",
            StatusCode::BAD_REQUEST,
        ),
        (
            "/v1/ethos/markets/20/trades?minScore=5",
            StatusCode::BAD_REQUEST,
        ),
        ("/v1/ethos/markets/77", StatusCode::NOT_FOUND),
    ] {
        harness.get(path, status).await;
    }
}

#[tokio::test]
async fn users_resolve_handles_and_link_their_market() {
    let harness = Harness::start().await;
    let user = harness.body("/v1/ethos/users/x:Brandon").await;
    assert_eq!(user["user"]["userkey"], "profileId:21086");
    assert!(close(&user["user"]["whufHoldings"], 2.5));
    assert!(close(&user["user"]["vouches"][0]["receivedAmount"], 0.0118));
    assert_eq!(user["market"]["id"], 20);

    // Score history refuses handle userkeys upstream, so it gets a profile id.
    let history = harness
        .body("/v1/ethos/users/service:x.com:username:Brandon/score-history?duration=7d")
        .await;
    assert_eq!(history["userkey"], "profileId:21086");
    assert_eq!(
        history["points"],
        json!([[1797141600000u64, 1481.0], [1797163200000u64, 1406.0]])
    );
    assert!(harness
        .upstream
        .paths()
        .contains(&"/score/history?duration=7d&userkey=profileId:21086".to_string()));

    let search = harness.body("/v1/ethos/users?search=bran").await;
    assert_eq!(search["users"][0]["marketId"], 20);

    let missing = harness
        .get("/v1/ethos/users/x:nobody", StatusCode::NOT_FOUND)
        .await;
    assert_eq!(missing["message"], "User not found");
    let broad = harness
        .get("/v1/ethos/users?search=br", StatusCode::BAD_REQUEST)
        .await;
    assert_eq!(broad["code"], "VALIDATION_ERROR");
    harness
        .get("/v1/ethos/users/nonsense", StatusCode::BAD_REQUEST)
        .await;
}

#[tokio::test]
async fn a_market_is_matched_by_any_shared_userkey() {
    let harness = Harness::start().await;
    // Neither the market's subject nor the user has a profile id.
    for userkey in ["x:Jeff", "address:0xabcd"] {
        let body = harness.body(&format!("/v1/ethos/users/{userkey}")).await;
        assert_eq!(body["market"]["id"], 13, "{userkey}");
        assert_eq!(body["market"]["subject"]["profileId"], Value::Null);
    }
    // The profile id still matches when no key does.
    let biti = harness.body("/v1/ethos/users/profileId:28398").await;
    assert_eq!(biti["market"]["id"], 19);
}

#[tokio::test]
async fn people_who_share_nothing_get_no_market() {
    let harness = Harness::start().await;
    // Both lack a profile id, which must not count as the same one.
    let stranger = harness.body("/v1/ethos/users/x:Stranger").await;
    assert_eq!(stranger["market"], Value::Null);
    let search = harness.body("/v1/ethos/users?search=jeff").await;
    assert_eq!(search["users"][0]["marketId"], 13);
    assert_eq!(search["users"][1]["marketId"], Value::Null);
}

#[tokio::test]
async fn a_coin_has_its_project_and_then_its_founders() {
    let harness = Harness::start().await;
    let body = harness.body("/v1/ethos/tokens/HYPE").await;
    assert_eq!(body["source"], "ethos");
    assert_eq!(
        (&body["symbol"], &body["geckoId"], &body["stale"]),
        (&json!("HYPE"), &json!("hyperliquid"), &json!(false))
    );
    let accounts = body["accounts"].as_array().unwrap();
    assert_eq!(accounts.len(), 2);
    let (project, founder) = (&accounts[0], &accounts[1]);
    assert_eq!(
        (&project["role"], &project["roleName"]),
        (&json!("project"), &Value::Null)
    );
    assert_eq!(project["user"]["username"], "hyperliquidx");
    assert_eq!(project["marketId"], Value::Null);
    assert_eq!(
        (&founder["role"], &founder["roleName"], &founder["name"]),
        (&json!("founder"), &json!("Co-founder"), &json!("Jeff Yan"))
    );
    // The market about him is found by his X account.
    assert_eq!(founder["marketId"], 13);
    assert_eq!(founder["checkedOn"], "2026-12-27");
    assert_eq!(founder["user"]["score"], 1997.0);
    assert_eq!(
        founder["user"]["reviews"],
        json!({"positive": 3, "neutral": 2, "negative": 1})
    );

    // Any spelling, from the cache.
    for symbol in ["hype", "1000HYPE", "kHYPE"] {
        let same = harness.body(&format!("/v1/ethos/tokens/{symbol}")).await;
        assert_eq!(same["accounts"], body["accounts"], "{symbol}");
    }
    assert_eq!(harness.calls_to("/user/by/x/"), 2);
}

#[tokio::test]
async fn a_market_says_which_coin_is_meant() {
    let harness = Harness::start().await;
    let ask = |symbol: &str, market: &str| {
        let query = url_encoded(market);
        format!("/v1/ethos/tokens/{symbol}?marketId={query}")
    };
    // It wins over the symbol.
    let body = harness
        .body(&ask("NEAR", &listed("HYPE", "crypto").0))
        .await;
    assert_eq!(body["symbol"], "HYPE");
    // The stock has the ticker of a coin, and none of its people.
    let stock = ask("NEAR", &listed("NEAR", "stock").0);
    let body = harness.get(&stock, StatusCode::NOT_FOUND).await;
    assert_eq!(body["code"], "TOKEN_NOT_MAPPED");

    for (path, status, code) in [
        (
            "/v1/ethos/tokens/NOSUCH".into(),
            StatusCode::NOT_FOUND,
            "TOKEN_NOT_MAPPED",
        ),
        // Known, but nobody checked an account of it; and both coin and stock.
        (
            "/v1/ethos/tokens/ACE".into(),
            StatusCode::NOT_FOUND,
            "TOKEN_NOT_MAPPED",
        ),
        (
            "/v1/ethos/tokens/CVX".into(),
            StatusCode::NOT_FOUND,
            "TOKEN_NOT_MAPPED",
        ),
        (
            "/v1/ethos/tokens/HYPE?market=1".into(),
            StatusCode::BAD_REQUEST,
            "VALIDATION_ERROR",
        ),
        (
            ask("HYPE", "HYPE"),
            StatusCode::BAD_REQUEST,
            "VALIDATION_ERROR",
        ),
        (
            ask("HYPE", r#"["nowhere","perp",null,null,"HYPE"]"#),
            StatusCode::UNPROCESSABLE_ENTITY,
            "INVALID_EXCHANGE",
        ),
    ] {
        let body = harness.get(&path, status).await;
        assert_eq!(body["code"], code, "{path}");
    }
}

fn url_encoded(text: &str) -> String {
    text.bytes().map(|byte| format!("%{byte:02X}")).collect()
}

#[tokio::test]
async fn an_account_ethos_does_not_answer_for_is_null() {
    let harness = Harness::start().await;
    let body = harness.body("/v1/ethos/tokens/UNI").await;
    let founder = &body["accounts"][1];
    assert_eq!(
        (&founder["name"], &founder["user"]),
        (&json!("Hayden Adams"), &Value::Null)
    );
    assert!(body["accounts"][0]["user"].is_object());
    // Not one answer is a failure.
    let path = "/v1/ethos/tokens/AAVE";
    let body = harness.get(path, StatusCode::BAD_GATEWAY).await;
    assert_eq!(body["code"], "UPSTREAM_REQUEST_FAILED");
}

#[tokio::test]
async fn a_source_that_is_off_is_not_asked() {
    let harness = Harness::start_with(true).await;
    for path in [
        "tokens/HYPE",
        "markets",
        "overview",
        "users/x:Jeff",
        "raw/markets",
    ] {
        let path = format!("/v1/ethos/{path}");
        let body = harness.get(&path, StatusCode::SERVICE_UNAVAILABLE).await;
        assert_eq!(body["code"], "SOURCE_OFF", "{path}");
    }
    assert!(harness.upstream.paths().is_empty());
}

/// Two accounts and the markets, from the real Ethos.
#[tokio::test]
#[ignore = "calls the public Ethos API; run with: cargo test --test ethos live_token -- --ignored --nocapture"]
async fn live_token_has_its_accounts() {
    let service = EthosService::new(EthosConfig::default()).unwrap();
    let recorder = Recorder::start(RecorderConfig::default()).await;
    let router = ethos::tokens::router(service, Arc::default(), recorder);
    let (base, task) = serve(router).await;
    let get = |symbol: &str| {
        let url = format!("{base}/v1/ethos/tokens/{symbol}");
        async move {
            let response = reqwest::get(url).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            response.json::<Value>().await.unwrap()
        }
    };
    let hype = get("HYPE").await;
    for (at, username) in ["HyperliquidX", "chameleon_jeff"].iter().enumerate() {
        let account = &hype["accounts"][at];
        println!("{account}");
        assert_eq!(account["user"]["username"], *username);
        assert!(account["user"]["score"].as_f64().unwrap() > 1_000.0);
        assert!(account["user"]["reviews"]["positive"].as_u64().unwrap() > 50);
    }
    assert_eq!(hype["accounts"][1]["marketId"], 13);
    // The accounts added on 2026-12-27.
    for symbol in [
        "1INCH", "ADA", "CRV", "LINK", "MON", "MORPHO", "OP", "POL", "SUI", "TIA", "ZK",
    ] {
        for account in get(symbol).await["accounts"].as_array().unwrap() {
            let user = &account["user"];
            println!(
                "{symbol} {} = {} @{} {}",
                account["name"], user["displayName"], user["username"], user["score"]
            );
            assert!(user.is_object());
        }
    }
    task.abort();
}

#[tokio::test]
async fn overview_combines_markets_prices_and_distribution() {
    let harness = Harness::start().await;
    let overview = harness.body("/v1/ethos/overview").await;
    assert_eq!(overview["prices"]["ethUsd"], 1551.7);
    assert_eq!(overview["markets"]["count"], 4);
    assert_eq!(overview["users"]["totalProfiles"], 1631);
    assert_eq!(
        overview["scoreDistribution"][0],
        json!({"level": "known", "minScore": 1400, "maxScore": 1599, "profiles": 1631, "nonProfiles": 1891})
    );
}

#[tokio::test]
async fn raw_passes_allowlisted_reads_through_unchanged() {
    let harness = Harness::start().await;
    let response = reqwest::get(format!(
        "{}/v1/ethos/raw/markets?limit=1&orderBy=marketCapWei",
        harness.base
    ))
    .await
    .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-ethos-stale"], "false");
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["total"], 243);

    for path in [
        "/v1/ethos/raw/api-keys",
        "/v1/ethos/raw/karma/me",
        "/v1/ethos/raw/internal/secret",
        "/v1/ethos/raw/notifications/me",
        "/v1/ethos/raw/markets/../api-keys",
    ] {
        let before = harness.upstream.paths().len();
        harness.get(path, StatusCode::NOT_FOUND).await;
        assert_eq!(
            harness.upstream.paths().len(),
            before,
            "{path} reached Ethos"
        );
    }
}

#[tokio::test]
async fn expired_values_are_served_early_and_refreshed_once() {
    let harness = Harness::start().await;
    let raw = format!("{}/v1/ethos/raw/markets?limit=1", harness.base);
    let first = harness.body("/v1/ethos/markets").await;
    reqwest::get(&raw).await.unwrap();
    let advance = |seconds| async move {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(seconds)).await;
        tokio::time::resume();
    };
    advance(61).await;

    let gate = harness.upstream.gate.write().await;
    let requests = (0..20).map(|_| harness.body("/v1/ethos/markets"));
    for body in futures_util::future::join_all(requests).await {
        assert_eq!(body["stale"], true);
        assert_eq!(body["fetchedAt"], first["fetchedAt"]);
    }
    let response = reqwest::get(&raw).await.unwrap();
    assert_eq!(response.headers()["x-ethos-stale"], "true");
    assert_eq!(response.headers()["cache-control"], "no-cache");
    drop(gate);
    while harness.body("/v1/ethos/markets").await["stale"] == true {}
    // Two pages per load.
    assert_eq!(harness.calls_to("/markets-v2?"), 4);

    // Ten TTLs on, the caller waits for the refresh.
    advance(301).await;
    let gate = harness.upstream.gate.write().await;
    let waiting = harness.body("/v1/ethos/markets");
    assert!(tokio::time::timeout(Duration::from_millis(600), waiting)
        .await
        .is_err());
    drop(gate);
    assert_eq!(harness.body("/v1/ethos/markets").await["stale"], false);
    assert_eq!(harness.calls_to("/markets-v2?"), 6);
}

/// Run with `cargo test --test ethos -- --ignored` to hit the real API.
#[tokio::test]
#[ignore]
async fn live_markets_and_candles() {
    let service = EthosService::new(EthosConfig::default()).unwrap();
    let (base, _task) = serve(ethos::router(service)).await;
    let markets: Value = reqwest::get(format!("{base}/v1/ethos/markets?limit=1"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let id = markets["markets"][0]["id"].as_u64().expect("a live market");
    let candles: Value = reqwest::get(format!("{base}/v1/ethos/markets/{id}/candles?interval=1d"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!candles["candles"].as_array().unwrap().is_empty());
}
