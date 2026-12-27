//! `GET /v1/outcomes` and its histories, over a loopback copy of Hyperliquid's
//! `POST /info`. The replies are recorded on 2026-12-27, cut to a few markets.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    extract::State,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use ferris_market_data_backend::hyperliquid::{
    budget::{Budget, Limits},
    outcomes::{self, OutcomesConfig, OutcomesService},
};
use serde_json::{json, Value};

const CACHED: Duration = Duration::from_secs(3600);

#[derive(Default)]
struct Upstream {
    /// What was asked, in arrival order.
    calls: Mutex<Vec<Value>>,
    /// Types answered with this status instead.
    broken: Mutex<HashMap<&'static str, StatusCode>>,
    /// Coins whose mid is gone.
    unquoted: Mutex<HashSet<&'static str>>,
}

impl Upstream {
    fn calls_of(&self, kind: &str) -> Vec<Value> {
        let calls = self.calls.lock().unwrap();
        let of_kind = calls.iter().filter(|call| call["type"] == kind);
        of_kind.cloned().collect()
    }

    fn breaks(&self, kind: &'static str, status: StatusCode) {
        self.broken.lock().unwrap().insert(kind, status);
    }
}

/// Markets on a price end with the century, but for the one that was over when
/// this was recorded.
fn meta() -> Value {
    let text = include_str!("fixtures/hyperliquid/outcome_meta.json")
        .replace("|time:20270101", "|time:20990101")
        .replace("|expiry:2026", "|expiry:2099");
    serde_json::from_str(&text).unwrap()
}

fn recorded(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

async fn info(State(upstream): State<Arc<Upstream>>, Json(body): Json<Value>) -> Response {
    let kind = body["type"].as_str().unwrap().to_string();
    upstream.calls.lock().unwrap().push(body);
    if let Some(status) = upstream.broken.lock().unwrap().get(kind.as_str()) {
        return (*status, [(header::RETRY_AFTER, "7")], "null").into_response();
    }
    let answer = match kind.as_str() {
        "outcomeMeta" => meta(),
        "outcomeTemplates" => recorded(include_str!("fixtures/hyperliquid/outcome_templates.json")),
        "spotMetaAndAssetCtxs" => {
            let mut answer = recorded(include_str!("fixtures/hyperliquid/outcome_contexts.json"));
            let unquoted = upstream.unquoted.lock().unwrap();
            for context in answer[1].as_array_mut().unwrap() {
                if unquoted.contains(context["coin"].as_str().unwrap()) {
                    context["midPx"] = Value::Null;
                }
            }
            answer
        }
        "candleSnapshot" => recorded(include_str!("fixtures/hyperliquid/outcome_candles.json")),
        other => panic!("nobody should ask for {other}"),
    };
    Json(answer).into_response()
}

struct Harness {
    upstream: Arc<Upstream>,
    budget: Budget,
    base: String,
}

impl Harness {
    async fn start(change: impl FnOnce(&mut OutcomesConfig)) -> Self {
        let upstream = Arc::new(Upstream::default());
        let mock = Router::new()
            .route("/info", post(info))
            .with_state(upstream.clone());
        let mut config = OutcomesConfig {
            ttl: CACHED,
            meta_ttl: CACHED,
            templates_ttl: CACHED,
            failure_backoff: Duration::ZERO,
            ..OutcomesConfig::new(&serve(mock).await)
        };
        change(&mut config);
        let budget = Budget::new(Limits::default());
        let service = OutcomesService::new(config, budget.clone()).unwrap();
        Self {
            upstream,
            budget,
            base: serve(outcomes::router(service)).await,
        }
    }

    async fn ask(&self, path: &str) -> (StatusCode, HeaderMap, Value) {
        let url = format!("{}/v1/outcomes{path}", self.base);
        let response = reqwest::get(url).await.unwrap();
        let (status, headers) = (response.status(), response.headers().clone());
        (status, headers, response.json().await.unwrap())
    }

    async fn body(&self, path: &str) -> Value {
        let (status, _, body) = self.ask(path).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        body
    }
}

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    base
}

fn market<'a>(body: &'a Value, id: &str) -> &'a Value {
    let mut markets = body["markets"].as_array().unwrap().iter();
    markets
        .find(|market| market["id"] == id)
        .unwrap_or_else(|| panic!("no {id}"))
}

fn ids(body: &Value) -> Vec<&str> {
    let markets = body["markets"].as_array().unwrap().iter();
    markets
        .map(|market| market["id"].as_str().unwrap())
        .collect()
}

#[tokio::test]
async fn the_fed_decision_comes_first_and_its_chances_add_up() {
    let harness = Harness::start(|_| {}).await;
    let (_, headers, body) = harness.ask("").await;
    assert_eq!(headers[header::CACHE_CONTROL], "public, max-age=30");
    assert_eq!(body["source"], "Hyperliquid");
    assert_eq!(body["sourceUrl"], "https://app.hyperliquid.xyz/");
    assert_eq!(body["stale"], false);
    let decision = &body["markets"][0];
    assert_eq!(
        *decision,
        json!({
            "id": "q816", "group": "rates", "type": "decision",
            "title": "Federal Open Market Committee January 2027 rate decision",
            "asset": null, "perp": null, "level": null, "low": null, "high": null, "impliedPrice": null,
            "expiresAt": 1801076400000u64,
            // The mids add up to 0.993.
            "outcomes": [
                { "id": "660630", "name": "Increase", "probability": 0.895928, "mid": 0.88993,
                  "change24h": 0.0042, "volume24h": 1623303.0, "shares": 8566.0 },
                { "id": "660610", "name": "No change", "probability": 0.09629, "mid": 0.095645,
                  "change24h": -0.009565, "volume24h": 135291.0, "shares": 10655.0 },
                { "id": "660620", "name": "Decrease", "probability": 0.007782, "mid": 0.00773,
                  "change24h": -0.00277, "volume24h": 832.0, "shares": 7446.0 },
            ],
        })
    );
}

#[tokio::test]
async fn every_kind_of_market_on_a_price_says_what_it_is_about() {
    let harness = Harness::start(|_| {}).await;
    let body = harness.body("").await;
    let about = |id| {
        let market = market(&body, id);
        let members = ["type", "title", "asset", "level", "low", "high"];
        members.map(|member| market[member].clone())
    };
    assert_eq!(
        json!(about("o58379")),
        json!([
            "touch",
            "BTC touches 55000 by 1 Jan 2099 00:00 UTC",
            "BTC",
            55000.0,
            null,
            null
        ])
    );
    // By the name every other route has for it.
    assert_eq!(
        json!(about("o78485")),
        json!([
            "touch",
            "GOLD touches 3400 by 1 Jan 2099 00:00 UTC",
            "XAU",
            3400.0,
            null,
            null
        ])
    );
    // Hyperliquid's own, which name no template.
    assert_eq!(
        json!(about("o89582")),
        json!([
            "above",
            "BTC above 49231 at 28 Dec 2099 06:00 UTC",
            "BTC",
            49231.0,
            null,
            null
        ])
    );
    assert_eq!(
        json!(about("o86914")),
        json!([
            "range",
            "BTC from 48000 to 50000 at 1 Jan 2099 08:00 UTC",
            "BTC",
            null,
            48000.0,
            50000.0
        ])
    );
    // It pays between its bounds, so it has a price and no probability.
    let range = market(&body, "o86914");
    assert_eq!(range["impliedPrice"], 49000.0);
    assert_eq!(range["outcomes"][0]["name"], "Long");
    assert_eq!(range["outcomes"][0]["probability"], Value::Null);
    assert_eq!(range["outcomes"][0]["mid"], 0.5);

    let buckets = market(&body, "q913");
    assert_eq!(buckets["type"], "bucket");
    let names = buckets["outcomes"].as_array().unwrap().iter();
    let names: Vec<_> = names.map(|outcome| &outcome["name"]).collect();
    assert_eq!(names, ["Below 48246", "48246 to 50215", "50215 or above"]);

    // A half that stands for nothing: nobody has traded either of these.
    for id in ["o86915", "o86898"] {
        let outcome = &market(&body, id)["outcomes"][0];
        assert_eq!(outcome["mid"], Value::Null, "{id}");
        assert_eq!(outcome["probability"], Value::Null, "{id}");
        assert_eq!(outcome["shares"], 0.0, "{id}");
    }
    assert_eq!(market(&body, "o86915")["impliedPrice"], Value::Null);
}

#[tokio::test]
async fn a_market_names_the_perpetual_it_settles_on() {
    let harness = Harness::start(|_| {}).await;
    let body = harness.body("").await;
    for (id, perp) in [
        // `perp:BTC`, `perp:xyz:GOLD`
        ("o58379", json!("BTC")),
        ("o78485", json!("xyz:GOLD")),
        // `underlying:BTC`, alone and as a question
        ("o89582", json!("BTC")),
        ("q913", json!("BTC")),
        // The Fed's decision is on no price.
        ("q816", Value::Null),
    ] {
        assert_eq!(market(&body, id).get("perp"), Some(&perp), "{id}");
    }
}

#[tokio::test]
async fn sports_short_rounds_and_what_is_over_are_left_out() {
    let harness = Harness::start(|_| {}).await;
    let body = harness.body("").await;
    // No sports, no `binaryPriceExternal`,
    // nothing that was over when this was recorded.
    let mut left = ids(&body);
    left.sort_unstable();
    assert_eq!(
        left,
        ["o53892", "o58379", "o78485", "o86898", "o86914", "o86915", "o89582", "q816", "q913"]
    );
    assert_eq!(ids(&harness.body("?group=rates").await), ["q816"]);
    assert_eq!(ids(&harness.body("?group=other").await), [""; 0]);
    let gold = harness.body("?group=price&asset=xau").await;
    assert_eq!(ids(&gold), ["o78485"]);
    // One request of each kind for all of these.
    assert_eq!(harness.upstream.calls.lock().unwrap().len(), 3);
    assert_eq!(harness.budget.last_minute(), 60);
}

#[tokio::test]
async fn a_question_without_a_mid_has_no_chances() {
    let harness = Harness::start(|_| {}).await;
    harness.upstream.unquoted.lock().unwrap().insert("#660620");
    let body = harness.body("?group=rates").await;
    let outcomes = &body["markets"][0]["outcomes"];
    for place in 0..3 {
        assert_eq!(outcomes[place]["probability"], Value::Null);
    }
    assert_eq!(outcomes[0]["mid"], 0.88993);
    assert_eq!(outcomes[2]["mid"], Value::Null);
    assert_eq!(outcomes[2]["change24h"], Value::Null);
}

#[tokio::test]
async fn a_history_leaves_out_hours_without_a_trade() {
    let harness = Harness::start(|_| {}).await;
    let body = harness.body("/660630/history").await;
    assert_eq!(body["id"], "660630");
    assert_eq!(body["interval"], "1h");
    assert_eq!(body["history"], json!([[1796889600000u64, 0.005]]));
    assert_eq!(
        harness.body("/660630/history?interval=1d").await["interval"],
        "1d"
    );
    harness.body("/660630/history").await;
    let asked = harness.upstream.calls_of("candleSnapshot");
    let intervals: Vec<_> = asked.iter().map(|call| &call["req"]["interval"]).collect();
    assert_eq!(intervals, ["1h", "1d"]);
    assert_eq!(asked[0]["req"]["coin"], "#660630");

    // Neither the other side, nor sports, nor what never was.
    for id in ["660631", "894540", "1", "BTC"] {
        let (status, _, body) = harness.ask(&format!("/{id}/history")).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{id}");
        assert_eq!(body["code"], "OUTCOME_NOT_FOUND");
    }
    assert_eq!(harness.upstream.calls_of("candleSnapshot").len(), 2);
}

#[tokio::test]
async fn an_old_list_with_new_prices_is_stale() {
    let harness = Harness::start(|config| {
        config.ttl = Duration::ZERO;
        config.meta_ttl = Duration::ZERO;
    })
    .await;
    assert_eq!(harness.body("").await["stale"], false);
    let error = StatusCode::INTERNAL_SERVER_ERROR;
    harness.upstream.breaks("outcomeMeta", error);
    let (_, headers, body) = harness.ask("").await;
    assert_eq!(body["stale"], true);
    assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
    harness.upstream.breaks("spotMetaAndAssetCtxs", error);
    let body = harness.body("").await;
    assert_eq!(body["stale"], true);
    assert_eq!(body["markets"][0]["id"], "q816");
    // The texts are read once a day.
    assert_eq!(harness.upstream.calls_of("outcomeTemplates").len(), 1);
}

#[tokio::test]
async fn failures_and_wrong_requests_say_what_is_wrong() {
    let harness = Harness::start(|_| {}).await;
    for bad in ["?group=sports", "?limit=1", "/660630/history?interval=5m"] {
        let (status, _, body) = harness.ask(bad).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
        assert_eq!(body["code"], "VALIDATION_ERROR", "{bad}");
    }
    assert!(harness.upstream.calls.lock().unwrap().is_empty());

    let refused = StatusCode::TOO_MANY_REQUESTS;
    harness.upstream.breaks("spotMetaAndAssetCtxs", refused);
    let (status, headers, body) = harness.ask("").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "UPSTREAM_RATE_LIMITED");
    assert_eq!(headers[header::RETRY_AFTER], "7");

    let off = Harness::start(|config| config.off = true).await;
    let (status, _, body) = off.ask("").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "SOURCE_OFF");
}
