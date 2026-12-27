//! The routes of options over a loopback that plays recorded replies of all
//! three venues, with January's expiry moved so far away that it never
//! comes and December's into the past.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    extract::{Request, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Router,
};
use ferris_market_data_backend::options::{self, OptionsConfig, OptionsService, Venue};
use serde_json::{json, Value};

const CACHED: Duration = Duration::from_secs(3_600);
const PATIENCE: Duration = Duration::from_millis(500);
/// 2060-01-29, 08:00
const EXPIRY: u64 = 2_842_588_800_000;

macro_rules! fixture {
    ($name:literal) => {
        include_str!(concat!("fixtures/options/", $name))
    };
}

#[derive(Default)]
struct Upstream {
    /// Paths with their queries, in the order they came.
    calls: Mutex<Vec<String>>,
    /// Status of every request whose address contains the text.
    fails: Mutex<HashMap<&'static str, u16>>,
    /// Requests whose address contains one of these wait.
    held: Mutex<Vec<&'static str>>,
}

impl Upstream {
    fn count(&self, part: &str) -> usize {
        let calls = self.calls.lock().unwrap();
        calls.iter().filter(|call| call.contains(part)).count()
    }

    fn fail(&self, part: &'static str, status: u16) {
        self.fails.lock().unwrap().insert(part, status);
    }

    fn hold(&self, part: &'static str) {
        self.held.lock().unwrap().push(part);
    }

    /// Ends every failure and lets go of what is held.
    fn mend(&self) {
        self.fails.lock().unwrap().clear();
        self.held.lock().unwrap().clear();
    }
}

async fn play(State(upstream): State<Arc<Upstream>>, request: Request) -> Response {
    let call = request.uri().to_string();
    upstream.calls.lock().unwrap().push(call.clone());
    let is_held = || {
        let held = upstream.held.lock().unwrap();
        held.iter().any(|part| call.contains(part))
    };
    while is_held() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let fails = upstream.fails.lock().unwrap().clone();
    if let Some((_, status)) = fails.iter().find(|(part, _)| call.contains(**part)) {
        let status = StatusCode::from_u16(*status).unwrap();
        return (status, [(header::RETRY_AFTER, "7")], "no").into_response();
    }
    let has = |part: &str| call.contains(part);
    let body = match request.uri().path() {
        "/public/get_book_summary_by_currency" if has("currency=BTC") => {
            fixture!("deribit_btc.json")
        }
        "/public/get_book_summary_by_currency" => fixture!("deribit_usdc.json"),
        "/public/get_volatility_index_data" if has("end_timestamp=1625529600000") => {
            fixture!("dvol_old.json")
        }
        "/public/get_volatility_index_data" => fixture!("dvol_new.json"),
        "/public/get_tradingview_chart_data" => fixture!("perpetual.json"),
        "/v5/market/option-base-coins" => fixture!("bybit_coins.json"),
        "/v5/market/tickers" => fixture!("bybit_btc.json"),
        "/v5/market/instruments-info" => fixture!("bybit_instruments_btc.json"),
        "/eapi/v1/exchangeInfo" => fixture!("binance_info.json"),
        "/eapi/v1/mark" => fixture!("binance_mark.json"),
        "/eapi/v1/ticker" => fixture!("binance_ticker.json"),
        "/eapi/v1/index" => r#"{"indexPrice":"49782.57543478","time":1798366842114}"#,
        "/eapi/v1/openInterest" => fixture!("binance_open_interest_btc.json"),
        path => panic!("nobody should ask for {path}"),
    };
    let body = body
        .replace("29JAN27", "29JAN60")
        .replace("29DEC26", "29DEC20")
        .replace("1798531200000", "1609228800000")
        .replace("1801209600000", &EXPIRY.to_string());
    ([(header::CONTENT_TYPE, "application/json")], body).into_response()
}

struct Harness {
    upstream: Arc<Upstream>,
    base: String,
}

impl Harness {
    async fn start(ttl: Duration, off: &[Venue]) -> Self {
        let upstream = Arc::new(Upstream::default());
        let mock = Router::new().fallback(play).with_state(upstream.clone());
        let address = serve(mock).await;
        let service = OptionsService::new(OptionsConfig {
            deribit_base_url: address.clone(),
            bybit_base_url: address.clone(),
            binance_base_url: address,
            ttl,
            open_interest_ttl: CACHED,
            list_ttl: CACHED,
            failure_backoff: ttl,
            request_timeout: Duration::from_secs(10),
            patience: PATIENCE,
            off: off.to_vec(),
        });
        let base = serve(options::router(service.unwrap())).await;
        Self { upstream, base }
    }

    async fn get(&self, path: &str, expected: u16) -> (Value, HeaderMap) {
        let response = reqwest::get(format!("{}{path}", self.base)).await.unwrap();
        let (status, headers) = (response.status(), response.headers().clone());
        let body: Value = response.json().await.unwrap();
        assert_eq!(status, expected, "{path}: {body}");
        (body, headers)
    }

    async fn body(&self, path: &str) -> Value {
        self.get(path, 200).await.0
    }

    async fn code(&self, path: &str, expected: u16) -> String {
        let (body, _) = self.get(path, expected).await;
        assert!(body["message"].is_string());
        body["code"].as_str().unwrap().to_string()
    }
}

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    base
}

fn ids(venue: &Value) -> Vec<&str> {
    let underlyings = venue["underlyings"].as_array().unwrap();
    underlyings
        .iter()
        .map(|one| one["id"].as_str().unwrap())
        .collect()
}

#[tokio::test]
async fn the_list_names_what_each_venue_has() {
    let harness = Harness::start(CACHED, &[]).await;
    let (body, headers) = harness.get("/v1/options", 200).await;
    assert_eq!(headers[header::CACHE_CONTROL], "public, max-age=300");
    assert_eq!(body["stale"], false);
    assert!(body["fetchedAt"].as_u64().unwrap() > 1_798_000_000_000);
    let venues = body["venues"].as_array().unwrap();
    let names: Vec<_> = venues.iter().map(|one| &one["venue"]).collect();
    assert_eq!(names, ["deribit", "bybit", "binance"]);
    assert_eq!(ids(&venues[0]), ["BTC", "ETH", "BTC_USDC", "TRX_USDC"]);
    assert_eq!(ids(&venues[1])[..3], ["BTC", "ETH", "ANT"]);
    // Oil is among Binance's coins, but has no options.
    assert_eq!(ids(&venues[2]), ["BTC", "XAU", "XRP"]);
    assert_eq!(
        venues[0]["underlyings"][2],
        json!({"id": "BTC_USDC", "coin": "BTC", "settle": "USDC", "quote": "USDC"})
    );

    harness.body("/v1/options").await;
    assert_eq!(harness.upstream.calls.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn a_venue_whose_list_fails_does_not_take_the_others_along() {
    let harness = Harness::start(CACHED, &[]).await;
    harness.upstream.fail("option-base-coins", 500);
    let (body, headers) = harness.get("/v1/options", 200).await;
    assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
    assert_eq!(body["venues"][1]["venue"], "bybit");
    assert_eq!(body["venues"][1]["underlyings"], Value::Null);
    assert!(!ids(&body["venues"][2]).is_empty());
}

#[tokio::test]
async fn a_chain_is_served_whole_and_without_its_contracts() {
    let harness = Harness::start(CACHED, &[]).await;
    let (body, headers) = harness.get("/v1/options/deribit/BTC", 200).await;
    assert_eq!(headers[header::CACHE_CONTROL], "public, max-age=15");
    for (member, value) in [
        ("source", "Deribit"),
        ("sourceUrl", "https://www.deribit.com"),
        ("venue", "deribit"),
        ("underlying", "BTC"),
        ("settle", "BTC"),
        ("quote", "USD"),
    ] {
        assert_eq!(body[member], value);
    }
    let fetched_at = body["fetchedAt"].as_u64().unwrap();
    assert_eq!(body["openInterestAt"], fetched_at - 8 * 3_600_000);
    // The other expiry of the recording is over.
    assert_eq!(body["expiries"].as_array().unwrap().len(), 1);
    assert_eq!(body["expiries"][0]["expiry"], EXPIRY);

    let contracts = body["contracts"].as_array().unwrap();
    assert_eq!(contracts.len(), 152);
    assert_eq!(body["columns"].as_array().unwrap().len(), 16);
    let order: Vec<_> = contracts
        .iter()
        .map(|row| (row[2].as_f64().unwrap(), row[3].as_str().unwrap()))
        .collect();
    assert!(order.windows(2).all(|pair| pair[0] < pair[1]));

    let short = harness
        .body("/v1/options/deribit/BTC?contracts=false")
        .await;
    assert_eq!(short["expiries"], body["expiries"]);
    assert!(short.get("contracts").is_none() && short.get("columns").is_none());
    // Both came from one request.
    assert_eq!(harness.upstream.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn bybit_is_asked_for_its_instruments_once() {
    let harness = Harness::start(Duration::ZERO, &[]).await;
    for _ in 0..3 {
        let body = harness.body("/v1/options/bybit/BTC?contracts=false").await;
        assert_eq!(body["openInterestAt"], body["fetchedAt"]);
        assert_eq!(body["expiries"][0]["expiry"], EXPIRY);
    }
    assert_eq!(harness.upstream.count("tickers"), 3);
    assert_eq!(harness.upstream.count("instruments-info"), 1);
}

#[tokio::test]
async fn binance_answers_without_its_index_and_open_interest() {
    let harness = Harness::start(CACHED, &[]).await;
    harness.upstream.fail("/eapi/v1/index", 500);
    harness.upstream.fail("/eapi/v1/openInterest", 500);
    let body = harness.body("/v1/options/binance/BTC").await;
    assert_eq!(body["indexPrice"], Value::Null);
    assert_eq!(body["openInterestAt"], Value::Null);
    let expiry = &body["expiries"][0];
    assert_eq!(expiry["callOpenInterest"], Value::Null);
    assert_eq!(expiry["maxPain"], Value::Null);
    assert!(expiry["atmIv"].is_number());
    assert_eq!(body["contracts"][0][10], Value::Null);
}

#[tokio::test]
async fn binance_is_asked_for_all_quotes_at_once() {
    let harness = Harness::start(CACHED, &[]).await;
    let body = harness.body("/v1/options/binance/BTC").await;
    assert_eq!(body["openInterestAt"], 1_798_366_860_000u64);
    assert!(body["expiries"][0]["callOpenInterest"].as_f64().unwrap() > 0.0);
    harness.body("/v1/options/binance/XRP").await;
    for (path, times) in [
        ("mark", 1),
        ("ticker", 1),
        ("exchangeInfo", 1),
        ("index?", 2),
    ] {
        assert_eq!(harness.upstream.count(&format!("/eapi/v1/{path}")), times);
    }
    let open = "/eapi/v1/openInterest?underlyingAsset=BTC&expiration=270129";
    assert_eq!(harness.upstream.count(open), 1);
}

#[tokio::test]
async fn an_old_chain_is_served_while_the_venue_fails() {
    let harness = Harness::start(Duration::ZERO, &[]).await;
    let first = harness.body("/v1/options/deribit/BTC").await;
    harness.upstream.fail("summary", 502);
    let (second, headers) = harness.get("/v1/options/deribit/BTC", 200).await;
    assert_eq!(second["stale"], true);
    assert_eq!(second["fetchedAt"], first["fetchedAt"]);
    assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
    harness.upstream.mend();
    assert_eq!(
        harness.body("/v1/options/deribit/BTC").await["stale"],
        false
    );
}

#[tokio::test]
async fn a_refusal_stops_every_request_to_that_venue() {
    let harness = Harness::start(Duration::ZERO, &[]).await;
    harness.upstream.fail("currency=BTC", 429);
    let (body, headers) = harness.get("/v1/options/deribit/BTC", 503).await;
    assert_eq!(body["code"], "UPSTREAM_RATE_LIMITED");
    assert_eq!(headers[header::RETRY_AFTER], "7");
    let asked = harness.upstream.calls.lock().unwrap().len();
    let code = harness.code("/v1/options/deribit/BTC_USDC", 503).await;
    assert_eq!(code, "UPSTREAM_RATE_LIMITED");
    assert_eq!(harness.upstream.calls.lock().unwrap().len(), asked);
    // Bybit has nothing to do with it.
    harness.body("/v1/options/bybit/BTC").await;
}

fn retry_after(headers: &HeaderMap) -> u64 {
    let wait = headers[header::RETRY_AFTER].to_str().unwrap();
    wait.parse().unwrap()
}

#[tokio::test]
async fn a_ban_stops_every_request_to_that_venue_for_ten_minutes() {
    let harness = Harness::start(Duration::ZERO, &[]).await;
    harness.body("/v1/options").await;
    harness.upstream.fail("tickers", 403);
    let (body, headers) = harness.get("/v1/options/bybit/BTC", 503).await;
    assert_eq!(body["code"], "UPSTREAM_RATE_LIMITED");
    // The 7 seconds the reply names are not enough.
    assert!((590..=600).contains(&retry_after(&headers)));
    harness.upstream.mend();
    let asked = harness.upstream.count("/v5/");
    let code = harness.code("/v1/options/bybit/ETH", 503).await;
    assert_eq!(code, "UPSTREAM_RATE_LIMITED");
    assert_eq!(harness.upstream.count("/v5/"), asked);
}

#[tokio::test]
async fn a_later_refusal_does_not_shorten_a_ban() {
    let harness = Harness::start(Duration::ZERO, &[]).await;
    harness.upstream.fail("currency=BTC", 429);
    harness.upstream.fail("currency=USDC", 403);
    harness.upstream.hold("currency=BTC");
    let refused = harness.get("/v1/options/deribit/BTC", 503);
    let banned = async {
        while harness.upstream.count("currency=BTC") == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        harness.get("/v1/options/deribit/BTC_USDC", 503).await;
        harness.upstream.held.lock().unwrap().clear();
    };
    let ((_, headers), ()) = tokio::join!(refused, banned);
    assert!(retry_after(&headers) > 590);
    // ETH was never asked for, so this is the ban itself.
    let (_, headers) = harness.get("/v1/options/deribit/ETH", 503).await;
    assert!(retry_after(&headers) > 590);
    assert_eq!(harness.upstream.count("currency=ETH"), 0);
}

#[tokio::test]
async fn a_venue_that_hangs_does_not_hold_up_the_others() {
    let harness = Harness::start(CACHED, &[]).await;
    harness.upstream.hold("option-base-coins");
    let (body, headers) = harness.get("/v1/options", 200).await;
    assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
    assert_eq!(body["venues"][1]["underlyings"], Value::Null);
    assert!(!ids(&body["venues"][0]).is_empty() && !ids(&body["venues"][2]).is_empty());

    // It was read on, and is there for the next one.
    harness.upstream.mend();
    let body = harness.body("/v1/options").await;
    assert!(!ids(&body["venues"][1]).is_empty());
    assert_eq!(harness.upstream.count("option-base-coins"), 1);
}

#[tokio::test]
async fn binances_quotes_do_not_wait_for_what_goes_with_them() {
    let harness = Harness::start(CACHED, &[]).await;
    harness.upstream.hold("/eapi/v1/index");
    harness.upstream.hold("/eapi/v1/openInterest");
    let body = harness.body("/v1/options/binance/BTC").await;
    assert_eq!(body["indexPrice"], Value::Null);
    assert_eq!(body["openInterestAt"], Value::Null);
    assert!(body["expiries"][0]["atmIv"].is_number());

    harness.upstream.mend();
    let body = harness.body("/v1/options/binance/BTC").await;
    assert_eq!(body["indexPrice"], 49_782.57543478);
    assert_eq!(body["openInterestAt"], 1_798_366_860_000u64);
    assert_eq!(harness.upstream.count("/eapi/v1/index"), 1);
    assert_eq!(harness.upstream.count("/eapi/v1/openInterest"), 1);
}

#[tokio::test]
async fn an_old_index_makes_binances_chain_stale() {
    let harness = Harness::start(Duration::ZERO, &[]).await;
    let first = harness.body("/v1/options/binance/BTC").await;
    assert_eq!(first["stale"], false);
    let is_stale = || async {
        let (body, headers) = harness.get("/v1/options/binance/BTC", 200).await;
        assert_eq!(body["indexPrice"], first["indexPrice"]);
        assert_eq!(
            headers[header::CACHE_CONTROL] == "no-cache",
            body["stale"] == true
        );
        body["stale"] == true
    };
    harness.upstream.fail("/eapi/v1/index", 500);
    assert!(is_stale().await);
    harness.upstream.mend();
    assert!(!is_stale().await);
    // The same when it hangs.
    harness.upstream.hold("/eapi/v1/index");
    assert!(is_stale().await);
}

#[tokio::test]
async fn what_does_not_exist_is_refused() {
    let harness = Harness::start(CACHED, &[]).await;
    for path in [
        "/v1/options?venue=bybit",
        "/v1/options/okx/BTC",
        "/v1/options/deribit/BTC?strikes=5",
        "/v1/options/deribit/BTC?contracts=maybe",
        "/v1/volatility/BTC?days=0",
        "/v1/volatility/BTC?days=3651",
    ] {
        assert_eq!(harness.code(path, 400).await, "VALIDATION_ERROR");
    }
    assert!(harness.upstream.calls.lock().unwrap().is_empty());
    for path in [
        "/v1/options/deribit/DOGE",
        "/v1/options/deribit/DOGE_USDC",
        "/v1/options/bybit/NOPE",
        "/v1/options/binance/CL",
        "/v1/volatility/SOL",
    ] {
        assert_eq!(harness.code(path, 404).await, "UNDERLYING_NOT_FOUND");
    }
    // An unknown name never reaches a venue.
    assert_eq!(harness.upstream.count("NOPE"), 0);
}

#[tokio::test]
async fn a_venue_switched_off_is_not_there() {
    let harness = Harness::start(CACHED, &[Venue::Deribit, Venue::Binance]).await;
    let body = harness.body("/v1/options").await;
    let venues = body["venues"].as_array().unwrap();
    assert_eq!(venues.len(), 1);
    assert_eq!(venues[0]["venue"], "bybit");
    for path in ["/v1/options/deribit/BTC", "/v1/options/binance/BTC"] {
        assert_eq!(harness.code(path, 404).await, "UNDERLYING_NOT_FOUND");
    }
    assert_eq!(harness.code("/v1/volatility/BTC", 503).await, "SOURCE_OFF");
    assert_eq!(harness.upstream.count("public"), 0);
    assert_eq!(harness.upstream.count("eapi"), 0);

    let harness = Harness::start(CACHED, &Venue::ALL).await;
    assert_eq!(harness.body("/v1/options").await["venues"], json!([]));
}

#[tokio::test]
async fn volatility_is_read_page_by_page() {
    let harness = Harness::start(CACHED, &[]).await;
    let body = harness.body("/v1/volatility/btc").await;
    assert_eq!(body["coin"], "BTC");
    assert_eq!(body["realizedWindowDays"], 30);
    assert_eq!(body["columns"], json!(["time", "dvol", "realized"]));
    let history = body["history"].as_array().unwrap();
    assert_eq!(history.len(), 45);
    assert_eq!(history[0], json!([1_616_544_000_000u64, 95.04, 89.24]));
    assert_eq!(history[44], json!([1_798_329_600_000u64, 60.92, 84.15]));

    let last = harness.body("/v1/volatility/BTC?days=1").await;
    assert_eq!(last["history"], json!([history[44]]));
    assert_eq!(harness.upstream.count("get_volatility_index_data"), 2);
    assert_eq!(harness.upstream.count("instrument_name=BTC-PERPETUAL"), 1);
}
