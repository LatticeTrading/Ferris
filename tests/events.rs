//! `GET /v1/events` over copies of the pages of the BLS, the BEA and the Fed
//! as they were on 27 December 2026, shortened (`tests/fixtures/events/`).
//! Each has a date in 2099 added, so that something is always ahead.

use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    extract::State,
    http::{header, HeaderMap, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use ferris_market_data_backend::{
    events::{
        self,
        record::{Kind, Record},
        sources::{
            bea::Bea,
            bls::{self, Figures},
            federal_reserve, Reach, Reader, Source, SourceError,
        },
        Events, Readers,
    },
    exchanges::registry::ExchangeRegistry,
    hyperliquid::{
        budget::{Budget, Limits},
        outcomes::{OutcomesConfig, OutcomesService},
    },
    recorder::{Recorder, RecorderConfig},
};
use serde_json::{json, Value};

/// 2026-01-01 and 2028-01-01, 00:00 UTC.
const FROM: u64 = 1_767_225_600_000;
const TO: u64 = 1_830_297_600_000;
const CPI: &str = "/schedule/news_release/cpi.htm";
const FIGURES: &str = "/publicAPI/v1/timeseries/data/";

/// Every office at one address.
struct Offices {
    base: String,
    pages: Mutex<HashMap<&'static str, String>>,
    asked: Mutex<Vec<String>>,
}

impl Offices {
    async fn start() -> Arc<Self> {
        let in_2099 =
            "<tr><td>December 2098</td><td>Jan. 13, 2099</td><td>08:30 AM</td></tr></tbody>";
        let bls = |page: &str| page.replace("</tbody>", in_2099);
        let bea = include_str!("fixtures/events/bea_release_dates.json");
        let meetings = include_str!("fixtures/events/fed_meetings.htm");
        let meeting = "<h4><a id=\"1\">2099 FOMC Meetings</a></h4>\
            <div class=\"fomc-meeting__month\">January</div>\
            <div class=\"fomc-meeting__date\">26-27</div>";
        let pages = [
            (CPI, bls(include_str!("fixtures/events/bls_cpi.htm"))),
            (
                "/schedule/news_release/empsit.htm",
                bls(include_str!("fixtures/events/bls_empsit.htm")),
            ),
            (
                "/schedule/news_release/ppi.htm",
                bls(include_str!("fixtures/events/bls_ppi.htm")),
            ),
            (
                FIGURES,
                include_str!("fixtures/events/bls_figures.json").into(),
            ),
            (
                "/API/signup/release_dates.json",
                bea.replace(
                    "\"2027-07-29T12:30:00+00:00\"",
                    "\"2027-07-29T12:30:00+00:00\", \"2099-07-29T12:30:00+00:00\"",
                ),
            ),
            (
                "/monetarypolicy/fomccalendars.htm",
                format!("{meetings}{meeting}"),
            ),
            (
                "/json/calendar.json",
                include_str!("fixtures/events/fed_calendar.json").into(),
            ),
        ];
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let offices = Arc::new(Self {
            base: format!("http://{}", listener.local_addr().unwrap()),
            pages: Mutex::new(pages.into()),
            asked: Mutex::default(),
        });
        let mock = Router::new()
            .fallback(Self::respond)
            .with_state(offices.clone());
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
        offices
    }

    async fn respond(State(offices): State<Arc<Self>>, uri: Uri) -> Response {
        offices.asked.lock().unwrap().push(uri.path().to_string());
        // One year stands for all of them.
        if uri.path().starts_with("/schedule/20") {
            let ahead =
                |date, name| format!("<tr><td>{date}</td><td>08:30 AM</td><td>{name}</td></tr>");
            let page = include_str!("fixtures/events/bls_2025.htm");
            let rows = [
                ahead(
                    "Tuesday, January 13, 2099",
                    "Consumer Price Index for December 2098",
                ),
                ahead(
                    "Friday, February 06, 2099",
                    "Employment Situation for January 2099",
                ),
                "</tbody>".into(),
            ];
            return page.replace("</tbody>", &rows.concat()).into_response();
        }
        match offices.pages.lock().unwrap().get(uri.path()) {
            Some(page) => page.clone().into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        }
    }

    fn set(&self, path: &'static str, page: String) {
        self.pages.lock().unwrap().insert(path, page);
    }

    fn page(&self, path: &str) -> String {
        self.pages.lock().unwrap()[path].clone()
    }

    fn readers(&self) -> Readers {
        Readers {
            readers: vec![
                Box::new(bls::Calendar::new(&self.base).unwrap()),
                Box::new(Bea::new(&self.base).unwrap()),
                Box::new(federal_reserve::Calendar::new(&self.base).unwrap()),
            ],
            figures: Some(Figures::new(&self.base).unwrap()),
            outcomes: None,
        }
    }
}

struct Server {
    events: Events,
    base: String,
}

impl Server {
    async fn start(readers: Option<Readers>, recorder: &Recorder) -> Self {
        let registry = Arc::new(ExchangeRegistry::new());
        let events = Events::start(readers, recorder, registry).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = events::router(events.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self { events, base }
    }

    async fn get(&self, query: &str) -> (StatusCode, Value, HeaderMap) {
        let response = reqwest::get(format!("{}/v1/events{query}", self.base));
        let response = response.await.unwrap();
        let (status, headers) = (response.status(), response.headers().clone());
        (status, response.json().await.unwrap(), headers)
    }

    /// The reply once `is_ready` says so.
    async fn once(&self, query: &str, is_ready: impl Fn(&Value) -> bool) -> Value {
        for _ in 0..1_000 {
            let (status, body, _) = self.get(query).await;
            if status == StatusCode::OK && is_ready(&body) {
                return body;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("never ready: {:?}", self.get(query).await);
    }
}

async fn no_recorder() -> Recorder {
    Recorder::start(RecorderConfig::default()).await
}

fn event<'a>(body: &'a Value, id: &str) -> &'a Value {
    let events = body["events"].as_array().unwrap();
    let event = events.iter().find(|event| event["id"] == id);
    event.unwrap_or_else(|| panic!("no {id} in {body}"))
}

/// All three have answered.
fn is_read(body: &Value) -> bool {
    let sources = body["sources"].as_array().unwrap();
    sources.len() == 3 && sources.iter().all(|source| source["stale"] == false)
}

#[tokio::test]
async fn the_offices_dates_are_one_list_with_what_was_published() {
    let offices = Offices::start().await;
    let server = Server::start(Some(offices.readers()), &no_recorder().await).await;
    let both_years = format!("?from={FROM}&to={TO}");
    // The figures come as a second step, 5 seconds after the dates.
    let with_figures = |body: &Value| {
        is_read(body) && {
            let mut events = body["events"].as_array().unwrap().iter();
            events.any(|event| !event["values"].is_null())
        }
    };
    let body = server.once(&both_years, with_figures).await;

    let cpi = event(&body, "bls:cpi:2026-12");
    // 08:30 in New York.
    assert_eq!(cpi["at"], 1_799_847_000_000_u64);
    let mut rest = cpi.clone();
    let values = rest.as_object_mut().unwrap().remove("values").unwrap();
    assert_eq!(
        rest,
        json!({
            "id": "bls:cpi:2026-12", "source": "bls", "kind": "release", "topic": "cpi",
            "importance": "high", "title": "US CPI, December", "detail": null,
            "at": 1_799_847_000_000_u64, "until": null, "precision": "minute",
            "tentative": false, "publishedAt": null, "seenAt": null, "updatedAt": null,
            "exchange": null, "assets": [], "odds": null,
            "url": "https://www.bls.gov/news.release/cpi.nr0.htm",
        })
    );
    assert_eq!(
        values,
        json!([
            {"name": "CPI, month on month", "unit": "percent", "actual": null,
             "previous": -0.08, "revised": false},
            {"name": "CPI, year on year", "unit": "percent", "actual": null,
             "previous": 3.68, "revised": false},
        ])
    );
    let jobs = event(&body, "bls:jobs:2026-11");
    assert_eq!(jobs["values"][1]["name"], "Unemployment rate");
    assert_eq!(jobs["values"][1]["actual"], 4.0);
    // Nobody follows the figures of producer prices.
    assert_eq!(event(&body, "bls:ppi:2026-12")["values"], Value::Null);

    let decision = event(&body, "fed:decision:2027-01");
    // 14:00 in New York.
    assert_eq!(decision["at"], 1_801_076_400_000_u64);
    assert_eq!(
        (&decision["kind"], &decision["topic"]),
        (&json!("fed"), &json!("decision"))
    );
    assert_eq!(
        event(&body, "bea:gdp:2027-01-28")["at"],
        1_801_143_000_000_u64
    );
    let minutes = event(&body, "fed:minutes:2026-12-30");
    assert_eq!(minutes["title"], "Fed minutes, meeting of December 8-9");

    let times = body["events"].as_array().unwrap().iter();
    let times: Vec<_> = times.map(|e| e["at"].as_u64().unwrap()).collect();
    assert!(times.is_sorted());
    let covers = |id: &str| {
        let mut sources = body["sources"].as_array().unwrap().iter();
        let source = sources.find(|source| source["id"] == id).unwrap();
        (
            source["coversFrom"].as_u64(),
            source["coversUntil"].as_u64(),
        )
    };
    // 24 October 2025, and 13 January 2099.
    assert_eq!(
        covers("bls"),
        (Some(1_761_309_000_000), Some(4_071_994_200_000))
    );

    let (_, high, headers) = server
        .get(&format!(
            "{both_years}&kinds=release&importance=high&limit=2"
        ))
        .await;
    assert_eq!(headers[header::CACHE_CONTROL], "public, max-age=30");
    assert_eq!(high["events"].as_array().unwrap().len(), 2);
    assert_eq!(high["total"], 8);
    server.events.stop().await;
}

#[tokio::test]
async fn half_a_page_changes_nothing() {
    let offices = Offices::start().await;
    let calendar = bls::Calendar::new(&offices.base).unwrap();
    assert_eq!(calendar.read().await.unwrap().len(), 18);
    let whole = offices.page(CPI);
    for broken in [
        whole.replace("Feb. 11, 2027", "to be announced"),
        whole
            .replace("Jan. 13, 2099", "Jan. 13, 2020")
            .replace(", 2027", ", 2020"),
        "<html>We are down for maintenance</html>".into(),
    ] {
        offices.set(CPI, broken);
        assert!(matches!(calendar.read().await, Err(SourceError::Data(_))));
    }

    let page = "/monetarypolicy/fomccalendars.htm";
    let fed = federal_reserve::Calendar::new(&offices.base).unwrap();
    assert!(fed.read().await.is_ok());
    offices.set(
        page,
        offices.page(page).replace("26-27", "late in the month"),
    );
    assert!(matches!(fed.read().await, Err(SourceError::Data(_))));
}

/// The pages by year have dates ahead too, and are read only once.
#[tokio::test]
async fn a_release_that_is_called_off_goes_from_the_list() {
    let offices = Offices::start().await;
    let calendar = bls::Calendar::new(&offices.base).unwrap();
    let has = |records: &[Record], id: &str| records.iter().any(|record| record.id == id);
    let first = calendar.read().await.unwrap();
    // On the page of the year alone, and on both.
    assert!(!has(&first, "bls:jobs:2099-01"));
    assert!(has(&first, "bls:cpi:2098-12") && has(&first, "bls:cpi:2025-09"));
    let called_off = offices.page(CPI).replace("December 2098", "November 2098");
    offices.set(CPI, called_off.replace("Jan. 13, 2099", "Dec. 10, 2098"));
    let next = calendar.read().await.unwrap();
    assert!(!has(&next, "bls:cpi:2098-12") && has(&next, "bls:cpi:2025-09"));
}

#[tokio::test]
async fn the_limit_of_the_bls_is_an_error() {
    let offices = Offices::start().await;
    offices.set(
        FIGURES,
        r#"{"status":"REQUEST_NOT_PROCESSED","message":["daily threshold"],"Results":{}}"#.into(),
    );
    let figures = Figures::new(&offices.base).unwrap().read().await;
    assert!(matches!(
        figures,
        Err(SourceError::Data(_) | SourceError::Request(_))
    ));
}

#[tokio::test]
async fn switched_off_nothing_is_read() {
    let server = Server::start(None, &no_recorder().await).await;
    let (status, body, _) = server.get("").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "EVENTS_OFF");
    server.events.hand_in(STATUS, Ok(vec![change(1)])).await;
    assert_eq!(server.get("").await.1["code"], "EVENTS_OFF");
}

#[tokio::test]
async fn questions_that_make_no_sense_are_refused() {
    let offices = Offices::start().await;
    let server = Server::start(Some(offices.readers()), &no_recorder().await).await;
    for query in [
        "?colour=red",
        "?kinds=eclipse",
        "?from=5&to=1",
        "?importance=huge",
    ] {
        let (status, body, _) = server.get(query).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}");
        assert_eq!(body["code"], "VALIDATION_ERROR");
    }
}

fn outcomes(base_url: &str) -> OutcomesService {
    // Nothing is left of it: what viewers read as well is never refused.
    let budget = Budget::new(Limits::default());
    drop(budget.viewer("test", budget.limits().weight));
    OutcomesService::new(OutcomesConfig::new(base_url), budget).unwrap()
}

/// Hyperliquid's market on the decision of 27 January 2027, put in 2099.
async fn hyperliquid() -> String {
    async fn info(Json(asked): Json<Value>) -> String {
        match asked["type"].as_str().unwrap() {
            "outcomeMeta" => include_str!("fixtures/hyperliquid/outcome_meta.json").replace(
                "scheduledDecision:20270127-1900",
                "scheduledDecision:20990127-1900",
            ),
            "outcomeTemplates" => {
                include_str!("fixtures/hyperliquid/outcome_templates.json").into()
            }
            _ => include_str!("fixtures/hyperliquid/outcome_contexts.json").into(),
        }
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let mock = Router::new().route("/info", post(info));
    tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
    base
}

#[tokio::test]
async fn the_decision_a_market_is_about_has_its_odds() {
    let offices = Offices::start().await;
    let readers = Readers {
        figures: None,
        outcomes: Some(outcomes(&hyperliquid().await)),
        ..offices.readers()
    };
    let server = Server::start(Some(readers), &no_recorder().await).await;
    // 1 January 2099 to 1 January 2100.
    let query = "?from=4070908800000&to=4102444800000&kinds=fed";
    let has_odds = |body: &Value| !body["events"][0]["odds"].is_null();
    let body = server.once(query, has_odds).await;
    let odds = &body["events"][0]["odds"];
    let share = |name: &str| odds[name].as_f64().unwrap();
    // The mids add up to 0.993.
    assert!((share("increase") - 0.895_928).abs() < 1e-6);
    assert!((share("increase") + share("hold") + share("decrease") - 1.0).abs() < 1e-9);
    assert_eq!(odds["source"], "Hyperliquid");
    assert!(odds["fetchedAt"].as_u64() > Some(FROM));

    let (_, others, _) = server.get(&format!("?from={FROM}&to={TO}")).await;
    let mut others = others["events"].as_array().unwrap().iter();
    assert!(others.all(|event| event["odds"].is_null()));
}

/// What item 86 hands in.
const STATUS: Source = Source {
    id: "kucoin",
    part: "status",
    name: "KuCoin",
    url: "https://www.kucoin.com",
    every: Duration::from_secs(60),
    reach: Reach::Changes,
};

fn change(at: u64) -> Record {
    Record {
        at: Some(at),
        exchange: Some("kucoin".into()),
        ..Record::new(
            format!("kucoin:status:{at}"),
            "kucoin",
            Kind::Status,
            "closed".into(),
        )
    }
}

struct Folder(PathBuf);

impl Folder {
    async fn recorder(&self) -> Recorder {
        Recorder::start(RecorderConfig {
            path: Some(self.0.clone()),
            ..RecorderConfig::default()
        })
        .await
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn with_a_recorder_events_outlive_a_restart_and_what_came_since_is_new() {
    let name = format!("ferris-events-{}", std::process::id());
    let folder = Folder(std::env::temp_dir().join(name));
    let _ = std::fs::remove_dir_all(&folder.0);
    let offices = Offices::start().await;
    let whole = offices.page(CPI);
    let later = "<td>January 2027</td>\n<td>Feb. 11, 2027</td>\n<td>08:30 AM</td>";
    assert!(whole.contains(later));
    offices.set(CPI, whole.replace(later, ""));
    // Without the figures, which would take their 5 seconds.
    let readers = || {
        Some(Readers {
            figures: None,
            ..offices.readers()
        })
    };

    let query = format!("?from={FROM}&to={TO}");
    let recorder = folder.recorder().await;
    let server = Server::start(readers(), &recorder).await;
    server.once(&query, is_read).await;
    server
        .events
        .hand_in(STATUS, Ok(vec![change(FROM + 1)]))
        .await;
    let (_, body, _) = server.get(&query).await;
    let closed = event(&body, &format!("kucoin:status:{}", FROM + 1)).clone();
    assert!(closed["seenAt"].as_u64() > Some(FROM));
    server.events.stop().await;
    recorder.stop().await;

    offices.set(CPI, whole);
    let recorder = folder.recorder().await;
    let server = Server::start(readers(), &recorder).await;
    let body = server.once(&query, is_read).await;
    assert_eq!(event(&body, closed["id"].as_str().unwrap()), &closed);
    assert_eq!(event(&body, "bls:cpi:2026-12")["seenAt"], Value::Null);
    assert!(event(&body, "bls:cpi:2027-01")["seenAt"].as_u64() > Some(FROM));
    server.events.stop().await;
    recorder.stop().await;
}

#[tokio::test]
#[ignore = "calls bls.gov, bea.gov, federalreserve.gov and Hyperliquid; the BLS wants FERRIS_CONTACT_EMAIL"]
async fn live_calendars() {
    let readers = Readers {
        readers: vec![
            Box::new(bls::Calendar::from_env().unwrap()),
            Box::new(Bea::from_env().unwrap()),
            Box::new(federal_reserve::Calendar::from_env().unwrap()),
        ],
        figures: Some(Figures::from_env().unwrap()),
        outcomes: Some(outcomes("https://api.hyperliquid.xyz")),
    };
    let server = Server::start(Some(readers), &no_recorder().await).await;
    let query = "?from=1796083200000&to=1802000000000";
    let body = server
        .once(query, |body| {
            is_read(body) && {
                let mut events = body["events"].as_array().unwrap().iter();
                events.any(|event| !event["values"].is_null())
            }
        })
        .await;
    for event in body["events"].as_array().unwrap() {
        println!(
            "{} {} {} {} {}",
            event["at"], event["id"], event["title"], event["tentative"], event["values"]
        );
    }
    println!("{}", body["sources"]);
    let decided = |body: &Value| !event(body, "fed:decision:2027-01")["odds"].is_null();
    let body = server.once(query, decided).await;
    println!("{}", event(&body, "fed:decision:2027-01")["odds"]);
    assert_eq!(event(&body, "bls:cpi:2026-12")["at"], 1_799_847_000_000_u64);
    assert_eq!(
        event(&body, "fed:decision:2027-01")["at"],
        1_801_076_400_000_u64
    );
}
