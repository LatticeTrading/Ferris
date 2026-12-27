//! Item 106 over mocks of Wikimedia and of Hacker News' search.

use axum::http::StatusCode;
use serde_json::{json, Value};

#[allow(dead_code)]
#[path = "support/series.rs"]
mod support;
use support::{points, Setup, Upstream};

/// 2026-12-23T00:00:00Z, a Wednesday.
const THE_23RD: i64 = 1_797_984_000_000;
const DAY: i64 = 86_400_000;

/// As answered on 27 December 2026, without the 24th.
fn wikimedia(asked: &str) -> Option<String> {
    let user = "/metrics/pageviews/per-article/en.wikipedia/all-access/user";
    let (article, range) = asked.strip_prefix(user)?.split_once("/daily/")?;
    assert!(range.starts_with("2015070100/20"), "{range}");
    let day =
        |stamp: &str, views: u32| json!({"timestamp": stamp, "agent": "user", "views": views});
    let items = match article {
        "/Bitcoin" => vec![day("2026122300", 2350), day("2026122500", 3841)],
        "/Solana_(blockchain_platform)" => vec![day("2026122500", 228)],
        _ => return None,
    };
    Some(json!({ "items": items }).to_string())
}

#[tokio::test]
async fn views_of_the_article_by_day_and_a_missing_day_is_not_zero() {
    let upstream = Upstream::start(wikimedia).await;
    let mut setup = Setup::new();
    setup.set("WIKIMEDIA_BASE_URL", &upstream.base);
    setup.set("FERRIS_CONTACT_EMAIL", "someone@example.com");
    let harness = setup.start().await;
    let body = harness.body("/v1/series/asset.btc.wikipedia-views").await;
    let views = [(THE_23RD, 2350.0), (THE_23RD + 2 * DAY, 3841.0)];
    assert_eq!(points(&body), views);
    assert_eq!(
        json!([
            body["unit"],
            body["step"],
            body["shape"],
            body["partial"],
            body["sourceUrl"]
        ]),
        json!([
            "count",
            "day",
            "flow",
            false,
            "https://en.wikipedia.org/wiki/Bitcoin"
        ])
    );
    let body = harness.body("/v1/series/asset.sol.wikipedia-views").await;
    assert_eq!(body["name"], "Solana views on Wikipedia");
    // Its article has too few readers.
    assert!(harness.ids("?asset=AAVE&group=Attention").await.is_empty());
}

#[tokio::test]
async fn without_a_contact_wikipedia_is_left_out() {
    let upstream = Upstream::start(wikimedia).await;
    let mut setup = Setup::new();
    setup.set("WIKIMEDIA_BASE_URL", &upstream.base);
    setup.set("FERRIS_CONTACT_EMAIL", " ");
    let harness = setup.start().await;
    let path = "/v1/series/asset.btc.wikipedia-views";
    let (status, body, _) = harness.get(path).await;
    assert_eq!(
        (status, &body["code"]),
        (StatusCode::NOT_FOUND, &json!("SERIES_NOT_FOUND"))
    );
    let ids = harness.ids("?asset=BTC&group=Attention").await;
    assert_eq!(ids, ["asset.btc.hacker-news-stories"]);
    assert!(upstream.calls().is_empty());
}

/// 1,205 stories, newest first, a page at most 1,000 of them: one on Monday
/// 7 December 2026 at 00:00, none in the week after, 1,204 from 21 December on,
/// two in each second.
fn hacker_news(asked: &str) -> Option<String> {
    assert!(asked.contains("queryType=prefixNone&typoTolerance=false"));
    let monday = 1_796_601_600;
    let mut stories = vec![(0, monday)];
    stories.extend((0..1_204).map(|n| (n + 1, monday + 14 * 86_400 + n / 2)));
    stories.reverse();
    let bound = |sign: &str| -> i64 {
        let (_, bound) = asked.split_once(&format!("created_at_i{sign}")).unwrap();
        let digits = bound.split(|c: char| !c.is_ascii_digit()).next();
        digits.unwrap().parse().unwrap()
    };
    let within = bound("%3E%3D")..=bound("%3C%3D");
    let found: Vec<Value> = stories
        .into_iter()
        .filter(|(_, time)| within.contains(time))
        .map(|(id, time)| json!({"objectID": id.to_string(), "created_at_i": time}))
        .collect();
    let page = &found[..found.len().min(1_000)];
    Some(json!({"hits": page, "nbHits": found.len(), "nbPages": 1}).to_string())
}

#[tokio::test]
async fn stories_are_counted_once_each_by_weeks_from_monday() {
    let upstream = Upstream::start(hacker_news).await;
    let mut setup = Setup::new();
    setup.set("HACKER_NEWS_BASE_URL", &upstream.base);
    let harness = setup.start().await;
    let body = harness
        .body("/v1/series/asset.eth.hacker-news-stories")
        .await;
    let monday = 1_796_601_600_000;
    let week = 7 * DAY;
    let ended = [
        (monday, 1.0),
        (monday + week, 0.0),
        (monday + 2 * week, 1_204.0),
    ];
    // The week of 21 December is left out while it runs.
    let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as i64;
    let count = if now < monday + 3 * week { 2 } else { 3 };
    assert_eq!(points(&body), ended[..count]);
    assert_eq!(
        (&body["step"], &body["shape"]),
        (&json!("week"), &json!("flow"))
    );
    assert!(upstream.calls()[0].contains("query=ethereum&"));
}

#[tokio::test]
async fn a_refresh_asks_for_the_running_year_only() {
    let upstream = Upstream::start(hacker_news).await;
    let mut setup = Setup::new();
    setup.set("HACKER_NEWS_BASE_URL", &upstream.base);
    setup.config.ttl = Some(std::time::Duration::ZERO);
    let harness = setup.start().await;
    let path = "/v1/series/asset.eth.hacker-news-stories";
    let first = points(&harness.body(path).await);
    let asked = upstream.calls().len();
    assert!(asked > 10);
    // Until the refresh behind the kept copy is done.
    while upstream.calls().len() == asked {
        assert_eq!(points(&harness.body(path).await), first);
    }
    // For a day after its end a year still counts as running.
    let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_secs() as i64;
    for call in &upstream.calls()[asked..] {
        let from = call.split_once("created_at_i%3E%3D").unwrap().1;
        let from: i64 = from.split_once("%2C").unwrap().0.parse().unwrap();
        assert!(from >= now - 366 * 86_400, "{call}");
    }
}

#[tokio::test]
#[ignore = "calls wikimedia.org (with FERRIS_CONTACT_EMAIL) and hn.algolia.com"]
async fn live_attention() {
    let contact = std::env::var("FERRIS_CONTACT_EMAIL").unwrap();
    let mut setup = Setup::new();
    setup.config.settings = [("FERRIS_CONTACT_EMAIL".to_string(), contact)].into();
    setup.config.request_timeout = std::time::Duration::from_secs(20);
    let harness = setup.start().await;
    let body = harness.body("/v1/series/asset.btc.wikipedia-views").await;
    let views = points(&body);
    println!("{} days, {:?} to {:?}", views.len(), views[0], views.last());
    assert!(views.contains(&(THE_23RD + 2 * DAY, 3841.0)));
    for coin in ["btc", "eth"] {
        let started = std::time::Instant::now();
        let path = format!("/v1/series/asset.{coin}.hacker-news-stories");
        let weeks = points(&harness.body(&path).await);
        let sum: f64 = weeks.iter().map(|week| week.1).sum();
        println!(
            "{coin}: {sum} in {} weeks, {:?}, {:?}",
            weeks.len(),
            weeks.last(),
            started.elapsed()
        );
        assert!(sum > 3_000.0);
    }
}
