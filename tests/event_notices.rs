//! What exchanges and offices announce. Lighter's and KuCoin's notices, the
//! Fed's and the SEC's feeds are as they answered on 27 December 2026,
//! shortened. Bybit refuses this address: its replies are put together from the
//! documentation and the titles its card quotes.

use std::sync::{Arc, Mutex};

use axum::{
    extract::{RawQuery, State},
    http::{StatusCode, Uri},
    response::{IntoResponse, Response},
    Router,
};
use ferris_market_data_backend::events::{
    record::{Importance, Kind, Precision, Record},
    sources::{
        notices::{Bybit, KuCoin, Lighter},
        press::Press,
        Reach, Reader, SourceError,
    },
};
use serde_json::Value;

type Answer = fn(&str) -> Option<String>;

/// Answers path and query, and keeps what was asked.
async fn serve(answer: Answer) -> (String, Arc<Mutex<Vec<String>>>) {
    type Shared = (Answer, Arc<Mutex<Vec<String>>>);
    async fn respond(
        State((answer, asked)): State<Shared>,
        uri: Uri,
        RawQuery(query): RawQuery,
    ) -> Response {
        let path = format!("{}?{}", uri.path(), query.unwrap_or_default());
        asked.lock().unwrap().push(path.clone());
        match answer(&path) {
            Some(body) => body.into_response(),
            None => StatusCode::NOT_FOUND.into_response(),
        }
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let asked = Arc::default();
    let mock = Router::new()
        .fallback(respond)
        .with_state((answer, Arc::clone(&asked)));
    tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
    (base, asked)
}

fn titled<'a>(records: &'a [Record], title: &str) -> &'a Record {
    let found = records.iter().find(|record| record.title.contains(title));
    found.unwrap_or_else(|| panic!("no {title}"))
}

fn topic(record: &Record) -> &str {
    record.topic.as_deref().unwrap()
}

#[tokio::test]
async fn lighters_notices_have_their_topic_their_coins_and_an_exact_time() {
    let (base, _) = serve(|path| {
        assert_eq!(path, "/api/v1/announcement?");
        Some(include_str!("fixtures/events/lighter.json").into())
    })
    .await;
    let records = Lighter::new(&base).unwrap().read().await.unwrap();

    let upgrade = titled(&records, "Network Upgrade");
    assert_eq!(
        (topic(upgrade), upgrade.importance),
        ("maintenance", Importance::Medium)
    );
    // 27 December, 13:00 UTC; said on the 23rd.
    assert_eq!(upgrade.at, Some(1_798_376_400_000));
    assert_eq!(upgrade.published_at, Some(1_798_065_986_000));
    assert_eq!(upgrade.exchange.as_deref(), Some("lighterxyz"));
    assert_eq!(upgrade.url.as_deref(), Some("https://lighter.xyz"));
    assert!(upgrade.id == "lighter:1798065986");
    let detail = upgrade.detail.as_deref().unwrap();
    assert!(detail.starts_with("We will be performing a network upgrade"));
    assert!(detail.chars().count() <= 200);

    let leverage = titled(&records, "Leverage Update");
    assert_eq!(
        (topic(leverage), &leverage.assets[..]),
        ("leverage", &["CRO".to_string()][..])
    );
    assert_eq!(leverage.at, None);
    let delisting = titled(&records, "Market Delisting");
    assert_eq!(topic(delisting), "delisting");
    let listing = titled(&records, "New Listings");
    assert_eq!(
        (topic(listing), &listing.assets[..]),
        ("listing", &["NOT".to_string(), "BIO".into()][..])
    );
    // `$50M` is no coin.
    let caps = titled(&records, "$CRCL");
    assert_eq!(
        (topic(caps), &caps.assets[..]),
        ("other", &["CRCL".to_string()][..])
    );
    // "today at 17:15 UTC"
    assert_eq!(titled(&records, "Scheduled Deployment").at, None);
    for title in ["Earnings", "Rewards", "Points"] {
        assert!(!records.iter().any(|record| record.title.contains(title)));
    }
}

#[tokio::test]
async fn a_corrected_notice_of_lighter_is_the_same_one() {
    let (base, _) = serve(|_| {
        let page = include_str!("fixtures/events/lighter.json");
        let mut page: Value = serde_json::from_str(page).unwrap();
        let notices = page["announcements"].as_array_mut().unwrap();
        let mut upgrade = notices.iter().find(|n| n["created_at"] == 1_798_065_986);
        let mut upgrade = upgrade.take().unwrap().clone();
        let text = upgrade["content"].as_str().unwrap();
        upgrade["content"] = text.replace("13:00", "15:00").into();
        // Another one of the same second, listed above it.
        let mut other = upgrade.clone();
        other["title"] = "Leverage Update".into();
        *notices = vec![other, upgrade];
        Some(page.to_string())
    })
    .await;
    let lighter = Lighter::new(&base).unwrap();
    let records = lighter.read().await.unwrap();
    let upgrade = titled(&records, "Network Upgrade");
    // As before the correction, two hours later.
    assert_eq!(upgrade.id, "lighter:1798065986");
    assert_eq!(upgrade.at, Some(1_798_383_600_000));
    assert_eq!(titled(&records, "Leverage").id, "lighter:1798065986:2");
    // What left the list is off.
    assert_eq!(lighter.source().reach, Reach::Ahead);
}

#[tokio::test]
async fn bybits_notice_keeps_its_id_under_another_title() {
    let (base, _) = serve(|path| {
        let title = match path.contains("type=delistings") {
            true => "delisting-of-flex-dec-25",
            false => "delisting-of-flex-moved-to-dec-28",
        };
        let notice = serde_json::json!({
            "title": "Delisting of FLEXUSDT", "publishTime": 1_798_019_725_000_u64,
            "url": format!("https://announcements.bybit.com/en-US/article/{title}--blt1a2b/"),
        });
        Some(serde_json::json!({"result": {"list": [notice]}}).to_string())
    })
    .await;
    let records = Bybit::new(&base).unwrap().read().await.unwrap();
    assert_ne!(records[0].url, records[1].url);
    assert_eq!(records[0].id, records[1].id);
}

#[tokio::test]
async fn kucoins_notices_keep_their_type_and_the_date_of_their_title() {
    let (base, asked) = serve(|path| {
        assert!(path.contains("lang=en_US"));
        let page = match path.split_once("annType=")?.1.split('&').next()? {
            "delistings" => include_str!("fixtures/events/kucoin_delistings.json"),
            // One of them runs a contest beside.
            "new-listings" => {
                let page = include_str!("fixtures/events/kucoin_new_listings.json");
                let mut page: Value = serde_json::from_str(page).unwrap();
                let items = page["data"]["items"].as_array_mut().unwrap();
                let mut contest = items[0].clone();
                contest["annId"] = 1.into();
                contest["annType"] = serde_json::json!(["new-listings", "activities"]);
                items.push(contest);
                return Some(page.to_string());
            }
            "maintenance-updates" => include_str!("fixtures/events/kucoin_maintenance.json"),
            _ => return None,
        };
        Some(page.into())
    })
    .await;
    let records = KuCoin::new(&base).unwrap().read().await.unwrap();
    assert_eq!((records.len(), asked.lock().unwrap().len()), (7, 3));

    let flex = titled(&records, "FLEXUSDT");
    assert_eq!(
        (flex.id.as_str(), topic(flex)),
        ("kucoin:370439", "delisting")
    );
    assert_eq!(flex.assets, ["FLEX"]);
    // The title's date, and no more.
    assert_eq!(
        (flex.at, flex.precision),
        (Some(1_798_502_400_000), Precision::Day)
    );
    assert!(flex
        .url
        .as_ref()
        .unwrap()
        .starts_with("https://www.kucoin.com/announcement/"));
    assert_eq!(titled(&records, "HEIUSDT").assets, ["HEI", "MOVR"]);
    let several = titled(&records, "Multiple Tokens on");
    assert_eq!((several.at, several.assets.len()), (None, 0));
    let power = titled(&records, "Power Protocol");
    assert_eq!(
        (topic(power), &power.assets[..]),
        ("listing", &["POWER".to_string()][..])
    );
    assert_eq!(topic(titled(&records, "API Upgrade")), "maintenance");
}

#[tokio::test]
async fn bybits_notices_come_by_type_and_without_campaigns() {
    let (base, _) = serve(|path| {
        assert!(path.starts_with("/v5/announcements/index?locale=en-US&type="));
        let pages = include_str!("fixtures/events/bybit_announcements.json");
        let pages: Value = serde_json::from_str(pages).unwrap();
        let kind = path.split_once("type=")?.1.split('&').next()?;
        Some(pages.get(kind)?.to_string())
    })
    .await;
    let records = Bybit::new(&base).unwrap().read().await.unwrap();
    let topics: Vec<_> = records.iter().map(topic).collect();
    assert_eq!(topics, ["delisting", "listing", "maintenance"]);
    let coins: Vec<_> = records.iter().flat_map(|record| &record.assets).collect();
    assert_eq!(coins, ["FLEX", "CIBR", "MANTRA"]);
    let at: Vec<_> = records.iter().map(|record| record.at).collect();
    assert_eq!(at, [Some(1_798_156_800_000), None, Some(1_798_070_400_000)]);
    let ids: std::collections::HashSet<_> = records.iter().map(|record| &record.id).collect();
    assert_eq!(ids.len(), 3);
}

#[tokio::test]
async fn press_releases_have_title_time_and_link() {
    let (base, _) = serve(|path| {
        let feed = match path {
            "/feeds/press_all.xml?" => include_str!("fixtures/events/fed_press.xml"),
            "/news/pressreleases.rss?" => include_str!("fixtures/events/sec_press.xml"),
            _ => return None,
        };
        Some(feed.into())
    })
    .await;
    let fed = Press::federal_reserve(&base).unwrap().read().await.unwrap();
    assert_eq!(fed.len(), 2);
    let statement = titled(&fed, "issues FOMC statement");
    assert_eq!(statement.id, "federal-reserve:monetary20261209a");
    assert_eq!(
        (statement.kind, statement.importance),
        (Kind::Regulator, Importance::Medium)
    );
    // When it was published; it is nothing that happens at a time.
    assert_eq!(
        (statement.at, statement.published_at),
        (None, Some(1_796_842_800_000))
    );
    let capital = titled(&fed, "additional capital requirement");
    assert_eq!(capital.importance, Importance::Low);

    let sec = Press::sec(&base).unwrap().read().await.unwrap();
    let rules = titled(&sec, "SEC Rescinds Regulation NMS Rules");
    assert_eq!(rules.id, "sec:cd140cd6-892c-42f4-bf5c-c23a41c2ab9f");
    assert_eq!(
        rules.title,
        "SEC Rescinds Regulation NMS Rules 611 and 610(e)"
    );
    assert_eq!(rules.published_at, Some(1_797_628_359_000));
    assert!(rules
        .url
        .as_ref()
        .unwrap()
        .starts_with("https://www.sec.gov/newsroom/"));
}

#[tokio::test]
async fn a_reply_without_a_notice_is_an_error() {
    let (base, _) = serve(|_| {
        Some(r#"{"announcements": [], "result": {"list": []}, "data": {"items": []}}"#.into())
    })
    .await;
    let readers: [Box<dyn Reader>; 4] = [
        Box::new(Lighter::new(&base).unwrap()),
        Box::new(Bybit::new(&base).unwrap()),
        Box::new(KuCoin::new(&base).unwrap()),
        Box::new(Press::sec(&base).unwrap()),
    ];
    for reader in readers {
        let read = reader.read().await;
        assert!(matches!(read, Err(SourceError::Data(_))), "{read:?}");
    }
}

#[tokio::test]
#[ignore = "calls Lighter, KuCoin, federalreserve.gov and sec.gov (with FERRIS_CONTACT_EMAIL)"]
async fn live_notices() {
    let readers: [Box<dyn Reader>; 4] = [
        Box::new(Lighter::from_env().unwrap()),
        Box::new(KuCoin::from_env().unwrap()),
        Box::new(Press::federal_reserve("https://www.federalreserve.gov").unwrap()),
        Box::new(Press::sec("https://www.sec.gov").unwrap()),
    ];
    for reader in readers {
        let records = reader.read().await.unwrap();
        println!("{} {}", reader.source().id, records.len());
        for record in &records {
            let topic = record.topic.as_deref().unwrap_or("-");
            println!(
                "  {topic} {:?} {:?} {}",
                record.at, record.assets, record.title
            );
        }
    }
}
