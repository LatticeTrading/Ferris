use super::*;
use tokio::time::advance;

fn budget_of(weight: u32) -> Budget {
    Budget::new(Limits {
        weight,
        connections: DEFAULT_CONNECTIONS,
    })
}

fn seconds(seconds: u64) -> Result<(), Refused> {
    Err(Refused {
        retry_after: Some(Duration::from_secs(seconds)),
    })
}

const NEVER: Result<(), Refused> = Err(Refused { retry_after: None });

#[tokio::test(start_paused = true)]
async fn background_work_leaves_viewers_a_part_and_they_are_never_refused() {
    let budget = budget_of(100);
    drop(budget.viewer("l2Book", 40));
    advance(Duration::from_secs(10)).await;
    assert!(budget.ask("census", 30).is_ok());
    assert_eq!(budget.last_minute(), 70);

    // The viewer's 40 are a minute old in 50 seconds, the census's 30 in 60.
    assert_eq!(budget.ask("census", 2).map(drop), seconds(50));
    assert_eq!(budget.ask("census", 41).map(drop), seconds(60));
    assert_eq!(budget.ask("census", 71).map(drop), NEVER);
    assert_eq!(budget.last_minute(), 70, "a refusal costs nothing");

    assert!(budget.ask_for_viewer("marketHistory", 30).is_ok());
    let full = budget.ask_for_viewer("marketHistory", 1);
    assert_eq!(full.map(drop), seconds(50));
    drop(budget.viewer("candleSnapshot", 104));
    assert_eq!(budget.last_minute(), 204);
    assert_eq!(budget.last_minute_of("census"), 30);

    advance(Duration::from_secs(60)).await;
    assert_eq!(budget.last_minute(), 0);
    assert!(budget.ask("census", 70).is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_catalog_load_and_an_unknown_symbol_fit_beside_background_work() {
    let budget = budget_of(DEFAULT_WEIGHT);
    while budget.ask("census", 2).is_ok() {}
    drop(budget.viewer_requests("metaAndAssetCtxs", 20, 15));
    advance(Duration::from_secs(30)).await;
    drop(budget.viewer_requests("metaAndAssetCtxs", 20, 10));
    assert!(budget.last_minute() <= 1_200);
}

#[tokio::test(start_paused = true)]
async fn after_a_start_background_work_waits_a_minute_and_viewers_do_not() {
    let budget = budget_of(1_000);
    let limits = budget.limits();
    budget.start(limits);
    assert_eq!(budget.ask("census", 2).map(drop), seconds(60));
    assert!(budget.ask_once("closes", 2).is_err());
    drop(budget.viewer("l2Book", 2));
    assert!(budget.ask_for_viewer("marketHistory", 45).is_ok());
    advance(Duration::from_secs(60)).await;
    assert!(budget.ask("census", 2).is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_429_stops_background_work_for_longer_each_time() {
    let budget = budget_of(1_000);
    for pause in [60, 120, 240, 480, 600, 600] {
        budget.rate_limited();
        assert_eq!(budget.ask("census", 2).map(drop), seconds(pause));
        assert_eq!(budget.ask_once("closes", 2).map(drop), seconds(pause + 5));
        drop(budget.viewer("l2Book", 2));
        advance(Duration::from_secs(pause)).await;
        assert!(budget.ask("census", 2).is_ok());
    }
    advance(LONGEST_PAUSE).await;
    budget.rate_limited();
    assert_eq!(budget.ask("census", 2).map(drop), seconds(60));

    // Several calls refused at once are one refusal.
    advance(Duration::from_secs(20)).await;
    budget.rate_limited();
    assert_eq!(budget.ask("census", 2).map(drop), seconds(60));
}

#[tokio::test(start_paused = true)]
async fn one_time_loads_have_a_share_of_their_own() {
    let budget = budget_of(1_000);
    assert!(budget.ask_once("closes", 240).is_ok());
    assert_eq!(budget.ask_once("closes", 1).map(drop), seconds(60));
    assert!(budget.ask("census", 460).is_ok());
    advance(Duration::from_secs(60)).await;
    assert!(budget.ask_once("closes", 100).is_ok());

    let small = budget_of(200);
    assert_eq!(small.ask_once("closes", 101).map(drop), NEVER);
    assert!(small.ask_once("closes", 100).is_ok());
    assert_eq!(small.ask_once("funding", 1).map(drop), seconds(60));
}

#[tokio::test(start_paused = true)]
async fn one_time_loads_stand_back_for_refused_work() {
    let budget = budget_of(100);
    drop(budget.viewer("l2Book", 40));
    advance(Duration::from_secs(30)).await;
    assert_eq!(budget.ask("census", 40).map(drop), seconds(30));
    // It would fit, but the census has been waiting for the room.
    assert_eq!(budget.ask_once("closes", 20).map(drop), seconds(35));
    advance(Duration::from_secs(30)).await;
    assert!(budget.ask("census", 40).is_ok());
    advance(Duration::from_secs(5)).await;
    assert!(budget.ask_once("closes", 20).is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_reply_corrects_what_its_request_cost() {
    let budget = budget_of(1_000);
    let candles = budget.viewer("candleSnapshot", weight("candleSnapshot", 5_000));
    assert_eq!(budget.last_minute(), 104);
    candles.correct(weight("candleSnapshot", 61));
    assert_eq!(budget.last_minute(), 22);
    let load = budget.viewer_requests("metaAndAssetCtxs", 20, 11);
    load.correct_requests(3);
    let spent = Spending {
        requests: 3,
        weight: 60,
    };
    assert_eq!(budget.totals()["metaAndAssetCtxs"], spent);
    advance(WINDOW).await;
    assert_eq!(budget.last_minute(), 0);
    load.correct_requests(9);
    assert_eq!(budget.totals()["metaAndAssetCtxs"], spent);
}

#[tokio::test(start_paused = true)]
async fn background_work_through_ccxt_is_counted_once() {
    let budget = budget_of(1_000);
    let asked = budget.ask_once("closes", weight("candleSnapshot", 365));
    asked.unwrap().for_ccxt("candleSnapshot");
    drop(budget.ccxt("l2Book", 2));
    let call = budget.ccxt("candleSnapshot", 104);
    assert_eq!(budget.last_minute_of("closes"), 27);
    call.correct(21);
    assert_eq!(budget.last_minute_of("closes"), 21);
    assert_eq!(budget.last_minute(), 23);
    drop(budget.ccxt("candleSnapshot", 104));
    assert_eq!(budget.last_minute_of("candleSnapshot"), 104, "a viewer's");

    // One whose call never came does not cover for a viewer later.
    let asked = budget.ask("closes", 27).unwrap();
    asked.for_ccxt("candleSnapshot");
    advance(WINDOW).await;
    drop(budget.ccxt("candleSnapshot", 22));
    assert_eq!(budget.last_minute_of("candleSnapshot"), 22);
}

#[test]
fn settings_are_checked() {
    let parse = |weight: &str, connections: &str| {
        Limits::parse(|name| {
            let value = match name {
                "HYPERLIQUID_WEIGHT" => weight,
                _ => connections,
            };
            (!value.is_empty()).then(|| value.to_string())
        })
    };
    assert_eq!(parse("", "").unwrap(), Limits::default());
    let limits = Limits {
        weight: 200,
        connections: 3,
    };
    assert_eq!(parse("200", " 3 ").unwrap(), limits);
    for (weight, connections) in [("0", ""), ("1201", ""), ("x", ""), ("", "2"), ("", "11")] {
        assert!(
            parse(weight, connections).is_err(),
            "{weight} {connections}"
        );
    }
}

#[test]
fn viewers_and_own_sockets_share_the_connections() {
    for connections in 3..=10 {
        let budget = Budget::new(Limits {
            weight: 1,
            connections,
        });
        let most = crate::exchanges::ccxt::Venue::Hyperliquid.live_connections();
        let viewers = budget.viewer_connections(most);
        let own: Vec<_> = std::iter::from_fn(|| budget.socket()).collect();
        assert!(viewers >= 1 && !own.is_empty());
        assert_eq!(viewers + 1 + own.len(), connections);
        drop(own);
        assert!(
            budget.socket().is_some(),
            "a closed socket gives its place back"
        );
    }
}
