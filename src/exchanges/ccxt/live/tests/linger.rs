//! Which feeds outlive their last viewer, for how long, and who gives way when
//! a connection is full.

use super::*;
use crate::exchanges::ccxt::venue::CatalogScope;

fn spec(venue: Venue, key: &str) -> Arc<LiveSpec> {
    Arc::new(LiveSpec {
        key: key.into(),
        venue,
        scope: CatalogScope::Default,
        channel: LiveChannel::Client(RealtimeChannel::OrderBook),
        symbol: key.into(),
        timeframe: None,
        depth: None,
        params: json!({}),
        market: json!({}),
        url: "ws://linger.test".into(),
        slots: None,
        hash: format!("orderbook:{key}"),
        catalog: None,
        book_catalog: None,
        liquidation: None,
        config: super::catalog::provider_config(venue),
        candle_cache_key: None,
    })
}

fn owner(venue: Venue) -> UrlOwner {
    UrlOwner {
        venue,
        control: Arc::new(Mutex::new(Control {
            accepting: true,
            linger: LINGER,
            feeds: HashMap::new(),
        })),
        changed: Arc::new(Notify::new()),
        stop: watch::channel(false).0,
        finished: watch::channel(false).1,
        task: Mutex::new(None),
    }
}

fn attach(owner: &UrlOwner, spec: &Arc<LiveSpec>) -> (Arc<Feed>, RealtimeReceiver) {
    let receiver = owner.attach(Arc::clone(spec), false).unwrap().unwrap();
    (Arc::clone(&owner.control.lock().feeds[&spec.key]), receiver)
}

/// The feed's last publication came `ago`, after pauses of up to `pause`.
fn published_after(feed: &Feed, pause: Option<Duration>, ago: Duration) {
    let update = RealtimeUpdate::OrderBook(Arc::default());
    *feed.latest.lock() = Some(Latest {
        publication: Publication::at(1, update),
        at: Instant::now().checked_sub(ago).unwrap(),
        pause,
    });
}

fn published(feed: &Feed, ago: Duration) {
    published_after(feed, None, ago);
}

fn left(feed: &Feed, ago: Duration) {
    *feed.delivery.left_at.lock() = Some(Instant::now().checked_sub(ago).unwrap());
}

fn kept(owner: &UrlOwner) -> Vec<String> {
    let mut keys: Vec<_> = desired_feeds(&owner.control)
        .iter()
        .map(|feed| feed.spec.key.clone())
        .collect();
    keys.sort();
    keys
}

const RECENT: Duration = Duration::from_secs(1);

#[test]
fn a_feed_lingers_for_the_grace_period_and_only_while_it_publishes() {
    let owner = owner(Venue::Hyperliquid);
    let names = ["expired", "fresh", "never", "stalled", "watched"];
    let mut feeds = HashMap::new();
    let mut receivers = Vec::new();
    for name in names {
        let (feed, receiver) = attach(&owner, &spec(Venue::Hyperliquid, name));
        feeds.insert(name, feed);
        receivers.push(receiver);
    }
    let watched = receivers.pop();
    drop(receivers);
    for name in ["expired", "fresh"] {
        published(&feeds[name], RECENT);
    }
    published_after(&feeds["stalled"], Some(RECENT), RECENT * 2);
    left(&feeds["expired"], LINGER);

    assert_eq!(kept(&owner), ["fresh", "watched"]);
    // The session looks again when the feed has been silent for too long or
    // its grace period ends, whichever comes first.
    let due = owner.control.lock().lapse().unwrap();
    assert!(due <= Instant::now() + MAX_STALL - RECENT);
    left(&feeds["fresh"], LINGER - RECENT);
    assert!(owner.control.lock().lapse().unwrap() <= Instant::now() + RECENT);

    // A viewer who comes back takes the feed over; nothing is due any more.
    let returned = owner.attach_existing("fresh", false).unwrap();
    assert_eq!(owner.control.lock().lapse(), None);
    assert!(owner.attach_existing("stalled", false).is_none());

    // An ended session ends the grace period with it.
    drop(returned);
    published(&feeds["watched"], RECENT);
    feeds["fresh"].end_epoch();
    assert_eq!(kept(&owner), ["watched"]);
    drop(watched);
    left(&feeds["watched"], LINGER);
    assert!(kept(&owner).is_empty());
    assert!(!owner.control.lock().accepting);
}

#[test]
fn a_full_connection_gives_up_the_longest_lingering_feed_first() {
    let owner = owner(Venue::Hyperliquid);
    let mut receivers: Vec<_> = (0..MAX_SHARED_FEEDS)
        .map(|index| {
            let (feed, receiver) =
                attach(&owner, &spec(Venue::Hyperliquid, &format!("f{index:03}")));
            published(&feed, RECENT);
            receiver
        })
        .collect();
    let next = |key: &str| owner.attach(spec(Venue::Hyperliquid, key), false);
    assert!(next("refused").is_err(), "every feed is watched");

    receivers.drain(..2);
    left(&owner.control.lock().feeds["f000"], Duration::from_secs(2));
    left(&owner.control.lock().feeds["f001"], Duration::from_secs(3));
    let has = |key: &str| owner.control.lock().feeds.contains_key(key);
    let first = next("g0").unwrap().unwrap();
    assert!(has("f000") && !has("f001"), "f001 left first");
    let second = next("g1").unwrap().unwrap();
    assert!(!has("f000"));
    assert!(next("g2").is_err(), "every feed is watched again");

    // Two request shapes of one stock hash cannot coexist. A viewer is refused
    // for a watched one, never for one that merely lingers.
    drop(first);
    published(&owner.control.lock().feeds["g0"], RECENT);
    let same_hash = |hash: &str| {
        let mut spec = (*spec(Venue::Hyperliquid, "shape")).clone();
        spec.hash = format!("orderbook:{hash}");
        owner.attach(Arc::new(spec), false)
    };
    assert!(same_hash("g1").is_err());
    assert!(has("g0"), "a refused viewer costs nobody a lingering feed");
    assert!(same_hash("g0").unwrap().is_some());
    assert!(!has("g0") && has("shape"));
    drop(second);
}

#[test]
fn only_a_page_of_feeds_may_linger_on_one_connection() {
    let owner = owner(Venue::Hyperliquid);
    let receivers: Vec<_> = (0..MAX_LINGERING + 2)
        .map(|index| {
            let key = format!("f{index:03}");
            attach(&owner, &spec(Venue::Hyperliquid, &key))
        })
        .collect();
    for (index, (feed, receiver)) in receivers.into_iter().enumerate() {
        drop(receiver);
        published(&feed, Duration::ZERO);
        left(&feed, RECENT * (index as u32 % 5));
    }
    // f004, f009, ... left longest ago, by the same margin.
    let kept = kept(&owner);
    assert_eq!(kept.len(), MAX_LINGERING);
    assert!((0..MAX_LINGERING + 2)
        .filter(|index| !kept.contains(&format!("f{index:03}")))
        .all(|index| index % 5 == 4));
}

#[test]
fn the_longest_idle_connection_that_frees_a_slot_is_closed() {
    let mut hub = HubState::default();
    let mut viewers = Vec::new();
    for (url, idle) in [
        ("ws://a.test/0", Some(1)),
        ("ws://a.test/1", Some(2)),
        ("ws://a.test/2", None),
        ("ws://b.test/0", Some(3)),
    ] {
        let owner = owner(Venue::Binance);
        let (feed, receiver) = attach(&owner, &spec(Venue::Binance, url));
        match idle {
            Some(seconds) => {
                drop(receiver);
                left(&feed, Duration::from_secs(seconds));
            }
            None => viewers.push(receiver),
        }
        hub.owners.insert(url.into(), Arc::new(owner));
    }
    let mut wanted = (*spec(Venue::Binance, "wanted")).clone();
    wanted.url = "ws://a.test".into();
    let open = |hub: &HubState| {
        let mut urls: Vec<_> = hub
            .owners
            .iter()
            .filter(|(_, owner)| owner.control.lock().accepting)
            .map(|(url, _)| url.clone())
            .collect();
        urls.sort();
        urls
    };

    // Every slot of this URL is taken: closing the other URL's would not help.
    assert!(hub.retire_idle(&wanted, false).is_some());
    assert_eq!(
        open(&hub),
        ["ws://a.test/0", "ws://a.test/2", "ws://b.test/0"]
    );
    // The next one waits for the connection that is already closing.
    assert!(hub.retire_idle(&wanted, true).is_some());
    assert_eq!(open(&hub).len(), 3);
    hub.owners.remove("ws://a.test/1");
    // The venue's budget is used up: any of its connections will do.
    assert!(hub.retire_idle(&wanted, true).is_some());
    assert_eq!(open(&hub), ["ws://a.test/0", "ws://a.test/2"]);
    hub.owners.remove("ws://b.test/0");
    hub.owners.remove("ws://a.test/0");
    assert!(hub.retire_idle(&wanted, true).is_none(), "it is watched");
    let bybit = spec(Venue::Bybit, "bybit");
    drop(viewers);
    assert!(hub.retire_idle(&bybit, true).is_none(), "another venue's");
}
