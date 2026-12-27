use serde_json::{json, Value};

use super::{state::Change, *};
use crate::{
    hyperliquid::budget::Limits,
    recorder::{DAY, HOUR, MINUTE},
};

const WHALE: &str = "0x0400ad96331e0a3d41e75a1d7950b93e466d1173";
const OTHER: &str = "0x87f9cd15f5050a9283b8896300f7c8cf69ece2cf";

type Feed = Box<dyn Fn(&Handle) + Send + Sync>;

/// Feeds once what a test gives it, then waits for the end.
struct MadeUp {
    feed: Feed,
    exact: bool,
    memory: Option<Value>,
    done: watch::Sender<bool>,
}

#[async_trait]
impl Venue for MadeUp {
    fn id(&self) -> &'static str {
        "madeup"
    }
    fn source(&self) -> (&'static str, &'static str) {
        ("Made Up", "https://madeup.example/")
    }
    fn exact_changes(&self) -> bool {
        self.exact
    }
    fn memory(&self) -> Option<Value> {
        self.memory.clone()
    }
    async fn run(self: Arc<Self>, census: Handle, mut stop: Stop) {
        (self.feed)(&census);
        self.done.send_replace(true);
        stop.stopped().await;
    }
}

fn made_up(feed: impl Fn(&Handle) + Send + Sync + 'static) -> MadeUp {
    MadeUp {
        feed: Box::new(feed),
        exact: false,
        memory: None,
        done: watch::channel(false).0,
    }
}

pub(super) struct File(pub PathBuf);

impl File {
    pub fn new(name: &str) -> Self {
        let name = format!("ferris-census-{}-{name}", std::process::id());
        Self(std::env::temp_dir().join(name).join("census.json"))
    }
}

impl Drop for File {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(self.0.parent().unwrap());
    }
}

pub(super) fn budget() -> Budget {
    Budget::new(Limits {
        weight: 500,
        connections: 3,
    })
}

/// Starts it and waits until the venue has fed everything.
async fn run(file: &File, venue: MadeUp) -> Census {
    let mut done = venue.done.subscribe();
    let config = CensusConfig {
        path: Some(file.0.clone()),
        read: None,
    };
    let census = Census::start(config, vec![Arc::new(venue)], budget()).await;
    done.wait_for(|done| *done).await.unwrap();
    census
}

async fn follow(file: &File) -> Census {
    let config = CensusConfig {
        path: None,
        read: Some(file.0.clone()),
    };
    Census::start(config, Vec::new(), budget()).await
}

pub(super) async fn get(census: &Census, path: &str) -> (u16, Value) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}{path}", listener.local_addr().unwrap());
    let app = router(census.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let response = reqwest::get(url).await.unwrap();
    let answer = (response.status().as_u16(), response.json().await.unwrap());
    server.abort();
    answer
}

fn position(market: &str, size: f64, liquidation: Liquidation) -> Position {
    Position {
        market: market.into(),
        size,
        entry_price: Some(90.0),
        liquidation,
        leverage: Some(20.0),
        margin_mode: Some(MarginMode::Cross),
    }
}

fn wallet(key: &str, pnl_30d: Option<f64>) -> Account {
    Account {
        key: key.into(),
        address: Some(key.into()),
        name: None,
        id: None,
        value: Some(1e6),
        pnl_30d,
    }
}

/// Two wallets at `now`; one was read before and has changed since.
fn feed_two(census: &Handle, now: i64) {
    census.market("BTC", "BTC", 100.0, 10_000_000.0);
    census.market("ETH", "ETH", 10.0, 1_000_000.0);
    census.market("GONE", "GONE", 1.0, 0.0);
    census.account(wallet(WHALE, Some(5.0)));
    census.account(wallet(OTHER, Some(-5.0)));
    let long = position("BTC", 20_000.0, Liquidation::Price(80.0));
    census.positions(WHALE, now - 10 * MINUTE, vec![long]);
    let positions = vec![
        position("BTC", 30_000.0, Liquidation::Price(85.0)),
        position("ETH", -20_000.0, Liquidation::None),
    ];
    census.positions(WHALE, now, positions);
    let small = position("ETH", -50.0, Liquidation::NotRead);
    let positions = vec![position("BTC", -5_000.0, Liquidation::None), small];
    census.positions(OTHER, now - MINUTE, positions);
    census.first_pass_done();
}

#[tokio::test]
async fn a_venue_is_served_and_outlasts_a_restart() {
    let file = File::new("restart");
    let read_at = now();
    let first = run(&file, made_up(move |census| feed_two(census, read_at))).await;

    let (status, overview) = get(&first, "/v1/census").await;
    assert_eq!(status, 200);
    let weight = json!({"lastMinute": 0, "census": 0, "limit": 500});
    assert_eq!(overview["hyperliquidWeight"], weight);
    let venue = &overview["venues"][0];
    assert_eq!(
        venue["lean"],
        json!({
            "all": {"long": 3_000_000.0, "short": 700_500.0, "wallets": 2},
            "inProfit30d": {"long": 3_000_000.0, "short": 200_000.0, "wallets": 1},
        })
    );
    assert_eq!(venue["exchange"], "madeup");
    assert_eq!(venue["state"], "ready");
    assert_eq!(venue["stale"], false);
    assert_eq!(venue["wallets"], 2);
    assert_eq!(venue["fetchedAt"], read_at);
    assert_eq!(venue["oldestReadAt"], read_at - MINUTE);
    let markets = venue["markets"].as_array().unwrap();
    assert_eq!(markets.len(), 2, "one without open interest is left out");
    assert_eq!(
        markets[0]["coverage"],
        json!({"long": 0.3, "short": 0.05, "mappedLong": 0.3, "mappedShort": 0.0})
    );

    let (_, btc) = get(&first, "/v1/census/madeup/positions?market=BTC").await;
    assert_eq!(btc["tracked"], true);
    assert_eq!(btc["markPrice"], 100.0);
    assert_eq!(
        btc["positions"],
        json!([
            [
                "BTC", WHALE, null, null, 1e6, 5.0, 30_000.0, 90.0, 85.0, "price", 20.0, "cross",
                read_at
            ],
            [
                "BTC",
                OTHER,
                null,
                null,
                1e6,
                -5.0,
                -5_000.0,
                90.0,
                null,
                "none",
                20.0,
                "cross",
                read_at - MINUTE
            ],
        ])
    );

    // What the limits leave out is in the rest.
    let (_, all) = get(&first, "/v1/census/madeup/positions?limit=1").await;
    assert_eq!(all["positions"].as_array().unwrap().len(), 1);
    assert_eq!(
        all["rest"],
        json!({"long": 0.0, "short": 700_500.0, "positions": 3})
    );
    assert_eq!(
        (&all["markPrice"], &all["coverage"]),
        (&Value::Null, &Value::Null)
    );
    let (status, other) = get(&first, "/v1/census/madeup/positions?market=xyz:GOLD").await;
    assert_eq!((status, &other["tracked"]), (200, &json!(false)));

    let (_, changes) = get(&first, "/v1/census/madeup/changes?minNotional=1000000").await;
    assert_eq!(
        changes["changes"],
        json!([{
            "market": "BTC", "address": WHALE, "accountId": null, "name": null, "pnl30d": 5.0,
            "kind": "add", "from": 20_000.0, "to": 30_000.0, "notional": 1_000_000.0,
            "markPrice": 100.0, "after": read_at - 10 * MINUTE, "before": read_at,
        }])
    );
    first.stop().await;

    // Nothing is read this time.
    let second = run(&file, made_up(|_| {})).await;
    assert_eq!(get(&second, "/v1/census").await.1, overview);
    let again = get(&second, "/v1/census/madeup/positions?market=BTC").await;
    assert_eq!(again.1, btc);
    let again = get(&second, "/v1/census/madeup/changes?minNotional=1000000").await;
    assert_eq!(again.1, changes);
    second.stop().await;
}

#[tokio::test]
async fn a_restart_drops_what_was_not_confirmed_for_a_day() {
    let file = File::new("old");
    let now = now();
    let feed = move |census: &Handle| {
        census.market("BTC", "BTC", 100.0, 1e9);
        let positions = || vec![position("BTC", 1_000.0, Liquidation::None)];
        census.positions(WHALE, now - DAY - MINUTE, positions());
        census.positions(OTHER, now - HOUR, positions());
        census.first_pass_done();
    };
    run(&file, made_up(feed)).await.stop().await;
    let again = run(&file, made_up(|_| {})).await;
    let (_, overview) = get(&again, "/v1/census").await;
    let venue = &overview["venues"][0];
    assert_eq!(
        (&venue["wallets"], &venue["state"]),
        (&json!(1), &json!("ready"))
    );
    assert_eq!(venue["stale"], true, "nothing was read for an hour");
    again.stop().await;
}

#[tokio::test]
async fn an_unreadable_file_is_kept_under_another_name() {
    let file = File::new("torn");
    let feed = |census: &Handle| feed_two(census, now());
    run(&file, made_up(feed)).await.stop().await;
    let whole = std::fs::read(&file.0).unwrap();
    let folder = file.0.parent().unwrap();
    let aside = || {
        let files = std::fs::read_dir(folder).unwrap();
        let paths = files.map(|file| file.unwrap().path());
        let mut aside: Vec<_> = paths.filter(|path| *path != file.0).collect();
        aside.sort();
        aside
    };
    // Set aside long ago; the newest two of all stay.
    for time in [100, 200] {
        std::fs::write(folder.join(format!("census.json.unreadable-{time}")), "").unwrap();
    }
    // What a later version wrote: this one is no better than a torn file.
    let mut later: Value = serde_json::from_slice(&whole).unwrap();
    later["version"] = json!(99);
    let later = later.to_string().into_bytes();
    std::fs::write(&file.0, &later).unwrap();
    run(&file, made_up(|_| {})).await.stop().await;
    let kept = aside();
    assert_eq!(kept.len(), 2);
    assert!(kept
        .iter()
        .any(|path| std::fs::read(path).unwrap() == later));

    let torn = &whole[..whole.len() / 2];
    std::fs::write(&file.0, torn).unwrap();
    let census = run(&file, made_up(|_| {})).await;
    let kept: Vec<_> = aside()
        .iter()
        .map(|it| std::fs::read(it).unwrap())
        .collect();
    assert_eq!(kept.len(), 2);
    assert!(kept.contains(&later) && kept.contains(&torn.to_vec()));
    let (status, overview) = get(&census, "/v1/census").await;
    let venue = &overview["venues"][0];
    assert_eq!((status, &venue["wallets"]), (200, &json!(0)));
    assert_eq!(venue["state"], "filling");
    assert_eq!(venue["fetchedAt"], Value::Null);
    census.stop().await;
    assert!(State::read(&file.0).is_ok());
}

/// `stop` ends the task of a save, not the save.
#[tokio::test]
async fn a_save_waits_for_the_one_before_it() {
    let file = File::new("saves");
    let census = run(&file, made_up(|census| feed_two(census, now()))).await;
    // An earlier one that is still writing.
    let (inner, (release, released)) = (census.inner.clone(), std::sync::mpsc::channel::<()>());
    let (hold, held) = tokio::sync::oneshot::channel();
    let earlier = std::thread::spawn(move || {
        let _saving = inner.saving.lock();
        hold.send(()).unwrap();
        let _ = released.recv();
    });
    held.await.unwrap();
    let mut save = Box::pin(census.inner.clone().save());
    let waits = tokio::time::timeout(Duration::from_millis(100), &mut save).await;
    assert!(waits.is_err() && !file.0.exists());
    // The later one writes what is known by then.
    census.set_part("late", json!(1));
    drop(release);
    save.await;
    earlier.join().unwrap();
    assert_eq!(State::read(&file.0).unwrap().parts["late"], json!(1));
    census.stop().await;
    let files = std::fs::read_dir(file.0.parent().unwrap()).unwrap();
    assert_eq!(files.count(), 1, "nothing unfinished is left");
}

#[tokio::test]
async fn another_process_follows_the_file() {
    let file = File::new("follow");
    let follower = follow(&file).await;
    let (status, answer) = get(&follower, "/v1/census").await;
    assert_eq!((status, &answer["code"]), (503, &json!("CENSUS_OFF")));
    assert_eq!(follower.inner.look(&file.0, None), None);

    let census = run(&file, made_up(|census| feed_two(census, now()))).await;
    census.set_part("twaps", json!({"watchingSince": 1}));
    census.inner.clone().save().await;
    let seen = follower.inner.look(&file.0, None);
    assert!(seen.is_some());
    let (_, overview) = get(&follower, "/v1/census").await;
    assert_eq!(overview, get(&census, "/v1/census").await.1);
    assert_eq!(follower.part("twaps"), Some(json!({"watchingSince": 1})));

    // A file that cannot be read changes nothing; the next good one does.
    census.stop().await;
    let good = std::fs::read(&file.0).unwrap();
    let write = |bytes: &[u8], at: u64| {
        std::fs::write(&file.0, bytes).unwrap();
        let written = std::fs::File::options().write(true).open(&file.0).unwrap();
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(at);
        written.set_modified(at).unwrap();
    };
    write(&good[..100], 1_000);
    assert_eq!(follower.inner.look(&file.0, seen), seen);
    assert_eq!(get(&follower, "/v1/census").await.1, overview);
    let mut state = State::read_bytes(&good).unwrap();
    state.venues.get_mut("madeup").unwrap().forget(WHALE);
    write(&serde_json::to_vec(&state).unwrap(), 2_000);
    follower.inner.look(&file.0, seen);
    let (_, overview) = get(&follower, "/v1/census").await;
    assert_eq!(overview["venues"][0]["wallets"], 1);
    follower.stop().await;
}

#[tokio::test]
async fn without_a_setting_there_is_no_census() {
    let venue = made_up(|_| panic!("started"));
    let census = Census::start(CensusConfig::default(), vec![Arc::new(venue)], budget()).await;
    for path in ["", "/hyperliquid/positions", "/hyperliquid/changes"] {
        let (status, answer) = get(&census, &format!("/v1/census{path}")).await;
        assert_eq!(
            (status, &answer["code"]),
            (503, &json!("CENSUS_OFF")),
            "{path}"
        );
    }
    census.stop().await;
}

#[tokio::test]
async fn wrong_queries_are_refused() {
    let file = File::new("queries");
    let census = run(&file, made_up(|_| {})).await;
    for (path, expected, code) in [
        ("?x=1", 400, "VALIDATION_ERROR"),
        ("/madeup/positions?coin=BTC", 400, "VALIDATION_ERROR"),
        ("/madeup/positions?limit=5001", 400, "VALIDATION_ERROR"),
        ("/madeup/positions?minNotional=-1", 400, "VALIDATION_ERROR"),
        ("/madeup/changes?minNotional=49999", 400, "VALIDATION_ERROR"),
        ("/madeup/changes?limit=0", 400, "VALIDATION_ERROR"),
        ("/nowhere/positions", 422, "INVALID_EXCHANGE"),
        ("/nowhere/changes", 422, "INVALID_EXCHANGE"),
    ] {
        let (status, answer) = get(&census, &format!("/v1/census{path}")).await;
        assert_eq!(
            (status, &answer["code"]),
            (expected, &json!(code)),
            "{path}"
        );
    }
    census.stop().await;
}

#[tokio::test]
async fn trades_make_the_changes_of_a_venue_that_has_them() {
    let file = File::new("exact");
    let at = now();
    let feed = move |census: &Handle| {
        census.market("1", "BTC", 100.0, 1e9);
        let id = Account {
            id: Some(7),
            key: "7".into(),
            ..Account::default()
        };
        census.account(id);
        let positions = |size| vec![position("1", size, Liquidation::NotRead)];
        census.positions("7", at - HOUR, positions(9_000.0));
        census.positions("8", at - HOUR, positions(1.0));
        // A reading alone is no change here.
        census.positions("7", at - 9, positions(0.5));
        census.positions("8", at - 8, Vec::new());
        // One order in three prints, none of them large; then a liquidation.
        for (from, to, before, liquidated) in [
            (300.0, 600.0, 8, false),
            // This one comes late.
            (0.0, 300.0, 9, false),
            (600.0, 900.0, 7, false),
            (900.0, 0.0, 6, true),
        ] {
            census.trade(ExactChange {
                key: "7".into(),
                market: "1".into(),
                from,
                to,
                at: at - before,
                liquidated,
            });
        }
        census.confirm(at);
    };
    let venue = MadeUp {
        exact: true,
        memory: Some(json!({"lastTrade": 5})),
        ..made_up(feed)
    };
    let census = run(&file, venue).await;
    let (_, changes) = get(&census, "/v1/census/madeup/changes").await;
    let changes = changes["changes"].as_array().unwrap();
    let brief: Vec<_> = (changes.iter())
        .map(|it| json!([it["kind"], it["from"], it["to"], it["after"], it["before"]]))
        .collect();
    assert_eq!(
        brief,
        [
            json!(["liquidated", 900.0, 0.0, at - 6, at - 6]),
            json!(["open", 0.0, 900.0, at - 9, at - 7]),
        ]
    );
    assert_eq!(changes[0]["accountId"], 7);
    let (_, positions) = get(&census, "/v1/census/madeup/positions?minNotional=0").await;
    let positions = positions["positions"].as_array().unwrap();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0][12], at, "confirmed since it was read");
    census.stop().await;

    let restored = Arc::new(Mutex::new(Restored::default()));
    let found = restored.clone();
    let venue = made_up(move |census| *found.lock() = census.restore());
    run(&file, venue).await.stop().await;
    let restored = std::mem::take(&mut *restored.lock());
    assert_eq!(restored.memory, Some(json!({"lastTrade": 5})));
    assert_eq!(restored.accounts.len(), 1);
    assert_eq!(restored.accounts[0].value, 50.0);
}

#[test]
fn readings_become_changes() {
    let start = 1_798_344_600_000;
    let mut venue = VenueState::new("Made Up", "", start);
    let mark = |mark| Market {
        base: "BTC".into(),
        mark,
        open_interest: 1e9,
        sides: None,
    };
    venue.markets.insert("BTC".into(), mark(100.0));
    let mut read = |minute: i64, size: f64| {
        let positions = match size {
            0.0 => Vec::new(),
            size => vec![position("BTC", size, Liquidation::None)],
        };
        venue.positions(WHALE, start + minute * MINUTE, positions, false);
        let mut changes: Vec<_> = venue.changes().cloned().collect();
        changes.sort_by_key(|change| change.before);
        let brief = |it: &Change| (it.kind(), it.from, it.to, (it.after - start) / MINUTE);
        changes.iter().map(brief).collect::<Vec<_>>()
    };
    assert_eq!(read(0, 1_000.0), [], "the first reading is no change");
    assert_eq!(read(10, 1_100.0), [], "too small");
    // Within ten minutes of it, so they are one.
    assert_eq!(read(15, 2_000.0), [("add", 1_000.0, 2_000.0, 0)]);
    assert_eq!(read(19, 1_000.0), [], "all of it was undone");
    assert_eq!(read(25, -1_000.0), [("flip", 1_000.0, -1_000.0, 19)]);
    // Older than what is known.
    assert_eq!(read(24, 7_000.0).len(), 1);
    assert_eq!(read(40, 0.0).last(), Some(&("close", -1_000.0, 0.0, 25)));
    assert_eq!(read(60, 900.0).last(), Some(&("open", 0.0, 900.0, 40)));
    assert_eq!(read(80, 300.0).last(), Some(&("reduce", 900.0, 300.0, 60)));

    venue.tidy(start + 20 * MINUTE + DAY, DAY);
    assert_eq!(venue.changes().count(), 4);
    venue.tidy(start + 70 * MINUTE + DAY, DAY);
    assert_eq!(venue.changes().count(), 1);
}

fn btc(mark: f64) -> Market {
    Market {
        base: "BTC".into(),
        mark,
        open_interest: 1e9,
        sides: None,
    }
}

#[test]
fn a_position_whose_price_was_passed_is_off_the_map_until_it_is_read_again() {
    let start = 1_798_344_600_000;
    let mut venue = VenueState::new("Made Up", "", start);
    let long = || vec![position("BTC", 1.0, Liquidation::Price(80.0))];
    let short = vec![position("BTC", -1.0, Liquidation::Price(120.0))];
    venue.market("BTC", btc(100.0), start);
    venue.positions(WHALE, start + 1, long(), false);
    venue.positions(OTHER, start + 1, short, false);
    let mapped = |venue: &VenueState| {
        let sides = venue.tallies().0["BTC"].mapped;
        (sides.long > 0.0, sides.short > 0.0)
    };
    let passed = |venue: &mut VenueState| -> Vec<String> {
        venue.look_through();
        venue.passed().map(String::from).collect()
    };
    assert_eq!(
        (mapped(&venue), passed(&mut venue).len()),
        ((true, true), 0)
    );

    // Down to its price and back again, between two looks.
    venue.market("BTC", btc(80.0), start + 2);
    assert_eq!(mapped(&venue), (false, true), "at once");
    venue.market("BTC", btc(95.0), start + 3);
    assert_eq!(passed(&mut venue), [WHALE]);
    assert_eq!(mapped(&venue), (false, true), "it may be gone all the same");
    // Kept over a restart.
    let file = serde_json::to_string(&venue).unwrap();
    let mut venue: VenueState = serde_json::from_str(&file).unwrap();
    assert_eq!(mapped(&venue), (false, true));
    // Its account says that it still stands: only later marks count.
    venue.positions(WHALE, start + 4, long(), false);
    assert_eq!(
        (mapped(&venue), passed(&mut venue).len()),
        ((true, true), 0)
    );
    venue.market("BTC", btc(121.0), start + 5);
    assert_eq!(passed(&mut venue), [OTHER]);
    assert_eq!(mapped(&venue), (true, false));

    // Where trades say what changed, an account is given again for a trade in
    // another market: that is no new price.
    venue.market("BTC", btc(70.0), start + 6);
    assert_eq!(passed(&mut venue).len(), 2);
    let eth = position("ETH", 1.0, Liquidation::NotRead);
    let again = [vec![eth], long()].concat();
    venue.positions(WHALE, start + 7, again, true);
    venue.market("BTC", btc(100.0), start + 8);
    assert_eq!(mapped(&venue), (false, false));
    let new = vec![position("BTC", 1.0, Liquidation::Price(60.0))];
    venue.positions(WHALE, start + 9, new, true);
    assert_eq!(mapped(&venue), (true, false));
}

#[tokio::test]
async fn a_passed_price_is_not_served() {
    let file = File::new("passed");
    let feed = |census: &Handle| {
        feed_two(census, now());
        census.market("BTC", "BTC", 84.0, 10_000_000.0);
    };
    let census = run(&file, made_up(feed)).await;
    let (_, answer) = get(&census, "/v1/census/madeup/positions?market=BTC").await;
    let whale = &answer["positions"][0];
    assert_eq!((&whale[1], &whale[8]), (&json!(WHALE), &Value::Null));
    assert_eq!(whale[9], "notRead");
    assert_eq!(answer["coverage"]["mappedLong"], 0.0);
    assert!(answer["coverage"]["long"].as_f64().unwrap() > 0.2);
    census.stop().await;
}

#[test]
fn old_marks_are_stale_though_accounts_are_read() {
    let start = 1_798_344_600_000;
    let mut venue = VenueState::new("Made Up", "", start);
    venue.market("BTC", btc(100.0), start);
    let later = start + 90_000;
    let held = || vec![position("BTC", 1.0, Liquidation::None)];
    venue.positions(WHALE, later, held(), false);
    assert!(!venue.is_stale(later));
    assert!(venue.is_stale(later + 1));
    venue.market("BTC", btc(101.0), later);
    assert!(!venue.is_stale(later + 1));
    // Whoever follows a file has it minutes later.
    venue.lag = 6 * MINUTE;
    assert!(!venue.is_stale(later + 7 * MINUTE));
    assert!(venue.is_stale(later + 8 * MINUTE));
}
