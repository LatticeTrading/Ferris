use std::sync::atomic::{AtomicUsize, Ordering};

use axum::{routing::get, Json, Router};
use parking_lot::Mutex;

use super::*;
use crate::{
    census::{
        trades::tests::{budget, print, until, Peer, BUYER, SELLER},
        Census, CensusConfig,
    },
    hyperliquid_stats::HyperliquidStatsConfig,
};

const CHILD: &str = "0x010461c14e146ac35fe42271bdc1134ee31c703a";
const START: i64 = 1_798_344_600_000;

fn address(number: usize) -> Address {
    format!("0x{number:040x}").parse().unwrap()
}

fn trade(wallet: Address, size: f64, time: i64) -> Trade {
    Trade {
        coin: "BTC".into(),
        price: 1.0,
        size,
        buyer: wallet,
        seller: address(999_999),
        buyer_is_taker: true,
        time,
        id: 0,
        is_twap: false,
    }
}

fn holding(coin: &str, size: &str, value: &str, liquidation: Value) -> Value {
    json!({"type": "oneWay", "position": {
        "coin": coin, "szi": size, "leverage": {"type": "cross", "value": 20},
        "entryPx": "90.5", "positionValue": value, "liquidationPx": liquidation,
    }})
}

fn row(address: &str, name: Option<&str>, value: &str, volume: &str) -> Value {
    let month = json!({"pnl": "12.5", "roi": "0.1", "vlm": volume});
    json!({
        "ethAddress": address, "accountValue": value, "displayName": name,
        "windowPerformances": [["month", month]],
    })
}

fn listing(rows: Vec<Value>) -> Listing {
    let rows: Vec<Trader> = serde_json::from_value(rows.into()).unwrap();
    let vaults = json!([{
        "apr": 0.1, "pnls": [["month", ["1", "7.5"]]],
        "summary": {
            "name": "HLP Strategy A", "vaultAddress": CHILD, "leader": HLP, "tvl": "3249375.8",
            "isClosed": false, "relationship": {"type": "child"}, "createTimeMillis": 1,
        },
    }]);
    let vaults: Vec<Vault> = serde_json::from_value(vaults).unwrap();
    Listing::new(&rows, &vaults)
}

#[test]
fn the_ranking_leaves_out_who_did_not_trade() {
    let listing = listing(vec![
        row(&address(1).to_string(), None, "10", "5"),
        row(&address(2).to_string(), Some("Big"), "1000", "0.0"),
        row(&address(3).to_string(), Some("Bob"), "20", "5"),
    ]);
    assert_eq!(listing.ranked, [address(3), address(1)]);
    let child: Address = CHILD.parse().unwrap();
    assert_eq!(listing.hlp, [child]);
    let expected = Profile {
        name: Some("HLP Strategy A".into()),
        value: Some(3_249_375.8),
        pnl_30d: Some(7.5),
    };
    assert_eq!(listing.profiles[&child], expected);
}

#[test]
fn a_position_without_a_liquidation_price_says_so() {
    let isolated = json!({"coin": "ETH", "szi": "2", "leverage": {"type": "isolated", "value": 3}});
    let holdings = json!({"assetPositions": [
        holding("BTC", "-0.5", "50.0", json!("112092.95")),
        holding("SOL", "1", "60", Value::Null),
        {"position": isolated},
    ]});
    let found = found(serde_json::from_value(holdings).unwrap()).unwrap();
    assert_eq!(found.value, 110.0);
    let [btc, sol, eth] = &found.positions[..] else {
        panic!("three positions")
    };
    assert_eq!(
        (btc.size, btc.liquidation),
        (-0.5, Liquidation::Price(112_092.95))
    );
    assert_eq!(
        (btc.leverage, btc.margin_mode),
        (Some(20.0), Some(MarginMode::Cross))
    );
    assert_eq!(sol.liquidation, Liquidation::None);
    assert_eq!(
        (eth.entry_price, eth.margin_mode),
        (None, Some(MarginMode::Isolated))
    );

    let broken = json!({"assetPositions": [holding("BTC", "?", "1", Value::Null)]});
    assert!(super::found(serde_json::from_value(broken).unwrap()).is_err());
}

#[test]
fn holders_and_active_wallets_come_before_the_ranking() {
    let mut wallets = Wallets::default();
    wallets.restore(address(1), 100.0, START);
    wallets.restore(address(2), 0.0, START);
    let day = 24 * 60 * MINUTE;
    wallets.traded(&trade(address(3), ACTIVE, START - day));
    wallets.traded(&trade(address(4), ACTIVE - 1.0, START));
    wallets.traded(&trade(address(5), ACTIVE, START));
    let ranked = (1_000..7_000).map(|at| {
        row(
            &address(at).to_string(),
            None,
            &(9_000 - at).to_string(),
            "1",
        )
    });
    let listing = listing(ranked.collect());
    let left = wallets.choose(&listing);
    assert_eq!(left, [address(2)], "no position and nowhere else");
    assert_eq!(wallets.known.len(), MAX_WALLETS);
    // The other side of the three trades has the largest volume.
    for (place, wallet) in [(1, 1), (2, 999_999), (3, 3), (4, 5), (5, 1_000)] {
        assert_eq!(wallets.known[&address(wallet)].place, place, "{wallet}");
    }
    assert!(!wallets.known.contains_key(&address(4)));

    // Two days later nobody remembers.
    wallets.traded(&trade(address(6), 1.0, START + 2 * day));
    wallets.choose(&listing);
    assert!(!wallets.known.contains_key(&address(3)));
}

/// 3,000 holders and 2,000 without a position, every one read at 115 a minute.
#[test]
fn the_largest_holders_come_round_most_often() {
    let mut wallets = Wallets::default();
    let ranked = (0..5_000).map(|at| {
        row(
            &address(at).to_string(),
            None,
            &(9_000 - at).to_string(),
            "1",
        )
    });
    wallets.choose(&Listing {
        hlp: Vec::new(),
        ..listing(ranked.collect())
    });
    let number = |wallet: Address| {
        usize::from_str_radix(wallet.to_string().trim_start_matches("0x"), 16).unwrap()
    };
    let every = READ_EVERY.as_millis() as i64;
    let mut now = START;
    let read = |wallets: &mut Wallets, now: i64| {
        let address = wallets.next(now)?;
        // The poorest hold most.
        let place = number(address);
        let open = place.saturating_sub(1_999) as f64;
        assert!(wallets.settle(address, Some(open), now));
        Some(place)
    };
    for place in 0..5_000 {
        assert!(!wallets.is_first_pass_over());
        assert_eq!(read(&mut wallets, now), Some(place), "the richest first");
        now += every;
    }
    assert!((now - START) / MINUTE < 44);
    assert!(wallets.is_first_pass_over());
    assert!(!wallets.is_first_pass_over(), "only once");
    assert_eq!(wallets.holders(), 3_000);

    // Forty minutes for the tiers to settle, then one hour that counts.
    let mut readings: HashMap<usize, u32> = HashMap::new();
    for at in 0..115 * 100 {
        if at % 115 == 0 {
            wallets.rank();
            // One market maker trades all the time, and is read for it.
            wallets.traded(&trade(address(4_999), 2.0 * TRADED, now));
        }
        now += every;
        if let Some(place) = read(&mut wallets, now).filter(|_| at >= 115 * 40) {
            *readings.entry(place).or_default() += 1;
        }
    }
    let of = |places: std::ops::Range<usize>| {
        let counts = places.map(|place| readings.get(&place).copied().unwrap_or_default());
        (counts.clone().min().unwrap(), counts.max().unwrap())
    };
    let (least, most) = of(4_400..4_999);
    assert!(
        least >= 5 && most <= 7,
        "every ten minutes: {least} to {most}"
    );
    let (least, most) = of(2_800..4_400);
    assert!(least >= 1 && most <= 2, "every forty: {least} to {most}");
    assert!(readings[&4_999] >= 55, "{}", readings[&4_999]);
    let idle: u32 = (0..2_800).filter_map(|place| readings.get(&place)).sum();
    assert!(idle >= 14 * 60, "{idle} of those without a tier");
}

#[test]
fn a_wallet_that_may_be_liquidated_goes_first() {
    let mut wallets = Wallets::default();
    for (number, open) in [(1, 1_000.0), (2, 5_000.0), (3, 9e9)] {
        wallets.restore(address(number), open, START);
    }
    wallets.rank();
    let mut now = START + 2 * MINUTE;
    assert_eq!(wallets.next(now), None, "nobody's time has come");
    // Also before those never read, the larger first.
    let passed = [1, 2, 77].map(|number| address(number).to_string());
    wallets.passed(&passed);
    wallets.known.insert(address(4), Wallet::default());
    for (number, open) in [(2, 5_000.0), (1, 0.0), (4, 0.0)] {
        assert_eq!(wallets.next(now), Some(address(number)));
        assert!(wallets.settle(address(number), Some(open), now));
    }
    // It still stands though the mark is past its price: not every minute.
    now += 2 * MINUTE;
    wallets.passed(&passed[1..2]);
    assert_eq!(wallets.next(now), None);
    wallets.passed(&[address(3).to_string()]);
    assert_eq!(wallets.next(now), Some(address(3)), "others are");
    wallets.not_read(address(3));
    wallets.passed(&passed[1..2]);
    assert_eq!(wallets.next(now + 8 * MINUTE), Some(address(2)));
}

#[test]
fn who_traded_all_it_held_waits_for_no_market_maker() {
    let mut wallets = Wallets {
        first_pass_over: true,
        ..Wallets::default()
    };
    // Ten that turn their positions over twenty times, read later.
    for number in 1..=10 {
        wallets.restore(address(number), 1e6, START + 4 * MINUTE);
        wallets.traded(&trade(address(number), 2e7, START));
    }
    wallets.restore(address(20), 1.5e5, START);
    wallets.traded(&trade(address(20), 1.5e5, START));
    // And one that traded more, but little of what it holds.
    wallets.restore(address(21), 1e9, START);
    wallets.traded(&trade(address(21), 1e6, START));
    let traded = |wallet: &Wallet| wallet.urgency(Reason::Traded, START + 6 * MINUTE);
    let of = |number: usize| traded(&wallets.known[&address(number)]).unwrap();
    assert!(of(20) > of(1) && of(1) > of(21));
    assert_eq!(wallets.next(START + 6 * MINUTE), Some(address(20)));
}

#[test]
fn a_wallet_that_cannot_be_read_does_not_hold_up_the_others() {
    let mut wallets = Wallets::default();
    let rows = (0..2).map(|at| row(&address(at).to_string(), None, "1", "1"));
    wallets.choose(&Listing {
        hlp: Vec::new(),
        ..listing(rows.collect())
    });
    let first = wallets.next(START).unwrap();
    let second = wallets.next(START).unwrap();
    assert_eq!(wallets.next(START), None, "both are being read");
    assert!(wallets.settle(first, Some(1.0), START));
    wallets.not_read(second);
    let mut now = START;
    for _ in 0..MAX_FAILURES {
        assert!(!wallets.is_first_pass_over());
        assert_eq!(wallets.next(now), Some(second));
        assert!(wallets.settle(second, None, now));
        assert_eq!(wallets.next(now + 1), None, "not at once again");
        now += LEAST_PAUSE;
    }
    assert!(wallets.is_first_pass_over());
}

#[tokio::test]
async fn wallets_become_a_census() {
    let markets = [("BTC", 100.0, 40.0), ("ETH", 10.0, 0.0)];
    let gold = [("xyz:GOLD", 4_000.0, 10.0)];
    let (peer, base) = Peer::start(&[("", &markets), ("xyz", &gold)]).await;
    let held = |size: &str, value: &str| json!([holding("BTC", size, value, json!("80.5"))]);
    peer.holdings.lock().insert(BUYER.into(), held("5", "500"));

    // The files, and how often each was downloaded.
    let downloads = Arc::new(AtomicUsize::new(0));
    let count = downloads.clone();
    let traders = json!({"leaderboardRows": [
        row(BUYER, Some("Bob"), "1000", "5"),
        row(SELLER, None, "10", "5"),
    ]});
    let files = Router::new()
        .route(
            "/leaderboard",
            get(move || async move {
                count.fetch_add(1, Ordering::SeqCst);
                Json(traders)
            }),
        )
        .route("/vaults", get(|| async { Json(json!([])) }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, files).await.unwrap() });
    let stats = HyperliquidStats::new(HyperliquidStatsConfig {
        base_url,
        ..HyperliquidStatsConfig::default()
    });

    let budget = budget();
    let contexts = Contexts::new(&base, budget.clone()).unwrap();
    let _lease = contexts.hold().unwrap();
    let trades = Trades::new(&base, contexts.clone(), budget.clone()).unwrap();
    let venue =
        HyperliquidWallets::new(&base, budget.clone(), contexts, trades, stats.unwrap()).unwrap();
    let folder = std::env::temp_dir().join(format!("ferris-census-hl-{}", std::process::id()));
    let config = CensusConfig {
        path: Some(folder.join("census.json")),
        read: None,
    };
    let census = Census::start(config, vec![Arc::new(venue)], budget.clone()).await;

    let seen = Mutex::new(Value::Null);
    until("a first pass", || {
        let state = census.inner.state.read();
        let venue = &state.as_ref().unwrap().venues["hyperliquid"];
        *seen.lock() = json!([venue.ready, venue.markets.get("BTC")]);
        venue.ready && !venue.markets.is_empty()
    })
    .await;
    let expected = json!([true, {"base": "BTC", "mark": 100.0, "open_interest": 2_000.0}]);
    assert_eq!(*seen.lock(), expected, "one side, in dollars");
    assert_eq!(*peer.asked.lock(), [BUYER, SELLER], "the richer one first");
    assert_eq!(budget.last_minute_of(JOB), 4);
    assert_eq!(downloads.load(Ordering::SeqCst), 1);
    {
        let state = census.inner.state.read();
        let venue = &state.as_ref().unwrap().venues["hyperliquid"];
        let (tallies, all) = venue.tallies();
        assert_eq!((tallies["BTC"].mapped.long, all.all.count), (500.0, 1));
        let account = &venue.accounts[BUYER].account;
        assert_eq!(account.name.as_deref(), Some("Bob"));
        assert_eq!(
            (account.value, account.pnl_30d),
            (Some(1_000.0), Some(12.5))
        );
        assert!(venue.accounts[SELLER].reading.is_some(), "read, and empty");
    }
    until("the trades", || peer.subscribed().len() == 2).await;
    peer.trade(json!([print("BTC", now() + 1_000, 1)]));
    census.stop().await;
    std::fs::remove_dir_all(folder).unwrap();
}
