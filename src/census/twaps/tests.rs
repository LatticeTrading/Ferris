use serde_json::{json, Value};

use super::{
    book::{Book, Order, Request, Saved, Slice, OVERTIME},
    *,
};
use crate::census::{
    trades::{
        tests::{budget, until, Peer},
        Address, Trade,
    },
    CensusConfig,
};

const WALLET: &str = "0xfc079a49e371976f559bea0cd1c1f87a5f5b9464";
const OTHER: &str = "0x0400ad96331e0a3d41e75a1d7950b93e466d1173";
/// The moment of the recorded rows, 2026-12-27.
const NOW: i64 = 1_798_368_460_000;

fn wallet() -> Address {
    WALLET.parse().unwrap()
}

/// What anybody may ask.
fn any(_: &Request, _: bool) -> bool {
    true
}

/// A slice the wallet bought.
fn slice(coin: &str, time: i64, id: u64, size: f64, price: f64) -> Trade {
    Trade {
        coin: coin.into(),
        price,
        size,
        buyer: wallet(),
        seller: OTHER.parse().unwrap(),
        buyer_is_taker: true,
        time,
        id,
        is_twap: true,
    }
}

fn order(id: u64, coin: &str, size: f64) -> Order {
    Order {
        id,
        coin: coin.into(),
        side: Side::Buy,
        size,
        reduce_only: false,
        randomize: false,
        started_at: NOW - 60 * MINUTE,
        ends_at: NOW + 60 * MINUTE,
        filled: None,
    }
}

fn part(time: i64, trade: u64, size: f64) -> Slice {
    Slice {
        time,
        trade,
        size,
        price: 100.0,
    }
}

fn filled(book: &Book, id: u64) -> Option<f64> {
    let twaps = book.saved(NOW).twaps;
    let twap = twaps.iter().find(|twap| twap.order.id == id);
    twap.unwrap().order.filled.as_ref().map(|it| it.size)
}

/// A wallet whose slices of `coin` were noticed at `NOW`.
fn noticed(coin: &str) -> Book {
    let mut book = Book::new(Saved::default(), NOW);
    book.trades(&[slice(coin, NOW, 1, 6.0, 100.0)], NOW);
    assert_eq!(book.next(NOW, any), None, "$600 is not much");
    book.trades(&[slice(coin, NOW + 1, 2, 6.0, 100.0)], NOW);
    book
}

#[test]
fn recorded_history_tells_what_still_runs() {
    // Of xyz:GOLD, activated and nothing since; ended ones; one that waits for
    // its price; and a row from before TWAPs had ids.
    let state = |coin: &str, start: i64, minutes: i64| {
        json!({"coin": coin, "user": WALLET, "side": "B", "sz": "274.5216", "executedSz": "0.0",
            "executedNtl": "0.0", "minutes": minutes, "reduceOnly": false, "randomize": false,
            "timestamp": start, "trigger": null, "stopPx": "3665.0"})
    };
    let gold = state("xyz:GOLD", 1_798_279_625_110, 4_350);
    let row = |state: &Value, status: Value, id: Value| {
        let mut row = json!({"time": 1_798_279_625, "state": state, "status": status});
        if !id.is_null() {
            row["twapId"] = id;
        }
        row
    };
    let status = |status: &str| json!({"status": status});
    let failed = json!({"status": "error", "description": "Insufficient spot balance"});
    let rows = json!([
        row(&gold, status("terminated"), json!(4)),
        row(&gold, failed, json!(3)),
        row(&gold, status("finished"), json!(2)),
        row(&gold, status("activated"), json!(3_261_191)),
        row(&gold, status("waitingForTrigger"), json!(5)),
        row(&gold, status("activated"), json!(4)),
        row(&gold, status("activated"), json!(3)),
        row(&gold, status("activated"), json!(2)),
        row(&gold, status("activated"), json!(null)),
        // Not of an exchange whose trades are read, or not asked for here.
        row(&state("flx:TSLA", NOW, 60), status("activated"), json!(6)),
        row(&state("BTC", NOW, 60), status("activated"), json!(7)),
        row(
            &state("xyz:CL", NOW - 2 * 60 * MINUTE, 60),
            status("activated"),
            json!(8)
        ),
    ]);
    let running = running_builder(serde_json::from_value(rows).unwrap(), NOW).unwrap();
    let [order] = &running[..] else {
        panic!("one runs: {running:?}");
    };
    assert_eq!((order.id, &*order.coin), (3_261_191, "xyz:GOLD"));
    assert_eq!((order.side, order.size), (Side::Buy, 274.5216));
    assert_eq!(order.ends_at - order.started_at, 4_350 * MINUTE);
    assert_eq!(order.filled, None);
}

#[test]
fn a_wallet_is_asked_once_and_its_slices_are_added_up() {
    let mut book = noticed("BTC");
    assert_eq!(book.next(NOW, any), Some(Request::Main(wallet())));
    assert_eq!(book.next(NOW, any), None, "it is being asked");
    // One slice comes before the answer and is in it, one is not.
    book.trades(&[slice("BTC", NOW + 500, 3, 1.0, 100.0)], NOW);
    book.trades(&[slice("BTC", NOW + 900, 4, 1.0, 100.0)], NOW);
    let answer = vec![order(7, "BTC", 50.0).filled_at(NOW + 600, (20.0, 1_900.0))];
    book.answered(
        Request::Main(wallet()),
        Answer::Running(answer),
        NOW + 1_000,
    );
    assert_eq!(filled(&book, 7), Some(20.0));
    book.trades(&[slice("BTC", NOW + 30_000, 5, 2.0, 110.0)], NOW + 30_000);
    // The other side is another order's, a sale is none of these.
    let mut sale = slice("BTC", NOW + 30_000, 6, 2.0, 110.0);
    sale.buyer_is_taker = false;
    book.trades(&[sale], NOW + 30_000);
    let twaps = book.saved(NOW).twaps;
    let total = twaps[0].order.filled.clone().unwrap();
    assert_eq!((total.size, total.notional), (22.0, 2_120.0));
    assert_eq!(twaps[0].last_slice_at, Some(NOW + 30_000));
    assert_eq!(
        (twaps[0].notional(), twaps[0].left()),
        (Some(5_500.0), 3_080.0)
    );
    assert_eq!(book.next(NOW + 31_000, any), None);
}

#[test]
fn a_builders_twap_is_counted_page_by_page() {
    let mut book = noticed("xyz:GOLD");
    let ask = Request::Builder(wallet());
    assert_eq!(book.next(NOW, any), Some(ask));
    book.answered(
        ask,
        Answer::Running(vec![order(7, "xyz:GOLD", 50.0)]),
        NOW + 100,
    );
    assert_eq!(filled(&book, 7), None, "not known is not nothing");

    let start = NOW - 60 * MINUTE;
    let page = Request::Slices(wallet(), start);
    assert_eq!(book.next(NOW + 100, any), Some(page));
    let slices = vec![
        (7, part(start + 5, 1, 1.0)),
        (8, part(start + 9, 2, 9.0)),
        (7, part(start + 9, 3, 1.0)),
    ];
    book.answered(page, Answer::Slices(slices, false), NOW + 200);
    assert_eq!(filled(&book, 7), None);

    // The next page begins with the last moment of this one again.
    let page = Request::Slices(wallet(), start + 9);
    assert_eq!(book.next(NOW + 200, any), Some(page));
    book.trades(&[slice("xyz:GOLD", NOW + 210, 5, 1.0, 100.0)], NOW + 210);
    let slices = vec![
        (7, part(start + 9, 3, 1.0)),
        (7, part(start + 9, 4, 1.0)),
        (7, part(NOW, 9, 1.0)),
    ];
    book.answered(page, Answer::Slices(slices, true), NOW + 300);
    assert_eq!(
        filled(&book, 7),
        Some(5.0),
        "with the one that came meanwhile"
    );

    // Slices may have been missed: only those since the last one are read.
    book.watching(None);
    book.watching(Some(NOW + 400));
    let page = Request::Slices(wallet(), NOW + 210);
    assert_eq!(book.next(NOW + 400, any), Some(page));
    let slices = vec![(7, part(NOW + 210, 5, 1.0)), (7, part(NOW + 350, 6, 1.0))];
    book.answered(page, Answer::Slices(slices, true), NOW + 500);
    assert_eq!(filled(&book, 7), Some(6.0));
}

#[test]
fn two_alike_are_read_and_not_guessed() {
    let mut book = noticed("BTC");
    let ask = Request::Main(wallet());
    assert_eq!(book.next(NOW, any), Some(ask));
    let two = |at: i64, first: f64, second: f64| {
        let first = order(7, "BTC", 50.0).filled_at(at, (first, first));
        Answer::Running(vec![
            first,
            order(8, "BTC", 50.0).filled_at(at, (second, second)),
        ])
    };
    book.answered(ask, two(NOW, 1.0, 2.0), NOW);
    book.trades(
        &[slice("BTC", NOW + 2 * MINUTE, 5, 3.0, 100.0)],
        NOW + 2 * MINUTE,
    );
    assert_eq!((filled(&book, 7), filled(&book, 8)), (Some(1.0), Some(2.0)));
    assert_eq!(book.next(NOW + 4 * MINUTE, any), None);
    assert_eq!(book.next(NOW + 5 * MINUTE, any), Some(ask));
    // One of them has ended: the other's slices are its own again.
    let one = order(8, "BTC", 50.0).filled_at(NOW + 5 * MINUTE, (4.0, 4.0));
    book.answered(ask, Answer::Running(vec![one]), NOW + 5 * MINUTE);
    let later = NOW + 5 * MINUTE + 9;
    book.trades(&[slice("BTC", later, 6, 3.0, 100.0)], later);
    assert_eq!(filled(&book, 8), Some(7.0));
    assert_eq!(book.saved(NOW).twaps.len(), 1);
}

#[test]
fn a_silent_twap_is_asked_about_and_goes_when_it_ended() {
    let mut book = noticed("BTC");
    let ask = Request::Main(wallet());
    book.next(NOW, any);
    let still = |at: i64| Answer::Running(vec![order(7, "BTC", 50.0).filled_at(at, (1.0, 1.0))]);
    book.answered(ask, still(NOW), NOW);
    assert_eq!(book.next(NOW + 2 * MINUTE, any), None);
    let first = NOW + 3 * MINUTE + 1;
    assert_eq!(book.next(first, any), Some(ask));
    // It runs on, so the next question waits longer.
    book.answered(ask, still(first), first);
    assert_eq!(book.next(first + 4 * MINUTE, any), None);
    let second = first + 6 * MINUTE;
    assert_eq!(book.next(second, any), Some(ask));
    book.failed(ask, second);
    assert_eq!(book.next(second + 1, any), None);
    assert_eq!(book.next(second + MINUTE, any), Some(ask));
    book.answered(ask, Answer::Running(Vec::new()), second);
    assert!(book.saved(NOW).twaps.is_empty());

    // One that nobody could be asked about does not run for ever.
    book.answered(ask, still(NOW), NOW);
    book.tidy(NOW + 60 * MINUTE + OVERTIME - 1);
    assert_eq!(book.saved(NOW).twaps.len(), 1);
    book.tidy(NOW + 60 * MINUTE + OVERTIME);
    assert!(book.saved(NOW).twaps.is_empty());
}

#[test]
fn slices_nobody_can_explain_are_asked_about_less_and_less() {
    let mut book = noticed("BTC");
    let ask = Request::Main(wallet());
    book.next(NOW, any);
    book.answered(ask, Answer::Running(Vec::new()), NOW + 10);
    let mut asked = Vec::new();
    for minute in 1..60 {
        let now = NOW + minute * MINUTE;
        book.trades(&[slice("BTC", now, minute as u64 + 9, 12.0, 100.0)], now);
        if book.next(now, any).is_some() {
            asked.push(minute);
            book.answered(ask, Answer::Running(Vec::new()), now);
        }
    }
    assert_eq!(asked, [21]);
}

#[test]
fn a_restart_goes_on_from_the_file() {
    let mut book = noticed("xyz:GOLD");
    book.watching(Some(NOW - 60 * MINUTE));
    let ask = Request::Builder(wallet());
    book.next(NOW, any);
    let known = order(7, "xyz:GOLD", 50.0).filled_at(NOW, (3.0, 300.0));
    book.answered(ask, Answer::Running(vec![known]), NOW);
    let file = serde_json::to_string(&book.saved(NOW)).unwrap();

    let saved = || serde_json::from_str::<Saved>(&file).unwrap();
    let mut book = Book::new(saved(), NOW + 2 * MINUTE);
    book.watching(Some(NOW + 2 * MINUTE));
    let now = book.saved(NOW + 2 * MINUTE);
    assert_eq!(
        now.watching_since,
        Some(NOW - 60 * MINUTE),
        "it missed no TWAP"
    );
    assert_eq!(filled(&book, 7), Some(3.0));
    // Whether it still runs, and then what it traded since.
    assert_eq!(book.next(NOW + 2 * MINUTE, any), Some(ask));
    book.answered(
        ask,
        Answer::Running(vec![order(7, "xyz:GOLD", 50.0)]),
        NOW + 2 * MINUTE,
    );
    let page = Request::Slices(wallet(), NOW + 1);
    assert_eq!(book.next(NOW + 2 * MINUTE, any), Some(page));

    let mut late = Book::new(saved(), NOW + 30 * MINUTE);
    late.watching(Some(NOW + 30 * MINUTE));
    assert_eq!(late.saved(NOW).watching_since, Some(NOW + 30 * MINUTE));
}

#[test]
fn what_was_filled_is_not_said_while_slices_may_be_missing() {
    let said = |book: &Book| {
        let twap = &book.saved(NOW).twaps[0];
        // Whoever follows the file is told the same.
        let file = serde_json::to_string(twap).unwrap();
        let read: book::Twap = serde_json::from_str(&file).unwrap();
        let size = |twap: &book::Twap| twap.filled().map(|it| it.size);
        assert_eq!(size(twap), size(&read));
        size(twap)
    };
    let ask = Request::Main(wallet());
    let running =
        |at, size| Answer::Running(vec![order(7, "BTC", 50.0).filled_at(at, (size, size))]);
    let mut book = noticed("BTC");
    book.next(NOW, any);
    book.answered(ask, running(NOW, 20.0), NOW);
    book.watching(Some(NOW));
    assert_eq!(said(&book), None, "a connection began");
    book.answered(ask, running(NOW + 1, 20.0), NOW + 1);
    assert_eq!(said(&book), Some(20.0));

    // An interruption, and a slice that comes after it.
    book.watching(None);
    book.watching(Some(NOW + MINUTE));
    book.trades(&[slice("BTC", NOW + MINUTE, 9, 1.0, 100.0)], NOW + MINUTE);
    assert_eq!(said(&book), None);
    book.answered(ask, running(NOW + MINUTE + 5, 24.0), NOW + MINUTE + 5);
    assert_eq!(said(&book), Some(24.0));

    let restarted = Book::new(book.saved(NOW + MINUTE), NOW + 2 * MINUTE);
    assert_eq!(said(&restarted), None);
}

async fn serve(twaps: Twaps) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router(twaps)).await });
    base
}

async fn get(base: &str, query: &str) -> (u16, Value) {
    let url = format!("{base}/v1/hyperliquid/twaps{query}");
    let response = reqwest::get(url).await.unwrap();
    (response.status().as_u16(), response.json().await.unwrap())
}

/// The census's own socket, without its wallets.
struct Socket(Trades);

#[async_trait::async_trait]
impl crate::census::Venue for Socket {
    fn id(&self) -> &'static str {
        SOURCE
    }

    fn source(&self) -> (&'static str, &'static str) {
        ("Hyperliquid", "https://app.hyperliquid.xyz/")
    }

    async fn run(self: Arc<Self>, _: crate::census::Handle, stop: Stop) {
        self.0.run(stop).await;
    }
}

/// Every print and row of this is recorded, but for its time.
#[tokio::test]
async fn slices_in_the_stream_become_a_running_twap() {
    let (peer, base) = Peer::start(&[
        ("", &[("BTC", 49_747.0, 10.0)]),
        ("xyz", &[("xyz:GOLD", 3_646.0, 10.0)]),
    ])
    .await;
    let started = now() - 60 * MINUTE;
    let state = |coin: &str, side: &str| {
        json!({"coin": coin, "user": WALLET, "side": side, "sz": "274.5216", "executedSz": "0.0",
            "executedNtl": "0.0", "minutes": 4350, "reduceOnly": false, "randomize": true,
            "timestamp": started, "trigger": null, "stopPx": null})
    };
    let history = json!([{"time": started / 1000, "state": state("xyz:GOLD", "B"),
        "status": {"status": "activated"}, "twapId": 3_261_191}]);
    let fill = |time: i64, id: u64| {
        json!({"twapId": 3_261_191, "fill": {"coin": "xyz:GOLD", "px": "3645.7", "sz": "0.0315",
            "side": "B", "time": time, "hash": "0x00", "tid": id, "fee": "0.087278", "crossed": true}})
    };
    let mut spot = state("@107", "B");
    spot["sz"] = "9999999.0".into();
    let mut sale = state("BTC", "A");
    (sale["sz"], sale["executedSz"], sale["executedNtl"]) =
        ("2.0".into(), "0.103".into(), "5086.53".into());
    let states = json!({"serverTime": now(), "twapStates": [[3_267_624, sale], [1, spot]]});
    peer.answers.lock().extend([
        ("twapHistory".to_string(), history),
        (
            "userTwapSliceFillsByTime".to_string(),
            json!([fill(started + 48, 1), fill(started + 98, 2)]),
        ),
        ("webData2".to_string(), states),
    ]);

    let contexts = Contexts::new(&base, budget()).unwrap();
    let _lease = contexts.hold().unwrap();
    let trades = Trades::new(&base, contexts.clone(), budget()).unwrap();
    let file = std::env::temp_dir().join(format!("ferris-twaps-{}.json", std::process::id()));
    let _ = std::fs::remove_file(&file);
    let config = CensusConfig {
        path: Some(file.clone()),
        read: None,
    };
    let venue = Arc::new(Socket(trades.clone()));
    let census = Census::start(config, vec![venue], budget()).await;
    let ledger = budget();
    let twaps = Twaps::start(&census, &base, ledger.clone(), contexts.clone(), trades).unwrap();
    let server = serve(twaps).await;
    until("subscriptions", || peer.subscribed().len() == 2).await;

    let zeros = format!("0x{}", "0".repeat(64));
    let print = |coin: &str, side: &str, price: &str, size: &str, id: u64| {
        let users = if side == "B" {
            [WALLET, OTHER]
        } else {
            [OTHER, WALLET]
        };
        json!({"coin": coin, "side": side, "px": price, "sz": size, "time": now(),
            "hash": zeros, "tid": id, "users": users})
    };
    peer.trade(json!([print("xyz:GOLD", "B", "3645.7", "0.5", 11)]));
    peer.trade(json!([print("BTC", "A", "49747.0", "0.03", 12)]));
    let mut body = Value::Null;
    for _ in 0..500 {
        body = get(&server, "").await.1;
        let rows = body["twaps"].as_array().unwrap();
        if rows.len() == 2 && rows.iter().all(|row| !row["filledSize"].is_null()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        (&body["source"], &body["stale"]),
        (&json!("hyperliquid"), &json!(false))
    );
    assert!(body["watchingSince"].is_i64());
    let gold = &body["twaps"][0];
    assert_eq!(
        (&gold["id"], &gold["coin"]),
        (&json!(3_261_191), &json!("xyz:GOLD"))
    );
    assert_eq!(
        (&gold["address"], &gold["side"]),
        (&json!(WALLET), &json!("buy"))
    );
    assert_eq!(
        (&gold["size"], &gold["filledSize"]),
        (&json!(274.5216), &json!(0.063))
    );
    assert_eq!(gold["averagePrice"], 3_645.7);
    assert_eq!(
        (&gold["reduceOnly"], &gold["randomize"]),
        (&json!(false), &json!(true))
    );
    assert_eq!(gold["startedAt"], started);
    assert_eq!(gold["endsAt"], started + 4_350 * MINUTE);
    let sale = &body["twaps"][1];
    assert_eq!(
        (&sale["coin"], &sale["side"]),
        (&json!("BTC"), &json!("sell"))
    );
    assert_eq!(
        (&sale["size"], &sale["filledSize"]),
        (&json!(2.0), &json!(0.103))
    );
    // 20, and 21 for each answer with a row or two.
    assert_eq!(ledger.last_minute(), 20 + 21 + 21);

    let (_, few) = get(&server, "?minNotional=500000&limit=1").await;
    assert_eq!(few["twaps"].as_array().unwrap().len(), 1);
    let (_, none) = get(&server, "?minNotional=5000000").await;
    assert_eq!(none["twaps"], json!([]));
    for query in ["?limit=0", "?limit=501", "?minNotional=-1", "?side=buy"] {
        let (status, body) = get(&server, query).await;
        assert_eq!(
            (status, &body["code"]),
            (400, &json!("VALIDATION_ERROR")),
            "{query}"
        );
    }

    // Another process reads all of it from the file, and asks nobody.
    census.stop().await;
    let config = CensusConfig {
        path: None,
        read: Some(file.clone()),
    };
    let follower = Census::start(config, Vec::new(), budget()).await;
    let trades = Trades::new(&base, contexts.clone(), budget()).unwrap();
    let twaps = Twaps::start(&follower, &base, ledger.clone(), contexts.clone(), trades).unwrap();
    let server = serve(twaps).await;
    until("the file", || follower.part(PART).is_some()).await;
    let (_, read) = get(&server, "").await;
    assert_eq!(read["twaps"][0]["filledSize"], gold["filledSize"]);
    follower.stop().await;
    let _ = std::fs::remove_file(&file);

    let off = Census::start(CensusConfig::default(), Vec::new(), budget()).await;
    let trades = Trades::new(&base, contexts.clone(), budget()).unwrap();
    let server = serve(Twaps::start(&off, &base, ledger, contexts, trades).unwrap()).await;
    let (status, body) = get(&server, "").await;
    assert_eq!((status, &body["code"]), (503, &json!("CENSUS_OFF")));
}
