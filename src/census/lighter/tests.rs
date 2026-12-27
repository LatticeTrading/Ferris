use std::{collections::HashMap, sync::Arc};

use axum::{
    body::{Body, Bytes},
    extract::{
        ws::{Message as WsMessage, WebSocket, WebSocketUpgrade},
        Query, State,
    },
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use parquet::{
    basic::Compression,
    column::writer::ColumnWriter,
    file::{properties::WriterProperties, writer::SerializedFileWriter},
    schema::parser::parse_message_type,
};
use serde_json::{json, Value};

use super::{
    book::{Detail, Print, Trade},
    *,
};
use crate::{
    census::{Census, CensusConfig, Liquidation, Position},
    recorder::MINUTE,
};

const TODAY: i64 = 20_000;
const BTC: u32 = 1;

fn trade(id: i64, seller: i64, buyer: i64, size: i64, before: (i64, i64)) -> Trade {
    Trade {
        id,
        market: BTC,
        size,
        seller,
        buyer,
        maker_sells: true,
        maker_before: before.0,
        taker_before: before.1,
    }
}

fn print(trade: Trade, at: i64) -> Print {
    Print {
        trade,
        at,
        is_perp: true,
        is_liquidation: false,
    }
}

/// A trade of accounts and markets that matter to no test.
fn other(id: i64, at: i64) -> Print {
    print(trade(id, 98, 99, 1, (0, 0)), at)
}

fn book() -> Book {
    let mut book = Book::new(3);
    book.list(&[(BTC, 2, true), (7, 0, true), (8, 0, false)]);
    book.stats(BTC, "BTC", 50_000.0, 1_000_000.0);
    book
}

/// Sizes in BTC of everybody who has any, of what changed since the last time.
fn sizes(book: &mut Book) -> HashMap<i64, f64> {
    let changed = book.take_changed().into_iter();
    changed
        .map(|(account, _, positions)| {
            let position = positions.iter().find(|it| it.market == "1");
            (account.id.unwrap(), position.map_or(0.0, |it| it.size))
        })
        .filter(|(id, _)| !matches!(id, 98 | 99))
        .collect()
}

#[test]
fn the_newest_trade_of_two_days_gives_the_position() {
    let mut book = book();
    book.live(&[other(1_000, TODAY * DAY + 5)]);
    assert_eq!(book.next_day(TODAY - 1, |_| false), Some(TODAY - 1));
    assert_eq!(book.take_changed(), [], "nothing before the first file");

    // Yesterday: 1 sells 3 and goes from long to short, 2 buys them.
    book.file(&[trade(700, 1, 2, 300, (100, 50))]);
    book.file_done(TODAY - 1, Some((600, 900)));
    assert_eq!(sizes(&mut book), [(1, -2.0), (2, 3.5)].into());
    // What came after the file is not known.
    assert_eq!(book.confirmed_at(), Some(TODAY * DAY));

    // The day before: older trades of the same two change nothing, 3 is new,
    // and 4 closed its position.
    assert_eq!(book.next_day(TODAY - 1, |_| false), Some(TODAY - 2));
    book.file(&[
        trade(400, 2, 1, 5_000, (5_050, -4_900)),
        trade(401, 3, 4, 40, (0, -40)),
    ]);
    book.file_done(TODAY - 2, Some((300, 599)));
    assert_eq!(sizes(&mut book), [(3, -0.4)].into());

    // Older still, 4 had one: it stays closed. This is the last day.
    assert!(book.is_seeding());
    assert_eq!(book.next_day(TODAY - 1, |_| false), Some(TODAY - 3));
    book.file(&[trade(100, 5, 4, 40, (0, -80))]);
    book.file_done(TODAY - 3, Some((90, 299)));
    assert_eq!(sizes(&mut book), [(5, -0.4)].into());
    assert!(!book.is_seeding());
    assert_eq!(
        book.next_day(TODAY - 1, |_| false),
        None,
        "today's file is tomorrow's"
    );

    // Tomorrow its file closes the gap between the two.
    book.tidy();
    book.file(&[trade(950, 3, 6, 10, (-40, 0))]);
    book.file_done(TODAY, Some((901, 1_500)));
    // With it everybody stands again.
    let all = [(1, -2.0), (2, 3.5), (3, -0.5), (5, -0.4), (6, 0.1)];
    assert_eq!(sizes(&mut book), all.into());
    assert_eq!(book.confirmed_at(), Some(TODAY * DAY + 5));
}

/// A book that knows every trade up to 1,000.
fn seeded() -> Book {
    let mut book = book();
    book.live(&[other(1_000, TODAY * DAY + 1_000)]);
    book.file(&[trade(500, 1, 2, 300, (0, 0)), trade(501, 3, 4, 300, (0, 0))]);
    for day in 1..=3 {
        book.file_done(TODAY - day, Some((1_000 - day * 300, 1_299 - day * 300)));
    }
    book.file_done(TODAY - 3, Some((1, 999)));
    assert!(!book.is_seeding());
    assert_eq!(sizes(&mut book).len(), 4);
    book
}

#[test]
fn a_change_is_as_exact_as_its_trade() {
    let mut book = seeded();
    let mut forced = print(trade(1_001, 1, 2, 400, (-300, -300)), 7);
    // The taker, 2, is long 3 and is sold 4 it never had: that is no side of a
    // liquidation; the seller below loses what it had.
    forced.trade = Trade {
        maker_sells: false,
        ..trade(1_001, 2, 1, 300, (-300, 300))
    };
    forced.is_liquidation = true;
    let changes = book.live(&[forced]);
    let seen: Vec<_> = changes
        .iter()
        .map(|it| (it.key.as_str(), it.from, it.to, it.at, it.liquidated))
        .collect();
    assert_eq!(seen, [("1", -3.0, 0.0, 7, false), ("2", 3.0, 0.0, 7, true)]);
    assert_eq!(sizes(&mut book), [(1, 0.0), (2, 0.0)].into());

    // The same trade again, as every new subscription repeats some.
    assert_eq!(book.live(&[forced]), []);
    assert_eq!(sizes(&mut book), HashMap::new());
}

#[test]
fn a_short_gap_is_filled_by_rest() {
    let mut book = seeded();
    let at = TODAY * DAY + 2_000;
    assert_eq!(book.confirmed_at(), Some(TODAY * DAY + 1_000));
    // 150 trades are missing. The newest one of 1 is known already.
    book.live(&[print(trade(1_151, 1, 5, 100, (-700, 0)), at)]);
    assert_eq!(book.confirmed_at(), Some(TODAY * DAY + 1_000));
    assert_eq!(book.next_day(TODAY + 9, |_| false), None, "REST is enough");

    assert_eq!(book.next_page(), Some(1_000));
    let page: Vec<_> = (1_001..=1_100)
        .map(|id| match id {
            1_050 => print(trade(id, 1, 2, 400, (-300, 300)), at - 500),
            id => other(id, at - 500),
        })
        .collect();
    let changes = book.page(1_000, &page);
    let of_two: Vec<_> = changes.iter().filter(|it| it.key == "2").collect();
    assert_eq!((of_two[0].from, of_two[0].to), (3.0, 7.0));
    assert!(
        changes.iter().any(|it| it.key == "1" && it.to == -7.0),
        "seen for the first time, though 1 has a newer trade"
    );
    assert_eq!(sizes(&mut book), [(1, -8.0), (2, 7.0), (5, 1.0)].into());

    // One answer fails, the next one ends the gap.
    assert_eq!(book.next_page(), Some(1_100));
    book.page(1_100, &[]);
    assert_eq!(book.next_page(), Some(1_100));
    let page: Vec<_> = (1_101..=1_200).map(|id| other(id, at)).collect();
    book.page(1_100, &page);
    assert_eq!(book.next_page(), None);
    assert_eq!(book.confirmed_at(), Some(at));
}

#[test]
fn a_long_gap_waits_for_the_file_of_its_day() {
    let mut book = seeded();
    let at = TODAY * DAY + 3_600_000;
    // 2 closes before the gap, which a file of the whole day has as well.
    book.live(&[print(trade(1_001, 2, 1, 300, (300, -300)), at)]);
    book.live(&[other(5_000, at + 9_000)]);
    book.live(&[print(trade(5_001, 3, 4, 100, (-900, 300)), at + 9_001)]);
    book.tidy();
    sizes(&mut book);
    assert_eq!(book.next_page(), None, "more than ten pages");
    assert_eq!(book.confirmed_at(), Some(at));
    assert_eq!(book.next_day(TODAY - 1, |_| false), None);
    assert_eq!(book.next_day(TODAY, |_| false), Some(TODAY));

    book.file(&[
        trade(1_001, 2, 1, 300, (300, -300)),
        trade(3_000, 1, 6, 200, (0, 0)),
        trade(3_001, 3, 7, 600, (-300, 0)),
        trade(5_001, 3, 4, 100, (-900, 300)),
    ]);
    book.file_done(TODAY, Some((1_000, 9_000)));
    // 3 and 4 have a newer trade.
    let healed = [(1, -2.0), (3, -10.0), (4, 4.0), (6, 2.0), (7, 6.0)];
    assert_eq!(sizes(&mut book), healed.into());
    assert_eq!(book.next_day(TODAY, |_| false), None);
    assert_eq!(book.confirmed_at(), Some(at + 9_001));

    // Ten pages without an answer: then it is the file's turn as well.
    book.live(&[other(5_010, at + 10_000)]);
    while let Some(after) = book.next_page() {
        book.page(after, &[]);
    }
    assert_eq!(book.next_day(TODAY, |_| false), Some(TODAY));
    // There will never be one.
    book.file_done(TODAY, None);
    assert_eq!(book.next_day(TODAY + 9, |_| false), None);
    assert_eq!(book.confirmed_at(), Some(at + 10_000));
}

#[test]
fn a_restart_goes_on_where_it_stopped() {
    let mut book = book();
    book.live(&[other(1_000, TODAY * DAY + 5)]);
    // 1 closes, 2 opens; the older half of the seed is still to come.
    book.file(&[trade(700, 1, 2, 300, (300, 0))]);
    book.file_done(TODAY - 1, Some((600, 999)));
    book.owner(2, "0xAB".into(), "Two".into(), Some(9.0));
    let memory = book.memory().unwrap();
    let again = |days, now| {
        let shown = [2, 77].into_iter();
        Book::restore(days, &memory, shown, now).unwrap()
    };

    let mut book = again(3, TODAY * DAY + HOUR);
    assert!(book.is_seeding());
    let given = book.take_changed();
    let of = |id| given.iter().find(|it| it.0.id == Some(id));
    assert_eq!(of(2).unwrap().0.address.as_deref(), Some("0xab"));
    assert_eq!(of(2).unwrap().2[0].size, 3.0);
    assert_eq!(of(77).unwrap().2, [], "nobody knows it any more");
    assert_eq!(
        book.next_day(TODAY - 1, |_| false),
        Some(TODAY - 2),
        "one day less"
    );
    book.list(&[(BTC, 2, true)]);
    book.file(&[trade(300, 4, 1, 300, (0, 0))]);
    let sizes = sizes(&mut book);
    assert_eq!((sizes.get(&1), sizes[&4]), (None, -3.0), "1 stays closed");

    // More days than were read, or too long ago: from the start.
    for mut book in [again(4, TODAY * DAY + HOUR), again(3, (TODAY + 4) * DAY)] {
        assert_eq!(book.head(), 0);
        book.live(&[other(9_000, (TODAY + 4) * DAY)]);
        assert_eq!(book.next_day(TODAY + 3, |_| false), Some(TODAY + 3));
    }
}

fn detail(size: i64, price: Option<f64>) -> Detail {
    Detail {
        size,
        entry_price: Some(48_000.0),
        liquidation_price: price,
        leverage: Some(5.0),
        margin_mode: None,
    }
}

#[test]
fn what_was_read_of_a_position_ends_with_it() {
    let mut book = seeded();
    let position = |book: &mut Book| -> Position {
        let given = book.take_changed();
        let mut of_one = given.into_iter().filter(|it| it.0.id == Some(1));
        of_one.next().unwrap().2.remove(0)
    };
    // Read after 1,000, with one trade on the way that says more.
    book.live(&[print(trade(1_001, 1, 9, 100, (-300, 0)), 5)]);
    book.reading(1, 1_000, 6, true, &[(BTC, detail(-300, Some(90_000.0)))]);
    let read = position(&mut book);
    assert_eq!(read.size, -4.0);
    assert_eq!(read.liquidation, Liquidation::Price(90_000.0));
    assert_eq!(read.entry_price, None, "of the smaller position");

    book.live(&[print(trade(1_002, 9, 1, 200, (0, -400)), 7)]);
    let reduced = position(&mut book);
    assert_eq!((reduced.size, reduced.entry_price), (-2.0, Some(48_000.0)));

    book.live(&[print(trade(1_003, 9, 1, 500, (0, -200)), 8)]);
    let flipped = position(&mut book);
    assert_eq!((flipped.size, flipped.leverage), (3.0, None));
    assert_eq!(flipped.liquidation, Liquidation::NotRead);

    // A whole reading without the market closes it.
    book.reading(1, 1_003, 9, true, &[]);
    assert_eq!(
        sizes(&mut book),
        [(1, 0.0)]
            .into_iter()
            .chain([(9, 0.0)])
            .filter(|it| it.0 == 1)
            .collect()
    );
}

#[test]
fn an_entry_price_is_gone_once_a_reduced_position_grows_again() {
    let mut book = seeded();
    book.reading(1, 1_000, 6, true, &[(BTC, detail(-100, Some(90_000.0)))]);
    book.live(&[print(trade(1_001, 9, 1, 60, (0, -100)), 7)]);
    book.live(&[print(trade(1_002, 1, 9, 50, (-40, 60)), 8)]);
    let given = book.take_changed();
    let of_one = given.iter().find(|it| it.0.id == Some(1)).unwrap();
    let position = &of_one.2[0];
    assert_eq!((position.size, position.entry_price), (-0.9, None));
    assert_eq!(position.liquidation, Liquidation::Price(90_000.0));
}

#[test]
fn rest_renews_the_details_of_an_account_on_the_socket() {
    let mut book = seeded();
    book.set_live(1, true);
    let two = [
        (BTC, detail(-300, Some(90_000.0))),
        (7, detail(5, Some(1.0))),
    ];
    book.reading(1, 1_000, 6, true, &two);
    // The socket speaks of the one that changed.
    book.reading(1, 1_000, 7, false, &[(BTC, detail(-400, Some(80_000.0)))]);
    // REST answers with the size before that, and a price that moved.
    let answer = [
        (BTC, detail(-300, Some(91_000.0))),
        (7, detail(5, Some(2.0))),
    ];
    book.refresh(1, &answer);
    let given = book.take_changed();
    let of_one = given.into_iter().find(|it| it.0.id == Some(1)).unwrap();
    let mut prices: Vec<_> = (of_one.2.iter())
        .map(|it| (it.market.as_str(), it.size, it.liquidation))
        .collect();
    prices.sort_unstable_by_key(|it| it.0);
    assert_eq!(
        prices,
        [
            ("1", -4.0, Liquidation::Price(80_000.0)),
            ("7", 5.0, Liquidation::Price(2.0)),
        ]
    );
}

#[test]
fn a_position_that_drifted_is_counted() {
    let mut book = seeded();
    let at = TODAY * DAY + HOUR;
    book.live(&[print(trade(1_001, 1, 2, 100, (-300, 300)), at)]);
    let right = book.take_drift();
    assert_eq!((right.compared, right.wrong), (2, 0));
    // 1 has 4 short, not 5. Of 50 nothing was known: older than the seed.
    book.live(&[print(trade(1_002, 1, 50, 100, (-500, 900)), at)]);
    let wrong = book.take_drift();
    assert_eq!((wrong.compared, wrong.wrong), (1, 1));
    assert_eq!(wrong.last, Some((1, BTC, 1_002)));
    // What was just read can be ahead of the trades.
    book.reading(1, 1_002, at, true, &[(BTC, detail(-900, None))]);
    book.live(&[print(trade(1_003, 1, 60, 100, (-600, 0)), at + 1)]);
    assert_eq!(book.take_drift().wrong, 0);
    // While trades are missing it says nothing.
    book.live(&[print(trade(1_500, 2, 61, 100, (9_000, 0)), at + 2 * MINUTE)]);
    assert_eq!(book.take_drift(), Default::default());
}

#[test]
fn sums_above_the_open_interest_are_noticed() {
    let mut book = seeded();
    // Longs and shorts of 6 BTC at $50,000.
    book.stats(BTC, "BTC", 50_000.0, 298_000.0);
    assert_eq!(book.too_much(), []);
    book.stats(BTC, "BTC", 50_000.0, 200_000.0);
    // And a hundredth of others.
    assert_eq!(book.too_much(), [("BTC".to_string(), 1.5025)]);
    book.live(&[other(1_500, TODAY * DAY + HOUR)]);
    assert_eq!(book.too_much(), []);
}

#[test]
fn a_day_that_has_to_wait_holds_up_no_other() {
    let mut book = book();
    book.live(&[other(1_000, TODAY * DAY + 5)]);
    book.file(&[trade(700, 1, 2, 300, (0, 0))]);
    book.file_done(TODAY - 1, Some((600, 999)));
    let confirmed_at = book.confirmed_at();
    let unreadable = |day| day == TODAY - 2;
    assert_eq!(book.next_day(TODAY - 1, unreadable), Some(TODAY - 3));
    book.file_done(TODAY - 3, Some((90, 299)));
    // The seed ends without it, and newer trades are as known as before.
    assert!(!book.is_seeding());
    assert_eq!(book.confirmed_at(), confirmed_at);
    assert_eq!(book.next_day(TODAY - 1, unreadable), None);
    assert_eq!(book.next_day(TODAY - 1, |_| false), Some(TODAY - 2));
    let memory = book.memory().unwrap();
    let again = Book::restore(3, &memory, [].into_iter(), TODAY * DAY + 9).unwrap();
    assert_eq!(again.confirmed_at(), confirmed_at);
    // Read at last, or given up.
    book.file_done(TODAY - 2, None);
    assert_eq!(book.next_day(TODAY - 1, |_| false), None);
}

#[test]
fn an_unreadable_file_is_tried_less_and_less_often() {
    let start = Instant::now();
    let mut wait = PutOff::default();
    let minutes: Vec<_> = (0..8).map(|_| wait.failed(start).as_secs() / 60).collect();
    assert_eq!(minutes, [10, 20, 40, 80, 160, 320, 360, 360]);
    assert_eq!(wait.until, start + LONGEST_FILE_PAUSE);
}

#[test]
fn positions_outlast_the_night_after_the_first_start() {
    use crate::census::state::VenueState;
    let day = TODAY * DAY;
    let mut venue = VenueState::new("Lighter", "", day);
    let held = Position {
        market: "1".into(),
        size: 1.0,
        entry_price: None,
        liquidation: Liquidation::NotRead,
        leverage: None,
        margin_mode: None,
    };
    let census = Lighter::new(quick("", PathBuf::new()));
    let max_age = census.unwrap().max_age();
    // The seed ends at midnight; that day's file comes 31 hours later.
    venue.positions("9", day, vec![held], true);
    venue.tidy(day + 31 * HOUR + 5 * MINUTE, max_age);
    assert!(venue.accounts["9"].reading.is_some());
    venue.tidy(day + 2 * DAY + 1, max_age);
    assert!(venue.accounts.is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_account_is_subscribed_to_again_after_half_an_hour() {
    let mut session = socket::Session::new();
    let sent = |session: &mut socket::Session| -> Option<(String, String)> {
        loop {
            let message: Value = serde_json::from_str(&session.next(&[5, 6])?).unwrap();
            let text = |key: &str| message[key].as_str().unwrap_or_default().to_string();
            if text("channel").starts_with("account") {
                return Some((text("type"), text("channel")));
            }
        }
    };
    let now = |kind: &str, id: i64| Some((kind.to_string(), format!("account_all_positions/{id}")));
    session.has_trades = true;
    assert_eq!(sent(&mut session), now("subscribe", 5));
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(sent(&mut session), now("subscribe", 6));
    for id in [5, 6] {
        session.answered(id);
    }
    assert_eq!(sent(&mut session), None);
    tokio::time::advance(Duration::from_secs(1_799)).await;
    assert_eq!(sent(&mut session), now("unsubscribe", 5));
    assert_eq!(sent(&mut session), None, "6 is not due yet");
}

/// A book with the first of its three days.
fn book_of_a_day() -> Book {
    let mut book = book();
    book.live(&[other(1_000, TODAY * DAY + 5)]);
    book.file_done(TODAY - 1, Some((600, 999)));
    assert!(book.is_seeding());
    book
}

/// Accounts 1, 2, 3… are worth less and less; `moved` stands at a rank given.
fn ranked(book: &mut Book, after: i64, moved: Option<(i64, i64)>) {
    for account in 1..=600 {
        let worth = |rank: i64| 2 * (1_000 - rank);
        let worth = match moved {
            // Between two others.
            Some((id, rank)) if id == account => worth(rank) - 1,
            _ => worth(account),
        };
        book.reading(account, after, after, true, &[(BTC, detail(worth, None))]);
    }
    book.rank();
}

#[test]
fn an_account_keeps_its_place_down_to_rank_250() {
    let mut book = seeded();
    ranked(&mut book, 1_000, None);
    let first: Vec<i64> = (1..=200).collect();
    assert_eq!(book.watched(), first);
    assert_eq!(book.next_account(0), Some(1));

    // 199 falls to 250 and stays, though 201 is above it now.
    ranked(&mut book, 1_000, Some((199, 250)));
    assert_eq!(book.watched().len(), 200);
    assert!(book.watched().contains(&199) && !book.watched().contains(&201));

    // To 251: the largest one without a place takes it.
    ranked(&mut book, 1_000, Some((199, 251)));
    assert_eq!(book.watched().len(), 200);
    assert!(!book.watched().contains(&199) && book.watched().contains(&201));

    // Back at 201 it has to wait until somebody falls.
    ranked(&mut book, 1_000, Some((199, 201)));
    assert!(!book.watched().contains(&199));

    // While the seed runs the places go by rank alone.
    let mut seeding = book_of_a_day();
    ranked(&mut seeding, 1_000, None);
    ranked(&mut seeding, 1_000, Some((199, 201)));
    assert!(!seeding.watched().contains(&199) && seeding.watched().contains(&201));

    // Below 500 nobody asks for a liquidation price.
    let given = book.take_changed();
    let read = |id| {
        let of = given.iter().find(|it| it.0.id == Some(id)).unwrap();
        of.2[0].liquidation
    };
    assert_eq!(read(500), Liquidation::None);
    assert_eq!(read(501), Liquidation::NotRead);
}

#[test]
fn accounts_are_asked_for_in_turn() {
    let mut book = seeded();
    ranked(&mut book, 1_000, None);
    for id in 1..=500 {
        assert_eq!(book.next_account(id), Some(id));
        book.asked(id, id);
    }
    assert_eq!(book.next_account(HOUR), None);
    // Those on the socket every three hours, the others every hour.
    assert_eq!(book.next_account(HOUR + 201), Some(201));
    book.asked(201, HOUR + 201);
    assert_eq!(book.next_account(HOUR + 202), Some(202));
}

#[test]
fn sizes_are_whole_numbers_of_the_smallest_unit() {
    let mut book = Book::new(1);
    assert_eq!(book.scaled(5, "0.02700"), Some(2_700));
    assert_eq!(book.scaled(5, "-0.02700"), Some(-2_700));
    assert_eq!(book.scaled(5, "12"), Some(1_200_000));
    assert_eq!(book.scaled(5, "1.0000100"), Some(100_001));
    assert_eq!(book.scaled(5, "1.000001"), None);
    for text in [
        "",
        "-",
        ".5",
        "1e5",
        "NaN",
        "99999999999999999999",
        "+1",
        "1.é",
    ] {
        assert_eq!(book.scaled(5, text), None, "{text}");
    }
    assert_eq!(book.scaled(6, "54824"), Some(54_824));
}

// A daily file, as the dataset writes it: every column optional, sizes as
// scaled integers, columns nobody asks for between the others.
const SCHEMA: &str = "message schema {
    optional int64 id;
    optional binary tx_hash (UTF8);
    optional int64 ask_account_id;
    optional int64 bid_account_id;
    optional int64 size;
    optional int32 market_id (INTEGER(16, true));
    optional boolean is_maker_ask;
    optional int64 taker_position_size_before;
    optional int64 maker_position_size_before;
    optional int64 public_market_index;
}";

fn parquet(groups: &[Vec<Trade>], hole: bool) -> Vec<u8> {
    let schema = Arc::new(parse_message_type(SCHEMA).unwrap());
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build();
    let mut writer = SerializedFileWriter::new(Vec::new(), schema, Arc::new(properties)).unwrap();
    for trades in groups {
        let mut group = writer.next_row_group().unwrap();
        let mut place = 0;
        while let Some(mut column) = group.next_column().unwrap() {
            let mut levels = vec![1_i16; trades.len()];
            let numbers = |of: fn(&Trade) -> i64| -> Vec<i64> { trades.iter().map(of).collect() };
            let numbers = match place {
                0 => numbers(|it| it.id),
                2 => numbers(|it| it.seller),
                3 => numbers(|it| it.buyer),
                4 => numbers(|it| it.size),
                7 => numbers(|it| it.taker_before),
                8 => numbers(|it| it.maker_before),
                9 => numbers(|it| it.market.into()),
                _ => Vec::new(),
            };
            match column.untyped() {
                ColumnWriter::Int64ColumnWriter(it) => {
                    let mut numbers = numbers;
                    if hole && place == 7 {
                        levels[0] = 0;
                        numbers.remove(0);
                    }
                    it.write_batch(&numbers, Some(&levels), None).unwrap();
                }
                // The dataset's own index of the market, which misleads.
                ColumnWriter::Int32ColumnWriter(it) => {
                    let market = vec![9_999; trades.len()];
                    it.write_batch(&market, Some(&levels), None).unwrap();
                }
                ColumnWriter::BoolColumnWriter(it) => {
                    let sells: Vec<_> = trades.iter().map(|it| it.maker_sells).collect();
                    it.write_batch(&sells, Some(&levels), None).unwrap();
                }
                ColumnWriter::ByteArrayColumnWriter(it) => {
                    // They don't compress, so the file is larger than the tail
                    // that is read first.
                    let hash = |it: &Trade| -> Vec<u8> {
                        let mut seed = it.id as u64 + 1;
                        let mut next = || {
                            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                            b'0' + (seed >> 59) as u8
                        };
                        (0..80).map(|_| next()).collect()
                    };
                    let hash = |it: &Trade| hash(it).into();
                    let hashes: Vec<_> = trades.iter().map(hash).collect();
                    it.write_batch(&hashes, Some(&levels), None).unwrap();
                }
                _ => unreachable!(),
            }
            column.close().unwrap();
            place += 1;
        }
        group.close().unwrap();
    }
    writer.into_inner().unwrap()
}

/// What the made-up venue answers.
#[derive(Default)]
struct Site {
    /// By path.
    files: HashMap<String, Vec<u8>>,
    asked: Mutex<Vec<String>>,
    sent: Mutex<u64>,
}

async fn serve(
    State(site): State<Arc<Site>>,
    headers: HeaderMap,
    uri: axum::http::Uri,
) -> Response {
    let path = uri.path().to_owned();
    site.asked.lock().push(uri.to_string());
    if let Some(file) = site.files.get(&path) {
        let range = headers[header::RANGE]
            .to_str()
            .unwrap()
            .strip_prefix("bytes=")
            .unwrap();
        let (from, to) = range.split_once('-').unwrap();
        let (from, to): (usize, usize) = match from {
            "" => (
                file.len().saturating_sub(to.parse().unwrap()),
                file.len() - 1,
            ),
            from => (from.parse().unwrap(), to.parse().unwrap()),
        };
        *site.sent.lock() += (to - from + 1) as u64;
        return Response::builder()
            .status(StatusCode::PARTIAL_CONTENT)
            .header(
                header::CONTENT_RANGE,
                format!("bytes {from}-{to}/{}", file.len()),
            )
            .header(header::ETAG, "\"one\"")
            .body(Body::from(Bytes::copy_from_slice(&file[from..=to])))
            .unwrap();
    }
    StatusCode::NOT_FOUND.into_response()
}

async fn listen(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    address.to_string()
}

/// A census that asks `address` and hardly waits.
fn quick(address: &str, folder: PathBuf) -> LighterConfig {
    let quick = Duration::from_millis(20);
    LighterConfig {
        rest_url: format!("http://{address}"),
        ws_url: format!("ws://{address}/stream"),
        files_url: format!("http://{address}/files"),
        folder,
        seed_days: 3,
        requests: 6_000,
        limit: Arc::new(Budget::new(10_000, Duration::from_secs(60), 6_000)),
        message_every: Duration::from_millis(5),
        look_every: quick,
        rank_every: 5 * quick,
        rest_between: quick,
    }
}

fn folder(name: &str) -> PathBuf {
    let folder = std::env::temp_dir().join(format!("ferris-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&folder);
    std::fs::create_dir_all(&folder).unwrap();
    folder
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_is_read_without_the_columns_nobody_needs() {
    let trades: Vec<_> = (0..10_000)
        .map(|id| Trade {
            maker_sells: id % 3 == 0,
            ..trade(
                id,
                id * 7 % 90,
                id * 11 % 80,
                id % 40 + 1,
                (id - 5_000, -id),
            )
        })
        .collect();
    let groups = [trades[..9_000].to_vec(), trades[9_000..].to_vec()];
    let whole = parquet(&groups, false);
    let length = whole.len() as u64;
    let site = Arc::new(Site {
        files: [
            ("/good".to_string(), whole),
            ("/hole".to_string(), parquet(&groups, true)),
            (
                "/text".to_string(),
                b"no such thing as a Parquet file".to_vec(),
            ),
        ]
        .into(),
        ..Site::default()
    });
    let address = listen(Router::new().fallback(serve).with_state(site.clone())).await;
    let folder = folder("lighter-file");

    let (sender, _) = tokio::sync::watch::channel(false);
    let read = |name: &str| {
        let url = format!("http://{address}/{name}");
        let (folder, stop) = (folder.clone(), Stop(sender.subscribe()));
        let runtime = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || {
            let http = reqwest::Client::new();
            let reader = files::Reader {
                http: &http,
                runtime,
                stop,
                url,
            };
            let mut found = Vec::new();
            let cost = reader.read(&folder, |batch| found.extend_from_slice(batch))?;
            anyhow::Ok(cost.map(|cost| (cost, found)))
        })
    };
    let (cost, found) = read("good").await.unwrap().unwrap().unwrap();
    assert_eq!((cost.trades, &found), (trades.len(), &trades));
    assert_eq!(cost.bytes, *site.sent.lock());
    assert!(cost.bytes < length, "{} of {length} bytes", cost.bytes);

    assert!(read("absent").await.unwrap().unwrap().is_none());
    let error = |result: anyhow::Result<_>| match result {
        Ok(_) => panic!("read"),
        Err(error) => format!("{error:#}"),
    };
    let hole = error(read("hole").await.unwrap());
    assert!(
        hole.contains("taker_position_size_before") && hole.contains("missing"),
        "{hole}"
    );
    let text = error(read("text").await.unwrap());
    assert!(text.contains("no Parquet file"), "{text}");
    sender.send_replace(true);
    let stopped = error(read("good").await.unwrap());
    assert!(stopped.contains("the server stops"), "{stopped}");
    assert_eq!(std::fs::read_dir(&folder).unwrap().count(), 0);
    std::fs::remove_dir_all(folder).unwrap();
}

/// What the venue says of an account's position, on the socket and by REST.
fn held(account: &str) -> Value {
    match account {
        "1" => json!({"market_id": 1, "symbol": "BTC", "sign": -1, "position": "3.00",
            "avg_entry_price": "49000.0", "liquidation_price": "61000.5",
            "initial_margin_fraction": "20.00", "margin_mode": 0}),
        "2" => json!({"market_id": 1, "symbol": "BTC", "sign": 1, "position": "7.00",
            "avg_entry_price": "48000.0", "liquidation_price": "0",
            "initial_margin_fraction": "10.00", "margin_mode": 1}),
        _ => json!({"market_id": 1, "symbol": "BTC", "sign": 1, "position": "0.00"}),
    }
}

/// Plays the socket: every subscription is answered, and trade 1,151 comes
/// after 1,000, so that 150 trades are missing.
async fn play(mut socket: WebSocket, today: i64) {
    let trade = |id: i64, seller: i64, buyer: i64, size: &str, before: (&str, &str)| {
        json!({
            "trade_id": id, "type": "trade", "market_id": 1, "market_kind": "perps",
            "size": size, "ask_account_id": seller, "bid_account_id": buyer, "is_maker_ask": true,
            "timestamp": today * DAY + id, "maker_position_size_before": before.0,
            "taker_position_size_before": before.1,
        })
    };
    while let Some(Ok(WsMessage::Text(text))) = socket.recv().await {
        let asked: Value = serde_json::from_str(&text).unwrap();
        let channel = asked["channel"].as_str().unwrap_or_default();
        let answers = match channel {
            "trade/all" => vec![json!({"type": "subscribed/trade", "channel": "trade:all",
                "trades": [trade(1_000, 98, 99, "0.01", ("0.00", "0.00"))]})],
            "market_stats/all" => {
                let stats = json!({
                    "type": "subscribed/market_stats", "channel": "market_stats:all",
                    "market_stats": {"1": {"symbol": "BTC", "market_id": 1, "mark_price": "50000.0",
                        "open_interest": "1000000.0", "open_interest_usd": "2000000.0"}},
                });
                let _ = socket.send(WsMessage::Text(stats.to_string())).await;
                // Until the census has the mark, no change is worth anything.
                tokio::time::sleep(Duration::from_millis(200)).await;
                vec![json!({"type": "update/trade", "channel": "trade:all",
                    "trades": [trade(1_151, 1, 3, "1.00", ("-2.00", "0.00"))]})]
            }
            channel => {
                let Some(id) = channel.strip_prefix("account_all_positions/") else {
                    continue;
                };
                let positions = json!({"1": held(id)});
                vec![json!({"type": "subscribed/account_all_positions",
                    "channel": format!("account_all_positions:{id}"), "positions": positions})]
            }
        };
        for answer in answers {
            if socket
                .send(WsMessage::Text(answer.to_string()))
                .await
                .is_err()
            {
                return;
            }
        }
    }
}

async fn api(
    State(today): State<i64>,
    axum::extract::Path(path): axum::extract::Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let answer = match path.as_str() {
        "orderBookDetails" => json!({"order_book_details": [
            {"market_id": 1, "supported_size_decimals": 2, "status": "active"}]}),
        "trades" => {
            let from: i64 = query["from"].parse().unwrap();
            let trades = (from + 1..=(from + 100).min(1_151)).map(|id| {
                // 2 buys 4 in the gap.
                let (seller, buyer, size, before) = match id {
                    1_020 => (98, 2, "4.00", "3.00"),
                    1_151 => (1, 3, "1.00", "0.00"),
                    _ => (98, 99, "0.01", "0.00"),
                };
                json!({"trade_id": id, "type": "trade", "market_id": 1, "market_kind": "perps",
                    "size": size, "ask_account_id": seller, "bid_account_id": buyer,
                    "is_maker_ask": true, "timestamp": today * DAY + id,
                    "maker_position_size_before": "0.00", "taker_position_size_before": before})
            });
            json!({"trades": trades.collect::<Vec<_>>()})
        }
        "pnlLeaderboard" => json!({"entries": [{"l1_address": "0xAA1", "pnl": -12.5}]}),
        "account" => {
            let id: i64 = query["value"].parse().unwrap();
            json!({"accounts": [{"index": id, "l1_address": format!("0xAA{id}"), "name": "",
                "total_asset_value": "1500.25", "positions": [held(&query["value"])]}]})
        }
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    axum::Json(answer).into_response()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_routes_show_what_files_socket_and_rest_say_together() {
    // The day whose file is there by now, with any clock.
    let last = day_of(now() - 7 * HOUR) - 1;
    let day = |day: i64, trades: Vec<Trade>| {
        let path = format!("/files/date={}/trades.parquet", date(day));
        (path, parquet(&[trades], false))
    };
    let site = Arc::new(Site {
        files: [
            // 1 is short 2, 2 long 3 and 5 short 1.
            day(
                last,
                vec![
                    trade(600, 1, 2, 200, (0, 100)),
                    trade(999, 5, 6, 100, (0, 0)),
                ],
            ),
            day(
                last - 1,
                vec![trade(1, 6, 5, 900, (0, 0)), trade(599, 1, 7, 5, (5, 0))],
            ),
        ]
        .into(),
        ..Site::default()
    });
    let today = last + 1;
    let socket = move |upgrade: WebSocketUpgrade| async move {
        upgrade.on_upgrade(move |socket| play(socket, today))
    };
    let app = Router::new()
        .route("/api/v1/:path", get(api).with_state(today))
        .route("/stream", get(socket))
        .fallback(serve)
        .with_state(site.clone());
    let address = listen(app).await;
    let folder = folder("lighter-census");
    let start = || async {
        let lighter = Lighter::new(LighterConfig {
            seed_days: day_of(now()) - today + 2,
            ..quick(&address, folder.clone())
        });
        let config = CensusConfig {
            path: Some(folder.join("state.json")),
            read: None,
        };
        let budget = crate::hyperliquid::budget::Budget::new(Default::default());
        Census::start(config, vec![Arc::new(lighter.unwrap())], budget).await
    };
    let ask = |routes: &str, path: &str| {
        let answer = reqwest::get(format!("http://{routes}{path}"));
        async { answer.await.unwrap().json::<Value>().await.unwrap() }
    };
    const PATH: &str = "/v1/census/lighterxyz/positions?market=1";

    let census = start().await;
    let routes = listen(crate::census::router(census.clone())).await;
    let wait = async {
        loop {
            let answer = ask(&routes, PATH).await;
            let rows = answer["positions"].as_array().unwrap();
            let is_there = |id: i64| {
                let row = rows.iter().find(|row| row[2] == id);
                row.is_some_and(|row| row[9] != "notRead" && row[4] == 1_500.25)
            };
            let filled = rows.iter().any(|row| row[2] == 2 && row[6] == 7.0);
            if is_there(1) && is_there(2) && filled && rows[1][5] == -12.5 {
                return answer;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let answer = tokio::time::timeout(Duration::from_secs(20), wait)
        .await
        .unwrap();
    let rows = answer["positions"].as_array().unwrap();
    assert_eq!(
        rows[0].as_array().unwrap()[..12],
        json!(["1", "0xaa2", 2, null, 1500.25, null, 7.0, 48000.0, null, "none", 10.0, "isolated"])
            .as_array()
            .unwrap()[..]
    );
    assert_eq!(
        rows[1].as_array().unwrap()[..12],
        json!([
            "1", "0xaa1", 1, null, 1500.25, -12.5, -3.0, 49000.0, 61000.5, "price", 5.0, "cross"
        ])
        .as_array()
        .unwrap()[..]
    );
    assert_eq!(answer["tracked"], true);
    assert_eq!(answer["coverage"]["mappedShort"], 0.15);
    assert_eq!(answer["coverage"]["mappedLong"], 0.0);

    // REST brings the missed trades.
    let wait = async {
        loop {
            let changes = ask(&routes, "/v1/census/lighterxyz/changes?since=0").await;
            let changes = changes["changes"].as_array().unwrap();
            if let Some(change) = changes.iter().find(|it| it["accountId"] == 2) {
                return change.clone();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let of_two = tokio::time::timeout(Duration::from_secs(20), wait);
    let of_two = of_two.await.unwrap();
    assert_eq!((&of_two["from"], &of_two["to"]), (&json!(3.0), &json!(7.0)));
    assert_eq!(of_two["after"], of_two["before"]);

    // Again, with the days read that were read.
    census.stop().await;
    let files = |site: &Site| {
        let asked = site.asked.lock();
        let files = asked.iter().filter(|it| it.contains("parquet"));
        files.cloned().collect::<Vec<_>>()
    };
    let before = files(&site);
    assert!(
        before.iter().any(|it| it.contains(&date(last - 1))),
        "{before:?}"
    );
    let census = start().await;
    let routes = listen(crate::census::router(census.clone())).await;
    let answer = ask(&routes, PATH).await;
    assert_eq!(answer["positions"][0][6], 7.0, "at once");
    tokio::time::sleep(Duration::from_millis(300)).await;
    let after = files(&site).split_off(before.len());
    assert!(
        after
            .iter()
            .all(|it| !it.contains(&date(last - 1)) && !it.contains(&date(last))),
        "{after:?}"
    );
    census.stop().await;
    std::fs::remove_dir_all(folder).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_broken_file_is_fetched_once_and_the_others_are_read() {
    let last = day_of(now() - 7 * HOUR) - 1;
    let path = |day| format!("/files/date={}/trades.parquet", date(day));
    let good = parquet(&[vec![trade(1, 6, 5, 900, (0, 0))]], false);
    let site = Arc::new(Site {
        files: [
            (path(last), b"no such thing as a Parquet file".to_vec()),
            (path(last - 1), good),
        ]
        .into(),
        ..Site::default()
    });
    let address = listen(Router::new().fallback(serve).with_state(site.clone())).await;
    let folder = folder("lighter-broken");
    let lighter = Lighter::new(LighterConfig {
        seed_days: day_of(now()) - last + 1,
        ..quick(&address, folder.clone())
    })
    .unwrap();
    {
        let mut book = lighter.book.lock();
        book.list(&[(BTC, 2, true)]);
        book.live(&[other(1_000, (last + 1) * DAY + 5)]);
    }
    let (sender, stop) = tokio::sync::watch::channel(false);
    let asked = |day| {
        let asked = site.asked.lock();
        asked.iter().filter(|it| **it == path(day)).count()
    };
    let end = async {
        while lighter.book.lock().is_seeding() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Many turns more.
        tokio::time::sleep(Duration::from_millis(300)).await;
        sender.send_replace(true);
    };
    let both = async { tokio::join!(lighter.read_files(Stop(stop)), end) };
    tokio::time::timeout(Duration::from_secs(10), both)
        .await
        .unwrap();
    assert_eq!(asked(last), 1);
    assert!(asked(last - 1) >= 1);
    std::fs::remove_dir_all(folder).unwrap();
}

#[tokio::test]
async fn a_memory_that_cannot_be_read_is_kept_in_a_file() {
    let folder = folder("lighter-memory");
    let path = folder.join("state.json");
    let start = || async {
        let lighter = Lighter::new(quick("127.0.0.1:1", folder.clone())).unwrap();
        let config = CensusConfig {
            path: Some(path.clone()),
            read: None,
        };
        let budget = crate::hyperliquid::budget::Budget::new(Default::default());
        Census::start(config, vec![Arc::new(lighter)], budget).await
    };
    start().await.stop().await;
    let mut state: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let memory = &mut state["venues"]["lighterxyz"]["memory"];
    memory["known"] = json!("of another version");
    let memory = memory.clone();
    std::fs::write(&path, state.to_string()).unwrap();

    // The save at the end replaces it in the census's own file.
    start().await.stop().await;
    let files = std::fs::read_dir(&folder).unwrap();
    let names = files.map(|file| file.unwrap().path());
    let kept: Vec<_> = names.filter(|name| *name != path).collect();
    assert_eq!(kept.len(), 1, "{kept:?}");
    let name = kept[0].file_name().unwrap().to_str().unwrap();
    assert!(name.starts_with("state.json.lighterxyz.unreadable-"));
    let saved: Value = serde_json::from_slice(&std::fs::read(&kept[0]).unwrap()).unwrap();
    assert_eq!(saved, memory);
    start().await.stop().await;
    assert_eq!(std::fs::read_dir(&folder).unwrap().count(), 2, "once");
    std::fs::remove_dir_all(folder).unwrap();
}
