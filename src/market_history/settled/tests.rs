use rusqlite::Connection;

use super::{
    figures::{means, summary, Settled},
    job::{next, Entry, Step},
    write_own, write_samples, Fill, Sample, SCHEMA,
};
use crate::recorder::{store::transact, DAY, HOUR, MINUTE};

/// A full day.
const T: i64 = 20_814 * DAY;

fn own(time: i64, rate: f64) -> Settled {
    Settled {
        time,
        rate,
        interval: None,
        is_sampled: false,
    }
}

fn sample(time: i64, rate: f64) -> Settled {
    Settled {
        interval: Some(HOUR),
        is_sampled: true,
        ..own(time, rate)
    }
}

/// Every hour until `last`, a few milliseconds late as Hyperliquid is.
fn hourly(last: i64, count: i64, rate: impl Fn(i64) -> f64) -> Vec<Settled> {
    let row = |back: i64| own(last - back * HOUR + (back * 7) % 90, rate(back));
    (0..count).rev().map(row).collect()
}

#[test]
fn a_window_is_its_last_settlements_whatever_their_jitter() {
    // The last 168 hours pay 0.01 each, those before a hundred times as much.
    let rows = hourly(T, 24 * 91, |back| if back < 168 { 0.01 } else { 1.0 });
    let week = summary(&rows, T + MINUTE).unwrap();
    assert_eq!(week.paid[0], Some(1.68));
    assert_eq!(week.paid[1], Some(1.68 + (720 - 168) as f64));
    assert_eq!(week.interval, Some(HOUR));
    assert_eq!(week.first / HOUR, (T - 90 * DAY) / HOUR + 1);
    // 168 of 2,160 are at or below the last.
    assert_eq!(week.percentile, Some(7.8));
    assert!(!week.is_late);
}

#[test]
fn too_little_a_gap_and_a_late_exchange_have_no_sum() {
    let young = summary(&hourly(T, 24 * 7 - 2, |_| 0.01), T).unwrap();
    assert_eq!((young.paid, young.percentile), ([None; 3], None));
    let week = summary(&hourly(T, 24 * 7, |_| 0.01), T).unwrap();
    assert_eq!(week.paid, [Some(1.68), None, None]);

    // Three hours nobody recorded, ten days ago.
    let mut rows: Vec<_> = (0..24 * 20)
        .rev()
        .map(|back| sample(T - back * HOUR, 0.01))
        .collect();
    rows.retain(|row| !(T - 243 * HOUR..T - 240 * HOUR).contains(&row.time));
    let gap = summary(&rows, T).unwrap();
    assert_eq!(gap.paid, [Some(1.68), None, None]);
    assert_eq!(gap.percentile, Some(100.0));

    let late = summary(&rows, T + 4 * HOUR).unwrap();
    assert!(late.is_late);
    assert_eq!((late.paid[0], late.percentile), (None, None));
    assert_eq!(late.last_rate, 0.01);
    assert_eq!(summary(&[], T), None);
    // The hour after recording began.
    let one = summary(&[sample(T, 0.01)], T).unwrap();
    assert_eq!((one.first, one.last, one.paid), (T, T, [None; 3]));
    assert_eq!(one.interval, Some(HOUR));
}

#[test]
fn rates_compare_by_the_year_when_the_interval_changes() {
    // 0.04 every 8 hours, then 0.01 every 2: the same a year.
    let eight = (0..60).map(|n| own(T - 25 * DAY + n * 8 * HOUR, 0.04));
    let two = (1..=60).map(|n| own(T - 5 * DAY - 8 * HOUR + n * 2 * HOUR, 0.01));
    let rows: Vec<_> = eight.chain(two).collect();
    let last = rows.last().unwrap().time;
    let all = summary(&rows, last).unwrap();
    assert_eq!(
        (all.percentile, all.interval),
        (Some(100.0), Some(2 * HOUR))
    );
    let means = means(&rows, last / DAY * DAY - 9 * DAY, DAY, 11);
    assert!(means[..10]
        .iter()
        .all(|mean| (mean.unwrap() - 43.8).abs() < 1e-9));
    assert_eq!(means[10], None);
}

fn table() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db
}

#[test]
fn the_exchanges_own_settlements_take_the_place_of_what_was_seen() {
    let mut db = table();
    let rows = |db: &Connection| -> Vec<(i64, f64, bool)> {
        db.prepare("SELECT time, rate, sampled FROM funding_settled ORDER BY time")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    let seen = |hours: i64| Sample {
        market: 1,
        time: T + hours * HOUR,
        rate: 9.0,
        interval: HOUR,
    };
    let samples = [seen(1), seen(2), seen(3)];
    transact(&mut db, |db| {
        write_samples(db, "hyperliquid", T + 3 * HOUR, &samples)
    })
    .unwrap();
    // The third is not published yet: what was seen of it stays.
    let fill = Fill {
        reached: T - DAY,
        until: T + 3 * HOUR + 1,
        done: true,
    };
    let own = [(T + HOUR + 17, 1.0), (T + 2 * HOUR + 55, 2.0)];
    transact(&mut db, |db| write_own(db, 1, T, &own, fill)).unwrap();
    let expected = vec![
        (T + HOUR + 17, 1.0, false),
        (T + 2 * HOUR + 55, 2.0, false),
        (T + 3 * HOUR, 9.0, true),
    ];
    assert_eq!(rows(&db), expected);
    // Looking again never covers an own one.
    transact(&mut db, |db| {
        write_samples(db, "hyperliquid", T + 3 * HOUR, &samples)
    })
    .unwrap();
    assert_eq!(rows(&db), expected);
}

fn entry(fill: Option<(i64, i64, bool)>, last: Option<i64>) -> Entry {
    Entry {
        id: 1,
        market_id: String::new(),
        native_id: String::new(),
        is_linear: true,
        fill: fill.map(|(reached, until, done)| Fill {
            reached,
            until,
            done,
        }),
        last: last.map(|last| (last, Some(8 * HOUR))),
        failures: 0,
        wait_until: 0,
    }
}

#[test]
fn everybody_gets_the_last_weeks_before_anybody_the_months_before() {
    let page = 20 * DAY;
    let begun = entry(Some((T - page, T, false)), Some(T));
    let go = |entries: &[Entry], now| next(entries, false, false, page, now);
    // In the order they trade.
    let entries = [begun.clone(), entry(None, None), entry(None, None)];
    assert_eq!(go(&entries, T), Ok(Step::Older(1)));
    let entries = [begun.clone(), begun.clone()];
    assert_eq!(go(&entries, T), Ok(Step::Older(0)));
    let further = entry(Some((T - 2 * page, T, false)), Some(T));
    assert_eq!(go(&[further, begun], T), Ok(Step::Older(1)));
}

#[test]
fn a_settlement_is_asked_for_when_it_is_out_and_before_any_past() {
    let page = 20 * DAY;
    let whole = entry(Some((T - 91 * DAY, T + MINUTE, true)), Some(T));
    let due = T + 8 * HOUR + 2 * MINUTE;
    let entries = [entry(None, None), whole.clone()];
    assert_eq!(
        next(&entries, false, false, page, due - 1),
        Ok(Step::Older(0))
    );
    assert_eq!(next(&entries, false, false, page, due), Ok(Step::Newer(1)));
    let waiting = std::slice::from_ref(&whole);
    assert_eq!(next(waiting, false, false, page, due - 1), Err(due));
    // Once a day where every market settles every hour.
    assert_eq!(next(waiting, true, false, page, due), Err(T + MINUTE + DAY));
    // Asked in vain, it is not asked again at once.
    let halted = entry(Some((T - 91 * DAY, due, true)), Some(T));
    assert_eq!(
        next(&[halted], false, false, page, due),
        Err(due + 4 * HOUR)
    );
    // Many at a time are one request, unless too much has passed.
    let many = vec![whole; 20];
    assert_eq!(
        next(&many, false, true, page, due),
        Ok(Step::All(T + MINUTE))
    );
    assert_eq!(
        next(&many, false, true, page, T + 2 * DAY),
        Ok(Step::Newer(0))
    );
}
