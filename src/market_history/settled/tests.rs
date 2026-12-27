use rusqlite::Connection;

use super::{
    drop_guesses,
    figures::{means, summary, Settled},
    interval_at,
    job::{next, Entry, Step},
    stretches, write_own, write_samples, write_stretches, Fill, Sample, Stretch, SCHEMA,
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

    // An hour nobody recorded, ten days ago.
    let mut rows: Vec<_> = (0..24 * 31)
        .rev()
        .map(|back| sample(T - back * HOUR, 0.01))
        .collect();
    assert_eq!(summary(&rows, T).unwrap().paid[1], Some(7.2));
    rows.retain(|row| row.time != T - 240 * HOUR);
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

/// As Binance pays them: a second after the regular settlement.
#[test]
fn a_dividend_is_paid_but_is_no_settlement_of_its_own() {
    const EVERY: i64 = 8 * HOUR;
    let regular = (0..60).rev().map(|back| own(T - back * EVERY + 1, 0.01));
    let mut rows: Vec<_> = regular.collect();
    let before = summary(&rows, T + MINUTE).unwrap();
    rows.push(own(T + 1_002, -3.0));
    let after = summary(&rows, T + MINUTE).unwrap();
    assert_eq!((after.last_rate, after.interval), (0.01, Some(EVERY)));
    assert_eq!(after.percentile, before.percentile);
    assert_eq!(after.percentile, Some(100.0));
    assert_eq!((before.paid[0], after.paid[0]), (Some(0.21), Some(-2.79)));
    // Sixteen hours later it is still paid, and the next interval is whole.
    rows.extend([own(T + EVERY, 0.01), own(T + 2 * EVERY, 0.01)]);
    let later = summary(&rows, T + 2 * EVERY + MINUTE).unwrap();
    assert_eq!((later.interval, later.paid[0]), (Some(EVERY), Some(-2.79)));

    // 0.03 and the dividend for one day; the day before only 0.03.
    let days = means(&rows, T - DAY, DAY, 2);
    assert!((days[0].unwrap() - 0.03 * 365.0).abs() < 1e-9);
    assert!((days[1].unwrap() - (0.03 - 3.0) * 365.0).abs() < 1e-9);

    // The first settlement a market has, with a dividend, covers the window.
    let mut young: Vec<_> = (0..21).map(|n| own(T + n * EVERY, 0.01)).collect();
    young.insert(1, own(T + 1_001, 1.0));
    let young = summary(&young, T + 20 * EVERY + MINUTE).unwrap();
    assert_eq!(young.paid, [Some(1.21), None, None]);
}

#[test]
fn a_mean_weighs_settlements_by_the_time_they_are_for() {
    // Two of 8 hours, then eight of one: a day.
    let mut rows = vec![own(T - 16 * HOUR, 0.0), own(T - 8 * HOUR, 0.0)];
    rows.extend([own(T, 0.08), own(T + 8 * HOUR, 0.08)]);
    rows.extend((9..=16).map(|hour| own(T + hour * HOUR, -1.0)));
    let day = means(&rows, T, DAY, 1)[0].unwrap();
    assert!((day - (0.16 - 8.0) * 365.0).abs() < 1e-9, "{day}");
    // A sample after a hole is for its own hour, not for the hole.
    let samples = [sample(T, 1.0), sample(T + 6 * HOUR, 0.01)];
    let after = means(&samples, T + HOUR, DAY, 1)[0].unwrap();
    assert!((after - 0.01 * 24.0 * 365.0).abs() < 1e-9, "{after}");
}

fn table() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db
}

#[test]
fn an_interval_counts_if_it_was_known_before_the_settlement() {
    let mut db = table();
    let mut say = |at: i64, interval: i64| {
        transact(&mut db, |db| write_stretches(db, at, &[(1, interval)])).unwrap();
        stretches(&db, 1).unwrap()
    };
    let before = say(T - 5 * MINUTE, 8 * HOUR);
    assert_eq!(interval_at(&before, T - HOUR), None, "nobody had asked");
    assert_eq!(interval_at(&before, T), Some(8 * HOUR));
    assert_eq!(interval_at(&before, T + HOUR), None, "too long ago");
    // It changed with the settlement, which was still of the old one.
    let changed = say(T + 3 * MINUTE, HOUR);
    assert_eq!(interval_at(&changed, T), Some(8 * HOUR));
    assert_eq!(interval_at(&changed, T + HOUR), Some(HOUR));
    // Six hours nobody asked: the same after them is the same within.
    assert_eq!(
        interval_at(&say(T + 6 * HOUR, HOUR), T + 4 * HOUR),
        Some(HOUR)
    );
    let other = say(T + 12 * HOUR, 2 * HOUR);
    assert_eq!(interval_at(&other, T + 7 * HOUR), Some(HOUR));
    assert_eq!(interval_at(&other, T + 10 * HOUR), None);
    let last = Stretch {
        first: T + 12 * HOUR,
        last: T + 12 * HOUR,
        interval: 2 * HOUR,
    };
    assert_eq!((other.len(), other[2]), (3, last));
}

#[test]
fn samples_with_a_guessed_interval_are_dropped_once() {
    let mut db = table();
    db.execute_batch("CREATE TABLE meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL)")
        .unwrap();
    let at = |market, hours: i64| Sample {
        market,
        time: T + hours * HOUR,
        rate: 1.0,
        interval: HOUR,
    };
    let left = |db: &Connection| -> Vec<(u32, i64)> {
        db.prepare("SELECT market, time FROM funding_settled ORDER BY market, time")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    // Of market 1 the interval was known before the second. Market 3 is of an
    // exchange that always settles every hour.
    let samples = [at(1, 0), at(1, 1), at(2, 0), at(3, 0)];
    transact(&mut db, |db| {
        write_samples(db, "txflow", T + HOUR, &samples)?;
        write_stretches(db, T + 55 * MINUTE, &[(1, HOUR)])
    })
    .unwrap();
    let dropped = transact(&mut db, |db| drop_guesses(db, &[1, 2])).unwrap();
    assert_eq!((dropped, left(&db)), (2, vec![(1, T + HOUR), (3, T)]));
    transact(&mut db, |db| write_samples(db, "txflow", T, &[at(2, 0)])).unwrap();
    let dropped = transact(&mut db, |db| drop_guesses(db, &[1, 2])).unwrap();
    assert_eq!(dropped, 0);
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
        past_waits_until: 0,
    }
}

/// Five failures do not make a market one without a past.
#[test]
fn a_past_that_failed_is_asked_for_again_a_day_later() {
    let page = 20 * DAY;
    let go = |entry: &Entry, now| next(std::slice::from_ref(entry), false, false, page, now);
    for fill in [None, Some((T - page, T, false))] {
        let mut entry = entry(fill, None);
        let mut now = T;
        for _ in 0..4 {
            assert_eq!(go(&entry, now), Ok(Step::Older(0)));
            entry.failed(now);
            assert_eq!(go(&entry, now), Err(now + HOUR));
            now += HOUR;
        }
        entry.failed(now);
        // What is new does not wait as long, and does not end the wait.
        let new = entry.due(false).unwrap();
        assert!(new < now + DAY);
        assert_eq!(go(&entry, new), Ok(Step::Newer(0)));
        entry.failures = 0;
        entry.fill.as_mut().unwrap().until = now + DAY - HOUR;
        assert_eq!(go(&entry, now + DAY - 1), Err(now + DAY));
        assert_eq!(go(&entry, now + DAY), Ok(Step::Older(0)));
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
