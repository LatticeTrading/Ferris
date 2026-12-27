use std::collections::BTreeMap;

use super::{
    job::{next, plan, unchecked, Series},
    kept::{self, Kind, Progress, STEP},
    *,
};
use crate::{
    models::UnifiedMarketType,
    recorder::{Amount, Identity, RecorderConfig, Round, RoundRow, Sides},
};

/// 2026-12-27, 08:00
const T: i64 = 1_798_358_400_000;

/// Of a series without a hole.
fn progress(until: i64) -> Progress {
    Progress {
        until,
        asked: until,
        checked: until,
    }
}

#[test]
fn the_series_that_waited_longest_is_next() {
    let known = |until: Option<i64>| Series {
        progress: until.map(progress),
        ..Series::default()
    };
    let mut series = BTreeMap::from([
        ((1, Kind::Accounts), known(Some(T - 20 * DAY))),
        ((1, Kind::TopAccounts), known(None)),
        ((2, Kind::Accounts), known(Some(T - 28 * DAY))),
        ((3, Kind::Accounts), known(Some(T - HOUR))),
    ]);
    let mut order = Vec::new();
    while let Ok(key) = next(&series, T) {
        order.push(key);
        series.get_mut(&key).unwrap().progress = Some(progress(T));
    }
    assert_eq!(
        order,
        [
            (1, Kind::TopAccounts),
            (2, Kind::Accounts),
            (1, Kind::Accounts)
        ]
    );
    // Once a day each.
    assert_eq!(next(&series, T), Err(T - HOUR + DAY));
    assert_eq!(next(&series, T - HOUR + DAY), Ok((3, Kind::Accounts)));
    // One that failed waits for its time.
    series.get_mut(&(3, Kind::Accounts)).unwrap().not_before = T + 2 * DAY;
    assert_eq!(next(&series, T - HOUR + DAY), Err(T + DAY));
}

#[test]
fn a_series_goes_from_what_binance_still_has_up_to_the_last_mark_that_is_out() {
    let now = T + 7 * MINUTE;
    let mut known: Option<Progress> = None;
    let mut windows = Vec::new();
    loop {
        let (window, progress) = plan(known, None, None, now);
        assert!(
            known.is_none_or(|known| window.from <= known.until),
            "no gap"
        );
        assert!(window.until - window.from <= 500 * STEP);
        // Nothing is asked for twice right after the first time.
        assert_eq!(unchecked(progress, now), None);
        assert_eq!(progress.checked, windows.first().unwrap_or(&window).from);
        let is_done = known.is_some_and(|known| known.until == progress.until);
        known = Some(progress);
        if is_done {
            break;
        }
        windows.push(window);
    }
    assert_eq!(windows.len(), 18);
    // Its first mark is not 30 days old yet, with an hour to spare.
    assert!(windows[0].from + STEP >= now - 30 * DAY + HOUR);
    assert_eq!(known.unwrap().until, T);
    // A market is not asked for the time before it was listed, and one that
    // was not asked for longer than Binance keeps has a hole.
    assert_eq!(plan(None, None, Some(T - DAY), now).0.from, T - DAY);
    let late = plan(Some(progress(T - 40 * DAY)), None, None, now);
    assert_eq!(late.0.from, windows[0].from);
}

const ID: &str = r#"["binance","perp",null,null,"BTCUSDT"]"#;

/// A recorder that knows one market.
async fn recording(name: &str) -> (Recorder, std::path::PathBuf) {
    let name = format!("ferris-ratios-{}-{name}", std::process::id());
    let folder = std::env::temp_dir().join(name);
    let _ = std::fs::remove_dir_all(&folder);
    let recorder = Recorder::start(RecorderConfig {
        path: Some(folder.clone()),
        ..RecorderConfig::default()
    })
    .await;
    let received_at = crate::proxy_cache::now_ms() as i64;
    let round = Round {
        slot: received_at / MINUTE * MINUTE,
        exchange: "binance".into(),
        rows: vec![RoundRow {
            identity: Identity {
                market_id: ID.into(),
                exchange: "binance".into(),
                native_id: "BTCUSDT".into(),
                symbol: "BTC/USDT".into(),
                market_type: UnifiedMarketType::Perp,
                base: "BTC".into(),
                quote: "USDT".into(),
                settle: Some("USDT".into()),
                asset_class: None,
            },
            oi_sides: Sides::One,
            open_interest: Some(Amount {
                coins: Some(1.0),
                dollars: None,
                received_at,
            }),
            mark: None,
            index: None,
            funding: None,
            volume: None,
        }],
    };
    recorder.record(round).await.unwrap();
    (recorder, folder)
}

#[tokio::test]
async fn kept_shares_are_read_back_by_the_last_of_each_bucket() {
    let (recorder, folder) = recording("read").await;
    let span = |step| Span {
        from: T - 2 * DAY,
        until: T + DAY,
        step,
    };
    // Before the job ran for the first time there is no table.
    let none = kept::read(&recorder, ID, Kind::Accounts, span(HOUR)).await;
    assert!(none.unwrap().is_empty());

    let store = recorder.store(true).unwrap();
    kept::create(&store).await.unwrap();
    let id = recorder.market(ID).unwrap().id;
    let midnight = T - 8 * HOUR;
    let pages = [
        vec![(midnight - STEP, 58.96), (midnight, 0.0)],
        vec![(midnight + STEP, 100.0), (midnight + HOUR, 61.73)],
    ];
    for page in pages {
        store
            .write(move |db| kept::write(db, id, Kind::Accounts, &page, progress(T), T))
            .await
            .unwrap();
    }
    let fine = kept::read(&recorder, ID, Kind::Accounts, span(STEP)).await;
    let fine: Vec<_> = fine.unwrap().into_iter().collect();
    assert_eq!(
        fine,
        [
            (midnight - STEP, 58.96),
            (midnight, 0.0),
            (midnight + STEP, 100.0),
            (midnight + HOUR, 61.73)
        ]
    );
    let hours = kept::read(&recorder, ID, Kind::Accounts, span(HOUR)).await;
    let hours: Vec<_> = hours.unwrap().into_iter().collect();
    assert_eq!(
        hours,
        [
            (midnight - HOUR, 58.96),
            (midnight, 100.0),
            (midnight + HOUR, 61.73)
        ]
    );
    let oldest = |kind| kept::oldest(&recorder, ID, kind);
    assert_eq!(oldest(Kind::Accounts).await.unwrap(), Some(midnight - STEP));
    assert_eq!(oldest(Kind::TopPositions).await.unwrap(), None);
    let filled = store.read(kept::filled).await.unwrap();
    assert_eq!(filled, [(id, Kind::Accounts as u8, progress(T))]);
    recorder.stop().await;
    std::fs::remove_dir_all(&folder).unwrap();
}

/// An exchange whose first answers lack an hour that it has a day later, and
/// one that never has another.
#[tokio::test]
async fn what_an_answer_lacks_is_asked_for_once_more_a_day_later() {
    let (recorder, folder) = recording("holes").await;
    let store = recorder.store(true).unwrap();
    kept::create(&store).await.unwrap();
    let id = recorder.market(ID).unwrap().id;
    let kind = Kind::Accounts;
    let listed = T - 4 * DAY;
    let late = T - 3 * DAY..T - 3 * DAY + HOUR;
    let never = T - DAY..T - DAY + HOUR;

    let mut series = BTreeMap::from([((id, kind), Series::default())]);
    // When each hole was asked for.
    let mut asked = (Vec::new(), Vec::new());
    let mut windows = Vec::new();
    let mut now = T;
    while now < T + 5 * DAY {
        if let Err(due) = next(&series, now) {
            now = due;
            continue;
        }
        let one = series.get_mut(&(id, kind)).unwrap();
        let hole = match one.progress.and_then(|known| unchecked(known, now)) {
            Some((from, until)) => store
                .read(move |db| kept::hole(db, id, kind, from, until))
                .await
                .unwrap(),
            None => None,
        };
        let (window, progress) = plan(one.progress, hole, Some(listed), now);
        let buckets = window.from..window.until;
        if buckets.contains(&late.start) {
            asked.0.push(now);
        }
        if buckets.contains(&never.start) {
            asked.1.push(now);
        }
        let has = |time: &i64| !never.contains(time) && (now >= T + HOUR || !late.contains(time));
        let page: Vec<_> = buckets
            .step_by(STEP as usize)
            .filter(has)
            .map(|time| (time, 50.0))
            .collect();
        store
            .write(move |db| kept::write(db, id, kind, &page, progress, now))
            .await
            .unwrap();
        one.progress = Some(progress);
        windows.push(window);
        now += MINUTE;
    }
    // Four days are three answers; after that one a day, and once more for
    // each of the holes, which are further apart than an answer is long.
    assert_eq!(windows.len(), 3 + 2 + 4, "{windows:?}");
    assert_eq!(asked.0.len(), 2);
    assert_eq!(asked.1.len(), 2);
    assert!(asked.0[1] - asked.0[0] >= DAY - HOUR);
    assert!(asked.1[1] - asked.1[0] >= DAY - HOUR);
    // The daily ones overlap.
    let last = windows.len() - 1;
    assert_eq!(windows[last].from, windows[last - 1].until - 3 * HOUR);

    let until = series[&(id, kind)].progress.unwrap().until;
    let holes = store.read(move |db| {
        let first = kept::hole(db, id, kind, listed, until)?;
        let after = kept::hole(db, id, kind, never.end, until)?;
        Ok((first, after))
    });
    assert_eq!(holes.await.unwrap(), (Some(T - DAY), None));
    recorder.stop().await;
    std::fs::remove_dir_all(&folder).unwrap();
}
