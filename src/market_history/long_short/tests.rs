use std::collections::BTreeMap;

use super::{
    job::{next, window, Series},
    kept::{self, Kind, STEP},
    *,
};
use crate::{
    models::UnifiedMarketType,
    recorder::{Amount, Identity, RecorderConfig, Round, RoundRow, Sides},
};

/// 2026-12-27, 08:00
const T: i64 = 1_798_358_400_000;

#[test]
fn the_series_that_waited_longest_is_next() {
    let known = |until| Series {
        until,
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
        series.get_mut(&key).unwrap().until = Some(T);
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
    let mut until = None;
    let mut windows = Vec::new();
    loop {
        let window = window(until, None, now);
        if window.from == window.until {
            break;
        }
        assert_eq!(until.unwrap_or(window.from), window.from, "no gap");
        assert!(window.until - window.from <= 500 * STEP);
        until = Some(window.until);
        windows.push(window);
    }
    assert_eq!(windows.len(), 18);
    // Its first mark is not 30 days old yet, with an hour to spare.
    assert!(windows[0].from + STEP >= now - 30 * DAY + HOUR);
    assert_eq!(until, Some(T));
    // A market is not asked for the time before it was listed, and one that
    // was not asked for longer than Binance keeps has a hole.
    assert_eq!(window(None, Some(T - DAY), now).from, T - DAY);
    let late = window(Some(T - 40 * DAY), None, now);
    assert_eq!(late.from, windows[0].from);
}

#[tokio::test]
async fn kept_shares_are_read_back_by_the_last_of_each_bucket() {
    const ID: &str = r#"["binance","perp",null,null,"BTCUSDT"]"#;
    let folder = std::env::temp_dir().join(format!("ferris-ratios-{}", std::process::id()));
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
    let span = |step| Span {
        from: T - 2 * DAY,
        until: T + DAY,
        step,
    };
    // Before the job ran for the first time there is no table.
    let none = kept::read(&recorder, ID, Kind::Accounts, span(HOUR)).await;
    assert!(none.unwrap().is_empty());

    let store = recorder.store(true).unwrap();
    store.create(kept::SCHEMA).await.unwrap();
    let id = recorder.market(ID).unwrap().id;
    let midnight = T - 8 * HOUR;
    let pages = [
        vec![(midnight - STEP, 58.96), (midnight, 0.0)],
        vec![(midnight + STEP, 100.0), (midnight + HOUR, 61.73)],
    ];
    for page in pages {
        store
            .write(move |db| kept::write(db, id, Kind::Accounts, &page, T))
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
    assert_eq!(filled, [(id, Kind::Accounts as u8, T)]);
    recorder.stop().await;
    std::fs::remove_dir_all(&folder).unwrap();
}
