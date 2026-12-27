use std::collections::HashSet;

use super::{
    file::Traded,
    job::{is_quiet, newest_day},
    known,
    read::{add_up, AppDay, AppRow, AppsResponse, ReadDay},
    KnownApp,
};
use crate::recorder::{DAY, HOUR};

/// 2026-12-24.
const DAY_READ: i64 = 20_811;

#[test]
fn an_address_belongs_to_one_app_and_an_id_to_one_name() {
    let addresses: Vec<&String> = known().iter().flat_map(|app| &app.addresses).collect();
    assert_eq!(
        addresses.iter().collect::<HashSet<_>>().len(),
        addresses.len()
    );
    // The files' names are in lower case, and any other spelling is a 403.
    let is_address = |text: &str| {
        let digits = text.strip_prefix("0x").unwrap_or_default();
        digits.len() == 40
            && digits
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    };
    assert!(addresses.iter().all(|address| is_address(address)));
    let ids: HashSet<&String> = known().iter().map(|app| &app.id).collect();
    assert_eq!(ids.len(), known().len());
    // They are part of a series' id.
    let is_id = |id: &str| {
        id.bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'z' | b'-'))
    };
    assert!(ids.iter().all(|id| is_id(id)));
}

#[test]
fn a_file_is_read_by_its_columns_and_every_row_counts() {
    let mut traded = Traded::default();
    // Two fills of one second look the same, and are two.
    let csv = "time,user,coin,side,px,sz,crossed,special_trade_type,tif,is_trigger,\
               counterparty,closed_pnl,twap_id,builder_fee\n\
               2026-12-24T00:00:00Z,0xa,ETH,Ask,1500,2,false,Na,Gtc,false,0xb,0,0,0.3\n\
               2026-12-24T00:00:00Z,0xa,ETH,Ask,1500,2,false,Na,Gtc,false,0xb,0,0,0.3\n\
               2026-12-24T00:00:01Z,0xc,xyz:GOLD,Bid,3600.5,1,true,Na,,false,0xb,0,0,0\n";
    traded.add(csv.as_bytes()).unwrap();
    assert_eq!((traded.volume, traded.builder_volume), (9600.5, 3600.5));
    assert_eq!((traded.fees, traded.wallets()), (0.6, 2));
    // A second address of the app: its wallets are not counted twice.
    let other = "builder_fee,user,coin,px,sz\n0.1,0xa,BTC,50000,0.01\n";
    traded.add(other.as_bytes()).unwrap();
    assert_eq!((traded.volume, traded.wallets()), (10_100.5, 2));

    for broken in [
        "",
        "user,coin,px,sz\n",
        "user,coin,px,sz,builder_fee\n0xa,BTC,1\n",
    ] {
        assert!(traded.add(broken.as_bytes()).is_err(), "{broken:?}");
    }
}

#[test]
fn files_are_expected_at_eight_on_the_second_day() {
    let eight = (DAY_READ + 2) * DAY + 8 * HOUR;
    assert_eq!(newest_day(eight), DAY_READ);
    assert_eq!(newest_day(eight - 1), DAY_READ - 1);

    // A small app without a file had no trades. A large one is asked for again
    // until the next day's files are out.
    assert!(is_quiet(9e5, DAY_READ, eight));
    assert!(!is_quiet(2e6, DAY_READ, eight));
    assert!(is_quiet(2e6, DAY_READ, eight + DAY));
}

fn apps() -> Vec<KnownApp> {
    let app = |id: &str| KnownApp {
        id: id.into(),
        name: id.to_uppercase(),
        url: None,
        addresses: vec![id.into()],
    };
    ["small", "large", "new", "idle"].map(app).to_vec()
}

fn day(ago: i64, exchange_volume: Option<f64>) -> ReadDay {
    ReadDay {
        day: DAY_READ - ago,
        exchange_volume,
        read_at: 1_000 - ago,
    }
}

fn row(app: &str, ago: i64, volume: f64) -> AppDay {
    AppDay {
        day: DAY_READ - ago,
        app: app.into(),
        volume,
        builder_volume: volume / 4.0,
        fees: volume / 1_000.0,
        wallets: 10.0 + ago as f64,
    }
}

fn of<'a>(reply: &'a AppsResponse, id: &str) -> &'a AppRow<'a> {
    let row = reply.apps.iter().find(|app| app.id == id);
    row.unwrap_or_else(|| panic!("no {id}"))
}

#[test]
fn a_period_is_added_up_and_held_against_the_one_before() {
    let apps = apps();
    let days: Vec<_> = (0..14).map(|ago| day(ago, Some(1_000.0))).collect();
    let mut rows = Vec::new();
    for ago in 0..14 {
        rows.push(row("small", ago, 10.0));
        rows.push(row("large", ago, if ago < 7 { 100.0 } else { 50.0 }));
        rows.push(row("idle", ago, 0.0));
    }
    // Known to Ferris since three days.
    rows.extend((0..3).map(|ago| row("new", ago, 500.0)));
    let now = (DAY_READ + 1) * DAY + 3 * DAY;

    let week = add_up(&apps, &days, &rows, 7, now);
    let ids: Vec<_> = week.apps.iter().map(|app| app.id).collect();
    // What nobody trades through is left out, what is not known comes last.
    assert_eq!(ids, ["large", "small", "new"]);
    assert_eq!(week.from, Some((DAY_READ - 6) * DAY));
    assert_eq!(week.to, Some((DAY_READ + 1) * DAY));
    assert_eq!((week.days_stored, week.fetched_at), (14, Some(1_000)));
    assert_eq!(week.exchange_volume_usd, Some(7_000.0));
    assert!(!week.stale);
    let large = of(&week, "large");
    assert_eq!(
        (large.volume_usd, large.previous_volume_usd),
        (Some(700.0), Some(350.0))
    );
    // A fill is one side of a trade.
    assert_eq!(large.share_percent, Some(5.0));
    assert!((large.fees_usd.unwrap() - 0.7).abs() < 1e-9);
    assert!((large.fee_bps.unwrap() - 10.0).abs() < 1e-9);
    assert_eq!(large.wallets_per_day, Some(13.0));
    assert_eq!(large.builder_dex_volume_usd, Some(175.0));
    // Three of seven days are no week.
    let new = of(&week, "new");
    assert_eq!(
        (new.volume_usd, new.share_percent, new.wallets_per_day),
        (None, None, None)
    );

    let one = add_up(&apps, &days, &rows, 1, now + 1);
    assert_eq!(one.apps[0].id, "new");
    assert_eq!((one.from, one.stale), (Some(DAY_READ * DAY), true));
}

#[test]
fn a_period_that_is_not_all_there_has_no_share_and_no_comparison() {
    let apps = apps();
    // The volume of the exchange is missing for one day.
    let days = [day(0, Some(1_000.0)), day(1, None), day(2, Some(1_000.0))];
    let rows: Vec<_> = (0..3).map(|ago| row("large", ago, 100.0)).collect();
    let now = (DAY_READ + 2) * DAY;

    let week = add_up(&apps, &days, &rows, 7, now);
    assert_eq!(
        (week.days_stored, week.from),
        (3, Some((DAY_READ - 2) * DAY))
    );
    let large = of(&week, "large");
    assert_eq!(
        (large.volume_usd, large.wallets_per_day),
        (Some(300.0), Some(11.0))
    );
    assert_eq!(
        (large.share_percent, large.previous_volume_usd),
        (None, None)
    );

    // One day has its share, and the day before to compare with.
    let one = add_up(&apps, &days, &rows, 1, now);
    let large = of(&one, "large");
    assert_eq!(
        (large.share_percent, large.previous_volume_usd),
        (Some(5.0), Some(100.0))
    );

    let none = add_up(&apps, &[], &[], 7, now);
    assert_eq!((none.fetched_at, none.from, none.to), (None, None, None));
    assert!(none.apps.is_empty() && !none.stale);
}
