//! The weekly reports as they were filed on 2026-12-21, and the ways they were
//! written in the year before.

use super::{filings::*, *};

const STRATEGY: &str = include_str!("../../../../tests/fixtures/series/sec_mstr.htm");
const BITMINE: &str = include_str!("../../../../tests/fixtures/series/sec_bmnr.htm");

fn day(date: &str) -> NaiveDate {
    date.parse().unwrap()
}

/// The row of the file for `date`.
fn known(company: &str, date: &str) -> State {
    let mut states = from_file(FILE, company).into_iter();
    states.find(|state| state.date == day(date)).unwrap()
}

impl State {
    fn on(self, date: &str) -> Self {
        Self {
            date: day(date),
            ..self
        }
    }
}

fn state(report: Report) -> State {
    match report {
        Report::State(state) => state,
        other => panic!("{other:?}"),
    }
}

#[test]
fn strategy_reports_shares_as_changes() {
    let read = state(strategy(&text(STRATEGY), &known("mstr", "2026-12-13")));
    let now = known("mstr", "2026-12-20");
    assert_eq!(read.date, now.date);
    assert_eq!(read.btc, Some(855_000.0));
    // 10,933,462 sold, and 3,530,104 of preferred stock bought back.
    assert_eq!(read.shares, now.shares);
    assert_eq!(read.cash, Some(4_740.0));
    assert!((read.preferred.unwrap() - 11_375.1).abs() < 0.1);
    // The report has nothing on debt.
    assert_eq!(read.debt, Some(6_713.7));
}

#[test]
fn strategy_has_to_be_read_week_by_week() {
    let text = text(STRATEGY);
    // Known already.
    assert_eq!(strategy(&text, &known("mstr", "2026-12-20")), Report::Other);
    assert!(!state(strategy(&text, &known("mstr", "2026-12-13"))).lacks_changes);
    // The sales of the week between are missing. What is held is not.
    let last = known("mstr", "2026-12-06");
    let gap = state(strategy(&text, &last));
    assert!(gap.lacks_changes);
    assert_eq!(gap.btc, Some(855_000.0));
    assert_eq!(gap.shares, last.shares.map(|shares| shares + 10_933_462.0));
    // One that begins in a week that is counted would count it twice.
    let twice = strategy(&text, &known("mstr", "2026-12-13").on("2026-12-16"));
    assert!(matches!(twice, Report::Unreadable(_)), "{twice:?}");
}

#[test]
fn strategy_says_a_quiet_week_in_words() {
    let quiet = "ATM and BTC Update On October 26, 2026, Strategy announced that, during the \
        period from October 19, 2026 to October 25, 2026, Strategy did not sell any shares under \
        its at-the-market offering program and did not purchase or sell any bitcoin. As of October \
        25, 2026, Strategy holds approximately 848,517 bitcoin that were acquired at an aggregate \
        purchase price of $64.02 billion. | During Period October 19, 2026 to October 25, 2026 | \
        Security | Shares Repurchased | Aggregate Purchase Price (in millions) | STRC Stock (1) | \
        2,068,459 | $ | 204.9 | MSTR Stock (2) | - | $ | - | (1) Some notes. As of October 25, \
        2026, the balances of the USD Reserve and USD Cash were $4.83 billion and $242.4 million, \
        respectively.";
    let last = known("mstr", "2026-10-18");
    let read = state(strategy(quiet, &last));
    assert_eq!((read.btc, read.shares), (Some(848_517.0), last.shares));
    assert_eq!(read.cash, Some(4_830.0 + 242.4));
    assert!((read.preferred.unwrap() - last.preferred.unwrap() + 206.8459).abs() < 1e-6);

    // Neither a table nor these words: something is new.
    let silent = quiet.replace("did not sell any shares", "sold a few shares");
    assert!(matches!(strategy(&silent, &last), Report::Unreadable(_)));
    // Nor is another report of the same item an update.
    assert_eq!(
        strategy("Repurchases of Convertible Notes", &last),
        Report::Other
    );
}

#[test]
fn a_report_across_a_quarter_has_two_tables() {
    let table = |from: &str, to: &str, sold: &str, held: &str| {
        format!(
            "| During Period {from} to {to} | Shares Sold | STRC Stock | - | $ | - | MSTR Stock | \
             {sold} | $ | - | $ 15.7 (4) | BTC Update | During Period {from} to {to} | \
             BTC Acquired (1) | - | $- | $- | Aggregate BTC Holdings | Average Purchase Price (2) | \
             {held} | $63.95 | $75,436.6 | (1) $15.7 million of it "
        )
    };
    let text = table("September 28, 2026", "September 30, 2026", "-", "847,666")
        + &table("October 1, 2026", "October 4, 2026", "92,894", "848,000")
        + "the balances of the USD Reserve and USD Cash were $4.88 billion and $833.4 million";
    let last = known("mstr", "2026-09-27");
    let read = state(strategy(&text, &last));
    assert_eq!((read.date, read.btc), (day("2026-10-04"), Some(848_000.0)));
    assert_eq!(read.shares, last.shares.map(|shares| shares + 92_894.0));
}

#[test]
fn bitmine_reports_what_it_holds() {
    let read = state(bitmine(&text(BITMINE), &known("bmnr", "2026-12-14")));
    let now = known("bmnr", "2026-12-20");
    assert_eq!(read.date, now.date);
    assert_eq!((read.eth, read.btc), (Some(6_115_953.0), Some(216.0)));
    assert_eq!((read.cash, read.shares), (Some(211.0), now.shares));
    assert_eq!(bitmine(&text(BITMINE), &now), Report::Other);
    // In July one had the date of the week before.
    let wrong = text(BITMINE).replace("6,115,953", "6,120,000");
    assert!(matches!(bitmine(&wrong, &now), Report::Unreadable(_)));
    assert_eq!(bitmine("Chairman's message", &now), Report::Other);
}

#[test]
fn the_file_is_whole() {
    for company in &COMPANIES {
        let states = from_file(FILE, company.id);
        assert!(states.len() > 50);
        assert!(states.windows(2).all(|pair| pair[0].date < pair[1].date));
        for state in &states {
            assert!(
                state.filing.starts_with("https://www.sec.gov/"),
                "{state:?}"
            );
        }
        let last = states.last().unwrap();
        assert!(last.shares.is_some() && last.rest_usd().is_some());
    }
}

#[test]
fn a_ratio_needs_a_value_above_nothing() {
    let state = State {
        date: day("1970-01-01"),
        btc: Some(2.0),
        shares: Some(1e6),
        debt: Some(1.0),
        preferred: Some(0.0),
        cash: Some(0.0),
        ..State::default()
    };
    let day = 86_400_000;
    let prices = Prices {
        btc: HashMap::from([(0, 1e6), (day, 4e5)]),
        ..Prices::default()
    };
    let value = Value {
        states: &[state],
        days: &[0, day],
        prices: &prices,
        stock: &[(0, 3.0), (day, 3.0), (2 * day, 3.0)],
    };
    let nav = value.nav_per_share();
    assert_eq!(nav, [(0, 1.0), (day, -0.2)]);
    assert_eq!(value.price_to(&nav), [(0, 3.0)]);
}
