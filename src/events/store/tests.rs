use std::time::Duration;

use super::*;
use crate::events::record::Kind;

const NOW: u64 = 1_798_345_000_000;

fn source(reach: Reach) -> Source {
    Source {
        id: "bls",
        part: "",
        name: "BLS",
        url: "https://www.bls.gov",
        every: Duration::from_secs(60),
        reach,
    }
}

fn record(id: &str, at: u64) -> Record {
    Record {
        at: Some(at),
        ..Record::new(id.into(), "bls", Kind::Release, id.into())
    }
}

fn ids(board: &Board) -> Vec<&str> {
    let mut ids: Vec<_> = board.events().map(|event| &*event.record.id).collect();
    ids.sort_unstable();
    ids
}

#[test]
fn only_what_came_after_the_first_read_is_new() {
    let mut board = Board::default();
    let calendar = source(Reach::Calendar);
    let known = record("a", NOW + 100 * DAY);
    board.take(calendar, Ok(vec![known.clone()]), NOW);
    assert_eq!(board.events["a"].seen_at, None);

    let moved = Record {
        at: Some(NOW + 101 * DAY),
        ..known
    };
    let next = vec![moved, record("b", NOW + 130 * DAY)];
    let changes = board.take(calendar, Ok(next.clone()), NOW + 5);
    assert_eq!((changes.put.len(), changes.first), (2, None));
    let [a, b] = ["a", "b"].map(|id| &board.events[id]);
    assert_eq!((a.seen_at, a.updated_at), (None, Some(NOW + 5)));
    assert_eq!((b.seen_at, b.updated_at), (Some(NOW + 5), None));
    assert!(board.take(calendar, Ok(next), NOW + 6).is_empty());
}

#[test]
fn a_change_handed_in_is_new_even_the_first_time() {
    let mut board = Board::default();
    board.take(source(Reach::Changes), Ok(vec![record("a", NOW)]), NOW);
    assert_eq!(board.events["a"].seen_at, Some(NOW));
}

#[test]
fn a_date_that_left_the_calendar_goes_and_a_past_one_stays() {
    let mut board = Board::default();
    let calendar = source(Reach::Calendar);
    let all = ["past", "off", "on"].map(|id| {
        let days = if id == "past" { 0 } else { 60 };
        record(id, NOW - DAY + days * DAY)
    });
    board.take(calendar, Ok(all.to_vec()), NOW);
    let on = vec![all[2].clone()];
    // Nothing is known of a read that failed.
    let failed = Err(SourceError::Data("half a page".into()));
    assert!(board.take(calendar, failed, NOW).is_empty());
    assert_eq!(ids(&board), ["off", "on", "past"]);
    let row = &board.sources()[0];
    assert_eq!((row.stale, row.fetched_at), (true, Some(NOW)));
    assert_eq!(row.covers_from, Some(NOW - DAY));
    assert_eq!(row.covers_until, Some(NOW + 59 * DAY));

    let changes = board.take(calendar, Ok(on), NOW);
    assert_eq!(changes.removed, ["off"]);
    assert_eq!(ids(&board), ["on", "past"]);
    assert!(!board.sources()[0].stale);

    // A feed is never complete.
    let mut board = Board::default();
    board.take(source(Reach::Past), Ok(all.to_vec()), NOW);
    board.take(source(Reach::Past), Ok(Vec::new()), NOW);
    assert_eq!(ids(&board).len(), 3);
    assert_eq!(board.sources()[0].covers_until, None);
}

#[test]
fn a_figure_stays_as_it_was_published() {
    let mut board = Board::default();
    board.take(
        source(Reach::Calendar),
        Ok(vec![record("old", NOW - 40 * DAY), record("new", NOW)]),
        NOW - DAY,
    );
    let figure = |actual, previous| {
        vec![Figure {
            name: "CPI".into(),
            unit: "percent".into(),
            actual,
            previous,
            revised: false,
        }]
    };
    let both = |actual: Option<f64>| {
        vec![
            ("old".to_string(), figure(Some(0.4), Some(0.3))),
            ("new".to_string(), figure(actual, Some(0.4))),
            ("nobody's".to_string(), figure(None, None)),
        ]
    };
    let values = |board: &Board, id: &str| board.events[id].values.clone().unwrap().remove(0);
    board.fill(both(None), NOW - DAY);
    // Read long after it came out: maybe not what was published.
    assert!(values(&board, "old").revised);
    assert_eq!(board.events["old"].updated_at, None);
    assert_eq!(values(&board, "new"), figure(None, Some(0.4)).remove(0));

    board.fill(both(Some(0.2)), NOW + 60_000);
    assert_eq!(
        values(&board, "new"),
        figure(Some(0.2), Some(0.4)).remove(0)
    );
    assert_eq!(board.events["new"].updated_at, Some(NOW + 60_000));

    board.fill(both(Some(0.1)), NOW + 30 * DAY);
    let new = values(&board, "new");
    assert_eq!((new.actual, new.revised), (Some(0.2), true));
    // Another read of the calendar takes no figure away.
    let again = Record {
        tentative: true,
        ..record("new", NOW)
    };
    board.take(source(Reach::Calendar), Ok(vec![again]), NOW);
    assert_eq!(values(&board, "new"), new);
}
