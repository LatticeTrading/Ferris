use super::*;

fn side(levels: &[(f64, f64)]) -> Vec<Level> {
    levels
        .iter()
        .map(|(price, size)| {
            let row = Value::from(vec![Value::from(*price), Value::from(*size)]);
            Level::new(&price.to_string(), &size.to_string(), row).unwrap()
        })
        .collect()
}

fn book(time: i64, bids: &[(f64, f64)], asks: &[(f64, f64)]) -> DiffBook {
    DiffBook::new(time, [side(bids), side(asks)]).unwrap()
}

fn shown(book: &DiffBook) -> serde_json::Value {
    book.rows().to_json()
}

#[test]
fn a_diff_removes_by_position_then_replaces_and_adds_on_both_sides() {
    let mut book = book(
        1,
        &[(99.0, 1.0), (98.0, 2.0), (97.0, 3.0)],
        &[(101.0, 1.0), (102.0, 2.0), (103.0, 3.0)],
    );
    // Position 2 means the level that was third before position 0 went.
    let changed = book.apply(
        2,
        [side(&[(98.0, 9.0), (99.5, 4.0)]), side(&[(102.5, 5.0)])],
        [vec![2, 0], vec![0]],
    );
    assert_eq!(changed, Ok(true));
    assert_eq!(book.time(), 2);
    assert_eq!(
        shown(&book),
        serde_json::json!([
            [[99.5, 4.0], [98.0, 9.0]],
            [[102.0, 2.0], [102.5, 5.0], [103.0, 3.0]]
        ])
    );
}

#[test]
fn a_book_keeps_the_best_twenty_levels() {
    let bids: Vec<_> = (0..20).map(|i| (100.0 - i as f64, 1.0)).collect();
    let asks: Vec<_> = (0..20).map(|i| (102.0 + i as f64, 1.0)).collect();
    let mut book = book(1, &bids, &asks);
    book.apply(
        2,
        [side(&[(100.5, 7.0)]), side(&[(101.5, 7.0)])],
        [vec![], vec![]],
    )
    .unwrap();
    let rows = shown(&book);
    for (side, best, worst) in [(0, 100.5, 82.0), (1, 101.5, 120.0)] {
        assert_eq!(rows[side].as_array().unwrap().len(), 20);
        assert_eq!(rows[side][0][0], best);
        assert_eq!(rows[side][19][0], worst);
    }
}

#[test]
fn diffs_the_snapshot_already_contains_are_skipped_but_disorder_is_an_error() {
    let mut book = book(10, &[(99.0, 1.0), (98.0, 1.0)], &[(101.0, 1.0)]);
    let before = shown(&book);
    let stale = || ([side(&[(97.0, 5.0)]), vec![]], [vec![0], vec![]]);
    for time in [8, 10] {
        let (levels, removed) = stale();
        assert_eq!(book.apply(time, levels, removed), Ok(false));
    }
    assert_eq!((shown(&book), book.time()), (before, 10));
    let (levels, removed) = stale();
    assert_eq!(book.apply(11, levels, removed), Ok(true));
    for time in [10, 11] {
        let (levels, removed) = stale();
        assert!(book.apply(time, levels, removed).is_err());
    }
}

#[test]
fn a_diff_that_does_not_fit_and_an_impossible_book_are_errors() {
    fn none<T>() -> Sides<T> {
        [vec![], vec![]]
    }
    let start = || book(1, &[(99.0, 1.0)], &[(101.0, 1.0)]);
    assert!(start().apply(2, none(), [vec![1], vec![]]).is_err());
    assert!(start().apply(2, none(), [vec![], vec![1]]).is_err());
    for crossing in [101.0, 102.0] {
        let bids = side(&[(crossing, 1.0)]);
        assert!(start().apply(2, [bids, vec![]], none()).is_err());
    }
    let many: Vec<_> = (1..=21).map(|i| (i as f64, 1.0)).collect();
    assert!(start().apply(2, [side(&many), vec![]], none()).is_err());

    for (bids, asks) in [
        (vec![(98.0, 1.0), (99.0, 1.0)], vec![]),
        (vec![], vec![(101.0, 1.0), (101.0, 2.0)]),
        (vec![(101.0, 1.0)], vec![(100.0, 1.0)]),
    ] {
        assert!(DiffBook::new(1, [side(&bids), side(&asks)]).is_err());
    }
    // A market without orders has a book.
    assert!(DiffBook::new(1, none()).is_ok());
    for (price, size) in [("x", "1"), ("NaN", "1"), ("1", "0"), ("-1", "1"), ("1", "")] {
        assert!(Level::new(price, size, Value::Null).is_err());
    }
}
