//! The rules that need no server, and what time does, where it is a parameter.

use std::{
    collections::HashSet,
    net::IpAddr,
    time::{Duration, Instant},
};

use axum::http::HeaderMap;
use k256::ecdsa::SigningKey;
use rusqlite::Connection;
use serde_json::{json, Value};

use super::{
    asker::{address, Asker, Limits, ALL_PER_DAY, PER_DAY, PER_HOUR},
    document,
    error::LayoutError,
    names::{free_slug, one_line, random_code, slug, wanted, MAX_SLUG},
    secret, signed,
    store::{self, Listing, Order},
    LayoutsConfig,
};
use crate::recorder::{store::transact, DAY, HOUR};

/// 2026-12-28 00:00 UTC.
const MONDAY: i64 = 20_815 * DAY;

fn who(address: &str) -> Asker {
    address.parse::<IpAddr>().unwrap().into()
}

fn database() -> Connection {
    let mut conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(store::SCHEMA).unwrap();
    turn(&mut conn, MONDAY);
    conn
}

fn turn(conn: &mut Connection, now: i64) {
    transact(conn, |db| store::turn(db, now).map(|_| ())).unwrap();
}

fn body(name: &str) -> Value {
    let pane = |x: u32, id: u32, tabs: Value, active: u32| {
        json!({"id": id, "rect": {"x": x, "y": 0, "w": 4, "h": 28}, "tabs": tabs,
               "active_tab": active})
    };
    let chart = json!([{"id": 1, "title": "Chart", "kind": "chart", "settings": {"a": [1.50]}},
                       {"id": 2, "title": "Market Screener"}]);
    let panes = json!([pane(0, 1, chart, 2), pane(4, 2, json!([]), 0)]);
    let empty = json!({"id": 1, "grid": {"layouts": [[], [], [], [], []], "next_id": 0,
                                         "next_tab_id": 0}});
    let page = json!({"id": 2, "grid": {"layouts": [panes, panes, panes, panes, panes],
                                        "next_id": 2, "next_tab_id": 2}});
    json!({"name": name, "public": true,
           "layout": {"version": 1, "active_page_id": 1, "next_page_id": 3,
                      "pages": [empty, page]}})
}

fn share(conn: &mut Connection, name: &str, now: i64) -> store::Summary {
    let document = document::read(body(name).to_string().as_bytes(), now).unwrap();
    transact(conn, |db| store::share(db, &document, &[0; 32], now)).unwrap()
}

fn count(conn: &mut Connection, name: &str, address: &str, now: i64) -> i64 {
    let who = who(address);
    let used = transact(conn, |db| store::count_use(db, name, &who, now)).unwrap();
    used.unwrap().uses
}

fn uses(conn: &Connection, order: Order) -> Vec<(String, i64)> {
    let listing = Listing {
        order,
        words: Vec::new(),
        offset: 0,
        limit: 50,
    };
    let page = store::list(conn, &listing).unwrap();
    let uses = |of: store::Summary| (of.slug, of.uses_in_period.unwrap_or(of.uses));
    page.layouts.into_iter().map(uses).collect()
}

fn listed(rows: &[(&str, i64)]) -> Vec<(String, i64)> {
    rows.iter()
        .map(|(slug, n)| (slug.to_string(), *n))
        .collect()
}

#[test]
fn a_use_leaves_the_periods_one_after_the_other() {
    let mut conn = database();
    for name in ["old", "new"] {
        share(&mut conn, name, MONDAY);
    }
    let noon = MONDAY + 12 * HOUR;
    assert_eq!(count(&mut conn, "old", "10.0.0.1", noon), 1);
    assert_eq!(count(&mut conn, "old", "10.0.0.2", noon + 1), 2);
    let later = noon + 24 * HOUR;
    assert_eq!(count(&mut conn, "new", "10.0.0.1", later), 1);
    // Yesterday's noon is still one of the last 24 whole hours.
    let both = listed(&[("old", 2), ("new", 1)]);
    assert_eq!(uses(&conn, Order::PopularOfDay), both);

    turn(&mut conn, later + HOUR);
    let day = listed(&[("new", 1), ("old", 0)]);
    assert_eq!(uses(&conn, Order::PopularOfDay), day);
    assert_eq!(uses(&conn, Order::PopularOfWeek), both);
    // The server was off for days: what ran out meanwhile goes at once.
    turn(&mut conn, noon + 8 * DAY);
    assert_eq!(
        uses(&conn, Order::PopularOfWeek),
        listed(&[("new", 1), ("old", 0)])
    );
    assert_eq!(uses(&conn, Order::PopularOfMonth), both);
    turn(&mut conn, noon + 40 * DAY);
    assert!(uses(&conn, Order::PopularOfMonth)
        .iter()
        .all(|(_, n)| *n == 0));
    assert_eq!(uses(&conn, Order::Popular), both);
}

#[test]
fn a_clock_set_back_neither_loses_uses_nor_goes_below_zero() {
    let mut conn = database();
    share(&mut conn, "desk", MONDAY);
    count(&mut conn, "desk", "10.0.0.1", MONDAY + 30 * HOUR);
    turn(&mut conn, MONDAY + 60 * HOUR);
    assert_eq!(uses(&conn, Order::PopularOfDay), listed(&[("desk", 0)]));
    turn(&mut conn, MONDAY + 31 * HOUR);
    assert_eq!(uses(&conn, Order::PopularOfDay), listed(&[("desk", 1)]));
    turn(&mut conn, MONDAY + 60 * HOUR);
    assert_eq!(uses(&conn, Order::PopularOfDay), listed(&[("desk", 0)]));
}

#[test]
fn an_address_counts_again_the_next_day_and_leaves_nothing_behind() {
    let mut conn = database();
    share(&mut conn, "desk", MONDAY);
    let seen = |conn: &Connection| -> (i64, Vec<u8>) {
        let rows = conn.query_row("SELECT COUNT(*) FROM shared_layout_seen", [], |r| r.get(0));
        let secret = conn.query_row("SELECT secret FROM shared_layout_clock", [], |r| r.get(0));
        (rows.unwrap(), secret.unwrap())
    };
    let evening = MONDAY + DAY - 1;
    assert_eq!(count(&mut conn, "desk", "2001:db8:1:2::a", evening), 1);
    // Another address of the same customer, and another customer.
    assert_eq!(count(&mut conn, "desk", "2001:db8:1:2:ffff::b", evening), 1);
    assert_eq!(count(&mut conn, "desk", "2001:db8:1:3::a", evening), 2);
    let (rows, secret) = seen(&conn);
    assert_eq!(rows, 2);
    turn(&mut conn, MONDAY + DAY);
    let (rows, next_secret) = seen(&conn);
    assert_eq!(rows, 0);
    assert_ne!(secret, next_secret);
    assert_eq!(count(&mut conn, "desk", "2001:db8:1:2::a", MONDAY + DAY), 3);
}

#[test]
fn a_code_is_never_given_twice_nor_the_name_of_another() {
    let mut conn = database();
    let removed = share(&mut conn, "gone", MONDAY).code;
    transact(&mut conn, |db| {
        let key = [0; 32];
        store::remove(db, "gone", &key, None, MONDAY).map(|_| ())
    })
    .unwrap();
    // Six letters that could be a code, as a slug.
    let slug = share(&mut conn, "K7QX2M", MONDAY).slug;
    assert_eq!(slug, "k7qx2m");
    let mut codes = [removed.clone(), "K7QX2M".into(), "ZZZZZZ".into()].into_iter();
    let free = transact(&mut conn, |db| {
        store::free_code(db, || codes.next().unwrap())
    });
    assert_eq!(free.unwrap(), "ZZZZZZ");
    // And a name that is somebody's code, removed or not, gets a number.
    let named = share(&mut conn, &removed, MONDAY).slug;
    assert_eq!(named, format!("{}-2", removed.to_lowercase()));
    assert_eq!(share(&mut conn, "gone", MONDAY).slug, "gone-2");
    // A name without a letter of ASCII.
    let nameless = share(&mut conn, "日本", MONDAY);
    assert_eq!(nameless.slug, nameless.code.to_lowercase());

    let codes: HashSet<_> = (0..200).map(|_| random_code()).collect();
    assert_eq!(codes.len(), 200);
    let fits = |code: &String| code.len() == 6 && !code.contains(['0', '1', 'I', 'L', 'O', 'U']);
    assert!(codes.iter().all(fits));
}

#[test]
fn the_number_of_a_taken_name_is_found_without_trying_each() {
    let tries = std::cell::Cell::new(0);
    let number = |taken: &dyn Fn(u64) -> bool, name: &str| {
        tries.set(0);
        free_slug(name.into(), |slug| {
            tries.set(tries.get() + 1);
            let (stem, number) = slug.rsplit_once('-').unwrap();
            assert!(slug.len() <= MAX_SLUG && !stem.ends_with('-'), "{slug}");
            Ok::<_, ()>(number.parse().map_or(true, taken))
        })
        .unwrap()
    };
    assert_eq!(number(&|n| n <= 5_000, "my-desk"), "my-desk-5001");
    assert!(tries.get() < 30, "{}", tries.get());
    // Somebody took a later one by name: the answer is free all the same.
    let taken = |n: u64| n <= 3 || n == 4 || n == 8;
    let found = number(&taken, "my-desk");
    let found = found.rsplit_once('-').unwrap().1.parse().unwrap();
    assert!(!taken(found), "{found}");
    let long = format!("{}-{}", "a".repeat(45), "bb");
    assert_eq!(number(&|n| n < 2, &long), format!("{}-2", "a".repeat(45)));
}

#[test]
fn names_are_one_line_and_hide_nothing() {
    let written = "\u{202e} Scalping\r\n\tDesk\u{0}\u{a0} \u{200b}2\u{feff} ";
    assert_eq!(one_line(written), "Scalping Desk 2");
    assert_eq!(one_line("\u{200d}\u{3164}\n"), "");
    assert_eq!(
        slug("  Scalping -- Desk! ").as_deref(),
        Some("scalping-desk")
    );
    assert_eq!(slug("Büro & 日本").as_deref(), Some("b-ro"));
    assert_eq!(slug("—"), None);
    assert_eq!(wanted("K7qX2m").as_deref(), Some("k7qx2m"));
    for id in ["", "a b", "ä", "a/b", "a\0", &"a".repeat(49)] {
        assert_eq!(wanted(id), None, "{id:?}");
    }
}

#[test]
fn what_lists_show_is_worked_out_from_the_first_page_with_a_widget() {
    let sent = body("Büro");
    let document = document::read(sent.to_string().as_bytes(), MONDAY).unwrap();
    assert_eq!((document.pages, document.widget_count), (2, 2));
    assert_eq!(document.widgets, r#"["chart","market-screener"]"#);
    // The active tab has no kind, and the empty pane isn't shown.
    let preview: Value = serde_json::from_str(&document.preview).unwrap();
    let pane = json!({"x": 0, "y": 0, "w": 4, "h": 28, "kind": "market-screener"});
    assert_eq!(preview, json!({"columns": 48, "rows": 28, "panes": [pane]}));
    assert!(document.search.contains("büro"));
    let layout = document::unpack(&document.packed).unwrap();
    assert_eq!(layout.get(), sent["layout"].to_string());
}

#[test]
fn hostile_documents_are_refused_and_never_panic() {
    let read = |change: &dyn Fn(&mut Value)| {
        let mut sent = body("x");
        change(&mut sent);
        document::read(sent.to_string().as_bytes(), MONDAY).map(|_| ())
    };
    assert!(read(&|_| ()).is_ok());
    type Change = Box<dyn Fn(&mut Value)>;
    let rect = |member: &'static str, value: Value| -> Change {
        Box::new(move |sent| {
            let page = &mut sent["layout"]["pages"][1]["grid"]["layouts"];
            page[4][0]["rect"][member] = value.clone();
        })
    };
    let tab = |member: &'static str, value: Value| -> Change {
        Box::new(move |sent| {
            let page = &mut sent["layout"]["pages"][1]["grid"]["layouts"];
            page[4][0]["tabs"][0][member] = value.clone();
        })
    };
    let nested = |levels: usize| (0..levels).fold(json!(1), |inner, _| json!([inner]));
    let changes = [
        rect("x", json!(u32::MAX)),
        rect("y", json!(u32::MAX)),
        rect("w", json!(1e30)),
        rect("h", json!(-1)),
        rect("x", json!(1.5)),
        tab("id", json!(u64::MAX)),
        tab("kind", json!("<b>")),
        tab("kind", json!("a".repeat(41))),
        tab("settings", nested(70)),
    ];
    for (index, change) in changes.iter().enumerate() {
        let refused = read(change);
        let is_refused = matches!(refused, Err(LayoutError::Validation(_)));
        assert!(is_refused, "{index}: {refused:?}");
    }
    // Deeper than the reader's own limit, and a number it has no room for.
    let text = body("x").to_string();
    for hostile in [
        "[".repeat(200_000),
        "1e999".into(),
        "9".repeat(1_000) + "e9",
    ] {
        let text = text.replacen("[1.5]", &hostile, 1);
        assert!(document::read(text.as_bytes(), MONDAY).is_err());
    }
    assert!(document::read(b"\xff", MONDAY).is_err() && document::read(b"", MONDAY).is_err());
}

#[test]
fn sharing_is_limited_by_the_hour_by_the_day_and_for_all() {
    let start = Instant::now();
    let minute = |n: u64| start + Duration::from_secs(60 * n);
    let wait = |refused: Result<(), LayoutError>| match refused {
        Err(LayoutError::RateLimited { retry_after, .. }) => retry_after.as_secs() / 60,
        other => panic!("{other:?}"),
    };
    let limits = Limits::default();
    let one = who("10.0.0.1");
    for n in 0..PER_HOUR as u64 {
        limits.claim(one, minute(n)).unwrap();
    }
    assert_eq!(wait(limits.claim(one, minute(10))), 50);
    // Who waits that long is let through, and others never waited.
    limits.claim(who("10.0.0.2"), minute(10)).unwrap();
    limits.claim(one, minute(60)).unwrap();
    for n in PER_HOUR as u64 + 1..PER_DAY as u64 {
        limits.claim(one, minute(60 * (n - 9))).unwrap();
    }
    assert_eq!(wait(limits.claim(one, minute(24 * 60 - 10))), 10);
    limits.claim(one, minute(24 * 60)).unwrap();

    let limits = Limits::default();
    for n in 0..ALL_PER_DAY as u32 {
        limits
            .claim(IpAddr::from(n.to_be_bytes()).into(), start)
            .unwrap();
    }
    assert_eq!(wait(limits.claim(who("fe80::1"), minute(60))), 23 * 60);
}

#[test]
fn a_short_admin_key_stops_the_start_and_an_empty_one_opens_nothing() {
    assert!(LayoutsConfig::new("tooshort").is_err());
    assert!(LayoutsConfig::new(&"k".repeat(23)).is_err());
    assert!(LayoutsConfig::new("  ").unwrap().admin_key.is_none());
    let key = "k".repeat(24);
    let config = LayoutsConfig::new(&key).unwrap();
    assert_eq!(config.admin_key, Some(secret::hash(&key)));
}

#[test]
fn only_what_cloudflare_or_this_machine_says_of_a_visitor_is_believed() {
    let asker = |peer: &str, forwarded: &[&str], cloudflare: Option<&str>| {
        let mut headers = HeaderMap::new();
        for forwarded in forwarded {
            headers.append("x-forwarded-for", forwarded.parse().unwrap());
        }
        if let Some(visitor) = cloudflare {
            headers.insert("cf-connecting-ip", visitor.parse().unwrap());
        }
        let peer = (!peer.is_empty()).then(|| peer.parse().unwrap());
        address(&headers, peer).map(|address| address.to_string())
    };
    let visitor = "203.0.113.7";
    for (what, peer, forwarded, cloudflare, expected) in [
        (
            "Cloudflare",
            "127.0.0.1",
            &["172.71.9.9"][..],
            Some(visitor),
            visitor,
        ),
        (
            "its first",
            "127.0.0.1",
            &["104.16.0.0"],
            Some(visitor),
            visitor,
        ),
        (
            "its last",
            "127.0.0.1",
            &["131.0.75.255"],
            Some(visitor),
            visitor,
        ),
        (
            "one after",
            "127.0.0.1",
            &["131.0.76.0"],
            Some(visitor),
            "131.0.76.0",
        ),
        (
            "one before",
            "127.0.0.1",
            &["104.15.255.255"],
            Some(visitor),
            "104.15.255.255",
        ),
        (
            "mapped",
            "127.0.0.1",
            &["::ffff:172.71.9.9"],
            Some(visitor),
            visitor,
        ),
        (
            "IPv6",
            "::1",
            &["2606:4700:1::9"],
            Some("2001:db8::7"),
            "2001:db8::7",
        ),
        ("29 bits", "::1", &["2a06:98c7::1"], Some(visitor), visitor),
        (
            "30th bit",
            "::1",
            &["2a06:98c8::1"],
            Some(visitor),
            "2a06:98c8::1",
        ),
        (
            "around it",
            "127.0.0.1",
            &["198.51.100.1"],
            Some(visitor),
            "198.51.100.1",
        ),
        (
            "around it, IPv6",
            "::1",
            &["2001:db8::1"],
            Some(visitor),
            "2001:db8::1",
        ),
        // Before the last one the client wrote what it liked.
        (
            "invented",
            "127.0.0.1",
            &["172.71.9.9, 198.51.100.1"],
            Some(visitor),
            "198.51.100.1",
        ),
        (
            "two headers",
            "127.0.0.1",
            &["172.71.9.9", "198.51.100.1"],
            Some(visitor),
            "198.51.100.1",
        ),
        (
            "no visitor",
            "127.0.0.1",
            &["172.71.9.9"],
            None,
            "172.71.9.9",
        ),
        (
            "no address",
            "127.0.0.1",
            &["172.71.9.9"],
            Some("me"),
            "172.71.9.9",
        ),
        (
            "garbage",
            "10.0.0.5",
            &["unknown"],
            Some(visitor),
            "10.0.0.5",
        ),
        ("a local try", "127.0.0.1", &[], Some(visitor), visitor),
        ("a local try, IPv6", "::1", &[], Some(visitor), visitor),
        ("a local try, bare", "127.0.0.1", &[], None, "127.0.0.1"),
        (
            "straight",
            "198.51.100.9",
            &[],
            Some(visitor),
            "198.51.100.9",
        ),
        // Without Caddy's word not even Cloudflare's own address will do.
        (
            "straight, Cloudflare",
            "172.71.9.9",
            &[],
            Some(visitor),
            "172.71.9.9",
        ),
    ] {
        assert_eq!(
            asker(peer, forwarded, cloudflare).as_deref(),
            Some(expected),
            "{what}"
        );
    }
    assert_eq!(asker("", &[], Some(visitor)), None);
}

/// The first of the well-known keys that local chains hand out.
const WALLET: &str = "0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266";

fn signing_key() -> SigningKey {
    let key = *b"\xac\x09\x74\xbe\xc3\x9a\x17\xe3\x6b\xa4\xa6\xb4\xd2\x38\xff\x94\
                     \x4b\xac\xb4\x78\xcb\xed\x5e\xfc\xae\x78\x4d\x7b\xf4\xf2\xff\x80";
    SigningKey::from_slice(&key).unwrap()
}

/// `body` signed at `time`.
fn sign(body: &Value, time: i64) -> Value {
    let name = body["name"].as_str().unwrap();
    let public = body["public"].as_bool().unwrap();
    let text = signed::message(name, public, &body["layout"].to_string(), time);
    let text = format!("\x19Ethereum Signed Message:\n{}{text}", text.len());
    let hash = signed::keccak(text.as_bytes());
    let (numbers, parity) = signing_key().sign_prehash_recoverable(&hash).unwrap();
    let mut signature = numbers.to_bytes().to_vec();
    signature.push(27 + parity.to_byte());
    json!({"address": WALLET, "time": time, "signature": format!("0x{}", signed::hex(&signature))})
}

#[test]
fn a_signature_stands_for_this_layout_by_this_wallet_within_the_hour() {
    let read = |sent: &Value| document::read(sent.to_string().as_bytes(), MONDAY);
    // A name that JSON escapes, and that is stored otherwise than signed.
    let mut sent = body(" Büro\n\"1\" ");
    assert_eq!(read(&sent).unwrap().signed_by, None);
    sent["signed"] = Value::Null;
    assert_eq!(read(&sent).unwrap().signed_by, None);
    sent["signed"] = sign(&sent, MONDAY);
    let document = read(&sent).unwrap();
    assert_eq!(document.signed_by.as_deref(), Some(WALLET));
    assert!(document.search.contains(&WALLET.to_lowercase()));

    let is_bad = |sent: &Value| matches!(read(sent), Err(LayoutError::BadSignature(_)));
    let changed = |path: &str, value: Value| {
        let mut sent = sent.clone();
        *sent.pointer_mut(path).unwrap() = value;
        sent
    };
    // The address in any case, and what wallets write for the last byte.
    let small = changed("/signed/address", WALLET.to_lowercase().into());
    assert_eq!(read(&small).unwrap().signed_by.as_deref(), Some(WALLET));
    let signature = sent["signed"]["signature"].as_str().unwrap();
    let (numbers, parity) = signature.split_at(130);
    let with_last = |last: &str| changed("/signed/signature", format!("{numbers}{last}").into());
    let (same, other) = if parity == "1b" {
        ("00", "01")
    } else {
        ("01", "00")
    };
    assert!(read(&with_last(same)).is_ok());

    for (what, sent) in [
        ("the other parity", with_last(other)),
        ("no parity", with_last("02")),
        ("chain's parity", with_last("25")),
        ("64 bytes", with_last("")),
        ("66 bytes", with_last("1b1b")),
        ("no hex", with_last("zz")),
        ("no 0x", changed("/signed/signature", signature[2..].into())),
        ("nothing", changed("/signed/signature", "".into())),
        (
            "zeros",
            changed("/signed/signature", format!("0x{}", "0".repeat(130)).into()),
        ),
        (
            "ones",
            changed(
                "/signed/signature",
                format!("0x{}1b", "f".repeat(128)).into(),
            ),
        ),
        (
            "not ASCII",
            changed("/signed/signature", format!("0x{}", "é".repeat(65)).into()),
        ),
        (
            "no address",
            changed("/signed/address", "vitalik.eth".into()),
        ),
        (
            "another address",
            changed("/signed/address", format!("0x{}", "1".repeat(40)).into()),
        ),
        ("another name", changed("/name", "Büro".into())),
        ("not public", changed("/public", false.into())),
        ("another layout", changed("/layout/next_page_id", 4.into())),
        ("another time", changed("/signed/time", (MONDAY + 1).into())),
        ("no time", changed("/signed/time", "now".into())),
        ("far time", changed("/signed/time", i64::MIN.into())),
        ("not an object", changed("/signed", "0x".into())),
        ("empty", changed("/signed", json!({}))),
    ] {
        assert!(is_bad(&sent), "{what}");
    }
    // One space more in the layout, which means the same.
    let text = sent.to_string();
    let spaced = text.replacen("\"version\":1", "\"version\": 1", 1);
    assert_ne!(text, spaced);
    let refused = document::read(spaced.as_bytes(), MONDAY);
    assert!(matches!(refused, Err(LayoutError::BadSignature(_))));

    for (away, is_good) in [
        (HOUR, true),
        (-HOUR, true),
        (HOUR + 1, false),
        (-HOUR - 1, false),
    ] {
        let mut sent = sent.clone();
        sent["signed"] = sign(&sent, MONDAY + away);
        assert_eq!(!is_bad(&sent), is_good, "{away} ms");
    }
}

/// Made by Lattice's side with alloy, which shares no code with this one. If
/// this fails, what released copies of Lattice sign is refused.
#[test]
fn what_lattice_signs_is_what_is_checked_here() {
    let sent = include_bytes!("../../tests/fixtures/layouts/signed_by_alloy.json");
    let document = document::read(sent, 1_798_560_000_000).unwrap();
    let address = "0xD608D69109809E934e298285EA969efD74fC08dF";
    assert_eq!(document.signed_by.as_deref(), Some(address));
    assert_eq!(document.name, "Desk \"Früh\" 1");
}

#[test]
fn the_twin_of_a_signature_is_refused() {
    let mut sent = body("Desk");
    sent["signed"] = sign(&sent, MONDAY);
    let signature = sent["signed"]["signature"].as_str().unwrap();
    let byte = |index: usize| u8::from_str_radix(&signature[index..index + 2], 16).unwrap();
    let bytes: Vec<u8> = (2..132).step_by(2).map(byte).collect();
    let numbers = k256::ecdsa::Signature::from_slice(&bytes[..64]).unwrap();
    let (r, s) = numbers.split_scalars();
    let twin = k256::ecdsa::Signature::from_scalars(r, -s).unwrap();
    let mut twin = twin.to_bytes().to_vec();
    twin.push(if bytes[64] == 27 { 28 } else { 27 });
    sent["signed"]["signature"] = format!("0x{}", signed::hex(&twin)).into();
    let refused = document::read(sent.to_string().as_bytes(), MONDAY);
    assert!(matches!(refused, Err(LayoutError::BadSignature(_))));
}
