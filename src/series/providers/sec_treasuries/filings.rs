//! What Strategy and BitMine say in the reports they file every week.

use std::borrow::Cow;

use chrono::{Days, NaiveDate};

use super::State;

/// What a report changes, or why it is not one to go by.
#[derive(Debug, PartialEq)]
pub(super) enum Report {
    /// About something else.
    Other,
    State(State),
    Unreadable(&'static str),
}

/// A document's text in one line, with ` | ` after each cell of a table.
pub(super) fn text(html: &str) -> String {
    // The header of inline XBRL holds facts, not text.
    let body = html
        .split_once("</ix:header>")
        .map_or(html, |(_, body)| body);
    let mut text = String::with_capacity(body.len() / 8);
    let mut push = |piece: &str| {
        for word in piece.split_whitespace() {
            // Empty cells leave one bar, not a row of them.
            if word == "|" && text.ends_with("| ") {
                continue;
            }
            text.push_str(word);
            text.push(' ');
        }
    };
    let mut skipped = false;
    for piece in body.split('<') {
        let Some((tag, after)) = piece.split_once('>') else {
            continue;
        };
        match tag.split_whitespace().next().unwrap_or_default() {
            "style" | "script" => skipped = true,
            "/style" | "/script" => skipped = false,
            "/td" | "/th" | "/TD" | "/TH" => push("|"),
            _ => {}
        }
        if !skipped {
            push(&decoded(after));
        }
    }
    text
}

fn decoded(text: &str) -> Cow<'_, str> {
    let named = |name: &str| {
        Some(match name {
            "nbsp" => " ",
            "ldquo" | "rdquo" => "\"",
            "lsquo" | "rsquo" => "'",
            "ndash" | "mdash" => "-",
            name => quick_xml::escape::resolve_predefined_entity(name).unwrap_or(" "),
        })
    };
    quick_xml::escape::unescape_with(text, named).unwrap_or(Cow::Borrowed(text))
}

/// The date `text` begins with, `December 20, 2026`, and what follows it.
fn date(text: &str) -> Option<(NaiveDate, &str)> {
    let comma = text.find(", ").filter(|at| *at < 14)?;
    let end = comma + 6;
    let date = NaiveDate::parse_from_str(text.get(..end)?, "%B %d, %Y").ok()?;
    Some((date, &text[end..]))
}

/// The first and the last day a report of Strategy's is about: `During Period
/// December 14, 2026 to December 20, 2026`, `during the period between … and …`.
/// One across the end of a quarter has two.
fn period(text: &str) -> Option<(NaiveDate, NaiveDate)> {
    let mut whole: Option<(NaiveDate, NaiveDate)> = None;
    for (at, word) in text.match_indices("eriod ") {
        let from = &text[at + word.len()..];
        let from = ["between ", "from ", "of "]
            .iter()
            .find_map(|word| from.strip_prefix(word))
            .unwrap_or(from);
        let Some((from, rest)) = date(from) else {
            continue;
        };
        let to = ["to ", "and ", "through "]
            .iter()
            .find_map(|word| rest.trim_start().strip_prefix(word));
        let Some((to, _)) = to.and_then(date) else {
            continue;
        };
        whole = Some(whole.map_or((from, to), |known| (known.0.min(from), known.1.max(to))));
    }
    whole
}

/// The number `text` begins with: `1,500`, `$64.42`, `1,550 (1)`.
fn number(text: &str) -> Option<f64> {
    let text = text.trim_start().trim_start_matches('$').trim_start();
    let end = text
        .find(|c: char| !c.is_ascii_digit() && !matches!(c, ',' | '.'))
        .unwrap_or(text.len());
    let digits = text[..end].trim_end_matches(['.', ',']);
    digits.replace(',', "").parse().ok()
}

/// A cell of a table: a number, or a dash for none, `$-` too.
fn cell(text: &str) -> Option<f64> {
    match text.trim_start_matches('$').trim_start() {
        "-" | "\u{2013}" | "\u{2014}" => Some(0.0),
        _ => number(text),
    }
}

/// Millions: `$3.66 billion`.
fn millions(text: &str) -> Option<f64> {
    let amount = number(text)?;
    let unit = text.trim_start_matches([
        '$', ' ', ',', '.', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9',
    ]);
    match unit.get(..7)?.to_ascii_lowercase().as_str() {
        "billion" => Some(amount * 1e3),
        "million" => Some(amount),
        _ => None,
    }
}

/// Strategy's classes with a program to sell or buy back shares. The first are
/// preferred stock of $100 each.
const PREFERRED: [&str; 4] = ["STRF Stock", "STRC Stock", "STRK Stock", "STRD Stock"];
const COMMON: &str = "MSTR Stock";
const PREFERRED_MILLIONS: f64 = 100.0 / 1e6;

/// Strategy's Monday report: shares sold and bought back, bitcoin, dollars.
/// Shares are told as changes: when it does not follow `last` without a gap,
/// those of the time between are missing from then on.
pub(super) fn strategy(text: &str, last: &State) -> Report {
    if !text.contains("BTC Update") {
        return Report::Other;
    }
    let Some((from, to)) = period(text) else {
        return Report::Unreadable("no period");
    };
    if to <= last.date {
        return Report::Other;
    }
    if from <= last.date {
        // Its changes are partly counted already.
        return Report::Unreadable("it begins before the last one ended");
    }
    let follows = last.date.checked_add_days(Days::new(1)) == Some(from);
    let cells: Vec<&str> = text.split('|').map(str::trim).collect();

    // In which direction the shares of the table at hand went.
    let mut sign = None;
    let (mut common, mut preferred, mut sales) = (0.0, 0.0, 0);
    let mut held = None;
    for (at, name) in cells.iter().enumerate() {
        let after = &cells[at + 1..];
        if name.contains("Shares Sold") {
            sign = Some(1.0);
        } else if name.contains("Shares Repurchased") {
            sign = Some(-1.0);
        } else if name.contains("BTC Update") {
            sign = None;
        }
        if name.contains("Aggregate BTC Holdings") {
            // Bought, for how much and at what price, then the same of all. Or
            // only the latter.
            let row = after
                .iter()
                .skip_while(|cell_| cell(cell_).is_none() && **cell_ != "$");
            let row = row.filter(|cell| **cell != "$");
            let row: Vec<f64> = row.map_while(|text| cell(text)).collect();
            held = match row.len() {
                3 => Some(row[0]),
                6.. => Some(row[3]),
                _ => return Report::Unreadable("no holdings in its table"),
            };
        }
        let Some(sign) = sign else { continue };
        let is_common = name.starts_with(COMMON);
        if !is_common && !PREFERRED.iter().any(|class| name.starts_with(class)) {
            continue;
        }
        let shares = after.iter().find(|text| !text.starts_with('('));
        let Some(shares) = shares.and_then(|text| cell(text)) else {
            return Report::Unreadable("no number of shares");
        };
        match is_common {
            true => common += sign * shares,
            false => preferred += sign * shares,
        }
        sales += usize::from(sign > 0.0);
    }
    if sales == 0 && !text.contains("did not sell any shares") {
        return Report::Unreadable("no shares sold, and it does not say so");
    }
    let held = held.or_else(|| {
        let (_, after) = text.split_once("Strategy holds ")?;
        let after = after.trim_start_matches("approximately ");
        after
            .split_once(" bitcoin")?
            .0
            .replace(',', "")
            .parse()
            .ok()
    });
    let Some(btc) = held else {
        return Report::Unreadable("no holdings");
    };
    let cash = text
        .split_once("USD Reserve and USD Cash were ")
        .and_then(|(_, after)| Some(millions(after)? + millions(after.split_once(" and ")?.1)?));
    let Some(cash) = cash else {
        return Report::Unreadable("no USD Reserve and USD Cash");
    };
    Report::State(State {
        date: to,
        btc: Some(btc),
        shares: last.shares.map(|shares| shares + common),
        preferred: last
            .preferred
            .map(|millions| millions + preferred * PREFERRED_MILLIONS),
        cash: Some(cash),
        lacks_changes: last.lacks_changes || !follows,
        ..last.clone()
    })
}

/// BitMine's Monday press release. It has no word on shares.
pub(super) fn bitmine(text: &str, last: &State) -> Report {
    let Some((before, holdings)) = text.split_once("crypto holdings are comprised of ") else {
        return Report::Other;
    };
    let date = before
        .rsplit_once("As of ")
        .and_then(|(_, after)| date(after));
    let Some((date, _)) = date else {
        return Report::Unreadable("no date");
    };
    // The sentence ends before what the holdings are a share of.
    let holdings = holdings
        .split("ETH holdings are")
        .next()
        .unwrap_or_default();
    let eth = holdings
        .split_once(" ETH at ")
        .and_then(|(eth, _)| eth.replace(',', "").parse().ok());
    let btc = holdings
        .split_once(" Bitcoin (BTC)")
        .and_then(|(before, _)| number(before.rsplit(' ').next()?));
    let cash = holdings
        .split_once("total cash")
        .and_then(|(_, after)| millions(after.split_once(" of ")?.1));
    let (Some(eth), Some(btc), Some(cash)) = (eth, btc, cash) else {
        return Report::Unreadable("no holdings");
    };
    if date <= last.date {
        return match last.eth == Some(eth) {
            true => Report::Other,
            false => Report::Unreadable("other holdings on a day that is known"),
        };
    }
    Report::State(State {
        date,
        btc: Some(btc),
        eth: Some(eth),
        cash: Some(cash),
        ..last.clone()
    })
}
