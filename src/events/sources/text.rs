//! Words out of web pages.

use quick_xml::escape::unescape_with;

/// The text of a piece of HTML: no tags, entities as their characters, one
/// space between words.
pub fn plain(html: &str) -> String {
    let mut text = String::with_capacity(html.len());
    let mut rest = html;
    while let Some((before, tag)) = rest.split_once('<') {
        text += before;
        text.push(' ');
        rest = tag.split_once('>').map_or("", |(_, after)| after);
    }
    text += rest;
    let text = decoded(&text);
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// `text` with its entities as characters. An unknown one leaves all as it is.
pub fn decoded(text: &str) -> String {
    let named = |name: &str| {
        Some(match name {
            "amp" => "&",
            "lt" => "<",
            "gt" => ">",
            "quot" => "\"",
            "apos" => "'",
            "nbsp" => " ",
            "ndash" => "\u{2013}",
            "mdash" => "\u{2014}",
            "lsquo" => "\u{2018}",
            "rsquo" => "\u{2019}",
            "ldquo" => "\u{201c}",
            "rdquo" => "\u{201d}",
            "hellip" => "\u{2026}",
            "eacute" => "\u{e9}",
            _ => return None,
        })
    };
    match unescape_with(text, named) {
        Ok(decoded) => decoded.into_owned(),
        Err(_) => text.to_string(),
    }
}

/// The pieces of `html` between `open` and the next `close`.
pub fn between<'a>(
    html: &'a str,
    open: &'a str,
    close: &'a str,
) -> impl Iterator<Item = &'a str> + 'a {
    html.split(open)
        .skip(1)
        .filter_map(move |piece| Some(piece.split_once(close)?.0))
}

/// The cells of each row of a table, without the head's.
pub fn rows(table: &str) -> impl Iterator<Item = Vec<String>> + '_ {
    let rows = between(table, "<tr", "</tr>").map(|row| {
        let cells = between(row, "<td", "</td>");
        // What is left of the opening tag goes with it.
        let text = |cell: &str| plain(cell.split_once('>').map_or("", |(_, text)| text));
        cells.map(text).collect::<Vec<_>>()
    });
    rows.filter(|cells| !cells.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pages_become_words() {
        assert_eq!(
            plain("<p>Meeting of\n<b>May&nbsp;6-7</b></p>"),
            "Meeting of May 6-7"
        );
        assert_eq!(plain("Bank&#39;s &amp; others"), "Bank's & others");
        assert_eq!(plain("a &unheardof; b"), "a &unheardof; b");
        let table = "<tr><th>Date</th></tr><tr class=x>\n<td class=\"d\"><p>May 6</p></td><td>&nbsp;</td></tr>";
        assert_eq!(rows(table).collect::<Vec<_>>(), [["May 6", ""]]);
    }
}
