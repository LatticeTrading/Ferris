//! Codes, the names in links (slugs), and the text people write.

use super::secret::random;

/// Without I, L, O and U, 0 and 1: they are mistaken for others, or spell.
const ALPHABET: &[u8; 30] = b"23456789ABCDEFGHJKMNPQRSTVWXYZ";
const CODE_LENGTH: usize = 6;
pub(super) const MAX_SLUG: usize = 48;

pub(super) fn random_code() -> String {
    // A byte from here on would make the first letters likelier.
    const FAIR: u8 = 240;
    let mut code = String::with_capacity(CODE_LENGTH);
    while code.len() < CODE_LENGTH {
        let fair = random::<CODE_LENGTH>().into_iter().filter(|b| *b < FAIR);
        let letters = fair.map(|byte| char::from(ALPHABET[usize::from(byte) % ALPHABET.len()]));
        code.extend(letters.take(CODE_LENGTH - code.len()));
    }
    code
}

/// `name` for a link, or `None` when it has neither a letter nor a digit of
/// ASCII.
pub(super) fn slug(name: &str) -> Option<String> {
    let parts = name.split(|c: char| !c.is_ascii_alphanumeric());
    let parts: Vec<_> = parts.filter(|part| !part.is_empty()).collect();
    let mut slug = parts.join("-").to_ascii_lowercase();
    slug.truncate(MAX_SLUG);
    slug.truncate(slug.trim_end_matches('-').len());
    (!slug.is_empty()).then_some(slug)
}

/// `slug`, or with a number that is free: `slug-2`, `slug-3`. A slug is never
/// given back, so the numbers up to some are taken, and doubling and halving
/// finds the next without trying each. Where somebody took a later number by
/// name it can miss a gap before that one, but what it finds is always free.
pub(super) fn free_slug<E>(
    slug: String,
    is_taken: impl Fn(&str) -> Result<bool, E>,
) -> Result<String, E> {
    if !is_taken(&slug)? {
        return Ok(slug);
    }
    let numbered = |number: u64| {
        let number = format!("-{number}");
        let kept = &slug[..slug.len().min(MAX_SLUG - number.len())];
        format!("{}{number}", kept.trim_end_matches('-'))
    };
    let (mut taken, mut free) = (1, 2);
    while is_taken(&numbered(free))? {
        (taken, free) = (free, free * 2);
    }
    while free - taken > 1 {
        let middle = taken + (free - taken) / 2;
        match is_taken(&numbered(middle))? {
            true => taken = middle,
            false => free = middle,
        }
    }
    Ok(numbered(free))
}

/// The code or slug in a path, in lower case. `None` for what can be neither.
pub(super) fn wanted(id: &str) -> Option<String> {
    let is_name = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'-';
    let fits = (1..=MAX_SLUG).contains(&id.len()) && id.bytes().all(is_name);
    fits.then(|| id.to_ascii_lowercase())
}

/// What takes no room, or turns the direction of what comes after it: with it
/// one name can be made to look like another.
fn is_invisible(char: char) -> bool {
    matches!(char,
        '\u{ad}' | '\u{34f}' | '\u{61c}' | '\u{115f}' | '\u{1160}' | '\u{17b4}' | '\u{17b5}'
        | '\u{180b}'..='\u{180f}' | '\u{200b}'..='\u{200f}' | '\u{202a}'..='\u{202e}'
        | '\u{2060}'..='\u{206f}' | '\u{2800}' | '\u{3164}' | '\u{fe00}'..='\u{fe0f}'
        | '\u{feff}' | '\u{ffa0}' | '\u{fff0}'..='\u{fffb}' | '\u{1bca0}'..='\u{1bca3}'
        | '\u{1d173}'..='\u{1d17a}' | '\u{e0000}'..='\u{e0fff}')
}

/// `text` on one line: control characters and line breaks are spaces, runs of
/// spaces one, the ends trimmed, and what is invisible is gone.
pub(super) fn one_line(text: &str) -> String {
    let mut line = String::with_capacity(text.len());
    let mut after_space = false;
    for char in text.chars().filter(|char| !is_invisible(*char)) {
        if char.is_whitespace() || char.is_control() {
            after_space = !line.is_empty();
            continue;
        }
        if std::mem::take(&mut after_space) {
            line.push(' ');
        }
        line.push(char);
    }
    line
}
