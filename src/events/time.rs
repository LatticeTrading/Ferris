//! Times as American offices write them.

use chrono::{DateTime, NaiveDate, NaiveTime, TimeZone};
use chrono_tz::America::New_York;

/// `at` in milliseconds since the epoch.
fn ms<T: TimeZone>(at: DateTime<T>) -> Option<u64> {
    at.timestamp_millis().try_into().ok()
}

/// 00:00 UTC of a date.
pub fn midnight(date: NaiveDate) -> Option<u64> {
    ms(date.and_time(NaiveTime::MIN).and_utc())
}

/// A time on New York's clocks: 08:30 is 13:30 UTC in January and 12:30 in
/// July.
pub fn new_york(date: NaiveDate, time: NaiveTime) -> Option<u64> {
    ms(New_York
        .from_local_datetime(&date.and_time(time))
        .earliest()?)
}

/// `08:30 AM`, `2:00 p.m.`
pub fn clock(text: &str) -> Option<NaiveTime> {
    let text: String = text
        .chars()
        .filter(|c| !c.is_whitespace() && *c != '.')
        .collect();
    NaiveTime::parse_from_str(&text.to_uppercase(), "%I:%M%p").ok()
}

/// `January`, `Jan.`, `Sept`, by its first three letters.
pub fn month(text: &str) -> Option<u32> {
    const MONTHS: [&str; 12] = [
        "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
    ];
    let start = text.trim().get(..3)?.to_lowercase();
    let place = MONTHS.iter().position(|month| *month == start)?;
    Some(place as u32 + 1)
}

/// `Jan. 13, 2027`
pub fn date(text: &str) -> Option<NaiveDate> {
    let mut words = text.split_whitespace();
    let month = month(words.next()?)?;
    let day = words.next()?.trim_end_matches(',').parse().ok()?;
    let year = words.next()?.parse().ok()?;
    NaiveDate::from_ymd_opt(year, month, day).filter(|_| words.next().is_none())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_yorks_clocks_are_five_hours_behind_in_winter_and_four_in_summer() {
        let half_past_eight = clock("08:30 AM").unwrap();
        let utc = |text| new_york(date(text).unwrap(), half_past_eight).unwrap() / 60_000 % 1_440;
        assert_eq!(utc("Jan. 13, 2027"), 13 * 60 + 30);
        assert_eq!(utc("July 14, 2027"), 12 * 60 + 30);
        assert_eq!(clock("2:00 p.m. "), NaiveTime::from_hms_opt(14, 0, 0));
        assert_eq!(clock("12:15 PM"), NaiveTime::from_hms_opt(12, 15, 0));
        for no_time in ["", "TBA", "25:00 PM"] {
            assert_eq!(clock(no_time), None);
        }
        assert_eq!(date("Sept. 14, 2027"), NaiveDate::from_ymd_opt(2027, 9, 14));
        assert_eq!(date("Feb. 30, 2027"), None);
    }
}
