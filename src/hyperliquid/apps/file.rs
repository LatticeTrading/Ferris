//! One file: the fills of a day that carry one builder code.

use std::{
    collections::HashSet,
    io::{BufRead, BufReader, Read},
};

use lz4_flex::frame::FrameDecoder;

/// What an app did in a day.
#[derive(Debug, Default)]
pub(super) struct Traded {
    pub volume: f64,
    /// Of that, on the exchanges others built on Hyperliquid (`xyz:GOLD`).
    pub builder_volume: f64,
    pub fees: f64,
    wallets: HashSet<String>,
}

impl Traded {
    pub fn wallets(&self) -> usize {
        self.wallets.len()
    }

    pub fn add_compressed(&mut self, file: &[u8]) -> Result<(), String> {
        self.add(FrameDecoder::new(file))
    }

    /// Every row counts, also one like another: a time is in whole seconds, and
    /// nothing else tells two fills apart. One that cannot be read fails the
    /// file: a sum without it would be wrong without a word.
    pub fn add(&mut self, csv: impl Read) -> Result<(), String> {
        let mut csv = BufReader::new(csv);
        let mut line = String::new();
        let mut next = |line: &mut String| {
            line.clear();
            csv.read_line(line).map_err(|error| error.to_string())
        };
        next(&mut line)?;
        let names: Vec<&str> = line.trim_end().split(',').collect();
        let place = |name: &str| {
            let place = names.iter().position(|column| *column == name);
            place.ok_or_else(|| format!("no column `{name}`"))
        };
        let columns = [
            place("user")?,
            place("coin")?,
            place("px")?,
            place("sz")?,
            place("builder_fee")?,
        ];
        let mut row = String::new();
        while next(&mut row)? > 0 {
            let text = row.trim_end();
            if text.is_empty() {
                continue;
            }
            self.add_row(text, columns)
                .ok_or_else(|| format!("a row that is no fill: {text}"))?;
        }
        Ok(())
    }

    fn add_row(&mut self, row: &str, columns: [usize; 5]) -> Option<()> {
        let mut values = [""; 5];
        let mut found = 0;
        for (place, value) in row.split(',').enumerate() {
            if let Some(column) = columns.iter().position(|column| *column == place) {
                values[column] = value;
                found += 1;
            }
        }
        let [user, coin, price, size, fee] = values;
        let number = |text: &str| text.parse().ok().filter(|number: &f64| number.is_finite());
        let volume = number(price)? * number(size)?;
        let fee = number(fee)?;
        if found < columns.len() || user.is_empty() {
            return None;
        }
        self.volume += volume;
        self.fees += fee;
        if coin.contains(':') {
            self.builder_volume += volume;
        }
        if !self.wallets.contains(user) {
            self.wallets.insert(user.into());
        }
        Some(())
    }
}
