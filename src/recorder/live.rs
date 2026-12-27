//! What the recorder holds in memory: the markets, the days that are not
//! packed yet and which minutes each exchange has.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

use rusqlite::Connection;

use super::{
    block,
    day::Day,
    day_of,
    log::Record,
    market::{Market, Markets},
    Field, DAY, MINUTE, MINUTES,
};

#[derive(Default)]
pub(super) struct Live {
    pub markets: Markets,
    /// By day number.
    pub days: BTreeMap<i64, Day>,
    /// Per exchange, the minutes (since 1970) of about the last day that have
    /// a value.
    pub minutes: HashMap<String, BTreeSet<i64>>,
    /// Why an exchange's last round failed.
    pub errors: BTreeMap<String, String>,
    /// The newest round with open interest of each market, ms, by id. 0 if
    /// there was none.
    pub open_interest_at: Vec<i64>,
    /// The newest round, ms.
    pub recorded_at: Option<i64>,
}

impl Live {
    pub fn apply(&mut self, record: &Record) {
        let day = self
            .days
            .entry(day_of(record.slot))
            .or_insert_with(Day::new);
        let minute = (record.slot.rem_euclid(DAY) / MINUTE) as usize;
        day.store(minute, self.markets.len(), &record.rows, record.filled);
        let mut counted: Option<Arc<Market>> = None;
        if !record.filled {
            let ids = self.markets.len().max(self.open_interest_at.len());
            self.open_interest_at.resize(ids, 0);
        }
        for (id, values) in &record.rows {
            if !record.filled {
                self.markets.seen(*id, record.slot);
                let newest = self.open_interest_at.get_mut(*id as usize);
                if let Some(newest) =
                    newest.filter(|_| !values[Field::OpenInterest as usize].is_nan())
                {
                    *newest = record.slot.max(*newest);
                }
            }
            let Some(market) = self.markets.get(*id) else {
                continue;
            };
            // A round is one exchange's, so this looks it up once.
            let exchange = &market.identity.exchange;
            if counted.as_ref().map(|m| &m.identity.exchange) != Some(exchange) {
                self.minutes
                    .entry(exchange.clone())
                    .or_default()
                    .insert(record.slot / MINUTE);
                counted = Some(market.clone());
            }
        }
        if !record.filled {
            self.recorded_at = self.recorded_at.max(Some(record.slot));
        }
    }

    pub fn forget_minutes_before(&mut self, at: i64) {
        for minutes in self.minutes.values_mut() {
            *minutes = minutes.split_off(&(at / MINUTE));
        }
    }

    /// After a start, the part of the last 24 hours that is packed already.
    pub fn load_minutes(&mut self, conn: &Connection, now: i64) -> rusqlite::Result<()> {
        for day in day_of(now - DAY)..=day_of(now) {
            if self.days.contains_key(&day) {
                continue;
            }
            for market in self.markets.iter() {
                for field in [Field::Mark, Field::OpenInterest] {
                    let Some(values) = stored_block(conn, market.id, field, day)? else {
                        continue;
                    };
                    let first = day * MINUTES as i64;
                    let present = (first..)
                        .zip(values.iter())
                        .filter(|(_, value)| !value.is_nan())
                        .map(|(minute, _)| minute);
                    self.minutes
                        .entry(market.identity.exchange.clone())
                        .or_default()
                        .extend(present);
                }
            }
        }
        Ok(())
    }
}

pub(super) fn stored_block(
    conn: &Connection,
    market: u32,
    field: Field,
    day: i64,
) -> rusqlite::Result<Option<Box<block::Values>>> {
    let mut query = conn
        .prepare_cached("SELECT data FROM block WHERE market = ?1 AND field = ?2 AND day = ?3")?;
    let mut rows = query.query((market, field as u8, day))?;
    match rows.next()? {
        Some(row) => unpack(row.get_ref(0)?.as_blob()?).map(Some),
        None => Ok(None),
    }
}

pub(super) fn unpack(data: &[u8]) -> rusqlite::Result<Box<block::Values>> {
    block::decode(data).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Blob, error.into())
    })
}
