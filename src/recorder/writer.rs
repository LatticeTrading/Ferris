//! The one thread that writes: rounds into memory and the day's log, packed
//! days, hourly values and totals into the database, and the backups.

use std::{
    collections::{BTreeMap, HashMap},
    fs::{File, TryLockError},
    path::{Path, PathBuf},
    sync::Arc,
};

use parking_lot::RwLock;
use rusqlite::{Connection, OptionalExtension, Transaction};
use tokio::sync::watch;

use super::{
    backup, block,
    day::Day,
    day_of,
    figures::{figures, Figures, Instant},
    hour_of,
    live::{stored_block, unpack, Live},
    log::{self, Log, Record, Row},
    market::{described, save, Market, Markets, Unit},
    read::{median, read_hour, stored_instant, Of, Total},
    store::{
        durably, open_read_only, open_writable, transact, StoreError, DATABASE, VOLUME_WAS_DOUBLED,
    },
    totals,
    unusual::Scanner,
    Engine, Field, Reading, Round, DAY, FIELDS, HOUR, MINUTE, MINUTES,
};

/// A day is packed this long after it ended, when its last rounds are in.
const PACK_AFTER: i64 = 10 * MINUTE;
/// An hour's values are taken this long after it, when its round is in.
const HOUR_GRACE: i64 = 45_000;
/// Markets packed in one transaction.
const PACK_MARKETS: usize = 500;
/// How far a price may be from the median of its coin's markets.
const PRICE_TOLERANCE: f64 = 0.10;
/// How long it must be further off to be taken for another asset.
const PRICE_PATIENCE: i64 = HOUR;
/// How long it must be back to be taken for the same one again.
const JOIN_PATIENCE: i64 = 6 * HOUR;
/// How far back a coin's totals are added up again when its markets change.
const AGAIN_HOURS: i64 = 7 * 24;
/// Of these, hours in one tick: about 0.2 s.
const AGAIN_STEP: i64 = 24;
const LOCK: &str = "recorder.lock";

pub(super) struct Writer {
    folder: PathBuf,
    conn: Connection,
    live: Arc<RwLock<Live>>,
    figures: watch::Sender<Option<Arc<Figures>>>,
    scanner: Scanner,
    /// Logs of the days in memory.
    logs: BTreeMap<i64, Log>,
    encoder: block::Encoder,
    /// Receipt time of the last value stored, by market and field.
    received: Vec<[i64; 5]>,
    /// Since when a market's price has been away from its coin's.
    off_since: HashMap<u32, i64>,
    /// Since when a market taken for another asset has had the price of the
    /// coin it was split from.
    near_since: HashMap<u32, i64>,
    /// The first full hour without hourly values and totals.
    next_hour: i64,
    /// Days whose backup file has to be written, the next one last.
    backups: Vec<i64>,
    /// The last day whose hourly values were completed after a fetch.
    completed: i64,
    /// Held until the process ends or the recorder stops.
    _lock: File,
}

/// Keeps every other process from writing to `folder`.
pub(super) fn lock(folder: &Path) -> Result<File, StoreError> {
    let file = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(folder.join(LOCK))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(StoreError::Locked(folder.display().to_string())),
        Err(TryLockError::Error(error)) => Err(error.into()),
    }
}

impl Writer {
    pub fn open(
        folder: &Path,
        live: Arc<RwLock<Live>>,
        figures: watch::Sender<Option<Arc<Figures>>>,
        now: i64,
    ) -> Result<Self, StoreError> {
        std::fs::create_dir_all(folder)?;
        let lock = lock(folder)?;
        let conn = open_writable(folder)?;
        let last_hour: Option<i64> =
            conn.query_row("SELECT MAX(hour) FROM hourly", [], |row| row.get(0))?;
        let mut writer = Self {
            folder: folder.to_path_buf(),
            conn,
            live,
            figures,
            scanner: Scanner::default(),
            logs: BTreeMap::new(),
            encoder: block::Encoder::new()?,
            received: Vec::new(),
            off_since: HashMap::new(),
            near_since: HashMap::new(),
            next_hour: last_hour.map_or(0, |hour| hour + 1),
            backups: Vec::new(),
            completed: 0,
            _lock: lock,
        };
        writer.repair_hours()?;
        writer.replay(now)?;
        writer.count_volumes_once(now)?;
        writer.queue_backups()?;
        Ok(writer)
    }

    /// Once, for what the first version left: days packed without the hours
    /// that were fetched while they ran. Older days were fetched whole and had it asked for.
    fn repair_hours(&mut self) -> Result<(), StoreError> {
        transact(&mut self.conn, |db| {
            let news = db.execute(
                "INSERT OR IGNORE INTO meta (key, value) VALUES ('hours_repaired', 1)",
                [],
            )?;
            if news > 0 {
                // Added up from what was fetched before the first hour.
                db.execute(
                    "DELETE FROM total WHERE hour * ?1 < (SELECT MIN(first_seen) FROM market)",
                    [HOUR],
                )?;
                db.execute(
                    "UPDATE day SET hours_due = 1, backup_due = 1
                     WHERE day >= (SELECT MIN(first_seen) FROM market) / ?1 AND EXISTS (
                         SELECT 1 FROM market CROSS JOIN block
                         ON block.market = market.id AND block.field BETWEEN 0 AND 4
                            AND block.day = day.day
                         WHERE block.filled > 0)",
                    [DAY],
                )?;
            }
            Ok(())
        })?;
        Ok(())
    }

    /// Once, for the volumes that were stored doubled: finds the last of each
    /// market and adds up again the totals they are in.
    fn count_volumes_once(&mut self, now: i64) -> Result<(), StoreError> {
        let mut found = Vec::new();
        {
            let live = self.live.read();
            let is_open = |market: &&Arc<Market>| market.volume_both_until == Some(i64::MAX);
            for market in live.markets.iter().filter(is_open) {
                let last = live.days.iter().rev().find_map(|(day, values)| {
                    let volumes = values.series(market.id, Field::Volume);
                    let minute = volumes.iter().rposition(|volume| !volume.is_nan())?;
                    Some(day * DAY + minute as i64 * MINUTE)
                });
                let until = last.map_or(now.div_euclid(MINUTE) * MINUTE, |last| last + MINUTE);
                let last_seen = live.markets.last_seen(market.id);
                let market = Market {
                    volume_both_until: Some(until),
                    ..market.as_ref().clone()
                };
                found.push((market, last_seen));
            }
        }
        if found.is_empty() {
            return Ok(());
        }
        {
            let mut live = self.live.write();
            for (market, _) in &found {
                live.markets.insert(market.clone());
            }
        }
        let hours: Vec<i64> = self
            .conn
            .prepare(&format!(
                "SELECT DISTINCT hour FROM total
                 WHERE kind = 1 AND key IN (SELECT exchange FROM market WHERE {VOLUME_WAS_DOUBLED})
                 ORDER BY hour"
            ))?
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        let mut sums = Vec::with_capacity(hours.len());
        for hour in &hours {
            let at = hour * HOUR;
            let instant = Instant::read(&self.live, &self.conn, at)?;
            sums.push((
                *hour,
                totals::hourly(at, &instant.markets(&self.live.read().markets)),
            ));
        }
        // All at once: a stop in between does it again from the beginning.
        durably(&mut self.conn, |db| {
            for (market, last_seen) in &found {
                save(db, market, *last_seen)?;
            }
            let mut update = db.prepare(
                "UPDATE total SET volume_usd = ?4 WHERE kind = ?1 AND key = ?2 AND hour = ?3",
            )?;
            for (hour, totals) in &sums {
                for (of, total) in totals {
                    let (kind, key) = of.key();
                    update.execute((kind, key, hour, total.volume_usd))?;
                }
                db.execute(
                    "UPDATE day SET backup_due = 1 WHERE day = ?1",
                    [day_of(hour * HOUR)],
                )?;
            }
            Ok(())
        })?;
        let (markets, hours) = (found.len(), hours.len());
        tracing::info!(markets, hours, "volumes that counted both sides are halved");
        Ok(())
    }

    pub fn database(&mut self) -> &mut Connection {
        &mut self.conn
    }

    /// Brings back what the last process had in memory.
    fn replay(&mut self, now: i64) -> Result<(), StoreError> {
        let mut live = self.live.write();
        live.markets = Markets::load(&self.conn)?;
        let mut next_id = live.markets.next_id();
        for (day, path) in log::dated_files(&self.folder, "log")? {
            // Packed already, but its backup is not written, or it went on
            // after that because the clock had been ahead.
            if is_packed(&self.conn, day)? {
                let packed = unpacked(&self.conn, &live.markets, day)?;
                live.days.insert(day, packed);
            }
            let end = log::read(&path, 0, |record| {
                let ids = record.rows.iter().map(|(id, _)| id + 1);
                next_id = ids.fold(next_id, u32::max);
                live.apply(&record);
            })?;
            if end.torn {
                let bytes = log::cut(&path, end.at)?;
                tracing::warn!(path = %path.display(), bytes, "cut off a torn last round");
            }
            self.logs.insert(day, Log::open(&path)?);
        }
        // An older database than the logs: their markets keep their numbers.
        live.markets.reserve(next_id);
        live.load_minutes(&self.conn, now)?;
        Ok(())
    }

    /// Stores a round and returns how many markets had something new.
    pub fn record(&mut self, round: Round, now: i64) -> Result<usize, StoreError> {
        let stored = self.store_round(&round, now);
        let mut live = self.live.write();
        match &stored {
            Ok(_) => live.errors.remove(&round.exchange),
            Err(error) => live.errors.insert(round.exchange, error.to_string()),
        };
        stored
    }

    fn store_round(&mut self, round: &Round, now: i64) -> Result<usize, StoreError> {
        let slot = round.slot.div_euclid(MINUTE) * MINUTE;
        if slot > now + MINUTE || self.is_settled(day_of(slot), now) {
            return Err(StoreError::Invalid(format!(
                "a round for {slot} cannot be stored at {now}"
            )));
        }
        // Markets that could not be saved are left out, not their exchange.
        let (ids, identified) = self.identify(round, slot);

        let mut rows: Vec<Row> = Vec::with_capacity(round.rows.len());
        {
            let live = self.live.read();
            self.received.resize(live.markets.len(), [i64::MIN; 5]);
            for (row, id) in round.rows.iter().zip(ids) {
                let Some(market) = id.and_then(|id| live.markets.get(id)) else {
                    continue;
                };
                let amount = |amount: Option<super::Amount>, unit: Option<Unit>| {
                    Some(amount?.pick(unit, unit?)?.1)
                };
                let readings = [
                    amount(row.open_interest, market.oi_unit),
                    row.mark,
                    row.index,
                    row.funding,
                    amount(row.volume, market.volume_unit),
                ];
                let received = &mut self.received[market.id as usize];
                let mut values = [f32::NAN; 5];
                for ((value, reading), received) in values.iter_mut().zip(readings).zip(received) {
                    // The same observation again is no value for this minute.
                    // A receipt that lies ahead is from before the clock was
                    // set back.
                    let is_ahead = |at: i64| at > now + MINUTE;
                    let is_new = |r: &Reading| {
                        !is_ahead(r.received_at)
                            && (r.received_at > *received || is_ahead(*received))
                    };
                    let Some(reading) = reading.filter(is_new) else {
                        continue;
                    };
                    let number = reading.value as f32;
                    if number.is_finite() {
                        *value = number;
                        *received = reading.received_at;
                    }
                }
                if values.iter().any(|value| !value.is_nan()) {
                    rows.push((market.id, values));
                }
            }
        }
        if rows.is_empty() {
            return identified.map(|()| 0);
        }
        let stored = rows.len();
        self.bring_back(day_of(slot))?;
        let mut bytes = Vec::new();
        log::encode(&mut bytes, slot, false, &rows);
        let logged = self.log(day_of(slot), &bytes);
        // A full disk loses the log, not the running day.
        self.live.write().apply(&Record {
            slot,
            filled: false,
            rows,
        });
        identified.and(logged).map(|()| stored)
    }

    /// The id of each row's market. New and changed ones go to the database
    /// first: the log knows markets by their id only. If that fails, new ones
    /// have none yet.
    fn identify(&mut self, round: &Round, slot: i64) -> (Vec<Option<u32>>, Result<(), StoreError>) {
        let mut ids = Vec::with_capacity(round.rows.len());
        let mut changed = Vec::new();
        let first_new;
        {
            let live = self.live.read();
            let mut next_id = live.markets.next_id();
            first_new = next_id;
            for row in &round.rows {
                let known = live.markets.find(&row.identity.market_id);
                if known.is_none() && !row.has_value() {
                    ids.push(None);
                    continue;
                }
                let market = described(known.map(Arc::as_ref), row, next_id, slot);
                let id = market.as_ref().map(|market| market.id);
                ids.push(id.or(known.map(|market| market.id)));
                if id == Some(next_id) {
                    next_id += 1;
                }
                if let Some(market) = market {
                    let last_seen = live.markets.last_seen(market.id).max(market.first_seen);
                    let coin = known.map(|known| known.coin.clone());
                    changed.push((market, last_seen, coin));
                }
            }
        }
        if !changed.is_empty() {
            let saved = durably(&mut self.conn, |db| {
                changed.iter().try_for_each(|(market, last_seen, coin)| {
                    if let Some(coin) = coin.as_ref().filter(|coin| **coin != market.coin) {
                        coin_changed(db, coin, &market.coin, slot)?;
                    }
                    save(db, market, *last_seen)
                })
            });
            if let Err(error) = saved {
                for id in &mut ids {
                    *id = id.filter(|id| *id < first_new);
                }
                return (ids, Err(error.into()));
            }
            let mut live = self.live.write();
            for (market, ..) in changed {
                live.markets.insert(market);
            }
        }
        (ids, Ok(()))
    }

    /// A day that is packed and goes on, because the clock was ahead for a
    /// while, starts from its blocks. Packing it again then loses nothing.
    fn bring_back(&mut self, day: i64) -> Result<(), StoreError> {
        if !self.live.read().days.contains_key(&day) && is_packed(&self.conn, day)? {
            let packed = unpacked(&self.conn, &self.live.read().markets, day)?;
            self.live.write().days.insert(day, packed);
        }
        Ok(())
    }

    fn log(&mut self, day: i64, records: &[u8]) -> Result<(), StoreError> {
        let log = match self.logs.entry(day) {
            std::collections::btree_map::Entry::Occupied(log) => log.into_mut(),
            std::collections::btree_map::Entry::Vacant(free) => {
                free.insert(Log::open(&log::path(&self.folder, day))?)
            }
        };
        Ok(log.append(records)?)
    }

    /// Whether `day` lies in blocks, or would if anything had been recorded.
    fn is_settled(&self, day: i64, now: i64) -> bool {
        is_due(day, now) && !self.live.read().days.contains_key(&day)
    }

    /// Writes an exchange's own past into the minutes that have no value, and
    /// returns how many there were.
    pub fn fill(
        &mut self,
        market: u32,
        field: Field,
        points: &[(i64, f64)],
        now: i64,
    ) -> Result<usize, StoreError> {
        let mut days: BTreeMap<i64, BTreeMap<usize, f32>> = BTreeMap::new();
        for (time, value) in points {
            let value = *value as f32;
            if value.is_finite() && *time <= now {
                let minute = time.rem_euclid(DAY) / MINUTE;
                days.entry(day_of(*time))
                    .or_default()
                    .insert(minute as usize, value);
            }
        }
        let mut written = Vec::new();
        let time = |day: i64, minute: &usize| day * DAY + *minute as i64 * MINUTE;

        let (settled, running): (Vec<_>, Vec<_>) = days
            .into_iter()
            .partition(|(day, _)| self.is_settled(*day, now));
        for (day, mut minutes) in running {
            self.bring_back(day)?;
            if let Some(day) = self.live.read().days.get(&day) {
                minutes.retain(|minute, _| day.get(*minute, market, field).is_nan());
            }
            if minutes.is_empty() {
                continue;
            }
            let mut bytes = Vec::new();
            let mut records = Vec::with_capacity(minutes.len());
            for (minute, value) in &minutes {
                let mut values = [f32::NAN; 5];
                values[field as usize] = *value;
                let record = Record {
                    slot: time(day, minute),
                    filled: true,
                    rows: vec![(market, values)],
                };
                log::encode(&mut bytes, record.slot, true, &record.rows);
                records.push(record);
            }
            self.log(day, &bytes)?;
            let mut live = self.live.write();
            records.iter().for_each(|record| live.apply(record));
            written.extend(minutes.keys().map(|minute| time(day, minute)));
        }

        let encoder = &mut self.encoder;
        transact(&mut self.conn, |db| {
            for (day, mut minutes) in settled {
                let mut values = stored_block(db, market, field, day)?.unwrap_or_else(block::empty);
                minutes.retain(|minute, _| values[*minute].is_nan());
                if minutes.is_empty() {
                    continue;
                }
                let filled = minutes.len() as u16;
                written.extend(minutes.keys().map(|minute| time(day, minute)));
                for (minute, value) in minutes {
                    values[minute] = value;
                }
                store_block(
                    db,
                    encoder,
                    market,
                    field,
                    day,
                    &values,
                    Filled::More(filled),
                )?;
                db.prepare_cached(
                    "INSERT INTO day (day, hours_due, backup_due) VALUES (?1, 1, 1)
                     ON CONFLICT (day) DO UPDATE SET hours_due = 1, backup_due = 1",
                )?
                .execute([day])?;
            }
            db.prepare_cached(
                "INSERT INTO backfill (market, field, oldest) VALUES (?1, ?2, ?3)
                 ON CONFLICT (market, field) DO UPDATE SET
                 oldest = MIN(COALESCE(oldest, ?3), COALESCE(?3, oldest))",
            )?
            .execute((market, field as u8, written.iter().min()))?;
            Ok(())
        })?;
        Ok(written.len())
    }

    /// The unit of amounts that were fetched before any round had one.
    pub fn set_unit(&mut self, market: u32, field: Field, unit: Unit) -> Result<(), StoreError> {
        // Not locked while the disk is busy: others read it on async workers.
        // Only this thread changes it.
        let (mut market, last_seen) = {
            let live = self.live.read();
            let Some(known) = live.markets.get(market) else {
                return Ok(());
            };
            (known.as_ref().clone(), live.markets.last_seen(market))
        };
        match field {
            Field::OpenInterest => market.oi_unit = Some(unit),
            Field::Volume => market.volume_unit = Some(unit),
            _ => return Ok(()),
        }
        durably(&mut self.conn, |db| save(db, &market, last_seen))?;
        self.live.write().markets.insert(market);
        Ok(())
    }

    pub fn failed(&mut self, exchange: String, message: String) {
        self.live.write().errors.insert(exchange, message);
    }

    fn step(&mut self, what: &str, step: impl FnOnce(&mut Self) -> Result<(), StoreError>) {
        if let Err(error) = step(self) {
            tracing::error!(%error, "recorder: {what} failed");
        }
    }

    /// Hourly values and totals of every full hour that has passed.
    fn write_hours(&mut self, now: i64) -> Result<(), StoreError> {
        let Some(oldest) = self.live.read().days.keys().next().copied() else {
            return Ok(());
        };
        let last = hour_of(now - HOUR_GRACE);
        // Further on only if the clock was set back.
        self.next_hour = self.next_hour.min(last + 1);
        for hour in self.next_hour.max(oldest * 24)..=last {
            let at = hour * HOUR;
            let mut lists = Vec::with_capacity(FIELDS.len());
            for field in FIELDS {
                let values = stored_instant(&self.live, &self.conn, field, at)?;
                if values.iter().any(|value| !value.is_nan()) {
                    lists.push((field, values));
                }
            }
            if !lists.is_empty() {
                let instant = Instant::read(&self.live, &self.conn, at)?;
                let live = self.live.read();
                let mut totals = totals::hourly(at, &instant.markets(&live.markets));
                // Before the first round there is only what some exchanges
                // publish of their past: no sum of it compares with later ones.
                let first = live.markets.iter().map(|market| market.first_seen).min();
                if first.is_none_or(|first| at < first) {
                    totals.clear();
                }
                transact(&mut self.conn, |db| {
                    for (field, values) in &lists {
                        store_hour(db, hour, *field, values)?;
                    }
                    for (of, total) in &totals {
                        store_total(db, hour, of, total)?;
                    }
                    save_last_seen(db, &live.markets)
                })?;
            }
            self.next_hour = hour + 1;
        }
        Ok(())
    }

    /// Takes a market whose price has been away from its coin's for an hour
    /// for what it seems to be: another asset with the same name, or another
    /// contract size. Six hours with the coin's price make it that coin again.
    /// Either time counts only on end: without a price it starts anew.
    fn check_prices(&mut self, now: i64) -> Result<(), StoreError> {
        let instant = Instant::read(&self.live, &self.conn, now.div_euclid(MINUTE) * MINUTE)?;
        let mut moved = Vec::new();
        {
            let live = self.live.read();
            let prices = instant.prices(&live.markets);
            // Split markets with a price, by the coin they were split from.
            let mut apart: HashMap<String, Vec<(&Market, f64)>> = HashMap::new();
            for market in live.markets.iter() {
                let price = instant.own_price(market, &prices);
                if let Some((coin, price)) = market.split_from().zip(price) {
                    apart.entry(coin).or_default().push((market, price));
                }
            }
            let mut near = HashMap::new();
            for (coin, markets) in apart {
                // Where all of a coin's markets disagreed, none is left in it.
                let price = prices.of(&coin).or_else(|| {
                    let prices = markets.iter().map(|(_, price)| *price).collect();
                    median(prices).filter(|_| markets.len() > 1)
                });
                let Some(price) = price else { continue };
                for (market, own) in markets {
                    let ratio = own / price;
                    if (ratio - 1.0).abs() > PRICE_TOLERANCE {
                        continue;
                    }
                    let since = self.near_since.get(&market.id).copied().unwrap_or(now);
                    near.insert(market.id, since);
                    if now - since < JOIN_PATIENCE {
                        continue;
                    }
                    tracing::warn!(
                        market = market.identity.market_id,
                        coin,
                        own_coin = market.coin,
                        ratio,
                        "a market's price has been its coin's again: it is that coin"
                    );
                    let coin = coin.clone();
                    let last_seen = live.markets.last_seen(market.id);
                    moved.push((
                        Market {
                            coin,
                            ..market.clone()
                        },
                        last_seen,
                    ));
                }
            }
            self.near_since = near;
            for market in live.markets.iter() {
                let Some(ratio) = instant
                    .own_price(market, &prices)
                    .zip(prices.of(&market.coin))
                    .map(|(own, coin)| own / coin)
                else {
                    self.off_since.remove(&market.id);
                    continue;
                };
                if (ratio - 1.0).abs() <= PRICE_TOLERANCE {
                    self.off_since.remove(&market.id);
                    continue;
                }
                let since = *self.off_since.entry(market.id).or_insert(now);
                if now - since >= PRICE_PATIENCE {
                    let own_coin = market.own_coin();
                    tracing::warn!(
                        market = market.identity.market_id,
                        coin = market.coin,
                        own_coin,
                        ratio,
                        "a market's price is not its coin's: it is now a coin of its own"
                    );
                    let market = Market {
                        coin: own_coin,
                        ..market.as_ref().clone()
                    };
                    let last_seen = live.markets.last_seen(market.id);
                    moved.push((market, last_seen));
                }
            }
        }
        if moved.is_empty() {
            return Ok(());
        }
        transact(&mut self.conn, |db| {
            let live = self.live.read();
            moved.iter().try_for_each(|(market, last_seen)| {
                if let Some(known) = live.markets.get(market.id) {
                    coin_changed(db, &known.coin, &market.coin, now)?;
                }
                save(db, market, *last_seen)
            })
        })?;
        let mut live = self.live.write();
        for (market, _) in moved {
            self.off_since.remove(&market.id);
            self.near_since.remove(&market.id);
            live.markets.insert(market);
        }
        Ok(())
    }

    /// Adds up again what was kept of coins whose markets are others now, a
    /// day's hours at a time. Only coins: over an exchange or everything a
    /// name changes nothing. Hours without totals stay without.
    fn add_up_again(&mut self) -> Result<(), StoreError> {
        let due: Vec<(String, i64)> = self
            .conn
            .prepare_cached("SELECT coin, hour FROM coin_due")?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        let Some(first) = due.iter().map(|(_, hour)| *hour).min() else {
            return Ok(());
        };
        let hours: Vec<i64> = self
            .conn
            .prepare_cached(
                "SELECT hour FROM total WHERE kind = 0 AND key = '' AND hour >= ?1
                 ORDER BY hour LIMIT ?2",
            )?
            .query_map([first, AGAIN_STEP], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        let Some(last) = hours.last().copied() else {
            self.conn.execute("DELETE FROM coin_due", [])?;
            return Ok(());
        };
        let mut sums = Vec::with_capacity(hours.len());
        for hour in hours {
            let at = hour * HOUR;
            let instant = Instant::read(&self.live, &self.conn, at)?;
            let mut totals = totals::hourly(at, &instant.markets(&self.live.read().markets));
            let is_due = |key: &str| due.iter().any(|(coin, from)| coin == key && *from <= hour);
            totals.retain(|(of, _)| matches!(of, Of::Coin(coin) if is_due(coin)));
            sums.push((hour, totals));
        }
        transact(&mut self.conn, |db| {
            let mut delete =
                db.prepare_cached("DELETE FROM total WHERE kind = ?1 AND key = ?2 AND hour = ?3")?;
            for (hour, totals) in &sums {
                for (coin, _) in due.iter().filter(|(_, from)| from <= hour) {
                    let of = Of::Coin(coin.clone());
                    let (kind, key) = of.key();
                    delete.execute((kind, key, hour))?;
                }
                for (of, total) in totals {
                    store_total(db, *hour, of, total)?;
                }
            }
            db.execute("UPDATE coin_due SET hour = ?1 + 1 WHERE hour <= ?1", [last])?;
            db.execute(
                "UPDATE day SET backup_due = 1 WHERE day BETWEEN ?1 AND ?2",
                (day_of(first * HOUR), day_of(last * HOUR)),
            )?;
            Ok(())
        })?;
        Ok(())
    }

    fn pack_due(&mut self, now: i64) -> Result<(), StoreError> {
        let days: Vec<i64> = self.live.read().days.keys().copied().collect();
        for day in days.into_iter().filter(|day| is_due(*day, now)) {
            // Hours are taken from memory only.
            if self.next_hour < (day + 1) * 24 {
                return Err(StoreError::Invalid(format!(
                    "{} waits for its hourly values",
                    log::date(day)
                )));
            }
            self.pack(day)?;
            self.queue_backups()?;
        }
        Ok(())
    }

    /// The days whose only rows are other modules'.
    fn queue_kept(&mut self, now: i64) -> Result<(), StoreError> {
        let live = &self.live;
        let is_running = |day| live.read().days.contains_key(&day);
        if backup::queue(&mut self.conn, day_of(now - PACK_AFTER), is_running)? {
            self.queue_backups()?;
        }
        Ok(())
    }

    fn pack(&mut self, day: i64) -> Result<(), StoreError> {
        let ids: Vec<u32> = self.live.read().markets.iter().map(|m| m.id).collect();
        for ids in ids.chunks(PACK_MARKETS) {
            let live = &self.live;
            let encoder = &mut self.encoder;
            transact(&mut self.conn, |db| {
                for id in ids {
                    let (fields, filled) = {
                        let live = live.read();
                        let Some(values) = live.days.get(&day) else {
                            continue;
                        };
                        (values.market(*id), FIELDS.map(|f| values.filled(*id, f)))
                    };
                    for ((field, values), filled) in FIELDS.into_iter().zip(&fields).zip(filled) {
                        let filled = Filled::All(filled);
                        store_block(db, encoder, *id, field, day, values, filled)?;
                    }
                }
                Ok(())
            })?;
        }
        let live = &self.live;
        // What was fetched after an hour had passed is not in its values yet.
        let hours_due = live.read().days.get(&day).is_some_and(Day::has_filled);
        // Marks the day as packed, for a start before its log is gone.
        durably(&mut self.conn, |db| {
            db.execute(
                "INSERT OR REPLACE INTO day (day, hours_due, backup_due) VALUES (?1, ?2, 1)",
                (day, hours_due),
            )?;
            save_last_seen(db, &live.read().markets)
        })?;
        self.live.write().days.remove(&day);
        self.logs.remove(&day);
        let day = log::date(day);
        tracing::info!(day, "packed a day");
        Ok(())
    }

    fn queue_backups(&mut self) -> Result<(), StoreError> {
        self.backups = self
            .conn
            .prepare("SELECT day FROM day WHERE backup_due = 1 ORDER BY day")?
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(())
    }

    /// Writes one backup file a minute, newest day first, and then deletes
    /// that day's log.
    fn back_up(&mut self, now: i64) -> Result<(), StoreError> {
        // One that goes on is packed and copied again.
        let goes_on = |day: &i64| self.live.read().days.contains_key(day);
        let Some(place) = self.backups.iter().rposition(|day| !goes_on(day)) else {
            return Ok(());
        };
        let day = self.backups[place];
        let hours_due: Option<bool> = self
            .conn
            .query_row("SELECT hours_due FROM day WHERE day = ?1", [day], |row| {
                row.get(0)
            })
            .optional()?;
        if hours_due == Some(true) {
            self.complete_hours(day)?;
        }
        backup::write(&mut self.conn, &self.folder, day)?;
        self.conn.execute(
            "UPDATE day SET backup_due = 0, backed_up_at = ?2 WHERE day = ?1",
            (day, now),
        )?;
        match std::fs::remove_file(log::path(&self.folder, day)) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error.into()),
            _ => {}
        }
        self.backups.remove(place);
        Ok(())
    }

    /// One fetched day a minute, in turn, while the fetch goes on.
    fn complete_fetched_day(&mut self) -> Result<(), StoreError> {
        let day: Option<i64> = self
            .conn
            .query_row(
                "SELECT day FROM day WHERE hours_due = 1 ORDER BY day <= ?1, day LIMIT 1",
                [self.completed],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(day) = day {
            self.complete_hours(day)?;
            self.completed = day;
        }
        Ok(())
    }

    /// Adds what was fetched into a packed day to its hourly values. Totals
    /// stay as they were recorded: a sum over the exchanges that happen to
    /// publish a past would not compare with one over all.
    fn complete_hours(&mut self, day: i64) -> Result<(), StoreError> {
        let ids: Vec<u32> = self.live.read().markets.iter().map(|m| m.id).collect();
        let length = ids.last().map_or(0, |id| *id as usize + 1);
        for field in FIELDS {
            let mut hours = Vec::with_capacity(24);
            for hour in day * 24..(day + 1) * 24 {
                let mut values = vec![f32::NAN; length];
                read_hour(&self.conn, field, hour, &mut values)?;
                hours.push((values, false));
            }
            for id in &ids {
                let Some(minutes) = stored_block(&self.conn, *id, field, day)? else {
                    continue;
                };
                for (hour, (values, changed)) in hours.iter_mut().enumerate() {
                    let value = &mut values[*id as usize];
                    if value.is_nan() {
                        let last = hour * 60;
                        let window = &minutes[last.saturating_sub(9)..=last];
                        if let Some(found) = window.iter().rev().find(|v| !v.is_nan()) {
                            *value = *found;
                            *changed = true;
                        }
                    }
                }
            }
            transact(&mut self.conn, |db| {
                for (hour, (values, changed)) in hours.iter().enumerate() {
                    if *changed {
                        store_hour(db, day * 24 + hour as i64, field, values)?;
                    }
                }
                Ok(())
            })?;
        }
        self.conn
            .execute("UPDATE day SET hours_due = 0 WHERE day = ?1", [day])?;
        Ok(())
    }

    /// Every Sunday SQLite reads the whole file. That takes minutes once it is
    /// large, so a thread of its own does it.
    fn check_weekly(&mut self, now: i64) -> Result<(), StoreError> {
        let day = day_of(now);
        // 1970 began on a Thursday.
        let sunday = (day + 4).rem_euclid(7) == 0;
        if !sunday || now < day * DAY + PACK_AFTER {
            return Ok(());
        }
        let checked: Option<i64> = self
            .conn
            .query_row(
                "SELECT value FROM meta WHERE key = 'quick_check'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        if checked.is_some_and(|at| day_of(at) == day) {
            return Ok(());
        }
        self.conn.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES ('quick_check', ?1)",
            [now],
        )?;
        let path = self.folder.join(DATABASE);
        std::thread::Builder::new()
            .name("recorder-check".into())
            .spawn(move || match quick_check(&path) {
                Ok(()) => tracing::info!("the recorder's database is sound"),
                Err(error) => tracing::error!(error, "the recorder's database is damaged"),
            })?;
        Ok(())
    }

    fn work_out_figures(&mut self, now: i64) -> Result<(), StoreError> {
        let mut figures = figures(&self.live, &self.conn, &self.conn, &mut self.scanner, now)?;
        figures.database_bytes = super::database_bytes(&self.folder);
        self.figures.send_replace(Some(Arc::new(figures)));
        Ok(())
    }

    pub fn close(&mut self) {
        self.step("the last write", |writer| {
            let live = writer.live.read();
            Ok(transact(&mut writer.conn, |db| {
                save_last_seen(db, &live.markets)
            })?)
        });
    }
}

impl Engine for Writer {
    fn tick(&mut self, now: i64) {
        self.live.write().forget_minutes_before(now - DAY);
        self.step("writing hourly values", |w| w.write_hours(now));
        self.step("comparing prices", |w| w.check_prices(now));
        self.step("adding up totals again", Self::add_up_again);
        self.step("packing", |w| w.pack_due(now));
        self.step("queueing backups", |w| w.queue_kept(now));
        self.step("completing a fetched day", Self::complete_fetched_day);
        self.step("a backup", |w| w.back_up(now));
        self.step("the weekly check", |w| w.check_weekly(now));
        self.step("working out the figures", |w| w.work_out_figures(now));
    }
}

fn is_due(day: i64, now: i64) -> bool {
    now >= (day + 1) * DAY + PACK_AFTER
}

/// A packed day as it was in memory.
fn unpacked(conn: &Connection, markets: &Markets, day: i64) -> rusqlite::Result<Day> {
    let mut unpacked = Day::new();
    let mut query = conn.prepare_cached(
        "SELECT data, filled FROM block WHERE market = ?1 AND field = ?2 AND day = ?3",
    )?;
    for market in markets.iter() {
        for field in FIELDS {
            let mut rows = query.query((market.id, field as u8, day))?;
            if let Some(row) = rows.next()? {
                let values = unpack(row.get_ref(0)?.as_blob()?)?;
                unpacked.take_block(market.id, markets.len(), field, &values, row.get(1)?);
            }
        }
    }
    Ok(unpacked)
}

fn is_packed(conn: &Connection, day: i64) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM day WHERE day = ?1)",
        [day],
        |row| row.get(0),
    )
}

/// Minutes from an exchange's history: all in the block, or those added now.
enum Filled {
    All(u16),
    More(u16),
}

fn store_block(
    db: &Transaction,
    encoder: &mut block::Encoder,
    market: u32,
    field: Field,
    day: i64,
    values: &[f32; MINUTES],
    filled: Filled,
) -> rusqlite::Result<()> {
    let data = encoder
        .encode(values)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(error.into()))?;
    if let Some(data) = data {
        let (filled, before) = match filled {
            Filled::All(filled) => (filled, 0),
            Filled::More(filled) => (filled, 1),
        };
        db.prepare_cached(
            "INSERT INTO block (market, field, day, filled, data) VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT (market, field, day) DO UPDATE SET
             filled = filled * ?6 + ?4, data = ?5",
        )?
        .execute((market, field as u8, day, filled, data, before))?;
    }
    Ok(())
}

fn store_total(db: &Transaction, hour: i64, of: &Of, total: &Total) -> rusqlite::Result<()> {
    let (kind, key) = of.key();
    db.prepare_cached(
        "INSERT OR REPLACE INTO total (kind, key, hour, oi_usd, volume_usd, funding, markets)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
    )?
    .execute((
        kind,
        key,
        hour,
        total.oi_usd,
        total.volume_usd,
        total.funding,
        total.markets,
    ))?;
    Ok(())
}

/// A market of one coin is one of another now: both have other totals.
fn coin_changed(db: &Transaction, before: &str, after: &str, now: i64) -> rusqlite::Result<()> {
    let mut insert =
        db.prepare_cached("INSERT OR REPLACE INTO coin_due (coin, hour) VALUES (?1, ?2)")?;
    for coin in [before, after] {
        insert.execute((coin, hour_of(now) - AGAIN_HOURS))?;
    }
    Ok(())
}

fn store_hour(db: &Transaction, hour: i64, field: Field, values: &[f32]) -> rusqlite::Result<()> {
    let data: Vec<u8> = values
        .iter()
        .flat_map(|value| value.to_le_bytes())
        .collect();
    db.prepare_cached("INSERT OR REPLACE INTO hourly (hour, field, data) VALUES (?1, ?2, ?3)")?
        .execute((hour, field as u8, data))?;
    Ok(())
}

fn save_last_seen(db: &Transaction, markets: &Markets) -> rusqlite::Result<()> {
    let mut update =
        db.prepare_cached("UPDATE market SET last_seen = ?2 WHERE id = ?1 AND last_seen < ?2")?;
    for market in markets.iter() {
        update.execute((market.id, markets.last_seen(market.id)))?;
    }
    Ok(())
}

pub(super) fn quick_check(path: &Path) -> Result<(), String> {
    let found: String = open_read_only(path)
        .and_then(|conn| conn.query_row("PRAGMA quick_check(1)", [], |row| row.get(0)))
        .map_err(|error| error.to_string())?;
    if found == "ok" {
        Ok(())
    } else {
        Err(found)
    }
}
