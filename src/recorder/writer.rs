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
    backup, block, day_of,
    figures::{figures, Figures, Instant},
    hour_of,
    live::{stored_block, Live},
    log::{self, Log, Record, Row},
    market::{described, save, Market, Markets, Unit},
    read::{read_hour, stored_instant},
    store::{durably, open_read_only, open_writable, transact, StoreError, DATABASE},
    totals, Engine, Field, Round, DAY, FIELDS, HOUR, MINUTE, MINUTES,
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
const LOCK: &str = "recorder.lock";

pub(super) struct Writer {
    folder: PathBuf,
    conn: Connection,
    live: Arc<RwLock<Live>>,
    figures: watch::Sender<Option<Arc<Figures>>>,
    /// Logs of the days in memory.
    logs: BTreeMap<i64, Log>,
    encoder: block::Encoder,
    /// Receipt time of the last value stored, by market and field.
    received: Vec<[i64; 5]>,
    /// Since when a market's price has been away from its coin's.
    off_since: HashMap<u32, i64>,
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
            logs: BTreeMap::new(),
            encoder: block::Encoder::new()?,
            received: Vec::new(),
            off_since: HashMap::new(),
            next_hour: last_hour.map_or(0, |hour| hour + 1),
            backups: Vec::new(),
            completed: 0,
            _lock: lock,
        };
        writer.replay(now)?;
        writer.queue_backups()?;
        Ok(writer)
    }

    pub fn database(&mut self) -> &mut Connection {
        &mut self.conn
    }

    /// Brings back what the last process had in memory.
    fn replay(&mut self, now: i64) -> Result<(), StoreError> {
        let mut live = self.live.write();
        live.markets = Markets::load(&self.conn)?;
        for (day, path) in log::dated_files(&self.folder, "log")? {
            // Packed already; its backup is still to be written.
            if is_packed(&self.conn, day)? {
                continue;
            }
            let end = log::read(&path, 0, |record| live.apply(&record))?;
            if end.torn {
                let file = File::options().write(true).open(&path)?;
                let torn = file.metadata()?.len() - end.at;
                file.set_len(end.at)?;
                file.sync_all()?;
                tracing::warn!(path = %path.display(), bytes = torn, "cut off a torn last round");
            }
            self.logs.insert(day, Log::open(&path)?);
        }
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
        let ids = self.identify(round, slot)?;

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
                    let Some(reading) = reading.filter(|r| r.received_at > *received) else {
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
            return Ok(0);
        }
        let stored = rows.len();
        let mut bytes = Vec::new();
        log::encode(&mut bytes, slot, false, &rows);
        let logged = self.log(day_of(slot), &bytes);
        // A full disk loses the log, not the running day.
        self.live.write().apply(&Record {
            slot,
            filled: false,
            rows,
        });
        logged.map(|()| stored)
    }

    /// The id of each row's market. New and changed ones go to the database
    /// first: the log knows markets by their id only.
    fn identify(&mut self, round: &Round, slot: i64) -> Result<Vec<Option<u32>>, StoreError> {
        let mut ids = Vec::with_capacity(round.rows.len());
        let mut changed = Vec::new();
        {
            let live = self.live.read();
            let mut next_id = live.markets.next_id();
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
                    changed.push((market, last_seen));
                }
            }
        }
        if !changed.is_empty() {
            durably(&mut self.conn, |db| {
                changed
                    .iter()
                    .try_for_each(|(market, last_seen)| save(db, market, *last_seen))
            })?;
            let mut live = self.live.write();
            for (market, _) in changed {
                live.markets.insert(market);
            }
        }
        Ok(ids)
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
        let mut live = self.live.write();
        let Some(known) = live.markets.get(market) else {
            return Ok(());
        };
        let mut market = known.as_ref().clone();
        match field {
            Field::OpenInterest => market.oi_unit = Some(unit),
            Field::Volume => market.volume_unit = Some(unit),
            _ => return Ok(()),
        }
        let last_seen = live.markets.last_seen(market.id);
        durably(&mut self.conn, |db| save(db, &market, last_seen))?;
        live.markets.insert(market);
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
                let totals = totals::hourly(at, &instant.markets(&live.markets));
                transact(&mut self.conn, |db| {
                    for (field, values) in &lists {
                        store_hour(db, hour, *field, values)?;
                    }
                    let mut insert = db.prepare_cached(
                        "INSERT OR REPLACE INTO total
                         (kind, key, hour, oi_usd, volume_usd, funding, markets)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    )?;
                    for (of, total) in &totals {
                        let (kind, key) = of.key();
                        insert.execute((
                            kind,
                            key,
                            hour,
                            total.oi_usd,
                            total.volume_usd,
                            total.funding,
                            total.markets,
                        ))?;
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
    /// contract size.
    fn check_prices(&mut self, now: i64) -> Result<(), StoreError> {
        let instant = Instant::read(&self.live, &self.conn, now.div_euclid(MINUTE) * MINUTE)?;
        let mut split = Vec::new();
        {
            let live = self.live.read();
            let prices = instant.prices(&live.markets);
            for market in live.markets.iter() {
                let Some(ratio) = instant
                    .own_price(market, &prices)
                    .zip(prices.of(&market.coin))
                    .map(|(own, coin)| own / coin)
                else {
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
                    split.push((market, last_seen));
                }
            }
        }
        if split.is_empty() {
            return Ok(());
        }
        transact(&mut self.conn, |db| {
            split
                .iter()
                .try_for_each(|(market, last_seen)| save(db, market, *last_seen))
        })?;
        let mut live = self.live.write();
        for (market, _) in split {
            self.off_since.remove(&market.id);
            live.markets.insert(market);
        }
        Ok(())
    }

    fn pack_due(&mut self, now: i64) -> Result<(), StoreError> {
        let days: Vec<i64> = self.live.read().days.keys().copied().collect();
        for day in days.into_iter().filter(|day| is_due(*day, now)) {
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
        // Marks the day as packed, for a start before its log is gone.
        durably(&mut self.conn, |db| {
            db.execute(
                "INSERT OR REPLACE INTO day (day, hours_due, backup_due) VALUES (?1, 0, 1)",
                [day],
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
        let Some(day) = self.backups.last().copied() else {
            return Ok(());
        };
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
        self.backups.pop();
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
        let mut figures = figures(&self.live, &self.conn, &self.conn, now)?;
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
