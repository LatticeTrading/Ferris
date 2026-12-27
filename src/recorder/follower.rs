//! Reads what another process records: its database, and its logs as they
//! grow. It takes no lock, writes nothing and cuts nothing off.

use std::{collections::HashMap, path::PathBuf, sync::Arc};

use parking_lot::RwLock;
use rusqlite::Connection;
use tokio::sync::watch;

use super::{
    figures::{figures, Figures},
    live::Live,
    log,
    market::Markets,
    store::{open_read_only, StoreError, DATABASE},
    unusual::Scanner,
    Engine, DAY,
};

pub(super) struct Follower {
    folder: PathBuf,
    conn: Connection,
    /// This server's own file, where its own job reads the books.
    books: Option<Connection>,
    live: Arc<RwLock<Live>>,
    figures: watch::Sender<Option<Arc<Figures>>>,
    scanner: Scanner,
    /// How far each day's log has been read.
    read: HashMap<i64, u64>,
}

impl Follower {
    pub fn open(
        folder: PathBuf,
        books: Option<PathBuf>,
        live: Arc<RwLock<Live>>,
        figures: watch::Sender<Option<Arc<Figures>>>,
        now: i64,
    ) -> Result<Self, StoreError> {
        let mut follower = Self {
            conn: open_read_only(&folder.join(DATABASE))?,
            books: books
                .map(|folder| open_read_only(&folder.join(DATABASE)))
                .transpose()?,
            folder,
            live,
            figures,
            scanner: Scanner::default(),
            read: HashMap::new(),
        };
        follower.follow()?;
        follower.live.write().load_minutes(&follower.conn, now)?;
        Ok(follower)
    }

    /// Takes the complete records that are new since the last call.
    pub fn follow(&mut self) -> Result<(), StoreError> {
        let mut live = self.live.write();
        // A coin may have been split since, or an amount got its unit.
        reload_markets(&mut live, &self.conn)?;
        let logs = log::dated_files(&self.folder, "log")?;
        for (day, path) in &logs {
            let from = self.read.get(day).copied().unwrap_or(0);
            let mut reloaded = Ok(());
            let end = log::read(path, from, |record| {
                // A market is in the database before it is in a log.
                let mut ids = record.rows.iter().map(|(id, _)| *id);
                if reloaded.is_ok() && ids.any(|id| live.markets.get(id).is_none()) {
                    reloaded = reload_markets(&mut live, &self.conn);
                }
                live.apply(&record);
            });
            match end {
                // A torn end is a record that is still being written.
                Ok(end) => self.read.insert(*day, end.at),
                // Packed and deleted since the folder was listed.
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            reloaded?;
        }
        // A day whose log is gone lies in blocks.
        let is_logged = |day: &i64| logs.iter().any(|(logged, _)| logged == day);
        live.days.retain(|day, _| is_logged(day));
        self.read.retain(|day, _| is_logged(day));
        Ok(())
    }

    fn work_out_figures(&mut self, now: i64) -> Result<(), StoreError> {
        let books = self.books.as_ref().unwrap_or(&self.conn);
        let mut figures = figures(&self.live, &self.conn, books, &mut self.scanner, now)?;
        figures.database_bytes = super::database_bytes(&self.folder);
        self.figures.send_replace(Some(Arc::new(figures)));
        Ok(())
    }
}

fn reload_markets(live: &mut Live, conn: &Connection) -> rusqlite::Result<()> {
    let markets = Markets::load(conn)?;
    let before = std::mem::replace(&mut live.markets, markets);
    for market in before.iter() {
        live.markets.seen(market.id, before.last_seen(market.id));
    }
    Ok(())
}

impl Engine for Follower {
    fn tick(&mut self, now: i64) {
        self.live.write().forget_minutes_before(now - DAY);
        for result in [self.follow(), self.work_out_figures(now)] {
            if let Err(error) = result {
                tracing::error!(%error, "following the recorder failed");
            }
        }
    }
}
