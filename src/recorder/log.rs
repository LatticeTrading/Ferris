//! The running day on disk: one file per UTC day, one record per round.
//!
//! A record is the minute, the number of rows, a checksum and the rows, each a
//! market's id and its five values. It counts only once it is complete, so a
//! reader never needs to know whether the writer is done.

use std::{
    fs::File,
    io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
};

use chrono::{DateTime, NaiveDate};
use flate2::Crc;

use super::{DAY, MINUTE};

pub(super) type Row = (u32, [f32; 5]);

const HEADER: usize = 12;
const ROW: usize = 24;
/// In the row count: the values came from an exchange's history.
const FILLED: u32 = 1 << 31;
/// No exchange lists nearly as many markets; a larger count is damage.
const MAX_ROWS: u32 = 1 << 20;
/// What a full disk may hold back in memory: about four hours of rounds.
const MAX_PENDING: usize = 32 << 20;

pub(super) struct Record {
    pub slot: i64,
    pub filled: bool,
    pub rows: Vec<Row>,
}

pub(super) fn encode(out: &mut Vec<u8>, slot: i64, filled: bool, rows: &[Row]) {
    let start = out.len();
    let flag = if filled { FILLED } else { 0 };
    out.extend(((slot / MINUTE) as u32).to_le_bytes());
    out.extend((rows.len() as u32 | flag).to_le_bytes());
    out.extend([0; 4]);
    for (market, values) in rows {
        out.extend(market.to_le_bytes());
        for value in values {
            out.extend(value.to_le_bytes());
        }
    }
    let sum = checksum(&out[start..start + 8], &out[start + HEADER..]);
    out[start + 8..start + HEADER].copy_from_slice(&sum.to_le_bytes());
}

fn checksum(head: &[u8], rows: &[u8]) -> u32 {
    let mut crc = Crc::new();
    crc.update(head);
    crc.update(rows);
    crc.sum()
}

/// Where the complete records end, and whether anything follows them.
pub(super) struct End {
    pub at: u64,
    pub torn: bool,
}

/// Hands over every complete record from byte `from` on.
pub(super) fn read(path: &Path, from: u64, mut each: impl FnMut(Record)) -> io::Result<End> {
    records(path, from, |head, body, is_sound| {
        if is_sound {
            let (slot, filled) = described(head);
            let rows = body.chunks_exact(ROW).map(row).collect();
            each(Record { slot, filled, rows });
        }
        Ok(())
    })
}

/// Copies a log to `new`, byte for byte but for the values `change` sets: it
/// gets the minute, the market and its values. The copy is on the disk when
/// this returns.
pub(super) fn rewrite(
    path: &Path,
    new: &Path,
    mut change: impl FnMut(i64, u32, &mut [f32; 5]),
) -> io::Result<()> {
    let mut out = BufWriter::with_capacity(1 << 18, File::create(new)?);
    let end = records(path, 0, |head, body, is_sound| {
        if is_sound {
            let (slot, _) = described(head);
            for bytes in body.chunks_exact_mut(ROW) {
                let (market, mut values) = row(bytes);
                change(slot, market, &mut values);
                for (bytes, value) in bytes[4..].chunks_exact_mut(4).zip(values) {
                    bytes.copy_from_slice(&value.to_le_bytes());
                }
            }
            let sum = checksum(&head[..8], body);
            head[8..].copy_from_slice(&sum.to_le_bytes());
        }
        out.write_all(head)?;
        out.write_all(body)
    })?;
    let mut torn = File::open(path)?;
    torn.seek(SeekFrom::Start(end.at))?;
    io::copy(&mut torn, &mut out)?;
    out.into_inner()?.sync_all()
}

/// The minute of a record, and whether its values were fetched.
fn described(head: &[u8; HEADER]) -> (i64, bool) {
    let word = |i: usize| u32::from_le_bytes(head[i..i + 4].try_into().expect("four bytes"));
    (i64::from(word(0)) * MINUTE, word(4) & FILLED != 0)
}

fn row(bytes: &[u8]) -> Row {
    let word = |i: usize| bytes[4 * i..4 * i + 4].try_into().expect("four bytes");
    (
        u32::from_le_bytes(word(0)),
        [1, 2, 3, 4, 5].map(|i| f32::from_le_bytes(word(i))),
    )
}

/// Hands over every record that is all there: its head, its rows and whether
/// the checksum fits.
fn records(
    path: &Path,
    from: u64,
    mut each: impl FnMut(&mut [u8; HEADER], &mut [u8], bool) -> io::Result<()>,
) -> io::Result<End> {
    let file = File::open(path)?;
    // Whatever is appended from here on waits for the next read.
    let len = file.metadata()?.len();
    let mut file = BufReader::with_capacity(1 << 18, file);
    file.seek(SeekFrom::Start(from))?;
    let mut at = from;
    let mut body = Vec::new();
    loop {
        let left = len.saturating_sub(at);
        if left < HEADER as u64 {
            return Ok(End { at, torn: left > 0 });
        }
        let mut head = [0; HEADER];
        file.read_exact(&mut head)?;
        let [count, sum] =
            [4, 8].map(|i| u32::from_le_bytes(head[i..i + 4].try_into().expect("four bytes")));
        let rows = count & !FILLED;
        let size = HEADER as u64 + u64::from(rows) * ROW as u64;
        if rows > MAX_ROWS || size > left {
            return Ok(End { at, torn: true });
        }
        body.resize(size as usize - HEADER, 0);
        file.read_exact(&mut body)?;
        let is_sound = checksum(&head[..8], &body) == sum;
        if !is_sound {
            if size == left {
                return Ok(End { at, torn: true });
            }
            tracing::error!(path = %path.display(), at, "skipped a damaged round");
        }
        at += size;
        each(&mut head, &mut body, is_sound)?;
    }
}

/// Ends a log at byte `at` and returns how much was behind it. That is kept in
/// a file of its own: damage inside a log can look like a torn end.
pub(super) fn cut(path: &Path, at: u64) -> io::Result<u64> {
    let mut file = File::options().read(true).write(true).open(path)?;
    let bytes = file.metadata()?.len() - at;
    file.seek(SeekFrom::Start(at))?;
    let mut kept = path.as_os_str().to_owned();
    kept.push(".torn");
    let copied = File::options()
        .create(true)
        .append(true)
        .open(&kept)
        .and_then(|mut kept| {
            io::copy(&mut file, &mut kept)?;
            kept.sync_all()
        });
    // A full disk must not keep the recorder from starting.
    if let Err(error) = copied {
        tracing::error!(%error, path = %path.display(), bytes, "the end of a log is lost");
    }
    file.set_len(at)?;
    file.sync_all()?;
    Ok(bytes)
}

pub(super) struct Log {
    file: File,
    /// End of the last record known to be on disk.
    len: u64,
    /// Records the disk refused so far. They go out with the next one.
    pending: Vec<u8>,
}

impl Log {
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        if let Some(folder) = path.parent() {
            File::open(folder)?.sync_all()?;
        }
        Ok(Self {
            len: file.metadata()?.len(),
            file,
            pending: Vec::new(),
        })
    }

    pub fn append(&mut self, records: &[u8]) -> io::Result<()> {
        if self.pending.len() + records.len() > MAX_PENDING {
            self.pending.clear();
            self.file.set_len(self.len)?;
        }
        // Always from the last good end: this covers whatever part of the
        // pending records an attempt left behind.
        self.pending.extend_from_slice(records);
        self.file.write_all_at(&self.pending, self.len)?;
        self.file.sync_data()?;
        self.len += self.pending.len() as u64;
        self.pending.clear();
        Ok(())
    }

    /// As an append that failed halfway.
    #[cfg(test)]
    pub fn refuse(&mut self, records: &[u8]) {
        self.pending.extend_from_slice(records);
        let half = &self.pending[..self.pending.len() / 2];
        self.file.write_all_at(half, self.len).unwrap();
    }
}

pub(super) fn date(day: i64) -> String {
    DateTime::from_timestamp_millis(day * DAY)
        .expect("a recorded day is a date")
        .format("%Y-%m-%d")
        .to_string()
}

pub(super) fn path(folder: &Path, day: i64) -> PathBuf {
    folder.join(format!("{}.log", date(day)))
}

/// The files named after a day in `folder`, oldest first.
pub(super) fn dated_files(folder: &Path, extension: &str) -> io::Result<Vec<(i64, PathBuf)>> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(folder)? {
        let path = entry?.path();
        if path.extension().and_then(|e| e.to_str()) != Some(extension) {
            continue;
        }
        let day = path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .and_then(|stem| NaiveDate::parse_from_str(stem, "%Y-%m-%d").ok())
            .and_then(|date| date.and_hms_opt(0, 0, 0))
            .map(|midnight| midnight.and_utc().timestamp_millis() / DAY);
        if let Some(day) = day {
            files.push((day, path));
        }
    }
    files.sort_unstable();
    Ok(files)
}
