//! Lighter's trades of a day, from the public blockchain files on Amazon S3:
//! `date=YYYY-MM-DD/trades.parquet`, 156 to 249 MB, there by about 07:04 UTC of
//! the next day.
//!
//! Of the 43 columns eight are needed, a seventh of the bytes. So the file on
//! the disk has its full length but only those columns in it, each at its
//! place, and the Parquet reader notices no difference.

use std::{
    fs::File,
    future::Future,
    io,
    ops::Range,
    os::unix::fs::FileExt,
    path::Path,
    time::{Duration, Instant},
};

use anyhow::{bail, ensure, Context};
use parquet::{
    column::reader::ColumnReader,
    data_type::DataType,
    file::reader::{FileReader, SerializedFileReader},
};
use reqwest::{header, StatusCode};
use tokio::runtime::Handle;

use super::book::Trade;
use crate::census::Stop;

const NEEDED: [&str; 8] = [
    "id",
    "public_market_index",
    "size",
    "ask_account_id",
    "bid_account_id",
    "is_maker_ask",
    "taker_position_size_before",
    "maker_position_size_before",
];
/// Holds the list of columns, some 20 KB, in one request.
const TAIL: u64 = 128 * 1024;
const BATCH: usize = 8_192;
/// Bytes a second, so that viewers never notice.
const PACE: f64 = 10_000_000.0;
const SILENCE: Duration = Duration::from_secs(30);

/// What one day's file cost.
#[derive(Debug, Default)]
pub(super) struct Cost {
    pub bytes: u64,
    pub trades: usize,
    pub took: Duration,
}

/// Reads one file. Blocks, so it needs a thread of its own.
pub(super) struct Reader<'a> {
    pub http: &'a reqwest::Client,
    pub runtime: Handle,
    pub stop: Stop,
    pub url: String,
}

impl Reader<'_> {
    /// Gives all trades of the file to `take`, in the order of the file.
    /// `None`: there is no such file.
    pub fn read(
        mut self,
        folder: &Path,
        mut take: impl FnMut(&[Trade]),
    ) -> anyhow::Result<Option<Cost>> {
        let start = Instant::now();
        let mut cost = Cost::default();
        let file = nameless(folder).context("no temporary file")?;
        if !self.download(&file, &mut cost)? {
            return Ok(None);
        }
        cost.trades = trades(file, |batch| take(batch))?;
        cost.took = start.elapsed();
        Ok(Some(cost))
    }

    fn download(&mut self, file: &File, cost: &mut Cost) -> anyhow::Result<bool> {
        let request = self.http.get(&self.url);
        let tail = request.header(header::RANGE, format!("bytes=-{TAIL}"));
        let tail = self.wait(tail.send())??;
        if tail.status() == StatusCode::NOT_FOUND {
            return Ok(false);
        }
        ensure!(
            tail.status() == StatusCode::PARTIAL_CONTENT,
            "HTTP {}",
            tail.status()
        );
        // `bytes 100-199/200`
        let place = tail
            .headers()
            .get(header::CONTENT_RANGE)
            .and_then(|it| it.to_str().ok());
        let place = place.and_then(|it| it.strip_prefix("bytes ")?.split_once('/'));
        let (from, length) = place.context("no Content-Range")?;
        let from: u64 = from.split('-').next().unwrap_or_default().parse()?;
        let length: u64 = length.parse()?;
        // Of the same file, should it be replaced meanwhile.
        let tag = tail.headers().get(header::ETAG).cloned();
        file.set_len(length)?;
        self.store(tail, file, from..length, cost)?;

        let mut end = [0; 8];
        file.read_exact_at(&mut end, length.saturating_sub(8))?;
        ensure!(&end[4..] == b"PAR1", "no Parquet file");
        let list = u64::from(u32::from_le_bytes(end[..4].try_into().unwrap())) + 8;
        ensure!(list <= length, "a broken Parquet file");
        if length - list < from {
            self.range(file, length - list..from, &tag, cost)?;
        }
        for range in columns(file, from)? {
            self.range(file, range, &tag, cost)?;
        }
        Ok(true)
    }

    fn range(
        &mut self,
        file: &File,
        range: Range<u64>,
        tag: &Option<header::HeaderValue>,
        cost: &mut Cost,
    ) -> anyhow::Result<()> {
        let bytes = format!("bytes={}-{}", range.start, range.end - 1);
        let mut request = self.http.get(&self.url).header(header::RANGE, bytes);
        if let Some(tag) = tag {
            request = request.header(header::IF_MATCH, tag);
        }
        let answer = self.wait(request.send())??;
        ensure!(
            answer.status() == StatusCode::PARTIAL_CONTENT,
            "HTTP {}",
            answer.status()
        );
        self.store(answer, file, range, cost)
    }

    /// Writes an answer to its place, no faster than [`PACE`].
    fn store(
        &mut self,
        mut answer: reqwest::Response,
        file: &File,
        range: Range<u64>,
        cost: &mut Cost,
    ) -> anyhow::Result<()> {
        let start = Instant::now();
        let mut at = range.start;
        while let Some(bytes) = self.wait(answer.chunk())?? {
            ensure!(
                at + bytes.len() as u64 <= range.end,
                "a longer answer than asked for"
            );
            file.write_all_at(&bytes, at)?;
            at += bytes.len() as u64;
            cost.bytes += bytes.len() as u64;
            let due = Duration::from_secs_f64((at - range.start) as f64 / PACE);
            if let Some(early) = due.checked_sub(start.elapsed()) {
                self.wait(async move { tokio::time::sleep(early).await })?;
            }
        }
        ensure!(at == range.end, "the answer ended early");
        Ok(())
    }

    fn wait<T>(&mut self, what: impl Future<Output = T>) -> anyhow::Result<T> {
        let Self { runtime, stop, .. } = self;
        runtime.block_on(async {
            tokio::select! {
                () = stop.stopped() => bail!("the server stops"),
                done = tokio::time::timeout(SILENCE, what) => done.context("no answer"),
            }
        })
    }
}

/// A file without a name is gone with its last user, a killed process included.
fn nameless(folder: &Path) -> io::Result<File> {
    std::fs::create_dir_all(folder)?;
    let path = folder.join("lighter-trades.tmp");
    let file = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&path)?;
    std::fs::remove_file(path)?;
    Ok(file)
}

fn needed(file: &SerializedFileReader<File>) -> anyhow::Result<[usize; NEEDED.len()]> {
    let columns = file.metadata().file_metadata().schema_descr().columns();
    let mut places = [0; NEEDED.len()];
    for (place, name) in places.iter_mut().zip(NEEDED) {
        let found = columns.iter().position(|column| column.name() == name);
        *place = found.with_context(|| format!("no column {name}"))?;
    }
    Ok(places)
}

/// Where the needed columns lie before `end`, neighbours joined.
fn columns(file: &File, end: u64) -> anyhow::Result<Vec<Range<u64>>> {
    let file = SerializedFileReader::new(file.try_clone()?)?;
    let needed = needed(&file)?;
    let mut ranges = Vec::new();
    for group in file.metadata().row_groups() {
        for column in needed {
            let (start, length) = group.column(column).byte_range();
            ranges.push(start..(start + length).min(end));
        }
    }
    ranges.retain(|range| !range.is_empty());
    ranges.sort_unstable_by_key(|range| range.start);
    ranges.dedup_by(|next, range| {
        let is_neighbour = next.start <= range.end;
        if is_neighbour {
            range.end = range.end.max(next.end);
        }
        is_neighbour
    });
    Ok(ranges)
}

/// Gives the trades to `take` in batches and returns how many there were.
fn trades(file: File, mut take: impl FnMut(&[Trade])) -> anyhow::Result<usize> {
    let file = SerializedFileReader::new(file)?;
    let needed = needed(&file)?;
    let mut count = 0;
    let mut batch = Vec::with_capacity(BATCH);
    let mut columns: [Vec<i64>; NEEDED.len()] = Default::default();
    for group in 0..file.num_row_groups() {
        let group = file.get_row_group(group)?;
        let mut readers = Vec::with_capacity(NEEDED.len());
        for column in needed {
            readers.push(group.get_column_reader(column)?);
        }
        let mut left = usize::try_from(group.metadata().num_rows())?;
        while left > 0 {
            let rows = left.min(BATCH);
            for ((reader, column), name) in readers.iter_mut().zip(&mut columns).zip(NEEDED) {
                fill(reader, rows, column).with_context(|| format!("column {name}"))?;
            }
            batch.clear();
            for row in 0..rows {
                batch.push(Trade {
                    id: columns[0][row],
                    // Ids of the venue are far smaller.
                    market: u32::try_from(columns[1][row])?,
                    size: columns[2][row],
                    seller: columns[3][row],
                    buyer: columns[4][row],
                    maker_sells: columns[5][row] != 0,
                    taker_before: columns[6][row],
                    maker_before: columns[7][row],
                });
            }
            take(&batch);
            count += rows;
            left -= rows;
        }
    }
    Ok(count)
}

/// Reads the next `rows` values of a column. Missing ones would be positions
/// nobody knows, so a file with any is refused.
fn fill(reader: &mut ColumnReader, rows: usize, out: &mut Vec<i64>) -> anyhow::Result<()> {
    fn read<T: DataType>(
        reader: &mut parquet::column::reader::ColumnReaderImpl<T>,
        rows: usize,
        out: &mut Vec<i64>,
        number: impl Fn(&T::T) -> i64,
    ) -> anyhow::Result<()> {
        let mut values = Vec::with_capacity(rows);
        let mut levels = Vec::with_capacity(rows);
        let mut read = 0;
        while read < rows {
            let (records, ..) =
                reader.read_records(rows - read, Some(&mut levels), None, &mut values)?;
            ensure!(records > 0, "ended early");
            read += records;
        }
        ensure!(values.len() == rows, "has missing values");
        out.clear();
        out.extend(values.iter().map(number));
        Ok(())
    }
    match reader {
        ColumnReader::Int64ColumnReader(it) => read(it, rows, out, |value| *value),
        ColumnReader::Int32ColumnReader(it) => read(it, rows, out, |value| i64::from(*value)),
        ColumnReader::BoolColumnReader(it) => read(it, rows, out, |value| i64::from(*value)),
        _ => bail!("holds something else than whole numbers"),
    }
}
