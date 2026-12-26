//! Wire format of the `l2` book feed: a snapshot, then diffs. The stock parser
//! only knows `l2Book`, whose default form sends a book every 18 seconds.
use base64::{engine::general_purpose::STANDARD, Engine};
use ccxt::Value;
use flate2::{Decompress, FlushDecompress, Status};
use serde::Deserialize;

use crate::exchanges::ccxt::stream::{
    control::Incoming,
    diff_book::{BookUpdate, DiffBook, Level},
};

/// A diff of all 40 levels has about 2 KB.
const MAX_DIFF: usize = 64 * 1024;

#[derive(Deserialize)]
struct Snapshot {
    coin: String,
    time: i64,
    levels: [Vec<WireLevel>; 2],
}

#[derive(Deserialize)]
struct Diff {
    c: String,
    t: i64,
    l: [Vec<WireLevel>; 2],
    r: [Vec<usize>; 2],
}

#[derive(Deserialize)]
struct WireLevel {
    #[serde(alias = "p")]
    px: String,
    #[serde(alias = "s")]
    sz: String,
}

pub(super) fn incoming(message: &Value) -> Incoming {
    match decode(&ccxt::value::get_value_k(message, "data")) {
        Ok((topic, update)) => Incoming::Book { topic, update },
        Err(error) => Incoming::Failure(format!("undecodable Hyperliquid l2 message: {error}")),
    }
}

fn decode(data: &Value) -> Result<(String, BookUpdate), String> {
    let part = |key| Some(ccxt::value::get_value_k(data, key)).filter(|part| !part.is_null());
    let diff: Diff = if let Some(packed) = part("c") {
        inflate(packed.as_str().ok_or("`c` is not a string")?)?
    } else if let Some(diff) = part("u") {
        serde_json::from_value(diff.to_json()).map_err(|error| error.to_string())?
    } else {
        let snapshot = part("s").ok_or("neither snapshot nor diff")?;
        let book: Snapshot =
            serde_json::from_value(snapshot.to_json()).map_err(|error| error.to_string())?;
        let update = BookUpdate::Snapshot {
            time: book.time,
            levels: levels(book.levels)?,
        };
        return Ok((book.coin, update));
    };
    let update = BookUpdate::Diff {
        time: diff.t,
        levels: levels(diff.l)?,
        removed: diff.r,
    };
    Ok((diff.c, update))
}

/// Base64 of a raw DEFLATE stream (RFC 1951) of JSON.
fn inflate(packed: &str) -> Result<Diff, String> {
    let packed = STANDARD.decode(packed).map_err(|error| error.to_string())?;
    // Never grows: a stream that does not end within the limit is refused.
    let mut text = Vec::with_capacity(MAX_DIFF);
    let status = Decompress::new(false)
        .decompress_vec(&packed, &mut text, FlushDecompress::Finish)
        .map_err(|error| error.to_string())?;
    if status != Status::StreamEnd {
        return Err("truncated or oversized diff".into());
    }
    serde_json::from_slice(&text).map_err(|error| error.to_string())
}

fn levels(sides: [Vec<WireLevel>; 2]) -> Result<[Vec<Level>; 2], String> {
    let side = |levels: Vec<WireLevel>| {
        levels
            .into_iter()
            .map(|WireLevel { px, sz }| {
                let row = ccxt::Params::none()
                    .with_str("px", &px)
                    .with_str("sz", &sz)
                    .into_value_object();
                Level::new(&px, &sz, row)
            })
            .collect::<Result<Vec<_>, _>>()
    };
    let [bids, asks] = sides;
    Ok([side(bids)?, side(asks)?])
}

/// The book as the `l2Book` message stock would have received. The feed has no
/// order counts (`n`) in its diffs, and stock does not read them.
pub(super) fn full(coin: &str, book: &DiffBook) -> Value {
    let mut data = ccxt::Params::none()
        .with_str("coin", coin)
        .into_value_object();
    ccxt::set_value(&mut data, &Value::from("time"), Value::Int(book.time()));
    ccxt::set_value(&mut data, &Value::from("levels"), book.rows());
    let mut message = ccxt::Params::none()
        .with_str("channel", "l2Book")
        .into_value_object();
    ccxt::set_value(&mut message, &Value::from("data"), data);
    message
}
