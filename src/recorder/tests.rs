use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    },
};

use parking_lot::RwLock;
use rusqlite::Connection;
use tokio::sync::watch;

use super::{
    backup,
    figures::Figures,
    follower::Follower,
    live::Live,
    log, published,
    read::{instant, value, In, Of, Point, Span},
    store::{open_read_only, transact, StoreError, DATABASE},
    unusual::Scanner,
    writer::{quick_check, Writer},
    *,
};
use crate::models::{
    FundingKind, FundingRateUnit, FundingValue, MarketIdentity, MarketStatsField,
    MarketStatsFieldName, MarketStatsFieldState, MarketStatsRow, MarketStatsValue,
    OpenInterestValue, PriceValue, UnifiedMarket, UnifiedMarketInfo, UnifiedMarketType,
    Volume24hValue,
};

/// Monday 28 December 2026, 00:00 UTC.
const MONDAY: i64 = 1_798_416_000_000;

struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let name = format!(
            "ferris-recorder-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let folder = std::env::temp_dir().join(name);
        fs::create_dir_all(&folder).unwrap();
        Self(folder)
    }
}

impl std::ops::Deref for Folder {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// An engine without its thread, and what it shows to readers.
struct Bench<E> {
    engine: E,
    live: Arc<RwLock<Live>>,
    figures: watch::Receiver<Option<Arc<Figures>>>,
    conn: Connection,
}

impl<E> Bench<E> {
    fn figures(&self) -> Arc<Figures> {
        self.figures.borrow().clone().unwrap()
    }

    fn figure(&self, native_id: &str) -> MarketFigures {
        let figures = self.figures();
        let found = figures
            .markets
            .iter()
            .find(|row| row.market.identity.native_id == native_id);
        found.unwrap().clone()
    }

    fn id(&self, native_id: &str) -> u32 {
        let live = self.live.read();
        let found = live
            .markets
            .iter()
            .find(|market| market.identity.native_id == native_id);
        found.unwrap().id
    }

    fn coin(&self, native_id: &str) -> String {
        let live = self.live.read();
        live.markets.get(self.id(native_id)).unwrap().coin.clone()
    }

    fn at(&self, native_id: &str, field: Field, at: i64) -> Option<f64> {
        let values = instant(&self.live, &self.conn, field, at).unwrap();
        value(&values, self.id(native_id))
    }

    fn history(&self, native_id: &str, field: Field, unit: In, span: Span) -> Vec<Point> {
        let market = self
            .live
            .read()
            .markets
            .get(self.id(native_id))
            .unwrap()
            .clone();
        let markets = vec![market];
        read::histories(&self.live, &self.conn, markets, field, unit, span)
            .unwrap()
            .remove(0)
            .points
    }
}

fn writer(folder: &Path, now: i64) -> Bench<Writer> {
    let live = Arc::new(RwLock::new(Live::default()));
    let (sender, figures) = watch::channel(None);
    Bench {
        engine: Writer::open(folder, live.clone(), sender, now).unwrap(),
        live,
        figures,
        conn: open_read_only(&folder.join(DATABASE)).unwrap(),
    }
}

fn follower(folder: &Path, now: i64) -> Bench<Follower> {
    let live = Arc::new(RwLock::new(Live::default()));
    let (sender, figures) = watch::channel(None);
    Bench {
        engine: Follower::open(folder.to_path_buf(), None, live.clone(), sender, now).unwrap(),
        live,
        figures,
        conn: open_read_only(&folder.join(DATABASE)).unwrap(),
    }
}

fn row(exchange: &str, base: &str, mark: f64, received_at: i64) -> RoundRow {
    RoundRow {
        identity: Identity {
            market_id: format!("[\"{exchange}\",\"{base}\"]"),
            exchange: exchange.into(),
            native_id: format!("{exchange}:{base}"),
            symbol: format!("{base}/USDT"),
            market_type: UnifiedMarketType::Perp,
            base: base.into(),
            quote: "USDT".into(),
            settle: Some("USDT".into()),
            asset_class: None,
        },
        oi_sides: Sides::One,
        open_interest: None,
        mark: Some(Reading {
            value: mark,
            received_at,
        }),
        index: None,
        funding: None,
        volume: None,
    }
}

fn coins(coins: f64, received_at: i64) -> Option<Amount> {
    Some(Amount {
        coins: Some(coins),
        dollars: None,
        received_at,
    })
}

fn round(slot: i64, rows: Vec<RoundRow>) -> Round {
    Round {
        slot,
        exchange: rows[0].identity.exchange.clone(),
        rows,
    }
}

impl Bench<Writer> {
    fn record(&mut self, slot: i64, rows: Vec<RoundRow>) -> usize {
        self.engine.record(round(slot, rows), slot + 5_000).unwrap()
    }
}

/// `MONDAY` plus this many minutes.
fn minute(minutes: i64) -> i64 {
    MONDAY + minutes * MINUTE
}

const PACKED: i64 = MONDAY + DAY + 10 * MINUTE + 50_000;

fn all_of(day: i64) -> Span {
    Span {
        from: day,
        until: day + DAY,
        step: MINUTE,
    }
}

/// A day of a market in all five fields, with gaps.
fn record_day(bench: &mut Bench<Writer>, day: i64) {
    for slot in (day..day + DAY).step_by(5 * MINUTE as usize) {
        let n = ((slot - day) / MINUTE) as f64;
        if (300.0..340.0).contains(&n) {
            continue;
        }
        let mut btc = row("bybit", "BTC", 49_300.0 + (n * 0.1).sin() * 700.0, slot);
        btc.open_interest = coins(35_612.4 + n, slot);
        btc.index = (n % 2.0 == 0.0).then_some(Reading {
            value: 49_290.0 + n / 3.0,
            received_at: slot,
        });
        btc.funding = Some(Reading {
            value: (n * 0.05).cos() * 10.95,
            received_at: slot,
        });
        btc.volume = Some(Amount {
            coins: Some(1.0),
            dollars: Some(3.09e10 + n * 1e6),
            received_at: slot,
        });
        bench.record(slot, vec![btc, row("bybit", "ETH", 1_700.0 + n, slot)]);
    }
}

fn six(points: &[Point]) -> Vec<(i64, String)> {
    points
        .iter()
        .map(|point| (point.time, format!("{:.5e}", point.value)))
        .collect()
}

fn whole_day(bench: &Bench<Writer>, day: i64) -> Vec<Vec<(i64, String)>> {
    FIELDS
        .iter()
        .map(|field| six(&bench.history("bybit:BTC", *field, In::Stored, all_of(day))))
        .collect()
}

#[test]
fn a_packed_day_reads_back_to_six_digits_with_its_gaps() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    record_day(&mut bench, MONDAY);
    let before = whole_day(&bench, MONDAY);
    assert_eq!(before[0].len(), 288 - 8);
    assert_eq!(before[2].len(), 144 - 4);

    // Ten minutes after midnight, not before.
    bench.engine.tick(PACKED - MINUTE);
    assert!(folder.join("2026-12-28.log").exists());
    assert_eq!(bench.live.read().days.len(), 1);
    bench.engine.tick(PACKED);
    assert!(!folder.join("2026-12-28.log").exists());
    assert!(folder.join("backup/2026-12-28.sqlite").exists());
    assert!(bench.live.read().days.is_empty());

    assert_eq!(whole_day(&bench, MONDAY), before);
    let noon = MONDAY + 12 * HOUR;
    assert_eq!(bench.at("bybit:ETH", Field::Mark, noon), Some(2_420.0));
    assert_eq!(quick_check(&folder.join(DATABASE)), Ok(()));
    // Thinned out: the last value of each hour.
    let hours = bench.history(
        "bybit:ETH",
        Field::Mark,
        In::Stored,
        Span {
            step: HOUR,
            ..all_of(MONDAY)
        },
    );
    assert_eq!(hours.len(), 24);
    assert_eq!((hours[1].time, hours[1].value), (minute(60), 1_815.0));
}

#[test]
fn a_record_cut_off_by_a_kill_is_dropped_and_recording_goes_on() {
    let folder = Folder::new();
    let path = folder.join("2026-12-28.log");
    let mut bench = writer(&folder, MONDAY);
    bench.record(MONDAY, vec![row("bybit", "BTC", 1.0, 1)]);
    let whole = fs::metadata(&path).unwrap().len();
    bench.record(minute(1), vec![row("bybit", "BTC", 2.0, 2)]);
    drop(bench);
    for torn in [whole + 5, whole + 20] {
        fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(torn)
            .unwrap();
        let mut bench = writer(&folder, minute(2));
        assert_eq!(fs::metadata(&path).unwrap().len(), whole);
        assert_eq!(bench.at("bybit:BTC", Field::Mark, MONDAY), Some(1.0));
        assert_eq!(bench.at("bybit:BTC", Field::Mark, minute(1)), Some(1.0));
        bench.record(minute(2), vec![row("bybit", "BTC", 3.0, 3)]);
        drop(bench);
        let bench = writer(&folder, minute(3));
        assert_eq!(bench.at("bybit:BTC", Field::Mark, minute(2)), Some(3.0));
    }
}

fn field(
    name: MarketStatsFieldName,
    value: MarketStatsValue,
) -> (MarketStatsFieldName, MarketStatsField) {
    let field = MarketStatsField {
        state: MarketStatsFieldState::Available,
        value: Some(value),
        reason: None,
        exchange_timestamp: None,
        received_timestamp: Some(MONDAY as u64),
        source: None,
    };
    (name, field)
}

struct Stats<'a> {
    exchange: &'a str,
    native_id: &'a str,
    base: &'a str,
    quote: &'a str,
    settle: &'a str,
    mark: &'a str,
    /// Coins, dollars.
    oi: (Option<f64>, Option<f64>),
    /// Base slot, quote slot.
    volume: (Option<f64>, Option<f64>),
}

impl Stats<'_> {
    fn row(&self) -> MarketStatsRow {
        let price = PriceValue {
            amount: self.mark.into(),
            base_asset: self.base.into(),
            quote_asset: self.quote.into(),
        };
        MarketStatsRow {
            market: UnifiedMarket {
                exchange: self.exchange.into(),
                symbol: format!("{}/{}", self.base, self.quote),
                base: self.base.into(),
                quote: self.quote.into(),
                market_type: UnifiedMarketType::Perp,
                asset_class: None,
                expiry: None,
                fees: None,
                active: true,
                min_order_size: None,
                tick_size: None,
                contract_size: Some(1.0),
                info: UnifiedMarketInfo::default(),
                identity: Some(MarketIdentity {
                    market_id: format!("[\"{}\",\"{}\"]", self.exchange, self.native_id),
                    exchange_market_id: self.native_id.into(),
                    category: None,
                    dex: None,
                    contract_type: None,
                    settle: Some(self.settle.into()),
                    settlement_asset_id: None,
                }),
            },
            fields: BTreeMap::from([
                field(
                    MarketStatsFieldName::MarkPrice,
                    MarketStatsValue::Price(price),
                ),
                field(
                    MarketStatsFieldName::OpenInterest,
                    MarketStatsValue::OpenInterest(OpenInterestValue {
                        open_interest_amount: self.oi.0,
                        open_interest_value: self.oi.1,
                    }),
                ),
                field(
                    MarketStatsFieldName::Volume24h,
                    MarketStatsValue::Volume24h(Volume24hValue {
                        base_volume: self.volume.0,
                        quote_volume: self.volume.1,
                    }),
                ),
                field(
                    MarketStatsFieldName::Funding,
                    MarketStatsValue::Funding(FundingValue::new(
                        "0.0001".into(),
                        FundingRateUnit::DecimalFraction,
                        FundingKind::Estimate,
                        Some(8 * HOUR as u64),
                        None,
                        None,
                        None,
                    )),
                ),
            ]),
        }
    }
}

fn close(left: Option<f64>, right: f64) {
    let left = left.unwrap();
    assert!((left / right - 1.0).abs() < 1e-5, "{left} is not {right}");
}

#[test]
fn units_and_contracts_come_out_in_coins_and_dollars() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let markets = [
        Stats {
            exchange: "bybit",
            native_id: "1000PEPEUSDT",
            base: "1000PEPE",
            quote: "USDT",
            settle: "USDT",
            mark: "0.003762",
            oi: (Some(4.1e9), None),
            volume: (Some(1.5e10), Some(6.12e7)),
        },
        Stats {
            exchange: "hyperliquid",
            native_id: "kPEPE",
            base: "KPEPE",
            quote: "USDC",
            settle: "USDC",
            mark: "0.003762",
            oi: (Some(1e9), None),
            volume: (None, Some(1e7)),
        },
        // Item 1 leaves its open interest in dollars; its volume counts
        // contracts of one dollar.
        Stats {
            exchange: "kucoin",
            native_id: "XBTUSDM",
            base: "BTC",
            quote: "USD",
            settle: "BTC",
            mark: "49327.5",
            oi: (None, Some(45_519_956.0)),
            volume: (Some(2_952_842.0), Some(59.868)),
        },
        // Its quote slot is no quote volume.
        Stats {
            exchange: "extended",
            native_id: "BTC-USD",
            base: "BTC",
            quote: "USD",
            settle: "USD",
            mark: "49327.5",
            oi: (Some(100.0), Some(4_932_750.0)),
            volume: (Some(10.0), Some(123.0)),
        },
        // Priced in bitcoin.
        Stats {
            exchange: "bitfinex",
            native_id: "tETHF0:BTCF0",
            base: "BTC",
            quote: "BTC",
            settle: "BTC",
            mark: "1",
            oi: (Some(2.0), None),
            volume: (Some(3.0), Some(3.0)),
        },
    ];
    for market in &markets {
        let row = RoundRow::from_stats(&market.row()).unwrap();
        bench.record(MONDAY, vec![row]);
    }
    bench.engine.tick(MONDAY + TICK_AT);

    for (native_id, thousands) in [("1000PEPEUSDT", 4.1e9), ("kPEPE", 1e9)] {
        let row = bench.figure(native_id);
        assert_eq!(row.market.coin, "PEPE");
        assert_eq!(row.market.coin_units, 1_000.0);
        close(row.oi_coins, thousands * 1_000.0);
        close(row.oi_usd, thousands * 0.003762);
        close(row.price_usd, 0.000_003_762);
        close(row.funding, 10.95);
    }
    close(bench.figure("1000PEPEUSDT").volume_24h_usd, 6.12e7);
    let inverse = bench.figure("XBTUSDM");
    close(inverse.oi_usd, 45_519_956.0);
    close(inverse.oi_coins, 45_519_956.0 / 49_327.5);
    close(inverse.volume_24h_usd, 2_952_842.0);
    let extended = bench.figure("BTC-USD");
    close(extended.oi_usd, 4_932_750.0);
    close(extended.volume_24h_usd, 493_275.0);
    let in_bitcoin = bench.figure("tETHF0:BTCF0");
    close(in_bitcoin.oi_usd, 98_655.0);
    close(in_bitcoin.volume_24h_usd, 147_982.5);
    close(in_bitcoin.price_usd, 49_327.5);

    // The same conversions over time.
    let span = all_of(MONDAY);
    let points = bench.history("kPEPE", Field::OpenInterest, In::Dollars, span);
    close(Some(points[0].value), 1e9 * 0.003762);
    let points = bench.history("XBTUSDM", Field::OpenInterest, In::Coins, span);
    close(Some(points[0].value), 45_519_956.0 / 49_327.5);

    let mut other = markets[0].row();
    other.market.quote = "TESTUSDT".into();
    assert_eq!(RoundRow::from_stats(&other), None);
    let mut other = markets[0].row();
    other.market.market_type = UnifiedMarketType::Option;
    assert_eq!(RoundRow::from_stats(&other), None);
}

#[test]
fn an_observation_is_stored_once_and_a_gap_stays_empty() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let mut btc = row("binance", "BTC", 100.0, MONDAY);
    btc.open_interest = coins(5.0, MONDAY);
    assert_eq!(bench.record(MONDAY, vec![btc.clone()]), 1);
    // The next minute has a new price and the same old open interest.
    btc.mark = row("binance", "BTC", 101.0, minute(1)).mark;
    assert_eq!(bench.record(minute(1), vec![btc.clone()]), 1);
    assert_eq!(bench.record(minute(2), vec![btc]), 0);
    let span = all_of(MONDAY);
    let stored = |field| bench.history("binance:BTC", field, In::Stored, span).len();
    assert_eq!(stored(Field::Mark), 2);
    assert_eq!(stored(Field::OpenInterest), 1);
    // An instant takes a value of the last ten minutes, and no older one.
    let oi = |at| bench.at("binance:BTC", Field::OpenInterest, at);
    assert_eq!(oi(minute(9)), Some(5.0));
    assert_eq!(oi(minute(10)), None);
    // What no exchange said is not a market either.
    let mut nothing = row("binance", "ETH", 0.0, MONDAY);
    nothing.mark = None;
    assert_eq!(bench.record(minute(3), vec![nothing]), 0);
    assert_eq!(bench.live.read().markets.iter().count(), 1);
}

#[test]
fn midnight_starts_a_new_day_and_changes_reach_across_it() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let tuesday = MONDAY + DAY;
    let oi_and_mark = |slot: i64, oi: f64, mark: f64| {
        let mut btc = row("bybit", "BTC", mark, slot);
        btc.open_interest = coins(oi, slot);
        vec![btc]
    };
    bench.record(
        MONDAY + 30 * MINUTE,
        oi_and_mark(MONDAY + 30 * MINUTE, 50.0, 90.0),
    );
    bench.record(
        tuesday - 30 * MINUTE,
        oi_and_mark(tuesday - 30 * MINUTE, 80.0, 100.0),
    );
    // Midnight's round is there before the last one of Monday.
    bench.record(tuesday, oi_and_mark(tuesday, 90.0, 105.0));
    let late = round(tuesday - MINUTE, oi_and_mark(tuesday - MINUTE, 85.0, 104.0));
    // Its receipt is older than what is stored: only another market's counts.
    assert_eq!(bench.engine.record(late, tuesday + 20_000).unwrap(), 0);
    let other = round(tuesday - MINUTE, vec![row("nado", "BTC", 104.0, tuesday)]);
    assert_eq!(bench.engine.record(other, tuesday + 20_000).unwrap(), 1);
    assert!(folder.join("2026-12-28.log").exists());
    assert!(folder.join("2026-12-29.log").exists());

    let half_past = tuesday + 30 * MINUTE;
    bench.record(half_past, oi_and_mark(half_past, 100.0, 110.0));
    bench.engine.tick(half_past + TICK_AT);
    // Monday is packed by now, Tuesday is not.
    assert_eq!(bench.live.read().days.len(), 1);
    assert!(folder.join("2026-12-29.log").exists());
    // Both windows end in Monday's blocks.
    bench.engine.tick(half_past + TICK_AT);
    let btc = bench.figure("bybit:BTC");
    close(btc.oi_change[0], 25.0);
    close(btc.price_change[0], 10.0);
    assert_eq!(btc.oi_change[1], None);
    close(btc.oi_change[2], 100.0);
    assert_eq!(btc.price_change[3], None);
    // A round for a packed day is refused.
    let refused = round(tuesday - MINUTE, oi_and_mark(half_past, 1.0, 1.0));
    assert!(matches!(
        bench.engine.record(refused, half_past),
        Err(StoreError::Invalid(_))
    ));

    let bybit = &bench.figures().exchanges[0];
    assert_eq!(bybit.exchange, "bybit");
    assert_eq!(bybit.since, Some(MONDAY + 30 * MINUTE));
    assert_eq!(bybit.last_at, Some(half_past));
    // 00:30 of Monday is 1,440 minutes ago, one too many.
    assert_eq!(bybit.minutes_24h, 3);
    drop(bench);
    // A restart finds the packed minutes in the blocks, the others in the log.
    let mut bench = writer(&folder, half_past + MINUTE);
    bench.engine.tick(half_past + TICK_AT);
    assert_eq!(bench.figures().exchanges[0].minutes_24h, 3);
    close(bench.figure("bybit:BTC").oi_change[2], 100.0);
}

#[test]
fn full_hours_and_totals_are_kept() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let funded = |exchange: &str, oi: f64, funding: f64| {
        let mut btc = row(exchange, "BTC", 100.0, minute(57));
        btc.open_interest = coins(oi, minute(57));
        btc.funding = Some(Reading {
            value: funding,
            received_at: minute(57),
        });
        btc
    };
    bench.record(minute(57), vec![funded("bybit", 30.0, 10.0)]);
    let mut dated = funded("kucoin", 5.0, 1_000.0);
    dated.identity.market_type = UnifiedMarketType::Future;
    bench.record(minute(57), vec![dated]);
    bench.record(minute(57), vec![funded("nado", 10.0, 2.0)]);
    bench.engine.tick(minute(60) + 10_000);
    let hours = "SELECT COUNT(*) FROM hourly";
    let count = |conn: &Connection| conn.query_row(hours, [], |row| row.get::<_, i64>(0));
    assert_eq!(count(&bench.conn), Ok(0), "the hour's round may still come");
    bench.engine.tick(minute(60) + TICK_AT);
    assert_eq!(count(&bench.conn), Ok(3));

    let total = |of: Of| {
        let (kind, key) = of.key();
        bench
            .conn
            .query_row(
                "SELECT hour, oi_usd, funding, markets FROM total WHERE kind = ?1 AND key = ?2",
                (kind, key),
                |row| {
                    let hour: i64 = row.get(0)?;
                    assert_eq!(hour * HOUR, minute(60));
                    Ok((row.get(1)?, row.get(2)?, row.get(3)?))
                },
            )
            .unwrap()
    };
    let all: (f64, Option<f64>, i64) = total(Of::All);
    // Dated futures have no part in funding.
    assert_eq!(all, (4_500.0, Some(8.0), 3));
    assert_eq!(total(Of::Coin("BTC".into())), all);
    assert_eq!(total(Of::Exchange("kucoin".into())), (500.0, None, 1));
}

#[test]
fn a_price_that_disagrees_for_an_hour_makes_a_coin_of_its_own() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let quotes = |slot: i64| {
        vec![
            row("bybit", "PRL", 1.0, slot),
            row("nado", "PRL", 1.05, slot),
            row("lighterxyz", "PRL", 40.0, slot),
            row("bybit", "TWO", 1.0, slot),
            row("nado", "TWO", 2.0, slot),
        ]
    };
    for minutes in (0..=70).step_by(5) {
        for row in quotes(minute(minutes)) {
            bench.record(minute(minutes), vec![row]);
        }
        bench.engine.tick(minute(minutes) + TICK_AT);
        let split = bench.coin("lighterxyz:PRL") != "PRL";
        assert_eq!(split, minutes >= 60, "after {minutes} minutes");
    }
    let expected = [
        ("bybit:PRL", "PRL"),
        ("nado:PRL", "PRL"),
        ("lighterxyz:PRL", "PRL@lighterxyz"),
        // Two that disagree: nobody knows which is which.
        ("bybit:TWO", "TWO@bybit"),
        ("nado:TWO", "TWO@nado"),
    ];
    for (native_id, coin) in expected {
        assert_eq!(bench.coin(native_id), coin);
    }
    drop(bench);
    let mut bench = writer(&folder, minute(71));
    for row in quotes(minute(71)) {
        bench.record(minute(71), vec![row]);
    }
    for (native_id, coin) in expected {
        assert_eq!(bench.coin(native_id), coin, "after a restart");
    }
}

/// A round of 13:00 saw its value after 13:00; what was fetched for 13:00 is how
/// the bucket before ended.
#[test]
fn a_fetched_mark_ends_the_bucket_before_it() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    for at in [7, 10] {
        let mut btc = row("binance", "BTC", 1.0, minute(at));
        btc.open_interest = coins(100.0 + at as f64, minute(at));
        bench.record(minute(at), vec![btc]);
    }
    let (id, oi) = (bench.id("binance:BTC"), Field::OpenInterest);
    // Sunday 23:50 to Monday 00:05, in a packed day and the running one.
    let marks: Vec<_> = (-2..=1).map(|n| (minute(5 * n), n as f64)).collect();
    bench.engine.fill(id, oi, &marks, minute(11)).unwrap();
    let read = |from: i64, until: i64, step: i64| -> Vec<(i64, f64)> {
        let span = Span {
            from: minute(from),
            until: minute(until),
            step: step * MINUTE,
        };
        let points = bench.history("binance:BTC", oi, In::Stored, span);
        let at = |point: &Point| (point.time - MONDAY) / MINUTE;
        points
            .iter()
            .map(|point| (at(point), point.value))
            .collect()
    };
    let bars = [
        (-15, -2.0),
        (-10, -1.0),
        (-5, 0.0),
        (0, 1.0),
        (5, 107.0),
        (10, 110.0),
    ];
    assert_eq!(read(-15, 15, 5), bars);
    // Two pages meet without losing or repeating one.
    assert_eq!([read(-15, 0, 5), read(0, 15, 5)].concat(), bars);
    assert_eq!(read(-60, 60, 60), [(-60, 0.0), (0, 110.0)]);
    // By the minute they stand where they are stored.
    let minutes = [
        (-10, -2.0),
        (-5, -1.0),
        (0, 0.0),
        (5, 1.0),
        (7, 107.0),
        (10, 110.0),
    ];
    assert_eq!(read(-15, 15, 1), minutes);
}

#[test]
fn a_fetched_past_only_fills_empty_minutes() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let tuesday = MONDAY + DAY;
    let mut btc = row("bybit", "BTC", 100.0, minute(600));
    btc.open_interest = coins(5.0, minute(600));
    bench.record(minute(600), vec![btc]);
    bench.engine.tick(PACKED);
    bench.record(
        tuesday + HOUR,
        vec![row("bybit", "BTC", 100.0, tuesday + HOUR)],
    );
    let id = bench.id("bybit:BTC");
    let oi = Field::OpenInterest;
    let now = tuesday + HOUR + 30 * MINUTE;
    let sunday = MONDAY - DAY;
    let points = [
        (sunday + HOUR, 1.0),
        (minute(595), 4.0),
        (minute(600), 99.0),
        (minute(660), 6.0),
        (tuesday + 5 * MINUTE, 7.0),
        (now + HOUR, 8.0),
    ];
    assert_eq!(bench.engine.fill(id, oi, &points, now).unwrap(), 4);
    assert_eq!(bench.engine.fill(id, oi, &points, now).unwrap(), 0);
    let check = |bench: &Bench<Writer>| {
        let span = Span {
            from: sunday,
            until: tuesday + DAY,
            step: MINUTE,
        };
        let points = bench.history("bybit:BTC", oi, In::Stored, span);
        let points: Vec<_> = points.iter().map(|p| (p.time, p.value)).collect();
        assert_eq!(
            points,
            [
                (sunday + HOUR, 1.0),
                (minute(595), 4.0),
                (minute(600), 5.0),
                (minute(660), 6.0),
                (tuesday + 5 * MINUTE, 7.0),
            ]
        );
    };
    check(&bench);
    let filled = |day: i64| {
        let query = "SELECT filled FROM block WHERE market = ?1 AND field = 0 AND day = ?2";
        let filled = bench
            .conn
            .query_row(query, (id, day / DAY), |row| row.get(0));
        filled.unwrap()
    };
    assert_eq!((filled(sunday), filled(MONDAY)), (1, 2));

    // Hourly values follow within minutes, and the changes with them.
    assert_eq!(bench.at("bybit:BTC", oi, minute(660)), None);
    bench.engine.tick(now);
    bench.engine.tick(now + MINUTE);
    assert_eq!(bench.at("bybit:BTC", oi, minute(660)), Some(6.0));
    assert_eq!(bench.at("bybit:BTC", oi, sunday + HOUR), Some(1.0));
    let state = &bench.figures().exchanges[0];
    assert_eq!(state.open_interest_since, Some(sunday + HOUR));
    assert_eq!(state.since, Some(minute(600)));

    // After a restart the running day has its part from the log. The next
    // night the changed days are copied again.
    let file = folder.join("backup/2026-12-28.sqlite");
    let first = fs::read(&file).unwrap();
    drop(bench);
    let mut bench = writer(&folder, now + 2 * MINUTE);
    check(&bench);
    for minutes in 0..3 {
        bench.engine.tick(PACKED + DAY + minutes * MINUTE);
    }
    check(&bench);
    assert_ne!(fs::read(&file).unwrap(), first);
    assert!(folder.join("backup/2026-12-27.sqlite").exists());
}

#[test]
fn day_files_restore_the_database() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    record_day(&mut bench, MONDAY);
    bench.engine.tick(MONDAY + DAY + TICK_AT);
    bench.engine.tick(PACKED);
    record_day(&mut bench, MONDAY + DAY);
    bench.engine.tick(PACKED + DAY);
    let backups = folder.join(backup::FOLDER);
    assert_eq!(fs::read_dir(&backups).unwrap().count(), 2);
    // The first files had `depth`, and nothing of books.
    let mut files = fs::read_dir(&backups).unwrap();
    let first = Connection::open(files.next().unwrap().unwrap().path()).unwrap();
    first
        .execute_batch("DROP TABLE book; CREATE TABLE depth (market INTEGER)")
        .unwrap();
    drop(first);

    let other = Folder::new();
    assert_eq!(restore(&other, &backups).unwrap(), 2);
    let restored = writer(&other, PACKED + DAY);
    for day in [MONDAY, MONDAY + DAY] {
        assert_eq!(whole_day(&restored, day), whole_day(&bench, day));
        let evening = day + 20 * HOUR;
        let mark = |bench: &Bench<Writer>| bench.at("bybit:BTC", Field::Mark, evening);
        assert!(mark(&bench).is_some());
        assert_eq!(mark(&restored), mark(&bench));
    }
    let totals = |conn: &Connection| -> (i64, f64) {
        conn.query_row("SELECT COUNT(*), SUM(oi_usd) FROM total", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap()
    };
    // Wednesday 00:00 belongs to a day that has no file yet.
    let (before, _) = totals(&bench.conn);
    let (after, _) = totals(&restored.conn);
    assert!(after > 100 && before - after <= 4, "{after} of {before}");

    drop(restored);
    let refused = restore(&other, &backups).unwrap_err().to_string();
    assert!(refused.contains("not empty"), "{refused}");
    let empty = Folder::new();
    assert!(restore(&empty, &other).is_err());
}

#[test]
fn a_follower_waits_for_an_unfinished_record_and_moves_on_at_midnight() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let last = MONDAY + DAY - MINUTE;
    bench.record(last, vec![row("bybit", "BTC", 1.0, 1)]);
    let mut reader = follower(&folder, last);
    let mark = |reader: &Bench<Follower>, at| reader.at("bybit:BTC", Field::Mark, at);
    assert_eq!(mark(&reader, last), Some(1.0));

    // Half of a record is in the file.
    let path = log::path(&folder, day_of(MONDAY));
    let whole = fs::read(&path).unwrap();
    let mut next = Vec::new();
    let id = bench.id("bybit:BTC");
    log::encode(&mut next, last - MINUTE, false, &[(id, [2.0; 5])]);
    fs::write(&path, [&whole[..], &next[..20]].concat()).unwrap();
    reader.engine.tick(last + TICK_AT);
    assert_eq!(mark(&reader, last - MINUTE), None);
    assert_eq!(fs::metadata(&path).unwrap().len(), whole.len() as u64 + 20);
    fs::write(&path, [&whole[..], &next[..]].concat()).unwrap();
    reader.engine.tick(last + TICK_AT);
    assert_eq!(mark(&reader, last - MINUTE), Some(2.0));

    // The new day's log, with a market the reader has not seen.
    let tuesday = MONDAY + DAY;
    let rows = vec![row("bybit", "BTC", 3.0, 3), row("bybit", "ETH", 4.0, 3)];
    bench.record(tuesday, rows);
    reader.engine.tick(tuesday + TICK_AT);
    assert_eq!(mark(&reader, tuesday), Some(3.0));
    assert_eq!(reader.at("bybit:ETH", Field::Mark, tuesday), Some(4.0));
    assert_eq!(reader.live.read().days.len(), 2);
    assert_eq!(reader.figures().recorded_at, Some(tuesday));

    // Packed over there: the day now comes from the blocks.
    bench.engine.tick(PACKED);
    reader.engine.tick(PACKED);
    assert_eq!(reader.live.read().days.len(), 1);
    assert_eq!(mark(&reader, last), Some(1.0));
}

#[test]
fn a_disk_that_refused_a_round_gets_it_with_the_next() {
    let folder = Folder::new();
    let path = folder.join("day.log");
    fs::write(&path, b"").unwrap();
    let mut log = log::Log::open(&path).unwrap();
    let record = |slot: i64| {
        let mut bytes = Vec::new();
        log::encode(&mut bytes, slot, false, &[(1, [1.0; 5])]);
        bytes
    };
    log.append(&record(MONDAY)).unwrap();
    log.refuse(&record(minute(1)));
    log.append(&record(minute(2))).unwrap();
    let mut slots = Vec::new();
    let end = log::read(&path, 0, |record| slots.push(record.slot)).unwrap();
    assert!(!end.torn);
    assert_eq!(slots, [MONDAY, minute(1), minute(2)]);
}

#[test]
fn a_damaged_record_inside_a_log_is_skipped() {
    let folder = Folder::new();
    let path = folder.join("day.log");
    let mut bytes = Vec::new();
    for minutes in 0..3 {
        log::encode(&mut bytes, minute(minutes), false, &[(1, [1.0; 5])]);
    }
    bytes[36 + 20] ^= 1;
    fs::write(&path, &bytes).unwrap();
    let mut slots = Vec::new();
    let end = log::read(&path, 0, |record| slots.push(record.slot)).unwrap();
    assert_eq!((end.at, end.torn), (108, false));
    assert_eq!(slots, [MONDAY, minute(2)]);
}

#[test]
fn open_interest_counted_twice_is_halved_only_before_its_date() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    for minutes in [0, 20] {
        let mut btc = row("bybit", "BTC", 100.0, minute(minutes));
        btc.open_interest = coins(10.0, minute(minutes));
        bench.record(minute(minutes), vec![btc]);
    }
    drop(bench);
    // By hand, with the server stopped.
    Connection::open(folder.join(DATABASE))
        .unwrap()
        .execute(
            "UPDATE market SET oi_sides = 'both', oi_both_until = ?1",
            [minute(10)],
        )
        .unwrap();
    let mut bench = writer(&folder, minute(21));
    let oi = |bench: &Bench<Writer>, at| bench.at("bybit:BTC", Field::OpenInterest, at);
    assert_eq!(oi(&bench, minute(1)), Some(5.0));
    assert_eq!(oi(&bench, minute(20)), Some(10.0));
    // The next round leaves it as it was set.
    bench.record(minute(21), vec![row("bybit", "BTC", 100.0, minute(21))]);
    assert_eq!(oi(&bench, minute(1)), Some(5.0));
}

fn traded(exchange: &str, base: &str, dollars: f64, slot: i64) -> RoundRow {
    let mut row = row(exchange, base, 100.0, slot);
    row.volume = Some(Amount {
        coins: None,
        dollars: Some(dollars),
        received_at: slot,
    });
    row
}

/// What the program left that halved KuCoin's volumes from minute 65 on, where
/// the one before it had a round too. `NEW` it saw first.
fn record_halved(folder: &Path) {
    let mut bench = writer(folder, MONDAY);
    let mut round = |minutes: i64, seconds: i64, kucoin: &[(&str, f64)]| {
        let at = minute(minutes);
        let rows = kucoin.iter().map(|(base, volume)| {
            let mut row = traded("kucoin", base, *volume, at);
            row.volume.as_mut().unwrap().received_at += seconds * 1_000;
            row
        });
        bench.record(at, rows.collect());
        bench.record(at, vec![traded("bybit", "BTC", 5e6, at)]);
        bench.engine.tick(at + 50_000);
    };
    round(0, 0, &[("BTC", 4e6)]);
    round(60, 0, &[("BTC", 4e6)]);
    round(65, 0, &[("BTC", 4e6)]);
    round(65, 9, &[("BTC", 2e6)]);
    round(66, 0, &[("BTC", 2e6)]);
    round(115, 0, &[("BTC", 2e6), ("NEW", 1e6)]);
    round(120, 0, &[("BTC", 2e6)]);
    drop(bench);
    mark_halved(folder, minute(66));
}

/// The column of the halving program, with this end of what it had found.
fn mark_halved(folder: &Path, until: i64) {
    let conn = Connection::open(folder.join(DATABASE)).unwrap();
    conn.execute_batch("ALTER TABLE market ADD COLUMN volume_both_until INTEGER")
        .unwrap();
    conn.execute(
        "UPDATE market SET volume_both_until = ?1 WHERE exchange = 'kucoin' AND base <> 'NEW'",
        [until],
    )
    .unwrap();
    // Its sums had all of the past halved.
    conn.execute("UPDATE total SET volume_usd = 1", []).unwrap();
}

/// Every volume as the exchanges published it.
fn check_published(bench: &Bench<Writer>) {
    let volumes = |native_id: &str| -> Vec<(i64, f64)> {
        let points = bench.history(native_id, Field::Volume, In::Stored, all_of(MONDAY));
        points
            .iter()
            .map(|point| ((point.time - MONDAY) / MINUTE, point.value))
            .collect()
    };
    let btc = [0, 60, 65, 66, 115, 120];
    assert_eq!(volumes("kucoin:BTC"), btc.map(|minute| (minute, 4e6)));
    assert_eq!(volumes("bybit:BTC"), btc.map(|minute| (minute, 5e6)));
    assert_eq!(volumes("kucoin:NEW"), [(115, 2e6)]);
    let hourly = |native_id: &str, hour: i64| {
        let mut values = vec![f32::NAN; 8];
        read::read_hour(
            &bench.conn,
            Field::Volume,
            hour_of(MONDAY) + hour,
            &mut values,
        )
        .unwrap();
        value(&values, bench.id(native_id))
    };
    for (hour, new) in [(0, None), (1, None), (2, Some(2e6))] {
        assert_eq!(hourly("kucoin:BTC", hour), Some(4e6));
        assert_eq!(hourly("bybit:BTC", hour), Some(5e6));
        assert_eq!(hourly("kucoin:NEW", hour), new);
    }
    let total = |kind: u8, key: &str, hour: i64| -> f64 {
        let query = "SELECT volume_usd FROM total WHERE kind = ?1 AND key = ?2 AND hour = ?3";
        let hour = hour_of(MONDAY) + hour;
        let read = |row: &rusqlite::Row| row.get(0);
        bench
            .conn
            .query_row(query, (kind, key, hour), read)
            .unwrap()
    };
    for (hour, kucoin) in [(0, 4e6), (1, 4e6), (2, 6e6)] {
        assert_eq!(total(1, "kucoin", hour), kucoin);
        assert_eq!(total(1, "bybit", hour), 5e6);
        assert_eq!(total(0, "", hour), kucoin + 5e6);
        assert_eq!(total(2, "BTC", hour), 9e6);
    }
    assert_eq!(total(2, "NEW", 2), 2e6);
}

fn has_mark(folder: &Path) -> bool {
    let conn = open_read_only(&folder.join(DATABASE)).unwrap();
    published::marks(&conn).unwrap().is_some()
}

#[test]
fn halved_volumes_are_published_ones_again_wherever_a_start_was_stopped() {
    // After the logs, after the database, after the logs' replacement, before
    // the totals; and not at all.
    for stopped in 0..=3 {
        let folder = Folder::new();
        record_halved(&folder);
        let log = folder.join("2026-12-28.log");
        let size = fs::metadata(&log).unwrap().len();
        let mut conn = Connection::open(folder.join(DATABASE)).unwrap();
        if stopped > 0 {
            let marks = published::marks(&conn).unwrap().unwrap();
            let logged = published::write_logs(&folder, &marks).unwrap();
            if stopped > 1 {
                published::convert_database(&mut conn, &marks, &logged).unwrap();
            }
            if stopped > 2 {
                published::replace_logs(&mut conn, &folder).unwrap();
            }
        }
        drop(conn);
        // Another start, and one more that has nothing to do.
        for _ in 0..2 {
            let bench = writer(&folder, minute(120));
            check_published(&bench);
            assert!(!has_mark(&folder));
            assert_eq!(fs::metadata(&log).unwrap().len(), size);
            assert!(!folder.join("2026-12-28.published").exists());
        }
    }
}

#[test]
fn a_round_of_the_same_minute_after_the_conversion_stays_as_it_came() {
    let folder = Folder::new();
    record_halved(&folder);
    let mut bench = writer(&folder, minute(120));
    let again = |volume: f64, slot: i64| {
        let mut row = traded("kucoin", "BTC", volume, slot);
        row.volume.as_mut().unwrap().received_at += 30_000;
        vec![row]
    };
    bench.record(minute(120), again(4.1e6, minute(120)));
    let volume = |bench: &Bench<Writer>, at| bench.at("kucoin:BTC", Field::Volume, at);
    assert_eq!(volume(&bench, minute(120)), Some(4.1e6));
    drop(bench);
    let bench = writer(&folder, minute(121));
    assert_eq!(volume(&bench, minute(120)), Some(4.1e6));
    drop(bench);

    // The halving program was put back: it marks all there is, and goes on.
    mark_halved(&folder, minute(121));
    let mut halving = writer_without_conversion(&folder, minute(121));
    halving.record(minute(121), again(2.1e6, minute(121)));
    drop(halving);
    mark_halved(&folder, minute(121));
    let bench = writer(&folder, minute(122));
    assert_eq!(volume(&bench, minute(120)), Some(4.1e6));
    assert_eq!(volume(&bench, minute(121)), Some(4.2e6));
    assert_eq!(volume(&bench, minute(60)), Some(4e6));
}

/// Hides the mark, so that a round can be stored as the halving program did.
fn writer_without_conversion(folder: &Path, now: i64) -> Bench<Writer> {
    Connection::open(folder.join(DATABASE))
        .unwrap()
        .execute_batch("ALTER TABLE market DROP COLUMN volume_both_until")
        .unwrap();
    writer(folder, now)
}

#[test]
fn a_packed_day_and_its_file_are_converted_too() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    for hours in 0..24 {
        let at = MONDAY + hours * HOUR;
        let volume = if hours < 12 { 4e6 } else { 2e6 };
        bench.record(at, vec![traded("kucoin", "BTC", volume, at)]);
        bench.engine.tick(at + 50_000);
    }
    bench.engine.tick(PACKED);
    assert!(bench.live.read().days.is_empty());
    drop(bench);
    mark_halved(&folder, MONDAY + 12 * HOUR);
    let mut bench = writer(&folder, PACKED + MINUTE);
    let check = |bench: &Bench<Writer>| {
        for hours in 0..24 {
            let at = MONDAY + hours * HOUR;
            assert_eq!(
                bench.at("kucoin:BTC", Field::Volume, at),
                Some(4e6),
                "{hours}"
            );
            let total: f64 = bench
                .conn
                .query_row(
                    "SELECT volume_usd FROM total WHERE kind = 0 AND hour = ?1",
                    [hour_of(at)],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(total, 4e6, "{hours}");
        }
        let points = bench.history("kucoin:BTC", Field::Volume, In::Stored, all_of(MONDAY));
        assert!(points.len() == 24 && points.iter().all(|point| point.value == 4e6));
    };
    check(&bench);
    bench.engine.tick(PACKED + 2 * MINUTE);
    drop(bench);

    // The day's file was written again. One of the halving program has a
    // column that nobody knows any more.
    let backups = folder.join(backup::FOLDER);
    Connection::open(backups.join("2026-12-28.sqlite"))
        .unwrap()
        .execute_batch("ALTER TABLE market ADD COLUMN volume_both_until INTEGER")
        .unwrap();
    let other = Folder::new();
    assert_eq!(restore(&other, &backups).unwrap(), 1);
    check(&writer(&other, PACKED + 3 * MINUTE));
}

#[test]
fn a_volume_that_is_published_again_is_nothing_unusual() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let end = record_thirty_days(&mut bench);
    drop(bench);
    // The thirty days were KuCoin's, the last ten halved.
    let halved_since = end - 10 * DAY;
    let conn = Connection::open(folder.join(DATABASE)).unwrap();
    conn.execute("UPDATE market SET exchange = 'kucoin'", [])
        .unwrap();
    drop(conn);
    mark_halved(&folder, halved_since);
    let mut bench = writer(&folder, end + MINUTE);
    let volume = |bench: &Bench<Writer>, at| bench.at("bybit:flat", Field::Volume, at);
    assert_eq!(volume(&bench, halved_since - HOUR), Some(5e7));
    assert_eq!(volume(&bench, end), Some(1e8));
    // Doubled what the exchange gives from now on: `calm` never was halved.
    let at = end + 3 * MINUTE;
    let mut flat = calm("flat", at);
    flat.identity.exchange = "kucoin".into();
    flat.volume = Some(Amount {
        coins: None,
        dollars: Some(1e8),
        received_at: at,
    });
    bench.record(at, vec![flat]);
    bench.engine.tick(at + 50_000);
    let volumes = bench.figures().unusual.clone();
    let volumes: Vec<_> = volumes
        .rows
        .iter()
        .filter(|row| row.measure == Measure::Volume)
        .collect();
    assert!(volumes.is_empty(), "{volumes:?}");
}

#[test]
fn a_short_book_makes_a_depth_a_lower_bound_only_where_it_counts() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let mut btc = row("bybit", "BTC", 100.0, MONDAY);
    btc.open_interest = coins(1e6, MONDAY);
    bench.record(MONDAY, vec![btc]);
    let id = bench.id("bybit:BTC");
    let store = |bench: &mut Bench<Writer>, ago: i64, bids: f64, complete: bool| {
        bench
            .engine
            .database()
            .execute(
                "INSERT INTO book VALUES (?1, ?2, 1.5, ?3, ?3, ?4, 7.0, 8.0, 1)",
                (id, (MONDAY - ago * HOUR) / MINUTE, bids, complete),
            )
            .unwrap();
    };
    for (ago, bids, complete) in [(1, 10.0, true), (2, 20.0, true), (3, 90.0, false)] {
        store(&mut bench, ago, bids, complete);
    }
    store(&mut bench, 24, 1e9, false);
    bench.engine.tick(MONDAY + TICK_AT);
    let depth = bench.figure("bybit:BTC").depth.unwrap();
    assert_eq!((depth.bids, depth.asks, depth.complete), (20.0, 20.0, true));
    store(&mut bench, 4, 15.0, false);
    bench.engine.tick(MONDAY + TICK_AT);
    let depth = bench.figure("bybit:BTC").depth.unwrap();
    assert_eq!((depth.bids, depth.complete), (17.5, false));
    let compared = &bench.figures().compared[0];
    let btc = compared.books[0].unwrap();
    let depth = btc.depth;
    assert_eq!((btc.spread_bps, depth.bids, depth.asks), (1.5, 7.0, 8.0));
    assert_eq!((compared.books[1], &compared.timing), (None, &None));
}

/// No market is recorded here: a module's rows alone make a day due.
#[test]
fn a_modules_tables_are_in_the_day_files_and_come_back() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let schema = "
        CREATE TABLE IF NOT EXISTS settled (
            market INTEGER NOT NULL, kind TEXT NOT NULL, time INTEGER NOT NULL, -- (ms)
            rate REAL, PRIMARY KEY (market, kind, time)
        ) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS by_hour (hour INTEGER PRIMARY KEY, value REAL);
        CREATE TABLE IF NOT EXISTS state (name TEXT PRIMARY KEY, value INTEGER);
        CREATE TABLE IF NOT EXISTS fetched (value INTEGER);";
    let settled = Keep::Daily {
        column: "time",
        unit: 1,
    };
    let by_hour = Keep::Daily {
        column: "hour",
        unit: HOUR,
    };
    let conn = bench.engine.database();
    conn.execute_batch(schema).unwrap();
    for (table, what) in [
        ("settled", settled),
        ("by_hour", by_hour),
        ("state", Keep::Whole),
    ] {
        backup::keep(conn, table, what, MONDAY).unwrap();
    }
    assert!(backup::keep(conn, "nowhere", Keep::Whole, MONDAY).is_err());
    assert!(backup::keep(conn, "state", by_hour, MONDAY).is_err());

    let last = MONDAY + DAY - 1;
    let insert = |bench: &mut Bench<Writer>, time: i64, value: i64| {
        let conn = bench.engine.database();
        for market in [3, 700] {
            for kind in ["a", "b"] {
                let row = (market, kind, time, value);
                conn.execute("INSERT INTO settled VALUES (?1, ?2, ?3, ?4)", row)
                    .unwrap();
            }
        }
        let hour = (time.div_euclid(HOUR), value);
        conn.execute("INSERT INTO by_hour VALUES (?1, ?2)", hour)
            .unwrap();
        conn.execute("INSERT OR REPLACE INTO state VALUES ('last', ?1)", [value])
            .unwrap();
        conn.execute("INSERT INTO fetched VALUES (?1)", [value])
            .unwrap();
    };
    insert(&mut bench, MONDAY, 1);
    insert(&mut bench, last, 2);
    bench.engine.tick(PACKED - MINUTE);
    let backups = folder.join(backup::FOLDER);
    assert!(!backups.exists());
    insert(&mut bench, MONDAY + DAY, 3);
    // Off at midnight, and for a day after: the file is written all the same.
    drop(bench);
    let mut bench = writer(&folder, PACKED + DAY);
    bench.engine.tick(PACKED + DAY);
    bench.engine.tick(PACKED + DAY + MINUTE);
    let count = |path: &Path, table: &str| -> i64 {
        let conn = open_read_only(path).unwrap();
        let query = format!("SELECT COUNT(*) FROM {table}");
        conn.query_row(&query, [], |row| row.get(0)).unwrap()
    };
    let monday = backups.join("2026-12-28.sqlite");
    assert_eq!(
        (count(&monday, "settled"), count(&monday, "by_hour")),
        (8, 2)
    );
    let tuesday = backups.join("2026-12-29.sqlite");
    assert_eq!(
        (count(&tuesday, "settled"), count(&tuesday, "by_hour")),
        (4, 1)
    );

    // A row that was deleted on Tuesday.
    Connection::open(&monday)
        .unwrap()
        .execute("INSERT INTO state VALUES ('gone', 1)", [])
        .unwrap();

    let other = Folder::new();
    assert_eq!(restore(&other, &backups).unwrap(), 2);
    let content = |folder: &Path| -> Vec<(i64, String, i64, f64)> {
        let conn = open_read_only(&folder.join(DATABASE)).unwrap();
        let mut rows = conn.prepare("SELECT * FROM settled").unwrap();
        let rows = rows.query_map([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        });
        rows.unwrap().collect::<rusqlite::Result<_>>().unwrap()
    };
    assert_eq!(content(&other).len(), 12);
    assert_eq!(content(&other), content(&folder));
    let restored = other.join(DATABASE);
    assert_eq!(count(&restored, "by_hour"), 3);
    let conn = open_read_only(&restored).unwrap();
    let state = conn.query_row("SELECT value FROM state", [], |row| row.get::<_, i64>(0));
    assert_eq!(state.unwrap(), 3);
    assert_eq!(
        (count(&restored, "state"), count(&restored, "kept")),
        (1, 3)
    );
    // What was not kept can be fetched again.
    assert!(conn.prepare("SELECT * FROM fetched").is_err());
    // The module finds its tables as it would have made them.
    let mut module = writer(&other, PACKED + DAY);
    module.engine.database().execute_batch(schema).unwrap();
    let again = module
        .engine
        .database()
        .execute("INSERT INTO settled VALUES (3, 'a', ?1, 0)", [MONDAY]);
    assert!(again.is_err(), "the key came back too");
}

/// Closes of old days are fetched today, and those of one day after the backup
/// of the day before is due.
#[test]
fn closes_come_back_from_the_days_they_were_written() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let conn = bench.engine.database();
    for table in closes::TABLES {
        backup::keep(conn, table, closes::KEEP, MONDAY).unwrap();
    }
    let record = |bench: &mut Bench<Writer>, market: u32, days: std::ops::Range<i64>, now: i64| {
        let span = (MONDAY + days.start * DAY, MONDAY + days.end * DAY);
        let rows: Vec<_> = days.map(|day| (MONDAY + day * DAY, day as f64)).collect();
        store::transact(bench.engine.database(), |db| {
            closes::record(db, market, span, &rows, now)
        })
        .unwrap();
    };
    // Delisted on Monday, and one that goes on.
    record(&mut bench, 1, -1000..0, MONDAY + HOUR);
    record(&mut bench, 2, -1000..0, MONDAY + HOUR);
    record(&mut bench, 2, 0..1, MONDAY + DAY + MINUTE);
    bench.engine.tick(PACKED);
    let backups = folder.join(backup::FOLDER);
    let held = |folder: &Path, market: u32| {
        let conn = open_read_only(&folder.join(DATABASE)).unwrap();
        let days = "SELECT COUNT(*), MAX(day) FROM daily_close WHERE market = ?1";
        let read = |row: &rusqlite::Row| Ok((row.get(0)?, row.get(1)?));
        let days: (i64, i64) = conn.query_row(days, [market], read).unwrap();
        (days, closes::asked(&conn, market).unwrap().unwrap())
    };
    let monday = MONDAY / DAY;
    let before = ((1000, monday - 1), (monday - 1000, monday));
    let other = Folder::new();
    restore(&other, &backups).unwrap();
    assert_eq!((held(&other, 1), held(&other, 2)), (before, before));

    // The day after brings the rest.
    bench.engine.tick(PACKED + DAY);
    let other = Folder::new();
    restore(&other, &backups).unwrap();
    let after = ((1001, monday), (monday - 1000, monday + 1));
    assert_eq!((held(&other, 1), held(&other, 2)), (before, after));
    assert_eq!(held(&folder, 2), after);
}

#[test]
fn a_ticker_of_two_assets_keeps_its_key_while_the_class_is_missing() {
    use crate::models::AssetClass;
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let classes = [
        (None, "CVX@bybit"),
        (Some(AssetClass::Stock), "CVX.stock"),
        (None, "CVX.stock"),
        (Some(AssetClass::Crypto), "CVX"),
        (None, "CVX"),
    ];
    for (minutes, (class, coin)) in (0..).zip(classes) {
        let mut cvx = row("bybit", "CVX", 1.0, minute(minutes));
        cvx.identity.asset_class = class;
        bench.record(minute(minutes), vec![cvx]);
        assert_eq!(bench.coin("bybit:CVX"), coin, "minute {minutes}");
    }
}

#[test]
fn a_database_that_refuses_a_new_market_keeps_the_known_ones_values() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let btc = |minutes: i64| row("bybit", "BTC", minutes as f64, minute(minutes));
    let new = |minutes: i64| row("bybit", "NEW", minutes as f64, minute(minutes));
    bench.record(minute(1), vec![btc(1)]);
    let refuse = |bench: &mut Bench<Writer>, on: bool| {
        let pragma = format!("PRAGMA query_only = {on}");
        bench.engine.database().execute_batch(&pragma).unwrap();
    };
    refuse(&mut bench, true);
    let both = round(minute(2), vec![new(2), btc(2)]);
    assert!(bench.engine.record(both, minute(2) + 5_000).is_err());
    assert_eq!(bench.at("bybit:BTC", Field::Mark, minute(2)), Some(2.0));
    assert_eq!(bench.live.read().markets.iter().count(), 1);
    refuse(&mut bench, false);
    assert_eq!(bench.record(minute(3), vec![new(3), btc(3)]), 2);
    drop(bench);
    let bench = writer(&folder, minute(4));
    assert_eq!(bench.at("bybit:BTC", Field::Mark, minute(2)), Some(2.0));
    assert_eq!(bench.at("bybit:NEW", Field::Mark, minute(3)), Some(3.0));
}

#[test]
fn hours_fetched_into_the_running_day_reach_the_hourly_values() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let oi = Field::OpenInterest;
    for minutes in [540, 720] {
        let mut btc = row("bybit", "BTC", 1.0, minute(minutes));
        btc.open_interest = coins(1.0, minute(minutes));
        bench.record(minute(minutes), vec![btc]);
        bench.engine.tick(minute(minutes) + TICK_AT);
    }
    let id = bench.id("bybit:BTC");
    let points = [(minute(600), 2.0), (minute(660), 3.0)];
    bench.engine.fill(id, oi, &points, minute(721)).unwrap();
    assert_eq!(bench.at("bybit:BTC", oi, minute(660)), Some(3.0));
    bench.engine.tick(PACKED);
    assert!(bench.live.read().days.is_empty());
    let hours = |bench: &Bench<Writer>| {
        [540, 600, 660, 720].map(|minutes| bench.at("bybit:BTC", oi, minute(minutes)))
    };
    let expected = [1.0, 2.0, 3.0, 1.0].map(Some);
    assert_eq!(hours(&bench), expected);

    // As the first version packed it.
    let first_version = format!(
        "UPDATE day SET hours_due = 0, backup_due = 0;
         DELETE FROM hourly WHERE hour IN ({0}, {0} + 1);
         DELETE FROM meta WHERE key = 'hours_repaired';",
        hour_of(minute(600))
    );
    bench
        .engine
        .database()
        .execute_batch(&first_version)
        .unwrap();
    assert_eq!(hours(&bench)[1], None);
    drop(bench);
    let file = folder.join("backup/2026-12-28.sqlite");
    fs::remove_file(&file).unwrap();
    let mut bench = writer(&folder, PACKED + MINUTE);
    bench.engine.tick(PACKED + MINUTE);
    assert_eq!(hours(&bench), expected);
    assert!(file.exists());
    // Only once.
    fs::remove_file(&file).unwrap();
    drop(bench);
    let mut bench = writer(&folder, PACKED + 2 * MINUTE);
    bench.engine.tick(PACKED + 2 * MINUTE);
    assert!(!file.exists());
}

#[test]
fn a_price_that_agrees_for_six_hours_makes_it_that_coin_again() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    for minutes in (0..=600).step_by(5) {
        let is_far = minutes < 75;
        let mut quotes = vec![
            row("bybit", "PRL", 1.0, minute(minutes)),
            // Away once more in between: the hours count anew.
            row(
                "lighterxyz",
                "PRL",
                if is_far || minutes == 200 { 40.0 } else { 1.05 },
                minute(minutes),
            ),
            row("bybit", "TWO", 1.0, minute(minutes)),
            row(
                "nado",
                "TWO",
                if is_far { 2.0 } else { 1.05 },
                minute(minutes),
            ),
            row("bybit", "GAP", 1.0, minute(minutes)),
            row("nado", "PRL", 1.0, minute(minutes)),
            row("nado", "GAP", 1.0, minute(minutes)),
        ];
        // Away for two moments, and without a price between them.
        if [10, 90].contains(&minutes) {
            quotes.push(row("lighterxyz", "GAP", 3.0, minute(minutes)));
        }
        for quote in quotes {
            bench.record(minute(minutes), vec![quote]);
        }
        bench.engine.tick(minute(minutes) + TICK_AT);
        let is_split = |native_id: &str| bench.coin(native_id).contains('@');
        let split = (60..565).contains(&minutes);
        assert_eq!(is_split("lighterxyz:PRL"), split, "after {minutes} minutes");
        for two in ["bybit:TWO", "nado:TWO"] {
            let split = (60..435).contains(&minutes);
            assert_eq!(is_split(two), split, "{two} after {minutes} minutes");
        }
        assert!(minutes < 10 || !is_split("lighterxyz:GAP"));
    }
    drop(bench);
    let mut bench = writer(&folder, minute(601));
    bench.record(minute(601), vec![row("nado", "TWO", 1.0, minute(601))]);
    assert_eq!(bench.coin("nado:TWO"), "TWO");
}

#[test]
fn a_clock_that_was_ahead_for_a_while_loses_nothing() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let btc = |mark: f64, at: i64| vec![row("bybit", "BTC", mark, at)];
    let (before, after) = (minute(1_380), minute(1_390));
    bench.record(before, btc(1.0, before));
    // A quarter of an hour into Tuesday, by the clock.
    let ahead = MONDAY + DAY + 15 * MINUTE;
    bench.record(ahead, btc(2.0, ahead));
    bench.engine.tick(ahead + TICK_AT);
    assert!(!folder.join("2026-12-28.log").exists());
    let marks = |bench: &Bench<Writer>| {
        [before, after, ahead].map(|at| bench.at("bybit:BTC", Field::Mark, at))
    };
    let expected = [1.0, 3.0, 2.0].map(Some);
    // The clock is right again.
    assert_eq!(bench.record(after, btc(3.0, after)), 1);
    assert_eq!(marks(&bench), expected);
    bench.engine.tick(after + TICK_AT);
    drop(bench);
    let mut bench = writer(&folder, after + MINUTE);
    assert_eq!(marks(&bench), expected);
    assert_eq!(bench.record(after, btc(3.0, after)), 1);
    bench.engine.tick(ahead + TICK_AT);
    assert_eq!(bench.live.read().days.len(), 1);
    assert_eq!(marks(&bench), expected);
    drop(bench);
    let bench = writer(&folder, ahead + MINUTE);
    assert_eq!(marks(&bench), expected);
}

#[test]
fn what_is_cut_off_a_log_is_kept_beside_it() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    for minutes in 0..3 {
        let btc = row("bybit", "BTC", 1.0, minute(minutes));
        bench.record(minute(minutes), vec![btc]);
    }
    drop(bench);
    let path = folder.join("2026-12-28.log");
    let mut bytes = fs::read(&path).unwrap();
    // The number of rows of the second round.
    bytes[36 + 6] = 0x7f;
    fs::write(&path, &bytes).unwrap();
    let bench = writer(&folder, minute(3));
    assert_eq!(bench.at("bybit:BTC", Field::Mark, MONDAY), Some(1.0));
    assert_eq!(fs::read(&path).unwrap(), bytes[..36]);
    let kept = fs::read(folder.join("2026-12-28.log.torn")).unwrap();
    assert_eq!(kept, bytes[36..]);
}

#[test]
fn a_market_only_the_log_knows_keeps_its_number() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    bench.record(MONDAY, vec![row("bybit", "BTC", 1.0, 1)]);
    bench.record(minute(1), vec![row("bybit", "NEW", 2.0, 1)]);
    let lost = bench.id("bybit:NEW");
    drop(bench);
    // Restored from yesterday's copy.
    let conn = Connection::open(folder.join(DATABASE)).unwrap();
    conn.execute("DELETE FROM market WHERE id = ?1", [lost])
        .unwrap();
    let mut bench = writer(&folder, minute(2));
    bench.record(minute(2), vec![row("bybit", "OTHER", 3.0, 3)]);
    assert_ne!(bench.id("bybit:OTHER"), lost);
    assert_eq!(bench.at("bybit:OTHER", Field::Mark, minute(1)), None);
    assert_eq!(bench.at("bybit:OTHER", Field::Mark, minute(2)), Some(3.0));
}

#[test]
fn a_day_is_packed_only_after_its_hours_are_written() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    record_day(&mut bench, MONDAY);
    let refuse = "CREATE TRIGGER refuse BEFORE INSERT ON hourly
                  BEGIN SELECT RAISE(ABORT, 'no space'); END";
    bench.engine.database().execute_batch(refuse).unwrap();
    bench.engine.tick(PACKED);
    assert_eq!(bench.live.read().days.len(), 1);
    let drop = "DROP TRIGGER refuse";
    bench.engine.database().execute_batch(drop).unwrap();
    bench.engine.tick(PACKED + MINUTE);
    assert!(bench.live.read().days.is_empty());
    let first = hour_of(MONDAY);
    let hours: Vec<i64> = bench
        .conn
        .prepare("SELECT DISTINCT hour FROM total ORDER BY hour")
        .unwrap()
        .query_map([], |row| Ok(row.get::<_, i64>(0)? - first))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(hours, (0..24).collect::<Vec<_>>());
}

#[test]
fn readers_do_not_wait_while_a_unit_is_saved() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    bench.record(MONDAY, vec![row("bybit", "BTC", 1.0, 1)]);
    let id = bench.id("bybit:BTC");
    // The disk takes its time.
    let busy = Connection::open(folder.join(DATABASE)).unwrap();
    busy.execute_batch("BEGIN IMMEDIATE").unwrap();
    let live = bench.live.clone();
    let mut engine = bench.engine;
    let saving = std::thread::spawn(move || {
        engine
            .set_unit(id, Field::OpenInterest, Unit::Coins)
            .unwrap();
    });
    for _ in 0..20 {
        std::thread::sleep(Duration::from_millis(10));
        assert!(live.try_read().is_some());
    }
    assert!(!saving.is_finished());
    busy.execute_batch("ROLLBACK").unwrap();
    saving.join().unwrap();
    let unit = live.read().markets.get(id).unwrap().oi_unit;
    assert_eq!(unit, Some(Unit::Coins));
}

#[test]
fn totals_compare_only_exchanges_that_were_recorded_a_day_ago() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let tuesday = MONDAY + DAY;
    let market = |exchange: &str, base: &str, mark, oi, funding: Option<f64>, at| {
        let mut row = row(exchange, base, mark, at);
        row.open_interest = coins(oi, at);
        row.volume = Some(Amount {
            coins: None,
            dollars: Some(1_000.0),
            received_at: at,
        });
        row.funding = funding.map(|value| Reading {
            value,
            received_at: at,
        });
        row
    };
    let monday = MONDAY + 30 * MINUTE;
    let now = tuesday + 30 * MINUTE;
    bench.record(
        monday,
        vec![
            market("bybit", "BTC", 100.0, 10.0, None, monday),
            market("bybit", "GONE", 1.0, 1_000.0, None, monday),
        ],
    );
    bench.record(
        monday,
        vec![market("nado", "BTC", 100.0, 500.0, None, monday)],
    );
    bench.engine.tick(monday + TICK_AT);
    let early = bench.figures().totals.clone();
    assert_eq!((early.oi_change_24h, early.coins.len()), (None, 2));

    let mut dated = market("bybit", "BTC", 110.0, 5.0, Some(500.0), now);
    dated.identity.market_id = "dated".into();
    dated.identity.native_id = "dated".into();
    dated.identity.market_type = UnifiedMarketType::Future;
    let btc = market("bybit", "BTC", 110.0, 20.0, Some(10.0), now);
    let new = market("bybit", "NEW", 1.0, 700.0, None, now);
    bench.record(now, vec![btc, dated, new]);
    // Recorded for the first time, and it would pass for growth.
    bench.record(
        now,
        vec![market("kucoin", "BTC", 110.0, 60.0, Some(2.0), now)],
    );
    let mut no_oi = market("txflow", "BTC", 110.0, 1.0, Some(900.0), now);
    no_oi.open_interest = None;
    bench.record(now, vec![no_oi]);
    bench.engine.tick(now + TICK_AT);
    bench.engine.tick(now + TICK_AT);
    let totals = bench.figures().totals.clone();

    // Bybit alone: 25 × 110 + 700 against 10 × 100 + 1,000.
    close(totals.oi_change_24h, 72.5);
    assert_eq!(totals.silent, ["nado"]);
    close(totals.all.oi_usd, 85.0 * 110.0 + 700.0);
    assert_eq!(totals.all.markets, 5);
    let names: Vec<_> = totals.exchanges.iter().map(|g| g.key.as_str()).collect();
    assert_eq!(names, ["kucoin", "bybit", "txflow"]);
    assert_eq!(totals.exchanges[0].oi_change_24h, None);
    close(totals.exchanges[1].oi_change_24h, 72.5);
    assert_eq!(totals.exchanges[2].total.oi_usd, None);
    assert_eq!(totals.exchanges[2].largest, None);

    let btc = &totals.coins[0];
    assert_eq!((btc.key.as_str(), btc.exchanges), ("BTC", 3));
    close(btc.oi_change_24h, 175.0);
    // (20 × 10 + 60 × 2) ÷ 80: neither the dated future nor the market
    // without open interest counts.
    close(btc.total.funding, 4.0);
    let member = |exchange: &str, weight, apr| Funding {
        exchange: exchange.into(),
        weight,
        apr,
    };
    let members = [member("kucoin", 75.0, 2.0), member("bybit", 25.0, 10.0)];
    assert_eq!(btc.funding, members);
    let largest = btc.largest.as_ref().unwrap();
    assert_eq!(largest.identity.exchange, "kucoin");
    assert_eq!(totals.coins[1].key, "NEW");
    assert_eq!(totals.coins[1].oi_change_24h, None);
}

#[test]
fn totals_follow_a_coin_that_got_another_name() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let market = |exchange: &str, base: &str, mark: f64, minutes: i64| {
        let mut market = row(exchange, base, mark, minute(minutes));
        market.open_interest = coins(10.0, minute(minutes));
        vec![market]
    };
    let hour_of_rounds = |bench: &mut Bench<Writer>, minutes: i64, base: &str| {
        // One exchange names it differently, until the rule knows better.
        let mut renamed = market("nado", base, 100.0, minutes);
        renamed[0].identity.market_id = "the same market".into();
        bench.record(minute(minutes), renamed);
        bench.record(minute(minutes), market("bybit", "XAUX", 100.0, minutes));
        bench.record(minute(minutes), market("bybit", "BTC", 7.0, minutes));
    };
    // Thirty hours: more than one step, and one of them in a packed day.
    let last = 30 * 60;
    for minutes in (0..=last).step_by(60) {
        hour_of_rounds(&mut bench, minutes, "GOLDX");
        bench.engine.tick(minute(minutes) + TICK_AT);
    }
    for minutes in 1..5 {
        bench.engine.tick(minute(last + minutes) + TICK_AT);
    }
    let sums = |bench: &Bench<Writer>, coin: &str| -> Vec<(i64, f64, i64)> {
        bench
            .conn
            .prepare(
                "SELECT hour, oi_usd, markets FROM total WHERE kind = 2 AND key = ?1 ORDER BY hour",
            )
            .unwrap()
            .query_map([coin], |row| {
                Ok((
                    row.get::<_, i64>(0)? - hour_of(MONDAY),
                    row.get(1)?,
                    row.get(2)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    let hours = |oi: f64, markets: i64| (0..=30).map(|h| (h, oi, markets)).collect::<Vec<_>>();
    assert_eq!(sums(&bench, "GOLDX"), hours(1_000.0, 1));
    let btc = sums(&bench, "BTC");
    hour_of_rounds(&mut bench, last + 5, "XAUX");
    assert_eq!(bench.coin("nado:XAUX"), "XAUX");

    bench.engine.tick(minute(last + 5) + TICK_AT);
    // A part of it. A restart goes on with the rest.
    assert!(!sums(&bench, "GOLDX").is_empty());
    assert!(sums(&bench, "GOLDX").len() < 31);
    drop(bench);
    let mut bench = writer(&folder, minute(last + 6));
    for minutes in 6..9 {
        bench.engine.tick(minute(last + minutes) + TICK_AT);
    }
    assert_eq!(sums(&bench, "GOLDX"), []);
    assert_eq!(sums(&bench, "XAUX"), hours(2_000.0, 2));
    assert_eq!(sums(&bench, "BTC"), btc);
    let due = |sql: &str| -> i64 { bench.conn.query_row(sql, [], |row| row.get(0)).unwrap() };
    assert_eq!(due("SELECT COUNT(*) FROM coin_due"), 0);
    // The copy of the packed day was made again.
    let copy = open_read_only(&folder.join("backup/2026-12-28.sqlite")).unwrap();
    let old = "SELECT COUNT(*) FROM total WHERE key = 'GOLDX'";
    let old: i64 = copy.query_row(old, [], |row| row.get(0)).unwrap();
    assert_eq!(old, 0);
}

#[test]
fn no_totals_are_kept_of_the_time_before_the_first_round() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let mut btc = row("bybit", "BTC", 1.0, minute(601));
    btc.open_interest = coins(1.0, minute(601));
    bench.record(minute(601), vec![btc]);
    let id = bench.id("bybit:BTC");
    let hours = [(minute(540), 2.0), (minute(600), 2.0)];
    for field in [Field::OpenInterest, Field::Mark] {
        bench.engine.fill(id, field, &hours, minute(602)).unwrap();
    }
    bench.engine.tick(minute(660) + TICK_AT);
    let count = |bench: &Bench<Writer>| -> i64 {
        let count = "SELECT COUNT(*) FROM total";
        bench.conn.query_row(count, [], |row| row.get(0)).unwrap()
    };
    assert_eq!(count(&bench), 0);
    let oi = bench.at("bybit:BTC", Field::OpenInterest, minute(540));
    assert_eq!(oi, Some(2.0));
    // As the first version left them.
    let first_version = "DELETE FROM meta WHERE key = 'hours_repaired';
                         INSERT INTO total SELECT 0, '', hour, 1, 1, 1, 1 FROM hourly GROUP BY hour;";
    bench
        .engine
        .database()
        .execute_batch(first_version)
        .unwrap();
    assert_eq!(count(&bench), 2);
    drop(bench);
    assert_eq!(count(&writer(&folder, minute(661))), 0);
}

/// What is unusual, without its times: market, measure, value and usual large
/// move to a tenth.
fn unusual(figures: &Figures) -> Vec<(String, Measure, String, String)> {
    let rows = figures.unusual.rows.iter();
    rows.map(|row| {
        let tenth = |value: f64| format!("{value:.1}");
        let id = row.market.identity.native_id.clone();
        (id, row.measure, tenth(row.value), tenth(row.usual_large))
    })
    .collect()
}

/// A market with all that is measured, at its usual.
fn calm(base: &str, at: i64) -> RoundRow {
    let mut calm = row("bybit", base, 10.0, at);
    calm.open_interest = coins(1e6, at);
    calm.funding = Some(Reading {
        value: 10.95,
        received_at: at,
    });
    calm.volume = Some(Amount {
        coins: None,
        dollars: Some(5e7),
        received_at: at,
    });
    calm
}

/// Thirty days of full hours. `lively` moves by a quarter every hour, `small`
/// has little open and `new` was listed three days ago.
fn record_thirty_days(bench: &mut Bench<Writer>) -> i64 {
    let end = MONDAY + 30 * DAY + 12 * HOUR;
    for hour in (MONDAY..=end).step_by(HOUR as usize) {
        let mut lively = calm("lively", hour);
        if hour_of(hour) % 2 == 0 {
            lively.open_interest = coins(1.25e6, hour);
        }
        let mut small = calm("small", hour);
        small.open_interest = coins(5e4, hour);
        let mut rows = vec![calm("flat", hour), calm("jump", hour), lively, small];
        if hour >= end - 3 * DAY {
            rows.push(calm("new", hour));
        }
        bench.record(hour, rows);
        if hour % DAY == HOUR || hour == end {
            bench.engine.tick(hour + 50_000);
        }
    }
    end
}

#[test]
fn after_thirty_flat_days_only_the_market_that_jumps_is_unusual() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let end = record_thirty_days(&mut bench);
    let figures = bench.figures();
    assert_eq!(unusual(&figures), []);
    // Three days are not enough, and what is small is not looked at.
    assert_eq!(
        (figures.unusual.learning, figures.unusual.history_days),
        (1, 30)
    );

    let hour = |bench: &mut Bench<Writer>, minutes: i64, jumped: f64| {
        let at = end + minutes * MINUTE;
        let mut rows = ["flat", "jump", "lively", "small", "new"].map(|base| calm(base, at));
        for (row, coins_now) in rows.iter_mut().zip([1e6, jumped, 1.25e6, 9e4, 2e6]) {
            row.open_interest = coins(coins_now, at);
        }
        bench.record(at, rows.to_vec());
        bench.engine.tick(at + 50_000);
        bench.figures()
    };
    let jump = |value: &str| {
        let (value, large) = (value.to_string(), "1.0".to_string());
        (
            "bybit:jump".to_string(),
            Measure::OpenInterest,
            value,
            large,
        )
    };
    // 1.8% in the hour is not twice the least usual large move yet.
    assert_eq!(unusual(&hour(&mut bench, 60, 1.018e6)), []);
    let figures = hour(&mut bench, 61, 1.184e6);
    assert_eq!(unusual(&figures), [jump("18.4")]);
    let row = &figures.unusual.rows[0];
    close(Some(row.times), 18.4);
    assert_eq!((row.usual, row.since), (0.0, end + 61 * MINUTE));
    assert_eq!(row.oi_usd, 1.184e7);

    // Under twice it is not listed, and it goes on until under 1.5 times.
    assert_eq!(unusual(&hour(&mut bench, 62, 1.016e6)), []);
    let figures = hour(&mut bench, 63, 1.03e6);
    assert_eq!(unusual(&figures), [jump("3.0")]);
    assert_eq!(figures.unusual.rows[0].since, end + 61 * MINUTE);

    // A start finds in the log when it began.
    drop(bench);
    let mut bench = writer(&folder, end + 63 * MINUTE);
    bench.engine.tick(end + 63 * MINUTE + 55_000);
    assert_eq!(bench.figures().unusual, figures.unusual);
    let mut reader = follower(&folder, end + 63 * MINUTE);
    reader.engine.tick(end + 63 * MINUTE + 55_000);
    assert_eq!(reader.figures().unusual, figures.unusual);

    assert_eq!(unusual(&hour(&mut bench, 64, 1.014e6)), []);
    let figures = hour(&mut bench, 65, 1.04e6);
    assert_eq!(figures.unusual.rows[0].since, end + 65 * MINUTE);
}

#[test]
fn price_funding_and_volume_are_held_against_their_own_thirty_days() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let end = record_thirty_days(&mut bench);
    let at = end + HOUR;
    let mut jump = calm("jump", at);
    jump.mark = Some(Reading {
        value: 9.8,
        received_at: at,
    });
    jump.funding = Some(Reading {
        value: -39.05,
        received_at: at,
    });
    jump.volume = Some(Amount {
        coins: None,
        dollars: Some(2e8),
        received_at: at,
    });
    // Out of the coin's own price nothing comes: its coins stay the same.
    bench.record(at, vec![calm("flat", at), jump]);
    bench.engine.tick(at + 50_000);
    let figures = bench.figures();
    let row = |measure, value: &str, large: &str| {
        (
            "bybit:jump".to_string(),
            measure,
            value.into(),
            large.into(),
        )
    };
    assert_eq!(
        unusual(&figures),
        [
            row(Measure::Volume, "300.0", "25.0"),
            row(Measure::Funding, "-39.0", "5.0"),
            row(Measure::Price, "-2.0", "0.5"),
        ]
    );
    let rows = &figures.unusual.rows;
    assert_eq!((rows[0].times, rows[0].usual), (12.0, 0.0));
    close(Some(rows[1].times), 10.0);
    close(Some(rows[1].usual), 10.95);
}

/// 5,285 markets with thirty days of every value.
#[test]
#[ignore = "benchmark; run with --release -- --ignored --nocapture"]
fn a_round_of_every_market_is_scanned_in_under_50_ms() {
    const MARKETS: usize = 5_285;
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let now = MONDAY + 30 * DAY;
    let rows = |at: i64| -> Vec<RoundRow> {
        let of = |n: usize| {
            let mut market = calm(&format!("M{n}"), at);
            // One in ten has moved at this hour.
            let moved = if at == now && n.is_multiple_of(10) {
                1.2
            } else {
                1.0
            };
            market.open_interest = coins(1e6 * moved, at);
            market
        };
        (0..MARKETS).map(of).collect()
    };
    bench.record(now - HOUR, rows(now - HOUR));
    bench.record(now, rows(now));
    let hourly = |hour: i64, field: u8| -> Vec<u8> {
        let value = |id: usize| {
            let noise = ((id as i64 * 7_919 + hour * 104_729) % 1_000) as f32 / 1e6;
            [1e6, 10.0, 10.0, 10.95, 5e7][field as usize] * (1.0 + noise)
        };
        let values = (0..=MARKETS).flat_map(|id| value(id).to_le_bytes());
        values.collect()
    };
    transact(bench.engine.database(), |db| {
        for hour in hour_of(now) - 720..=hour_of(now) {
            for field in 0..5u8 {
                let row = (hour, field, hourly(hour, field));
                db.execute("INSERT INTO hourly VALUES (?1, ?2, ?3)", row)?;
            }
        }
        Ok(())
    })
    .unwrap();
    bench.engine.tick(now + 50_000);
    let markets = bench.figures().markets.clone();
    let volume = instant(&bench.live, &bench.conn, Field::Volume, now).unwrap();
    let mut scanner = Scanner::default();
    let mut round = |at: i64| {
        let start = std::time::Instant::now();
        let found = scanner.round(&bench.live, &bench.conn, at, &markets, &volume);
        (found.unwrap(), start.elapsed())
    };
    let (_, first) = round(now);
    let (found, next) = round(now + MINUTE);
    let (_, hourly) = round(now + HOUR);
    println!("after a start {first:?}, each minute {next:?}, each hour {hourly:?}");
    assert_eq!(
        (found.rows.len(), found.learning),
        (MARKETS.div_ceil(10), 0)
    );
    assert!(next < std::time::Duration::from_millis(50), "{next:?}");
}

/// Open interest by price of what `bench` recorded in the first `minutes` of
/// Monday.
fn profile_of(bench: &Bench<Writer>, native_id: &str, minutes: i64, rows: usize) -> OiProfile {
    let id = bench.id(native_id);
    let market = bench.live.read().markets.get(id).unwrap().clone();
    let span = Span {
        from: MONDAY,
        until: minute(minutes),
        step: MINUTE,
    };
    read::oi_profile(&bench.live, &bench.conn, &market, span, rows).unwrap()
}

#[test]
fn open_interest_by_price_adds_up_to_its_change_without_the_gaps() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    // Up from 100 to 130 while it grows, a gap in which 5,000 come and the
    // price falls, then down to 71 while it shrinks. Every second minute
    // wobbles by 40.
    let oi = |n: i64| match n {
        0..30 => 1_000.0 + 10.0 * n as f64,
        _ => 6_290.0 - 7.0 * (n - 41) as f64,
    };
    let mark = |n: i64| if n < 30 { 100 + n } else { 100 - (n - 41) } as f64;
    let wobbles = |n: i64| if n % 5 == 2 { 40.0 } else { 0.0 };
    for n in (0..30).chain(41..71) {
        let mut pepe = row("bybit", "1000PEPE", mark(n), minute(n));
        pepe.open_interest = coins(oi(n) + wobbles(n), minute(n));
        bench.record(minute(n), vec![pepe]);
    }

    let profile = profile_of(&bench, "bybit:1000PEPE", 71, 20);
    assert_eq!(profile.covered_from, Some(MONDAY));
    assert_eq!(profile.skipped, 1);
    let sum = |amount: fn(&ProfileRow) -> f64| profile.rows.iter().map(amount).sum::<f64>();
    let (added, removed) = (sum(|row| row.added), sum(|row| row.removed));
    // In PEPE, and nothing of the wobble or of the gap.
    close(Some(added), 290.0 * 1_000.0);
    close(Some(removed), 203.0 * 1_000.0);
    let without_gap = oi(70) - oi(0) - (oi(41) - oi(29));
    close(profile.net, without_gap * 1_000.0);
    close(profile.net, added - removed);

    // As quoted, side by side, and each change where the price was.
    assert_eq!(profile.rows.len(), 20);
    for pair in profile.rows.windows(2) {
        assert!(pair[0].low < pair[0].high && pair[0].high == pair[1].low);
    }
    assert!(profile.rows[0].low > 71.0 && profile.rows[19].high < 130.0);
    for row in &profile.rows {
        assert!(row.added == 0.0 || row.high > 100.0, "{row:?}");
        assert!(row.removed == 0.0 || row.low < 100.0, "{row:?}");
    }

    // Packed, the day says the same.
    bench.engine.tick(PACKED);
    assert_eq!(profile_of(&bench, "bybit:1000PEPE", 71, 20), profile);
}

#[test]
fn a_moving_price_alone_adds_no_open_interest() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    let dollars = |dollars, received_at| {
        Some(Amount {
            coins: None,
            dollars: Some(dollars),
            received_at,
        })
    };
    for n in 0..60 {
        let (at, mark) = (minute(n), 50_000.0 + 100.0 * n as f64);
        // Lighter multiplies 1,000 coins by its own price.
        let mut linear = row("lighterxyz", "BTC", mark, at);
        linear.open_interest = dollars(1_000.0 * mark, at);
        bench.record(at, vec![linear]);
        // An inverse contract is worth dollars. In the last step 1.1 million
        // of them come.
        let mut inverse = row("bybit", "BTC", mark, at);
        inverse.identity.quote = "USD".into();
        inverse.identity.settle = Some("BTC".into());
        let come = if n == 59 { 1.1e6 } else { 0.0 };
        inverse.open_interest = dollars(5e8 + come, at);
        // Another market's price says nothing about either.
        let mut other = row("bybit", "BTCPERP", mark, at);
        other.identity.base = "BTC".into();
        other.mark.as_mut().unwrap().value *= 1.0 + 0.001 * (n % 7) as f64;
        bench.record(at, vec![inverse, other]);
    }
    let linear = profile_of(&bench, "lighterxyz:BTC", 60, 20);
    // To the six digits that are stored of both.
    assert!(linear.net.unwrap().abs() < 0.01, "{linear:?}");
    assert!(linear.rows.iter().all(|row| row.added < 0.05));

    let inverse = profile_of(&bench, "bybit:BTC", 60, 20);
    let price = (54..60).map(|n| 50_000.0 + 100.0 * n as f64).sum::<f64>() / 6.0;
    close(inverse.net, 1.1e6 / price);
    assert_eq!(inverse.rows[19].added, inverse.net.unwrap());
}

#[test]
fn open_interest_without_a_price_is_not_covered() {
    let folder = Folder::new();
    let mut bench = writer(&folder, MONDAY);
    for n in 0..40 {
        let mut btc = row("bybit", "BTC", 50_000.0, minute(n));
        btc.open_interest = coins(1_000.0 + n as f64, minute(n));
        // Bybit's own past has no prices.
        btc.mark = btc.mark.filter(|_| n >= 20);
        bench.record(minute(n), vec![btc]);
    }
    let priced = profile_of(&bench, "bybit:BTC", 40, 20);
    assert_eq!(priced.covered_from, Some(minute(20)));
    assert_eq!((priced.net, priced.skipped), (Some(19.0), 0));
    // One price has no height, and yet a row.
    let row = priced.rows[0];
    assert_eq!((priced.rows.len(), row.added), (1, 19.0));
    assert!(row.low < 50_000.0 && 50_000.0 < row.high);

    let unpriced = profile_of(&bench, "bybit:BTC", 20, 20);
    assert_eq!(unpriced, OiProfile::default());
}
