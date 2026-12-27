#![cfg(unix)]
//! The recorder as the server and its other modules use it: its switch, its
//! routes and its database. Packing, restarts and midnight are tested beside
//! the code, where time is a parameter.

use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    process::Child,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use ferris_market_data_backend::{
    models::UnifiedMarketType,
    recorder::{
        self,
        books::Resting,
        read::{In, Of, Span},
        Amount, Book, Field, Fill, Identity, Job, Reading, Recorder, RecorderConfig, Round,
        RoundRow, Sides, StoreError, Unit, DAY, HOUR, MINUTE,
    },
};
use reqwest::StatusCode;
use serde_json::{json, Value};

#[path = "support/offline.rs"]
mod offline;

struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let name = format!("ferris-recorder-routes-{}-{name}", std::process::id());
        let folder = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&folder);
        Self(folder)
    }

    fn config(&self) -> RecorderConfig {
        RecorderConfig {
            path: Some(self.0.clone()),
            ..RecorderConfig::default()
        }
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn now() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    since.as_millis() as i64
}

fn market_id(exchange: &str, base: &str) -> String {
    format!("[\"{exchange}\",\"perp\",null,null,\"{base}USDT\"]")
}

fn row(exchange: &str, base: &str, mark: f64, coins: f64, received_at: i64) -> RoundRow {
    RoundRow {
        identity: Identity {
            market_id: market_id(exchange, base),
            exchange: exchange.into(),
            native_id: format!("{base}USDT"),
            symbol: format!("{base}/USDT"),
            market_type: UnifiedMarketType::Perp,
            base: base.into(),
            quote: "USDT".into(),
            settle: Some("USDT".into()),
            asset_class: None,
        },
        oi_sides: Sides::One,
        open_interest: Some(Amount {
            coins: Some(coins),
            dollars: None,
            received_at,
        }),
        mark: Some(Reading {
            value: mark,
            received_at,
        }),
        index: None,
        funding: None,
        volume: None,
    }
}

fn round(slot: i64, row: RoundRow) -> Round {
    Round {
        slot,
        exchange: row.identity.exchange.clone(),
        rows: vec![row],
    }
}

async fn serve(recorder: &Recorder) -> String {
    let exchanges = ["bybit", "binance", "nado"].map(String::from);
    let app = recorder::router(recorder.clone(), exchanges);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    base
}

async fn get(base: &str, path: &str) -> (StatusCode, Value) {
    let url = format!("{base}{path}");
    let response = reqwest::get(url).await.unwrap();
    (response.status(), response.json().await.unwrap())
}

#[tokio::test]
async fn rounds_reach_the_routes_and_the_read_functions() {
    let folder = Folder::new("rounds");
    let slot = now() / MINUTE * MINUTE;
    let recorder = Recorder::start(folder.config()).await;
    assert!(recorder.is_on() && recorder.runs(Job::Rounds) && recorder.runs(Job::Books));
    let mut btc = row("binance", "BTC", 49_300.0, 1_000.0, slot);
    btc.volume = Some(Amount {
        coins: Some(500.0),
        dollars: Some(24_000_000.0),
        received_at: slot,
    });
    for row in [
        row("bybit", "1000PEPE", 0.003762, 4.1e9, slot),
        btc,
        row("nado", "BTC", 49_300.0, 20.0, slot),
    ] {
        assert_eq!(recorder.record(round(slot, row)).await.unwrap(), 1);
    }
    let failed = recorder.round_failed("nado", "HTTP 429".into());
    failed.await.unwrap();

    // While it runs, nobody else writes there.
    let second = Recorder::start(folder.config()).await;
    assert!(!second.is_on() && !second.runs(Job::Rounds));
    let refused = second.record(round(slot, row("nado", "BTC", 1.0, 1.0, slot)));
    assert!(matches!(refused.await, Err(StoreError::Off)));
    second.stop().await;

    let day = Span {
        from: slot - DAY,
        until: slot + MINUTE,
        step: HOUR,
    };
    let oi = Field::OpenInterest;
    let btc = market_id("binance", "BTC");
    let history = recorder.history(&btc, oi, In::Dollars, day).await.unwrap();
    let points = history.unwrap().points;
    assert_eq!((points.len(), points[0].value), (1, 49_300_000.0));
    assert_eq!(
        recorder.history("?", oi, In::Coins, day).await.unwrap(),
        None
    );
    let exchanges = recorder.coin_history("BTC", oi, In::Coins, day).await;
    assert_eq!(exchanges.unwrap().len(), 2);
    assert_eq!(recorder.instant(oi, slot).await.unwrap().len(), 3);
    assert!(recorder.totals(Of::All, slot - DAY, slot).await.is_ok());

    let fill = |unit, time| Fill {
        market_id: btc.clone(),
        field: oi,
        unit: Some(unit),
        points: vec![(time, 900.0)],
    };
    let past = slot - 40 * DAY;
    let wrong = recorder.fill(fill(Unit::Dollars, past)).await;
    assert!(matches!(wrong, Err(StoreError::Invalid(_))));
    assert_eq!(recorder.fill(fill(Unit::Coins, past)).await.unwrap(), 1);
    recorder.note_backfill(&btc, oi, past, true).await.unwrap();
    let fetched = recorder.backfills("binance", oi).await.unwrap()[&btc];
    assert_eq!((fetched.oldest, fetched.done), (Some(past), true));
    let closes = vec![(past, 1.0), (past + DAY, 2.0)];
    let asked = (past, past + 2 * DAY);
    recorder.record_closes(&btc, asked, closes).await.unwrap();
    let closes = recorder.closes(vec![btc.clone()], past, slot).await;
    // The first day began before `past`.
    let days = closes.unwrap().remove(&btc).unwrap();
    assert_eq!(days.points.last().unwrap().value, 2.0);
    let midnight = past / DAY * DAY;
    assert_eq!(days.asked, Some((midnight, midnight + 2 * DAY)));

    // Books of a market under $5M are not shown.
    let book = |market_id: String| Book {
        market_id,
        at: slot,
        spread_bps: 0.02,
        one_percent: Resting {
            bids: 402_000.0,
            asks: 388_000.0,
            complete: true,
        },
        ten_bps: Resting {
            bids: 50_000.0,
            asks: 40_000.0,
            complete: false,
        },
    };
    let books = vec![book(btc.clone()), book(market_id("nado", "BTC"))];
    recorder.record_books(books).await.unwrap();
    recorder.stop().await;
    let stopped = recorder.record(round(slot, row("nado", "BTC", 1.0, 1.0, slot)));
    assert!(matches!(stopped.await, Err(StoreError::Stopped)));

    // A start works the figures out at once, from the log.
    let recorder = Recorder::start(folder.config()).await;
    let base = serve(&recorder).await;
    let (status, body) = get(&base, "/v1/recorder").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["source"], "ferris");
    assert_eq!(
        (&body["recordedAt"], &body["since"]),
        (&json!(slot), &json!(slot))
    );
    assert_eq!((&body["stale"], &body["coins"]), (&json!(false), &json!(2)));
    assert_eq!(body["intervalMs"], 60_000);
    assert!(body["databaseBytes"].as_u64().unwrap() > 0);
    // The start copied the day that was filled above.
    assert!(body["lastBackupAt"].as_i64().unwrap() >= slot);
    assert_eq!(
        body["exchanges"][0],
        json!({
            "exchange": "binance", "markets": 1, "since": slot, "lastAt": slot,
            "minutes24h": 1, "openInterestSince": past, "error": null,
        })
    );

    let (status, body) = get(&base, "/v1/recorder/markets").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["readyAt"]["4h"], slot + 4 * HOUR);
    assert_eq!(body["columns"].as_array().unwrap().len(), 21);
    let find = |body: &Value, exchange: &str| {
        let rows = body["rows"].as_array().unwrap();
        rows.iter().find(|row| row[0] == exchange).cloned()
    };
    assert_eq!(
        find(&body, "bybit").unwrap(),
        json!([
            "bybit",
            market_id("bybit", "1000PEPE"),
            "1000PEPE/USDT",
            "PEPE",
            1000.0,
            4.1e12,
            15_424_200.0,
            0.000003762,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null
        ])
    );
    let row = find(&body, "binance").unwrap();
    let depth = &row.as_array().unwrap()[18..];
    assert_eq!(depth, [json!(402_000.0), json!(388_000.0), json!(true)]);
    assert_eq!(find(&body, "nado").unwrap()[18], Value::Null);

    let (_, body) = get(
        &base,
        "/v1/recorder/markets?exchange=nado,binance&minOiUsd=5e6",
    )
    .await;
    assert_eq!(body["rows"].as_array().unwrap().len(), 1);
    let (_, markets) = get(&base, "/v1/recorder/markets?exchange=binance").await;
    assert_eq!(markets["columns"][8], "volume24hUsd");
    assert_eq!(markets["rows"][0][8], 24_000_000.0);
    let (status, body) = get(&base, "/v1/exchanges").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        (&body["coin"], &body["fetchedAt"]),
        (&json!("BTC"), &json!(slot))
    );
    assert_eq!(
        body["exchanges"][0],
        json!({
            "exchange": "binance", "perpVolume24hUsd": 24_000_000.0, "openInterestUsd": 49_300_000.0,
            "openInterestMissing": 0, "markets": 1, "spreadBps": 0.02, "depth10BpsUsd": 40_000.0,
            "depthIsFloor": true, "volumeTiming": null, "volumeTimingAgainst": null,
        })
    );
    let (_, body) = get(&base, "/v1/exchanges?coin=SOL").await;
    assert_eq!(body["exchanges"][0]["spreadBps"], Value::Null);
    for query in ["?coin=DOGE", "?unknown=1"] {
        let (status, _) = get(&base, &format!("/v1/exchanges{query}")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    let (status, body) = get(&base, "/v1/market-totals").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        (&body["by"], &body["silent"]),
        (&json!("exchange"), &json!([]))
    );
    let total = &body["total"];
    assert_eq!(
        (&total["exchanges"], &total["keys"]),
        (&json!(3), &json!(3))
    );
    // The same volume on every route.
    let rows = body["rows"].as_array().unwrap();
    let binance = rows.iter().find(|row| row["key"] == "binance").unwrap();
    assert_eq!(binance["volume24hUsd"], 24_000_000.0);
    assert_eq!(total["volume24hUsd"], 24_000_000.0);
    let shares: Vec<_> = body["rows"].as_array().unwrap().iter().collect();
    let shares = shares.iter().map(|row| row["oiShare"].as_f64().unwrap());
    assert!((shares.sum::<f64>() - 100.0).abs() < 0.001);
    let (_, body) = get(&base, "/v1/market-totals?by=coin&limit=1").await;
    let rows = body["rows"].as_array().unwrap();
    assert_eq!((rows.len(), &rows[0]["key"]), (1, &json!("BTC")));
    assert_eq!(rows[0]["oiUsd"], 50_286_000.0);
    assert_eq!(
        rows[0]["largest"],
        json!({"exchange": "binance", "marketId": btc})
    );
    assert_eq!(
        (&rows[0]["fundingApr"], &rows[0]["fundingLow"]),
        (&Value::Null, &Value::Null)
    );
    // Another market's spelling finds the coin; what nobody recorded does not.
    let pepe = market_id("bybit", "1000PEPE");
    let ids = json!([pepe, "[\"unknown\"]"]).to_string();
    let url = reqwest::Url::parse_with_params(
        &format!("{base}/v1/market-totals"),
        [("by", "coin"), ("limit", "1"), ("marketIds", &ids)],
    );
    let body: Value = reqwest::get(url.unwrap())
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(body["rows"].as_array().unwrap().len(), 1);
    assert_eq!(body["rows"][0]["key"], "PEPE");
    assert_eq!(body["rows"][0]["marketIds"], json!([pepe]));
    for query in [
        "?limit=0",
        "?limit=2001",
        "?by=market",
        "?unknown=1",
        "?marketIds=[]",
        "?by=coin&marketIds=BTC",
    ] {
        let (status, body) = get(&base, &format!("/v1/market-totals{query}")).await;
        assert_eq!(
            (status, &body["code"]),
            (StatusCode::BAD_REQUEST, &json!("VALIDATION_ERROR"))
        );
    }

    for (query, expected, code) in [
        ("?exchange=nowhere", 422, "INVALID_EXCHANGE"),
        ("?minOiUsd=-1", 400, "VALIDATION_ERROR"),
        ("?unknown=1", 400, "VALIDATION_ERROR"),
    ] {
        let (status, body) = get(&base, &format!("/v1/recorder/markets{query}")).await;
        assert_eq!((status.as_u16(), &body["code"]), (expected, &json!(code)));
    }
    let (status, _) = get(&base, "/v1/recorder?unknown=1").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    recorder.stop().await;
}

#[tokio::test]
async fn what_is_unusual_is_listed_the_furthest_first() {
    let folder = Folder::new("unusual");
    let slot = now() / MINUTE * MINUTE;
    let recorder = Recorder::start(folder.config()).await;
    let base = serve(&recorder).await;
    let markets = ["WET", "BTC", "SOL"].map(|base| market_id("bybit", base));
    for (base, coins) in [("WET", 1.184e6), ("BTC", 1.05e6), ("SOL", 1e6)] {
        let row = row("bybit", base, 10.0, coins, slot);
        recorder.record(round(slot, row)).await.unwrap();
    }
    // Without a past nothing is known to be normal.
    let (status, body) = get(&base, "/v1/recorder/unusual").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        (&body["historyDays"], &body["neededDays"], &body["rows"]),
        (&json!(0), &json!(7), &json!([]))
    );

    for market_id in &markets {
        let hour_ago = Fill {
            market_id: market_id.clone(),
            field: Field::OpenInterest,
            unit: Some(Unit::Coins),
            points: vec![(slot - HOUR, 1e6)],
        };
        recorder.fill(hour_ago).await.unwrap();
    }
    // Nine flat days of the first two.
    let ids = [&markets[0], &markets[1]].map(|id| recorder.market(id).unwrap().id as usize);
    let store = recorder.store(true).unwrap();
    store
        .write(move |db| {
            let mut values = vec![f32::NAN; 4];
            ids.into_iter().for_each(|id| values[id] = 1e6);
            let data: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
            let hour = slot / HOUR;
            for hour in hour - 217..hour {
                let row = (hour, Field::OpenInterest as u8, &data);
                db.execute("INSERT OR REPLACE INTO hourly VALUES (?1, ?2, ?3)", row)?;
            }
            Ok(())
        })
        .await
        .unwrap();
    recorder.stop().await;

    let recorder = Recorder::start(folder.config()).await;
    let base = serve(&recorder).await;
    let (status, body) = get(&base, "/v1/recorder/unusual").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({
            "source": "ferris", "recordedAt": slot, "stale": false,
            "historyDays": 9, "neededDays": 7, "learning": 1,
            "rows": [
                {"exchange": "bybit", "marketId": markets[0], "symbol": "WET/USDT", "coin": "WET",
                 "measure": "openInterest1h", "value": 18.4, "usual": 0.0, "usualLarge": 1.0,
                 "times": 18.4, "since": slot, "oiUsd": 11_840_000.0},
                {"exchange": "bybit", "marketId": markets[1], "symbol": "BTC/USDT", "coin": "BTC",
                 "measure": "openInterest1h", "value": 5.0, "usual": 0.0, "usualLarge": 1.0,
                 "times": 5.0, "since": slot, "oiUsd": 10_500_000.0},
            ],
        })
    );
    for query in ["?minTimes=10", "?limit=1", "?minTimes=2&limit=1"] {
        let (_, body) = get(&base, &format!("/v1/recorder/unusual{query}")).await;
        let rows = body["rows"].as_array().unwrap();
        assert_eq!((rows.len(), &rows[0]["coin"]), (1, &json!("WET")));
    }
    for query in [
        "?minTimes=1.9",
        "?minTimes=101",
        "?minTimes=NaN",
        "?limit=0",
        "?limit=501",
        "?exchange=bybit",
    ] {
        let (status, body) = get(&base, &format!("/v1/recorder/unusual{query}")).await;
        assert_eq!(
            (status, &body["code"]),
            (StatusCode::BAD_REQUEST, &json!("VALIDATION_ERROR"))
        );
    }
    recorder.stop().await;
}

#[tokio::test]
async fn open_interest_by_price_has_a_route() {
    let folder = Folder::new("profile");
    let recorder = Recorder::start(folder.config()).await;
    let slot = now() / MINUTE * MINUTE;
    let btc = market_id("binance", "BTC");
    for n in 0..=20 {
        let at = slot - (20 - n) * MINUTE;
        let mark = 49_000.0 + 10.0 * n as f64;
        let row = row("binance", "BTC", mark, 1_000.0 + n as f64, at);
        assert_eq!(recorder.record(round(at, row)).await.unwrap(), 1);
    }
    recorder.stop().await;
    // A start works the figures out at once.
    let recorder = Recorder::start(folder.config()).await;
    let base = serve(&recorder).await;
    let ask = |query: Vec<(&'static str, String)>| {
        let url = format!("{base}/v1/recorder/oi-profile");
        let url = reqwest::Url::parse_with_params(&url, query).unwrap();
        async move {
            let response = reqwest::get(url).await.unwrap();
            (response.status(), response.json::<Value>().await.unwrap())
        }
    };
    let from = slot - HOUR;
    let query = |from: i64| vec![("marketId", btc.clone()), ("from", from.to_string())];

    let (status, body) = ask(query(from)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        (&body["source"], &body["coin"]),
        (&json!("ferris"), &json!("BTC"))
    );
    assert_eq!(
        (&body["recordedAt"], &body["stale"]),
        (&json!(slot), &json!(false))
    );
    assert_eq!(
        (&body["marketId"], &body["from"]),
        (&json!(btc), &json!(from))
    );
    assert!(body["to"].as_i64().unwrap() >= slot);
    assert_eq!(body["coveredFrom"], slot - 20 * MINUTE);
    assert_eq!(
        (&body["skippedSteps"], &body["net"]),
        (&json!(0), &json!(20.0))
    );
    assert_eq!(body["columns"], json!(["low", "high", "added", "removed"]));
    let rows = body["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 60);
    let added: f64 = rows.iter().map(|row| row[2].as_f64().unwrap()).sum();
    assert!((added - 20.0).abs() < 1e-3);
    assert!(rows.iter().all(|row| row[3] == 0.0));

    // The same question within the minute has the same answer.
    assert_eq!(ask(query(from)).await.1["to"], body["to"]);
    // Up to now it goes back as far as it can, for bars of weeks.
    let (status, body) = ask(query(slot - 380 * DAY)).await;
    assert_eq!((status, &body["net"]), (StatusCode::OK, &json!(20.0)));
    assert_eq!(
        body["to"].as_i64().unwrap() - body["from"].as_i64().unwrap(),
        366 * DAY
    );
    // Before the recording there is nothing, which is no failure.
    let mut before = query(slot - 3 * DAY);
    before.push(("to", (slot - DAY).to_string()));
    let (status, body) = ask(before).await;
    assert_eq!((status, &body["rows"]), (StatusCode::OK, &json!([])));
    assert_eq!(
        (&body["coveredFrom"], &body["net"]),
        (&Value::Null, &Value::Null)
    );

    let with = |name, value: String| {
        let mut query = query(from);
        query.push((name, value));
        query
    };
    for query in [
        with("rows", "19".into()),
        with("rows", "121".into()),
        with("unknown", "1".into()),
        with("to", from.to_string()),
        query(slot + DAY),
        vec![("marketId", btc.clone())],
        vec![("from", from.to_string())],
        vec![
            ("marketId", btc.clone()),
            ("from", (slot - 367 * DAY).to_string()),
            ("to", slot.to_string()),
        ],
    ] {
        let asked = format!("{query:?}");
        let (status, body) = ask(query).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{asked}");
        assert_eq!(body["code"], "VALIDATION_ERROR");
    }
    let unknown = vec![("marketId", "?".into()), ("from", from.to_string())];
    let (status, body) = ask(unknown).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["code"], "NOT_RECORDED");
    recorder.stop().await;

    let off = Recorder::start(RecorderConfig::default()).await;
    let base = serve(&off).await;
    let (status, body) = get(&base, "/v1/recorder/oi-profile").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "RECORDER_OFF");
}

#[tokio::test]
async fn one_job_writes_here_while_the_rounds_come_from_production() {
    let production = Folder::new("production");
    let here = Folder::new("here");
    let slot = now() / MINUTE * MINUTE;
    let recording = Recorder::start(production.config()).await;
    let btc = row("binance", "BTC", 49_300.0, 1_000.0, slot);
    recording.record(round(slot, btc.clone())).await.unwrap();
    let schema = "CREATE TABLE IF NOT EXISTS app_day (app TEXT PRIMARY KEY) WITHOUT ROWID";
    let theirs = recording.store(true).unwrap();
    theirs.create(schema).await.unwrap();

    let recorder = Recorder::start(RecorderConfig {
        path: Some(here.0.clone()),
        read: Some(production.0.clone()),
        jobs: Some(BTreeSet::from([Job::Rounds, Job::Books])),
    })
    .await;
    // Production does the rounds, whatever the list says.
    let runs = [Job::Rounds, Job::Books, Job::Past].map(|job| recorder.runs(job));
    assert_eq!(runs, [false, true, false]);
    let refused = recorder.record(round(slot, btc.clone())).await;
    assert!(matches!(refused, Err(StoreError::ReadOnly)));
    assert_eq!(recorder.markets().len(), 1);
    assert_eq!(recorder.figures().await.unwrap().markets.len(), 1);

    let count = |table: &'static str| {
        move |db: &rusqlite::Connection| {
            let query = format!("SELECT COUNT(*) FROM {table}");
            db.query_row(&query, [], |row| row.get::<_, i64>(0))
        }
    };
    let reads = recorder.store(false).unwrap();
    assert!(!reads.writes());
    let refused = reads.write(|db| db.execute("DELETE FROM market", []));
    assert!(matches!(refused.await, Err(StoreError::ReadOnly)));
    assert_eq!(reads.read(count("market")).await.unwrap(), 1);
    // A table production does not have yet is empty, not an error.
    assert_eq!(reads.read(count("long_short")).await.unwrap(), 0);
    let missing_column = reads.read(|db| db.execute_batch("SELECT nothing FROM market"));
    assert!(matches!(missing_column.await, Err(StoreError::Database(_))));

    // The job's own table is written and read here.
    let resting = Resting {
        bids: 1.0,
        asks: 2.0,
        complete: false,
    };
    let book = Book {
        market_id: btc.identity.market_id.clone(),
        at: slot,
        spread_bps: 1.0,
        one_percent: resting,
        ten_bps: resting,
    };
    recorder.record_books(vec![book]).await.unwrap();
    let own = recorder.store(recorder.runs(Job::Books)).unwrap();
    assert_eq!(own.read(count("book")).await.unwrap(), 1);
    assert_eq!(reads.read(count("book")).await.unwrap(), 0);

    // A mistake in one task ends neither the thread nor the transaction rules.
    let failed = own.write(|db| {
        db.execute("DELETE FROM book", [])?;
        db.execute("DELETE FROM nowhere", [])
    });
    assert!(failed.await.is_err());
    let panicked = own.write(|_| -> rusqlite::Result<()> { panic!("a mistake") });
    assert!(panicked.await.is_err());
    assert_eq!(own.read(count("book")).await.unwrap(), 1);
    recorder.stop().await;
    recording.stop().await;
}

struct Server {
    process: Child,
    base: String,
}

impl Server {
    async fn start(settings: &[(&str, &Path)]) -> Self {
        let reserved = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = reserved.local_addr().unwrap().port();
        drop(reserved);
        let mut command = offline::backend(port);
        for name in ["RECORDER_PATH", "RECORDER_READ", "RECORDER_JOBS"] {
            command.env_remove(name);
        }
        command.envs(settings.iter().copied());
        let mut server = Self {
            process: command.spawn().unwrap(),
            base: format!("http://127.0.0.1:{port}"),
        };
        while reqwest::get(format!("{}/healthz", server.base))
            .await
            .is_err()
        {
            assert!(server.process.try_wait().unwrap().is_none(), "it exited");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        server
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

#[tokio::test]
async fn the_server_runs_with_the_recorder_off_on_and_impossible() {
    let folder = Folder::new("server");
    std::fs::create_dir_all(&folder.0).unwrap();
    let file = folder.0.join("a file, not a folder");
    std::fs::write(&file, "").unwrap();
    let nowhere = folder.0.join("missing");
    let off: [&[(&str, &Path)]; 3] = [
        &[],
        &[("RECORDER_PATH", &file)],
        &[("RECORDER_READ", &nowhere)],
    ];
    for settings in off {
        let server = Server::start(settings).await;
        for path in [
            "/v1/recorder",
            "/v1/recorder/markets?exchange=bybit",
            "/v1/recorder/unusual",
            "/v1/market-totals",
            "/v1/exchanges",
        ] {
            let (status, body) = get(&server.base, path).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{settings:?}");
            assert_eq!(body["code"], "RECORDER_OFF");
            assert!(body["message"].is_string());
        }
    }
    assert!(!nowhere.exists(), "following creates nothing");

    let path = folder.0.join("recorder");
    let first = Server::start(&[("RECORDER_PATH", &path)]).await;
    let (status, body) = get(&first.base, "/v1/recorder").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        (&body["recordedAt"], &body["stale"]),
        (&Value::Null, &json!(true))
    );
    assert_eq!(body["exchanges"], json!([]));
    // Another process on the same folder serves on without a recorder.
    let second = Server::start(&[("RECORDER_PATH", &path)]).await;
    let (status, _) = get(&second.base, "/v1/recorder").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    // And one that follows needs no lock.
    let third = Server::start(&[("RECORDER_READ", &path)]).await;
    let (status, _) = get(&third.base, "/v1/recorder").await;
    assert_eq!(status, StatusCode::OK);
}
