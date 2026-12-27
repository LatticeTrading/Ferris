#![cfg(unix)]
//! What the recorder's hourly totals become in `/v1/series`. The rounds are
//! recorded as the server does it; the hours before are written by hand.

use std::path::PathBuf;

use axum::http::StatusCode;
use ferris_market_data_backend::{
    models::UnifiedMarketType,
    recorder::{
        Amount, Identity, Reading, Recorder, RecorderConfig, Round, RoundRow, Sides, HOUR, MINUTE,
    },
};
use serde_json::{json, Value};

#[allow(dead_code)]
#[path = "support/series.rs"]
mod support;
use support::{points, Harness, Setup};

struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        let name = format!("ferris-series-recorder-{}", std::process::id());
        let folder = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&folder);
        Self(folder)
    }

    async fn recorder(&self) -> Recorder {
        Recorder::start(RecorderConfig {
            path: Some(self.0.clone()),
            ..RecorderConfig::default()
        })
        .await
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn market_id(exchange: &str, base: &str) -> String {
    format!("[\"{exchange}\",\"perp\",null,null,\"{base}USDT\"]")
}

async fn record(recorder: &Recorder, slot: i64, exchange: &str, base: &str, mark: f64, coins: f64) {
    let row = RoundRow {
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
            received_at: slot,
        }),
        mark: Some(Reading {
            value: mark,
            received_at: slot,
        }),
        index: None,
        funding: None,
        volume: None,
    };
    let round = Round {
        slot,
        exchange: exchange.into(),
        rows: vec![row],
    };
    assert_eq!(recorder.record(round).await.unwrap(), 1);
}

async fn past(harness: &Harness, id: &str) -> (Vec<(i64, f64)>, Value) {
    let body = harness.body(&format!("/v1/series/{id}")).await;
    (points(&body), body)
}

#[tokio::test]
async fn recorded_totals_become_hourly_series() {
    let folder = Folder::new();
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    let slot = now.unwrap().as_millis() as i64 / MINUTE * MINUTE;
    // Before the hours a restart adds up itself.
    let hour = slot / HOUR - 100;
    let recorder = folder.recorder().await;
    record(&recorder, slot, "bybit", "BTC", 50_000.0, 1_000.0).await;
    record(&recorder, slot, "nado", "BTC", 50_000.0, 100.0).await;
    // Under $10M: not listed.
    record(&recorder, slot, "nado", "ETH", 2_000.0, 10.0).await;
    let totals = move |db: &rusqlite::Transaction| {
        let mut insert = db.prepare(
            "INSERT INTO total (kind, key, hour, oi_usd, volume_usd, funding, markets)
             VALUES (?1, ?2, ?3, ?4, NULL, ?5, 1)",
        )?;
        for (kind, key, hour, oi, funding) in [
            (0, "", hour, Some(100e6), None),
            (0, "", hour + 1, None, None),
            (0, "", hour + 3, Some(200e6), None),
            (1, "bybit", hour, Some(60e6), None),
            (2, "BTC", hour, Some(25e6), Some(5.5)),
            (2, "BTC", hour + 1, Some(26e6), Some(-1.0)),
            (2, "BTC", hour + 3, Some(100e6), None::<f64>),
        ] {
            insert.execute((kind, key, hour, oi, funding))?;
        }
        Ok(())
    };
    recorder.store(true).unwrap().write(totals).await.unwrap();
    recorder.stop().await;

    let mut setup = Setup::new();
    let recorder = folder.recorder().await;
    // A start works them out behind the first requests.
    recorder.figures().await.unwrap();
    setup.recorder = Some(recorder);
    let harness = setup.start().await;
    let group = "?group=open%20interest%20and%20funding";
    assert_eq!(
        harness.ids(group).await,
        [
            "market.open-interest",
            "exchange.bybit.open-interest",
            "exchange.nado.open-interest",
            "asset.btc.open-interest",
            "asset.btc.open-interest-share",
            "asset.btc.funding"
        ]
    );
    // The recorder knows the market: no catalog is asked.
    let market = market_id("nado", "BTC")
        .replace('"', "%22")
        .replace(['[', ']'], "");
    let body = harness
        .body(&format!("/v1/series?marketId=%5B{market}%5D"))
        .await;
    assert_eq!(body["asset"], "btc");

    let at = |after: i64| (hour + after) * HOUR;
    let old = |history: Vec<(i64, f64)>| -> Vec<(i64, f64)> {
        history
            .into_iter()
            .filter(|point| point.0 <= at(3))
            .collect()
    };
    let (history, body) = past(&harness, "market.open-interest").await;
    assert_eq!(old(history), [(at(0), 100e6), (at(3), 200e6)]);
    assert_eq!(
        (&body["step"], &body["partial"]),
        (&json!("hour"), &json!(false))
    );
    assert_eq!(body["credit"], "Data: Lattice");
    assert_eq!(
        body["parts"],
        json!([{"name": "Bybit", "value": 50e6}, {"name": "Nado", "value": 5.02e6}])
    );
    assert_eq!(body["facts"][0]["label"], "Recorded since");
    let (history, body) = past(&harness, "exchange.bybit.open-interest").await;
    assert_eq!(old(history), [(at(0), 60e6)]);
    assert_eq!(body["parts"], json!([{"name": "BTC", "value": 50e6}]));

    // Only the hours that both have, as a fraction.
    let (history, body) = past(&harness, "asset.btc.open-interest-share").await;
    assert_eq!(old(history), [(at(0), 0.25), (at(3), 0.5)]);
    assert_eq!(body["unit"], "percent");
    let (history, body) = past(&harness, "asset.btc.funding").await;
    assert_eq!(old(history), [(at(0), 5.5), (at(1), -1.0)]);
    assert_eq!(
        (&body["unit"], &body["baseline"]),
        (&json!("yield"), &json!(0.0))
    );
}

#[tokio::test]
async fn without_a_recorder_there_is_nothing_of_it() {
    let harness = Setup::new().start().await;
    let group = "?group=open%20interest%20and%20funding";
    assert!(harness.ids(group).await.is_empty());
    let (status, ..) = harness.get("/v1/series/market.open-interest").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
