//! Mints and burns of stablecoins over a loopback Ethereum node. The logs were
//! read on 27 December 2026: `ethereum_logs.json` holds the turn from 22:20 to
//! 23:14 UTC on 22 December, with every issuer's log of it and a part of the
//! bridge's.

use std::sync::{Arc, Mutex};

use axum::{extract::State, http::StatusCode, Json, Router};
use ferris_market_data_backend::events::{
    record::{Kind, Record},
    sources::{stablecoins::Stablecoins, Reader, SourceError},
};
use serde_json::{json, Value};

const LOGS: &str = include_str!("fixtures/events/ethereum_logs.json");
/// Block of Circle's $55M mint at 23:01:11, and of its $63M at 23:06:11.
const FIRST_MINT: u64 = 0x197_3e43;
const SECOND_MINT: u64 = 0x197_3e5c;
/// A read stays this many blocks behind the newest.
const BEHIND: u64 = 10;
const HOUR: u64 = 1_797_980_400_000;

struct Node {
    head: Mutex<u64>,
    logs: Vec<Value>,
    /// Block range of every request for logs.
    asked: Mutex<Vec<(u64, u64)>>,
    /// Requests for logs from this block on fail.
    fails_from: Mutex<u64>,
    source: Stablecoins,
}

impl Node {
    async fn start(logs: Vec<Value>, head: u64) -> Arc<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let node = Arc::new(Self {
            head: Mutex::new(head),
            logs,
            asked: Mutex::default(),
            fails_from: Mutex::new(u64::MAX),
            source: Stablecoins::new(&base).unwrap(),
        });
        let mock = Router::new()
            .fallback(Self::respond)
            .with_state(node.clone());
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
        node
    }

    async fn respond(
        State(node): State<Arc<Self>>,
        Json(asked): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        let head = *node.head.lock().unwrap();
        if asked["method"] == "eth_blockNumber" {
            return (
                StatusCode::OK,
                Json(json!({ "result": format!("{head:#x}") })),
            );
        }
        let filter = &asked["params"][0];
        let (from, to) = (block(&filter["fromBlock"]), block(&filter["toBlock"]));
        // PublicNode's own refusals.
        assert!(
            to <= head && from + 10_000 > head,
            "{from} to {to} at {head}"
        );
        assert_eq!(filter["address"].as_array().unwrap().len(), 2);
        node.asked.lock().unwrap().push((from, to));
        if from >= *node.fails_from.lock().unwrap() {
            let error = json!({ "error": { "code": -32000, "message": "try again" } });
            return (StatusCode::OK, Json(error));
        }
        let within = node.logs.iter().filter(|log| {
            (from..=to).contains(&block(&log["blockNumber"]))
                && filter["topics"][0]
                    .as_array()
                    .unwrap()
                    .contains(&log["topics"][0])
        });
        let result: Vec<_> = within.collect();
        (StatusCode::OK, Json(json!({ "result": result })))
    }

    async fn read_at(&self, head: u64) -> Result<Vec<Record>, SourceError> {
        *self.head.lock().unwrap() = head;
        self.source.read().await
    }
}

fn block(value: &Value) -> u64 {
    u64::from_str_radix(&value.as_str().unwrap()[2..], 16).unwrap()
}

fn recorded() -> Vec<Value> {
    serde_json::from_str(LOGS).unwrap()
}

#[tokio::test]
async fn slices_of_an_hour_are_one_event_and_the_bridge_is_none() {
    let head = SECOND_MINT + 100;
    let node = Node::start(recorded(), head).await;
    let records = node.source.read().await.unwrap();
    assert_eq!(
        serde_json::to_value(&records).unwrap(),
        json!([{
            "id": format!("ethereum:usdc:issued:{HOUR}"), "source": "ethereum",
            "kind": "stablecoin", "topic": null, "exchange": null, "importance": "low",
            "title": "Circle issued $118M USDC on Ethereum",
            "detail": "In 2 transactions within an hour. \
                Only Ethereum is covered, not Tron or other chains.",
            "at": 1_797_980_471_000_u64, "until": null, "precision": "minute",
            "tentative": false, "publishedAt": 1_797_980_471_000_u64, "assets": ["USDC"],
            "url": "https://etherscan.io/tx/\
                0xfd5a84c39df39edffd67329618e4bab091579257abdca0c372a70569a33e3267",
            "amountUsd": 118e6,
        }])
    );
    // A day of blocks in pieces, without a gap.
    let asked = node.asked.lock().unwrap();
    assert_eq!(asked.last().unwrap().1, head - BEHIND);
    assert!(asked.windows(2).all(|pair| pair[0].1 + 1 == pair[1].0));
    assert!(asked.iter().all(|(from, to)| to - from < 2_000));
}

#[tokio::test]
async fn the_event_of_a_running_hour_grows_and_no_block_is_read_twice() {
    let node = Node::start(recorded(), 0).await;
    // The mint is still too new, then it is not.
    let early = node.read_at(FIRST_MINT + BEHIND - 1).await.unwrap();
    assert!(early.is_empty());
    node.asked.lock().unwrap().clear();
    let half = node.read_at(FIRST_MINT + BEHIND).await.unwrap();
    assert_eq!(half[0].title, "Circle issued $55M USDC on Ethereum");
    let full = node.read_at(SECOND_MINT + BEHIND).await.unwrap();
    assert_eq!(full[0].title, "Circle issued $118M USDC on Ethereum");
    assert_eq!((&half[0].id, half[0].at), (&full[0].id, full[0].at));
    // Another node behind the same address may lag.
    assert_eq!(node.read_at(FIRST_MINT).await.unwrap(), full);
    let asked = node.asked.lock().unwrap().clone();
    let next = FIRST_MINT + 1;
    assert_eq!(asked, [(FIRST_MINT, FIRST_MINT), (next, SECOND_MINT)]);
}

#[tokio::test]
async fn a_failed_read_loses_nothing() {
    let node = Node::start(recorded(), 0).await;
    node.read_at(FIRST_MINT + BEHIND).await.unwrap();
    *node.fails_from.lock().unwrap() = 0;
    let failed = node.read_at(SECOND_MINT + BEHIND).await;
    assert!(matches!(failed, Err(SourceError::Request(_))));
    *node.fails_from.lock().unwrap() = u64::MAX;
    let records = node.read_at(SECOND_MINT + BEHIND + 5).await.unwrap();
    assert_eq!(records[0].amount_usd, Some(118e6));
}

#[tokio::test]
async fn an_hour_the_first_read_began_within_is_not_summed() {
    // The node holds nothing before the first mint's hour.
    let logs = recorded();
    let cut = logs
        .into_iter()
        .filter(|log| block(&log["blockNumber"]) >= 0x197_3e00);
    let node = Node::start(cut.collect(), SECOND_MINT + 100).await;
    assert!(node.source.read().await.unwrap().is_empty());
}

/// The burn of 4 billion on 20 November 2026, and the same as an issue.
#[tokio::test]
async fn tether_authorises_and_burns() {
    let mut bridge = recorded().remove(0);
    bridge["blockNumber"] = json!("0x193a000");
    bridge["blockTimestamp"] = json!("0x6aff0000");
    let burn = json!({
        "address": "0xdac17f958d2ee523a2206206994597c13d831ec7",
        "topics": ["0x702d5967f45f6513a38ffc42d6ba9bf230bd40e8f53b16363c7eb4fd2deb9a44"],
        "data": "0x000000000000000000000000000000000000000000000000000e35fa931a0000",
        "blockNumber": "0x193a39b", "blockTimestamp": "0x6aff9c37",
        "transactionHash": "0xa18a287de6d482512d30c99003a9e12553d42875c8a16833be341c94f0d56312",
        "logIndex": "0x47", "removed": false,
    });
    let mut issue = burn.clone();
    issue["topics"][0] =
        json!("0xcb8241adb0c3fdb35b70c24ce35c5eb0c17af7431c99f827d44a445ca624176a");
    let node = Node::start(vec![bridge, burn, issue], 0x193_a400).await;
    let records = node.source.read().await.unwrap();
    let titles: Vec<_> = records.iter().map(|record| record.title.as_str()).collect();
    assert_eq!(
        titles,
        [
            "Tether authorised $4B USDT on Ethereum",
            "Tether burned $4B USDT on Ethereum"
        ]
    );
    let detail = records[0].detail.as_deref().unwrap();
    assert!(detail.starts_with("Stock for later sale, not yet in the market."));
}

#[tokio::test]
#[ignore = "calls ethereum-rpc.publicnode.com"]
async fn live_logs() {
    let source = Stablecoins::from_env().unwrap();
    let first = source.read().await.unwrap();
    println!("{first:#?}");
    assert!(first.iter().all(|record| record.kind == Kind::Stablecoin));
    source.read().await.unwrap();
}
