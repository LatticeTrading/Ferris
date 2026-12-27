//! Against a mock of Solana's RPC that holds what it held on 2026-12-27: 2,034
//! positions, among them those that make up 99% of SOL's two sides, and the
//! liquidation prices Jupiter's own API gave for 89 of them.

use std::{collections::BTreeMap, io::Read, sync::LazyLock};

use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use parking_lot::Mutex;

use super::*;
use crate::{
    census::{
        tests::{budget, get, File},
        Census, CensusConfig,
    },
    recorder::MINUTE,
};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Recorded {
    accounts: BTreeMap<String, String>,
    liquidation_prices: BTreeMap<String, f64>,
}

static RECORDED: LazyLock<Recorded> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../../../tests/fixtures/jupiter/state.json")).unwrap()
});

/// Every position by its key.
static POSITIONS: LazyLock<BTreeMap<String, Vec<u8>>> = LazyLock::new(|| {
    let packed = include_bytes!("../../../tests/fixtures/jupiter/positions.bin.gz");
    let mut bytes = Vec::new();
    let mut unpacked = flate2::read::GzDecoder::new(&packed[..]);
    unpacked.read_to_end(&mut bytes).unwrap();
    let rows = bytes.chunks_exact(32 + 216);
    rows.map(|row| (base58(&bytes_at(row, 0).unwrap()), row[32..].to_vec()))
        .collect()
});

/// What the mock holds and was asked.
struct Chain {
    positions: BTreeMap<String, Vec<u8>>,
    sweeps: usize,
    /// How many of the next small requests are refused.
    limited: usize,
    down: bool,
}

type Shared = Arc<Mutex<Chain>>;

async fn answer(State(chain): State<Shared>, Json(request): Json<Value>) -> Response {
    let mut chain = chain.lock();
    let params = &request["params"];
    let encoded = |bytes: &[u8]| json!({"data": [STANDARD.encode(bytes), "base64"], "lamports": 1});
    let is_sweep = request["method"] == "getProgramAccounts";
    chain.sweeps += usize::from(is_sweep);
    if chain.down {
        let error = json!({"code": -32005, "message": "Node is behind"});
        return Json(json!({"jsonrpc": "2.0", "id": 1, "error": error})).into_response();
    }
    if is_sweep {
        assert_eq!(params[0], PROGRAM);
        assert_eq!(params[1]["dataSlice"], json!({"offset": 161, "length": 8}));
        let row = |(key, account): (&String, &Vec<u8>)| json!({"pubkey": key, "account": encoded(&account[161..169])});
        let mut rows: Vec<_> = chain.positions.iter().map(row).collect();
        rows.insert(1, json!({"pubkey": "closed", "account": encoded(&[0; 8])}));
        return Json(json!({"jsonrpc": "2.0", "result": rows, "id": 1})).into_response();
    }
    if chain.limited > 0 {
        chain.limited -= 1;
        return (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "0")]).into_response();
    }
    let keys = params[0].as_array().unwrap();
    assert!(keys.len() <= 100);
    let accounts = keys.iter().map(|key| {
        let key = key.as_str().unwrap();
        assert_ne!(key, "closed");
        let position = chain.positions.get(key).map(|account| encoded(account));
        let other = |data: &String| json!({"data": [data, "base64"], "lamports": 1});
        position.or_else(|| RECORDED.accounts.get(key).map(other))
    });
    let result = json!({"context": {"slot": 1}, "value": accounts.collect::<Vec<_>>()});
    Json(json!({"jsonrpc": "2.0", "result": result, "id": 1})).into_response()
}

struct Mock {
    chain: Shared,
    config: JupiterConfig,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Mock {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Mock {
    async fn new() -> Self {
        let chain = Arc::new(Mutex::new(Chain {
            positions: POSITIONS.clone(),
            sweeps: 0,
            limited: 0,
            down: false,
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = JupiterConfig {
            rpc_url: format!("http://{}", listener.local_addr().unwrap()),
            pause: Duration::ZERO,
            failure_backoff: Duration::from_millis(20),
            ..JupiterConfig::default()
        };
        let app = Router::new()
            .route("/", post(answer))
            .with_state(chain.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            chain,
            config,
            server,
        }
    }

    async fn census(&self, file: &File) -> Census {
        let config = CensusConfig {
            path: Some(file.0.clone()),
            read: None,
        };
        let jupiter = Jupiter::new(self.config.clone()).unwrap();
        Census::start(config, vec![Arc::new(jupiter)], budget()).await
    }
}

/// Asks until the answer is as wanted.
async fn until(census: &Census, path: &str, wanted: impl Fn(&Value) -> bool) -> Value {
    let asking = async {
        loop {
            let (_, answer) = get(census, path).await;
            if wanted(&answer) {
                return answer;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), asking)
        .await
        .expect("an answer in time")
}

async fn ready(census: &Census) -> Value {
    until(census, "/v1/census", |answer| {
        answer["venues"][0]["state"] == "ready"
    })
    .await
}

fn pool() -> Pool {
    let keys = (MARKETS
        .iter()
        .map(|(_, custody, _)| *custody)
        .chain(STABLES))
    .chain(MARKETS.iter().map(|(_, _, feed)| *feed))
    .chain([CLOCK]);
    let accounts: Vec<_> = keys
        .map(|key| Some(STANDARD.decode(&RECORDED.accounts[key]).unwrap()))
        .collect();
    Pool::read(&accounts).unwrap()
}

#[test]
fn liquidation_prices_are_jupiters() {
    let pool = pool();
    let mut kinds = HashSet::new();
    for (key, expected) in &RECORDED.liquidation_prices {
        let position = OnChain::read(&POSITIONS[key]).unwrap();
        kinds.insert((position.market, position.short));
        let Liquidation::Price(price) = pool.position(&position).liquidation else {
            panic!("{key} has none");
        };
        let off = (price / expected - 1.0).abs();
        assert!(off < 0.000_5, "{key}: {price}, not {expected}");
    }
    assert!(RECORDED.liquidation_prices.len() >= 50);
    assert_eq!(kinds.len(), 6, "every market, both sides");
}

#[test]
fn a_long_that_outlasts_any_fall_has_no_price() {
    let pool = pool();
    let mut position = OnChain::read(POSITIONS.values().next().unwrap()).unwrap();
    position.short = false;
    position.margin = position.size * 2;
    assert_eq!(pool.position(&position).liquidation, Liquidation::None);
    position.collateral = None;
    assert_eq!(pool.position(&position).liquidation, Liquidation::NotRead);
}

#[test]
fn an_address_may_begin_with_zeros() {
    assert_eq!(base58(&[0; 32]), "1".repeat(32));
    let mut one = [0; 32];
    one[31] = 58;
    assert_eq!(base58(&one), format!("{}21", "1".repeat(31)));
}

#[tokio::test]
async fn sol_adds_up_to_jupiters_own_figures() {
    let (mock, file) = (Mock::new().await, File::new("jupiter-totals"));
    // One of the small requests is refused, and asked again.
    mock.chain.lock().limited = 1;
    let census = mock.census(&file).await;
    let overview = ready(&census).await;
    let venue = &overview["venues"][0];
    assert_eq!(
        (&venue["exchange"], &venue["source"], &venue["stale"]),
        (&json!("jupiter"), &json!("Jupiter"), &json!(false))
    );
    let markets = venue["markets"].as_array().unwrap();
    assert_eq!(markets.len(), 3);

    let path = "/v1/census/jupiter/positions?market=SOL&minNotional=0";
    let (status, sol) = get(&census, path).await;
    assert_eq!((status, &sol["tracked"]), (200, &json!(true)));
    let mark = sol["markPrice"].as_f64().unwrap();
    for side in ["long", "short", "mappedLong", "mappedShort"] {
        let share = sol["coverage"][side].as_f64().unwrap();
        assert!((0.99..=1.0).contains(&share), "{side}: {share}");
    }

    // The pool counts longs less their collateral, and shorts, in dollars at
    // entry.
    let (mut long, mut short, mut longs_now, mut collateral) = (0.0, 0.0, 0.0, 0.0);
    for row in sol["positions"].as_array().unwrap() {
        let (size, entry) = (row[6].as_f64().unwrap(), row[7].as_f64().unwrap());
        assert_eq!((&row[0], &row[2]), (&json!("SOL"), &Value::Null));
        assert_eq!((&row[9], &row[11]), (&json!("price"), &json!("isolated")));
        assert!(row[1].as_str().unwrap().len() >= 32);
        if size > 0.0 {
            long += size * entry;
            longs_now += size * mark;
        } else {
            short -= size * entry;
        }
    }
    let of_sol = POSITIONS.values().filter_map(|it| OnChain::read(it));
    for position in of_sol.filter(|it| it.market == 0 && !it.short) {
        collateral += position.margin as f64 / USD;
    }
    let sol_custody = STANDARD.decode(&RECORDED.accounts[MARKETS[0].1]).unwrap();
    let counted = |at| u64_at(&sol_custody, at).unwrap() as f64 / USD;
    let within = |ours: f64, theirs: f64| (ours / theirs - 1.0).abs() < 0.01;
    assert!(within(long, counted(238) + collateral), "{long}");
    assert!(within(short, counted(246)), "{short}");
    let row = markets.iter().find(|it| it["market"] == "SOL").unwrap();
    let open = row["openInterest"].as_f64().unwrap();
    assert!(within(longs_now, open), "the larger side is served");
    census.stop().await;

    // A restart serves what was read and does not load it again.
    let again = mock.census(&file).await;
    let restarted = ready(&again).await;
    assert_eq!(restarted["venues"][0]["wallets"], venue["wallets"]);
    until(&again, path, |it| it["coverage"] == sol["coverage"]).await;
    again.stop().await;
    assert_eq!(mock.chain.lock().sweeps, 1);
}

#[tokio::test]
async fn two_sweeps_make_changes() {
    let (mut mock, file) = (Mock::new().await, File::new("jupiter-changes"));
    mock.config.sweep_every = Duration::from_millis(400);
    let mut large: Vec<_> = (POSITIONS.iter())
        .filter_map(|(key, account)| Some((OnChain::read(account)?, key)))
        .collect();
    large.sort_by_key(|(position, _)| std::cmp::Reverse(position.size));
    // Two owners with nothing else.
    let mut alone = large.iter().filter(|(position, _)| {
        let same = large.iter().filter(|(it, _)| it.owner == position.owner);
        same.count() == 1
    });
    let (opens, closes) = (alone.next().unwrap(), alone.next().unwrap());
    let new = mock.chain.lock().positions.remove(opens.1).unwrap();

    let census = mock.census(&file).await;
    ready(&census).await;
    let (_, none) = get(&census, "/v1/census/jupiter/changes").await;
    assert_eq!(none["changes"], json!([]), "the first sweep is no change");
    {
        let mut chain = mock.chain.lock();
        chain.positions.insert(opens.1.clone(), new);
        // Its account stays, without a size.
        let account = chain.positions.get_mut(closes.1).unwrap();
        account[161..177].fill(0);
    }
    let answer = until(&census, "/v1/census/jupiter/changes", |it| {
        it["changes"].as_array().is_some_and(|it| it.len() == 2)
    })
    .await;
    census.stop().await;
    for (kind, (position, _)) in [("open", opens), ("close", closes)] {
        let changes = answer["changes"].as_array().unwrap();
        let change = changes.iter().find(|it| it["kind"] == kind).unwrap();
        assert_eq!(change["address"], base58(&position.owner));
        assert_eq!(change["market"], MARKETS[position.market].0);
        assert!(change["after"].as_i64() < change["before"].as_i64());
    }
}

#[tokio::test]
async fn a_failed_sweep_keeps_the_last_one_and_says_it_is_old() {
    let (mock, file) = (Mock::new().await, File::new("jupiter-stale"));
    let census = mock.census(&file).await;
    let before = ready(&census).await;
    census.stop().await;

    // The file as it would be 40 minutes later.
    let mut state: Value = serde_json::from_slice(&std::fs::read(&file.0).unwrap()).unwrap();
    let age = |time: &mut Value| *time = json!(time.as_i64().unwrap() - 40 * MINUTE);
    let venue = &mut state["venues"]["jupiter"];
    age(&mut venue["last_read_at"]);
    for account in venue["accounts"].as_object_mut().unwrap().values_mut() {
        age(&mut account["reading"]["read_at"]);
    }
    std::fs::write(&file.0, state.to_string()).unwrap();
    mock.chain.lock().down = true;

    let census = mock.census(&file).await;
    let after = until(&census, "/v1/census", |_| mock.chain.lock().sweeps >= 3).await;
    let (before, after) = (&before["venues"][0], &after["venues"][0]);
    assert_eq!(after["stale"], true);
    assert_eq!(after["wallets"], before["wallets"]);
    mock.chain.lock().down = false;
    until(&census, "/v1/census", |it| {
        it["venues"][0]["stale"] == false
    })
    .await;
    census.stop().await;
}

#[tokio::test]
async fn positions_that_do_not_add_up_are_not_served() {
    let (mock, file) = (Mock::new().await, File::new("jupiter-gap"));
    let half = POSITIONS.len() / 2;
    let kept = POSITIONS.clone().into_iter().take(half).collect();
    mock.chain.lock().positions = kept;
    let census = mock.census(&file).await;
    let overview = until(&census, "/v1/census", |_| mock.chain.lock().sweeps >= 2).await;
    assert_eq!(overview["venues"][0]["state"], "filling");
    assert_eq!(overview["venues"][0]["wallets"], 0);
    census.stop().await;
}
