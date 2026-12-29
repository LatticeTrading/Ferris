//! Shared layouts over loopback, with a recorder in a folder of its own. What
//! time does to the counts is tested beside the code, where it is a parameter.

use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use ferris_market_data_backend::{
    layouts::{self, Layouts, LayoutsConfig},
    recorder::{self, Recorder, RecorderConfig, DAY, HOUR},
};
use k256::ecdsa::SigningKey;
use reqwest::{header::HeaderMap, Method};
use rusqlite::Connection;
use serde_json::{json, Value};
use sha3::{Digest, Keccak256};

const ADMIN_KEY: &str = "the-admin-key-of-these-tests";

struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let name = format!("ferris-layouts-{}-{name}", std::process::id());
        let folder = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&folder);
        Self(folder)
    }

    fn database(&self) -> Connection {
        Connection::open(self.0.join("recorder.sqlite")).unwrap()
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Answer {
    status: u16,
    headers: HeaderMap,
    text: String,
}

impl Answer {
    fn json(&self) -> Value {
        serde_json::from_str(&self.text)
            .unwrap_or_else(|_| panic!("{}: {}", self.status, self.text))
    }

    fn cache(&self) -> &str {
        self.headers["cache-control"].to_str().unwrap()
    }

    /// The status and the code of an error.
    fn error(&self) -> (u16, String) {
        let code = self.json()["code"].as_str().unwrap_or_default().to_string();
        (self.status, code)
    }
}

struct Server {
    recorder: Recorder,
    base: String,
    client: reqwest::Client,
    task: tokio::task::JoinHandle<()>,
}

impl Server {
    async fn start(folder: &Path) -> Self {
        let path = Some(folder.to_path_buf());
        Self::with(RecorderConfig {
            path,
            ..RecorderConfig::default()
        })
        .await
    }

    async fn with(config: RecorderConfig) -> Self {
        let recorder = Recorder::start(config).await;
        let layouts = Layouts::start(&recorder, LayoutsConfig::new(ADMIN_KEY).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1/layouts", listener.local_addr().unwrap());
        // As the server does it.
        let app = layouts::router(layouts).into_make_service_with_connect_info::<SocketAddr>();
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            recorder,
            base,
            client: reqwest::Client::new(),
            task,
        }
    }

    async fn stop(self) {
        self.recorder.stop().await;
        self.task.abort();
    }

    async fn ask(
        &self,
        method: Method,
        path: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> Answer {
        let url = format!("{}{path}", self.base);
        let mut request = self.client.request(method, url).body(body.to_string());
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = request.send().await.unwrap();
        Answer {
            status: response.status().as_u16(),
            headers: response.headers().clone(),
            text: response.text().await.unwrap(),
        }
    }

    async fn get(&self, path: &str) -> Answer {
        self.ask(Method::GET, path, &[], "").await
    }

    /// From an address of its own, so that the limit of one is not reached.
    async fn share(&self, sent: &Value, address: &str) -> Value {
        let from = [("cf-connecting-ip", address)];
        let answer = self.ask(Method::POST, "", &from, &sent.to_string()).await;
        assert_eq!(answer.status, 201, "{}", answer.text);
        assert_eq!(answer.cache(), "no-store");
        answer.json()
    }

    async fn open(&self, id: &str, address: &str) -> Value {
        let from = [("cf-connecting-ip", address)];
        let answer = self
            .ask(Method::POST, &format!("/{id}/use"), &from, "")
            .await;
        assert_eq!((answer.status, answer.cache()), (200, "no-store"));
        answer.json()
    }

    async fn remove(&self, id: &str, key: &str) -> Answer {
        let key = format!("Bearer {key}");
        let headers = [("authorization", key.as_str())];
        self.ask(Method::DELETE, &format!("/{id}"), &headers, "")
            .await
    }

    /// The slugs of a list, with the uses in its period or all of them.
    async fn list(&self, query: &str) -> (Vec<(String, i64)>, i64) {
        let answer = self.get(query).await;
        assert_eq!(answer.status, 200, "{}", answer.text);
        let body = answer.json();
        let rows = body["layouts"].as_array().unwrap().iter();
        let rows = rows.map(|row| {
            let uses = row.get("usesInPeriod").unwrap_or(&row["uses"]);
            (text(row, "slug"), uses.as_i64().unwrap())
        });
        (rows.collect(), body["total"].as_i64().unwrap())
    }

    async fn slugs(&self, query: &str) -> Vec<String> {
        let (rows, _) = self.list(query).await;
        rows.into_iter().map(|(slug, _)| slug).collect()
    }
}

fn text(value: &Value, member: &str) -> String {
    value[member].as_str().unwrap().to_string()
}

fn layout(kind: &str) -> Value {
    let lists: Vec<_> = [8, 16, 24, 40, 48]
        .map(|columns| {
            json!([
                {"id": 1, "rect": {"x": 0, "y": 0, "w": columns / 2, "h": 28}, "active_tab": 1,
                 "tabs": [{"id": 1, "title": "One", "kind": kind, "settings": {"market": "BTC"}}]},
                {"id": 2, "rect": {"x": columns / 2, "y": 14, "w": columns / 2, "h": 28},
                 "active_tab": 3, "tabs": [{"id": 2, "title": "Two", "kind": kind},
                                           {"id": 3, "title": "Market Screener"}]},
            ])
        })
        .into();
    json!({"version": 1, "active_page_id": 1, "next_page_id": 2,
           "pages": [{"id": 1, "grid": {"layouts": lists, "next_id": 2, "next_tab_id": 3}}]})
}

fn named(name: &str) -> Value {
    json!({"name": name, "public": true, "layout": layout("chart")})
}

/// The first of the well-known keys that local chains hand out, and its
/// address.
const WALLET_KEY: &[u8; 32] = b"\xac\x09\x74\xbe\xc3\x9a\x17\xe3\x6b\xa4\xa6\xb4\xd2\x38\xff\x94\
      \x4b\xac\xb4\x78\xcb\xed\x5e\xfc\xae\x78\x4d\x7b\xf4\xf2\xff\x80";
const WALLET: &str = "0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266";

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The member `signed` of a public layout, as a wallet makes it now. The text
/// is written out here as the contract has it.
fn signed(sent: &Value) -> Value {
    let time = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let time = time.as_millis() as i64;
    let layout = hex(&Keccak256::digest(sent["layout"].to_string()));
    let name = text(sent, "name");
    let text = format!(
        "Share this layout on Lattice\n\nName: {name}\nListed in Community: yes\n\
         Layout: 0x{layout}\nTime: {time}"
    );
    let text = format!("\x19Ethereum Signed Message:\n{}{text}", text.len());
    let key = SigningKey::from_slice(WALLET_KEY).unwrap();
    let hash = Keccak256::digest(text);
    let (numbers, parity) = key.sign_prehash_recoverable(&hash).unwrap();
    let signature = format!(
        "0x{}{:02x}",
        hex(&numbers.to_bytes()),
        27 + parity.to_byte()
    );
    json!({"address": WALLET, "time": time, "signature": signature})
}

#[tokio::test]
async fn a_wallet_signs_a_layout_and_a_wrong_signature_shares_nothing() {
    let folder = Folder::new("signed");
    let server = Server::start(&folder.0).await;
    let mut sent = named("Desk");
    sent["signed"] = signed(&sent);
    let good = sent.to_string();
    // Of another name. More often than an address may share.
    sent["name"] = "Desk 2".into();
    for _ in 0..11 {
        let answer = server.ask(Method::POST, "", &[], &sent.to_string()).await;
        assert_eq!(answer.error(), (400, "BAD_SIGNATURE".into()));
    }
    assert_eq!(server.list("").await, (vec![], 0));
    let answer = server.ask(Method::POST, "", &[], &good).await;
    assert_eq!(
        (answer.status, &answer.json()["signedBy"]),
        (201, &WALLET.into())
    );
    let read = server.get("/desk").await;
    assert_eq!(read.json()["signedBy"], WALLET);
    // The signature is good for an hour, so it is told to nobody.
    assert!(!read.text.contains("signature") && !answer.text.contains("signature"));
    server.stop().await;
}

#[tokio::test]
async fn a_shared_layout_is_read_by_its_code_and_by_its_name_in_any_case() {
    let folder = Folder::new("read");
    let server = Server::start(&folder.0).await;
    // Text that a reader and writer of JSON would change.
    let mut sent = named(" Scalping\n Desk\u{202e} ");
    sent["description"] = " ".into();
    let raw = layout("order-book").to_string();
    let raw = raw.replacen(
        r#"{"market":"BTC"}"#,
        r#"{ "z": 1.50, "a": 1E2, "é": "\u00e9" }"#,
        1,
    );
    let mut body = sent.to_string();
    body = body.replace(&sent["layout"].to_string(), &raw);
    let answer = server.ask(Method::POST, "", &[], &body).await;
    assert_eq!((answer.status, answer.cache()), (201, "no-store"));
    let mut shared = answer.json();
    let key = shared.as_object_mut().unwrap().remove("key").unwrap();
    assert_eq!(key.as_str().unwrap().len(), 43);
    let code = text(&shared, "code");
    assert_eq!(
        shared,
        json!({
            "code": code, "slug": "scalping-desk", "name": "Scalping Desk",
            "description": null, "signedBy": null, "public": true, "createdAt": shared["createdAt"], "uses": 0,
            "pages": 1, "widgets": ["order-book", "market-screener"], "widgetCount": 3,
            "preview": {"columns": 48, "rows": 42, "panes": [
                {"x": 0, "y": 0, "w": 24, "h": 28, "kind": "order-book"},
                {"x": 24, "y": 14, "w": 24, "h": 28, "kind": "market-screener"},
            ]},
        })
    );

    for id in [
        &code,
        &code.to_lowercase(),
        "scalping-desk",
        "Scalping-DESK",
    ] {
        let answer = server.get(&format!("/{id}")).await;
        assert_eq!((answer.status, answer.cache()), (200, "public, max-age=5"));
        assert!(
            answer.text.ends_with(&format!(r#""layout":{raw}}}"#)),
            "{}",
            answer.text
        );
        let mut read = answer.json();
        read.as_object_mut().unwrap().remove("layout");
        assert_eq!(read, shared, "{id}");
    }
    for id in ["222222", "scalping", "scalping-desk-2", "%ff", "a%20b"] {
        let answer = server.get(&format!("/{id}")).await;
        assert_eq!(answer.error(), (404, "LAYOUT_NOT_FOUND".into()), "{id}");
    }

    // A taken name gets a number, and the code decides nothing about it.
    for number in 2..5 {
        let shared = server.share(&named("scalping desk!"), "10.0.0.9").await;
        assert_eq!(shared["slug"], format!("scalping-desk-{number}"));
    }
    server.stop().await;
}

#[tokio::test]
async fn what_is_not_public_is_in_no_list_and_no_search() {
    let folder = Folder::new("unlisted");
    let server = Server::start(&folder.0).await;
    let mut sent = named("Secret Desk");
    for public in [Some(false), None] {
        sent.as_object_mut().unwrap().remove("public");
        if let Some(public) = public {
            sent["public"] = public.into();
        }
        let shared = server.share(&sent, "10.0.0.1").await;
        assert_eq!(shared["public"], false);
        let code = text(&shared, "code");
        assert_eq!(server.get(&format!("/{code}")).await.status, 200);
        assert_eq!(server.open(&code, "10.0.0.1").await["uses"], 1);
        for query in [
            "",
            "?sort=new",
            "?period=day",
            "?q=secret",
            &format!("?q={code}"),
        ] {
            assert_eq!(server.list(query).await, (vec![], 0), "{query}");
        }
    }
    server.stop().await;
}

#[tokio::test]
async fn what_the_contract_refuses_is_refused_and_stores_nothing() {
    let folder = Folder::new("refused");
    let server = Server::start(&folder.0).await;
    let refused = async |sent: &Value| {
        let answer = server.ask(Method::POST, "", &[], &sent.to_string()).await;
        assert_eq!(answer.cache(), "no-store");
        answer.error()
    };
    let invalid = (400, "VALIDATION_ERROR".to_string());
    let changed = |path: &str, value: Value| {
        let mut sent = named("Desk");
        *sent.pointer_mut(path).unwrap() = value;
        sent
    };
    let lists = "/layout/pages/0/grid/layouts";
    let page = layout("chart")["pages"][0].clone();
    let pane = layout("chart")
        .pointer("/pages/0/grid/layouts/0/0")
        .unwrap()
        .clone();
    let tab = pane["tabs"][0].clone();
    let many = |value: &Value, count: usize| Value::from(vec![value.clone(); count]);
    let empty = json!([[], [], [], [], []]);
    for (what, sent) in [
        ("no name", changed("/name", "\u{200b} \n".into())),
        ("a long name", changed("/name", "é".repeat(49).into())),
        ("version", changed("/layout/version", 2.into())),
        ("no pages", changed("/layout/pages", json!([]))),
        ("11 pages", changed("/layout/pages", many(&page, 11))),
        ("four lists", changed(lists, many(&json!([pane]), 4))),
        ("61 panes", changed(&format!("{lists}/2"), many(&pane, 61))),
        (
            "21 tabs",
            changed(&format!("{lists}/3/0/tabs"), many(&tab, 21)),
        ),
        ("outside", changed(&format!("{lists}/0/1/rect/x"), 5.into())),
        (
            "overflow",
            changed(&format!("{lists}/4/1/rect/x"), u32::MAX.into()),
        ),
        (
            "no width",
            changed(&format!("{lists}/1/0/rect/w"), 0.into()),
        ),
        (
            "too low",
            changed(&format!("{lists}/4/0/rect/y"), 4_973.into()),
        ),
        ("no widget", changed(lists, empty)),
        ("not a layout", changed("/layout", "LATTICE1.7b7d".into())),
    ] {
        assert_eq!(refused(&sent).await, invalid, "{what}");
    }
    for (member, value) in [
        ("author", json!("krishna")),
        ("description", json!("a".repeat(281))),
        ("key", json!("mine")),
        ("public", json!("yes")),
    ] {
        let mut sent = named("Desk");
        sent[member] = value;
        assert_eq!(refused(&sent).await, invalid, "{member}");
    }
    let nested = format!("{}{}", "[".repeat(100_000), "]".repeat(100_000));
    let nested = named("Desk").to_string().replacen(r#""BTC""#, &nested, 1);
    for body in ["", "{", "[]", &nested] {
        let answer = server.ask(Method::POST, "", &[], body).await;
        assert_eq!(answer.error(), invalid);
    }

    // The largest there may be, and one byte more; and far more.
    let size = named("Desk")["layout"].to_string().len();
    let title = format!("{lists}/0/0/tabs/0/title");
    let sized = |bytes: usize| changed(&title, "a".repeat(bytes - size + "One".len()).into());
    let too_large = (413, "LAYOUT_TOO_LARGE".to_string());
    for bytes in [256 * 1024 + 1, 3 << 20] {
        assert_eq!(refused(&sized(bytes)).await, too_large);
    }
    for query in [
        "?limit=0",
        "?limit=51",
        "?offset=-1",
        "?sort=old",
        "?period=year",
        "?x=1",
    ] {
        assert_eq!(server.get(query).await.error(), invalid, "{query}");
    }
    assert_eq!(server.list("").await, (vec![], 0));
    // None of these counted against the address.
    assert_eq!(
        server.share(&sized(256 * 1024), "127.0.0.1").await["slug"],
        "desk"
    );
    server.stop().await;
}

#[tokio::test]
async fn an_address_counts_once_a_day_whichever_way_it_came() {
    let folder = Folder::new("uses");
    let server = Server::start(&folder.0).await;
    let shared = server.share(&named("Desk"), "10.0.0.1").await;
    let code = text(&shared, "code");
    // Held in memory from here on.
    assert_eq!(server.get("/desk").await.json()["uses"], 0);
    let path = "/DESK/use";
    let opened = async |headers: &[(&str, &str)]| {
        let answer = server.ask(Method::POST, path, headers, "").await.json();
        assert_eq!(answer["code"], code.as_str());
        answer["uses"].as_i64().unwrap()
    };
    let forwarded = "x-forwarded-for";
    assert_eq!(opened(&[("cf-connecting-ip", "203.0.113.7")]).await, 1);
    assert_eq!(opened(&[("cf-connecting-ip", "203.0.113.7")]).await, 1);
    // Only the last address is one that our own proxy saw.
    assert_eq!(opened(&[(forwarded, "198.51.100.1, 203.0.113.7")]).await, 1);
    assert_eq!(opened(&[(forwarded, "203.0.113.7, 198.51.100.1")]).await, 2);
    // Cloudflare's word goes before its own address, anybody else's does not.
    let through = |last| [("cf-connecting-ip", "203.0.113.7"), (forwarded, last)];
    assert_eq!(opened(&through("172.68.0.1")).await, 2);
    assert_eq!(opened(&through("172.68.0.1, 198.51.100.1")).await, 2);
    // Nobody but the connection itself: here loopback.
    assert_eq!(opened(&[]).await, 3);
    assert_eq!(opened(&[(forwarded, "127.0.0.1")]).await, 3);
    assert_eq!(server.get("/desk").await.json()["uses"], 3);
    let answer = server.ask(Method::POST, "/nowhere/use", &[], "").await;
    assert_eq!(answer.error(), (404, "LAYOUT_NOT_FOUND".into()));
    // At once, each counts, and the answers from memory end with all of them.
    let addresses: Vec<_> = (1..=40).map(|n| format!("192.0.2.{n}")).collect();
    let at_once = addresses.iter().map(|address| server.open("desk", address));
    futures_util::future::join_all(at_once).await;
    assert_eq!(server.get("/desk").await.json()["uses"], 43);
    server.stop().await;

    // A restart on the same day knows who was there.
    let server = Server::start(&folder.0).await;
    assert_eq!(server.open("desk", "203.0.113.7").await["uses"], 43);
    server.stop().await;

    // No address is on the disk, in any form a search would find.
    for entry in std::fs::read_dir(&folder.0).unwrap() {
        let path = entry.unwrap().path();
        let bytes = std::fs::read(&path).unwrap_or_default();
        for address in [&b"203.0.113.7"[..], &[203, 0, 113, 7]] {
            let is_there = bytes.windows(address.len()).any(|found| found == address);
            assert!(!is_there, "{}", path.display());
        }
    }
}

#[tokio::test]
async fn lists_go_by_uses_in_the_period_and_a_restart_keeps_everything() {
    let folder = Folder::new("lists");
    let server = Server::start(&folder.0).await;
    let mut codes = Vec::new();
    for (name, kind) in [
        ("Alpha", "chart"),
        ("Beta Desk", "order-book"),
        ("Gamma", "chart"),
        ("Delta", "chart"),
    ] {
        let mut sent = named(name);
        sent["layout"] = layout(kind);
        sent["signed"] = signed(&sent);
        codes.push(text(&server.share(&sent, "10.0.0.1").await, "code"));
    }
    for (slug, uses) in [("alpha", 3), ("beta-desk", 2), ("gamma", 1)] {
        for n in 0..uses {
            server.open(slug, &format!("10.0.1.{n}")).await;
        }
    }
    let before = server.get("/alpha").await.text;
    server.stop().await;

    // Alpha was opened ten days ago, Beta three days ago.
    let db = folder.database();
    for (layout, days) in [(1, 10), (2, 3)] {
        db.execute(
            "UPDATE shared_layout_use SET hour = hour - ?2 WHERE layout = ?1",
            (layout, days * 24),
        )
        .unwrap();
    }
    db.execute("DELETE FROM shared_layout_clock", []).unwrap();
    drop(db);

    let server = Server::start(&folder.0).await;
    assert_eq!(server.get("/alpha").await.text, before);
    let rows = |rows: &[(&str, i64)]| -> (Vec<(String, i64)>, i64) {
        (
            rows.iter()
                .map(|(slug, n)| (slug.to_string(), *n))
                .collect(),
            4,
        )
    };
    let all = rows(&[("alpha", 3), ("beta-desk", 2), ("gamma", 1), ("delta", 0)]);
    assert_eq!(server.list("").await, all);
    assert_eq!(server.list("?sort=popular&period=all").await, all);
    assert_eq!(server.list("?period=month").await, all);
    let week = rows(&[("beta-desk", 2), ("gamma", 1), ("delta", 0), ("alpha", 0)]);
    assert_eq!(server.list("?period=week").await, week);
    let day = rows(&[("gamma", 1), ("delta", 0), ("beta-desk", 0), ("alpha", 0)]);
    assert_eq!(server.list("?period=day").await, day);
    let newest = ["delta", "gamma", "beta-desk", "alpha"];
    assert_eq!(server.slugs("?sort=new").await, newest);
    assert_eq!(
        server.slugs("?sort=new&offset=1&limit=2").await,
        newest[1..3]
    );
    assert_eq!(server.slugs("?offset=4000000000").await, [""; 0]);

    // By name, slug, code, kind and wallet; every word has to be there.
    for (query, found) in [
        ("?q=BETA", &["beta-desk"][..]),
        ("?q=beta-desk", &["beta-desk"]),
        ("?q=%20desk%20%200xF39FD6E51", &["beta-desk"]),
        ("?q=order-book", &["beta-desk"]),
        (
            "?q=f39fd6e51aad88f6f4ce6ab8827279cfffb92266&period=day",
            &["gamma", "delta", "beta-desk", "alpha"],
        ),
        (
            "?q=f39fd6e51aad88f6f4ce6ab8827279cfffb92266&limit=1&offset=1",
            &["beta-desk"],
        ),
        ("?q=chart+alpha", &["alpha"]),
        (&format!("?q={}", codes[2]), &["gamma"]),
        ("?q=%25", &[]),
        ("?q=beta+gamma", &[]),
    ] {
        assert_eq!(server.slugs(query).await, found, "{query}");
    }
    assert_eq!(
        server
            .list("?q=f39fd6e51aad88f6f4ce6ab8827279cfffb92266&limit=1")
            .await
            .1,
        4
    );
    let answer = server.get("?period=day&limit=1").await;
    assert_eq!(answer.cache(), "public, max-age=5");
    let body = answer.json();
    assert_eq!(
        (&body["sort"], &body["period"]),
        (&"popular".into(), &"day".into())
    );
    let gamma = &body["layouts"][0];
    assert_eq!(
        (&gamma["uses"], &gamma["usesInPeriod"]),
        (&json!(1), &json!(1))
    );
    assert_eq!(gamma["signedBy"], WALLET);
    assert!(body["fetchedAt"].is_u64() && gamma.get("layout").is_none());
    // What is shared now shows at once.
    server.share(&named("Epsilon"), "10.0.0.2").await;
    assert_eq!(
        server.slugs("?sort=new&offset=1&limit=2").await,
        ["delta", "gamma"]
    );
    server.stop().await;
}

#[tokio::test]
async fn a_removed_layout_is_gone_at_once_and_its_names_with_it() {
    let folder = Folder::new("removed");
    let server = Server::start(&folder.0).await;
    let first = server.share(&named("Desk"), "10.0.0.1").await;
    let second = server.share(&named("Desk"), "10.0.0.1").await;
    let (code, key) = (text(&first, "code"), text(&first, "key"));
    // Both are held in memory by now.
    assert_eq!(server.get("/desk").await.status, 200);
    assert_eq!(server.list("").await.1, 2);

    let wrong = (403, "WRONG_KEY".to_string());
    for key in ["", "wrong", &text(&second, "key"), &ADMIN_KEY[1..]] {
        assert_eq!(server.remove("desk", key).await.error(), wrong);
    }
    let answer = server.ask(Method::DELETE, "/desk", &[], "").await;
    assert_eq!(answer.error(), wrong);
    let missing = (404, "LAYOUT_NOT_FOUND".to_string());
    assert_eq!(server.remove("nowhere", &key).await.error(), missing);

    let removed = server.remove(&code.to_lowercase(), &key).await;
    assert_eq!(
        (removed.status, removed.cache(), removed.text.as_str()),
        (204, "no-store", "")
    );
    for id in [&code, "desk"] {
        assert_eq!(server.get(&format!("/{id}")).await.error(), missing);
        assert_eq!(server.remove(id, &key).await.error(), missing);
        let used = server
            .ask(Method::POST, &format!("/{id}/use"), &[], "")
            .await;
        assert_eq!(used.error(), missing);
    }
    assert_eq!(server.slugs("").await, ["desk-2"]);
    assert_eq!(server.list("?q=desk").await.1, 1);
    // Neither the slug nor the code goes to somebody else.
    assert_eq!(
        server.share(&named("Desk"), "10.0.0.1").await["slug"],
        "desk-3"
    );
    let slug = text(&server.share(&named(&code), "10.0.0.1").await, "slug");
    assert_eq!(slug, format!("{}-2", code.to_lowercase()));
    // The server's own key removes any.
    assert_eq!(server.remove("desk-2", ADMIN_KEY).await.status, 204);
    server.stop().await;

    let server = Server::start(&folder.0).await;
    assert_eq!(server.get(&format!("/{code}")).await.error(), missing);
    assert_eq!(server.list("").await.1, 2);
    let db = folder.database();
    let contents = "SELECT COUNT(*) FROM shared_layout_body";
    let left: i64 = db.query_row(contents, [], |row| row.get(0)).unwrap();
    assert_eq!(left, 2, "what was removed is not kept");
    server.stop().await;
}

#[tokio::test]
async fn one_address_shares_ten_an_hour() {
    let folder = Folder::new("limited");
    let server = Server::start(&folder.0).await;
    for _ in 0..10 {
        server.share(&named("Desk"), "2001:db8::1").await;
    }
    // The same customer from another address.
    let from = [("cf-connecting-ip", "2001:db8::2")];
    let sent = named("Desk").to_string();
    let answer = server.ask(Method::POST, "", &from, &sent).await;
    assert_eq!(answer.error(), (429, "RATE_LIMITED".into()));
    let wait: u64 = answer.headers["retry-after"]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!((3_500..=3_600).contains(&wait), "{wait}");
    server.share(&named("Desk"), "2001:db8:0:1::1").await;
    assert_eq!(server.list("").await.1, 11);
    server.stop().await;
}

#[tokio::test]
async fn without_a_recorder_of_its_own_a_server_has_no_layouts() {
    let folder = Folder::new("followed");
    let writing = Server::start(&folder.0).await;
    writing.share(&named("Desk"), "10.0.0.1").await;
    let following = RecorderConfig {
        read: Some(folder.0.clone()),
        ..RecorderConfig::default()
    };
    for config in [RecorderConfig::default(), following] {
        let server = Server::with(config).await;
        let off = (503, "RECORDER_OFF".to_string());
        let sent = named("Desk").to_string();
        for (method, path) in [
            (Method::GET, ""),
            (Method::POST, ""),
            (Method::GET, "/desk"),
            (Method::DELETE, "/desk"),
            (Method::POST, "/desk/use"),
        ] {
            let answer = server.ask(method.clone(), path, &[], &sent).await;
            assert_eq!(answer.error(), off, "{method} {path}");
        }
        server.stop().await;
    }
    writing.stop().await;
}

/// Starts and stops the recorder until it has written the backup it owes. It
/// writes one file at each start.
async fn back_up(folder: &Folder) {
    loop {
        let config = RecorderConfig {
            path: Some(folder.0.clone()),
            ..RecorderConfig::default()
        };
        let recorder = Recorder::start(config).await;
        recorder.figures().await.unwrap();
        recorder.stop().await;
        let due = "SELECT COUNT(*) FROM day WHERE backup_due = 1";
        let due: i64 = folder
            .database()
            .query_row(due, [], |row| row.get(0))
            .unwrap();
        if due == 0 {
            return;
        }
    }
}

#[tokio::test]
async fn a_restore_has_the_right_counts_and_does_not_bring_back_what_was_removed() {
    let folder = Folder::new("backed-up");
    let server = Server::start(&folder.0).await;
    let kept = server.share(&named("Kept"), "10.0.0.1").await;
    let gone = server.share(&named("Gone"), "10.0.0.1").await;
    for address in ["10.0.0.1", "10.0.0.2"] {
        server.open("kept", address).await;
        server.open("gone", address).await;
    }
    let content = server.get("/kept").await.json()["layout"].clone();
    server.stop().await;

    // All of that was four days ago, and the days since have ended.
    let today = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
        / DAY;
    let db = folder.database();
    for table in ["shared_layout", "shared_layout_about", "shared_layout_body"] {
        db.execute(
            &format!("UPDATE {table} SET created_at = created_at - ?1"),
            [4 * DAY],
        )
        .unwrap();
    }
    db.execute(
        "UPDATE shared_layout_use SET hour = hour - ?1",
        [4 * DAY / HOUR],
    )
    .unwrap();
    db.execute("DELETE FROM shared_layout_clock", []).unwrap();
    db.execute(
        "UPDATE meta SET value = ?1 WHERE key = 'kept_day'",
        [today - 5],
    )
    .unwrap();
    drop(db);
    back_up(&folder).await;
    let backups = folder.0.join("backup");
    let mut files: Vec<_> = std::fs::read_dir(&backups)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    files.sort();
    let of_layouts = |path: &PathBuf, table: &str| -> i64 {
        let db = Connection::open(path).unwrap();
        db.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
            row.get(0)
        })
        .unwrap()
    };
    // The contents are in the file of their day alone.
    assert_eq!(of_layouts(&files[0], "shared_layout_body"), 2);
    assert_eq!(of_layouts(files.last().unwrap(), "shared_layout_body"), 0);
    assert_eq!(of_layouts(files.last().unwrap(), "shared_layout"), 2);

    // Since then one was removed and one shared, and the last file is written
    // in the first minutes of the next day.
    let server = Server::start(&folder.0).await;
    assert_eq!(server.remove("gone", &text(&gone, "key")).await.status, 204);
    server.open("kept", "10.0.0.3").await;
    let late = server.share(&named("Late"), "10.0.0.1").await;
    server.stop().await;
    let last = "UPDATE day SET backup_due = 1 WHERE day = (SELECT MAX(day) FROM day)";
    folder.database().execute(last, []).unwrap();
    back_up(&folder).await;

    let other = Folder::new("restored");
    assert_eq!(recorder::restore(&other.0, &backups).unwrap(), files.len());
    let server = Server::start(&other.0).await;
    let (rows, total) = server.list("?period=week").await;
    // Today's use is in the total; its hour comes with the next file.
    assert_eq!((rows, total), (vec![("kept".into(), 2)], 1));
    let read = server
        .get(&format!("/{}", text(&kept, "code")))
        .await
        .json();
    assert_eq!((&read["uses"], &read["layout"]), (&json!(3), &content));
    // The content of the late one is lost, and its row says nothing else.
    for id in [
        text(&gone, "code"),
        "gone".into(),
        text(&late, "code"),
        "late".into(),
    ] {
        assert_eq!(server.get(&format!("/{id}")).await.status, 404, "{id}");
    }
    assert_eq!(server.list("?q=gone").await.1, 0);
    assert_eq!(
        server.share(&named("Gone"), "10.0.0.1").await["slug"],
        "gone-2"
    );
    // The key came back with the layout.
    assert_eq!(server.remove("kept", &text(&kept, "key")).await.status, 204);
    server.stop().await;
}
