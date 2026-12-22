//! Cross-shard transaction boundary proof (2026-12-22): there is
//! no two-phase commit (shard nodes have no durable prepare —
//! see `docs/CROSS_SHARD_TXN_2026-12-22.md`), so every shape that
//! would need it must be refused *before* anything is written,
//! never partially applied. In particular a multi-statement
//! request whose writes span shards (or a shard and the local
//! database) is refused whole: sequential autocommit would
//! otherwise commit the first write before failing on the next.
//!
//! Proof level: loopback, one host. Not multi-host/WAN.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use vazi_server::json::{parse, Json};
use vazi_server::{start, ServerConfig, ServerHandle};
use vazi_types::Value;

static COUNTER: AtomicU64 = AtomicU64::new(0);
const ADMIN_PW: &str = "shard-cross-txn-admin-password";
const SECRET: &str = "shard-cross-txn-test-secret";

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "vazi-shard-cross-txn-test-{}-{tag}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

struct Cluster {
    base: PathBuf,
    nodes: Vec<Option<ServerHandle>>,
    coordinator: Option<ServerHandle>,
}

impl Cluster {
    fn start(tag: &str) -> Cluster {
        let base = temp_dir(tag);
        let mut nodes = Vec::new();
        let mut members = Vec::new();
        for id in ["node-a", "node-b", "node-c"] {
            let handle = start(ServerConfig {
                port: 0,
                http_port: None,
                pg_port: None,
                data_dir: base.join(id),
                database: Some(format!("shard_{}", id.replace('-', "_"))),
                pbkdf2_iterations: 1000,
                admin_password: Some(ADMIN_PW.to_string()),
                shard_secret: Some(SECRET.to_string()),
                shard_node_id: Some(id.to_string()),
                shard_node_listen: Some("127.0.0.1:0".to_string()),
                ..Default::default()
            })
            .unwrap();
            members.push(format!("{id}={}", handle.shard_node_addr.unwrap()));
            nodes.push(Some(handle));
        }
        let coordinator = start(ServerConfig {
            port: 0,
            http_port: Some(0),
            pg_port: None,
            data_dir: base.join("coordinator"),
            database: Some("coordinator_db".to_string()),
            pbkdf2_iterations: 1000,
            admin_password: Some(ADMIN_PW.to_string()),
            shard_members: Some(members.join(",")),
            shard_num_shards: 8,
            shard_replication_factor: 1,
            shard_tables: Some("users:id".to_string()),
            shard_secret: Some(SECRET.to_string()),
            ..Default::default()
        })
        .unwrap();
        Cluster {
            base,
            nodes,
            coordinator: Some(coordinator),
        }
    }

    fn http_addr(&self) -> SocketAddr {
        self.coordinator.as_ref().unwrap().http_addr.unwrap()
    }

    /// (id on shard A, id on another shard, another id on shard A)
    fn ids_on_two_shards(&self) -> (i64, i64, i64) {
        let router = self.coordinator.as_ref().unwrap().shard_router().unwrap();
        let shard = |id: i64| router.route_key(&Value::Int64(id)).unwrap().0;
        let first = 1i64;
        let other = (2..10_000).find(|id| shard(*id) != shard(first)).unwrap();
        let same = (2..10_000)
            .find(|id| *id != other && shard(*id) == shard(first))
            .unwrap();
        (first, other, same)
    }

    fn shutdown(mut self) {
        if let Some(coordinator) = self.coordinator.take() {
            coordinator.shutdown();
        }
        for node in self.nodes.iter_mut() {
            if let Some(node) = node.take() {
                node.shutdown();
            }
        }
        let _ = std::fs::remove_dir_all(&self.base);
    }
}

fn b64(data: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        out.push(TABLE[(b[0] >> 2) as usize] as char);
        out.push(TABLE[(((b[0] & 3) << 4) | (b[1] >> 4)) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[(((b[1] & 0xF) << 2) | (b[2] >> 6)) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(b[2] & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn admin() -> String {
    format!("Basic {}", b64(format!("admin:{ADMIN_PW}").as_bytes()))
}

fn http(addr: SocketAddr, method: &str, path: &str, body: Option<&str>) -> (u16, Json) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(15)))
        .unwrap();
    let body = body.unwrap_or("");
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\
         Authorization: {}\r\n\r\n{body}",
        body.len(),
        admin()
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").expect("http response");
    let status: u16 = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, parse(body).unwrap_or_else(|_| Json::str(body)))
}

fn query(addr: SocketAddr, sql: &str) -> (u16, Json) {
    let body = Json::obj(vec![("sql", Json::str(sql))]).to_string_compact();
    http(addr, "POST", "/v1/query", Some(&body))
}

fn query_ok(addr: SocketAddr, sql: &str) -> Json {
    let (status, json) = query(addr, sql);
    assert_eq!(status, 200, "{sql} -> {json:?}");
    json
}

fn user_exists(addr: SocketAddr, id: i64) -> bool {
    let json = query_ok(addr, &format!("SELECT name FROM users WHERE id = {id}"));
    match json.get("rows") {
        Some(Json::Array(rows)) => !rows.is_empty(),
        other => panic!("rows {other:?} in {json:?}"),
    }
}

#[test]
fn multi_statement_cross_shard_batch_is_refused_whole() {
    let cluster = Cluster::start("batch");
    let addr = cluster.http_addr();
    query_ok(
        addr,
        "CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT)",
    );
    query_ok(
        addr,
        "CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)",
    );
    let (first, other, same) = cluster.ids_on_two_shards();

    // Writes to two shards in one request: refused before either
    // executes — no partial visibility of the first write.
    let (status, json) = query(
        addr,
        &format!(
            "INSERT INTO users VALUES ({first}, 'a'); \
             INSERT INTO users VALUES ({other}, 'b')"
        ),
    );
    assert_ne!(status, 200, "{json:?}");
    let text = format!("{json:?}");
    assert!(text.contains("multi-statement"), "{text}");
    assert!(text.contains("nothing was written"), "{text}");
    assert!(!user_exists(addr, first), "first batch write leaked");
    assert!(!user_exists(addr, other), "second batch write leaked");

    // A refused statement later in the request also refuses the
    // whole request before its earlier write commits.
    let (status, json) = query(
        addr,
        &format!(
            "INSERT INTO users VALUES ({first}, 'a'); \
             UPDATE users SET name = 'unkeyed'"
        ),
    );
    assert_ne!(status, 200, "{json:?}");
    assert!(!user_exists(addr, first), "write before refusal leaked");

    // Local + shard writes in one request: refused whole.
    let (status, json) = query(
        addr,
        &format!(
            "INSERT INTO notes VALUES (1, 'local'); \
             INSERT INTO users VALUES ({first}, 'a')"
        ),
    );
    assert_ne!(status, 200, "{json:?}");
    assert!(format!("{json:?}").contains("multi-statement"), "{json:?}");
    let json = query_ok(addr, "SELECT body FROM notes WHERE id = 1");
    assert_eq!(
        json.get("rows"),
        Some(&Json::Array(Vec::new())),
        "local batch write leaked: {json:?}"
    );
    assert!(!user_exists(addr, first));

    // Same-shard writes in one request still work, as does a
    // BEGIN/COMMIT batch pinned to one shard.
    query_ok(
        addr,
        &format!(
            "INSERT INTO users VALUES ({first}, 'a'); \
             INSERT INTO users VALUES ({same}, 'a2')"
        ),
    );
    assert!(user_exists(addr, first));
    assert!(user_exists(addr, same));
    query_ok(
        addr,
        &format!("BEGIN; INSERT INTO users VALUES ({other}, 'b'); COMMIT"),
    );
    assert!(user_exists(addr, other));

    cluster.shutdown();
}

#[test]
fn failed_single_shard_transaction_leaves_nothing_visible() {
    let cluster = Cluster::start("abort");
    let addr = cluster.http_addr();
    query_ok(
        addr,
        "CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT)",
    );
    let (first, _other, same) = cluster.ids_on_two_shards();

    let (status, json) = http(addr, "POST", "/v1/transactions", Some("{}"));
    assert_eq!(status, 201, "{json:?}");
    let txn = json.get("id").unwrap().as_str().unwrap().to_string();
    let txn_query = |sql: &str| -> (u16, Json) {
        let body = Json::obj(vec![("sql", Json::str(sql))]).to_string_compact();
        http(
            addr,
            "POST",
            &format!("/v1/transactions/{txn}/query"),
            Some(&body),
        )
    };

    let (status, json) = txn_query(&format!("INSERT INTO users VALUES ({first}, 'a')"));
    assert_eq!(status, 200, "{json:?}");
    let (status, json) = txn_query(&format!("INSERT INTO users VALUES ({same}, 'a2')"));
    assert_eq!(status, 200, "{json:?}");
    // Participant-side failure (duplicate primary key) aborts the
    // transaction; COMMIT then reports rollback and neither row
    // becomes visible — no partial commit.
    let (status, json) = txn_query(&format!("INSERT INTO users VALUES ({first}, 'dup')"));
    assert_ne!(status, 200, "duplicate key must fail: {json:?}");
    let (status, json) = http(
        addr,
        "POST",
        &format!("/v1/transactions/{txn}/commit"),
        Some("{}"),
    );
    assert_eq!(status, 200, "{json:?}");
    assert_eq!(json.get("state").unwrap().as_str(), Some("rolled_back"));
    assert!(!user_exists(addr, first), "aborted txn row leaked");
    assert!(!user_exists(addr, same), "aborted txn row leaked");

    cluster.shutdown();
}

#[test]
fn cross_shard_and_local_commit_atomically_via_two_phase() {
    let cluster = Cluster::start("two-phase");
    let addr = cluster.http_addr();
    query_ok(
        addr,
        "CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT)",
    );
    query_ok(
        addr,
        "CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)",
    );
    let (first, other, _same) = cluster.ids_on_two_shards();

    // One BEGIN..COMMIT batch writing the local database and two
    // shards: atomic via two-phase commit.
    query_ok(
        addr,
        &format!(
            "BEGIN; INSERT INTO notes VALUES (1, 'local'); \
             INSERT INTO users VALUES ({first}, 'a'); \
             INSERT INTO users VALUES ({other}, 'b'); COMMIT"
        ),
    );
    assert!(user_exists(addr, first));
    assert!(user_exists(addr, other));
    let json = query_ok(addr, "SELECT body FROM notes WHERE id = 1");
    assert_eq!(
        json.get("rows").map(|r| format!("{r:?}")),
        Some("Array([Array([String(\"local\")])])".to_string()),
        "{json:?}"
    );

    // Rollback of the same shape leaves nothing anywhere.
    let (third, fourth) = {
        let router = cluster
            .coordinator
            .as_ref()
            .unwrap()
            .shard_router()
            .unwrap();
        let shard = |id: i64| router.route_key(&Value::Int64(id)).unwrap().0;
        let third = 50_000i64;
        let fourth = (50_001..60_000)
            .find(|id| shard(*id) != shard(third))
            .unwrap();
        (third, fourth)
    };
    query_ok(
        addr,
        &format!(
            "BEGIN; INSERT INTO notes VALUES (2, 'gone'); \
             INSERT INTO users VALUES ({third}, 'a'); \
             INSERT INTO users VALUES ({fourth}, 'b'); ROLLBACK"
        ),
    );
    assert!(!user_exists(addr, third));
    assert!(!user_exists(addr, fourth));
    let json = query_ok(addr, "SELECT body FROM notes WHERE id = 2");
    assert_eq!(json.get("rows"), Some(&Json::Array(Vec::new())), "{json:?}");

    cluster.shutdown();
}
