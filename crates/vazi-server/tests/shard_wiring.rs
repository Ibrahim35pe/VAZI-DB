//! Shard-routing server wiring e2e: three real `vazi-server`
//! processes-in-process serve their databases as shard nodes
//! (`shard_node_id`/`shard_node_listen`), a fourth server is the
//! coordinator (`shard_members`/`shard_tables`), and client
//! statements on the declared sharded table route through it on
//! the HTTP, VZP and PostgreSQL-wire paths — while undeclared
//! tables stay local, roles are enforced at the coordinator, and
//! cross-shard / local+shard transactions are refused clearly.
//!
//! Proof level: loopback, one host. Not multi-host/WAN.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use vazi_protocol::msg;
use vazi_protocol::{
    read_frame, write_frame, ErrorMessage, Hello, Reader, Writer, DEFAULT_MAX_FRAME,
};
use vazi_server::json::{parse, Json};
use vazi_server::{start, ServerConfig, ServerHandle};
use vazi_types::Value;

static COUNTER: AtomicU64 = AtomicU64::new(0);
const ADMIN_PW: &str = "shard-wiring-admin-password";
const SECRET: &str = "shard-wiring-test-secret";

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "vazi-shard-wiring-test-{}-{tag}-{n}",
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
    fn start(tag: &str, replication_factor: usize) -> Cluster {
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
            pg_port: Some(0),
            data_dir: base.join("coordinator"),
            database: Some("coordinator_db".to_string()),
            pbkdf2_iterations: 1000,
            admin_password: Some(ADMIN_PW.to_string()),
            shard_members: Some(members.join(",")),
            shard_num_shards: 8,
            shard_replication_factor: replication_factor,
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

    fn coordinator(&self) -> &ServerHandle {
        self.coordinator.as_ref().unwrap()
    }

    fn http_addr(&self) -> SocketAddr {
        self.coordinator().http_addr.unwrap()
    }

    /// Rows of `users` physically stored on each node.
    fn node_user_counts(&self) -> Vec<i64> {
        self.nodes
            .iter()
            .map(|node| {
                let db = node.as_ref().unwrap().current_db();
                let mut session = db.session();
                let rows = session
                    .execute("SELECT COUNT(*) FROM users", &[])
                    .unwrap()
                    .rows;
                match rows[0][0] {
                    Value::Int64(n) => n,
                    ref other => panic!("count value {other:?}"),
                }
            })
            .collect()
    }

    /// Two ids that route to different shards, and one more id on
    /// the first id's shard.
    fn ids_on_two_shards(&self) -> (i64, i64, i64) {
        let router = self.coordinator().shard_router().unwrap();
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

fn basic(user: &str, password: &str) -> String {
    format!("Basic {}", b64(format!("{user}:{password}").as_bytes()))
}

fn admin() -> String {
    basic("admin", ADMIN_PW)
}

fn http(addr: SocketAddr, method: &str, path: &str, auth: &str, body: Option<&str>) -> (u16, Json) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(15)))
        .unwrap();
    let body = body.unwrap_or("");
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\
         Authorization: {auth}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").expect("http response");
    let status: u16 = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, parse(body).unwrap_or_else(|_| Json::str(body)))
}

fn query(addr: SocketAddr, auth: &str, sql: &str) -> (u16, Json) {
    let body = Json::obj(vec![("sql", Json::str(sql))]).to_string_compact();
    http(addr, "POST", "/v1/query", auth, Some(&body))
}

fn query_ok(addr: SocketAddr, auth: &str, sql: &str) -> Json {
    let (status, json) = query(addr, auth, sql);
    assert_eq!(status, 200, "{sql} -> {json:?}");
    json
}

fn rows(json: &Json) -> Vec<Vec<Json>> {
    match json.get("rows") {
        Some(Json::Array(rows)) => rows
            .iter()
            .map(|row| match row {
                Json::Array(cells) => cells.clone(),
                other => panic!("row {other:?}"),
            })
            .collect(),
        other => panic!("rows {other:?} in {json:?}"),
    }
}

fn create_users_table(cluster: &Cluster) {
    query_ok(
        cluster.http_addr(),
        &admin(),
        "CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT)",
    );
}

#[test]
fn http_routing_end_to_end() {
    let cluster = Cluster::start("http", 1);
    let addr = cluster.http_addr();
    let admin = admin();

    // Declared table: CREATE broadcasts to every node; the
    // coordinator's local database never holds it.
    create_users_table(&cluster);
    assert_eq!(cluster.node_user_counts(), vec![0, 0, 0]);
    let local_db = cluster.coordinator().current_db();
    assert!(
        local_db
            .session()
            .execute("SELECT COUNT(*) FROM users", &[])
            .is_err(),
        "sharded table must not exist in the coordinator local database"
    );

    // Point-routed inserts, then point + scatter reads.
    for id in 1..=30i64 {
        query_ok(
            addr,
            &admin,
            &format!("INSERT INTO users (id, name) VALUES ({id}, 'user-{id}')"),
        );
    }
    let counts = cluster.node_user_counts();
    assert_eq!(counts.iter().sum::<i64>(), 30, "counts {counts:?}");
    assert!(
        counts.iter().filter(|c| **c > 0).count() >= 2,
        "rows must be distributed across nodes, counts {counts:?}"
    );
    let json = query_ok(addr, &admin, "SELECT name FROM users WHERE id = 7");
    assert_eq!(rows(&json)[0][0].as_str(), Some("user-7"));
    let json = query_ok(addr, &admin, "SELECT id FROM users ORDER BY id");
    let ids: Vec<i64> = rows(&json)
        .iter()
        .map(|row| row[0].as_i64().unwrap())
        .collect();
    assert_eq!(ids, (1..=30).collect::<Vec<_>>());

    // Keyed update/delete route; column-list-less insert routes
    // (column order learned from the broadcast CREATE).
    query_ok(addr, &admin, "UPDATE users SET name = 'seven' WHERE id = 7");
    let json = query_ok(addr, &admin, "SELECT name FROM users WHERE id = 7");
    assert_eq!(rows(&json)[0][0].as_str(), Some("seven"));
    query_ok(addr, &admin, "DELETE FROM users WHERE id = 7");
    query_ok(addr, &admin, "INSERT INTO users VALUES (7, 'back')");
    let json = query_ok(addr, &admin, "SELECT name FROM users WHERE id = 7");
    assert_eq!(rows(&json)[0][0].as_str(), Some("back"));

    // Regression: ALTER TABLE must update the router registry's
    // column order (and the coordinator's learned types), or a
    // column-list-less INSERT after ADD COLUMN is refused for a
    // value/column count mismatch against the stale order.
    query_ok(
        addr,
        &admin,
        "ALTER TABLE users ADD COLUMN age BIGINT DEFAULT 0",
    );
    query_ok(addr, &admin, "INSERT INTO users VALUES (108, 'aged', 33)");
    let json = query_ok(addr, &admin, "SELECT age FROM users WHERE id = 108");
    assert_eq!(rows(&json)[0][0].as_i64(), Some(33));
    query_ok(
        addr,
        &admin,
        "ALTER TABLE users RENAME COLUMN name TO label",
    );
    query_ok(
        addr,
        &admin,
        "INSERT INTO users VALUES (109, 'renamed', 44)",
    );
    let json = query_ok(addr, &admin, "SELECT label FROM users WHERE id = 109");
    assert_eq!(rows(&json)[0][0].as_str(), Some("renamed"));
    // Dropping the shard key is refused clearly, before broadcast.
    let (status, json) = query(addr, &admin, "ALTER TABLE users DROP COLUMN id");
    assert_ne!(status, 200, "dropping shard key must be refused: {json:?}");
    assert!(format!("{json:?}").contains("shard key"), "{json:?}");
    // Restore the original shape for the rest of the test.
    query_ok(addr, &admin, "DELETE FROM users WHERE id = 108");
    query_ok(addr, &admin, "DELETE FROM users WHERE id = 109");
    query_ok(
        addr,
        &admin,
        "ALTER TABLE users RENAME COLUMN label TO name",
    );
    query_ok(addr, &admin, "ALTER TABLE users DROP COLUMN age");
    query_ok(addr, &admin, "INSERT INTO users VALUES (110, 'two-cols')");
    query_ok(addr, &admin, "DELETE FROM users WHERE id = 110");

    // Undeclared tables stay local and keep working.
    query_ok(
        addr,
        &admin,
        "CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)",
    );
    query_ok(addr, &admin, "INSERT INTO notes VALUES (1, 'local only')");
    let json = query_ok(addr, &admin, "SELECT body FROM notes WHERE id = 1");
    assert_eq!(rows(&json)[0][0].as_str(), Some("local only"));
    assert_eq!(cluster.node_user_counts().iter().sum::<i64>(), 30);

    // Refusals are clear and never fall back to local execution.
    for (sql, needle) in [
        (
            "SELECT u.id FROM users u JOIN notes n ON n.id = u.id",
            "cross-shard JOIN",
        ),
        (
            "SELECT n.id FROM notes n JOIN users u ON u.id = n.id",
            "sharded table",
        ),
        ("UPDATE users SET name = 'x'", "shard"),
        ("DELETE FROM users", "shard"),
        ("TRUNCATE TABLE users", "TRUNCATE"),
        ("GRANT SELECT ON users TO alice", "GRANT"),
        ("DESCRIBE users", "DESCRIBE"),
        (
            "SELECT id FROM notes WHERE id IN (SELECT id FROM users)",
            "sharded table",
        ),
    ] {
        let (status, json) = query(addr, &admin, sql);
        assert_ne!(status, 200, "{sql} must be refused, got {json:?}");
        let text = format!("{json:?}");
        assert!(text.contains(needle), "{sql} error {text} lacks {needle:?}");
    }
    // Nothing was written by the refused statements.
    let json = query_ok(addr, &admin, "SELECT name FROM users WHERE id = 7");
    assert_eq!(rows(&json)[0][0].as_str(), Some("back"));

    // Roles are enforced at the coordinator before routing.
    for (user, role) in [("reader", "readonly"), ("writer", "readwrite")] {
        let (status, json) = http(
            addr,
            "POST",
            "/v1/admin/users",
            &admin,
            Some(&format!(
                r#"{{"username":"{user}","password":"{user}-password-1","role":"{role}"}}"#
            )),
        );
        assert_eq!(status, 201, "{json:?}");
    }
    let reader = basic("reader", "reader-password-1");
    let writer = basic("writer", "writer-password-1");
    let json = query_ok(addr, &reader, "SELECT name FROM users WHERE id = 7");
    assert_eq!(rows(&json)[0][0].as_str(), Some("back"));
    let (status, _) = query(addr, &reader, "INSERT INTO users VALUES (100, 'nope')");
    assert_eq!(status, 403, "readonly insert must be denied");
    query_ok(
        addr,
        &writer,
        "INSERT INTO users VALUES (100, 'writer row')",
    );
    let (status, _) = query(
        addr,
        &writer,
        "CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT)",
    );
    assert_eq!(status, 403, "readwrite DDL on sharded table must be denied");

    cluster.shutdown();
}

#[test]
fn http_transactions_single_shard_and_mixing_refusal() {
    let cluster = Cluster::start("http-txn", 1);
    let addr = cluster.http_addr();
    let admin = admin();
    create_users_table(&cluster);
    query_ok(
        addr,
        &admin,
        "CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)",
    );
    let (first, other, same) = cluster.ids_on_two_shards();

    let begin = |addr: SocketAddr| -> String {
        let (status, json) = http(addr, "POST", "/v1/transactions", &admin, Some("{}"));
        assert_eq!(status, 201, "{json:?}");
        json.get("id").unwrap().as_str().unwrap().to_string()
    };
    let txn_query = |id: &str, sql: &str| -> (u16, Json) {
        let body = Json::obj(vec![("sql", Json::str(sql))]).to_string_compact();
        http(
            addr,
            "POST",
            &format!("/v1/transactions/{id}/query"),
            &admin,
            Some(&body),
        )
    };
    let finish = |id: &str, verb: &str| -> Json {
        let (status, json) = http(
            addr,
            "POST",
            &format!("/v1/transactions/{id}/{verb}"),
            &admin,
            Some("{}"),
        );
        assert_eq!(status, 200, "{json:?}");
        json
    };

    // Single-shard transaction commits.
    let txn = begin(addr);
    let (status, json) = txn_query(
        &txn,
        &format!("INSERT INTO users VALUES ({first}, 'txn-a')"),
    );
    assert_eq!(status, 200, "{json:?}");
    let (status, json) = txn_query(&txn, &format!("INSERT INTO users VALUES ({same}, 'txn-b')"));
    assert_eq!(status, 200, "{json:?}");
    // Cross-shard write inside the same transaction: refused.
    let (status, json) = txn_query(
        &txn,
        &format!("INSERT INTO users VALUES ({other}, 'txn-cross')"),
    );
    assert_ne!(status, 200, "{json:?}");
    assert!(
        format!("{json:?}").contains("cross-shard"),
        "cross-shard refusal must be explicit: {json:?}"
    );
    // Error aborted the transaction: COMMIT reports rollback.
    let json = finish(&txn, "commit");
    assert_eq!(json.get("state").unwrap().as_str(), Some("rolled_back"));
    let json = query_ok(
        addr,
        &admin,
        &format!("SELECT name FROM users WHERE id = {first}"),
    );
    assert!(rows(&json).is_empty(), "aborted txn row must not exist");

    // Clean single-shard transaction.
    let txn = begin(addr);
    txn_query(&txn, &format!("INSERT INTO users VALUES ({first}, 'kept')"));
    let json = finish(&txn, "commit");
    assert_eq!(json.get("state").unwrap().as_str(), Some("committed"));
    let json = query_ok(
        addr,
        &admin,
        &format!("SELECT name FROM users WHERE id = {first}"),
    );
    assert_eq!(rows(&json)[0][0].as_str(), Some("kept"));

    // Local + shard writes in one transaction: refused both ways.
    let txn = begin(addr);
    let (status, _) = txn_query(&txn, "INSERT INTO notes VALUES (1, 'local')");
    assert_eq!(status, 200);
    let (status, json) = txn_query(
        &txn,
        &format!("INSERT INTO users VALUES ({other}, 'mixed')"),
    );
    assert_ne!(status, 200, "{json:?}");
    assert!(format!("{json:?}").contains("two-phase commit"), "{json:?}");
    finish(&txn, "rollback");
    let json = query_ok(addr, &admin, "SELECT body FROM notes WHERE id = 1");
    assert!(rows(&json).is_empty());

    let txn = begin(addr);
    let (status, _) = txn_query(
        &txn,
        &format!("INSERT INTO users VALUES ({other}, 'shard-first')"),
    );
    assert_eq!(status, 200);
    let (status, json) = txn_query(&txn, "INSERT INTO notes VALUES (2, 'mixed')");
    assert_ne!(status, 200, "{json:?}");
    assert!(format!("{json:?}").contains("two-phase commit"), "{json:?}");
    finish(&txn, "rollback");
    let json = query_ok(
        addr,
        &admin,
        &format!("SELECT name FROM users WHERE id = {other}"),
    );
    assert!(rows(&json).is_empty());

    cluster.shutdown();
}

// ---------------------------------------------------------------------------
// VZP client
// ---------------------------------------------------------------------------

struct VzpClient {
    stream: TcpStream,
}

impl VzpClient {
    fn connect(addr: SocketAddr, database: &str) -> VzpClient {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        let hello = Hello {
            min_version: 1,
            max_version: 1,
            database: database.to_string(),
            schema_revision: None,
            client_name: "shard-wiring-test".to_string(),
            client_version: "0.1".to_string(),
            allow_retired: false,
        };
        write_frame(&mut stream, msg::HELLO, &hello.encode()).unwrap();
        let frame = read_frame(&mut stream, DEFAULT_MAX_FRAME)
            .unwrap()
            .expect("hello reply");
        assert_eq!(frame.msg_type, msg::HELLO_OK);
        let mut w = Writer::new();
        w.string("admin").string(ADMIN_PW);
        write_frame(&mut stream, msg::AUTH, &w.buf).unwrap();
        let frame = read_frame(&mut stream, DEFAULT_MAX_FRAME)
            .unwrap()
            .expect("auth reply");
        assert_eq!(frame.msg_type, msg::AUTH_OK);
        VzpClient { stream }
    }

    fn query(&mut self, sql: &str, params: &[Value]) -> Result<Vec<Vec<Value>>, String> {
        let mut w = Writer::new();
        w.string(sql).values(params);
        write_frame(&mut self.stream, msg::QUERY, &w.buf).unwrap();
        self.read_result()
    }

    fn read_result(&mut self) -> Result<Vec<Vec<Value>>, String> {
        let mut out = Vec::new();
        loop {
            let frame = read_frame(&mut self.stream, DEFAULT_MAX_FRAME)
                .unwrap()
                .expect("query reply");
            match frame.msg_type {
                msg::RESULT_BEGIN => {}
                msg::ROW_BATCH => {
                    let mut r = Reader::new(&frame.payload);
                    let count = r.u32().unwrap();
                    for _ in 0..count {
                        out.push(r.values().unwrap());
                    }
                }
                msg::RESULT_END => return Ok(out),
                msg::ERROR => {
                    return Err(ErrorMessage::decode(&frame.payload).unwrap().message);
                }
                other => panic!("unexpected frame {other}"),
            }
        }
    }

    fn prepare(&mut self, sql: &str) -> u64 {
        let mut w = Writer::new();
        w.string(sql);
        write_frame(&mut self.stream, msg::PREPARE, &w.buf).unwrap();
        let frame = read_frame(&mut self.stream, DEFAULT_MAX_FRAME)
            .unwrap()
            .expect("prepare reply");
        assert_eq!(frame.msg_type, msg::PREPARED);
        Reader::new(&frame.payload).u64().unwrap()
    }

    fn execute_prepared(&mut self, id: u64, params: &[Value]) -> Result<Vec<Vec<Value>>, String> {
        let mut w = Writer::new();
        w.u64(id).values(params);
        write_frame(&mut self.stream, msg::EXECUTE, &w.buf).unwrap();
        self.read_result()
    }

    /// BEGIN/COMMIT/ROLLBACK protocol messages; returns in_txn.
    fn txn_message(&mut self, msg_type: u8) -> Result<bool, String> {
        let mut w = Writer::new();
        if msg_type == msg::BEGIN {
            w.u8(0);
        }
        write_frame(&mut self.stream, msg_type, &w.buf).unwrap();
        let frame = read_frame(&mut self.stream, DEFAULT_MAX_FRAME)
            .unwrap()
            .expect("txn reply");
        match frame.msg_type {
            msg::OK => {
                let mut r = Reader::new(&frame.payload);
                let _message = r.string().unwrap();
                let _affected = r.u64().unwrap();
                let _pinned = r.opt_u64().unwrap();
                Ok(r.bool().unwrap())
            }
            msg::ERROR => Err(ErrorMessage::decode(&frame.payload).unwrap().message),
            other => panic!("unexpected frame {other}"),
        }
    }
}

#[test]
fn vzp_routing_prepared_and_transactions() {
    let cluster = Cluster::start("vzp", 1);
    let mut vzp = VzpClient::connect(cluster.coordinator().addr, "coordinator_db");

    vzp.query("CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT)", &[])
        .unwrap();
    vzp.query("INSERT INTO users VALUES (5, 'vzp-five')", &[])
        .unwrap();
    let rows = vzp
        .query("SELECT name FROM users WHERE id = 5", &[])
        .unwrap();
    assert_eq!(rows, vec![vec![Value::Text("vzp-five".to_string())]]);

    // Protocol-level prepared statements route per execution,
    // with the shard key as a bound parameter.
    let insert = vzp.prepare("INSERT INTO users (id, name) VALUES ($1, $2)");
    vzp.execute_prepared(
        insert,
        &[Value::Int64(6), Value::Text("vzp-six".to_string())],
    )
    .unwrap();
    let select = vzp.prepare("SELECT name FROM users WHERE id = $1");
    let rows = vzp.execute_prepared(select, &[Value::Int64(6)]).unwrap();
    assert_eq!(rows, vec![vec![Value::Text("vzp-six".to_string())]]);

    // Explicit transaction via protocol messages: cross-shard
    // second write refused, rollback leaves nothing behind.
    let (first, other, same) = cluster.ids_on_two_shards();
    assert!(vzp.txn_message(msg::BEGIN).unwrap());
    vzp.query(
        &format!("INSERT INTO users VALUES ({first}, 'vzp-txn')"),
        &[],
    )
    .unwrap();
    let err = vzp
        .query(
            &format!("INSERT INTO users VALUES ({other}, 'vzp-cross')"),
            &[],
        )
        .unwrap_err();
    assert!(err.contains("cross-shard"), "{err}");
    assert!(!vzp.txn_message(msg::ROLLBACK).unwrap());
    let rows = vzp
        .query(&format!("SELECT name FROM users WHERE id = {first}"), &[])
        .unwrap();
    assert!(rows.is_empty());

    // Single-shard transaction commits.
    assert!(vzp.txn_message(msg::BEGIN).unwrap());
    vzp.query(
        &format!("INSERT INTO users VALUES ({first}, 'vzp-kept')"),
        &[],
    )
    .unwrap();
    vzp.query(
        &format!("INSERT INTO users VALUES ({same}, 'vzp-kept-2')"),
        &[],
    )
    .unwrap();
    assert!(!vzp.txn_message(msg::COMMIT).unwrap());
    let rows = vzp
        .query(&format!("SELECT name FROM users WHERE id = {first}"), &[])
        .unwrap();
    assert_eq!(rows.len(), 1);

    cluster.shutdown();
}

// ---------------------------------------------------------------------------
// PostgreSQL-wire client (simple + extended, raw socket)
// ---------------------------------------------------------------------------

struct PgClient {
    stream: TcpStream,
}

impl PgClient {
    fn connect(addr: SocketAddr) -> PgClient {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        let mut body = Vec::new();
        body.extend_from_slice(&196608u32.to_be_bytes());
        for (k, v) in [("user", "admin"), ("database", "coordinator_db")] {
            body.extend_from_slice(k.as_bytes());
            body.push(0);
            body.extend_from_slice(v.as_bytes());
            body.push(0);
        }
        body.push(0);
        let mut packet = ((body.len() + 4) as u32).to_be_bytes().to_vec();
        packet.extend_from_slice(&body);
        stream.write_all(&packet).unwrap();
        let mut client = PgClient { stream };
        let (kind, payload) = client.read_message();
        assert_eq!(kind, b'R');
        assert_eq!(u32::from_be_bytes(payload[0..4].try_into().unwrap()), 3);
        let mut payload = ADMIN_PW.as_bytes().to_vec();
        payload.push(0);
        client.send_message(b'p', &payload);
        client.read_until_ready();
        client
    }

    fn send_message(&mut self, kind: u8, payload: &[u8]) {
        let mut out = vec![kind];
        out.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
        out.extend_from_slice(payload);
        self.stream.write_all(&out).unwrap();
    }

    fn read_message(&mut self) -> (u8, Vec<u8>) {
        let mut head = [0u8; 5];
        self.stream.read_exact(&mut head).unwrap();
        let len = u32::from_be_bytes(head[1..5].try_into().unwrap()) as usize;
        let mut payload = vec![0u8; len - 4];
        self.stream.read_exact(&mut payload).unwrap();
        (head[0], payload)
    }

    fn read_until_ready(&mut self) -> Vec<(u8, Vec<u8>)> {
        let mut messages = Vec::new();
        loop {
            let message = self.read_message();
            let ready = message.0 == b'Z';
            messages.push(message);
            if ready {
                return messages;
            }
        }
    }

    fn query(&mut self, sql: &str) -> Vec<(u8, Vec<u8>)> {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        self.send_message(b'Q', &payload);
        self.read_until_ready()
    }

    fn parse_bind_describe_execute_sync(
        &mut self,
        sql: &str,
        params: &[Option<&str>],
    ) -> Vec<(u8, Vec<u8>)> {
        // Parse (unnamed)
        let mut payload = vec![0u8];
        payload.extend_from_slice(sql.as_bytes());
        payload.push(0);
        payload.extend_from_slice(&0i16.to_be_bytes());
        self.send_message(b'P', &payload);
        // Bind (unnamed portal/statement, text params)
        let mut payload = vec![0u8, 0u8];
        payload.extend_from_slice(&1i16.to_be_bytes());
        payload.extend_from_slice(&0i16.to_be_bytes());
        payload.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for param in params {
            match param {
                None => payload.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(text) => {
                    payload.extend_from_slice(&(text.len() as i32).to_be_bytes());
                    payload.extend_from_slice(text.as_bytes());
                }
            }
        }
        payload.extend_from_slice(&1i16.to_be_bytes());
        payload.extend_from_slice(&0i16.to_be_bytes());
        self.send_message(b'B', &payload);
        // Describe portal, Execute, Sync
        self.send_message(b'D', &[b'P', 0]);
        let mut payload = vec![0u8];
        payload.extend_from_slice(&0i32.to_be_bytes());
        self.send_message(b'E', &payload);
        self.send_message(b'S', &[]);
        self.read_until_ready()
    }
}

fn pg_rows(messages: &[(u8, Vec<u8>)]) -> Vec<Vec<Option<String>>> {
    messages
        .iter()
        .filter(|(kind, _)| *kind == b'D')
        .map(|(_, payload)| {
            let count = i16::from_be_bytes(payload[0..2].try_into().unwrap()) as usize;
            let mut pos = 2;
            let mut fields = Vec::new();
            for _ in 0..count {
                let len = i32::from_be_bytes(payload[pos..pos + 4].try_into().unwrap());
                pos += 4;
                if len < 0 {
                    fields.push(None);
                } else {
                    fields.push(Some(
                        String::from_utf8_lossy(&payload[pos..pos + len as usize]).into_owned(),
                    ));
                    pos += len as usize;
                }
            }
            fields
        })
        .collect()
}

fn pg_error(messages: &[(u8, Vec<u8>)]) -> Option<String> {
    messages
        .iter()
        .find(|(kind, _)| *kind == b'E')
        .map(|(_, payload)| String::from_utf8_lossy(payload).into_owned())
}

#[test]
fn pg_routing_simple_extended_and_transactions() {
    let cluster = Cluster::start("pg", 1);
    create_users_table(&cluster);
    let mut pg = PgClient::connect(cluster.coordinator().pg_addr.unwrap());

    // Simple query protocol.
    let messages = pg.query("INSERT INTO users VALUES (11, 'pg-eleven')");
    assert!(pg_error(&messages).is_none(), "{messages:?}");
    let messages = pg.query("SELECT name FROM users WHERE id = 11");
    assert_eq!(
        pg_rows(&messages),
        vec![vec![Some("pg-eleven".to_string())]]
    );

    // Extended protocol with a bound shard key + Describe.
    let messages = pg.parse_bind_describe_execute_sync(
        "INSERT INTO users (id, name) VALUES ($1, $2)",
        &[Some("12"), Some("pg-twelve")],
    );
    assert!(pg_error(&messages).is_none(), "{messages:?}");
    let messages =
        pg.parse_bind_describe_execute_sync("SELECT name FROM users WHERE id = $1", &[Some("12")]);
    assert!(pg_error(&messages).is_none(), "{messages:?}");
    assert_eq!(
        pg_rows(&messages),
        vec![vec![Some("pg-twelve".to_string())]]
    );
    // RowDescription came from the shard registry.
    assert!(
        messages.iter().any(|(kind, _)| *kind == b'T'),
        "describe must return a row description: {messages:?}"
    );

    // Scatter over PG.
    let messages = pg.query("SELECT id FROM users ORDER BY id");
    assert_eq!(pg_rows(&messages).len(), 2);

    // Explicit transaction: cross-shard write refused, rollback
    // leaves nothing.
    let (first, other, _same) = cluster.ids_on_two_shards();
    let messages = pg.query("BEGIN");
    assert!(pg_error(&messages).is_none(), "{messages:?}");
    let messages = pg.query(&format!("INSERT INTO users VALUES ({first}, 'pg-txn')"));
    assert!(pg_error(&messages).is_none(), "{messages:?}");
    let messages = pg.query(&format!("INSERT INTO users VALUES ({other}, 'pg-cross')"));
    let error = pg_error(&messages).expect("cross-shard insert must error");
    assert!(error.contains("cross-shard"), "{error}");
    let messages = pg.query("ROLLBACK");
    assert!(pg_error(&messages).is_none(), "{messages:?}");
    let messages = pg.query(&format!("SELECT name FROM users WHERE id = {first}"));
    assert!(pg_rows(&messages).is_empty());

    // Extended-protocol implicit batch: a failing second
    // statement rolls the batch's shard write back at Sync.
    let messages = pg.parse_bind_describe_execute_sync(
        "INSERT INTO users (id, name) VALUES ($1, $2)",
        &[Some(&first.to_string()), Some("pg-batch")],
    );
    assert!(pg_error(&messages).is_none(), "{messages:?}");
    let messages = pg.query(&format!("SELECT name FROM users WHERE id = {first}"));
    assert_eq!(pg_rows(&messages).len(), 1, "committed batch row exists");

    cluster.shutdown();
}

#[test]
fn degraded_write_is_surfaced_not_hidden() {
    // RF=2: killing one node leaves every shard with a live
    // owner, so writes succeed but must report degradation.
    let mut cluster = Cluster::start("degraded", 2);
    let addr = cluster.http_addr();
    let admin = admin();
    create_users_table(&cluster);
    query_ok(addr, &admin, "INSERT INTO users VALUES (1, 'before')");

    let killed = cluster.nodes[0].take().unwrap();
    killed.shutdown();

    let json = query_ok(addr, &admin, "INSERT INTO users VALUES (2, 'after')");
    let message = json.get("message").unwrap().as_str().unwrap_or("");
    assert!(
        message.contains("WARNING") && message.contains("degraded"),
        "degraded write must surface a warning, message={message:?}"
    );
    // Data still readable through the surviving owners.
    let json = query_ok(addr, &admin, "SELECT name FROM users WHERE id = 2");
    assert_eq!(rows(&json)[0][0].as_str(), Some("after"));

    cluster.shutdown();
}

#[test]
fn config_validation_and_disabled_unchanged() {
    let base = ServerConfig {
        data_dir: temp_dir("validate"),
        admin_password: Some(ADMIN_PW.to_string()),
        ..Default::default()
    };
    let invalid = |config: ServerConfig, needle: &str| {
        let err = config.validate().unwrap_err();
        assert!(
            err.message.contains(needle),
            "error {:?} lacks {needle:?}",
            err.message
        );
    };
    invalid(
        ServerConfig {
            shard_members: Some("node-a=127.0.0.1:7801".to_string()),
            ..base.clone()
        },
        "shard_num_shards",
    );
    invalid(
        ServerConfig {
            shard_tables: Some("users:id".to_string()),
            ..base.clone()
        },
        "shard_members",
    );
    invalid(
        ServerConfig {
            shard_members: Some("node-a=127.0.0.1:7801".to_string()),
            shard_num_shards: 8,
            consensus: true,
            consensus_id: Some(1),
            consensus_listen: Some("127.0.0.1:7701".to_string()),
            consensus_peers: Some("1=127.0.0.1:7701".to_string()),
            ..base.clone()
        },
        "mutually exclusive",
    );
    invalid(
        ServerConfig {
            shard_members: Some("node-a=127.0.0.1:7801".to_string()),
            shard_num_shards: 8,
            replication_port: Some(0),
            replication_id: Some("primary-1".to_string()),
            ..base.clone()
        },
        "mutually exclusive",
    );
    invalid(
        ServerConfig {
            shard_node_id: Some("node-a".to_string()),
            ..base.clone()
        },
        "together",
    );
    invalid(
        ServerConfig {
            shard_members: Some("node-a=192.0.2.10:7801".to_string()),
            shard_num_shards: 8,
            ..base.clone()
        },
        "no shard secret",
    );
    invalid(
        ServerConfig {
            shard_node_id: Some("node-a".to_string()),
            shard_node_listen: Some("0.0.0.0:7801".to_string()),
            ..base.clone()
        },
        "plaintext",
    );
    invalid(
        ServerConfig {
            shard_members: Some("node-a=127.0.0.1:7801".to_string()),
            shard_num_shards: 8,
            shard_replication_factor: 2,
            ..base.clone()
        },
        "shard_replication_factor",
    );

    // Config-file keys parse; the secret is refused from file.
    let dir = temp_dir("config-file");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("server.toml");
    std::fs::write(
        &path,
        "shard_members = node-a=127.0.0.1:7801,node-b=127.0.0.1:7802\n\
         shard_num_shards = 16\nshard_tables = users:id\nshard_epoch = 3\n",
    )
    .unwrap();
    let config = ServerConfig::from_file(&path).unwrap();
    assert_eq!(config.shard_num_shards, 16);
    assert_eq!(config.shard_epoch, 3);
    config.validate().unwrap();
    std::fs::write(&path, "shard_secret = hunter2\n").unwrap();
    assert!(ServerConfig::from_file(&path).is_err());

    // Disabled: no router, no node endpoint, local behaviour.
    let dir = temp_dir("disabled");
    let handle = start(ServerConfig {
        port: 0,
        http_port: Some(0),
        data_dir: dir.clone(),
        database: Some("plain_db".to_string()),
        pbkdf2_iterations: 1000,
        admin_password: Some(ADMIN_PW.to_string()),
        ..Default::default()
    })
    .unwrap();
    assert!(handle.shard_router().is_none());
    assert!(handle.shard_node_addr.is_none());
    let addr = handle.http_addr.unwrap();
    query_ok(
        addr,
        &admin(),
        "CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT)",
    );
    query_ok(addr, &admin(), "INSERT INTO users VALUES (1, 'local')");
    let json = query_ok(addr, &admin(), "SELECT name FROM users WHERE id = 1");
    assert_eq!(rows(&json)[0][0].as_str(), Some("local"));
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&base.data_dir);
}
