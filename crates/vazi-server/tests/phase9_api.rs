//! Phase 9 e2e: HTTP REST (auth/roles/query/txn/migrations/metrics/
//! rate-limit/size-limit), WebSocket change feed (handshake, subscribe,
//! live event, resume), PostgreSQL-wire simple query (raw socket
//! simulating psql protocol bytes), OpenAPI route coverage.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use vazi_server::json::{parse, Json};
use vazi_server::{start, ServerConfig, ServerHandle};

static COUNTER: AtomicU64 = AtomicU64::new(0);
const ADMIN_PW: &str = "phase9-admin-password";

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir =
        std::env::temp_dir().join(format!("vazi-phase9-test-{}-{tag}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn start_server(tag: &str) -> (PathBuf, ServerHandle) {
    let dir = temp_dir(tag);
    let config = ServerConfig {
        port: 0,
        http_port: Some(0),
        pg_port: Some(0),
        data_dir: dir.clone(),
        database: Some("vazi_test".to_string()),
        pbkdf2_iterations: 1000,
        admin_password: Some(ADMIN_PW.to_string()),
        ..Default::default()
    };
    let handle = start(config).unwrap();
    (dir, handle)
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

fn http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    auth: Option<&str>,
    body: Option<&str>,
) -> (u16, Json) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let body = body.unwrap_or("");
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        body.len()
    );
    if let Some(auth) = auth {
        request.push_str(&format!("Authorization: {auth}\r\n"));
    }
    request.push_str("\r\n");
    request.push_str(body);
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").expect("http response");
    let status: u16 = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    let json = parse(body).unwrap_or_else(|_| Json::str(body.to_string()));
    (status, json)
}

fn query(addr: SocketAddr, auth: &str, sql: &str) -> (u16, Json) {
    let body = Json::obj(vec![("sql", Json::str(sql))]).to_string_compact();
    http(addr, "POST", "/v1/query", Some(auth), Some(&body))
}

fn error_code(json: &Json) -> u64 {
    json.get("error")
        .and_then(|e| e.get("code"))
        .and_then(|c| c.as_u64())
        .unwrap_or(0)
}

#[test]
fn rest_e2e_auth_roles_query_txn_migrations_metrics() {
    let (dir, handle) = start_server("rest");
    let addr = handle.http_addr.unwrap();
    let admin = basic("admin", ADMIN_PW);

    // Health is public; query requires auth.
    let (status, health) = http(addr, "GET", "/v1/health", None, None);
    assert_eq!(status, 200);
    assert_eq!(health.get("status").unwrap().as_str(), Some("ok"));
    let (status, body) = query(addr, "", "SELECT 1");
    assert_eq!(status, 401);
    assert_eq!(error_code(&body), 1010);
    let (status, _) = http(addr, "GET", "/v1/nope", Some(&admin), None);
    assert_eq!(status, 404);
    let (status, _) = http(addr, "GET", "/v1/query", Some(&admin), None);
    assert_eq!(status, 405);

    // DDL + DML via Basic auth, typed params.
    let (status, _) = query(
        addr,
        &admin,
        "CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT, price MONEY(USD))",
    );
    assert_eq!(status, 200);
    let body = Json::obj(vec![
        ("sql", Json::str("INSERT INTO items VALUES (?, ?, ?)")),
        (
            "params",
            Json::Array(vec![
                Json::i64(1),
                Json::str("apple"),
                Json::obj(vec![
                    ("$type", Json::str("money")),
                    ("value", Json::str("10.50")),
                    ("currency", Json::str("USD")),
                ]),
            ]),
        ),
    ])
    .to_string_compact();
    let (status, inserted) = http(addr, "POST", "/v1/query", Some(&admin), Some(&body));
    assert_eq!(status, 200, "{inserted:?}");
    assert_eq!(inserted.get("rows_affected").unwrap().as_u64(), Some(1));
    let (status, selected) = query(addr, &admin, "SELECT id, label, price FROM items");
    assert_eq!(status, 200);
    let rows = selected.get("rows").unwrap().as_array().unwrap();
    assert_eq!(rows[0].as_array().unwrap()[1].as_str(), Some("apple"));
    let price = &rows[0].as_array().unwrap()[2];
    assert_eq!(price.get("$type").unwrap().as_str(), Some("money"));
    assert_eq!(price.get("value").unwrap().as_str(), Some("10.50"));

    // API token: create (readonly), use, role enforcement, revoke.
    let (status, created) = http(
        addr,
        "POST",
        "/v1/admin/tokens",
        Some(&admin),
        Some(r#"{"name":"reader-token","role":"readonly"}"#),
    );
    assert_eq!(status, 201, "{created:?}");
    let token = created.get("token").unwrap().as_str().unwrap().to_string();
    assert!(token.starts_with("vazi_"));
    let bearer = format!("Bearer {token}");
    let (status, _) = query(addr, &bearer, "SELECT id FROM items");
    assert_eq!(status, 200);
    let (status, body) = query(addr, &bearer, "INSERT INTO items VALUES (2, 'x', NULL)");
    assert_eq!(status, 403);
    assert_eq!(error_code(&body), 1011);
    let (status, _) = http(addr, "GET", "/v1/metrics", Some(&bearer), None);
    assert_eq!(status, 403, "metrics are admin-only");
    let (status, tokens) = http(addr, "GET", "/v1/admin/tokens", Some(&admin), None);
    assert_eq!(status, 200);
    assert!(
        !tokens.to_string_compact().contains(&token),
        "token plaintext must never be listed"
    );

    // Databases / schemas.
    let (status, databases) = http(addr, "GET", "/v1/databases", Some(&bearer), None);
    assert_eq!(status, 200);
    assert_eq!(
        databases.get("databases").unwrap().as_array().unwrap()[0]
            .get("name")
            .unwrap()
            .as_str(),
        Some("vazi_test")
    );
    let (status, detail) = http(addr, "GET", "/v1/databases/vazi_test", Some(&bearer), None);
    assert_eq!(status, 200);
    assert!(detail.to_string_compact().contains("\"label\""));
    let (status, _) = http(addr, "GET", "/v1/databases/other", Some(&bearer), None);
    assert_eq!(status, 404);
    let (status, schemas) = http(addr, "GET", "/v1/schemas", Some(&bearer), None);
    assert_eq!(status, 200);
    assert_eq!(schemas.get("active_revision").unwrap().as_u64(), Some(1));
    let (status, schema) = http(addr, "GET", "/v1/schemas/1", Some(&bearer), None);
    assert_eq!(status, 200);
    assert!(schema.to_string_compact().contains("field_id"));

    // REST transaction: commit path.
    let (status, txn) = http(addr, "POST", "/v1/transactions", Some(&admin), Some("{}"));
    assert_eq!(status, 201);
    let txn_id = txn.get("id").unwrap().as_str().unwrap().to_string();
    let body = Json::obj(vec![(
        "sql",
        Json::str("INSERT INTO items VALUES (2, 'pear', NULL)"),
    )])
    .to_string_compact();
    let (status, _) = http(
        addr,
        "POST",
        &format!("/v1/transactions/{txn_id}/query"),
        Some(&admin),
        Some(&body),
    );
    assert_eq!(status, 200);
    let (status, committed) = http(
        addr,
        "POST",
        &format!("/v1/transactions/{txn_id}/commit"),
        Some(&admin),
        Some("{}"),
    );
    assert_eq!(status, 200);
    assert_eq!(committed.get("state").unwrap().as_str(), Some("committed"));
    // Finished txn is gone.
    let (status, body) = http(
        addr,
        "GET",
        &format!("/v1/transactions/{txn_id}"),
        Some(&admin),
        None,
    );
    assert_eq!(status, 404);
    assert_eq!(error_code(&body), 1015);
    // Rollback path.
    let (_, txn) = http(addr, "POST", "/v1/transactions", Some(&admin), Some("{}"));
    let txn_id = txn.get("id").unwrap().as_str().unwrap().to_string();
    let body = Json::obj(vec![(
        "sql",
        Json::str("INSERT INTO items VALUES (3, 'gone', NULL)"),
    )])
    .to_string_compact();
    http(
        addr,
        "POST",
        &format!("/v1/transactions/{txn_id}/query"),
        Some(&admin),
        Some(&body),
    );
    let (status, rolled) = http(
        addr,
        "POST",
        &format!("/v1/transactions/{txn_id}/rollback"),
        Some(&admin),
        Some("{}"),
    );
    assert_eq!(status, 200);
    assert_eq!(rolled.get("state").unwrap().as_str(), Some("rolled_back"));
    let (_, selected) = query(addr, &admin, "SELECT id FROM items ORDER BY id");
    let ids: Vec<u64> = selected
        .get("rows")
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r.as_array().unwrap()[0].as_u64().unwrap())
        .collect();
    assert_eq!(ids, vec![1, 2], "rolled-back insert must not exist");

    // Migrations via REST: rename label -> title, rev1 -> rev2.
    let manifest = r#"{
      "id": "items-v2", "from_revision": 1,
      "operations": [{"type": "rename", "table": "items", "field": "label", "new_name": "title"}],
      "compatibility": {"old_reads": true, "old_writes": true, "new_reads": true, "new_writes": true}
    }"#;
    let body = Json::obj(vec![("manifest", Json::str(manifest))]).to_string_compact();
    let (status, created) = http(addr, "POST", "/v1/migrations", Some(&admin), Some(&body));
    assert_eq!(status, 201, "{created:?}");
    let (status, validated) = http(
        addr,
        "POST",
        "/v1/migrations/validate",
        Some(&admin),
        Some(r#"{"id":"items-v2"}"#),
    );
    assert_eq!(status, 200, "{validated:?}");
    assert_eq!(
        validated
            .get("validation")
            .unwrap()
            .get("ok")
            .unwrap()
            .as_bool(),
        Some(true)
    );
    let (status, staged) = http(
        addr,
        "POST",
        "/v1/migrations/stage",
        Some(&admin),
        Some(r#"{"id":"items-v2"}"#),
    );
    assert_eq!(status, 200, "{staged:?}");
    let (status, activated) = http(
        addr,
        "POST",
        "/v1/migrations/activate",
        Some(&admin),
        Some(r#"{"id":"items-v2"}"#),
    );
    assert_eq!(status, 200, "{activated:?}");
    assert_eq!(
        activated
            .get("migration")
            .unwrap()
            .get("state")
            .unwrap()
            .as_str(),
        Some("SERVING")
    );
    let (status, migrations) = http(addr, "GET", "/v1/migrations", Some(&bearer), None);
    assert_eq!(status, 200);
    assert_eq!(
        migrations
            .get("migrations")
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        1
    );
    // Revision pin: rev1 still reads `label`, head reads `title`.
    let body = Json::obj(vec![
        ("sql", Json::str("SELECT label FROM items WHERE id = 1")),
        ("revision", Json::u64(1)),
    ])
    .to_string_compact();
    let (status, pinned) = http(addr, "POST", "/v1/query", Some(&bearer), Some(&body));
    assert_eq!(status, 200, "{pinned:?}");
    assert_eq!(pinned.get("revision").unwrap().as_u64(), Some(1));
    let (status, head) = query(addr, &bearer, "SELECT title FROM items WHERE id = 1");
    assert_eq!(status, 200, "{head:?}");

    // Change feed via REST.
    let (status, changes) = http(
        addr,
        "GET",
        "/v1/changes?since=0&table=items",
        Some(&bearer),
        None,
    );
    assert_eq!(status, 200);
    let events = changes.get("events").unwrap().as_array().unwrap();
    assert_eq!(events.len(), 2, "two committed inserts: {events:?}");
    assert_eq!(events[0].get("op").unwrap().as_str(), Some("insert"));
    assert_eq!(
        events[0].get("pk").unwrap().get("value").unwrap().as_u64(),
        Some(1)
    );
    let latest = changes.get("latest_seq").unwrap().as_u64().unwrap();
    let (_, changes) = http(
        addr,
        "GET",
        &format!("/v1/changes?since={latest}"),
        Some(&bearer),
        None,
    );
    assert_eq!(changes.get("events").unwrap().as_array().unwrap().len(), 0);

    // Metrics are real counters.
    let (status, metrics) = http(addr, "GET", "/v1/metrics", Some(&admin), None);
    assert_eq!(status, 200);
    assert!(metrics.get("queries_total").unwrap().as_u64().unwrap() >= 5);
    assert!(metrics.get("errors_total").unwrap().as_u64().unwrap() >= 1);
    assert!(
        metrics
            .get("http_requests_total")
            .unwrap()
            .as_u64()
            .unwrap()
            >= 10
    );
    assert!(metrics.get("wal_bytes").unwrap().as_u64().unwrap() > 0);
    assert!(metrics.get("uptime_secs").is_some());

    // Oversized body -> 413 with code 1014.
    let big = format!("{{\"sql\":\"SELECT '{}'\"}}", "x".repeat(1_100_000));
    let (status, body) = http(addr, "POST", "/v1/query", Some(&admin), Some(&big));
    assert_eq!(status, 413);
    assert_eq!(error_code(&body), 1014);

    // Revoke token -> 401 afterwards.
    let (status, _) = http(
        addr,
        "DELETE",
        "/v1/admin/tokens/reader-token",
        Some(&admin),
        None,
    );
    assert_eq!(status, 200);
    let (status, _) = query(addr, &bearer, "SELECT id FROM items");
    assert_eq!(status, 401);

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn rest_rate_limit_per_ip() {
    let dir = temp_dir("ratelimit");
    let config = ServerConfig {
        port: 0,
        http_port: Some(0),
        data_dir: dir.clone(),
        pbkdf2_iterations: 1000,
        admin_password: Some(ADMIN_PW.to_string()),
        rate_limit_per_minute: 3,
        ..Default::default()
    };
    let handle = start(config).unwrap();
    let addr = handle.http_addr.unwrap();
    for i in 0..3 {
        let (status, _) = http(addr, "GET", "/v1/health", None, None);
        assert_eq!(status, 200, "request {i}");
    }
    let (status, body) = http(addr, "GET", "/v1/health", None, None);
    assert_eq!(status, 429);
    assert_eq!(error_code(&body), 1013);
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// WebSocket raw client
// ---------------------------------------------------------------------------

struct WsClient {
    stream: TcpStream,
    buffer: Vec<u8>,
}

impl WsClient {
    fn connect(addr: SocketAddr, path: &str) -> (u16, WsClient) {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let request = format!(
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).unwrap();
        // Read headers byte-wise until CRLFCRLF (frames may follow).
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).unwrap();
            head.push(byte[0]);
        }
        let head = String::from_utf8_lossy(&head).into_owned();
        let status: u16 = head.split_whitespace().nth(1).unwrap().parse().unwrap();
        if status == 101 {
            // RFC 6455 worked example accept value.
            assert!(
                head.contains("Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo="),
                "{head}"
            );
        }
        (
            status,
            WsClient {
                stream,
                buffer: Vec::new(),
            },
        )
    }

    fn send_text(&mut self, text: &str) {
        self.send_frame(0x1, text.as_bytes());
    }

    fn send_frame(&mut self, opcode: u8, payload: &[u8]) {
        // Client frames are masked (fixed mask for the test).
        let mask = [0x37u8, 0xFA, 0x21, 0x3D];
        let mut frame = vec![0x80 | opcode];
        if payload.len() < 126 {
            frame.push(0x80 | payload.len() as u8);
        } else {
            frame.push(0x80 | 126);
            frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        }
        frame.extend_from_slice(&mask);
        frame.extend(payload.iter().enumerate().map(|(i, b)| b ^ mask[i % 4]));
        self.stream.write_all(&frame).unwrap();
    }

    fn read_exact_buffered(&mut self, n: usize) -> Vec<u8> {
        while self.buffer.len() < n {
            let mut chunk = [0u8; 4096];
            let read = self.stream.read(&mut chunk).unwrap();
            assert!(read > 0, "websocket closed unexpectedly");
            self.buffer.extend_from_slice(&chunk[..read]);
        }
        self.buffer.drain(..n).collect()
    }

    /// Returns (opcode, payload).
    fn read_frame(&mut self) -> (u8, Vec<u8>) {
        let head = self.read_exact_buffered(2);
        let opcode = head[0] & 0x0F;
        let mut len = (head[1] & 0x7F) as usize;
        if len == 126 {
            let ext = self.read_exact_buffered(2);
            len = u16::from_be_bytes(ext.try_into().unwrap()) as usize;
        } else if len == 127 {
            let ext = self.read_exact_buffered(8);
            len = u64::from_be_bytes(ext.try_into().unwrap()) as usize;
        }
        let payload = self.read_exact_buffered(len);
        (opcode, payload)
    }

    fn read_json(&mut self) -> Json {
        loop {
            let (opcode, payload) = self.read_frame();
            if opcode == 0x1 {
                return parse(&String::from_utf8(payload).unwrap()).unwrap();
            }
            assert_ne!(opcode, 0x8, "unexpected close frame");
        }
    }
}

#[test]
fn websocket_change_feed_subscribe_live_and_resume() {
    let (dir, handle) = start_server("ws");
    let addr = handle.http_addr.unwrap();
    let admin = basic("admin", ADMIN_PW);
    query(
        addr,
        &admin,
        "CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT)",
    );
    let (_, created) = http(
        addr,
        "POST",
        "/v1/admin/tokens",
        Some(&admin),
        Some(r#"{"name":"ws-token","role":"readwrite"}"#),
    );
    let token = created.get("token").unwrap().as_str().unwrap().to_string();

    // Unauthenticated upgrade is rejected.
    let (status, _) = WsClient::connect(addr, "/v1/ws");
    assert_eq!(status, 401);

    let (status, mut ws) = WsClient::connect(addr, &format!("/v1/ws?token={token}"));
    assert_eq!(status, 101);
    let hello = ws.read_json();
    assert_eq!(hello.get("type").unwrap().as_str(), Some("hello"));
    ws.send_text(r#"{"type":"subscribe","channel":"changes","table":"items","since":0}"#);
    let subscribed = ws.read_json();
    assert_eq!(subscribed.get("type").unwrap().as_str(), Some("subscribed"));
    assert_eq!(subscribed.get("resume_token").unwrap().as_u64(), Some(0));

    // Insert via SQL (REST) -> live change event over WS.
    query(addr, &admin, "INSERT INTO items VALUES (1, 'apple')");
    let message = ws.read_json();
    assert_eq!(message.get("type").unwrap().as_str(), Some("change"));
    let event = message.get("event").unwrap();
    assert_eq!(event.get("op").unwrap().as_str(), Some("insert"));
    assert_eq!(event.get("table").unwrap().as_str(), Some("items"));
    assert_eq!(
        event.get("pk").unwrap().get("value").unwrap().as_u64(),
        Some(1)
    );
    let seq1 = event.get("seq").unwrap().as_u64().unwrap();
    assert!(seq1 >= 1);
    // Optional ack + app ping + protocol ping/pong.
    ws.send_text(&format!(r#"{{"type":"ack","seq":{seq1}}}"#));
    assert_eq!(ws.read_json().get("type").unwrap().as_str(), Some("acked"));
    ws.send_text(r#"{"type":"ping"}"#);
    assert_eq!(ws.read_json().get("type").unwrap().as_str(), Some("pong"));
    ws.send_frame(0x9, b"hi");
    let (opcode, payload) = ws.read_frame();
    assert_eq!(opcode, 0xA, "ping must be answered with pong");
    assert_eq!(payload, b"hi");
    // Migrations channel snapshot (none yet) + subscribe ack.
    ws.send_text(r#"{"type":"subscribe","channel":"migrations"}"#);
    assert_eq!(
        ws.read_json().get("channel").unwrap().as_str(),
        Some("migrations")
    );
    // Close handshake.
    ws.send_frame(0x8, &1000u16.to_be_bytes());
    let (opcode, _) = ws.read_frame();
    assert_eq!(opcode, 0x8);
    drop(ws);

    // While disconnected: another insert. Resume from seq1 replays only it.
    query(addr, &admin, "INSERT INTO items VALUES (2, 'pear')");
    query(
        addr,
        &admin,
        "UPDATE items SET label = 'apple2' WHERE id = 1",
    );
    let (status, mut ws) = WsClient::connect(addr, &format!("/v1/ws?token={token}"));
    assert_eq!(status, 101);
    ws.read_json(); // hello
    ws.send_text(&format!(
        r#"{{"type":"subscribe","channel":"changes","since":{seq1}}}"#
    ));
    ws.read_json(); // subscribed
    let replayed = ws.read_json();
    let event = replayed.get("event").unwrap();
    assert_eq!(event.get("op").unwrap().as_str(), Some("insert"));
    assert_eq!(
        event.get("pk").unwrap().get("value").unwrap().as_u64(),
        Some(2)
    );
    let next = ws.read_json();
    assert_eq!(
        next.get("event").unwrap().get("op").unwrap().as_str(),
        Some("update")
    );
    drop(ws);

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// PostgreSQL wire raw client (simulating psql protocol bytes)
// ---------------------------------------------------------------------------

struct PgClient {
    stream: TcpStream,
}

impl PgClient {
    fn startup(addr: SocketAddr, user: &str, database: &str, password: &str) -> PgClient {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        // SSLRequest first, like psql with sslmode=prefer.
        let mut ssl = Vec::new();
        ssl.extend_from_slice(&8u32.to_be_bytes());
        ssl.extend_from_slice(&80877103u32.to_be_bytes());
        stream.write_all(&ssl).unwrap();
        let mut answer = [0u8; 1];
        stream.read_exact(&mut answer).unwrap();
        assert_eq!(answer[0], b'N', "SSL must be refused honestly");
        // StartupMessage protocol 3.0.
        let mut body = Vec::new();
        body.extend_from_slice(&196608u32.to_be_bytes());
        for (k, v) in [("user", user), ("database", database)] {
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
        // Expect AuthenticationCleartextPassword (R, 3).
        let (kind, payload) = client.read_message();
        assert_eq!(kind, b'R');
        assert_eq!(u32::from_be_bytes(payload[0..4].try_into().unwrap()), 3);
        // PasswordMessage.
        let mut payload = password.as_bytes().to_vec();
        payload.push(0);
        client.send_message(b'p', &payload);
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

    /// Read until ReadyForQuery; return all messages seen.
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
}

fn pg_text(payload: &[u8]) -> String {
    String::from_utf8_lossy(payload).replace('\0', "|")
}

#[test]
fn pg_wire_simple_query_raw_socket() {
    let (dir, handle) = start_server("pg");
    let addr = handle.pg_addr.unwrap();

    // Wrong password -> FATAL 28P01.
    let mut bad = PgClient::startup(addr, "admin", "vazi_test", "wrong-password");
    let (kind, payload) = bad.read_message();
    assert_eq!(kind, b'E');
    assert!(pg_text(&payload).contains("28P01"), "{}", pg_text(&payload));
    drop(bad);

    let mut pg = PgClient::startup(addr, "admin", "vazi_test", ADMIN_PW);
    let startup = pg.read_until_ready();
    assert!(startup.iter().any(|(k, _)| *k == b'R'), "AuthenticationOk");
    assert!(startup.iter().any(|(k, _)| *k == b'S'), "ParameterStatus");
    assert!(startup.iter().any(|(k, _)| *k == b'K'), "BackendKeyData");

    let messages = pg.query("CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT)");
    assert!(messages
        .iter()
        .any(|(k, p)| *k == b'C' && pg_text(p).contains("CREATE TABLE")));
    let messages = pg.query("INSERT INTO items VALUES (1, 'apple')");
    assert!(messages
        .iter()
        .any(|(k, p)| *k == b'C' && pg_text(p).contains("INSERT 0 1")));
    let messages = pg.query("SELECT id, label FROM items");
    let description = messages
        .iter()
        .find(|(k, _)| *k == b'T')
        .expect("RowDescription");
    assert!(pg_text(&description.1).contains("label"));
    let row = messages.iter().find(|(k, _)| *k == b'D').expect("DataRow");
    assert!(pg_text(&row.1).contains("apple"));
    assert!(messages
        .iter()
        .any(|(k, p)| *k == b'C' && pg_text(p).contains("SELECT 1")));
    // Syntax error -> ErrorResponse 42601, connection stays usable.
    let messages = pg.query("SELEC oops");
    let error = messages
        .iter()
        .find(|(k, _)| *k == b'E')
        .expect("ErrorResponse");
    assert!(pg_text(&error.1).contains("42601"), "{}", pg_text(&error.1));
    // Transaction control through simple query.
    pg.query("BEGIN");
    pg.query("INSERT INTO items VALUES (2, 'pear')");
    pg.query("ROLLBACK");
    let messages = pg.query("SELECT id FROM items");
    assert!(messages
        .iter()
        .any(|(k, p)| *k == b'C' && pg_text(p).contains("SELECT 1")));
    // Extended protocol: Parse -> 0A000, Sync -> ReadyForQuery.
    let mut parse_payload = Vec::new();
    parse_payload.push(0); // unnamed statement
    parse_payload.extend_from_slice(b"SELECT $1");
    parse_payload.push(0);
    parse_payload.extend_from_slice(&0i16.to_be_bytes());
    pg.send_message(b'P', &parse_payload);
    pg.send_message(b'S', &[]);
    let messages = pg.read_until_ready();
    let error = messages
        .iter()
        .find(|(k, _)| *k == b'E')
        .expect("extended must error");
    assert!(pg_text(&error.1).contains("0A000"), "{}", pg_text(&error.1));
    // Terminate.
    pg.send_message(b'X', &[]);
    drop(pg);

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn openapi_documents_every_implemented_route() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../docs/openapi.yaml");
    let yaml = std::fs::read_to_string(&path).unwrap();
    let mut templates: Vec<&str> = vazi_server::http::ROUTES.iter().map(|(_, t)| *t).collect();
    templates.sort_unstable();
    templates.dedup();
    for template in &templates {
        assert!(
            yaml.contains(&format!("\n  {template}:\n")),
            "docs/openapi.yaml is missing path {template}"
        );
    }
    let documented = yaml
        .lines()
        .filter(|line| line.starts_with("  /") && line.trim_end().ends_with(':'))
        .count();
    assert_eq!(
        documented,
        templates.len(),
        "OpenAPI must document exactly the implemented paths"
    );
}
