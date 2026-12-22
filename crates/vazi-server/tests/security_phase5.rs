//! Phase 5 security fixes, end to end over HTTP/WebSocket:
//! exhaustive role classification (TRUNCATE/CALL/DDL denied to
//! readonly, TRUNCATE admin-only), grant-filtered change feed
//! (REST + WebSocket), capped HTTP head/body allocation pre-auth,
//! and non-zero default read timeout / KDF parameter caps.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use vazi_server::json::{parse, Json};
use vazi_server::{start, ServerConfig, ServerHandle, DEFAULT_READ_TIMEOUT_SECS};

static COUNTER: AtomicU64 = AtomicU64::new(0);
const ADMIN_PW: &str = "phase5-admin-password";

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir =
        std::env::temp_dir().join(format!("vazi-phase5-test-{}-{tag}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn start_server(tag: &str) -> (PathBuf, ServerHandle) {
    let dir = temp_dir(tag);
    let config = ServerConfig {
        port: 0,
        http_port: Some(0),
        pg_port: None,
        data_dir: dir.clone(),
        database: Some("vazi_test".to_string()),
        argon2_m_kib: 64,
        argon2_t_cost: 1,
        argon2_p_lanes: 1,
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

fn create_user(addr: SocketAddr, admin: &str, name: &str, role: &str) {
    let body = format!(
        "{{\"username\":\"{name}\",\"password\":\"{name}-password-123\",\"role\":\"{role}\"}}"
    );
    let (status, resp) = http(addr, "POST", "/v1/admin/users", Some(admin), Some(&body));
    assert_eq!(status, 201, "{resp:?}");
}

// Minimal WebSocket client (masked client frames, as RFC 6455 wants).
struct WsClient {
    stream: TcpStream,
    buffer: Vec<u8>,
}

impl WsClient {
    fn connect(addr: SocketAddr, auth: &str) -> WsClient {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let request = format!(
            "GET /v1/ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nAuthorization: {auth}\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).unwrap();
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).unwrap();
            head.push(byte[0]);
        }
        let head = String::from_utf8_lossy(&head).into_owned();
        assert!(head.contains("101"), "{head}");
        WsClient {
            stream,
            buffer: Vec::new(),
        }
    }

    fn send_text(&mut self, text: &str) {
        let mask = [0x37u8, 0xFA, 0x21, 0x3D];
        let payload = text.as_bytes();
        let mut frame = vec![0x81u8, 0x80 | payload.len() as u8];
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

    fn read_json(&mut self) -> Json {
        loop {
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
            if opcode == 0x1 {
                return parse(&String::from_utf8(payload).unwrap()).unwrap();
            }
            assert_ne!(opcode, 0x8, "unexpected close frame");
        }
    }
}

#[test]
fn readonly_denied_truncate_call_ddl_and_change_feed_grant_filtered() {
    let (dir, handle) = start_server("roles-changes");
    let addr = handle.http_addr.unwrap();
    let admin = basic("admin", ADMIN_PW);
    for sql in [
        "CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT, secret TEXT)",
        "CREATE TABLE other (id BIGINT PRIMARY KEY, note TEXT)",
        "INSERT INTO items VALUES (1, 'a', 's1')",
        "INSERT INTO other VALUES (1, 'n1')",
        "CREATE PROCEDURE add_item() BEGIN INSERT INTO items VALUES (2, 'b', 's2'); END",
    ] {
        let (status, resp) = query(addr, &admin, sql);
        assert_eq!(status, 200, "{sql}: {resp:?}");
    }
    create_user(addr, &admin, "reader", "readonly");
    create_user(addr, &admin, "writer", "readwrite");
    create_user(addr, &admin, "alice", "readonly");
    let reader = basic("reader", "reader-password-123");
    let writer = basic("writer", "writer-password-123");
    let alice = basic("alice", "alice-password-123");

    // Readonly: plain SELECT works; everything write/DDL-shaped is
    // denied, including the old wildcard-default holes.
    let (status, _) = query(addr, &reader, "SELECT id, label FROM items");
    assert_eq!(status, 200);
    for sql in [
        "TRUNCATE items",
        "CALL add_item()",
        "CREATE TABLE evil (id BIGINT)",
        "CREATE TABLE evil2 AS SELECT id FROM items",
        "CREATE SCHEMA evil",
        "DROP TABLE items",
        "INSERT INTO items VALUES (9, 'x', 'y')",
        "SELECT id FROM items FOR UPDATE",
        "SET strict_permissions = off",
        "EXPLAIN ANALYZE TRUNCATE items",
        "PREPARE p AS TRUNCATE items",
    ] {
        let (status, resp) = query(addr, &reader, sql);
        assert_eq!(status, 403, "{sql}: {resp:?}");
    }
    // Readwrite: CALL works (procedure bodies are DML/SELECT and
    // grant-checked), TRUNCATE stays admin-only.
    let (status, resp) = query(addr, &writer, "CALL add_item()");
    assert_eq!(status, 200, "{resp:?}");
    let (status, _) = query(addr, &writer, "TRUNCATE items");
    assert_eq!(status, 403);

    // Change feed: alice restricted to SELECT(id,label) on items —
    // events carry `secret`, and `other` is ungranted, so she sees
    // nothing; unrestricted reader keeps the baseline view.
    let (status, resp) = query(addr, &admin, "GRANT SELECT (id, label) ON items TO alice");
    assert_eq!(status, 200, "{resp:?}");
    let (status, changes) = http(addr, "GET", "/v1/changes?since=0", Some(&alice), None);
    assert_eq!(status, 200);
    assert_eq!(
        changes.get("events").unwrap().as_array().unwrap().len(),
        0,
        "{changes:?}"
    );
    // Cursor still advances past filtered events (no wedging).
    assert!(changes.get("next_since").unwrap().as_u64().unwrap() > 0);
    let (_, changes) = http(addr, "GET", "/v1/changes?since=0", Some(&reader), None);
    assert!(
        changes.get("events").unwrap().as_array().unwrap().len() >= 3,
        "{changes:?}"
    );

    // WebSocket feed for alice: subscribe from 0, insert into both
    // tables; she must receive no event for either (column grant
    // does not cover `secret`; `other` ungranted). A ping/pong
    // round-trip proves the subscription was live while inserts
    // happened and no change frame preceded the pong.
    let mut ws = WsClient::connect(addr, &alice);
    assert_eq!(ws.read_json().get("type").unwrap().as_str(), Some("hello"));
    ws.send_text(r#"{"type":"subscribe","channel":"changes","since":0}"#);
    assert_eq!(
        ws.read_json().get("type").unwrap().as_str(),
        Some("subscribed")
    );
    query(addr, &admin, "INSERT INTO items VALUES (3, 'c', 's3')");
    query(addr, &admin, "INSERT INTO other VALUES (2, 'n2')");
    ws.send_text(r#"{"type":"ping"}"#);
    let reply = ws.read_json();
    assert_eq!(
        reply.get("type").unwrap().as_str(),
        Some("pong"),
        "restricted subscriber received a change event: {reply:?}"
    );
    drop(ws);

    // Table-level SELECT on items exposes exactly the items events.
    let (status, _) = query(addr, &admin, "GRANT SELECT ON items TO alice");
    assert_eq!(status, 200);
    let (_, changes) = http(addr, "GET", "/v1/changes?since=0", Some(&alice), None);
    let events = changes.get("events").unwrap().as_array().unwrap();
    assert!(!events.is_empty(), "{changes:?}");
    assert!(
        events
            .iter()
            .all(|e| e.get("table").unwrap().as_str() == Some("items")),
        "{changes:?}"
    );

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn http_head_and_preauth_body_caps() {
    let (dir, handle) = start_server("head-caps");
    let addr = handle.http_addr.unwrap();

    let raw_status = |request: &[u8]| -> u16 {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        stream.write_all(request).unwrap();
        let mut raw = String::new();
        let _ = stream.read_to_string(&mut raw);
        raw.split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .unwrap_or(0)
    };

    // One header line far beyond the 64 KiB head cap: 431, enforced
    // during the read (server must not buffer it all first — the
    // observable contract is the refusal).
    let mut request = b"GET /v1/health HTTP/1.1\r\nHost: localhost\r\nX-Big: ".to_vec();
    request.extend(std::iter::repeat_n(b'a', 256 * 1024));
    request.extend_from_slice(b"\r\n\r\n");
    assert_eq!(raw_status(&request), 431);

    // Unauthenticated announced body above the 1 MiB pre-auth cap:
    // refused (401) before the body is sent/read.
    let request = b"POST /v1/query HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2097152\r\n\r\n";
    assert_eq!(raw_status(request), 401);

    // A bogus Authorization header does NOT raise the cap: the
    // credentials are verified before the body is buffered.
    let request = b"POST /v1/query HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer not-a-real-token\r\nContent-Length: 2097152\r\n\r\n";
    assert_eq!(raw_status(request), 401);
    let request = b"POST /v1/query HTTP/1.1\r\nHost: localhost\r\nAuthorization: Whatever xyz\r\nTransfer-Encoding: chunked\r\n\r\n200000\r\n";
    assert_eq!(raw_status(request), 401);

    // Chunked without credentials: refused before reading chunks.
    let request = b"POST /v1/query HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n200000\r\n";
    assert_eq!(raw_status(request), 401);

    // Verified credentials keep the full configured cap: a >1 MiB
    // query body from the admin succeeds.
    let admin = basic("admin", ADMIN_PW);
    let padding = "x".repeat(2 * 1024 * 1024);
    let body = format!("{{\"sql\":\"SELECT 1 -- {padding}\"}}");
    let (status, resp) = http(addr, "POST", "/v1/query", Some(&admin), Some(&body));
    assert_eq!(status, 200, "{resp:?}");

    // Public health is liveness-only; detail is admin-only.
    let (status, health) = http(addr, "GET", "/v1/health", None, None);
    assert_eq!(status, 200);
    assert_eq!(health.get("status").and_then(|v| v.as_str()), Some("ok"));
    assert!(health.get("disk_available_bytes").is_none(), "{health:?}");
    assert!(health.get("wal_health").is_none(), "{health:?}");
    assert!(health.get("consensus").is_none(), "{health:?}");
    let (status, health) = http(addr, "GET", "/v1/health", Some(&admin), None);
    assert_eq!(status, 200);
    assert!(health.get("disk_available_bytes").is_some(), "{health:?}");

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn secure_defaults_timeout_and_kdf_caps() {
    let config = ServerConfig::default();
    assert_eq!(config.read_timeout_secs, DEFAULT_READ_TIMEOUT_SECS);
    assert!(config.read_timeout_secs > 0);
    assert!(config.read_timeout().is_some());
    // Explicit 0 disables (documented operator choice).
    let config = ServerConfig {
        read_timeout_secs: 0,
        ..Default::default()
    };
    assert!(config.read_timeout().is_none());

    // KDF parameter caps in config validation.
    let config = ServerConfig {
        pbkdf2_iterations: u32::MAX,
        ..Default::default()
    };
    assert!(config.validate().is_err());
    let config = ServerConfig {
        argon2_m_kib: u32::MAX,
        ..Default::default()
    };
    assert!(config.validate().is_err());
    let config = ServerConfig {
        argon2_t_cost: u32::MAX,
        ..Default::default()
    };
    assert!(config.validate().is_err());
}
