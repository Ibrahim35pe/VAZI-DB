//! Phase 13: persisted audit log over the admin REST API — auth failure,
//! permission denial, schema DDL, admin user/token actions are recorded
//! with no secrets; the endpoint is admin-only.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;
use vazi_server::json::{parse, Json};
use vazi_server::{start, ServerConfig};

const ADMIN_PW: &str = "phase13-admin-password";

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
) -> (u16, String) {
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
    (
        head.split_whitespace().nth(1).unwrap().parse().unwrap(),
        body.to_string(),
    )
}

#[test]
fn audit_log_admin_rest_no_secrets() {
    let dir = std::env::temp_dir().join(format!("vazi-phase13-audit-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let config = ServerConfig {
        port: 0,
        http_port: Some(0),
        pg_port: None,
        data_dir: dir.clone(),
        database: Some("vazi_test".to_string()),
        pbkdf2_iterations: 1000,
        admin_password: Some(ADMIN_PW.to_string()),
        ..Default::default()
    };
    let handle = start(config).unwrap();
    let addr = handle.http_addr.unwrap();
    let admin = basic("admin", ADMIN_PW);

    // Failed auth is audited.
    let (status, _) = http(
        addr,
        "GET",
        "/v1/metrics",
        Some(&basic("admin", "wrong-password")),
        None,
    );
    assert_eq!(status, 401);
    // Schema DDL via REST is audited.
    let body = Json::obj(vec![(
        "sql",
        Json::str("CREATE TABLE t (id BIGINT PRIMARY KEY)"),
    )])
    .to_string_compact();
    let (status, _) = http(addr, "POST", "/v1/query", Some(&admin), Some(&body));
    assert_eq!(status, 200);
    // Admin creates a readonly user + token (audited, secrets not stored).
    let body = Json::obj(vec![
        ("username", Json::str("reader")),
        ("password", Json::str("reader-secret-password")),
        ("role", Json::str("readonly")),
    ])
    .to_string_compact();
    let (status, _) = http(addr, "POST", "/v1/admin/users", Some(&admin), Some(&body));
    assert_eq!(status, 201);
    let body = Json::obj(vec![
        ("name", Json::str("ci")),
        ("role", Json::str("readonly")),
    ])
    .to_string_compact();
    let (status, text) = http(addr, "POST", "/v1/admin/tokens", Some(&admin), Some(&body));
    assert_eq!(status, 201);
    let token = parse(&text)
        .unwrap()
        .get("token")
        .unwrap()
        .as_str()
        .unwrap()
        .to_string();
    // Readonly identity hitting an admin endpoint: permission denial audited.
    let reader = basic("reader", "reader-secret-password");
    let (status, _) = http(addr, "GET", "/v1/admin/audit", Some(&reader), None);
    assert_eq!(status, 403);
    // Readonly write attempt: statement denial audited.
    let body = Json::obj(vec![("sql", Json::str("INSERT INTO t VALUES (1)"))]).to_string_compact();
    let (status, _) = http(addr, "POST", "/v1/query", Some(&reader), Some(&body));
    assert_eq!(status, 403);

    // Admin reads the audit log; categories present, secrets absent.
    let (status, text) = http(addr, "GET", "/v1/admin/audit?limit=100", Some(&admin), None);
    assert_eq!(status, 200, "{text}");
    for needle in [
        "\"auth\"",
        "\"schema\"",
        "\"admin\"",
        "\"permission\"",
        "create_table:t",
        "user_create",
        "token_create",
    ] {
        assert!(text.contains(needle), "missing {needle} in {text}");
    }
    for secret in [
        ADMIN_PW,
        "reader-secret-password",
        "wrong-password",
        token.as_str(),
    ] {
        assert!(!text.contains(secret), "secret leaked into audit log");
    }
    // Category filter + invalid category.
    let (status, text) = http(
        addr,
        "GET",
        "/v1/admin/audit?category=permission",
        Some(&admin),
        None,
    );
    assert_eq!(status, 200);
    assert!(
        text.contains("permission") && !text.contains("create_table"),
        "{text}"
    );
    let (status, _) = http(
        addr,
        "GET",
        "/v1/admin/audit?category=bogus",
        Some(&admin),
        None,
    );
    assert_eq!(status, 400);

    handle.shutdown();
    // Persisted on disk after shutdown.
    let raw = std::fs::read_to_string(dir.join("audit.log")).unwrap();
    assert!(raw.contains("audit_read"), "{raw}");
    assert!(!raw.contains(ADMIN_PW));
}
