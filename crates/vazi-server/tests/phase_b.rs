//! Phase B e2e: REST column-grant denial, hot backup while the
//! server is running, disk/WAL metrics, HTTP auth success auditing.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::time::Duration;
use vazi_server::json::{parse, Json};
use vazi_server::{start, ServerConfig, ServerHandle};

const ADMIN_PW: &str = "phase-b-admin-password";

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "vazi-phaseb-test-{}-{tag}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros()
    ));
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
        argon2_m_kib: 256,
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
        .set_read_timeout(Some(Duration::from_secs(15)))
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

#[test]
fn rest_grants_hot_backup_metrics_and_auth_audit() {
    let (dir, handle) = start_server("rest");
    let addr = handle.http_addr.unwrap();
    let admin = basic("admin", ADMIN_PW);

    // Create a readonly user through the admin API.
    let body = Json::obj(vec![
        ("username", Json::str("alice")),
        ("password", Json::str("alice-password")),
        ("role", Json::str("readonly")),
    ])
    .to_string_compact();
    let (status, _) = http(addr, "POST", "/v1/admin/users", Some(&admin), Some(&body));
    assert_eq!(status, 201);
    let alice = basic("alice", "alice-password");

    let (status, _) = query(
        addr,
        &admin,
        "CREATE TABLE employees (id BIGINT PRIMARY KEY, name TEXT, salary BIGINT)",
    );
    assert_eq!(status, 200);
    query(
        addr,
        &admin,
        "INSERT INTO employees VALUES (1, 'alice', 9000)",
    );
    // Restrict alice to id+name.
    let (status, _) = query(
        addr,
        &admin,
        "GRANT SELECT (id, name) ON employees TO alice",
    );
    assert_eq!(status, 200);

    let (status, body) = query(addr, &alice, "SELECT id, name FROM employees");
    assert_eq!(status, 200, "{body:?}");
    let (status, _) = query(addr, &alice, "SELECT salary FROM employees");
    assert_eq!(status, 403, "denied column must be 403 over REST");
    let (status, _) = query(addr, &alice, "SELECT * FROM employees");
    assert_eq!(status, 403);

    // Metrics expose disk + WAL health; health too.
    let (status, metrics) = http(addr, "GET", "/v1/metrics", Some(&admin), None);
    assert_eq!(status, 200);
    for field in [
        "disk_total_bytes",
        "disk_available_bytes",
        "disk_used_percent",
        "data_dir_bytes",
        "wal_health",
        "encrypted_at_rest",
        "tls",
    ] {
        assert!(metrics.get(field).is_some(), "metrics missing {field}");
    }
    assert_eq!(metrics.get("wal_health").unwrap().as_str(), Some("ok"));
    let (status, health) = http(addr, "GET", "/v1/health", None, None);
    assert_eq!(status, 200);
    assert!(health.get("disk_available_bytes").is_some());
    assert!(health.get("wal_health").is_some());

    // Hot backup while the server keeps running.
    let backup_dir = dir.join("hot-backup");
    let body =
        Json::obj(vec![("dest", Json::str(backup_dir.display().to_string()))]).to_string_compact();
    let (status, resp) = http(addr, "POST", "/v1/admin/backup", Some(&admin), Some(&body));
    assert_eq!(status, 201, "{resp:?}");
    assert!(backup_dir.join("data.vazi").exists());
    assert!(backup_dir.join("manifest.txt").exists());
    // Server still answers after the hot backup.
    let (status, _) = query(addr, &admin, "SELECT COUNT(*) FROM employees");
    assert_eq!(status, 200);
    // Non-admin cannot hot-backup.
    let (status, _) = http(addr, "POST", "/v1/admin/backup", Some(&alice), Some(&body));
    assert_eq!(status, 403);

    // HTTP auth successes are audited (and grant denial too).
    let audit = std::fs::read_to_string(dir.join("audit.log")).unwrap();
    assert!(
        audit.contains("http_authenticate") && audit.contains("success"),
        "auth success missing from audit log"
    );
    assert!(audit.contains("hot_backup"), "hot backup not audited");

    handle.shutdown();
    // The hot backup restores standalone: open it and count rows.
    let db = vazi_sql::VaziDb::open(&backup_dir).unwrap();
    let mut session = db.session();
    let result = session
        .execute("SELECT COUNT(*) FROM employees", &[])
        .unwrap();
    assert_eq!(format!("{:?}", result.rows[0][0]), "Int64(1)");
    let _ = std::fs::remove_dir_all(&dir);
}
