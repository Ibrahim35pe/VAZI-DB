//! Leader–follower replication e2e (wave 2E): synchronous ack,
//! async lag, standby registry + per-database isolation, TLS/mTLS
//! transport, manual promotion with epoch fencing + rejoin,
//! audit events. Loopback servers with real TCP/TLS — not
//! multi-host proof (see docs/DISTRIBUTED_REPLICATION.md).

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use vazi_server::json::{parse, Json};
use vazi_server::{start, ServerConfig, ServerHandle};

static COUNTER: AtomicU64 = AtomicU64::new(0);
const ADMIN_PW: &str = "replication-admin-password";

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "vazi-replication-test-{}-{tag}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn secret_file(dir: &Path, secret: &str) -> PathBuf {
    let path = dir.join("replication-secret.txt");
    std::fs::write(&path, secret).unwrap();
    path
}

fn base_config(dir: PathBuf) -> ServerConfig {
    ServerConfig {
        port: 0,
        http_port: Some(0),
        pg_port: None,
        data_dir: dir,
        database: Some("primary_db".to_string()),
        argon2_m_kib: 256,
        argon2_t_cost: 1,
        argon2_p_lanes: 1,
        admin_password: Some(ADMIN_PW.to_string()),
        rate_limit_per_minute: 0,
        ..Default::default()
    }
}

fn start_primary(dir: PathBuf, id: &str) -> ServerHandle {
    let secret = secret_file(&dir, &format!("{id}-own-secret"));
    start(ServerConfig {
        replication_port: Some(0),
        replication_id: Some(id.to_string()),
        replication_secret_file: Some(secret),
        replication_sync_timeout_ms: 15000,
        ..base_config(dir)
    })
    .unwrap()
}

fn start_standby(
    dir: PathBuf,
    id: &str,
    primary_addr: SocketAddr,
    databases: &[&str],
    secret: &str,
) -> ServerHandle {
    let secret_path = secret_file(&dir, secret);
    start(ServerConfig {
        replication_port: Some(0),
        replication_id: Some(id.to_string()),
        replication_primary: Some(primary_addr.to_string()),
        replication_databases: databases.iter().map(|db| db.to_string()).collect(),
        replication_secret_file: Some(secret_path),
        replication_sync_timeout_ms: 15000,
        ..base_config(dir)
    })
    .unwrap()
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

fn admin_auth() -> String {
    format!("Basic {}", b64(format!("admin:{ADMIN_PW}").as_bytes()))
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
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let body = body.unwrap_or("");
    let auth_header = auth
        .map(|auth| format!("Authorization: {auth}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n{auth_header}\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").expect("http response");
    let status: u16 = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, parse(body).unwrap_or_else(|_| Json::str(body)))
}

fn query(handle: &ServerHandle, sql: &str) -> (u16, Json) {
    query_db(handle, sql, None)
}

fn query_db(handle: &ServerHandle, sql: &str, database: Option<&str>) -> (u16, Json) {
    let mut fields = vec![("sql", Json::str(sql))];
    if let Some(db) = database {
        fields.push(("database", Json::str(db)));
    }
    let body = Json::obj(fields).to_string_compact();
    http(
        handle.http_addr.unwrap(),
        "POST",
        "/v1/query",
        Some(&admin_auth()),
        Some(&body),
    )
}

fn query_ok(handle: &ServerHandle, sql: &str) -> Json {
    let (status, json) = query(handle, sql);
    assert_eq!(
        status,
        200,
        "query {sql:?} failed: {}",
        json.to_string_compact()
    );
    json
}

fn rows_text(json: &Json) -> String {
    json.get("rows")
        .map(|rows| rows.to_string_compact())
        .unwrap_or_default()
}

fn admin_post(handle: &ServerHandle, path: &str, body: Json) -> (u16, Json) {
    http(
        handle.http_addr.unwrap(),
        "POST",
        path,
        Some(&admin_auth()),
        Some(&body.to_string_compact()),
    )
}

fn register(
    primary: &ServerHandle,
    id: &str,
    databases: &[&str],
    mode: &str,
    secret: &str,
) -> (u16, Json) {
    admin_post(
        primary,
        "/v1/admin/replication/standbys",
        Json::obj(vec![
            ("id", Json::str(id)),
            (
                "databases",
                Json::Array(databases.iter().map(|db| Json::str(*db)).collect()),
            ),
            ("mode", Json::str(mode)),
            ("secret", Json::str(secret)),
        ]),
    )
}

fn status(handle: &ServerHandle) -> Json {
    let (code, json) = http(
        handle.http_addr.unwrap(),
        "GET",
        "/v1/admin/replication/status",
        Some(&admin_auth()),
        None,
    );
    assert_eq!(code, 200, "status failed: {}", json.to_string_compact());
    json
}

fn wait_until<F: FnMut() -> bool>(what: &str, timeout: Duration, mut check: F) {
    let deadline = Instant::now() + timeout;
    loop {
        if check() {
            return;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn standby_applied(handle: &ServerHandle, database: &str) -> u64 {
    let json = status(handle);
    json.get("databases")
        .and_then(|dbs| dbs.as_array())
        .and_then(|dbs| {
            dbs.iter()
                .find(|db| db.get("name").and_then(|n| n.as_str()) == Some(database))
        })
        .and_then(|db| db.get("applied_seq").and_then(|v| v.as_u64()))
        .unwrap_or(0)
}

fn wait_connected(primary: &ServerHandle, standby_id: &str) {
    wait_until(
        &format!("standby {standby_id} connected"),
        Duration::from_secs(60),
        || {
            let json = status(primary);
            json.get("standbys")
                .and_then(|s| s.as_array())
                .map(|standbys| {
                    standbys.iter().any(|standby| {
                        standby.get("id").and_then(|v| v.as_str()) == Some(standby_id)
                            && standby.get("connected").and_then(|v| v.as_bool()) == Some(true)
                    })
                })
                .unwrap_or(false)
        },
    );
}

fn wait_rows(handle: &ServerHandle, sql: &str, needle: &str) {
    wait_until(
        &format!("rows containing {needle:?} for {sql:?}"),
        Duration::from_secs(60),
        || {
            let (code, json) = query(handle, sql);
            code == 200 && rows_text(&json).contains(needle)
        },
    );
}

/// Raw replication HELLO frame per docs/DISTRIBUTED_REPLICATION.md.
fn raw_hello(addr: SocketAddr, id: &str, secret: &str, databases: &[&str]) -> Option<Vec<u8>> {
    fn text(buf: &mut Vec<u8>, value: &str) {
        buf.extend_from_slice(&(value.len() as u32).to_be_bytes());
        buf.extend_from_slice(value.as_bytes());
    }
    let mut payload = vec![1u8];
    text(&mut payload, id);
    text(&mut payload, secret);
    payload.push(0);
    payload.extend_from_slice(&(databases.len() as u32).to_be_bytes());
    for db in databases {
        text(&mut payload, db);
        payload.extend_from_slice(&0u64.to_be_bytes());
        text(&mut payload, &"0".repeat(64));
        payload.push(0);
    }
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .write_all(&(payload.len() as u32).to_be_bytes())
        .unwrap();
    stream.write_all(&payload).unwrap();
    let mut header = [0u8; 4];
    stream.read_exact(&mut header).ok()?;
    let len = u32::from_be_bytes(header) as usize;
    let mut frame = vec![0u8; len];
    stream.read_exact(&mut frame).ok()?;
    Some(frame)
}

#[test]
fn sync_replication_snapshot_ack_and_read_replica() {
    let primary_dir = temp_dir("sync-primary");
    let standby_dir = temp_dir("sync-standby");
    let primary = start_primary(primary_dir.clone(), "primary1");
    // Data written before the standby exists: initial sync must
    // carry it (snapshot), not just new entries.
    query_ok(
        &primary,
        "CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT)",
    );
    query_ok(&primary, "INSERT INTO items VALUES (1, 'before-standby')");
    let (code, json) = register(
        &primary,
        "standby1",
        &["primary_db"],
        "sync",
        "s3cret-sync-0123456789",
    );
    assert_eq!(code, 201, "{}", json.to_string_compact());
    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        primary.replication_addr().unwrap(),
        &["primary_db"],
        "s3cret-sync-0123456789",
    );
    wait_connected(&primary, "standby1");
    wait_rows(
        &standby,
        "SELECT label FROM items WHERE id = 1",
        "before-standby",
    );

    // Synchronous write: when the client is acknowledged, the
    // standby has already applied it — read-your-write on the
    // replica with no waiting.
    query_ok(&primary, "INSERT INTO items VALUES (2, 'sync-acked')");
    let (code, json) = query(&standby, "SELECT label FROM items WHERE id = 2");
    assert_eq!(code, 200);
    assert!(
        rows_text(&json).contains("sync-acked"),
        "sync-acked row must already be on the standby: {}",
        json.to_string_compact()
    );

    // Explicit transaction replicates atomically at COMMIT.
    let (code, txn) = admin_post(&primary, "/v1/transactions", Json::obj(vec![]));
    assert_eq!(code, 201, "{}", txn.to_string_compact());
    let txn_id = txn.get("id").and_then(|v| v.as_str()).unwrap().to_string();
    for sql in [
        "INSERT INTO items VALUES (3, 'txn-a')",
        "INSERT INTO items VALUES (4, 'txn-b')",
    ] {
        let (code, json) = admin_post(
            &primary,
            &format!("/v1/transactions/{txn_id}/query"),
            Json::obj(vec![("sql", Json::str(sql))]),
        );
        assert_eq!(code, 200, "{}", json.to_string_compact());
    }
    // Not yet committed: standby must not see the rows.
    let (_, json) = query(&standby, "SELECT label FROM items WHERE id = 3");
    assert!(!rows_text(&json).contains("txn-a"));
    let (code, _) = admin_post(
        &primary,
        &format!("/v1/transactions/{txn_id}/commit"),
        Json::obj(vec![]),
    );
    assert_eq!(code, 200);
    let (_, json) = query(
        &standby,
        "SELECT label FROM items WHERE id IN (3, 4) ORDER BY id",
    );
    assert!(rows_text(&json).contains("txn-a") && rows_text(&json).contains("txn-b"));

    // Rolled-back transaction never replicates.
    let (_, txn) = admin_post(&primary, "/v1/transactions", Json::obj(vec![]));
    let txn_id = txn.get("id").and_then(|v| v.as_str()).unwrap().to_string();
    admin_post(
        &primary,
        &format!("/v1/transactions/{txn_id}/query"),
        Json::obj(vec![(
            "sql",
            Json::str("INSERT INTO items VALUES (5, 'rolled-back')"),
        )]),
    );
    admin_post(
        &primary,
        &format!("/v1/transactions/{txn_id}/rollback"),
        Json::obj(vec![]),
    );
    std::thread::sleep(Duration::from_millis(300));
    let (_, json) = query(&standby, "SELECT label FROM items WHERE id = 5");
    assert!(!rows_text(&json).contains("rolled-back"));

    // Standby is read-only for client writes.
    let (code, json) = query(&standby, "INSERT INTO items VALUES (9, 'nope')");
    assert_ne!(code, 200, "standby write must be rejected");
    assert!(
        json.to_string_compact().contains("read-only"),
        "{}",
        json.to_string_compact()
    );
    // Volatile writes are rejected on the primary (would diverge).
    let (code, _) = query(
        &primary,
        "INSERT INTO items VALUES (10, CAST(now() AS TEXT))",
    );
    assert_ne!(code, 200);

    standby.shutdown();
    primary.shutdown();
    let _ = std::fs::remove_dir_all(&primary_dir);
    let _ = std::fs::remove_dir_all(&standby_dir);
}

#[test]
fn sync_standby_paused_never_acks_early_and_down_rejects_before_execute() {
    let primary_dir = temp_dir("down-primary");
    let standby_dir = temp_dir("down-standby");
    let primary = start_primary(primary_dir.clone(), "primary1");
    query_ok(
        &primary,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, label TEXT)",
    );
    register(
        &primary,
        "standby1",
        &["primary_db"],
        "sync",
        "s3cret-down-0123456789",
    );
    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        primary.replication_addr().unwrap(),
        &["primary_db"],
        "s3cret-down-0123456789",
    );
    wait_connected(&primary, "standby1");
    wait_rows(&standby, "SELECT id FROM t", "[]");

    // Paused standby: the sync write must not be acknowledged.
    let (code, _) = admin_post(&standby, "/v1/admin/replication/pause", Json::obj(vec![]));
    assert_eq!(code, 200);
    let started = Instant::now();
    let (code, json) = query(&primary, "INSERT INTO t VALUES (1, 'paused-write')");
    assert_ne!(
        code,
        200,
        "sync write acked while standby paused: {}",
        json.to_string_compact()
    );
    assert!(
        started.elapsed() >= Duration::from_millis(1000),
        "write returned before the sync timeout: {:?}",
        started.elapsed()
    );
    // After resume the standby applies it (committed on primary).
    admin_post(&standby, "/v1/admin/replication/resume", Json::obj(vec![]));
    wait_rows(&standby, "SELECT label FROM t WHERE id = 1", "paused-write");

    // Standby down: write is rejected before executing, so the
    // row is not on the primary either.
    standby.shutdown();
    wait_until("standby disconnected", Duration::from_secs(60), || {
        let json = status(&primary);
        json.get("standbys")
            .and_then(|s| s.as_array())
            .map(|standbys| {
                standbys.iter().all(|standby| {
                    standby.get("connected").and_then(|v| v.as_bool()) == Some(false)
                })
            })
            .unwrap_or(false)
    });
    let (code, json) = query(&primary, "INSERT INTO t VALUES (2, 'while-down')");
    assert_ne!(code, 200, "{}", json.to_string_compact());
    let (_, json) = query(&primary, "SELECT label FROM t WHERE id = 2");
    assert!(
        !rows_text(&json).contains("while-down"),
        "rejected sync write must not execute on the primary"
    );

    // Standby returns: catch-up, then sync writes work again.
    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        primary.replication_addr().unwrap(),
        &["primary_db"],
        "s3cret-down-0123456789",
    );
    wait_connected(&primary, "standby1");
    query_ok(&primary, "INSERT INTO t VALUES (3, 'back-online')");
    let (_, json) = query(&standby, "SELECT label FROM t WHERE id = 3");
    assert!(rows_text(&json).contains("back-online"));

    standby.shutdown();
    primary.shutdown();
    let _ = std::fs::remove_dir_all(&primary_dir);
    let _ = std::fs::remove_dir_all(&standby_dir);
}

#[test]
fn async_lag_measured_exposed_and_audited() {
    let primary_dir = temp_dir("lag-primary");
    let standby_dir = temp_dir("lag-standby");
    let primary = start_primary(primary_dir.clone(), "primary1");
    query_ok(&primary, "CREATE TABLE t (id BIGINT PRIMARY KEY)");
    register(
        &primary,
        "standby1",
        &["primary_db"],
        "async",
        "s3cret-lag-0123456789",
    );
    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        primary.replication_addr().unwrap(),
        &["primary_db"],
        "s3cret-lag-0123456789",
    );
    wait_connected(&primary, "standby1");
    admin_post(&standby, "/v1/admin/replication/pause", Json::obj(vec![]));
    // Async writes do not wait for the standby.
    for id in 1..=5 {
        query_ok(&primary, &format!("INSERT INTO t VALUES ({id})"));
    }
    wait_until("lag exposed in status", Duration::from_secs(60), || {
        let json = status(&primary);
        json.get("standbys")
            .and_then(|s| s.as_array())
            .and_then(|s| s.first().cloned())
            .and_then(|s| {
                s.get("per_database")
                    .and_then(|d| d.as_array())
                    .map(|d| d.to_vec())
            })
            .and_then(|dbs| dbs.first().cloned())
            .and_then(|db| db.get("lag_entries").and_then(|v| v.as_u64()))
            .map(|lag| lag >= 5)
            .unwrap_or(false)
    });
    // Lag is audited.
    wait_until("lag audit event", Duration::from_secs(60), || {
        let (code, json) = http(
            primary.http_addr.unwrap(),
            "GET",
            "/v1/admin/audit?category=replication&limit=200",
            Some(&admin_auth()),
            None,
        );
        code == 200 && json.to_string_compact().contains("\"lag\"")
    });
    admin_post(&standby, "/v1/admin/replication/resume", Json::obj(vec![]));
    wait_until("lag drains to zero", Duration::from_secs(60), || {
        standby_applied(&standby, "primary_db") >= 6
    });
    let (_, json) = query(&standby, "SELECT COUNT(*) FROM t");
    assert!(
        rows_text(&json).contains('5'),
        "{}",
        json.to_string_compact()
    );

    standby.shutdown();
    primary.shutdown();
    let _ = std::fs::remove_dir_all(&primary_dir);
    let _ = std::fs::remove_dir_all(&standby_dir);
}

#[test]
fn unregistered_and_wrong_credential_rejected_receive_no_data() {
    let primary_dir = temp_dir("rogue-primary");
    let rogue_dir = temp_dir("rogue-standby");
    let primary = start_primary(primary_dir.clone(), "primary1");
    query_ok(
        &primary,
        "CREATE TABLE secrets (id BIGINT PRIMARY KEY, label TEXT)",
    );
    query_ok(&primary, "INSERT INTO secrets VALUES (1, 'top-secret-row')");
    register(
        &primary,
        "standby1",
        &["primary_db"],
        "async",
        "right-secret",
    );

    // Unregistered identity.
    let rogue = start_standby(
        rogue_dir.clone(),
        "rogue1",
        primary.replication_addr().unwrap(),
        &["primary_db"],
        "whatever",
    );
    wait_until("rogue rejected", Duration::from_secs(60), || {
        status(&rogue)
            .get("last_error")
            .and_then(|v| v.as_str())
            .map(|error| error.contains("rejected"))
            .unwrap_or(false)
    });
    let (code, json) = query(&rogue, "SELECT label FROM secrets");
    assert!(
        code != 200 || !rows_text(&json).contains("top-secret-row"),
        "unregistered standby received data: {}",
        json.to_string_compact()
    );
    rogue.shutdown();

    // Registered id, wrong credential (raw HELLO).
    let frame = raw_hello(
        primary.replication_addr().unwrap(),
        "standby1",
        "wrong-secret",
        &["primary_db"],
    )
    .expect("error frame");
    assert_eq!(frame[0], 22, "expected ERROR frame, got {frame:?}");
    // Unregistered id (raw HELLO).
    let frame = raw_hello(
        primary.replication_addr().unwrap(),
        "nobody",
        "right-secret",
        &["primary_db"],
    )
    .expect("error frame");
    assert_eq!(frame[0], 22, "expected ERROR frame, got {frame:?}");

    // Rejections are audited, without the secret.
    let audit = std::fs::read_to_string(primary_dir.join("audit.log")).unwrap();
    assert!(audit.contains("replication"), "{audit}");
    assert!(audit.contains("rejected"), "{audit}");
    assert!(
        !audit.contains("right-secret"),
        "secret leaked into audit log"
    );
    assert!(
        !audit.contains("wrong-secret"),
        "secret leaked into audit log"
    );

    primary.shutdown();
    let _ = std::fs::remove_dir_all(&primary_dir);
    let _ = std::fs::remove_dir_all(&rogue_dir);
}

#[test]
fn per_database_isolation_and_extra_database_replication() {
    let primary_dir = temp_dir("iso-primary");
    let standby_dir = temp_dir("iso-standby");
    let shop_dir = temp_dir("iso-shop");
    let primary = start_primary(primary_dir.clone(), "primary1");
    query_ok(
        &primary,
        "CREATE TABLE main_t (id BIGINT PRIMARY KEY, label TEXT)",
    );
    query_ok(&primary, "INSERT INTO main_t VALUES (1, 'main-row')");
    query_ok(&primary, "CREATE DATABASE shop");
    let (code, json) = query_db(
        &primary,
        "CREATE TABLE orders (id BIGINT PRIMARY KEY, label TEXT)",
        Some("shop"),
    );
    assert_eq!(code, 200, "{}", json.to_string_compact());
    query_db(
        &primary,
        "INSERT INTO orders VALUES (1, 'shop-row')",
        Some("shop"),
    );

    // Standby registered for primary_db only.
    register(
        &primary,
        "standby1",
        &["primary_db"],
        "async",
        "s3cret-iso-0123456789",
    );
    // Raw HELLO asking for shop with a valid credential: rejected.
    let frame = raw_hello(
        primary.replication_addr().unwrap(),
        "standby1",
        "s3cret-iso-0123456789",
        &["shop"],
    )
    .expect("error frame");
    assert_eq!(frame[0], 22, "expected ERROR frame, got {frame:?}");
    let frame_text = String::from_utf8_lossy(&frame).into_owned();
    assert!(
        frame_text.contains("not registered for database"),
        "{frame_text}"
    );

    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        primary.replication_addr().unwrap(),
        &["primary_db"],
        "s3cret-iso-0123456789",
    );
    wait_connected(&primary, "standby1");
    wait_rows(
        &standby,
        "SELECT label FROM main_t WHERE id = 1",
        "main-row",
    );
    // shop does not exist on this standby and its data never arrived.
    let (code, json) = query_db(&standby, "SELECT label FROM orders", Some("shop"));
    assert_ne!(
        code,
        200,
        "shop leaked to standby: {}",
        json.to_string_compact()
    );
    // Writes to shop on the primary still do not reach it.
    query_db(
        &primary,
        "INSERT INTO orders VALUES (2, 'shop-row-2')",
        Some("shop"),
    );
    std::thread::sleep(Duration::from_millis(400));
    let (code, _) = query_db(&standby, "SELECT label FROM orders", Some("shop"));
    assert_ne!(code, 200);

    // A second standby registered for shop replicates the extra
    // database (snapshot + streaming).
    register(
        &primary,
        "shop-standby",
        &["shop"],
        "async",
        "s3cret-shop-0123456789",
    );
    let shop_standby = start_standby(
        shop_dir.clone(),
        "shop-standby",
        primary.replication_addr().unwrap(),
        &["shop"],
        "s3cret-shop-0123456789",
    );
    wait_connected(&primary, "shop-standby");
    wait_until("shop snapshot applied", Duration::from_secs(60), || {
        let (code, json) = query_db(
            &shop_standby,
            "SELECT label FROM orders WHERE id = 2",
            Some("shop"),
        );
        code == 200 && rows_text(&json).contains("shop-row-2")
    });
    query_db(
        &primary,
        "INSERT INTO orders VALUES (3, 'shop-row-3')",
        Some("shop"),
    );
    wait_until("shop streaming applied", Duration::from_secs(60), || {
        let (code, json) = query_db(
            &shop_standby,
            "SELECT label FROM orders WHERE id = 3",
            Some("shop"),
        );
        code == 200 && rows_text(&json).contains("shop-row-3")
    });

    shop_standby.shutdown();
    standby.shutdown();
    primary.shutdown();
    let _ = std::fs::remove_dir_all(&primary_dir);
    let _ = std::fs::remove_dir_all(&standby_dir);
    let _ = std::fs::remove_dir_all(&shop_dir);
}

#[test]
fn promotion_fences_old_primary_and_rejoin_catches_up() {
    let primary_dir = temp_dir("promo-primary");
    let standby_dir = temp_dir("promo-standby");
    let primary = start_primary(primary_dir.clone(), "primary1");
    query_ok(
        &primary,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, label TEXT)",
    );
    register(
        &primary,
        "standby1",
        &["primary_db"],
        "sync",
        "s3cret-promo-0123456789",
    );
    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        primary.replication_addr().unwrap(),
        &["primary_db"],
        "s3cret-promo-0123456789",
    );
    wait_connected(&primary, "standby1");
    query_ok(
        &primary,
        "INSERT INTO t VALUES (1, 'sync-acked-before-promotion')",
    );

    // Manual promotion.
    let (code, json) = admin_post(
        &standby,
        "/v1/admin/replication/promote",
        Json::obj(vec![("port", Json::u64(0))]),
    );
    assert_eq!(code, 200, "{}", json.to_string_compact());
    assert_eq!(json.get("role").and_then(|v| v.as_str()), Some("primary"));
    assert_eq!(json.get("epoch").and_then(|v| v.as_u64()), Some(2));
    assert_eq!(
        json.get("fence_old_primary").and_then(|v| v.as_str()),
        Some("fenced"),
        "{}",
        json.to_string_compact()
    );
    // All sync-acked writes are present on the promoted primary.
    let (_, json) = query(&standby, "SELECT label FROM t WHERE id = 1");
    assert!(rows_text(&json).contains("sync-acked-before-promotion"));
    // Old primary is fenced: writes rejected.
    wait_until("old primary fenced", Duration::from_secs(60), || {
        status(&primary).get("role").and_then(|v| v.as_str()) == Some("fenced")
    });
    let (code, json) = query(&primary, "INSERT INTO t VALUES (2, 'old-primary-write')");
    assert_ne!(code, 200);
    assert!(
        json.to_string_compact().contains("fenced"),
        "{}",
        json.to_string_compact()
    );
    // New primary accepts writes.
    query_ok(&standby, "INSERT INTO t VALUES (3, 'after-promotion')");

    // Old primary rejoins as standby of the new primary and
    // catches up. It must be registered there first; its own
    // credential is the secret file from its primary config.
    let (code, json) = register(
        &standby,
        "primary1",
        &["primary_db"],
        "async",
        "primary1-own-secret",
    );
    assert_eq!(code, 201, "{}", json.to_string_compact());
    let new_addr = standby.replication_addr().unwrap();
    let (code, json) = admin_post(
        &primary,
        "/v1/admin/replication/rejoin",
        Json::obj(vec![
            ("primary", Json::str(new_addr.to_string())),
            ("databases", Json::Array(vec![Json::str("primary_db")])),
        ]),
    );
    assert_eq!(code, 200, "{}", json.to_string_compact());
    wait_connected(&standby, "primary1");
    wait_rows(
        &primary,
        "SELECT label FROM t WHERE id = 3",
        "after-promotion",
    );
    // And it is read-only again, streaming new writes.
    let (code, _) = query(&primary, "INSERT INTO t VALUES (4, 'still-readonly')");
    assert_ne!(code, 200);
    query_ok(&standby, "INSERT INTO t VALUES (5, 'streamed-to-rejoined')");
    wait_rows(
        &primary,
        "SELECT label FROM t WHERE id = 5",
        "streamed-to-rejoined",
    );

    // Promotion + fence + rejoin are audited on both nodes.
    let standby_audit = std::fs::read_to_string(standby_dir.join("audit.log")).unwrap();
    assert!(standby_audit.contains("promote"), "{standby_audit}");
    let primary_audit = std::fs::read_to_string(primary_dir.join("audit.log")).unwrap();
    assert!(primary_audit.contains("fence"), "{primary_audit}");
    assert!(primary_audit.contains("rejoin"), "{primary_audit}");

    primary.shutdown();
    standby.shutdown();
    let _ = std::fs::remove_dir_all(&primary_dir);
    let _ = std::fs::remove_dir_all(&standby_dir);
}

#[test]
fn audit_events_and_admin_only_surface() {
    let primary_dir = temp_dir("audit-primary");
    let standby_dir = temp_dir("audit-standby");
    let primary = start_primary(primary_dir.clone(), "primary1");
    query_ok(&primary, "CREATE TABLE t (id BIGINT PRIMARY KEY)");
    register(
        &primary,
        "standby1",
        &["primary_db"],
        "sync",
        "s3cret-audit-0123456789",
    );
    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        primary.replication_addr().unwrap(),
        &["primary_db"],
        "s3cret-audit-0123456789",
    );
    wait_connected(&primary, "standby1");
    query_ok(&primary, "INSERT INTO t VALUES (1)");

    let (code, json) = http(
        primary.http_addr.unwrap(),
        "GET",
        "/v1/admin/audit?category=replication&limit=200",
        Some(&admin_auth()),
        None,
    );
    assert_eq!(code, 200);
    let text = json.to_string_compact();
    for action in ["register", "connect", "sync_ack"] {
        assert!(text.contains(action), "audit missing {action}: {text}");
    }
    assert!(
        !text.contains("s3cret-audit-0123456789"),
        "secret in audit response"
    );

    // Admin-only: unauthenticated and readonly-token requests fail.
    let (code, _) = http(
        primary.http_addr.unwrap(),
        "GET",
        "/v1/admin/replication/status",
        None,
        None,
    );
    assert_eq!(code, 401);
    let (code, token) = admin_post(
        &primary,
        "/v1/admin/tokens",
        Json::obj(vec![
            ("name", Json::str("reader")),
            ("role", Json::str("readonly")),
        ]),
    );
    assert_eq!(code, 201, "{}", token.to_string_compact());
    let plaintext = token
        .get("token")
        .and_then(|v| v.as_str())
        .or_else(|| token.get("plaintext").and_then(|v| v.as_str()))
        .unwrap_or("")
        .to_string();
    assert!(!plaintext.is_empty(), "{}", token.to_string_compact());
    let (code, _) = http(
        primary.http_addr.unwrap(),
        "POST",
        "/v1/admin/replication/promote",
        Some(&format!("Bearer {plaintext}")),
        Some("{}"),
    );
    assert_eq!(code, 403);

    standby.shutdown();
    primary.shutdown();
    let _ = std::fs::remove_dir_all(&primary_dir);
    let _ = std::fs::remove_dir_all(&standby_dir);
}

// ---------------------------------------------------------------------------
// TLS / mTLS transport
// ---------------------------------------------------------------------------

#[allow(dead_code)]
struct Pki {
    ca_pem: String,
    server_cert_pem: String,
    server_key_pem: String,
    client_cert_pem: String,
    client_key_pem: String,
    other_client_cert_pem: String,
    other_client_key_pem: String,
    wrong_client_cert_pem: String,
    wrong_client_key_pem: String,
}

fn make_ca(cn: &str) -> (rcgen::Certificate, rcgen::KeyPair) {
    let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    params.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::CrlSign,
    ];
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, cn);
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = params.self_signed(&key).unwrap();
    (cert, key)
}

fn make_leaf(
    cn: &str,
    sans: Vec<String>,
    eku: rcgen::ExtendedKeyUsagePurpose,
    ca: &rcgen::Certificate,
    ca_key: &rcgen::KeyPair,
) -> (String, String, Vec<u8>) {
    let mut params = rcgen::CertificateParams::new(sans).unwrap();
    params.extended_key_usages = vec![eku];
    params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, cn);
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = params.signed_by(&key, ca, ca_key).unwrap();
    (cert.pem(), key.serialize_pem(), cert.der().to_vec())
}

fn write_pem(dir: &Path, name: &str, pem: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, pem).unwrap();
    path
}

#[test]
fn mtls_required_plaintext_and_wrong_cert_rejected() {
    let (ca, ca_key) = make_ca("vazi-replication-ca");
    let (wrong_ca, wrong_ca_key) = make_ca("vazi-wrong-ca");
    let (server_cert_pem, server_key_pem, _) = make_leaf(
        "localhost",
        vec!["localhost".to_string(), "127.0.0.1".to_string()],
        rcgen::ExtendedKeyUsagePurpose::ServerAuth,
        &ca,
        &ca_key,
    );
    let (client_cert_pem, client_key_pem, client_der) = make_leaf(
        "standby1",
        vec![],
        rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        &ca,
        &ca_key,
    );
    let (other_client_cert_pem, other_client_key_pem, other_der) = make_leaf(
        "standby2",
        vec![],
        rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        &ca,
        &ca_key,
    );
    let (wrong_client_cert_pem, wrong_client_key_pem, _) = make_leaf(
        "mallory",
        vec![],
        rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        &wrong_ca,
        &wrong_ca_key,
    );
    let pki = Pki {
        ca_pem: ca.pem(),
        server_cert_pem,
        server_key_pem,
        client_cert_pem,
        client_key_pem,
        other_client_cert_pem,
        other_client_key_pem,
        wrong_client_cert_pem,
        wrong_client_key_pem,
    };
    let client_fingerprint =
        vazi_protocol::crypto::hex(&vazi_protocol::crypto::sha256(&client_der));
    let other_fingerprint = vazi_protocol::crypto::hex(&vazi_protocol::crypto::sha256(&other_der));

    let primary_dir = temp_dir("tls-primary");
    let standby_dir = temp_dir("tls-standby");
    let impostor_dir = temp_dir("tls-impostor");
    let ca_path = write_pem(&primary_dir, "ca.pem", &pki.ca_pem);
    let server_cert = write_pem(&primary_dir, "server-cert.pem", &pki.server_cert_pem);
    let server_key = write_pem(&primary_dir, "server-key.pem", &pki.server_key_pem);

    // TLS-required primary without TLS configured refuses to start.
    let bad_dir = temp_dir("tls-bad");
    let bad = start(ServerConfig {
        replication_port: Some(0),
        replication_id: Some("primary1".to_string()),
        replication_tls_require: true,
        ..base_config(bad_dir.clone())
    });
    assert!(
        bad.is_err(),
        "plaintext replication with tls_require must refuse"
    );
    let _ = std::fs::remove_dir_all(&bad_dir);

    let primary = start(ServerConfig {
        replication_port: Some(0),
        replication_id: Some("primary1".to_string()),
        replication_tls_require: true,
        tls_cert: Some(server_cert),
        tls_key: Some(server_key),
        tls_client_ca: Some(ca_path.clone()),
        tls_require_client_cert: true,
        replication_sync_timeout_ms: 15000,
        ..base_config(primary_dir.clone())
    })
    .unwrap();
    // Admin HTTP is TLS too in this configuration; use the
    // handle API for setup and a TLS HTTP client would be needed
    // for queries — instead drive writes through a second
    // plaintext check: the VZP/HTTP listeners share the TLS
    // config, so use ServerHandle registration + direct DB
    // session for the seed write is not the client path. Use
    // HTTPS via rustls for admin/query.
    let https = |method: &str, path: &str, body: Option<&str>| -> (u16, Json) {
        https_request(primary.http_addr.unwrap(), &pki, method, path, body)
    };
    let (code, json) = https(
        "POST",
        "/v1/query",
        Some(
            &Json::obj(vec![(
                "sql",
                Json::str("CREATE TABLE t (id BIGINT PRIMARY KEY, label TEXT)"),
            )])
            .to_string_compact(),
        ),
    );
    assert_eq!(code, 200, "{}", json.to_string_compact());
    // Register standby1 pinned to its client certificate.
    let (code, json) = https(
        "POST",
        "/v1/admin/replication/standbys",
        Some(
            &Json::obj(vec![
                ("id", Json::str("standby1")),
                ("databases", Json::Array(vec![Json::str("primary_db")])),
                ("mode", Json::str("sync")),
                ("secret", Json::str("s3cret-tls-0123456789")),
                ("cert_fingerprint", Json::str(client_fingerprint.clone())),
            ])
            .to_string_compact(),
        ),
    );
    assert_eq!(code, 201, "{}", json.to_string_compact());
    // Register standby2 pinned to the *other* certificate; a node
    // presenting standby1's certificate as standby2 is rejected.
    let (code, _) = https(
        "POST",
        "/v1/admin/replication/standbys",
        Some(
            &Json::obj(vec![
                ("id", Json::str("standby2")),
                ("databases", Json::Array(vec![Json::str("primary_db")])),
                ("mode", Json::str("async")),
                ("secret", Json::str("s3cret-tls2-0123456789")),
                ("cert_fingerprint", Json::str(other_fingerprint)),
            ])
            .to_string_compact(),
        ),
    );
    assert_eq!(code, 201);

    let repl_addr = primary.replication_addr().unwrap();
    // Plaintext HELLO to the TLS replication port: no HELLO_OK.
    {
        let mut stream = TcpStream::connect(repl_addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let _ = stream.write_all(b"GET / HTTP/1.0\r\n\r\n");
        let mut buf = [0u8; 64];
        let read = stream.read(&mut buf).unwrap_or(0);
        assert!(
            read == 0 || buf[0] != 16,
            "plaintext connection received replication data"
        );
    }
    // Wrong-CA client certificate: rejected by the server. In
    // TLS 1.3 the client handshake can complete before the
    // server verifies the client certificate, so probe with
    // data: the connection must die without replication data.
    for client in [
        Some((
            pki.wrong_client_cert_pem.as_str(),
            pki.wrong_client_key_pem.as_str(),
        )),
        None,
    ] {
        match tls_client_connect(repl_addr, &pki.ca_pem, client) {
            Err(_) => {}
            Ok(mut tls) => {
                let _ = tls.write_all(&[0, 0, 0, 1, 1]);
                let mut buf = [0u8; 64];
                let read = tls.read(&mut buf).unwrap_or(0);
                assert_eq!(read, 0, "rejected mTLS connection received data");
            }
        }
    }

    // The real standby over mTLS + fingerprint pin + secret.
    let standby_ca = write_pem(&standby_dir, "ca.pem", &pki.ca_pem);
    let standby_cert = write_pem(&standby_dir, "client-cert.pem", &pki.client_cert_pem);
    let standby_key = write_pem(&standby_dir, "client-key.pem", &pki.client_key_pem);
    let standby_secret = secret_file(&standby_dir, "s3cret-tls-0123456789");
    let standby = start(ServerConfig {
        replication_port: Some(0),
        replication_id: Some("standby1".to_string()),
        replication_primary: Some(repl_addr.to_string()),
        replication_databases: vec!["primary_db".to_string()],
        replication_secret_file: Some(standby_secret),
        replication_tls_require: true,
        replication_tls_ca: Some(standby_ca),
        replication_tls_cert: Some(standby_cert),
        replication_tls_key: Some(standby_key),
        replication_sync_timeout_ms: 15000,
        ..base_config(standby_dir.clone())
    })
    .unwrap();
    wait_until("mTLS standby connected", Duration::from_secs(60), || {
        let json = primary.replication_status();
        json.get("standbys")
            .and_then(|s| s.as_array())
            .map(|standbys| {
                standbys.iter().any(|standby| {
                    standby.get("id").and_then(|v| v.as_str()) == Some("standby1")
                        && standby.get("connected").and_then(|v| v.as_bool()) == Some(true)
                        && standby.get("cert_fingerprint").and_then(|v| v.as_str())
                            == Some(client_fingerprint.as_str())
                })
            })
            .unwrap_or(false)
    });
    // Synchronous write over the encrypted channel.
    let (code, json) = https(
        "POST",
        "/v1/query",
        Some(
            &Json::obj(vec![(
                "sql",
                Json::str("INSERT INTO t VALUES (1, 'over-mtls')"),
            )])
            .to_string_compact(),
        ),
    );
    assert_eq!(code, 200, "{}", json.to_string_compact());
    let (_, json) = query(&standby, "SELECT label FROM t WHERE id = 1");
    assert!(rows_text(&json).contains("over-mtls"));

    // Impostor: standby2 identity + valid secret, but standby1's
    // certificate (fingerprint mismatch) — rejected, no data.
    let impostor_ca = write_pem(&impostor_dir, "ca.pem", &pki.ca_pem);
    let impostor_cert = write_pem(&impostor_dir, "client-cert.pem", &pki.client_cert_pem);
    let impostor_key = write_pem(&impostor_dir, "client-key.pem", &pki.client_key_pem);
    let impostor_secret = secret_file(&impostor_dir, "s3cret-tls2-0123456789");
    let impostor = start(ServerConfig {
        replication_id: Some("standby2".to_string()),
        replication_primary: Some(repl_addr.to_string()),
        replication_databases: vec!["primary_db".to_string()],
        replication_secret_file: Some(impostor_secret),
        replication_tls_require: true,
        replication_tls_ca: Some(impostor_ca),
        replication_tls_cert: Some(impostor_cert),
        replication_tls_key: Some(impostor_key),
        ..base_config(impostor_dir.clone())
    })
    .unwrap();
    wait_until("impostor rejected", Duration::from_secs(60), || {
        impostor
            .replication_status()
            .get("last_error")
            .and_then(|v| v.as_str())
            .map(|error| error.contains("fingerprint"))
            .unwrap_or(false)
    });
    let (code, json) = query(&impostor, "SELECT label FROM t");
    assert!(
        code != 200 || !rows_text(&json).contains("over-mtls"),
        "fingerprint-mismatched standby received data"
    );

    impostor.shutdown();
    standby.shutdown();
    primary.shutdown();
    let _ = std::fs::remove_dir_all(&primary_dir);
    let _ = std::fs::remove_dir_all(&standby_dir);
    let _ = std::fs::remove_dir_all(&impostor_dir);
}

fn pem_certs(pem: &str) -> Vec<rustls::pki_types::CertificateDer<'static>> {
    let mut out = Vec::new();
    let mut rest = pem;
    while let Some(start) = rest.find("-----BEGIN CERTIFICATE-----") {
        let after = &rest[start + "-----BEGIN CERTIFICATE-----".len()..];
        let stop = after.find("-----END CERTIFICATE-----").unwrap();
        let b64: String = after[..stop]
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        out.push(rustls::pki_types::CertificateDer::from(base64_decode(&b64)));
        rest = &after[stop..];
    }
    out
}

fn base64_decode(text: &str) -> Vec<u8> {
    fn val(b: u8) -> u32 {
        match b {
            b'A'..=b'Z' => (b - b'A') as u32,
            b'a'..=b'z' => (b - b'a' + 26) as u32,
            b'0'..=b'9' => (b - b'0' + 52) as u32,
            b'+' => 62,
            b'/' => 63,
            _ => 0,
        }
    }
    let clean: Vec<u8> = text.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    let mut out = Vec::new();
    for chunk in clean.chunks(4) {
        let pad = chunk.iter().filter(|&&b| b == b'=').count();
        let mut n: u32 = 0;
        for &b in chunk {
            n = (n << 6) | if b == b'=' { 0 } else { val(b) };
        }
        out.push((n >> 16) as u8);
        if pad < 2 {
            out.push((n >> 8) as u8);
        }
        if pad < 1 {
            out.push(n as u8);
        }
    }
    out
}

fn pem_key(pem: &str) -> rustls::pki_types::PrivateKeyDer<'static> {
    let start = pem.find("-----BEGIN PRIVATE KEY-----").unwrap();
    let after = &pem[start + "-----BEGIN PRIVATE KEY-----".len()..];
    let stop = after.find("-----END PRIVATE KEY-----").unwrap();
    let b64: String = after[..stop]
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    rustls::pki_types::PrivateKeyDer::try_from(base64_decode(&b64)).unwrap()
}

fn tls_client_connect(
    addr: SocketAddr,
    ca_pem: &str,
    client: Option<(&str, &str)>,
) -> std::io::Result<rustls::StreamOwned<rustls::ClientConnection, TcpStream>> {
    let mut roots = rustls::RootCertStore::empty();
    for cert in pem_certs(ca_pem) {
        roots.add(cert).unwrap();
    }
    #[allow(deprecated)]
    let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots);
    let config = match client {
        Some((cert_pem, key_pem)) => builder
            .with_client_auth_cert(pem_certs(cert_pem), pem_key(key_pem))
            .unwrap(),
        None => builder.with_no_client_auth(),
    };
    let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let conn = rustls::ClientConnection::new(std::sync::Arc::new(config), server_name).unwrap();
    let socket = TcpStream::connect(addr)?;
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut tls = rustls::StreamOwned::new(conn, socket);
    tls.conn.complete_io(&mut tls.sock)?;
    Ok(tls)
}

fn https_request(
    addr: SocketAddr,
    pki: &Pki,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> (u16, Json) {
    let mut tls = tls_client_connect(
        addr,
        &pki.ca_pem,
        Some((&pki.client_cert_pem, &pki.client_key_pem)),
    )
    .unwrap();
    let body = body.unwrap_or("");
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nAuthorization: {}\r\n\r\n{body}",
        body.len(),
        admin_auth()
    );
    tls.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    tls.read_to_string(&mut raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").expect("https response");
    let status: u16 = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, parse(body).unwrap_or_else(|_| Json::str(body)))
}
