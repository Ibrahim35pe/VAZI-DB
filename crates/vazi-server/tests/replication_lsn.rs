//! Phase 3 WP-5 replication LSN tests: LSN status/lag, safe log
//! pruning (retention + margin + registered-standby bounds, no
//! data loss, restart on the pruned format), reconnect/resume
//! from the applied LSN, explicit snapshot resync after pruning
//! past a standby, non-blocking snapshot transmission, and
//! timeline/promotion safety (lagging and divergent promotion
//! refused, safe promotion records its timeline fork, unreachable
//! old primary warns about split-brain). Loopback servers with
//! real TCP only — not multi-host proof.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use vazi_server::json::{parse, Json};
use vazi_server::{start, ServerConfig, ServerHandle};

static COUNTER: AtomicU64 = AtomicU64::new(0);
/// Tests are serialized: pruning bounds are env-configured at
/// runtime construction, and several tests assert on timing/lag.
static SERIAL: Mutex<()> = Mutex::new(());
const ADMIN_PW: &str = "replication-lsn-admin-password";

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "vazi-replication-lsn-test-{}-{tag}-{n}",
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
        replication_sync_timeout_ms: 1500,
        ..base_config(dir)
    })
    .unwrap()
}

fn start_standby(dir: PathBuf, id: &str, primary_addr: SocketAddr, secret: &str) -> ServerHandle {
    let secret_path = secret_file(&dir, secret);
    start(ServerConfig {
        replication_port: Some(0),
        replication_id: Some(id.to_string()),
        replication_primary: Some(primary_addr.to_string()),
        replication_databases: vec!["primary_db".to_string()],
        replication_secret_file: Some(secret_path),
        replication_sync_timeout_ms: 1500,
        ..base_config(dir)
    })
    .unwrap()
}

/// Set pruning env bounds for the servers started next; call
/// `clear_prune_env` once they are up (bounds are captured at
/// runtime construction).
fn set_prune_env(retention: u64, margin: u64) {
    std::env::set_var(
        "VAZI_REPLICATION_LOG_RETENTION_ENTRIES",
        retention.to_string(),
    );
    std::env::set_var(
        "VAZI_REPLICATION_LOG_PRUNE_MARGIN_ENTRIES",
        margin.to_string(),
    );
}

fn clear_prune_env() {
    std::env::remove_var("VAZI_REPLICATION_LOG_RETENTION_ENTRIES");
    std::env::remove_var("VAZI_REPLICATION_LOG_PRUNE_MARGIN_ENTRIES");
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

fn http(addr: SocketAddr, method: &str, path: &str, body: Option<&str>) -> (u16, Json) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let body = body.unwrap_or("");
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\
         Authorization: {}\r\n\r\n{body}",
        body.len(),
        admin_auth()
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").expect("http response");
    let status: u16 = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, parse(body).unwrap_or_else(|_| Json::str(body)))
}

fn query(handle: &ServerHandle, sql: &str) -> (u16, Json) {
    let body = Json::obj(vec![("sql", Json::str(sql))]).to_string_compact();
    http(handle.http_addr.unwrap(), "POST", "/v1/query", Some(&body))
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
        Some(&body.to_string_compact()),
    )
}

fn register(primary: &ServerHandle, id: &str, mode: &str, secret: &str) {
    let (code, json) = admin_post(
        primary,
        "/v1/admin/replication/standbys",
        Json::obj(vec![
            ("id", Json::str(id)),
            ("databases", Json::Array(vec![Json::str("primary_db")])),
            ("mode", Json::str(mode)),
            ("secret", Json::str(secret)),
        ]),
    );
    assert_eq!(code, 201, "register {id}: {}", json.to_string_compact());
}

fn status(handle: &ServerHandle) -> Json {
    let (code, json) = http(
        handle.http_addr.unwrap(),
        "GET",
        "/v1/admin/replication/status",
        None,
    );
    assert_eq!(code, 200, "status failed: {}", json.to_string_compact());
    json
}

fn db_status(handle: &ServerHandle) -> Json {
    status(handle)
        .get("databases")
        .and_then(|dbs| dbs.as_array())
        .and_then(|dbs| {
            dbs.iter()
                .find(|db| db.get("name").and_then(|n| n.as_str()) == Some("primary_db"))
                .cloned()
        })
        .expect("primary_db in replication status")
}

fn field(json: &Json, name: &str) -> u64 {
    json.get(name)
        .and_then(|v| v.as_u64())
        .unwrap_or_else(|| panic!("field {name} missing in {}", json.to_string_compact()))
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

fn wait_applied(handle: &ServerHandle, lsn: u64) {
    wait_until(
        &format!("applied_lsn >= {lsn}"),
        Duration::from_secs(60),
        || field(&db_status(handle), "applied_lsn") >= lsn,
    );
}

fn wait_connected(primary: &ServerHandle, standby_id: &str) {
    wait_until(
        &format!("standby {standby_id} connected"),
        Duration::from_secs(60),
        || {
            status(primary)
                .get("standbys")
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
    wait_rows_timeout(handle, sql, needle, Duration::from_secs(60));
}

fn wait_rows_timeout(handle: &ServerHandle, sql: &str, needle: &str, timeout: Duration) {
    wait_until(
        &format!("rows containing {needle:?} for {sql:?}"),
        timeout,
        || {
            let (code, json) = query(handle, sql);
            code == 200 && rows_text(&json).contains(needle)
        },
    );
}

fn standby_lag(primary: &ServerHandle, standby_id: &str) -> u64 {
    status(primary)
        .get("standbys")
        .and_then(|s| s.as_array())
        .and_then(|standbys| {
            standbys
                .iter()
                .find(|s| s.get("id").and_then(|v| v.as_str()) == Some(standby_id))
        })
        .and_then(|s| {
            s.get("per_database")
                .and_then(|d| d.as_array())
                .map(|d| d.to_vec())
        })
        .and_then(|dbs| dbs.first().cloned())
        .map(|db| field(&db, "lag_lsn"))
        .unwrap_or(u64::MAX)
}

/// (first_seq, entry_count) parsed from the on-disk log file
/// framing: u32 BE length + payload(epoch u64, seq u64, ...).
fn log_file_shape(dir: &Path) -> (u64, usize) {
    let data = std::fs::read(dir.join("replication/log-primary_db.bin")).unwrap();
    let mut pos = 0usize;
    let mut first = 0u64;
    let mut count = 0usize;
    while pos + 4 <= data.len() {
        let len = u32::from_be_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
        let seq = u64::from_be_bytes(data[pos + 4 + 8..pos + 4 + 16].try_into().unwrap());
        if count == 0 {
            first = seq;
        }
        count += 1;
        pos += 4 + len;
    }
    (first, count)
}

#[test]
fn lsn_status_and_lag_tracking_loopback() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    clear_prune_env();
    let primary_dir = temp_dir("lag-primary");
    let standby_dir = temp_dir("lag-standby");
    let primary = start_primary(primary_dir.clone(), "primary1");
    query_ok(
        &primary,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, label TEXT)",
    );
    register(&primary, "standby1", "async", "s3cret-lag-0123456789abcdef");
    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        primary.replication_addr().unwrap(),
        "s3cret-lag-0123456789abcdef",
    );
    wait_connected(&primary, "standby1");
    query_ok(&primary, "INSERT INTO t VALUES (1, 'one')");
    query_ok(&primary, "INSERT INTO t VALUES (2, 'two')");
    // CREATE + 2 inserts = LSN 3 on both nodes.
    wait_applied(&standby, 3);
    let primary_db = db_status(&primary);
    assert_eq!(field(&primary_db, "primary_lsn"), 3);
    assert_eq!(field(&primary_db, "applied_lsn"), 3);
    assert_eq!(field(&primary_db, "lag_lsn"), 0);
    // Existing seq fields are unchanged aliases of the LSN.
    assert_eq!(field(&primary_db, "primary_seq"), 3);
    let standby_status = status(&standby);
    assert_eq!(
        standby_status
            .get("timeline")
            .and_then(|t| t.get("epoch"))
            .and_then(|v| v.as_u64()),
        Some(1)
    );
    wait_until("standby lag 0 on primary", Duration::from_secs(30), || {
        standby_lag(&primary, "standby1") == 0
    });

    // Pause apply: lag becomes visible in LSN terms on the primary.
    let (code, _) = admin_post(&standby, "/v1/admin/replication/pause", Json::obj(vec![]));
    assert_eq!(code, 200);
    for id in 3..=5 {
        query_ok(
            &primary,
            &format!("INSERT INTO t VALUES ({id}, 'row-{id}')"),
        );
    }
    wait_until("lag_lsn == 3 while paused", Duration::from_secs(30), || {
        standby_lag(&primary, "standby1") == 3
    });
    assert_eq!(field(&db_status(&primary), "primary_lsn"), 6);

    let (code, _) = admin_post(&standby, "/v1/admin/replication/resume", Json::obj(vec![]));
    assert_eq!(code, 200);
    wait_applied(&standby, 6);
    wait_until("lag back to 0", Duration::from_secs(30), || {
        standby_lag(&primary, "standby1") == 0
    });
    wait_rows(&standby, "SELECT label FROM t WHERE id = 5", "row-5");

    standby.shutdown();
    primary.shutdown();
    let _ = std::fs::remove_dir_all(&primary_dir);
    let _ = std::fs::remove_dir_all(&standby_dir);
}

#[test]
fn log_pruning_retention_bound_no_loss_and_restart_loopback() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    set_prune_env(4, 0);
    let primary_dir = temp_dir("prune-primary");
    let standby_dir = temp_dir("prune-standby");
    let primary = start_primary(primary_dir.clone(), "primary1");
    query_ok(
        &primary,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, label TEXT)",
    );
    register(
        &primary,
        "standby1",
        "async",
        "s3cret-prune-0123456789abcdef",
    );
    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        primary.replication_addr().unwrap(),
        "s3cret-prune-0123456789abcdef",
    );
    clear_prune_env();
    wait_connected(&primary, "standby1");
    for id in 1..=12 {
        query_ok(
            &primary,
            &format!("INSERT INTO t VALUES ({id}, 'row-{id}')"),
        );
    }
    // LSN 13 everywhere; retention keeps 4 entries, so the base
    // must advance to 9 and never above the acked LSN.
    wait_applied(&standby, 13);
    wait_until("primary base_lsn == 9", Duration::from_secs(30), || {
        field(&db_status(&primary), "base_lsn") == 9
    });
    let primary_db = db_status(&primary);
    assert_eq!(field(&primary_db, "log_entries_retained"), 4);
    assert_eq!(field(&primary_db, "applied_lsn"), 13);
    assert_eq!(log_file_shape(&primary_dir), (10, 4));
    let base_text =
        std::fs::read_to_string(primary_dir.join("replication/base-primary_db.txt")).unwrap();
    assert!(base_text.contains("base_seq=9"), "{base_text}");
    // No data loss on either node, pruning is audited.
    wait_rows(&standby, "SELECT label FROM t WHERE id = 1", "row-1");
    wait_rows(&primary, "SELECT label FROM t WHERE id = 12", "row-12");
    let audit = std::fs::read_to_string(primary_dir.join("audit.log")).unwrap();
    assert!(audit.contains("log_pruned"), "{audit}");

    // LSN numbering continues across the pruned base.
    query_ok(&primary, "INSERT INTO t VALUES (13, 'row-13')");
    wait_applied(&standby, 14);
    wait_until("primary base_lsn == 10", Duration::from_secs(30), || {
        field(&db_status(&primary), "base_lsn") == 10
    });

    // Restart both nodes on the pruned on-disk format: the log
    // loads, the watermark/LSN survive, replication resumes.
    standby.shutdown();
    primary.shutdown();
    set_prune_env(4, 0);
    let primary = start_primary(primary_dir.clone(), "primary1");
    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        primary.replication_addr().unwrap(),
        "s3cret-prune-0123456789abcdef",
    );
    clear_prune_env();
    assert_eq!(field(&db_status(&primary), "base_lsn"), 10);
    assert_eq!(field(&db_status(&primary), "applied_lsn"), 14);
    // The standby's persisted follow address points at the old
    // primary listener; repoint it at the restarted primary.
    let (code, json) = admin_post(
        &standby,
        "/v1/admin/replication/rejoin",
        Json::obj(vec![
            (
                "primary",
                Json::str(primary.replication_addr().unwrap().to_string()),
            ),
            ("databases", Json::Array(vec![Json::str("primary_db")])),
        ]),
    );
    assert_eq!(code, 200, "{}", json.to_string_compact());
    wait_connected(&primary, "standby1");
    query_ok(&primary, "INSERT INTO t VALUES (14, 'after-restart')");
    wait_rows(
        &standby,
        "SELECT label FROM t WHERE id = 14",
        "after-restart",
    );
    wait_applied(&standby, 15);

    standby.shutdown();
    primary.shutdown();
    let _ = std::fs::remove_dir_all(&primary_dir);
    let _ = std::fs::remove_dir_all(&standby_dir);
}

#[test]
fn log_pruning_margin_and_registered_standby_bound_loopback() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Retention 2 alone would prune to committed-2; the margin of
    // 5 below the acked LSN must bind first.
    set_prune_env(2, 5);
    let primary_dir = temp_dir("margin-primary");
    let standby_dir = temp_dir("margin-standby");
    let primary = start_primary(primary_dir.clone(), "primary1");
    query_ok(
        &primary,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, label TEXT)",
    );
    register(
        &primary,
        "standby1",
        "async",
        "s3cret-margin-0123456789abcdef",
    );
    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        primary.replication_addr().unwrap(),
        "s3cret-margin-0123456789abcdef",
    );
    clear_prune_env();
    wait_connected(&primary, "standby1");
    for id in 1..=12 {
        query_ok(
            &primary,
            &format!("INSERT INTO t VALUES ({id}, 'row-{id}')"),
        );
    }
    wait_applied(&standby, 13);
    // acked 13 - margin 5 = 8 (retention bound would be 11).
    wait_until("primary base_lsn == 8", Duration::from_secs(30), || {
        field(&db_status(&primary), "base_lsn") == 8
    });

    // A registered standby that stops acking bounds pruning: new
    // commits must not prune past its last confirmed LSN - margin.
    let (code, _) = admin_post(&standby, "/v1/admin/replication/pause", Json::obj(vec![]));
    assert_eq!(code, 200);
    for id in 13..=16 {
        query_ok(
            &primary,
            &format!("INSERT INTO t VALUES ({id}, 'row-{id}')"),
        );
    }
    std::thread::sleep(Duration::from_millis(600));
    assert_eq!(field(&db_status(&primary), "primary_lsn"), 17);
    assert_eq!(
        field(&db_status(&primary), "base_lsn"),
        8,
        "pruning must not pass the registered standby's ack bound"
    );

    let (code, _) = admin_post(&standby, "/v1/admin/replication/resume", Json::obj(vec![]));
    assert_eq!(code, 200);
    wait_applied(&standby, 17);
    // acked 17 - margin 5 = 12.
    wait_until("primary base_lsn == 12", Duration::from_secs(30), || {
        field(&db_status(&primary), "base_lsn") == 12
    });
    wait_rows(&standby, "SELECT label FROM t WHERE id = 16", "row-16");

    standby.shutdown();
    primary.shutdown();
    let _ = std::fs::remove_dir_all(&primary_dir);
    let _ = std::fs::remove_dir_all(&standby_dir);
}

#[test]
fn reconnect_resume_from_applied_lsn_loopback() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    clear_prune_env();
    let primary_dir = temp_dir("resume-primary");
    let standby_dir = temp_dir("resume-standby");
    let primary = start_primary(primary_dir.clone(), "primary1");
    query_ok(
        &primary,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, label TEXT)",
    );
    register(
        &primary,
        "standby1",
        "async",
        "s3cret-resume-0123456789abcdef",
    );
    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        primary.replication_addr().unwrap(),
        "s3cret-resume-0123456789abcdef",
    );
    wait_connected(&primary, "standby1");
    for id in 1..=4 {
        query_ok(
            &primary,
            &format!("INSERT INTO t VALUES ({id}, 'row-{id}')"),
        );
    }
    wait_applied(&standby, 5);
    standby.shutdown();

    // Writes while the standby is down (async: primary proceeds).
    for id in 5..=9 {
        query_ok(
            &primary,
            &format!("INSERT INTO t VALUES ({id}, 'row-{id}')"),
        );
    }
    // Restart on the same data directory: resume streams only the
    // missing entries from the applied LSN, no new snapshot.
    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        primary.replication_addr().unwrap(),
        "s3cret-resume-0123456789abcdef",
    );
    wait_connected(&primary, "standby1");
    wait_applied(&standby, 10);
    wait_rows(&standby, "SELECT label FROM t WHERE id = 9", "row-9");
    let audit = std::fs::read_to_string(standby_dir.join("audit.log")).unwrap();
    assert_eq!(
        audit.matches("snapshot_installed").count(),
        1,
        "resume must not re-snapshot: {audit}"
    );

    standby.shutdown();
    primary.shutdown();
    let _ = std::fs::remove_dir_all(&primary_dir);
    let _ = std::fs::remove_dir_all(&standby_dir);
}

#[test]
fn pruned_beyond_standby_forces_explicit_snapshot_resync_loopback() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    set_prune_env(2, 0);
    let primary_dir = temp_dir("resync-primary");
    let standby_dir = temp_dir("resync-standby");
    let primary = start_primary(primary_dir.clone(), "primary1");
    query_ok(
        &primary,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, label TEXT)",
    );
    register(
        &primary,
        "standby1",
        "async",
        "s3cret-resync-0123456789abcdef",
    );
    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        primary.replication_addr().unwrap(),
        "s3cret-resync-0123456789abcdef",
    );
    clear_prune_env();
    wait_connected(&primary, "standby1");
    query_ok(&primary, "INSERT INTO t VALUES (1, 'before-down')");
    wait_applied(&standby, 2);
    standby.shutdown();

    // Operator unregisters the dead standby; pruning may now move
    // past its last ack.
    let (code, json) = http(
        primary.http_addr.unwrap(),
        "DELETE",
        "/v1/admin/replication/standbys/standby1",
        None,
    );
    assert_eq!(code, 200, "{}", json.to_string_compact());
    for id in 2..=11 {
        query_ok(
            &primary,
            &format!("INSERT INTO t VALUES ({id}, 'row-{id}')"),
        );
    }
    wait_until("base pruned past standby", Duration::from_secs(30), || {
        field(&db_status(&primary), "base_lsn") > 2
    });

    // The standby returns behind the pruned base. It must not be
    // silently merged: the snapshot install is refused until the
    // operator explicitly rejoins with resync=true.
    register(
        &primary,
        "standby1",
        "async",
        "s3cret-resync-0123456789abcdef",
    );
    set_prune_env(2, 0);
    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        primary.replication_addr().unwrap(),
        "s3cret-resync-0123456789abcdef",
    );
    clear_prune_env();
    wait_until(
        "standby reports snapshot refusal",
        Duration::from_secs(60),
        || {
            status(&standby)
                .get("last_error")
                .and_then(|v| v.as_str())
                .map(|e| e.contains("not empty") || e.contains("resync"))
                .unwrap_or(false)
        },
    );
    let (_, json) = query(&standby, "SELECT label FROM t WHERE id = 11");
    assert!(
        !rows_text(&json).contains("row-11"),
        "standby must not silently catch up: {}",
        json.to_string_compact()
    );

    let (code, json) = admin_post(
        &standby,
        "/v1/admin/replication/rejoin",
        Json::obj(vec![
            (
                "primary",
                Json::str(primary.replication_addr().unwrap().to_string()),
            ),
            ("databases", Json::Array(vec![Json::str("primary_db")])),
            ("resync", Json::Bool(true)),
        ]),
    );
    assert_eq!(code, 200, "{}", json.to_string_compact());
    wait_rows(&standby, "SELECT label FROM t WHERE id = 11", "row-11");
    wait_applied(&standby, 12);
    let audit = std::fs::read_to_string(standby_dir.join("audit.log")).unwrap();
    assert!(
        audit.matches("snapshot_installed").count() >= 2,
        "explicit resync must install a snapshot: {audit}"
    );

    standby.shutdown();
    primary.shutdown();
    let _ = std::fs::remove_dir_all(&primary_dir);
    let _ = std::fs::remove_dir_all(&standby_dir);
}

#[test]
fn snapshot_send_does_not_block_writes_loopback() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    clear_prune_env();
    let primary_dir = temp_dir("snap-primary");
    let standby_dir = temp_dir("snap-standby");
    let primary = start_primary(primary_dir.clone(), "primary1");
    query_ok(
        &primary,
        "CREATE TABLE big (id BIGINT PRIMARY KEY, payload TEXT)",
    );
    // Pre-existing bulk data (direct engine session, as data that
    // predates replication): ~32 MiB logical dump.
    {
        let mut session = primary.db.session();
        session.execute("BEGIN", &[]).unwrap();
        for id in 1..=4000 {
            session
                .execute(
                    &format!("INSERT INTO big VALUES ({id}, repeat('x', 8192))"),
                    &[],
                )
                .unwrap();
        }
        session.execute("COMMIT", &[]).unwrap();
        session.disconnect();
    }
    register(
        &primary,
        "rawstandby",
        "async",
        "s3cret-raw-0123456789abcdef",
    );

    // Raw standby that stops reading after SNAPSHOT_BEGIN: the
    // primary's snapshot send blocks on socket buffers.
    let mut raw = TcpStream::connect(primary.replication_addr().unwrap()).unwrap();
    raw.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    fn text(buf: &mut Vec<u8>, value: &str) {
        buf.extend_from_slice(&(value.len() as u32).to_be_bytes());
        buf.extend_from_slice(value.as_bytes());
    }
    let mut payload = vec![1u8]; // HELLO
    text(&mut payload, "rawstandby");
    text(&mut payload, "s3cret-raw-0123456789abcdef");
    payload.push(0);
    payload.extend_from_slice(&1u32.to_be_bytes());
    text(&mut payload, "primary_db");
    payload.extend_from_slice(&0u64.to_be_bytes());
    text(&mut payload, &"0".repeat(64));
    payload.push(0);
    raw.write_all(&(payload.len() as u32).to_be_bytes())
        .unwrap();
    raw.write_all(&payload).unwrap();
    let read_frame = |stream: &mut TcpStream| -> Vec<u8> {
        let mut header = [0u8; 4];
        stream.read_exact(&mut header).unwrap();
        let len = u32::from_be_bytes(header) as usize;
        let mut frame = vec![0u8; len];
        stream.read_exact(&mut frame).unwrap();
        frame
    };
    let hello_ok = read_frame(&mut raw);
    assert_eq!(hello_ok[0], 16, "expected HELLO_OK");
    let snapshot_begin = read_frame(&mut raw);
    assert_eq!(snapshot_begin[0], 18, "expected SNAPSHOT_BEGIN");
    // Let the primary fill the socket buffers and block in send.
    std::thread::sleep(Duration::from_millis(700));

    // A client write must complete while the snapshot is still
    // being transmitted (write lock released after capture).
    let started = Instant::now();
    query_ok(
        &primary,
        "INSERT INTO big VALUES (999999, 'during-snapshot')",
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "write blocked {:?} behind snapshot transmission",
        started.elapsed()
    );
    drop(raw);

    // A real standby now snapshot-syncs and sees the row written
    // during the earlier snapshot transmission.
    wait_until("raw standby disconnected", Duration::from_secs(60), || {
        status(&primary)
            .get("standbys")
            .and_then(|s| s.as_array())
            .map(|standbys| {
                standbys
                    .iter()
                    .all(|s| s.get("connected").and_then(|v| v.as_bool()) == Some(false))
            })
            .unwrap_or(false)
    });
    let standby = start_standby(
        standby_dir.clone(),
        "rawstandby",
        primary.replication_addr().unwrap(),
        "s3cret-raw-0123456789abcdef",
    );
    // Snapshot install of the ~32 MiB dump takes tens of seconds
    // on a loaded runner (measured ~41s locally); the 30s default
    // wait_rows deadline flakes here (CI #91). Assertions unchanged.
    wait_rows_timeout(
        &standby,
        "SELECT payload FROM big WHERE id = 999999",
        "during-snapshot",
        Duration::from_secs(120),
    );
    // And streaming continues after the snapshot LSN.
    query_ok(
        &primary,
        "INSERT INTO big VALUES (1000000, 'after-snapshot')",
    );
    wait_rows(
        &standby,
        "SELECT payload FROM big WHERE id = 1000000",
        "after-snapshot",
    );

    standby.shutdown();
    primary.shutdown();
    let _ = std::fs::remove_dir_all(&primary_dir);
    let _ = std::fs::remove_dir_all(&standby_dir);
}

#[test]
fn promotion_rejected_when_lagging_then_safe_promotion_loopback() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    clear_prune_env();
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
        "async",
        "s3cret-promo-0123456789abcdef",
    );
    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        primary.replication_addr().unwrap(),
        "s3cret-promo-0123456789abcdef",
    );
    wait_connected(&primary, "standby1");
    query_ok(&primary, "INSERT INTO t VALUES (1, 'caught-up')");
    wait_applied(&standby, 2);

    // Standby falls behind; promotion must be refused with the
    // concrete lag, and the standby must stay a standby.
    let (code, _) = admin_post(&standby, "/v1/admin/replication/pause", Json::obj(vec![]));
    assert_eq!(code, 200);
    for id in 2..=4 {
        query_ok(
            &primary,
            &format!("INSERT INTO t VALUES ({id}, 'row-{id}')"),
        );
    }
    let (code, json) = admin_post(
        &standby,
        "/v1/admin/replication/promote",
        Json::obj(vec![("port", Json::u64(0))]),
    );
    assert_ne!(code, 200, "lagging promotion must be refused");
    assert!(
        json.to_string_compact().contains("behind the old primary"),
        "{}",
        json.to_string_compact()
    );
    assert_eq!(
        status(&standby).get("role").and_then(|v| v.as_str()),
        Some("standby")
    );

    // Catch up, then promotion is safe: probe ok, timeline fork
    // recorded, old primary fenced.
    let (code, _) = admin_post(&standby, "/v1/admin/replication/resume", Json::obj(vec![]));
    assert_eq!(code, 200);
    wait_applied(&standby, 5);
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
        Some("fenced")
    );
    let check = json.get("promotion_check").expect("promotion_check");
    assert_eq!(
        check.get("probe").and_then(|v| v.as_str()),
        Some("status_ok")
    );
    assert_eq!(
        check.get("old_primary_reachable").and_then(|v| v.as_bool()),
        Some(true)
    );
    let timeline = json.get("timeline").expect("timeline");
    assert_eq!(timeline.get("epoch").and_then(|v| v.as_u64()), Some(2));
    assert_eq!(
        timeline.get("parent_epoch").and_then(|v| v.as_u64()),
        Some(1)
    );
    let forks = timeline
        .get("forks")
        .and_then(|f| f.as_array())
        .expect("timeline forks");
    assert_eq!(forks.len(), 1);
    assert_eq!(field(&forks[0], "fork_lsn"), 5);

    wait_until("old primary fenced", Duration::from_secs(30), || {
        status(&primary).get("role").and_then(|v| v.as_str()) == Some("fenced")
    });
    let (code, _) = query(&primary, "INSERT INTO t VALUES (9, 'old-primary')");
    assert_ne!(code, 200, "fenced primary must reject writes");
    query_ok(&standby, "INSERT INTO t VALUES (5, 'new-primary')");
    let audit = std::fs::read_to_string(standby_dir.join("audit.log")).unwrap();
    assert!(audit.contains("promote"), "{audit}");
    assert!(audit.contains("rejected"), "{audit}");

    primary.shutdown();
    standby.shutdown();
    let _ = std::fs::remove_dir_all(&primary_dir);
    let _ = std::fs::remove_dir_all(&standby_dir);
}

#[test]
fn divergent_promotion_and_rejoin_rejected_until_resync_loopback() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    clear_prune_env();
    let primary_dir = temp_dir("div-primary");
    let standby_dir = temp_dir("div-standby");
    let primary = start_primary(primary_dir.clone(), "primary1");
    query_ok(
        &primary,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, label TEXT)",
    );
    register(&primary, "standby1", "async", "s3cret-div-0123456789abcdef");
    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        primary.replication_addr().unwrap(),
        "s3cret-div-0123456789abcdef",
    );
    wait_connected(&primary, "standby1");
    for id in 1..=4 {
        query_ok(
            &primary,
            &format!("INSERT INTO t VALUES ({id}, 'row-{id}')"),
        );
    }
    wait_applied(&standby, 5);
    standby.shutdown();
    // Old primary commits LSN 6 the standby never sees, then dies.
    query_ok(&primary, "INSERT INTO t VALUES (5, 'a-only')");
    primary.shutdown();

    // Standby promotes with the old primary unreachable: allowed
    // (no known lag) but the split-brain risk is stated plainly.
    let standby = start_standby(
        standby_dir.clone(),
        "standby1",
        "127.0.0.1:1".parse().unwrap(),
        "s3cret-div-0123456789abcdef",
    );
    // Point it at a dead address via persisted state is not
    // possible here; the persisted follow_addr (old primary) is
    // what promotion probes, and it is unreachable either way.
    let (code, json) = admin_post(
        &standby,
        "/v1/admin/replication/promote",
        Json::obj(vec![("port", Json::u64(0))]),
    );
    assert_eq!(code, 200, "{}", json.to_string_compact());
    let check = json.get("promotion_check").expect("promotion_check");
    assert_eq!(
        check.get("probe").and_then(|v| v.as_str()),
        Some("unreachable")
    );
    assert!(
        check
            .get("warning")
            .and_then(|v| v.as_str())
            .map(|w| w.contains("split-brain"))
            .unwrap_or(false),
        "{}",
        json.to_string_compact()
    );
    // New primary writes its own LSN 6: histories have diverged.
    query_ok(&standby, "INSERT INTO t VALUES (6, 'b-only')");

    // Old primary returns and tries to rejoin without resync:
    // hash-chain divergence at LSN 6 must be rejected, not merged.
    let primary = start_primary(primary_dir.clone(), "primary1");
    register(&standby, "primary1", "async", "primary1-own-secret");
    let (code, json) = admin_post(
        &primary,
        "/v1/admin/replication/rejoin",
        Json::obj(vec![
            (
                "primary",
                Json::str(standby.replication_addr().unwrap().to_string()),
            ),
            ("databases", Json::Array(vec![Json::str("primary_db")])),
        ]),
    );
    assert_eq!(code, 200, "{}", json.to_string_compact());
    wait_until(
        "divergence reported on rejoin",
        Duration::from_secs(60),
        || {
            status(&primary)
                .get("last_error")
                .and_then(|v| v.as_str())
                .map(|e| e.contains("diverges"))
                .unwrap_or(false)
        },
    );
    // No silent merge on either side.
    let (_, json) = query(&primary, "SELECT label FROM t WHERE id = 5");
    assert!(rows_text(&json).contains("a-only"));
    let (_, json) = query(&standby, "SELECT label FROM t WHERE id = 6");
    assert!(rows_text(&json).contains("b-only"));

    // Promoting the divergent node over the reachable new primary
    // is refused too.
    let (code, json) = admin_post(
        &primary,
        "/v1/admin/replication/promote",
        Json::obj(vec![("port", Json::u64(0))]),
    );
    assert_ne!(code, 200, "divergent promotion must be refused");
    assert!(
        json.to_string_compact().contains("diverges"),
        "{}",
        json.to_string_compact()
    );

    // Explicit resync is the way back: snapshot replaces history.
    let (code, json) = admin_post(
        &primary,
        "/v1/admin/replication/rejoin",
        Json::obj(vec![
            (
                "primary",
                Json::str(standby.replication_addr().unwrap().to_string()),
            ),
            ("databases", Json::Array(vec![Json::str("primary_db")])),
            ("resync", Json::Bool(true)),
        ]),
    );
    assert_eq!(code, 200, "{}", json.to_string_compact());
    wait_rows(&primary, "SELECT label FROM t WHERE id = 6", "b-only");
    let (_, json) = query(&primary, "SELECT label FROM t WHERE id = 5");
    assert!(
        !rows_text(&json).contains("a-only"),
        "resync must replace divergent history: {}",
        json.to_string_compact()
    );

    primary.shutdown();
    standby.shutdown();
    let _ = std::fs::remove_dir_all(&primary_dir);
    let _ = std::fs::remove_dir_all(&standby_dir);
}
