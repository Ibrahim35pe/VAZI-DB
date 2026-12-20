//! Phase 13 integration tests: backup/restore/verify/list, WAL archive +
//! PITR to a target LSN, logical/schema export replay, corruption
//! detection, persisted audit log, and a real kill -9 crash test against
//! a spawned server (committed-prefix consistency).

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

fn vazi_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_vazi"))
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "vazi-phase13-it-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn run(args: &[&str]) -> (bool, String) {
    let output = Command::new(vazi_bin()).args(args).output().unwrap();
    (
        output.status.success(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ),
    )
}

fn sql(dir: &Path, statement: &str) -> String {
    let (ok, out) = run(&["sql", &dir.display().to_string(), statement]);
    assert!(ok, "sql {statement:?} failed: {out}");
    out
}

fn seed(dir: &Path) {
    sql(
        dir,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT, price MONEY(USD))",
    );
    sql(dir, "INSERT INTO t VALUES (1,'a',10.50),(2,'b',2.25)");
}

#[test]
fn backup_verify_restore_and_export_replay() {
    let root = temp_dir("backup");
    let db = root.join("db");
    seed(&db);
    let backup = root.join("backups").join("b1");
    let (ok, out) = run(&[
        "backup",
        "create",
        &db.display().to_string(),
        &backup.display().to_string(),
    ]);
    assert!(ok, "{out}");
    assert!(out.contains("base_lsn="), "{out}");
    for file in [
        "manifest.txt",
        "SHA256SUMS",
        "data.vazi",
        "wal.log",
        "logical.sql",
        "schema.sql",
        "audit.log",
    ] {
        assert!(backup.join(file).exists(), "missing {file}");
    }

    let (ok, out) = run(&[
        "backup",
        "list",
        &root.join("backups").display().to_string(),
    ]);
    assert!(ok && out.contains("base_lsn="), "{out}");

    let (ok, out) = run(&["backup", "verify", &backup.display().to_string()]);
    assert!(ok && out.contains("t: 2 row(s)"), "{out}");

    // Mutate the source after the backup; restore must show backup state.
    sql(&db, "INSERT INTO t VALUES (3,'c',3.00)");
    let restored = root.join("restored");
    let (ok, out) = run(&[
        "backup",
        "restore",
        &backup.display().to_string(),
        &restored.display().to_string(),
    ]);
    assert!(ok, "{out}");
    let out = sql(&restored, "SELECT id, price FROM t ORDER BY id");
    assert!(out.contains("10.50 USD"), "{out}");
    assert!(!out.contains("\n3 |"), "{out}");

    // Logical export replays into a fresh database; schema-only has no rows.
    let logical_db = root.join("logicaldb");
    let logical = std::fs::read_to_string(backup.join("logical.sql")).unwrap();
    sql(&logical_db, &logical);
    let out = sql(&logical_db, "SELECT COUNT(*) FROM t");
    assert!(out.contains("\n2\n"), "{out}");
    let schema = std::fs::read_to_string(backup.join("schema.sql")).unwrap();
    assert!(schema.contains("CREATE TABLE t"), "{schema}");
    assert!(!schema.contains("INSERT INTO"), "{schema}");
    assert!(schema.contains("field_id="), "{schema}");

    // Audit log persisted schema + backup + restore, with no secrets.
    let (ok, out) = run(&["audit", "list", &db.display().to_string()]);
    assert!(ok, "{out}");
    assert!(out.contains("schema"), "{out}");
    assert!(out.contains("backup"), "{out}");
    let (ok, out) = run(&[
        "audit",
        "list",
        &restored.display().to_string(),
        "--category",
        "restore",
    ]);
    assert!(ok && out.contains("restore"), "{out}");
}

#[test]
fn pitr_restores_to_target_lsn() {
    let root = temp_dir("pitr");
    let db = root.join("db");
    seed(&db);
    let backup = root.join("b1");
    let (ok, out) = run(&[
        "backup",
        "create",
        &db.display().to_string(),
        &backup.display().to_string(),
    ]);
    assert!(ok, "{out}");

    sql(&db, "INSERT INTO t VALUES (3,'c',3.00)");
    // Archive now to learn the LSN reached after row 3, then write row 4
    // and archive again (the later archive contains both writes).
    let arch1 = root.join("arch1");
    let (ok, out) = run(&[
        "backup",
        "archive-wal",
        &db.display().to_string(),
        &arch1.display().to_string(),
    ]);
    assert!(ok, "{out}");
    let target: u64 = out
        .split("lsn_range=")
        .nth(1)
        .and_then(|s| s.split_whitespace().next())
        .and_then(|s| s.split('-').nth(1))
        .and_then(|s| s.parse().ok())
        .expect("archive prints lsn_range");
    sql(&db, "INSERT INTO t VALUES (4,'d',4.00)");
    let arch2 = root.join("arch2");
    let (ok, out) = run(&[
        "backup",
        "archive-wal",
        &db.display().to_string(),
        &arch2.display().to_string(),
    ]);
    assert!(ok, "{out}");
    let archive_file = std::fs::read_dir(&arch2)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.extension().map(|e| e == "log").unwrap_or(false))
        .unwrap();

    // PITR to just after row 3: row 4 must not appear.
    let pitr = root.join("pitr");
    let (ok, out) = run(&[
        "backup",
        "restore",
        &backup.display().to_string(),
        &pitr.display().to_string(),
        "--wal-archive",
        &archive_file.display().to_string(),
        "--target-lsn",
        &target.to_string(),
    ]);
    assert!(ok, "{out}");
    let out = sql(&pitr, "SELECT id FROM t ORDER BY id");
    assert!(out.contains("(3 row(s))"), "{out}");

    // Full archive replay reaches row 4.
    let full = root.join("full");
    let (ok, out) = run(&[
        "backup",
        "restore",
        &backup.display().to_string(),
        &full.display().to_string(),
        "--wal-archive",
        &archive_file.display().to_string(),
    ]);
    assert!(ok, "{out}");
    let out = sql(&full, "SELECT id FROM t ORDER BY id");
    assert!(out.contains("(4 row(s))"), "{out}");

    // Target before the base backup is rejected honestly.
    let (ok, out) = run(&[
        "backup",
        "restore",
        &backup.display().to_string(),
        &root.join("toofar").display().to_string(),
        "--wal-archive",
        &archive_file.display().to_string(),
        "--target-lsn",
        "1",
    ]);
    assert!(!ok && out.contains("before the backup base LSN"), "{out}");
}

#[test]
fn corruption_is_detected_by_verify_and_open() {
    let root = temp_dir("corrupt");
    let db = root.join("db");
    seed(&db);
    let backup = root.join("b1");
    let (ok, out) = run(&[
        "backup",
        "create",
        &db.display().to_string(),
        &backup.display().to_string(),
    ]);
    assert!(ok, "{out}");

    // Flip a byte in the backed-up data file: checksum verify must fail.
    let data_path = backup.join("data.vazi");
    let mut data = std::fs::read(&data_path).unwrap();
    let idx = data.len() / 2;
    data[idx] ^= 0xFF;
    std::fs::write(&data_path, &data).unwrap();
    let (ok, out) = run(&["backup", "verify", &backup.display().to_string()]);
    assert!(!ok && out.contains("checksum mismatch"), "{out}");
    let (ok, out) = run(&[
        "backup",
        "restore",
        &backup.display().to_string(),
        &root.join("nope").display().to_string(),
    ]);
    assert!(!ok && out.contains("checksum mismatch"), "{out}");

    // Corrupt a live heap page: opening must fail, never silently accept.
    let live = root.join("live");
    seed(&live);
    let (ok, _) = run(&["checkpoint", &live.display().to_string()]);
    assert!(ok);
    let data_path = live.join("data.vazi");
    let mut data = std::fs::read(&data_path).unwrap();
    // Page 1 payload area (past the header).
    data[8192 + 200] ^= 0xFF;
    std::fs::write(&data_path, &data).unwrap();
    let (ok, out) = run(&["sql", &live.display().to_string(), "SELECT COUNT(*) FROM t"]);
    assert!(!ok, "corrupt page must be detected: {out}");
}

/// Spawn on an ephemeral port and learn the real port from the
/// server's `server_listening` log line — probing a free port and
/// rebinding it races parallel tests (see phase10).
fn spawn_server(dir: &Path) -> (Child, u16) {
    let log_path = dir.join("server.stderr.log");
    let mut child = Command::new(vazi_bin())
        .args([
            "server",
            "start",
            "--data-dir",
            &dir.display().to_string(),
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--http-port",
            "off",
            "--pg-port",
            "off",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::from(std::fs::File::create(&log_path).unwrap()))
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            panic!(
                "server exited during startup with {status}: {}",
                std::fs::read_to_string(&log_path).unwrap_or_default()
            );
        }
        let log = std::fs::read_to_string(&log_path).unwrap_or_default();
        if let Some(port) = log
            .lines()
            .find(|line| line.contains("event=server_listening"))
            .and_then(|line| {
                line.split_whitespace()
                    .find_map(|field| field.strip_prefix("addr="))
            })
            .and_then(|addr| addr.rsplit(':').next())
            .and_then(|port| port.parse::<u16>().ok())
            .filter(|port| *port != 0)
        {
            return (child, port);
        }
        assert!(
            std::time::Instant::now() < deadline,
            "server did not report a listening address: {log}"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

fn connect(port: u16) -> vazi_rs::VaziClient {
    let options = vazi_rs::ConnectOptions::new("127.0.0.1", port)
        .username("admin")
        .password("crash-test-password".to_string())
        .client("phase13-crash-test", "0.1.0");
    for _ in 0..100 {
        match vazi_rs::VaziClient::connect(options.clone()) {
            Ok(client) => return client,
            Err(_) => std::thread::sleep(std::time::Duration::from_millis(50)),
        }
    }
    panic!("server on port {port} never came up");
}

#[test]
fn crash_kill9_committed_prefix_survives() {
    let root = temp_dir("crash");
    let db = root.join("db");
    // First admin via CLI (low PBKDF2 iterations for test speed only).
    let output = Command::new(vazi_bin())
        .args([
            "user",
            "create",
            &db.display().to_string(),
            "admin",
            "admin",
        ])
        .env("VAZI_USER_PASSWORD", "crash-test-password")
        .env("VAZI_PBKDF2_ITERATIONS", "1000")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let (mut server, port) = spawn_server(&db);
    let mut client = connect(port);
    client
        .query("CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)", &[])
        .unwrap();
    drop(client);

    // Writer loop: sequential acknowledged inserts.
    let acked = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let acked = acked.clone();
        let stop = stop.clone();
        std::thread::spawn(move || {
            let mut client = connect(port);
            let mut id = 1i64;
            while !stop.load(Ordering::Relaxed) {
                match client.query(&format!("INSERT INTO t VALUES ({id}, 'row-{id}')"), &[]) {
                    Ok(_) => {
                        acked.store(id as u64, Ordering::Relaxed);
                        id += 1;
                    }
                    Err(_) => break, // server killed mid-write
                }
            }
        })
    };
    while acked.load(Ordering::Relaxed) < 20 {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    // kill -9: no graceful shutdown, no checkpoint.
    Command::new("kill")
        .args(["-9", &server.id().to_string()])
        .status()
        .unwrap();
    let _ = server.wait();
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
    let acked = acked.load(Ordering::Relaxed);
    assert!(acked >= 20);

    // Restart on the same data dir; recovery replays committed WAL.
    let (mut server2, port2) = spawn_server(&db);
    let mut client = connect(port2);
    let result = client.query("SELECT id FROM t ORDER BY id", &[]).unwrap();
    let ids: Vec<i64> = result
        .rows
        .iter()
        .map(|row| match row[0] {
            vazi_types::Value::Int64(n) => n,
            ref other => panic!("unexpected id value {other:?}"),
        })
        .collect();
    // Committed-prefix consistency: ids are exactly 1..=k and every
    // acknowledged insert (commit fsynced before the reply) survived.
    assert!(!ids.is_empty());
    for (i, id) in ids.iter().enumerate() {
        assert_eq!(*id, i as i64 + 1, "gap in committed prefix: {ids:?}");
    }
    assert!(
        ids.len() as u64 >= acked,
        "acknowledged {acked} inserts but only {} survived",
        ids.len()
    );
    // Server is fully usable after recovery.
    client
        .query("INSERT INTO t VALUES (1000000, 'after-crash')", &[])
        .unwrap();
    drop(client);
    Command::new("kill")
        .args(["-TERM", &server2.id().to_string()])
        .status()
        .unwrap();
    let _ = server2.wait();

    // Audit log recorded the logins and contains no password.
    let audit = std::fs::read_to_string(db.join("audit.log")).unwrap();
    assert!(audit.contains("evp_login"), "{audit}");
    assert!(!audit.contains("crash-test-password"), "{audit}");
}

fn run_env(args: &[&str], env: &[(&str, &str)]) -> (bool, String) {
    let output = Command::new(vazi_bin())
        .args(args)
        .envs(env.iter().copied())
        .output()
        .unwrap();
    (
        output.status.success(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ),
    )
}

/// Phase B: encrypted full backup + two incrementals, restore chain,
/// wrong-passphrase failure, and no plaintext leakage in sealed files.
#[test]
fn encrypted_backup_incremental_chain_restore() {
    let root = temp_dir("enc-chain");
    let db = root.join("db");
    seed(&db);
    let env = [("VAZI_BACKUP_PASSPHRASE", "backup-pass-123")];
    let full = root.join("full");
    let (ok, out) = run_env(
        &[
            "backup",
            "create",
            &db.display().to_string(),
            &full.display().to_string(),
            "--encrypt",
        ],
        &env,
    );
    assert!(ok, "{out}");
    assert!(full.join("data.vazi.enc").exists());
    assert!(!full.join("data.vazi").exists());
    assert!(
        !full.join("logical.sql").exists(),
        "logical export must be sealed too"
    );
    let sealed = std::fs::read(full.join("logical.sql.enc")).unwrap();
    assert!(!sealed.windows(6).any(|w| w == b"INSERT"));

    sql(&db, "INSERT INTO t VALUES (3,'c',3.00)");
    let inc1 = root.join("inc1");
    let (ok, out) = run_env(
        &[
            "backup",
            "incremental",
            &db.display().to_string(),
            &inc1.display().to_string(),
            "--base",
            &full.display().to_string(),
            "--encrypt",
        ],
        &env,
    );
    assert!(ok, "{out}");
    sql(&db, "INSERT INTO t VALUES (4,'d',4.00)");
    let inc2 = root.join("inc2");
    let (ok, out) = run_env(
        &[
            "backup",
            "incremental",
            &db.display().to_string(),
            &inc2.display().to_string(),
            "--base",
            &inc1.display().to_string(),
        ],
        &env,
    );
    assert!(ok, "{out}");

    // Wrong passphrase fails closed.
    let restored_bad = root.join("restored-bad");
    let (ok, out) = run_env(
        &[
            "backup",
            "restore",
            &full.display().to_string(),
            &restored_bad.display().to_string(),
        ],
        &[("VAZI_BACKUP_PASSPHRASE", "wrong-passphrase")],
    );
    assert!(!ok, "{out}");

    // Out-of-order chain is rejected.
    let restored_ooo = root.join("restored-ooo");
    let (ok, out) = run_env(
        &[
            "backup",
            "restore",
            &full.display().to_string(),
            &restored_ooo.display().to_string(),
            "--incremental",
            &inc2.display().to_string(),
        ],
        &env,
    );
    assert!(!ok, "{out}");
    assert!(out.contains("chain broken"), "{out}");

    // Full chain restores all four rows.
    let restored = root.join("restored");
    let (ok, out) = run_env(
        &[
            "backup",
            "restore",
            &full.display().to_string(),
            &restored.display().to_string(),
            "--incremental",
            &inc1.display().to_string(),
            "--incremental",
            &inc2.display().to_string(),
        ],
        &env,
    );
    assert!(ok, "{out}");
    let out = sql(&restored, "SELECT COUNT(*) FROM t");
    assert!(out.contains('4'), "{out}");
    let (ok, out) = run_env(&["backup", "verify", &full.display().to_string()], &env);
    assert!(ok, "{out}");
}
