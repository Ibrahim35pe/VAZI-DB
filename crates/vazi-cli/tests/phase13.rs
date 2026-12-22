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

    // Corrupt one meta copy (the alternate, page 1 in a fresh
    // database — found by its dual-meta marker, not assumed):
    // dual-meta recovery must heal it and SELECT still works.
    let live = root.join("live");
    seed(&live);
    let (ok, _) = run(&["checkpoint", &live.display().to_string()]);
    assert!(ok);
    let data_path = live.join("data.vazi");
    let mut data = std::fs::read(&data_path).unwrap();
    let alt_meta_page = (1..data.len() / 8192)
        .find(|&pg| {
            data[pg * 8192 + 12] == 0 && &data[pg * 8192 + 112..pg * 8192 + 120] == b"VAZMETA2"
        })
        .expect("alternate meta copy exists");
    data[alt_meta_page * 8192 + 200] ^= 0xFF;
    std::fs::write(&data_path, &data).unwrap();
    let out = sql(&live, "SELECT COUNT(*) FROM t");
    assert!(out.contains("\n2\n"), "meta-copy recovery lost rows: {out}");

    // Corrupt a live heap page (type 1, found dynamically — page 1
    // is the alternate meta copy now, not heap): opening must
    // fail, never silently accept.
    let mut data = std::fs::read(&data_path).unwrap();
    let heap_page = (1..data.len() / 8192)
        .find(|&pg| data[pg * 8192 + 12] == 1)
        .expect("a heap page exists");
    data[heap_page * 8192 + 200] ^= 0xFF;
    std::fs::write(&data_path, &data).unwrap();
    let (ok, out) = run(&["sql", &live.display().to_string(), "SELECT COUNT(*) FROM t"]);
    assert!(!ok, "corrupt heap page must be detected: {out}");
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

// ---------------------------------------------------------------------------
// Phase 5: streaming blobs in backups, safe restore, upgrade fixture
// ---------------------------------------------------------------------------

fn blob_payload(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| ((i as u32).wrapping_mul(31) ^ seed as u32) as u8)
        .collect()
}

/// Commit a real blob through BlobStore (the server's own path),
/// optionally stamping a commit_lsn.
fn commit_blob(db_dir: &Path, payload: &[u8], commit_lsn: Option<u64>) -> String {
    let store = vazi_server::blob::BlobStore::open_with_limits(db_dir, 1 << 30, 3600).unwrap();
    let chunk = vazi_server::blob::MIN_CHUNK_SIZE;
    let up = store
        .begin_upload(
            "user:test",
            Some("clip.bin".into()),
            Some("application/octet-stream".into()),
            Some(chunk),
            Some(payload.len() as u64),
            None,
        )
        .unwrap();
    for (i, piece) in payload.chunks(chunk).enumerate() {
        store
            .put_chunk(&up.upload_id, "user:test", false, i as u64, piece, None)
            .unwrap();
    }
    store
        .commit_upload_at(&up.upload_id, "user:test", false, None, commit_lsn)
        .unwrap()
        .id
}

fn seed_media(db_dir: &Path, binary: &[u8], blob_id: &str) {
    let db = vazi_sql::VaziDb::open(db_dir).unwrap();
    let mut session = db.session();
    session
        .execute(
            "CREATE TABLE media (id BIGINT PRIMARY KEY, name TEXT, data BINARY, blob_id TEXT)",
            &[],
        )
        .unwrap();
    session
        .execute(
            "INSERT INTO media VALUES (1, 'clip', $1, $2)",
            &[
                vazi_types::Value::Binary(binary.to_vec()),
                vazi_types::Value::Text(blob_id.to_string()),
            ],
        )
        .unwrap();
}

fn read_media(db_dir: &Path) -> (Vec<u8>, String) {
    let db = vazi_sql::VaziDb::open(db_dir).unwrap();
    let mut session = db.session();
    let rows = session
        .execute("SELECT data, blob_id FROM media WHERE id = 1", &[])
        .unwrap()
        .rows;
    match (&rows[0][0], &rows[0][1]) {
        (vazi_types::Value::Binary(data), vazi_types::Value::Text(blob_id)) => {
            (data.clone(), blob_id.clone())
        }
        other => panic!("unexpected media row: {other:?}"),
    }
}

fn manifest_field(dir: &Path, key: &str) -> Option<String> {
    std::fs::read_to_string(dir.join("manifest.txt"))
        .unwrap()
        .lines()
        .filter_map(|line| line.split_once('='))
        .find(|(k, _)| *k == key)
        .map(|(_, v)| v.to_string())
}

/// Rewrite manifest.txt through `edit`, then fix its SHA256SUMS
/// entry so only the intended change is under test.
fn rewrite_manifest(dir: &Path, edit: impl Fn(&str) -> String) {
    let manifest = std::fs::read_to_string(dir.join("manifest.txt")).unwrap();
    let manifest = edit(&manifest);
    std::fs::write(dir.join("manifest.txt"), &manifest).unwrap();
    let hash = vazi_protocol::crypto::hex(&vazi_protocol::crypto::sha256(manifest.as_bytes()));
    let sums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    let sums: Vec<String> = sums
        .lines()
        .map(|line| {
            let (_, name) = line.split_once("  ").unwrap();
            if name == "manifest.txt" {
                format!("{hash}  manifest.txt")
            } else {
                line.to_string()
            }
        })
        .collect();
    std::fs::write(dir.join("SHA256SUMS"), sums.join("\n") + "\n").unwrap();
}

#[test]
fn blobs_in_full_backup_plain_and_encrypted() {
    let root = temp_dir("blobs-full");
    let db = root.join("db");
    std::fs::create_dir_all(&db).unwrap();
    let payload = blob_payload(40_000, 7); // spans 3 chunks
    let blob_id = commit_blob(&db, &payload, Some(11));
    // An incomplete upload must never enter the backup.
    {
        let store = vazi_server::blob::BlobStore::open_with_limits(&db, 1 << 30, 3600).unwrap();
        let up = store
            .begin_upload("user:test", None, None, Some(16 * 1024), None, None)
            .unwrap();
        store
            .put_chunk(&up.upload_id, "user:test", false, 0, b"partial", None)
            .unwrap();
    }
    let binary = b"inline-binary\x00\x01\xff".to_vec();
    seed_media(&db, &binary, &blob_id);

    // Plain backup.
    let backup = root.join("b1");
    let (ok, out) = run(&[
        "backup",
        "create",
        &db.display().to_string(),
        &backup.display().to_string(),
    ]);
    assert!(ok, "{out}");
    assert!(out.contains("blobs=1"), "{out}");
    assert_eq!(
        manifest_field(&backup, "blobs").as_deref(),
        Some(format!("1,{}", payload.len()).as_str())
    );
    let files = manifest_field(&backup, "files").unwrap();
    assert!(files.contains(&format!("blobs/{blob_id}.blob")), "{files}");
    assert!(
        files.contains(&format!("blobs/{blob_id}.meta.json")),
        "{files}"
    );
    let sums = std::fs::read_to_string(backup.join("SHA256SUMS")).unwrap();
    assert!(sums.contains(&format!("blobs/{blob_id}.blob")), "{sums}");
    assert!(!backup.join("blobs").join("uploads").exists());
    assert_eq!(
        std::fs::read(backup.join("blobs").join(format!("{blob_id}.blob"))).unwrap(),
        payload
    );

    let (ok, out) = run(&["backup", "verify", &backup.display().to_string()]);
    assert!(ok, "{out}");
    assert!(out.contains("blobs=1"), "{out}");
    assert!(out.contains("CRC verified"), "{out}");

    let restored = root.join("restored");
    let (ok, out) = run(&[
        "backup",
        "restore",
        &backup.display().to_string(),
        &restored.display().to_string(),
    ]);
    assert!(ok, "{out}");
    assert!(out.contains("blobs restored: 1"), "{out}");
    assert_eq!(
        std::fs::read(restored.join("blobs").join(format!("{blob_id}.blob"))).unwrap(),
        payload
    );
    let meta = std::fs::read_to_string(restored.join("blobs").join(format!("{blob_id}.meta.json")))
        .unwrap();
    assert!(meta.contains("\"commit_lsn\":11"), "{meta}");
    let (data, restored_blob_id) = read_media(&restored);
    assert_eq!(data, binary);
    assert_eq!(restored_blob_id, blob_id);

    // Encrypted backup: blob payloads sealed like everything else.
    let env = [("VAZI_BACKUP_PASSPHRASE", "blob-backup-pass")];
    let enc_backup = root.join("b-enc");
    let (ok, out) = run_env(
        &[
            "backup",
            "create",
            &db.display().to_string(),
            &enc_backup.display().to_string(),
            "--encrypt",
        ],
        &env,
    );
    assert!(ok, "{out}");
    assert!(enc_backup
        .join("blobs")
        .join(format!("{blob_id}.blob.enc"))
        .exists());
    assert!(enc_backup
        .join("blobs")
        .join(format!("{blob_id}.meta.json.enc"))
        .exists());
    assert!(!enc_backup
        .join("blobs")
        .join(format!("{blob_id}.blob"))
        .exists());
    let (ok, out) = run_env(
        &["backup", "verify", &enc_backup.display().to_string()],
        &env,
    );
    assert!(ok, "{out}");
    assert!(out.contains("blobs=1"), "{out}");
    let enc_restored = root.join("restored-enc");
    let (ok, out) = run_env(
        &[
            "backup",
            "restore",
            &enc_backup.display().to_string(),
            &enc_restored.display().to_string(),
        ],
        &env,
    );
    assert!(ok, "{out}");
    assert_eq!(
        std::fs::read(enc_restored.join("blobs").join(format!("{blob_id}.blob"))).unwrap(),
        payload
    );
    assert_eq!(read_media(&enc_restored).0, binary);
}

#[test]
fn old_backup_without_blobs_warns_and_restores() {
    let root = temp_dir("blobs-old");
    let db = root.join("db");
    std::fs::create_dir_all(&db).unwrap();
    let blob_id = commit_blob(&db, &blob_payload(1000, 3), Some(5));
    seed_media(&db, b"bin", &blob_id);
    let backup = root.join("b1");
    let (ok, out) = run(&[
        "backup",
        "create",
        &db.display().to_string(),
        &backup.display().to_string(),
    ]);
    assert!(ok, "{out}");

    // Simulate a pre-blobs backup: no blobs/ dir, no blobs= line,
    // no blob entries in files=/SHA256SUMS.
    std::fs::remove_dir_all(backup.join("blobs")).unwrap();
    let sums = std::fs::read_to_string(backup.join("SHA256SUMS")).unwrap();
    let sums: Vec<&str> = sums
        .lines()
        .filter(|line| !line.contains("  blobs/"))
        .collect();
    std::fs::write(backup.join("SHA256SUMS"), sums.join("\n") + "\n").unwrap();
    rewrite_manifest(&backup, |manifest| {
        manifest
            .lines()
            .filter(|line| !line.starts_with("blobs="))
            .map(|line| {
                if let Some(files) = line.strip_prefix("files=") {
                    let kept: Vec<&str> = files
                        .split(',')
                        .filter(|name| !name.starts_with("blobs/"))
                        .collect();
                    format!("files={}", kept.join(","))
                } else {
                    line.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n"
    });

    let (ok, out) = run(&["backup", "verify", &backup.display().to_string()]);
    assert!(ok, "{out}");
    assert!(out.contains("WARNING"), "{out}");
    assert!(out.contains("contains NO blobs"), "{out}");

    let restored = root.join("restored");
    let (ok, out) = run(&[
        "backup",
        "restore",
        &backup.display().to_string(),
        &restored.display().to_string(),
    ]);
    assert!(ok, "{out}");
    assert!(out.contains("contains NO blobs"), "{out}");
    assert!(!restored.join("blobs").exists());
    // The row still references the missing blob — exactly what the
    // warning says; the database itself restores fine.
    assert_eq!(read_media(&restored).1, blob_id);
}

#[test]
fn restore_rejects_incompatible_and_corrupt_without_touching_dest() {
    let root = temp_dir("restore-safe");
    let db = root.join("db");
    std::fs::create_dir_all(&db).unwrap();
    let blob_id = commit_blob(&db, &blob_payload(2000, 9), Some(3));
    seed_media(&db, b"bin", &blob_id);
    let backup = root.join("b1");
    let (ok, out) = run(&[
        "backup",
        "create",
        &db.display().to_string(),
        &backup.display().to_string(),
    ]);
    assert!(ok, "{out}");

    // Destination with a sentinel; every failed restore below uses
    // --force and must leave it byte-identical (staging + swap).
    let dest = root.join("dest");
    std::fs::create_dir_all(&dest).unwrap();
    std::fs::write(dest.join("sentinel.txt"), b"keep me").unwrap();
    let assert_untouched = |out: &str| {
        assert_eq!(
            std::fs::read(dest.join("sentinel.txt")).unwrap(),
            b"keep me",
            "{out}"
        );
        assert!(!dest.join("data.vazi").exists(), "{out}");
        // No staging/trash leftovers next to the destination.
        for entry in std::fs::read_dir(&root).unwrap().flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            assert!(
                !name.contains("vazi-restore-staging") && !name.contains("vazi-restore-old"),
                "leftover {name}"
            );
        }
    };
    let try_restore = |backup: &Path| {
        run(&[
            "backup",
            "restore",
            &backup.display().to_string(),
            &dest.display().to_string(),
            "--force",
        ])
    };

    // Unknown format.
    let bad_format = root.join("bad-format");
    copy_dir(&backup, &bad_format);
    rewrite_manifest(&bad_format, |m| {
        m.replace("format=vazi-backup-v1", "format=other-v9")
    });
    let (ok, out) = try_restore(&bad_format);
    assert!(!ok && out.contains("unsupported backup format"), "{out}");
    assert_untouched(&out);

    // Newer major version.
    let bad_version = root.join("bad-version");
    copy_dir(&backup, &bad_version);
    rewrite_manifest(&bad_version, |m| {
        m.lines()
            .map(|line| {
                if line.starts_with("vazi_version=") {
                    "vazi_version=99.0.0".to_string()
                } else {
                    line.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n"
    });
    let (ok, out) = try_restore(&bad_version);
    assert!(!ok && out.contains("refusing"), "{out}");
    assert_untouched(&out);

    // Corrupt blob payload: checksum/CRC verification must refuse
    // before the destination is touched.
    let corrupt = root.join("corrupt");
    copy_dir(&backup, &corrupt);
    let blob_path = corrupt.join("blobs").join(format!("{blob_id}.blob"));
    let mut bytes = std::fs::read(&blob_path).unwrap();
    bytes[0] ^= 0xFF;
    std::fs::write(&blob_path, &bytes).unwrap();
    let (ok, out) = run(&["backup", "verify", &corrupt.display().to_string()]);
    assert!(!ok, "{out}");
    let (ok, out) = try_restore(&corrupt);
    assert!(!ok, "{out}");
    assert_untouched(&out);

    // Missing half of a pair (manifest/sums fixed so the pair check
    // itself is what fires).
    let half = root.join("half");
    copy_dir(&backup, &half);
    std::fs::remove_file(half.join("blobs").join(format!("{blob_id}.meta.json"))).unwrap();
    let sums = std::fs::read_to_string(half.join("SHA256SUMS")).unwrap();
    let sums: Vec<&str> = sums
        .lines()
        .filter(|line| !line.contains(".meta.json"))
        .collect();
    std::fs::write(half.join("SHA256SUMS"), sums.join("\n") + "\n").unwrap();
    let (ok, out) = try_restore(&half);
    assert!(!ok && out.contains("blob"), "{out}");
    assert_untouched(&out);

    // The good backup still restores over the sentinel with --force.
    let (ok, out) = try_restore(&backup);
    assert!(ok, "{out}");
    assert!(!dest.join("sentinel.txt").exists());
    assert!(dest.join("blobs").join(format!("{blob_id}.blob")).exists());
}

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap().flatten() {
        let path = entry.path();
        if path.is_dir() {
            copy_dir(&path, &dst.join(entry.file_name()));
        } else {
            std::fs::copy(&path, dst.join(entry.file_name())).unwrap();
        }
    }
}

#[test]
fn pitr_restore_filters_blobs_by_commit_lsn() {
    let root = temp_dir("pitr-blobs");
    let db = root.join("db");
    std::fs::create_dir_all(&db).unwrap();
    seed(&db);
    // Stamps are set directly here to place blobs on the LSN
    // timeline deterministically: one before any target, one far
    // after it, one unstamped (pre-stamp metadata).
    let old_blob = commit_blob(&db, &blob_payload(500, 1), Some(1));
    let new_blob = commit_blob(&db, &blob_payload(500, 2), Some(999_999));
    let unstamped_blob = commit_blob(&db, &blob_payload(500, 3), None);
    let backup = root.join("b1");
    let (ok, out) = run(&[
        "backup",
        "create",
        &db.display().to_string(),
        &backup.display().to_string(),
    ]);
    assert!(ok, "{out}");
    assert_eq!(manifest_field(&backup, "blobs").as_deref(), Some("3,1500"));

    sql(&db, "INSERT INTO t VALUES (3,'c',3.00)");
    let arch = root.join("arch");
    let (ok, out) = run(&[
        "backup",
        "archive-wal",
        &db.display().to_string(),
        &arch.display().to_string(),
    ]);
    assert!(ok, "{out}");
    let target: u64 = out
        .split("lsn_range=")
        .nth(1)
        .and_then(|s| s.split_whitespace().next())
        .and_then(|s| s.split('-').nth(1))
        .and_then(|s| s.parse().ok())
        .expect("archive prints lsn_range");
    let archive_file = std::fs::read_dir(&arch)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.extension().map(|e| e == "log").unwrap_or(false))
        .unwrap();

    let restored = root.join("pitr");
    let (ok, out) = run(&[
        "backup",
        "restore",
        &backup.display().to_string(),
        &restored.display().to_string(),
        "--wal-archive",
        &archive_file.display().to_string(),
        "--target-lsn",
        &target.to_string(),
    ]);
    assert!(ok, "{out}");
    assert!(out.contains("blobs restored: 2"), "{out}");
    assert!(out.contains("blobs excluded by --target-lsn: 1"), "{out}");
    assert!(out.contains("no commit_lsn stamp"), "{out}");
    assert!(
        out.contains("blobs and the cold tier are restored as of the full base backup"),
        "{out}"
    );
    assert!(restored
        .join("blobs")
        .join(format!("{old_blob}.blob"))
        .exists());
    assert!(restored
        .join("blobs")
        .join(format!("{unstamped_blob}.blob"))
        .exists());
    assert!(!restored
        .join("blobs")
        .join(format!("{new_blob}.blob"))
        .exists());
    let out = sql(&restored, "SELECT id FROM t ORDER BY id");
    assert!(out.contains("(3 row(s))"), "{out}");
}

/// Upgrade anchor: a frozen backup generated by VAZI 0.1.0 (the
/// first release — there is no earlier released format) with a
/// BINARY value and a committed blob whose metadata predates the
/// `commit_lsn` stamp. Future versions must keep restoring it.
/// Regeneration steps are in tests/fixtures/backup-0.1.0/README.md.
#[test]
fn fixture_backup_0_1_0_restores() {
    let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("backup-0.1.0");
    // The two binary payload files (data.vazi, the blob) cannot be
    // pushed through the text-only GitHub connector, so a checkout
    // obtained that way (e.g. CI) may lack them while carrying every
    // text file. Skip loudly in that case only; when the binaries
    // are present the full byte-for-byte verification below runs.
    let blob_file = fixture
        .join("blobs")
        .join("blob_0123456789abcdef0123456789abcdef.blob");
    if !fixture.join("data.vazi").exists() || !blob_file.exists() {
        eprintln!(
            "SKIP fixture_backup_0_1_0_restores: binary fixture files \
             missing (data.vazi / blob) — text-only checkout; restore \
             them from the release archive to run the full check"
        );
        return;
    }
    assert_eq!(
        manifest_field(&fixture, "vazi_version").as_deref(),
        Some("0.1.0")
    );
    let (ok, out) = run(&["backup", "verify", &fixture.display().to_string()]);
    assert!(ok, "{out}");
    assert!(out.contains("blobs=1"), "{out}");

    let root = temp_dir("fixture-0.1.0");
    let restored = root.join("restored");
    let (ok, out) = run(&[
        "backup",
        "restore",
        &fixture.display().to_string(),
        &restored.display().to_string(),
    ]);
    assert!(ok, "{out}");
    let (data, blob_id) = read_media(&restored);
    assert_eq!(data, b"VAZI-0.1.0-binary-fixture\x00\x01\x02\xff");
    assert_eq!(blob_id, "blob_0123456789abcdef0123456789abcdef");
    let expected_blob: Vec<u8> = (0..40_000u32)
        .map(|i| ((i.wrapping_mul(31) ^ 7) & 0xFF) as u8)
        .collect();
    assert_eq!(
        std::fs::read(restored.join("blobs").join(format!("{blob_id}.blob"))).unwrap(),
        expected_blob
    );
    let meta = std::fs::read_to_string(restored.join("blobs").join(format!("{blob_id}.meta.json")))
        .unwrap();
    assert!(
        !meta.contains("commit_lsn"),
        "fixture meta must stay pre-stamp format: {meta}"
    );
}

/// Cold tier in full backups: demoted records exist only in
/// cold/ segments, so backup create (plain and encrypted) must
/// list cold/* in files=/SHA256SUMS, seal them under --encrypt,
/// and restore must install them so the rows actually read back.
/// A missing segment refuses verify, and a legacy backup whose
/// cold/ was copied but never listed restores with a warning.
#[test]
fn cold_tier_in_full_backup_plain_encrypted_and_legacy() {
    let root = temp_dir("cold-full");
    let db = root.join("db");
    let payload = "cold-payload-".repeat(200);
    {
        let handle = vazi_sql::VaziDb::open(&db).unwrap();
        let mut session = handle.session();
        session
            .execute(
                "CREATE TABLE archive (id BIGINT PRIMARY KEY, body TEXT)",
                &[],
            )
            .unwrap();
        session
            .execute(
                "INSERT INTO archive VALUES (1, $1), (2, 'warm-row')",
                &[vazi_types::Value::Text(payload.clone())],
            )
            .unwrap();
        let demoted = handle.demote_table("archive").unwrap();
        assert!(demoted >= 1, "expected demoted records, got {demoted}");
    }
    assert!(
        db.join("cold").join("manifest").exists(),
        "source has no cold tier"
    );

    // Plain backup: cold files listed, checksummed, restored.
    let backup = root.join("b1");
    let (ok, out) = run(&[
        "backup",
        "create",
        &db.display().to_string(),
        &backup.display().to_string(),
    ]);
    assert!(ok, "{out}");
    assert!(out.contains("cold_files="), "{out}");
    let files = manifest_field(&backup, "files").unwrap();
    assert!(files.contains("cold/manifest"), "files={files}");
    assert!(files.contains("cold/seg-"), "files={files}");
    assert!(manifest_field(&backup, "cold").is_some(), "no cold= line");
    let sums = std::fs::read_to_string(backup.join("SHA256SUMS")).unwrap();
    assert!(sums.contains("cold/manifest"), "{sums}");
    assert!(sums.contains("cold/seg-"), "{sums}");

    let (ok, out) = run(&["backup", "verify", &backup.display().to_string()]);
    assert!(ok, "{out}");
    assert!(out.contains("archive: 2 row(s)"), "{out}");
    assert!(out.contains("cold_files="), "{out}");

    let restored = root.join("restored");
    let (ok, out) = run(&[
        "backup",
        "restore",
        &backup.display().to_string(),
        &restored.display().to_string(),
    ]);
    assert!(ok, "{out}");
    assert!(out.contains("cold tier restored:"), "{out}");
    assert!(restored.join("cold").join("manifest").exists());
    let out = sql(&restored, "SELECT body FROM archive WHERE id = 1");
    assert!(
        out.contains("cold-payload-cold-payload-"),
        "cold row lost: {out:.200}"
    );

    // Legacy shape: cold/ physically present but unlisted in
    // files=/SHA256SUMS and no cold= line (old hot backups).
    // Restore must warn explicitly and still bring the rows back.
    let legacy = root.join("legacy");
    copy_dir(&backup, &legacy);
    rewrite_manifest(&legacy, |manifest| {
        manifest
            .lines()
            .filter(|line| !line.starts_with("cold="))
            .map(|line| match line.strip_prefix("files=") {
                Some(list) => format!(
                    "files={}",
                    list.split(',')
                        .filter(|name| !name.starts_with("cold/"))
                        .collect::<Vec<_>>()
                        .join(",")
                ),
                None => line.to_string(),
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n"
    });
    let sums = std::fs::read_to_string(legacy.join("SHA256SUMS")).unwrap();
    let sums: Vec<&str> = sums
        .lines()
        .filter(|line| !line.contains("  cold/"))
        .collect();
    std::fs::write(legacy.join("SHA256SUMS"), sums.join("\n") + "\n").unwrap();
    let legacy_restored = root.join("legacy-restored");
    let (ok, out) = run(&[
        "backup",
        "restore",
        &legacy.display().to_string(),
        &legacy_restored.display().to_string(),
    ]);
    assert!(ok, "{out}");
    assert!(out.contains("not checksum-covered"), "{out}");
    let out = sql(&legacy_restored, "SELECT body FROM archive WHERE id = 1");
    assert!(
        out.contains("cold-payload-cold-payload-"),
        "legacy cold row lost: {out:.200}"
    );

    // Encrypted backup: cold files sealed, no plaintext left.
    let env = [("VAZI_BACKUP_PASSPHRASE", "cold-backup-pass")];
    let enc = root.join("enc");
    let (ok, out) = run_env(
        &[
            "backup",
            "create",
            &db.display().to_string(),
            &enc.display().to_string(),
            "--encrypt",
        ],
        &env,
    );
    assert!(ok, "{out}");
    assert!(enc.join("cold").join("manifest.enc").exists());
    assert!(
        !enc.join("cold").join("manifest").exists(),
        "cold manifest left in plaintext beside sealed heap"
    );
    let files = manifest_field(&enc, "files").unwrap();
    assert!(files.contains("cold/manifest.enc"), "files={files}");
    let enc_restored = root.join("enc-restored");
    let (ok, out) = run_env(
        &[
            "backup",
            "restore",
            &enc.display().to_string(),
            &enc_restored.display().to_string(),
        ],
        &env,
    );
    assert!(ok, "{out}");
    assert!(enc_restored.join("cold").join("manifest").exists());
    let out = sql(&enc_restored, "SELECT body FROM archive WHERE id = 1");
    assert!(
        out.contains("cold-payload-cold-payload-"),
        "encrypted cold row lost: {out:.200}"
    );

    // A missing cold segment refuses verify instead of passing
    // with silently fewer rows.
    let seg = std::fs::read_dir(backup.join("cold"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| {
            p.file_name()
                .map(|n| n.to_string_lossy().starts_with("seg-"))
                .unwrap_or(false)
        })
        .expect("backup has a cold segment");
    std::fs::remove_file(&seg).unwrap();
    let (ok, out) = run(&["backup", "verify", &backup.display().to_string()]);
    assert!(!ok, "verify passed with a missing cold segment: {out}");
}
