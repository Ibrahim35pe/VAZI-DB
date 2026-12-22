//! Operations/security e2e through the real `vazi` binary and a
//! real in-process server: encryption key rotation
//! (passphrase -> passphrase -> raw key, wrong old key modifies
//! nothing, pidfile refusal), continuous WAL archiving + PITR
//! restore to a target LSN, encrypted WAL archive PITR, and the
//! multi-process data-directory lock (a second process opening a
//! running server's directory fails naming the holder pid; after
//! shutdown it succeeds again).

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

fn vazi_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_vazi"))
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "vazi-ops-cli-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Run the binary with a controlled encryption environment: all
/// VAZI_*KEY*/PASSPHRASE variables are cleared first, then `envs`
/// applied, so the test host's environment cannot leak in.
fn run_env(args: &[&str], envs: &[(&str, &str)]) -> (bool, String) {
    let mut cmd = Command::new(vazi_bin());
    cmd.args(args);
    for var in [
        "VAZI_ENCRYPTION_PASSPHRASE",
        "VAZI_ENCRYPTION_KEY_HEX",
        "VAZI_NEW_ENCRYPTION_PASSPHRASE",
        "VAZI_NEW_ENCRYPTION_KEY_HEX",
        "VAZI_BACKUP_PASSPHRASE",
        "VAZI_ADMIN_PASSWORD",
    ] {
        cmd.env_remove(var);
    }
    for (key, value) in envs {
        cmd.env(key, value);
    }
    let output = cmd.output().unwrap();
    (
        output.status.success(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ),
    )
}

fn run(args: &[&str]) -> (bool, String) {
    run_env(args, &[])
}

fn sql_env(dir: &Path, statement: &str, envs: &[(&str, &str)]) -> String {
    let (ok, out) = run_env(&["sql", &dir.display().to_string(), statement], envs);
    assert!(ok, "sql {statement:?} failed: {out}");
    out
}

#[test]
fn rotate_key_end_to_end() {
    let root = temp_dir("rotate");
    let db = root.join("db");
    sql_env(
        &db,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT)",
        &[],
    );
    sql_env(&db, "INSERT INTO t VALUES (1,'one'),(2,'two')", &[]);

    // Encrypt with the first passphrase.
    let (ok, out) = run_env(
        &["database", "encrypt", &db.display().to_string()],
        &[("VAZI_ENCRYPTION_PASSPHRASE", "first-passphrase")],
    );
    assert!(ok, "{out}");
    // A row written after encryption lives in the encrypted WAL.
    sql_env(
        &db,
        "INSERT INTO t VALUES (3,'three')",
        &[("VAZI_ENCRYPTION_PASSPHRASE", "first-passphrase")],
    );

    // Wrong old key: rotation fails and modifies neither file.
    let data_before = std::fs::read(db.join("data.vazi")).unwrap();
    let wal_before = std::fs::read(db.join("wal.log")).unwrap();
    let (ok, out) = run_env(
        &["database", "rotate-key", &db.display().to_string()],
        &[
            ("VAZI_ENCRYPTION_PASSPHRASE", "not-the-passphrase"),
            ("VAZI_NEW_ENCRYPTION_PASSPHRASE", "second-passphrase"),
        ],
    );
    assert!(!ok, "wrong old key must fail: {out}");
    assert_eq!(std::fs::read(db.join("data.vazi")).unwrap(), data_before);
    assert_eq!(std::fs::read(db.join("wal.log")).unwrap(), wal_before);

    // Missing new key is a clear error.
    let (ok, out) = run_env(
        &["database", "rotate-key", &db.display().to_string()],
        &[("VAZI_ENCRYPTION_PASSPHRASE", "first-passphrase")],
    );
    assert!(
        !ok && out.contains("VAZI_NEW_ENCRYPTION_PASSPHRASE"),
        "{out}"
    );

    // Passphrase -> passphrase.
    let (ok, out) = run_env(
        &["database", "rotate-key", &db.display().to_string()],
        &[
            ("VAZI_ENCRYPTION_PASSPHRASE", "first-passphrase"),
            ("VAZI_NEW_ENCRYPTION_PASSPHRASE", "second-passphrase"),
        ],
    );
    assert!(ok, "{out}");
    assert!(out.contains("t: 3 row(s)"), "catalog proof: {out}");
    let out = sql_env(
        &db,
        "SELECT COUNT(*) FROM t",
        &[("VAZI_ENCRYPTION_PASSPHRASE", "second-passphrase")],
    );
    assert!(out.contains("\n3\n"), "{out}");
    let (ok, _) = run_env(
        &["sql", &db.display().to_string(), "SELECT COUNT(*) FROM t"],
        &[("VAZI_ENCRYPTION_PASSPHRASE", "first-passphrase")],
    );
    assert!(!ok, "old passphrase must no longer open the database");

    // Refuse while a server pidfile says a server is running.
    // The pidfile must identify a real `vazi server start`
    // process (pid + start ticks + cmdline are verified; a stale
    // or reused pid is ignored), so spawn one on a scratch dir
    // and copy its pidfile in.
    let scratch = temp_dir("rotate-pidfile-server");
    let mut server = Command::new(vazi_bin())
        .args([
            "server",
            "start",
            "--data-dir",
            &scratch.display().to_string(),
            "--port",
            "0",
            "--http-port",
            "off",
            "--pg-port",
            "off",
            "--allow-anonymous",
        ])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let server_pidfile = scratch.join("vazi-server.pid");
    for _ in 0..100 {
        if server_pidfile.exists() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    std::fs::copy(&server_pidfile, db.join("vazi-server.pid")).unwrap();
    let raw_hex = "cd".repeat(32);
    let (ok, out) = run_env(
        &["database", "rotate-key", &db.display().to_string()],
        &[
            ("VAZI_ENCRYPTION_PASSPHRASE", "second-passphrase"),
            ("VAZI_NEW_ENCRYPTION_KEY_HEX", &raw_hex),
        ],
    );
    assert!(!ok && out.contains("appears to be running"), "{out}");
    std::fs::remove_file(db.join("vazi-server.pid")).unwrap();
    let _ = server.kill();
    let _ = server.wait();
    let _ = std::fs::remove_dir_all(&scratch);

    // Passphrase -> raw key.
    let (ok, out) = run_env(
        &["database", "rotate-key", &db.display().to_string()],
        &[
            ("VAZI_ENCRYPTION_PASSPHRASE", "second-passphrase"),
            ("VAZI_NEW_ENCRYPTION_KEY_HEX", &raw_hex),
        ],
    );
    assert!(ok, "{out}");
    let out = sql_env(
        &db,
        "SELECT name FROM t WHERE id = 3",
        &[("VAZI_ENCRYPTION_KEY_HEX", &raw_hex)],
    );
    assert!(out.contains("three"), "{out}");
    let (ok, _) = run_env(
        &["sql", &db.display().to_string(), "SELECT COUNT(*) FROM t"],
        &[("VAZI_ENCRYPTION_PASSPHRASE", "second-passphrase")],
    );
    assert!(
        !ok,
        "previous passphrase must be dead after raw-key rotation"
    );
    // Audit trail recorded the rotations without secrets.
    let audit = std::fs::read_to_string(db.join("audit.log")).unwrap();
    assert!(audit.contains("rotate-key"), "{audit}");
    assert!(!audit.contains("second-passphrase"));
    let _ = std::fs::remove_dir_all(&root);
}

fn http_post_backup(addr: SocketAddr, dest: &Path) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(15)))
        .unwrap();
    let body = format!("{{\"dest\":\"{}\"}}", dest.display());
    let request = format!(
        "POST /v1/admin/backup HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    assert!(raw.contains(" 201"), "hot backup failed: {raw}");
}

fn latest_archive(archive_dir: &Path) -> Option<(u64, u64, PathBuf)> {
    let mut best = None;
    for entry in std::fs::read_dir(archive_dir).ok()?.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(stem) = name
            .strip_prefix("wal-")
            .and_then(|s| s.strip_suffix(".log"))
        {
            if let Some((first, last)) = stem.split_once('-') {
                if let (Ok(first), Ok(last)) = (first.parse::<u64>(), last.parse::<u64>()) {
                    if best
                        .as_ref()
                        .map(|(_, best_last, _)| last > *best_last)
                        .unwrap_or(true)
                    {
                        best = Some((first, last, entry.path()));
                    }
                }
            }
        }
    }
    best
}

fn wait_archive_through(archive_dir: &Path, lsn: u64) -> PathBuf {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some((_, last, path)) = latest_archive(archive_dir) {
            if last >= lsn {
                return path;
            }
        }
        assert!(Instant::now() < deadline, "WAL archive did not reach {lsn}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn continuous_archiving_pitr_and_data_dir_lock() {
    let root = temp_dir("pitr");
    let data = root.join("data");
    let archive = root.join("archive");
    let config = vazi_server::ServerConfig {
        port: 0,
        http_port: Some(0),
        data_dir: data.clone(),
        database: Some("vazi_test".to_string()),
        allow_anonymous: true,
        argon2_m_kib: 256,
        argon2_t_cost: 1,
        wal_archive_dir: Some(archive.clone()),
        wal_archive_interval_secs: 1,
        ..Default::default()
    };
    let handle = vazi_server::start(config).unwrap();

    // Multi-process lock: the CLI (another process) cannot open the
    // running server's directory, and the error names this pid.
    let (ok, out) = run(&["sql", &data.display().to_string(), "SELECT 1"]);
    assert!(!ok, "second process must be refused: {out}");
    assert!(out.contains("already open by another process"), "{out}");
    assert!(
        out.contains(&format!("holder pid {}", std::process::id())),
        "{out}"
    );

    // Base backup (hot, checkpoints), then two more writes.
    {
        let mut session = handle.db.session();
        session
            .execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT)", &[])
            .unwrap();
        session
            .execute("INSERT INTO t VALUES (1, 'base')", &[])
            .unwrap();
        session.disconnect();
    }
    let backup = root.join("base-backup");
    http_post_backup(handle.http_addr.unwrap(), &backup);
    let manifest = std::fs::read_to_string(backup.join("manifest.txt")).unwrap();
    let base_lsn: u64 = manifest
        .lines()
        .find_map(|l| l.strip_prefix("base_lsn="))
        .and_then(|v| v.parse().ok())
        .unwrap();

    {
        let mut session = handle.db.session();
        session
            .execute("INSERT INTO t VALUES (2, 'second')", &[])
            .unwrap();
        session.disconnect();
    }
    let target_lsn = handle.db.engine().current_lsn();
    assert!(target_lsn > base_lsn);
    wait_archive_through(&archive, target_lsn);
    {
        let mut session = handle.db.session();
        session
            .execute("INSERT INTO t VALUES (3, 'third')", &[])
            .unwrap();
        session.disconnect();
    }
    let final_lsn = handle.db.engine().current_lsn();
    let archive_file = wait_archive_through(&archive, final_lsn);
    // Archive segment starts right after the base backup.
    let (first, _, _) = latest_archive(&archive).unwrap();
    assert_eq!(first, base_lsn + 1);

    handle.shutdown();

    // Lock released: CLI can open the directory again (poll briefly
    // for connection threads to drain).
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (ok, out) = run(&["sql", &data.display().to_string(), "SELECT COUNT(*) FROM t"]);
        if ok {
            assert!(out.contains("\n3\n"), "{out}");
            break;
        }
        assert!(Instant::now() < deadline, "lock not released: {out}");
        std::thread::sleep(Duration::from_millis(200));
    }

    // PITR to just after row 2.
    let pitr = root.join("pitr");
    let (ok, out) = run(&[
        "backup",
        "restore",
        &backup.display().to_string(),
        &pitr.display().to_string(),
        "--wal-archive",
        &archive_file.display().to_string(),
        "--target-lsn",
        &target_lsn.to_string(),
    ]);
    assert!(ok, "{out}");
    let out = sql_env(&pitr, "SELECT id FROM t ORDER BY id", &[]);
    assert!(out.contains("(2 row(s))"), "{out}");

    // Full archive replay reaches row 3.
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
    let out = sql_env(&full, "SELECT id FROM t ORDER BY id", &[]);
    assert!(out.contains("(3 row(s))"), "{out}");
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn encrypted_wal_archive_pitr() {
    let root = temp_dir("enc-pitr");
    let db = root.join("db");
    let pass = [("VAZI_ENCRYPTION_PASSPHRASE", "pitr-passphrase")];
    sql_env(&db, "CREATE TABLE t (id BIGINT PRIMARY KEY)", &pass);
    sql_env(&db, "INSERT INTO t VALUES (1)", &pass);
    let backup = root.join("b1");
    let (ok, out) = run_env(
        &[
            "backup",
            "create",
            &db.display().to_string(),
            &backup.display().to_string(),
        ],
        &pass,
    );
    assert!(ok, "{out}");

    sql_env(&db, "INSERT INTO t VALUES (2)", &pass);
    let arch1 = root.join("arch1");
    let (ok, out) = run_env(
        &[
            "backup",
            "archive-wal",
            &db.display().to_string(),
            &arch1.display().to_string(),
        ],
        &pass,
    );
    assert!(ok, "{out}");
    let target: u64 = out
        .split("lsn_range=")
        .nth(1)
        .and_then(|s| s.split_whitespace().next())
        .and_then(|s| s.split('-').nth(1))
        .and_then(|s| s.parse().ok())
        .expect("archive prints lsn_range");
    sql_env(&db, "INSERT INTO t VALUES (3)", &pass);
    let arch2 = root.join("arch2");
    let (ok, out) = run_env(
        &[
            "backup",
            "archive-wal",
            &db.display().to_string(),
            &arch2.display().to_string(),
        ],
        &pass,
    );
    assert!(ok, "{out}");
    let archive_file = latest_archive(&arch2).unwrap().2;

    // PITR with the key reaches row 2 only.
    let pitr = root.join("pitr");
    let (ok, out) = run_env(
        &[
            "backup",
            "restore",
            &backup.display().to_string(),
            &pitr.display().to_string(),
            "--wal-archive",
            &archive_file.display().to_string(),
            "--target-lsn",
            &target.to_string(),
        ],
        &pass,
    );
    assert!(ok, "{out}");
    let out = sql_env(&pitr, "SELECT COUNT(*) FROM t", &pass);
    assert!(out.contains("\n2\n"), "{out}");

    // Without the key, target-LSN PITR from an encrypted archive is
    // a clear error (not a silent wrong restore).
    let nokey = root.join("nokey");
    let (ok, out) = run(&[
        "backup",
        "restore",
        &backup.display().to_string(),
        &nokey.display().to_string(),
        "--wal-archive",
        &archive_file.display().to_string(),
        "--target-lsn",
        &target.to_string(),
    ]);
    assert!(!ok && out.contains("VAZI_ENCRYPTION_PASSPHRASE"), "{out}");
    let _ = std::fs::remove_dir_all(&root);
}
