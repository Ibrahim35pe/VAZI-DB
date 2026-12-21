//! Phase C fault injection (requires the opt-in `fault-injection`
//! Cargo feature; without it fault_point is a no-op and this file
//! compiles to zero tests):
//!   cargo test -p vazi-cli --features fault-injection --test phase_c_fault
#![cfg(feature = "fault-injection")]

//! Phase C fault injection: real subprocess aborts at named crash
//! points (VAZI_FAULT_POINT, see vazi_core::fault_point), then reopen
//! and verify the durability contract:
//! - crash before WAL fsync (+ WAL truncated to pre-crash size, which
//!   simulates the power-loss case where un-fsynced frames vanish):
//!   the transaction is absent, earlier commits intact;
//! - crash after WAL fsync, before the client ack: transaction present;
//! - crash during checkpoint (pages flushed, WAL not truncated):
//!   recovery replays idempotently, data intact;
//! - crash mid-backfill (after a chunk committed + cursor persisted):
//!   resume completes with every row transformed exactly once;
//! - crash during migration activation before meta persist: migration
//!   still STAGED, old revision serving, re-activation works;
//! - torn WAL tail (garbage appended): replay stops at the tear, data
//!   intact, new writes accepted.

use std::path::{Path, PathBuf};
use std::process::Command;

fn vazi_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_vazi"))
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "vazi-phase-c-fault-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn run_env(args: &[&str], fault: Option<&str>) -> (bool, String) {
    let mut cmd = Command::new(vazi_bin());
    cmd.args(args);
    if let Some(point) = fault {
        cmd.env("VAZI_FAULT_POINT", point);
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

fn sql_ok(dir: &Path, statement: &str) -> String {
    let (ok, out) = run_env(&["sql", dir.to_str().unwrap(), statement], None);
    assert!(ok, "sql failed: {statement}\n{out}");
    out
}

fn count(dir: &Path, table: &str) -> i64 {
    let out = sql_ok(dir, &format!("SELECT COUNT(*) FROM {table}"));
    // Output format: header line, value line, "(1 row(s))".
    out.lines()
        .nth(1)
        .unwrap_or_else(|| panic!("unexpected count output: {out}"))
        .trim()
        .parse()
        .unwrap_or_else(|_| panic!("unexpected count output: {out}"))
}

fn setup_batch_table(dir: &Path) {
    sql_ok(
        dir,
        "CREATE TABLE batch (id BIGINT PRIMARY KEY, grp BIGINT); \
         INSERT INTO batch VALUES (1, 1), (2, 1), (3, 1)",
    );
}

#[test]
fn crash_before_wal_fsync_power_loss_loses_only_unacked_txn() {
    let dir = temp_dir("before-fsync");
    let db = dir.join("db");
    setup_batch_table(&db);
    let wal = db.join("wal.log");
    let wal_size_before = std::fs::metadata(&wal).unwrap().len();

    // One transaction inserting a 3-row batch; abort at the WAL fsync.
    let (ok, out) = run_env(
        &[
            "sql",
            db.to_str().unwrap(),
            "BEGIN; INSERT INTO batch VALUES (4, 2), (5, 2), (6, 2); COMMIT",
        ],
        Some("before_wal_fsync"),
    );
    assert!(!ok, "fault run must abort: {out}");
    assert!(out.contains("FAULT INJECTION"), "{out}");

    // Simulate power loss: un-fsynced WAL frames never reached disk.
    let file = std::fs::OpenOptions::new().write(true).open(&wal).unwrap();
    file.set_len(wal_size_before).unwrap();
    drop(file);

    assert_eq!(count(&db, "batch"), 3, "unacked batch must be absent");
    // Database is healthy for new writes.
    sql_ok(&db, "INSERT INTO batch VALUES (7, 3)");
    assert_eq!(count(&db, "batch"), 4);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn crash_after_wal_fsync_keeps_committed_txn() {
    let dir = temp_dir("after-fsync");
    let db = dir.join("db");
    setup_batch_table(&db);
    let (ok, out) = run_env(
        &[
            "sql",
            db.to_str().unwrap(),
            "BEGIN; INSERT INTO batch VALUES (4, 2), (5, 2), (6, 2); COMMIT",
        ],
        Some("after_wal_fsync"),
    );
    assert!(!ok, "fault run must abort: {out}");
    // Commit was durable before the ack was lost: whole batch present,
    // never a partial batch.
    assert_eq!(count(&db, "batch"), 6);
    let out = sql_ok(&db, "SELECT COUNT(*) FROM batch WHERE grp = 2");
    assert!(out.contains("\n3\n"), "{out}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn crash_during_checkpoint_recovers() {
    let dir = temp_dir("checkpoint");
    let db = dir.join("db");
    setup_batch_table(&db);
    for i in 10..60 {
        sql_ok(&db, &format!("INSERT INTO batch VALUES ({i}, 9)"));
    }
    let (ok, out) = run_env(
        &["checkpoint", db.to_str().unwrap()],
        Some("checkpoint_after_flush"),
    );
    assert!(!ok, "fault run must abort: {out}");
    assert_eq!(count(&db, "batch"), 53);
    // A clean checkpoint now succeeds and data survives it.
    let (ok, out) = run_env(&["checkpoint", db.to_str().unwrap()], None);
    assert!(ok, "checkpoint after crash failed: {out}");
    assert_eq!(count(&db, "batch"), 53);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn torn_wal_tail_is_truncated_on_recovery() {
    let dir = temp_dir("torn-tail");
    let db = dir.join("db");
    setup_batch_table(&db);
    // Append a torn frame: plausible length prefix, garbage payload.
    let wal = db.join("wal.log");
    let mut bytes = std::fs::read(&wal).unwrap();
    bytes.extend_from_slice(&[0xFF, 0x00, 0x00, 0x00, 1, 2, 3]);
    std::fs::write(&wal, bytes).unwrap();
    assert_eq!(count(&db, "batch"), 3);
    sql_ok(&db, "INSERT INTO batch VALUES (4, 2)");
    assert_eq!(count(&db, "batch"), 4);
    let _ = std::fs::remove_dir_all(&dir);
}

const MANIFEST: &str = r#"
id: fault-price
description: price_cents BIGINT to price Money USD
from_revision: 1
to_revision: 2
operations:
  - type: type-change
    table: products
    field: price_cents
    new_name: price
    new_type: Money<USD>
    transformation:
      forward: "decimal(price_cents) / 100"
      inverse: "to_int_exact(price * 100)"
verification:
  require_lossless: true
compatibility:
  old_reads: true
  old_writes: true
  new_reads: true
  new_writes: true
rollback:
  policy: verified_inverse_only
"#;

fn setup_products(dir: &Path, rows: i64) -> PathBuf {
    let db = dir.join("db");
    sql_ok(
        &db,
        "CREATE TABLE products (id BIGINT PRIMARY KEY, price_cents BIGINT)",
    );
    // Bulk insert in batches of 200 via one statement each.
    let mut start = 1;
    while start <= rows {
        let end = (start + 199).min(rows);
        let values: Vec<String> = (start..=end)
            .map(|i| format!("({i}, {})", i * 100))
            .collect();
        sql_ok(
            &db,
            &format!("INSERT INTO products VALUES {}", values.join(", ")),
        );
        start = end + 1;
    }
    let manifest = dir.join("manifest.yaml");
    std::fs::write(&manifest, MANIFEST).unwrap();
    let (ok, out) = run_env(
        &[
            "migration",
            "create",
            db.to_str().unwrap(),
            manifest.to_str().unwrap(),
        ],
        None,
    );
    assert!(ok, "migration create failed: {out}");
    let (ok, out) = run_env(
        &["migration", "validate", db.to_str().unwrap(), "fault-price"],
        None,
    );
    assert!(ok, "migration validate failed: {out}");
    db
}

#[test]
fn crash_mid_backfill_resumes_exactly_once() {
    let dir = temp_dir("backfill");
    // 1200 rows = 3 chunks of 500; abort after the first chunk commits.
    let db = setup_products(&dir, 1200);
    let (ok, out) = run_env(
        &["migration", "stage", db.to_str().unwrap(), "fault-price"],
        Some("backfill_chunk_committed"),
    );
    assert!(!ok, "fault run must abort: {out}");
    assert!(out.contains("FAULT INJECTION"), "{out}");

    // Resume via the CLI backfill command (persisted cursor skips the
    // first 500 rows), then activate.
    let (ok, out) = run_env(
        &["migration", "backfill", db.to_str().unwrap(), "fault-price"],
        None,
    );
    assert!(ok, "backfill resume failed: {out}");
    let (ok, out) = run_env(
        &["migration", "activate", db.to_str().unwrap(), "fault-price"],
        None,
    );
    assert!(ok, "activate failed: {out}");

    // Every row transformed exactly once: price minor == id * 100.
    // (Double-transform would divide by 100 again.)
    let out = sql_ok(
        &db,
        "SELECT COUNT(*) FROM products WHERE price = CAST(id AS DECIMAL)",
    );
    assert!(out.contains("\n1200\n"), "exactly-once check: {out}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn crash_during_activation_leaves_migration_staged() {
    let dir = temp_dir("activation");
    let db = setup_products(&dir, 10);
    let (ok, out) = run_env(
        &[
            "migration",
            "stage",
            db.to_str().unwrap(),
            "fault-price",
            "--no-backfill",
        ],
        None,
    );
    assert!(ok, "stage failed: {out}");

    let (ok, out) = run_env(
        &["migration", "activate", db.to_str().unwrap(), "fault-price"],
        Some("migration_activation_before_persist"),
    );
    assert!(!ok, "fault run must abort: {out}");

    // Still STAGED; old revision serving (price_cents readable).
    let (ok, out) = run_env(
        &["migration", "status", db.to_str().unwrap(), "fault-price"],
        None,
    );
    assert!(ok, "status failed: {out}");
    assert!(out.contains("STAGED"), "expected STAGED after crash: {out}");
    assert_eq!(count(&db, "products"), 10);
    sql_ok(&db, "SELECT price_cents FROM products WHERE id = 1");

    // Re-activation works and the new schema serves.
    let (ok, out) = run_env(
        &["migration", "activate", db.to_str().unwrap(), "fault-price"],
        None,
    );
    assert!(ok, "re-activate failed: {out}");
    sql_ok(&db, "SELECT price FROM products WHERE id = 1");
    let _ = std::fs::remove_dir_all(&dir);
}
