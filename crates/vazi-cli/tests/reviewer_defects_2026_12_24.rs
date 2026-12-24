//! Regression tests for the three defects an outside reviewer
//! reported on 2026-12-24 after actually running Vazi:
//! 1. `migration validate` did not work as documented — the docs
//!    say it validates a manifest's field spellings, but passing a
//!    manifest file failed with "migration <file> does not exist";
//!    you had to `create` first. Now `validate <dir> <manifest>`
//!    dry-runs the file without persisting anything.
//! 2. `server stop` reported failure for a server that had
//!    stopped: a zombie (exited, not yet reaped by its parent)
//!    still answers `kill -0`, so stop waited 5s and errored.
//! 3. Transactions only worked inside a single command: each
//!    `vazi sql` invocation is its own session, an open
//!    transaction was silently discarded on exit, and there was
//!    no embedded interactive session. Now `vazi sql <dir>` with
//!    no SQL is an interactive session spanning lines, and a
//!    one-shot command ending inside a transaction rolls back
//!    loudly instead of silently.

use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};

fn vazi_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_vazi"))
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "vazi-reviewer-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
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

fn run_stdin(args: &[&str], stdin_text: &str) -> (bool, String) {
    let mut child = Command::new(vazi_bin())
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(stdin_text.as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    (
        output.status.success(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ),
    )
}

const MANIFEST: &str = "\
id: products-price-money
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
      forward: \"decimal(price_cents) / 100\"
      inverse: \"to_int_exact(price * 100)\"
verification:
  require_lossless: true
compatibility:
  old_reads: true
  old_writes: true
  new_reads: true
  new_writes: true
rollback:
  policy: verified_inverse_only
";

#[test]
fn migration_validate_accepts_manifest_file_without_creating() {
    let dir = temp_dir("validate");
    let db = dir.join("db");
    let db = db.to_str().unwrap();
    let (ok, out) = run(&[
        "sql",
        db,
        "CREATE TABLE products (id BIGINT PRIMARY KEY, price_cents BIGINT)",
    ]);
    assert!(ok, "{out}");
    let manifest = dir.join("mig.yaml");
    std::fs::write(&manifest, MANIFEST).unwrap();

    // Validate the manifest file directly, before any create.
    let (ok, out) = run(&["migration", "validate", db, manifest.to_str().unwrap()]);
    assert!(ok, "validate by manifest file failed: {out}");
    assert!(out.contains("validation: OK"), "{out}");
    assert!(out.contains("not created"), "{out}");

    // Nothing was persisted by the dry run.
    let (ok, out) = run(&["migration", "status", db]);
    assert!(ok, "{out}");
    assert!(out.contains("no migrations"), "{out}");

    // A broken manifest is reported, not created either.
    let bad = dir.join("bad.yaml");
    std::fs::write(&bad, MANIFEST.replace("price_cents", "no_such_field")).unwrap();
    let (ok, out) = run(&["migration", "validate", db, bad.to_str().unwrap()]);
    assert!(!ok, "broken manifest validated OK: {out}");
    let (ok, out) = run(&["migration", "status", db]);
    assert!(ok, "{out}");
    assert!(out.contains("no migrations"), "{out}");
}

#[test]
fn interactive_sql_session_spans_transaction_across_lines() {
    let dir = temp_dir("txn");
    let db = dir.join("db");
    let db = db.to_str().unwrap();
    let (ok, out) = run(&["sql", db, "CREATE TABLE t (id BIGINT PRIMARY KEY)"]);
    assert!(ok, "{out}");

    // BEGIN / INSERT / ROLLBACK on separate lines of one session.
    let (ok, out) = run_stdin(
        &["sql", db],
        "BEGIN\nINSERT INTO t VALUES (1)\nROLLBACK\nSELECT * FROM t\n.quit\n",
    );
    assert!(ok, "{out}");
    assert!(out.contains("(0 row(s))"), "{out}");

    // And COMMIT on a later line persists.
    let (ok, out) = run_stdin(
        &["sql", db],
        "BEGIN\nINSERT INTO t VALUES (2)\nCOMMIT\n.quit\n",
    );
    assert!(ok, "{out}");
    let (ok, out) = run(&["sql", db, "SELECT * FROM t"]);
    assert!(ok, "{out}");
    assert!(out.contains("(1 row(s))"), "{out}");
}

#[test]
fn one_shot_sql_open_transaction_rolls_back_loudly() {
    let dir = temp_dir("open-txn");
    let db = dir.join("db");
    let db = db.to_str().unwrap();
    let (ok, out) = run(&["sql", db, "CREATE TABLE t (id BIGINT PRIMARY KEY)"]);
    assert!(ok, "{out}");

    // BEGIN without COMMIT in a one-shot command: must fail loudly
    // and roll back, not exit 0 discarding the work silently.
    let (ok, out) = run(&["sql", db, "BEGIN; INSERT INTO t VALUES (1)"]);
    assert!(!ok, "open transaction exited 0: {out}");
    assert!(out.contains("rolled back"), "{out}");
    let (ok, out) = run(&["sql", db, "SELECT * FROM t"]);
    assert!(ok, "{out}");
    assert!(out.contains("(0 row(s))"), "{out}");

    // A complete transaction in one command still works.
    let (ok, out) = run(&["sql", db, "BEGIN; INSERT INTO t VALUES (2); COMMIT"]);
    assert!(ok, "{out}");
    let (ok, out) = run(&["sql", db, "SELECT * FROM t"]);
    assert!(ok, "{out}");
    assert!(out.contains("(1 row(s))"), "{out}");
}

#[cfg(target_os = "linux")]
#[test]
fn server_stop_succeeds_when_server_is_a_zombie() {
    let dir = temp_dir("stop");
    let data = dir.join("data");
    let data = data.to_str().unwrap().to_string();
    // Start the server as our own child and do NOT wait on it:
    // after `stop` signals it, it becomes a zombie until we reap
    // it, which is exactly the reported failure mode.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
        .to_string();
    let mut server = Command::new(vazi_bin())
        .args([
            "server",
            "start",
            "--data-dir",
            &data,
            "--port",
            &port,
            "--http-port",
            "off",
            "--pg-port",
            "off",
            "--allow-anonymous",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    // Wait for the pidfile.
    let pidfile = PathBuf::from(&data).join("vazi-server.pid");
    for _ in 0..100 {
        if pidfile.exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert!(pidfile.exists(), "server did not write a pidfile");

    let started = std::time::Instant::now();
    let (ok, out) = run(&["server", "stop", "--data-dir", &data]);
    assert!(ok, "stop reported failure for a stopped server: {out}");
    assert!(out.contains("stopped"), "{out}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(4),
        "stop waited on a zombie: {:?}",
        started.elapsed()
    );
    let _ = server.wait();
}
