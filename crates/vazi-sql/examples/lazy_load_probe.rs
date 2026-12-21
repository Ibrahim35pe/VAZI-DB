//! Load-only memory probe for lazy versions: deterministic bulk
//! load (same `items` shape as perf_suite), RSS checkpoints, then
//! optionally drop + reopen + COUNT. Used for the 10M attempt where
//! the full perf suite's analytic workloads would dominate wall
//! time; this measures load/RSS/recovery only and says so in its
//! output.
//!
//! Usage: cargo run --release -p vazi-sql --example lazy_load_probe --
//!     --rows 10000000 --dir ~/workspace/vazi-lazy-10m [--mode MODE]
//!
//! Modes (`--mode`, default `all` for backward compatibility):
//! - `load`: delete/recreate `--dir`, load, final checkpoint, print
//!   `lazy_load_probe_load` JSON, exit without reopening. Splitting
//!   this from verification means a killed verify step cannot lose
//!   the load result (the 2026-12-21 GitHub run #3 loaded all 10M
//!   rows, then was SIGTERM'd during checkpoint/close/reopen+COUNT
//!   inside the same process, so nothing was ever reported).
//! - `verify`: open an existing `--dir` without deleting it, run
//!   `SELECT COUNT(*) FROM items`, print `lazy_load_probe_verify`
//!   JSON with the actual count value, reopen time, and RSS.
//! - `all`: the original behaviour — load, drop, reopen, COUNT, one
//!   `lazy_load_probe` JSON line.
//!
//! RSS guard via VAZI_PERF_RSS_LIMIT_KB (0 = no limit), checked per
//! checkpoint during load.

use std::path::{Path, PathBuf};
use std::time::Instant;
use vazi_sql::VaziDb;
use vazi_types::Value;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Load,
    Verify,
    All,
}

fn rss_kb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|v| v.parse().ok())
        })
        .unwrap_or(0)
}

fn disk_mib(dir: &Path) -> u64 {
    let disk_bytes: u64 = std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .filter_map(|e| e.ok())
                .filter_map(|e| e.metadata().ok())
                .map(|m| m.len())
                .sum()
        })
        .unwrap_or(0);
    disk_bytes / (1024 * 1024)
}

/// The COUNT(*) value from the first cell of the first row — not
/// `rows.len()`, which is always 1 for an aggregate and previously
/// made `count_rows` report 1 regardless of the real count.
fn count_value(rows: &[Vec<Value>]) -> i64 {
    match rows.first().and_then(|row| row.first()) {
        Some(Value::Int64(n)) => *n,
        Some(Value::Int32(n)) => *n as i64,
        Some(Value::Int16(n)) => *n as i64,
        Some(Value::UInt64(n)) => *n as i64,
        other => panic!("unexpected COUNT(*) result cell: {other:?}"),
    }
}

/// Open an existing database (never deletes) and COUNT its rows.
/// Returns (count, open_secs, reopen+count total secs, rss_kb).
fn verify(dir: &Path) -> (i64, f64, f64, u64) {
    assert!(
        dir.exists(),
        "--mode verify needs an existing database dir: {}",
        dir.display()
    );
    let reopen_started = Instant::now();
    let db = VaziDb::open(dir).unwrap();
    let open_secs = reopen_started.elapsed().as_secs_f64();
    // Evidence line: separates reopen-metadata RSS from whatever
    // the COUNT adds (run #4 died in this step with no monitor).
    eprintln!(
        "[probe] verify open done RSS {} kB open_secs {:.3}",
        rss_kb(),
        open_secs
    );
    let mut s = db.session();
    let result = s.execute("SELECT COUNT(*) FROM items", &[]).unwrap();
    eprintln!("[probe] verify count done RSS {} kB", rss_kb());
    let total_secs = reopen_started.elapsed().as_secs_f64();
    (count_value(&result.rows), open_secs, total_secs, rss_kb())
}

fn main() {
    let mut rows: i64 = 1_000_000;
    let mut batch: i64 = 1000;
    let mut checkpoint_every: i64 = 500_000;
    let mut mode = Mode::All;
    let mut dir: Option<PathBuf> = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--rows" => rows = args.next().expect("--rows value").parse().expect("rows"),
            "--batch" => batch = args.next().expect("--batch value").parse().expect("batch"),
            "--checkpoint-every" => {
                checkpoint_every = args
                    .next()
                    .expect("--checkpoint-every value")
                    .parse()
                    .expect("checkpoint-every")
            }
            "--mode" => {
                mode = match args.next().expect("--mode value").as_str() {
                    "load" => Mode::Load,
                    "verify" => Mode::Verify,
                    "all" => Mode::All,
                    other => panic!("unknown --mode: {other} (expected load|verify|all)"),
                }
            }
            "--dir" => dir = Some(PathBuf::from(args.next().expect("--dir value"))),
            other => panic!("unknown argument: {other}"),
        }
    }
    assert!(batch > 0 && checkpoint_every > 0);
    let dir = dir.expect("--dir PATH is required");

    if mode == Mode::Verify {
        let (count_rows, open_secs, reopen_secs, rss) = verify(&dir);
        println!(
            "{{\"kind\":\"lazy_load_probe_verify\",\"count_rows\":{count_rows},\
             \"open_secs\":{open_secs:.3},\"reopen_secs\":{reopen_secs:.3},\
             \"rss_kb\":{rss},\"disk_mib\":{}}}",
            disk_mib(&dir)
        );
        return;
    }

    let rss_limit_kb: u64 = std::env::var("VAZI_PERF_RSS_LIMIT_KB")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    if dir.exists() {
        std::fs::remove_dir_all(&dir).unwrap();
    }
    let started = Instant::now();
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute(
        "CREATE TABLE items (id BIGINT PRIMARY KEY, grp BIGINT, label TEXT, amount BIGINT)",
        &[],
    )
    .unwrap();
    let mut id = 1i64;
    while id <= rows {
        let end = (id + batch - 1).min(rows);
        let mut sql = String::from("INSERT INTO items (id, grp, label, amount) VALUES ");
        for i in id..=end {
            if i > id {
                sql.push(',');
            }
            sql.push_str(&format!(
                "({i},{},'value-{i}',{})",
                i % 100,
                (i * 7) % 100_000
            ));
        }
        s.execute(&sql, &[]).unwrap();
        id = end + 1;
        if (id - 1) % checkpoint_every == 0 || id > rows {
            let rss = rss_kb();
            eprintln!(
                "[probe] load {}/{} rows RSS {} kB disk {} MiB elapsed {:.1}s",
                id - 1,
                rows,
                rss,
                disk_mib(&dir),
                started.elapsed().as_secs_f64()
            );
            // Bound WAL/change-log disk growth on long loads: the
            // 2026-12-21 GitHub run was SIGTERM'd by the runner after
            // 27 min with no artifact, consistent with disk pressure
            // from triple-write (heap+WAL+change-log) at 10M rows.
            db.checkpoint().unwrap();
            if rss_limit_kb > 0 && rss > rss_limit_kb {
                println!(
                    "{{\"kind\":\"aborted\",\"rows_loaded\":{},\"rss_kb\":{rss}}}",
                    id - 1
                );
                std::process::exit(3);
            }
        }
    }
    // Final checkpoint so `load` leaves a durable, WAL-truncated
    // database for a separate `verify` process (also covers rows=0,
    // where the loop above never checkpoints).
    db.checkpoint().unwrap();
    let load_secs = started.elapsed().as_secs_f64();
    let rss_after_load = rss_kb();

    if mode == Mode::Load {
        println!(
            "{{\"kind\":\"lazy_load_probe_load\",\"rows\":{rows},\
             \"load_secs\":{load_secs:.3},\"rows_per_s\":{:.1},\
             \"rss_kb\":{rss_after_load},\"disk_mib\":{}}}",
            rows as f64 / load_secs,
            disk_mib(&dir)
        );
        // Exit without reopening: verification is a separate process
        // (`--mode verify`) so its failure cannot lose this result.
        return;
    }

    drop(s);
    drop(db);
    let (count_rows, _open_secs, recovery_secs, _rss) = verify(&dir);
    println!(
        "{{\"kind\":\"lazy_load_probe\",\"rows\":{rows},\"load_secs\":{load_secs:.3},\
         \"load_rows_per_s\":{:.1},\"rss_after_load_kb\":{rss_after_load},\
         \"recovery_reopen_count_secs\":{recovery_secs:.3},\"count_rows\":{count_rows}}}",
        rows as f64 / load_secs
    );
}
