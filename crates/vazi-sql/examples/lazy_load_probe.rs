//! Load-only memory probe for lazy versions: deterministic bulk
//! load (same `items` shape as perf_suite), RSS checkpoints, then
//! drop + reopen + COUNT. Used for the 10M attempt where the full
//! perf suite's analytic workloads would dominate wall time; this
//! measures load/RSS/recovery only and says so in its output.
//!
//! Usage: cargo run --release -p vazi-sql --example lazy_load_probe --
//!     --rows 10000000 --dir ~/workspace/vazi-lazy-10m
//! `--dir` is deleted and recreated. RSS guard via
//! VAZI_PERF_RSS_LIMIT_KB (0 = no limit), checked per batch.

use std::path::PathBuf;
use std::time::Instant;
use vazi_sql::VaziDb;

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

fn main() {
    let mut rows: i64 = 1_000_000;
    let mut batch: i64 = 1000;
    let mut checkpoint_every: i64 = 500_000;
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
            "--dir" => dir = Some(PathBuf::from(args.next().expect("--dir value"))),
            other => panic!("unknown argument: {other}"),
        }
    }
    assert!(batch > 0 && checkpoint_every > 0);
    let dir = dir.expect("--dir PATH is required");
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
            let disk_bytes: u64 = std::fs::read_dir(&dir)
                .map(|entries| {
                    entries
                        .filter_map(|e| e.ok())
                        .filter_map(|e| e.metadata().ok())
                        .map(|m| m.len())
                        .sum()
                })
                .unwrap_or(0);
            eprintln!(
                "[probe] load {}/{} rows RSS {} kB disk {} MiB elapsed {:.1}s",
                id - 1,
                rows,
                rss,
                disk_bytes / (1024 * 1024),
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
    let load_secs = started.elapsed().as_secs_f64();
    let rss_after_load = rss_kb();
    drop(s);
    drop(db);
    let reopen_started = Instant::now();
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    let result = s.execute("SELECT COUNT(*) FROM items", &[]).unwrap();
    let recovery_secs = reopen_started.elapsed().as_secs_f64();
    println!(
        "{{\"kind\":\"lazy_load_probe\",\"rows\":{rows},\"load_secs\":{load_secs:.3},\
         \"load_rows_per_s\":{:.1},\"rss_after_load_kb\":{rss_after_load},\
         \"recovery_reopen_count_secs\":{recovery_secs:.3},\"count_rows\":{}}}",
        rows as f64 / load_secs,
        result.rows.len()
    );
}
