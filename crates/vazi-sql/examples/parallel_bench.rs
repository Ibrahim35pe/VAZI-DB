//! Parallel vs serial benchmark for `docs/PARALLEL_QUERY.md`.
//!
//! Usage: cargo run --release -p vazi-sql --example parallel_bench [rows]
//! Seeds a deterministic table, verifies parallel results are
//! identical to serial, then reports median wall times.

use std::time::Instant;
use vazi_sql::VaziDb;

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(|a, b| a.partial_cmp(b).unwrap());
    values[values.len() / 2]
}

fn main() {
    let rows: i64 = std::env::args()
        .nth(1)
        .and_then(|a| a.parse().ok())
        .unwrap_or(200_000);
    let reuse = std::env::var("VAZI_BENCH_DIR").ok();
    let dir = match &reuse {
        Some(dir) => std::path::PathBuf::from(dir),
        None => std::env::temp_dir().join(format!("vazi-parallel-bench-{}", std::process::id())),
    };
    if reuse.is_none() {
        let _ = std::fs::remove_dir_all(&dir);
    }
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    let already_seeded = s
        .execute("SELECT count(*) FROM t", &[])
        .map(|r| format!("{:?}", r.rows).contains(&rows.to_string()))
        .unwrap_or(false);
    if already_seeded {
        println!("reusing seeded table with {rows} rows in {}", dir.display());
    } else {
        s.execute(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, grp INT, val BIGINT, f DOUBLE, name TEXT)",
            &[],
        )
        .unwrap();
        let seed_start = Instant::now();
        let mut i = 0;
        while i < rows {
            let mut sql = String::from("INSERT INTO t VALUES ");
            let end = (i + 1000).min(rows);
            let mut first = true;
            while i < end {
                if !first {
                    sql.push(',');
                }
                first = false;
                sql.push_str(&format!(
                    "({i}, {}, {}, {}.{}, 'name-{}')",
                    i % 100,
                    (i * 7919) % 2001 - 1000,
                    (i * 31) % 1000,
                    (i * 7) % 10,
                    i % 1000
                ));
                i += 1;
            }
            s.execute(&sql, &[]).unwrap();
        }
        println!(
            "seeded {rows} rows in {:.1}s; available_parallelism={}",
            seed_start.elapsed().as_secs_f64(),
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(0)
        );
    }

    let queries = [
        (
            "group_by_100_partial_agg",
            "SELECT grp, count(*), sum(val), avg(val) FROM t GROUP BY grp",
        ),
        (
            "single_agg_filter",
            "SELECT count(*), sum(val), avg(val), min(val), max(val) FROM t WHERE val > 0",
        ),
        (
            "filter_project_sort_limit",
            "SELECT id, val * 2 FROM t WHERE val > 900 ORDER BY val DESC, id LIMIT 100",
        ),
        (
            "group_by_float_sum_fallback",
            "SELECT grp, sum(f), avg(f) FROM t GROUP BY grp",
        ),
        (
            "filter_count_text",
            "SELECT count(*) FROM t WHERE name LIKE 'name-99%' AND val > 0",
        ),
    ];

    for (name, sql) in queries {
        // Correctness first: parallel must equal serial exactly.
        s.execute("SET parallel_workers = 1", &[]).unwrap();
        let serial = s.execute(sql, &[]).unwrap();
        s.execute("SET parallel_workers = 4", &[]).unwrap();
        let parallel = s.execute(sql, &[]).unwrap();
        assert_eq!(
            format!("{:?}", serial.rows),
            format!("{:?}", parallel.rows),
            "parallel result differs for {name}"
        );

        // Interleaved rounds (serial/2/4 in rotation) so machine
        // load drift affects every configuration alike; medians of 7.
        for workers in [1usize, 2, 4] {
            s.execute(&format!("SET parallel_workers = {workers}"), &[])
                .unwrap();
            s.execute(sql, &[]).unwrap();
        }
        let mut times: std::collections::HashMap<usize, Vec<f64>> = Default::default();
        for _ in 0..7 {
            for workers in [1usize, 2, 4] {
                s.execute(&format!("SET parallel_workers = {workers}"), &[])
                    .unwrap();
                let start = Instant::now();
                let result = s.execute(sql, &[]).unwrap();
                times
                    .entry(workers)
                    .or_default()
                    .push(start.elapsed().as_secs_f64() * 1000.0);
                std::hint::black_box(result.rows.len());
            }
        }
        let serial_ms = median(times[&1].clone());
        let mut line = format!(
            "{name}: rows_out={} serial={serial_ms:.2}ms",
            serial.rows.len()
        );
        for workers in [2usize, 4] {
            let ms = median(times[&workers].clone());
            line.push_str(&format!(
                " workers{workers}={ms:.2}ms ({:.2}x)",
                serial_ms / ms
            ));
        }
        println!("{line}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}
