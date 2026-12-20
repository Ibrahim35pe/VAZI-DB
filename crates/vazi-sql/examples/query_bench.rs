//! Embedded query-engine benchmark (wave-2 workstream B).
//!
//! Usage: cargo run --release -p vazi-sql --example query_bench [rows]
//! Seeds items/grps like benchmarks/compare_sqlite.py (20k rows,
//! 100 groups, index on grp), then reports median wall times for
//! point read (parameterised, plan-cache warm), insert batch,
//! filtered aggregate, GROUP BY aggregate and hash join. Serial
//! (parallel_workers=1) unless noted, so numbers isolate the
//! executor, not thread count. Correctness is asserted against
//! closed-form expectations before timing.

use std::time::Instant;
use vazi_sql::VaziDb;
use vazi_types::Value;

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(|a, b| a.partial_cmp(b).unwrap());
    values[values.len() / 2]
}

fn bench<F: FnMut() -> usize>(name: &str, ops_per_run: usize, runs: usize, mut f: F) {
    // Warmup.
    let _ = f();
    let mut times = Vec::new();
    for _ in 0..runs {
        let start = Instant::now();
        let n = f();
        times.push(start.elapsed().as_secs_f64() * 1000.0);
        std::hint::black_box(n);
    }
    let ms = median(times);
    println!(
        "{name}: {ms:.2} ms/run, {:.0} ops/s",
        ops_per_run as f64 / (ms / 1000.0)
    );
}

fn main() {
    let rows: i64 = std::env::args()
        .nth(1)
        .and_then(|a| a.parse().ok())
        .unwrap_or(20_000);
    let dir = std::env::temp_dir().join(format!("vazi-query-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute("SET parallel_workers = 1", &[]).unwrap();
    s.execute(
        "CREATE TABLE items (id BIGINT PRIMARY KEY, grp BIGINT, label TEXT, amount BIGINT)",
        &[],
    )
    .unwrap();
    s.execute("CREATE TABLE grps (grp BIGINT PRIMARY KEY, name TEXT)", &[])
        .unwrap();
    s.execute(
        &format!(
            "INSERT INTO grps VALUES {}",
            (0..100)
                .map(|g| format!("({g}, 'group-{g}')"))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        &[],
    )
    .unwrap();
    let seed = Instant::now();
    for base in (1..=rows).step_by(1000) {
        let end = (base + 999).min(rows);
        let vals: Vec<String> = (base..=end)
            .map(|i| format!("({i}, {}, 'value-{i}', {})", i % 100, (i * 7) % 100_000))
            .collect();
        s.execute(
            &format!("INSERT INTO items VALUES {}", vals.join(", ")),
            &[],
        )
        .unwrap();
    }
    println!("seeded {rows} rows in {:.2}s", seed.elapsed().as_secs_f64());
    s.execute("CREATE INDEX items_grp ON items (grp)", &[])
        .unwrap();
    s.execute("ANALYZE items", &[]).unwrap();

    // Correctness spot-checks (closed form).
    let r = s
        .execute("SELECT count(*), sum(amount) FROM items", &[])
        .unwrap();
    let expect_sum: i64 = (1..=rows).map(|i| (i * 7) % 100_000).sum();
    assert_eq!(r.rows[0][0], Value::Int64(rows), "count mismatch");
    assert_eq!(r.rows[0][1], Value::Int64(expect_sum), "sum mismatch");

    // Point read by PK, parameterised (plan cache + index path).
    bench("point_read_pk x2000", 2000, 5, || {
        let mut n = 0;
        for i in 0..2000i64 {
            let id = (i * 37) % rows + 1;
            let r = s
                .execute(
                    "SELECT id, grp, label, amount FROM items WHERE id = $1",
                    &[Value::Int64(id)],
                )
                .unwrap();
            n += r.rows.len();
        }
        n
    });

    // Filtered aggregate (vectorized-path candidate).
    bench("agg_filter sum/count/avg amount>50000 x20", 20, 5, || {
        let mut n = 0;
        for _ in 0..20 {
            let r = s
                .execute(
                    "SELECT count(*), sum(amount), avg(amount) FROM items WHERE amount > 50000",
                    &[],
                )
                .unwrap();
            n += r.rows.len();
        }
        n
    });

    // GROUP BY aggregate.
    bench("agg_group_by grp count/sum x20", 20, 5, || {
        let mut n = 0;
        for _ in 0..20 {
            let r = s
                .execute(
                    "SELECT grp, count(*), sum(amount) FROM items GROUP BY grp",
                    &[],
                )
                .unwrap();
            n += r.rows.len();
        }
        n
    });

    // Hash join + GROUP BY (compare_sqlite workload shape).
    bench("join_group_by items-grps x10", 10, 5, || {
        let mut n = 0;
        for _ in 0..10 {
            let r = s
                .execute(
                    "SELECT g.name, count(*), sum(i.amount) FROM items i \
                     JOIN grps g ON g.grp = i.grp GROUP BY g.name",
                    &[],
                )
                .unwrap();
            n += r.rows.len();
        }
        n
    });

    // Range scan returning 1000 rows.
    bench("range_scan 1000 rows x20", 20, 5, || {
        let mut n = 0;
        for _ in 0..20 {
            let r = s
                .execute(
                    "SELECT id, grp, label, amount FROM items WHERE id > 1000 AND id <= 2000",
                    &[],
                )
                .unwrap();
            n += r.rows.len();
        }
        n
    });

    // Vectorized vs row path, same aggregate (serial workers).
    s.execute("SET vectorized_execution = off", &[]).unwrap();
    bench("agg_filter ROW path x20", 20, 5, || {
        let mut n = 0;
        for _ in 0..20 {
            let r = s
                .execute(
                    "SELECT count(*), sum(amount), avg(amount) FROM items WHERE amount > 50000",
                    &[],
                )
                .unwrap();
            n += r.rows.len();
        }
        n
    });
    s.execute("SET vectorized_execution = on", &[]).unwrap();
    bench("agg_filter VECTORIZED path x20", 20, 5, || {
        let mut n = 0;
        for _ in 0..20 {
            let r = s
                .execute(
                    "SELECT count(*), sum(amount), avg(amount) FROM items WHERE amount > 50000",
                    &[],
                )
                .unwrap();
            n += r.rows.len();
        }
        n
    });

    // Parallel hash join vs serial (join+group-by shape).
    s.execute("SET parallel_workers = 4", &[]).unwrap();
    s.execute("SET parallel_min_rows = 1000", &[]).unwrap();
    bench("join_group_by PARALLEL workers=4 x10", 10, 5, || {
        let mut n = 0;
        for _ in 0..10 {
            let r = s
                .execute(
                    "SELECT g.name, count(*), sum(i.amount) FROM items i \
                     JOIN grps g ON g.grp = i.grp GROUP BY g.name",
                    &[],
                )
                .unwrap();
            n += r.rows.len();
        }
        n
    });
    s.execute("SET parallel_workers = 1", &[]).unwrap();

    // Insert batch: fresh table each run, 1000-row INSERTs.
    let mut run = 0;
    bench(
        "insert_batch 10000 rows (1000-row INSERTs)",
        10_000,
        3,
        || {
            run += 1;
            let table = format!("bench_ins_{run}");
            s.execute(
            &format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, grp BIGINT, label TEXT, amount BIGINT)"
            ),
            &[],
        )
        .unwrap();
            for base in (1..=10_000i64).step_by(1000) {
                let vals: Vec<String> = (base..base + 1000)
                    .map(|i| format!("({i}, {}, 'value-{i}', {})", i % 100, (i * 7) % 100_000))
                    .collect();
                s.execute(
                    &format!("INSERT INTO {table} VALUES {}", vals.join(", ")),
                    &[],
                )
                .unwrap();
            }
            10_000
        },
    );

    let _ = std::fs::remove_dir_all(&dir);
}
