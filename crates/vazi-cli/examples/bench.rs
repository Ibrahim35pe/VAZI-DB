//! Vazi DB Phase 13 benchmarks (embedded API, release build).
//! Run via benchmarks/run.sh. Prints a Markdown table of measured numbers.
//! Workload: 100k rows, then point read/write percentiles, range scan,
//! transaction throughput, index build, compat-runtime overhead
//! (pinned old vs new revision), and crash-recovery reopen time.

use std::path::PathBuf;
use std::time::Instant;
use vazi_core::RevisionId;
use vazi_sql::compat::ConnectOptions;
use vazi_sql::VaziDb;

fn pct(sorted: &[f64], p: f64) -> f64 {
    let idx = ((sorted.len() as f64) * p).ceil() as usize;
    sorted[idx.saturating_sub(1).min(sorted.len() - 1)]
}

fn lcg(state: &mut u64) -> u64 {
    *state = state
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *state >> 33
}

fn main() {
    let rows: i64 = std::env::var("VAZI_BENCH_ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100_000);
    let root =
        PathBuf::from(std::env::var("VAZI_BENCH_DIR").unwrap_or_else(|_| "/tmp/vazi-bench".into()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let dir = root.join("db");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute(
        "CREATE TABLE bench (id BIGINT PRIMARY KEY, grp BIGINT, val TEXT, amount BIGINT)",
        &[],
    )
    .unwrap();

    // Bulk load: multi-row INSERT, 1000 rows per statement/transaction.
    let t0 = Instant::now();
    let mut id = 1i64;
    while id <= rows {
        let end = (id + 999).min(rows);
        let mut sql = String::from("INSERT INTO bench VALUES ");
        for i in id..=end {
            if i > id {
                sql.push(',');
            }
            sql.push_str(&format!(
                "({i},{},'value-{i}',{})",
                i % 1000,
                i * 7 % 100000
            ));
        }
        s.execute(&sql, &[]).unwrap();
        id = end + 1;
    }
    let load_secs = t0.elapsed().as_secs_f64();
    println!(
        "| bulk load ({rows} rows, 1000/txn) | {:.2} s ({:.0} rows/s) |",
        load_secs,
        rows as f64 / load_secs
    );

    // Index build on the loaded table (in-memory B+Tree; definition persisted).
    let t0 = Instant::now();
    s.execute("CREATE INDEX idx_bench_grp ON bench (grp)", &[])
        .unwrap();
    println!(
        "| index build CREATE INDEX grp ({rows} rows) | {:.1} ms |",
        t0.elapsed().as_secs_f64() * 1000.0
    );

    // Point reads by PK.
    let mut rng = 0x1234_5678u64;
    let mut lat = Vec::new();
    for _ in 0..2000 {
        let id = (lcg(&mut rng) % rows as u64) as i64 + 1;
        let t0 = Instant::now();
        let r = s
            .execute(
                &format!("SELECT val, amount FROM bench WHERE id = {id}"),
                &[],
            )
            .unwrap();
        assert_eq!(r.rows.len(), 1);
        lat.push(t0.elapsed().as_secs_f64() * 1e6);
    }
    lat.sort_by(|a, b| a.partial_cmp(b).unwrap());
    println!(
        "| point read p50 / p95 (PK, n=2000) | {:.1} µs / {:.1} µs |",
        pct(&lat, 0.50),
        pct(&lat, 0.95)
    );

    // Point writes (autocommit UPDATE, WAL fsync per commit).
    let mut lat = Vec::new();
    for _ in 0..1000 {
        let id = (lcg(&mut rng) % rows as u64) as i64 + 1;
        let t0 = Instant::now();
        s.execute(
            &format!("UPDATE bench SET amount = amount + 1 WHERE id = {id}"),
            &[],
        )
        .unwrap();
        lat.push(t0.elapsed().as_secs_f64() * 1e6);
    }
    lat.sort_by(|a, b| a.partial_cmp(b).unwrap());
    println!(
        "| point write p50 / p95 (autocommit UPDATE+fsync, n=1000) | {:.1} µs / {:.1} µs |",
        pct(&lat, 0.50),
        pct(&lat, 0.95)
    );

    // Range scan returning 10k rows.
    let t0 = Instant::now();
    let mut total = 0usize;
    for _ in 0..20 {
        let lo = rows / 2 + 1;
        let hi = (lo + 9999).min(rows);
        let r = s
            .execute(
                &format!("SELECT id, val FROM bench WHERE id >= {lo} AND id <= {hi}"),
                &[],
            )
            .unwrap();
        total += r.rows.len();
    }
    assert_eq!(total, 20 * (10_000.min(rows / 2) as usize));
    println!(
        "| range scan 10k rows (avg of 20) | {:.2} ms |",
        t0.elapsed().as_secs_f64() * 1000.0 / 20.0
    );

    // Single-row transaction throughput (BEGIN/INSERT/COMMIT, fsync each).
    let txns = 500i64;
    let t0 = Instant::now();
    for i in 0..txns {
        s.execute("BEGIN", &[]).unwrap();
        s.execute(
            &format!("INSERT INTO bench VALUES ({},1,'txn',1)", rows + 1 + i),
            &[],
        )
        .unwrap();
        s.execute("COMMIT", &[]).unwrap();
    }
    let secs = t0.elapsed().as_secs_f64();
    println!(
        "| txn throughput (1-row BEGIN/INSERT/COMMIT, n={txns}) | {:.0} txn/s |",
        txns as f64 / secs
    );

    // Recovery: drop without checkpoint, reopen (WAL replay + index rebuild).
    let wal_bytes = std::fs::metadata(dir.join("wal.log"))
        .map(|m| m.len())
        .unwrap_or(0);
    drop(s);
    drop(db);
    let t0 = Instant::now();
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    let r = s.execute("SELECT COUNT(*) FROM bench", &[]).unwrap();
    let recovery_ms = t0.elapsed().as_secs_f64() * 1000.0;
    println!(
        "| recovery reopen+count (WAL {} bytes, rows {:?}) | {:.1} ms |",
        wal_bytes, r.rows[0][0], recovery_ms
    );
    drop(s);
    drop(db);

    // Compat overhead: pinned rev1 (price_cents) vs rev2 (price Money)
    // point reads after a real migration, 10k rows.
    let cdir = root.join("compat");
    let db = VaziDb::open(&cdir).unwrap();
    {
        let mut s = db.session();
        s.execute(
            "CREATE TABLE products (id BIGINT PRIMARY KEY, price_cents BIGINT)",
            &[],
        )
        .unwrap();
        let mut id = 1i64;
        while id <= 10_000 {
            let end = (id + 999).min(10_000);
            let mut sql = String::from("INSERT INTO products VALUES ");
            for i in id..=end {
                if i > id {
                    sql.push(',');
                }
                sql.push_str(&format!("({i},{})", 1000 + i));
            }
            s.execute(&sql, &[]).unwrap();
            id = end + 1;
        }
        s.disconnect();
    }
    let manifest = r#"
id: bench-price-money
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
    let mid = db.create_migration(manifest).unwrap();
    assert!(db.validate_migration(&mid).unwrap().ok);
    db.stage_migration(&mid, None).unwrap();
    db.activate_migration(&mid).unwrap();
    let bench_reads = |revision: u64, column: &str| -> f64 {
        let mut session = db
            .connect(
                ConnectOptions::new("bench", "0.1.0")
                    .database(db.database_name())
                    .revision(RevisionId(revision)),
            )
            .unwrap();
        let mut rng = 0x99u64;
        let t0 = Instant::now();
        for _ in 0..2000 {
            let id = (lcg(&mut rng) % 10_000) as i64 + 1;
            let r = session
                .execute(
                    &format!("SELECT {column} FROM products WHERE id = {id}"),
                    &[],
                )
                .unwrap();
            assert_eq!(r.rows.len(), 1);
        }
        let us = t0.elapsed().as_secs_f64() * 1e6 / 2000.0;
        session.disconnect();
        us
    };
    let new_us = bench_reads(2, "price");
    let old_us = bench_reads(1, "price_cents");
    println!("| compat point read avg rev2 (new) vs rev1 (pinned old, projected) | {:.1} µs vs {:.1} µs ({:+.1}%) |",
        new_us, old_us, (old_us / new_us - 1.0) * 100.0);
}
