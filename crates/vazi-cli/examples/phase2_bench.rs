//! Phase 2 (Memory & Storage) before/after measurement, embedded API.
//! cargo run --release -p vazi-cli --example phase2_bench
//! Env: VAZI_BENCH_ROWS (default 50000), VAZI_BENCH_DIR.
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
fn dir_bytes(dir: &PathBuf) -> u64 {
    fn walk(d: &PathBuf) -> u64 {
        std::fs::read_dir(d)
            .map(|rd| {
                rd.flatten()
                    .map(|e| {
                        let p = e.path();
                        if p.is_dir() {
                            walk(&p)
                        } else {
                            e.metadata().map(|m| m.len()).unwrap_or(0)
                        }
                    })
                    .sum()
            })
            .unwrap_or(0)
    }
    walk(dir)
}
fn main() {
    let rows: i64 = std::env::var("VAZI_BENCH_ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(50_000);
    let root = PathBuf::from(
        std::env::var("VAZI_BENCH_DIR").unwrap_or_else(|_| "/tmp/vazi-phase2-bench".into()),
    );
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let dir = root.join("db");
    let t = Instant::now();
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute(
        "CREATE TABLE bench (id BIGINT PRIMARY KEY, grp BIGINT, val TEXT, amount BIGINT)",
        &[],
    )
    .unwrap();
    s.execute("CREATE TABLE other (id BIGINT PRIMARY KEY, val TEXT)", &[])
        .unwrap();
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
    // Second table same size: exposes full-chains scans of `bench`.
    let mut id = 1i64;
    while id <= rows {
        let end = (id + 999).min(rows);
        let mut sql = String::from("INSERT INTO other VALUES ");
        for i in id..=end {
            if i > id {
                sql.push(',');
            }
            sql.push_str(&format!("({i},'other-{i}')"));
        }
        s.execute(&sql, &[]).unwrap();
        id = end + 1;
    }
    println!("load_2x{rows}_rows_s={:.3}", t.elapsed().as_secs_f64());
    println!("rss_after_load_kb={}", rss_kb());
    println!("disk_bytes={}", dir_bytes(&dir));

    // Concurrent point readers (4 threads x 2000 PK lookups).
    let t = Instant::now();
    std::thread::scope(|scope| {
        for th in 0..4 {
            let db = &db;
            scope.spawn(move || {
                let mut s = db.session();
                for n in 0..2000i64 {
                    let id = (n * 37 + th * 7919) % rows + 1;
                    let r = s
                        .execute(&format!("SELECT val FROM bench WHERE id={id}"), &[])
                        .unwrap();
                    assert_eq!(r.rows.len(), 1);
                }
            });
        }
    });
    println!(
        "conc_point_read_4x2000_s={:.3} ops_s={:.0}",
        t.elapsed().as_secs_f64(),
        8000.0 / t.elapsed().as_secs_f64()
    );

    // Concurrent full scans of bench while `other` also exists.
    let t = Instant::now();
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let db = &db;
            scope.spawn(move || {
                let mut s = db.session();
                for _ in 0..5 {
                    let r = s.execute("SELECT count(*) FROM bench", &[]).unwrap();
                    assert!(format!("{:?}", r.rows).contains(&rows.to_string()));
                }
            });
        }
    });
    println!("conc_scan_count_4x5_s={:.3}", t.elapsed().as_secs_f64());

    // Concurrent small write txns (4 threads x 250 single-row updates).
    let t = Instant::now();
    std::thread::scope(|scope| {
        for th in 0..4i64 {
            let db = &db;
            scope.spawn(move || {
                let mut s = db.session();
                for n in 0..250i64 {
                    let id = th * 250 + n + 1;
                    s.execute(&format!("UPDATE bench SET amount={} WHERE id={id}", n), &[])
                        .unwrap();
                }
            });
        }
    });
    println!(
        "conc_small_write_4x250_s={:.3} txn_s={:.0}",
        t.elapsed().as_secs_f64(),
        1000.0 / t.elapsed().as_secs_f64()
    );
    println!("disk_bytes_after_writes={}", dir_bytes(&dir));
    println!("rss_before_close_kb={}", rss_kb());
    drop(s);
    drop(db);

    // Reopen (restart) time + RSS.
    let t = Instant::now();
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    let r = s.execute("SELECT count(*) FROM bench", &[]).unwrap();
    assert!(format!("{:?}", r.rows).contains(&rows.to_string()));
    println!("reopen_s={:.3}", t.elapsed().as_secs_f64());
    println!("rss_after_reopen_kb={}", rss_kb());
    println!("disk_bytes_final={}", dir_bytes(&dir));
}
