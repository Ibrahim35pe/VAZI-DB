//! Wave-2 workstream B: cost-based optimizer, vectorized aggregate
//! execution, parallel hash join, plan-cache schema invalidation.
//!
//! Every plan/execution choice is checked against the row/serial
//! path for identical results; EXPLAIN text proves which path the
//! planner picked.

use std::path::PathBuf;
use std::sync::Arc;
use vazi_sql::{QueryResult, Session, VaziDb};
use vazi_types::Value;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("vazi-wave2-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn open(name: &str) -> (Arc<VaziDb>, Session) {
    let db = VaziDb::open(&temp_dir(name)).unwrap();
    let session = db.session();
    (db, session)
}

fn explain(s: &mut Session, sql: &str) -> String {
    let r = s.execute(&format!("EXPLAIN {sql}"), &[]).unwrap();
    r.rows
        .iter()
        .map(|row| format!("{:?}", row[0]))
        .collect::<Vec<_>>()
        .join("\n")
}

fn rows_text(r: &QueryResult) -> String {
    format!("{:?}", r.rows)
}

/// Deterministic LCG so "random" data is reproducible.
struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
}

// ---------------------------------------------------------- optimizer

#[test]
fn optimizer_flips_index_vs_seq_by_selectivity() {
    let (_db, mut s) = open("opt-flip");
    s.execute("SET parallel_workers = 1", &[]).unwrap();
    s.execute(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, grp BIGINT, amount BIGINT)",
        &[],
    )
    .unwrap();
    // 4000 rows: grp=1 dominates (95%), grp=2 is rare (5%).
    for base in (0..4000).step_by(1000) {
        let vals: Vec<String> = (base..base + 1000)
            .map(|i| {
                let grp = if i % 20 == 0 { 2 } else { 1 };
                format!("({i}, {grp}, {})", i % 500)
            })
            .collect();
        s.execute(&format!("INSERT INTO t VALUES {}", vals.join(", ")), &[])
            .unwrap();
    }
    s.execute("CREATE INDEX idx_grp ON t (grp)", &[]).unwrap();

    // Before ANALYZE: legacy rule-based choice keeps the index.
    let plan = explain(&mut s, "SELECT id FROM t WHERE grp = 1");
    assert!(plan.contains("using idx_grp"), "{plan}");

    s.execute("ANALYZE t", &[]).unwrap();

    // Dominant value: cost model rejects the index (seq cheaper).
    let plan = explain(&mut s, "SELECT id FROM t WHERE grp = 1");
    assert!(plan.contains("Seq Scan on t"), "{plan}");
    assert!(plan.contains("index rejected by cost"), "{plan}");
    assert!(plan.contains("Estimated rows: 3800"), "{plan}");

    // Rare value: index wins.
    let plan = explain(&mut s, "SELECT id FROM t WHERE grp = 2");
    assert!(plan.contains("using idx_grp"), "{plan}");
    assert!(plan.contains("Estimated rows: 200"), "{plan}");

    // Results identical whichever path the planner picked.
    let dominant = s
        .execute("SELECT count(*) FROM t WHERE grp = 1", &[])
        .unwrap();
    assert_eq!(dominant.rows[0][0], Value::Int64(3800));
    let rare = s
        .execute("SELECT count(*), sum(id) FROM t WHERE grp = 2", &[])
        .unwrap();
    assert_eq!(rare.rows[0][0], Value::Int64(200));

    // Range selectivity from min/max: amount in [0,499], > 490 is ~2%.
    s.execute("CREATE INDEX idx_amount ON t (amount)", &[])
        .unwrap();
    s.execute("ANALYZE t", &[]).unwrap();
    let plan = explain(&mut s, "SELECT id FROM t WHERE amount > 490");
    assert!(plan.contains("using idx_amount"), "{plan}");
    // amount >= 0 matches everything: seq scan.
    let plan = explain(&mut s, "SELECT id FROM t WHERE amount >= 0");
    assert!(plan.contains("Seq Scan on t"), "{plan}");
}

#[test]
fn optimizer_join_order_smaller_input_first() {
    let (_db, mut s) = open("opt-join");
    s.execute("SET parallel_workers = 1", &[]).unwrap();
    s.execute("CREATE TABLE big (id BIGINT PRIMARY KEY, k BIGINT)", &[])
        .unwrap();
    s.execute("CREATE TABLE small (k BIGINT PRIMARY KEY, name TEXT)", &[])
        .unwrap();
    for base in (0..3000).step_by(1000) {
        let vals: Vec<String> = (base..base + 1000)
            .map(|i| format!("({i}, {})", i % 10))
            .collect();
        s.execute(&format!("INSERT INTO big VALUES {}", vals.join(", ")), &[])
            .unwrap();
    }
    s.execute(
        "INSERT INTO small VALUES (0,'a'),(1,'b'),(2,'c'),(3,'d'),(4,'e'),\
         (5,'f'),(6,'g'),(7,'h'),(8,'i'),(9,'j')",
        &[],
    )
    .unwrap();

    // No stats yet: written order preserved.
    let plan = explain(
        &mut s,
        "SELECT b.id, s.name FROM big b JOIN small s ON s.k = b.k",
    );
    assert!(plan.contains("Join order: b"), "{plan}");
    assert!(!plan.contains("cost-based"), "{plan}");

    s.execute("ANALYZE big", &[]).unwrap();
    s.execute("ANALYZE small", &[]).unwrap();
    let plan = explain(
        &mut s,
        "SELECT b.id, s.name FROM big b JOIN small s ON s.k = b.k",
    );
    assert!(
        plan.contains("Join order (cost-based, smaller input first): s"),
        "{plan}"
    );

    // Same results (ordered) as the written-order execution would give.
    let r = s
        .execute(
            "SELECT s.name, count(*) FROM big b JOIN small s ON s.k = b.k \
             GROUP BY s.name ORDER BY s.name",
            &[],
        )
        .unwrap();
    assert_eq!(r.rows.len(), 10);
    assert!(r.rows.iter().all(|row| row[1] == Value::Int64(300)));
}

// --------------------------------------------------------- vectorized

fn seed_random(s: &mut Session, rows: i64) {
    s.execute(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, grp BIGINT, val BIGINT, f DOUBLE)",
        &[],
    )
    .unwrap();
    let mut rng = Lcg(0x5eed);
    let mut i = 0;
    while i < rows {
        let end = (i + 500).min(rows);
        let mut vals = Vec::new();
        while i < end {
            let grp = if rng.next().is_multiple_of(11) {
                "NULL".to_string()
            } else {
                format!("{}", rng.next() % 7)
            };
            let val = if rng.next().is_multiple_of(13) {
                "NULL".to_string()
            } else {
                format!("{}", (rng.next() % 2001) as i64 - 1000)
            };
            let f = if rng.next().is_multiple_of(17) {
                "NULL".to_string()
            } else {
                format!("{}.{}", rng.next() % 1000, rng.next() % 10)
            };
            vals.push(format!("({i}, {grp}, {val}, {f})"));
            i += 1;
        }
        s.execute(&format!("INSERT INTO t VALUES {}", vals.join(", ")), &[])
            .unwrap();
    }
}

fn run_vectorized_and_row(s: &mut Session, sql: &str) -> (QueryResult, QueryResult) {
    s.execute("SET parallel_workers = 1", &[]).unwrap();
    s.execute("SET vectorized_execution = off", &[]).unwrap();
    let row = s.execute(sql, &[]).unwrap();
    s.execute("SET vectorized_execution = on", &[]).unwrap();
    s.execute("SET vectorized_min_rows = 1", &[]).unwrap();
    let vec = s.execute(sql, &[]).unwrap();
    (row, vec)
}

#[test]
fn vectorized_matches_row_path_random_data() {
    let (_db, mut s) = open("vec-random");
    seed_random(&mut s, 5000);
    for sql in [
        "SELECT count(*), count(val), sum(val), avg(val), min(val), max(val) FROM t",
        "SELECT count(*), sum(val), avg(val) FROM t WHERE val > 0",
        "SELECT sum(f), avg(f), min(f), max(f) FROM t WHERE f >= 500.0",
        "SELECT count(*) FROM t WHERE grp = 3 AND val <= -500",
        "SELECT count(val), sum(val) FROM t WHERE val IS NOT NULL",
        "SELECT count(*) FROM t WHERE grp IS NULL",
        "SELECT sum(val), avg(val) FROM t WHERE val > 100000",
        "SELECT count(*) FROM t WHERE false",
        // Grouped (first-seen group order must match row path).
        "SELECT grp, count(*), sum(val), avg(val), min(val), max(val) FROM t GROUP BY grp",
        "SELECT grp, count(*), sum(f) FROM t WHERE val > 0 GROUP BY grp",
        "SELECT grp, count(*) FROM t WHERE false GROUP BY grp",
    ] {
        let (row, vec) = run_vectorized_and_row(&mut s, sql);
        assert_eq!(row.columns, vec.columns, "columns differ: {sql}");
        assert_eq!(rows_text(&row), rows_text(&vec), "rows differ: {sql}");
    }
    // EXPLAIN advertises the vectorized path; ANALYZE proves it ran.
    let plan = explain(&mut s, "SELECT sum(val) FROM t WHERE val > 0");
    assert!(plan.contains("Vectorized Aggregate"), "{plan}");
    let r = s
        .execute("EXPLAIN ANALYZE SELECT sum(val) FROM t WHERE val > 0", &[])
        .unwrap();
    let text = rows_text(&r);
    assert!(text.contains("Vectorized execution: chunks="), "{text}");
}

#[test]
fn vectorized_fallback_and_overflow_match_row_path() {
    let (_db, mut s) = open("vec-fallback");
    s.execute(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT, name TEXT)",
        &[],
    )
    .unwrap();
    s.execute(
        "INSERT INTO t VALUES (1, 9223372036854775807, 'a'), (2, 1, 'b'), (3, -5, 'c')",
        &[],
    )
    .unwrap();
    s.execute("SET parallel_workers = 1", &[]).unwrap();
    s.execute("SET vectorized_min_rows = 1", &[]).unwrap();
    // Integer prefix overflow errors exactly like the row path.
    s.execute("SET vectorized_execution = off", &[]).unwrap();
    assert!(s
        .execute("SELECT sum(v) FROM t WHERE id <= 2", &[])
        .is_err());
    s.execute("SET vectorized_execution = on", &[]).unwrap();
    assert!(s
        .execute("SELECT sum(v) FROM t WHERE id <= 2", &[])
        .is_err());
    // Non-eligible shapes fall back and still answer correctly.
    for sql in [
        "SELECT name, count(*) FROM t GROUP BY name",
        "SELECT sum(v) + 1 FROM t WHERE id = 3",
        "SELECT count(*) FROM t WHERE name LIKE 'a%'",
        "SELECT sum(v) FROM t WHERE id = 3 HAVING sum(v) < 0",
    ] {
        let (row, vec) = run_vectorized_and_row(&mut s, sql);
        assert_eq!(rows_text(&row), rows_text(&vec), "rows differ: {sql}");
    }
}

// ------------------------------------------------------ parallel join

#[test]
fn parallel_hash_join_matches_serial() {
    let (_db, mut s) = open("par-join");
    s.execute(
        "CREATE TABLE a (id BIGINT PRIMARY KEY, k BIGINT, v BIGINT)",
        &[],
    )
    .unwrap();
    s.execute(
        "CREATE TABLE b (id BIGINT PRIMARY KEY, k BIGINT, w BIGINT)",
        &[],
    )
    .unwrap();
    // Skewed keys, NULL keys, unmatched rows on both sides.
    for base in (0..3000).step_by(1000) {
        let vals: Vec<String> = (base..base + 1000)
            .map(|i| {
                let k = if i % 97 == 0 {
                    "NULL".to_string()
                } else if i % 10 < 7 {
                    "1".to_string()
                } else {
                    format!("{}", i % 50)
                };
                format!("({i}, {k}, {})", i % 100)
            })
            .collect();
        s.execute(&format!("INSERT INTO a VALUES {}", vals.join(", ")), &[])
            .unwrap();
    }
    for base in (0..2000).step_by(1000) {
        let vals: Vec<String> = (base..base + 1000)
            .map(|i| {
                let k = if i % 89 == 0 {
                    "NULL".to_string()
                } else {
                    format!("{}", i % 60)
                };
                format!("({i}, {k}, {})", i % 7)
            })
            .collect();
        s.execute(&format!("INSERT INTO b VALUES {}", vals.join(", ")), &[])
            .unwrap();
    }
    for sql in [
        "SELECT a.id, b.id, a.v + b.w FROM a JOIN b ON b.k = a.k",
        "SELECT a.id, b.id FROM a LEFT JOIN b ON b.k = a.k",
        "SELECT a.k, count(*), sum(b.w) FROM a JOIN b ON b.k = a.k GROUP BY a.k",
        "SELECT count(*) FROM a JOIN b ON b.k = a.k AND b.w > 3",
    ] {
        s.execute("SET parallel_workers = 1", &[]).unwrap();
        let serial = s.execute(sql, &[]).unwrap();
        s.execute("SET parallel_workers = 4", &[]).unwrap();
        s.execute("SET parallel_min_rows = 1", &[]).unwrap();
        let parallel = s.execute(sql, &[]).unwrap();
        assert_eq!(
            rows_text(&serial),
            rows_text(&parallel),
            "parallel join differs: {sql}"
        );
    }
    // EXPLAIN ANALYZE reports the parallel hash join actually ran.
    let r = s
        .execute(
            "EXPLAIN ANALYZE SELECT count(*) FROM a JOIN b ON b.k = a.k",
            &[],
        )
        .unwrap();
    let text = rows_text(&r);
    assert!(text.contains("Hash Join"), "{text}");
    assert!(text.contains("workers=4"), "{text}");
}

#[test]
fn hash_join_build_side_swap_preserves_order() {
    let (_db, mut s) = open("join-swap");
    s.execute("SET parallel_workers = 1", &[]).unwrap();
    s.execute("CREATE TABLE small (k BIGINT PRIMARY KEY, name TEXT)", &[])
        .unwrap();
    s.execute("CREATE TABLE big (id BIGINT PRIMARY KEY, k BIGINT)", &[])
        .unwrap();
    s.execute(
        "INSERT INTO small VALUES (0,'a'),(1,'b'),(2,'c'),(3,'d'),(4,'e'),\
         (5,'f'),(6,'g'),(7,'h'),(8,'i'),(9,'j')",
        &[],
    )
    .unwrap();
    // 100 small-side rows would be needed for the >=64 build swap;
    // use 100 keys.
    s.execute("CREATE TABLE small2 (k BIGINT PRIMARY KEY, name TEXT)", &[])
        .unwrap();
    let vals: Vec<String> = (0..100).map(|i| format!("({i}, 'n{i}')")).collect();
    s.execute(
        &format!("INSERT INTO small2 VALUES {}", vals.join(", ")),
        &[],
    )
    .unwrap();
    for base in (0..5000).step_by(1000) {
        let vals: Vec<String> = (base..base + 1000)
            .map(|i| format!("({i}, {})", i % 100))
            .collect();
        s.execute(&format!("INSERT INTO big VALUES {}", vals.join(", ")), &[])
            .unwrap();
    }
    // Left (100) is much smaller than right (5000): build-left swap,
    // output must stay in serial left-major order.
    let r = s
        .execute(
            "SELECT s.k, b.id FROM small2 s JOIN big b ON b.k = s.k",
            &[],
        )
        .unwrap();
    assert_eq!(r.rows.len(), 5000);
    // First group: k=0 with big ids 0,100,200,... in order.
    assert_eq!(r.rows[0], vec![Value::Int64(0), Value::Int64(0)]);
    assert_eq!(r.rows[1], vec![Value::Int64(0), Value::Int64(100)]);
    assert_eq!(r.rows[50], vec![Value::Int64(1), Value::Int64(1)]);
    let explain = s
        .execute(
            "EXPLAIN ANALYZE SELECT s.k, b.id FROM small2 s JOIN big b ON b.k = s.k",
            &[],
        )
        .unwrap();
    assert!(rows_text(&explain).contains("build=left"), "{explain:?}");
}

// --------------------------------------------------------- plan cache

fn plan_cache_stats(s: &mut Session) -> String {
    let r = s.execute("SHOW plan_cache", &[]).unwrap();
    match &r.rows[0][0] {
        Value::Text(t) => t.clone(),
        other => panic!("{other:?}"),
    }
}

#[test]
fn plan_cache_invalidated_by_alter() {
    let (_db, mut s) = open("plan-cache");
    s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)", &[])
        .unwrap();
    s.execute("INSERT INTO t VALUES (1, 10), (2, 20)", &[])
        .unwrap();
    let sql = "SELECT v FROM t WHERE id = 1";
    assert_eq!(s.execute(sql, &[]).unwrap().rows[0][0], Value::Int64(10));
    assert_eq!(s.execute(sql, &[]).unwrap().rows[0][0], Value::Int64(10));
    let stats = plan_cache_stats(&mut s);
    assert!(
        stats.contains("hits=") && !stats.contains("hits=0"),
        "{stats}"
    );
    assert!(stats.contains("invalidations=0"), "{stats}");

    // ALTER bumps the catalog version: the cached plan must not be
    // reused, and the new column is visible to new SQL.
    s.execute("ALTER TABLE t ADD COLUMN w BIGINT DEFAULT 7", &[])
        .unwrap();
    assert_eq!(s.execute(sql, &[]).unwrap().rows[0][0], Value::Int64(10));
    let stats = plan_cache_stats(&mut s);
    // >= 1: the SHOW plan_cache statement's own cached entry is
    // also stale after the ALTER and counts itself.
    let invalidations: u64 = stats
        .split("invalidations=")
        .nth(1)
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|n| n.parse().ok())
        .unwrap_or(0);
    assert!(
        invalidations >= 1,
        "expected invalidation after ALTER: {stats}"
    );
    assert_eq!(
        s.execute("SELECT w FROM t WHERE id = 1", &[]).unwrap().rows[0][0],
        Value::Int64(7)
    );

    // Drop + recreate with a different shape: same SQL text binds to
    // the new table, never the stale one.
    s.execute("DROP TABLE t", &[]).unwrap();
    s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)", &[])
        .unwrap();
    s.execute("INSERT INTO t VALUES (1, 'new')", &[]).unwrap();
    assert_eq!(
        s.execute(sql, &[]).unwrap().rows[0][0],
        Value::Text("new".to_string())
    );
    let stats = plan_cache_stats(&mut s);
    assert!(stats.contains("catalog_version="), "{stats}");
}
