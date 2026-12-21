//! Parallel query execution: results must be byte-identical to the
//! serial executor (same rows, same order, same value representations)
//! across aggregates, GROUP BY, filters, empty/skewed data, and error
//! cases. Serial = `SET parallel_workers = 1`; parallel forces the
//! threshold down so small tables still split into many chunks.

use std::path::PathBuf;
use std::sync::Arc;
use vazi_sql::{QueryResult, Session, VaziDb};

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("vazi-parallel-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn open(name: &str) -> (Arc<VaziDb>, Session) {
    let db = VaziDb::open(&temp_dir(name)).unwrap();
    let session = db.session();
    (db, session)
}

/// Deterministic pseudo-random-ish data: skewed groups, NULLs,
/// negative values, floats with inexact binary representations,
/// decimals and text.
fn seed(s: &mut Session, rows: i64) {
    s.execute(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, grp INT, val BIGINT, f DOUBLE, \
         amount DECIMAL(12,2), name TEXT)",
        &[],
    )
    .unwrap();
    let mut i = 0;
    while i < rows {
        let mut sql = String::from("INSERT INTO t VALUES ");
        let batch_end = (i + 500).min(rows);
        let mut first = true;
        while i < batch_end {
            if !first {
                sql.push(',');
            }
            first = false;
            // Skew: most rows in group 1, a long tail of rare groups.
            let grp = if i % 10 < 7 { 1 } else { i % 97 };
            let val = if i % 13 == 0 {
                "NULL".to_string()
            } else {
                format!("{}", (i * 7919) % 2001 - 1000)
            };
            let f = if i % 17 == 0 {
                "NULL".to_string()
            } else {
                format!("{}.{}", (i * 31) % 1000, (i * 7) % 10)
            };
            sql.push_str(&format!(
                "({i}, {grp}, {val}, {f}, {}.{:02}, 'n{}')",
                (i * 13) % 500,
                (i * 7) % 100,
                i % 50
            ));
            i += 1;
        }
        s.execute(&sql, &[]).unwrap();
    }
}

fn run_both(s: &mut Session, sql: &str) -> (QueryResult, QueryResult) {
    s.execute("SET parallel_workers = 1", &[]).unwrap();
    let serial = s.execute(sql, &[]).unwrap();
    s.execute("SET parallel_workers = 4", &[]).unwrap();
    s.execute("SET parallel_min_rows = 1", &[]).unwrap();
    let parallel = s.execute(sql, &[]).unwrap();
    (serial, parallel)
}

fn assert_identical(s: &mut Session, sql: &str) {
    let (serial, parallel) = run_both(s, sql);
    assert_eq!(serial.columns, parallel.columns, "columns differ: {sql}");
    assert_eq!(
        format!("{:?}", serial.rows),
        format!("{:?}", parallel.rows),
        "rows differ: {sql}"
    );
}

#[test]
fn parallel_matches_serial_aggregates_and_groups() {
    let (_db, mut s) = open("agg");
    seed(&mut s, 5000);
    for sql in [
        "SELECT count(*), count(val), sum(val), avg(val), min(val), max(val) FROM t",
        "SELECT sum(f), avg(f), min(f), max(f) FROM t",
        "SELECT sum(amount), avg(amount) FROM t",
        "SELECT grp, count(*), sum(val), avg(val), min(name), max(name) FROM t GROUP BY grp",
        "SELECT grp, count(*) AS c, sum(f) AS sf FROM t GROUP BY grp ORDER BY c DESC, grp",
        "SELECT grp, sum(val) FROM t WHERE val > 0 GROUP BY grp HAVING sum(val) > 1000",
        "SELECT grp, sum(val) FROM t GROUP BY grp HAVING count(*) > 100 ORDER BY grp",
        "SELECT count(*) FROM t WHERE grp = 12345",
        "SELECT sum(val), avg(val) FROM t WHERE false",
        "SELECT grp, count(*) FROM t WHERE false GROUP BY grp",
        "SELECT name, count(*) FROM t GROUP BY name ORDER BY name",
        "SELECT grp % 3, count(*), sum(val) FROM t GROUP BY grp % 3 ORDER BY 1",
        "SELECT sum(val) + count(*) * 2, -sum(val), coalesce(sum(val), 0) FROM t",
        "SELECT CASE WHEN count(*) > 10 THEN sum(val) ELSE -1 END FROM t",
    ] {
        assert_identical(&mut s, sql);
    }
}

#[test]
fn parallel_matches_serial_projection_filter_sort() {
    let (_db, mut s) = open("proj");
    seed(&mut s, 5000);
    for sql in [
        "SELECT id, val * 2 + 1 FROM t WHERE val IS NOT NULL ORDER BY val DESC, id LIMIT 100",
        "SELECT id FROM t WHERE grp = 1 AND val > 900",
        "SELECT DISTINCT grp FROM t",
        "SELECT DISTINCT name FROM t ORDER BY name",
        "SELECT * FROM t WHERE id < 20 ORDER BY id",
        "SELECT id, upper(name) FROM t WHERE id % 997 = 0 ORDER BY id",
        "SELECT id FROM t ORDER BY grp, id LIMIT 50 OFFSET 25",
        "SELECT count(*) FROM t WHERE name LIKE 'n1%'",
    ] {
        assert_identical(&mut s, sql);
    }
}

#[test]
fn parallel_empty_and_tiny_tables() {
    let (_db, mut s) = open("empty");
    s.execute(
        "CREATE TABLE e (id BIGINT PRIMARY KEY, grp INT, val BIGINT)",
        &[],
    )
    .unwrap();
    for sql in [
        "SELECT count(*), sum(val), avg(val), min(val) FROM e",
        "SELECT grp, count(*) FROM e GROUP BY grp",
        "SELECT id FROM e",
    ] {
        assert_identical(&mut s, sql);
    }
    s.execute(
        "INSERT INTO e VALUES (1, 1, 10), (2, 1, NULL), (3, 2, -5)",
        &[],
    )
    .unwrap();
    for sql in [
        "SELECT count(*), count(val), sum(val), avg(val) FROM e",
        "SELECT grp, sum(val) FROM e GROUP BY grp ORDER BY grp",
        "SELECT sum(val) FROM e WHERE grp = 99",
    ] {
        assert_identical(&mut s, sql);
    }
}

#[test]
fn parallel_skewed_single_group_and_many_groups() {
    let (_db, mut s) = open("skew");
    s.execute(
        "CREATE TABLE k (id BIGINT PRIMARY KEY, grp BIGINT, val BIGINT)",
        &[],
    )
    .unwrap();
    // One huge group + one row per other group.
    let mut sql = String::from("INSERT INTO k VALUES ");
    for i in 0..4000 {
        if i > 0 {
            sql.push(',');
        }
        let grp = if i < 3900 { 7 } else { i };
        sql.push_str(&format!("({i}, {grp}, {})", i % 100));
    }
    s.execute(&sql, &[]).unwrap();
    for sql in [
        "SELECT grp, count(*), sum(val), avg(val) FROM k GROUP BY grp",
        "SELECT grp, count(*) AS c FROM k GROUP BY grp ORDER BY c DESC LIMIT 5",
        "SELECT sum(val) FROM k WHERE grp = 7",
    ] {
        assert_identical(&mut s, sql);
    }
}

#[test]
fn parallel_error_semantics_match_serial() {
    let (_db, mut s) = open("errors");
    seed(&mut s, 2000);
    // Aggregate argument error, surfaced in both modes.
    for sql in [
        "SELECT sum(100 / (val - val)) FROM t",
        "SELECT grp, sum(100 / (val - val)) FROM t GROUP BY grp",
        "SELECT id FROM t WHERE 100 / (id - id) > 1",
        "SELECT 100 / (id - id) FROM t",
    ] {
        s.execute("SET parallel_workers = 1", &[]).unwrap();
        let serial_err = s.execute(sql, &[]).unwrap_err();
        s.execute("SET parallel_workers = 4", &[]).unwrap();
        s.execute("SET parallel_min_rows = 1", &[]).unwrap();
        let parallel_err = s.execute(sql, &[]).unwrap_err();
        assert_eq!(serial_err.code, parallel_err.code, "code differs: {sql}");
        assert_eq!(
            serial_err.message, parallel_err.message,
            "message differs: {sql}"
        );
    }
    // Aggregate error in a group filtered out by HAVING must not
    // surface (serial evaluates HAVING first); same for an untaken
    // CASE branch.
    assert_identical(
        &mut s,
        "SELECT grp, sum(100 / (val - val)) FROM t GROUP BY grp HAVING count(*) > 1000000",
    );
    assert_identical(
        &mut s,
        "SELECT CASE WHEN false THEN sum(100 / (val - val)) ELSE 42 END FROM t",
    );
}

#[test]
fn parallel_sum_overflow_matches_serial() {
    let (_db, mut s) = open("overflow");
    s.execute("CREATE TABLE o (id BIGINT PRIMARY KEY, val BIGINT)", &[])
        .unwrap();
    // Prefix sum overflows i64 midway, then comes back: serial sum
    // errors, parallel partial sum must error identically.
    let mut sql = String::from("INSERT INTO o VALUES ");
    for i in 0..100 {
        if i > 0 {
            sql.push(',');
        }
        let val = match i {
            10 => "9223372036854775807".to_string(),
            11 => "1".to_string(),
            12 => "-9223372036854775807".to_string(),
            _ => "1".to_string(),
        };
        sql.push_str(&format!("({i}, {val})"));
    }
    s.execute(&sql, &[]).unwrap();
    s.execute("SET parallel_workers = 1", &[]).unwrap();
    let serial_err = s.execute("SELECT sum(val) FROM o", &[]).unwrap_err();
    s.execute("SET parallel_workers = 4", &[]).unwrap();
    s.execute("SET parallel_min_rows = 1", &[]).unwrap();
    let parallel_err = s.execute("SELECT sum(val) FROM o", &[]).unwrap_err();
    assert_eq!(serial_err.message, parallel_err.message);
}

#[test]
fn parallel_explain_and_threshold() {
    let (_db, mut s) = open("explain");
    seed(&mut s, 2000);
    s.execute("SET parallel_workers = 4", &[]).unwrap();
    s.execute("SET parallel_min_rows = 100", &[]).unwrap();
    let plan = s
        .execute("EXPLAIN SELECT grp, sum(val) FROM t GROUP BY grp", &[])
        .unwrap();
    let text: Vec<String> = plan
        .rows
        .iter()
        .map(|r| vazi_sql::format_value(&r[0]))
        .collect();
    let text = text.join("\n");
    assert!(text.contains("Parallel Seq Scan"), "plan: {text}");
    assert!(text.contains("Partial GroupAggregate"), "plan: {text}");
    assert!(text.contains("Gather Merge"), "plan: {text}");
    assert!(text.contains("workers=4"), "plan: {text}");

    // EXPLAIN ANALYZE reports actual parallel execution.
    let plan = s
        .execute(
            "EXPLAIN ANALYZE SELECT grp, sum(val) FROM t GROUP BY grp",
            &[],
        )
        .unwrap();
    let text: Vec<String> = plan
        .rows
        .iter()
        .map(|r| vazi_sql::format_value(&r[0]))
        .collect();
    let text = text.join("\n");
    assert!(
        text.contains("Parallel execution: workers=4"),
        "plan: {text}"
    );
    assert!(text.contains("partial_aggregate=true"), "plan: {text}");

    // Below threshold: serial, and EXPLAIN ANALYZE says why.
    // (sum(val), not bare count(*): the latter is answered from
    // metadata without a scan, so it never reaches the parallel
    // threshold check this assertion is about.)
    s.execute("SET parallel_min_rows = 100000", &[]).unwrap();
    let plan = s
        .execute("EXPLAIN ANALYZE SELECT sum(val) FROM t", &[])
        .unwrap();
    let text: Vec<String> = plan
        .rows
        .iter()
        .map(|r| vazi_sql::format_value(&r[0]))
        .collect();
    let text = text.join("\n");
    assert!(
        text.contains("Parallel execution: serial (scanned_rows=2000"),
        "plan: {text}"
    );

    // SHOW reflects session settings.
    s.execute("SET parallel_workers = 3", &[]).unwrap();
    let shown = s.execute("SHOW parallel_workers", &[]).unwrap();
    assert_eq!(vazi_sql::format_value(&shown.rows[0][0]), "3");
    let shown = s.execute("SHOW parallel_min_rows", &[]).unwrap();
    assert_eq!(vazi_sql::format_value(&shown.rows[0][0]), "100000");
}

#[test]
fn parallel_ineligible_queries_stay_serial_and_correct() {
    let (_db, mut s) = open("ineligible");
    seed(&mut s, 2000);
    s.execute("CREATE TABLE u (grp INT PRIMARY KEY, label TEXT)", &[])
        .unwrap();
    s.execute("INSERT INTO u VALUES (1, 'one'), (2, 'two')", &[])
        .unwrap();
    s.execute("SET parallel_workers = 4", &[]).unwrap();
    s.execute("SET parallel_min_rows = 1", &[]).unwrap();
    // Join: serial path.
    let joined = s
        .execute(
            "SELECT u.label, count(*) FROM t JOIN u ON t.grp = u.grp GROUP BY u.label ORDER BY u.label",
            &[],
        )
        .unwrap();
    assert_eq!(joined.rows.len(), 2);
    // Window function: serial path.
    let windowed = s
        .execute(
            "SELECT id, row_number() OVER (ORDER BY id) FROM t LIMIT 3",
            &[],
        )
        .unwrap();
    assert_eq!(windowed.rows.len(), 3);
    // CTE source feeding the parallel path.
    assert_identical(
        &mut s,
        "WITH c AS (SELECT grp, val FROM t) SELECT grp, count(*), sum(val) FROM c GROUP BY grp",
    );
    // Index scan feeding the parallel path.
    s.execute("CREATE INDEX idx_t_grp ON t (grp)", &[]).unwrap();
    assert_identical(
        &mut s,
        "SELECT count(*), sum(val), avg(val) FROM t WHERE grp = 1",
    );
    assert_identical(
        &mut s,
        "SELECT id, val FROM t WHERE grp = 1 ORDER BY id LIMIT 20",
    );
    // Subquery: serial path.
    let sub = s
        .execute(
            "SELECT count(*) FROM t WHERE val > (SELECT avg(val) FROM t)",
            &[],
        )
        .unwrap();
    assert_eq!(sub.rows.len(), 1);
}
