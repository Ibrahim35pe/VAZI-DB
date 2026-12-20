//! Final feature sweep: window frames, statement triggers, FK SET
//! DEFAULT, OBJECT/LocalDate, joins/set ops, temp tables, locking,
//! aggregates/scalars/operators — through SQL only.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use vazi_sql::{Session, VaziDb};
use vazi_types::Value;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "vazi-feature-sweep-{}-{tag}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn open(tag: &str) -> (PathBuf, Arc<VaziDb>, Session) {
    let dir = temp_dir(tag);
    let db = VaziDb::open(&dir).unwrap();
    let session = db.session();
    (dir, db, session)
}

fn exec(s: &mut Session, sql: &str) {
    s.execute(sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn rows(s: &mut Session, sql: &str) -> Vec<Vec<Value>> {
    s.execute(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .rows
}

fn one(s: &mut Session, sql: &str) -> Value {
    let r = rows(s, sql);
    assert_eq!(r.len(), 1, "{sql} -> {r:?}");
    r[0][0].clone()
}

fn col_ints(s: &mut Session, sql: &str) -> Vec<i64> {
    rows(s, sql)
        .iter()
        .map(|r| match r[0] {
            Value::Int64(n) => n,
            ref other => panic!("expected int, got {other:?} for {sql}"),
        })
        .collect()
}

fn err(s: &mut Session, sql: &str) -> String {
    match s.execute(sql, &[]) {
        Ok(r) => panic!("expected error for {sql}, got {r:?}"),
        Err(e) => e.message,
    }
}

fn seed_scores(s: &mut Session) {
    exec(
        s,
        "CREATE TABLE scores (id BIGINT PRIMARY KEY, team TEXT, pts BIGINT)",
    );
    exec(
        s,
        "INSERT INTO scores VALUES (1,'a',10),(2,'a',20),(3,'a',20),(4,'b',5),(5,'b',15)",
    );
}

// ---------------------------------------------------------------------
// Window frames
// ---------------------------------------------------------------------

#[test]
fn window_rows_frame_and_shorthand() {
    let (_d, _db, mut s) = open("win-rows");
    seed_scores(&mut s);
    // Moving sum over current + previous row within team.
    assert_eq!(
        col_ints(
            &mut s,
            "SELECT sum(pts) OVER (PARTITION BY team ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM scores ORDER BY id"
        ),
        vec![10, 30, 40, 5, 20]
    );
    // Single-bound shorthand = BETWEEN bound AND CURRENT ROW.
    assert_eq!(
        col_ints(
            &mut s,
            "SELECT sum(pts) OVER (PARTITION BY team ORDER BY id ROWS 1 PRECEDING) FROM scores ORDER BY id"
        ),
        vec![10, 30, 40, 5, 20]
    );
    // Forward frame.
    assert_eq!(
        col_ints(
            &mut s,
            "SELECT sum(pts) OVER (PARTITION BY team ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) FROM scores ORDER BY id"
        ),
        vec![30, 40, 20, 20, 15]
    );
}

#[test]
fn window_range_peers_and_offset() {
    let (_d, _db, mut s) = open("win-range");
    seed_scores(&mut s);
    // RANGE .. CURRENT ROW includes peers (ids 2,3 both pts=20).
    assert_eq!(
        col_ints(
            &mut s,
            "SELECT sum(pts) OVER (PARTITION BY team ORDER BY pts RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM scores ORDER BY id"
        ),
        vec![10, 50, 50, 5, 20]
    );
    // Numeric RANGE offset.
    assert_eq!(
        col_ints(
            &mut s,
            "SELECT count(*) OVER (ORDER BY pts RANGE BETWEEN 10 PRECEDING AND 10 FOLLOWING) FROM scores ORDER BY id"
        ),
        vec![5, 4, 4, 3, 5]
    );
    // DESC direction flips the offset window.
    assert_eq!(
        col_ints(
            &mut s,
            "SELECT count(*) OVER (ORDER BY pts DESC RANGE BETWEEN 10 PRECEDING AND CURRENT ROW) FROM scores ORDER BY id"
        ),
        vec![4, 2, 2, 3, 3]
    );
}

#[test]
fn window_groups_and_exclude() {
    let (_d, _db, mut s) = open("win-groups");
    seed_scores(&mut s);
    // GROUPS: peer groups of pts in team a are {10},{20,20}.
    assert_eq!(
        col_ints(
            &mut s,
            "SELECT sum(pts) OVER (PARTITION BY team ORDER BY pts GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM scores ORDER BY id"
        ),
        vec![50, 50, 50, 20, 20]
    );
    // EXCLUDE CURRENT ROW / GROUP / TIES over whole partition frame.
    assert_eq!(
        col_ints(
            &mut s,
            "SELECT sum(pts) OVER (PARTITION BY team ORDER BY pts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) FROM scores ORDER BY id"
        ),
        vec![40, 30, 30, 15, 5]
    );
    assert_eq!(
        col_ints(
            &mut s,
            "SELECT sum(pts) OVER (PARTITION BY team ORDER BY pts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP) FROM scores ORDER BY id"
        ),
        vec![40, 10, 10, 15, 5]
    );
    assert_eq!(
        col_ints(
            &mut s,
            "SELECT sum(pts) OVER (PARTITION BY team ORDER BY pts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES) FROM scores ORDER BY id"
        ),
        vec![50, 30, 30, 20, 20]
    );
}

#[test]
fn window_first_last_nth_explicit_frame() {
    let (_d, _db, mut s) = open("win-fln");
    seed_scores(&mut s);
    let r = rows(
        &mut s,
        "SELECT first_value(pts) OVER (PARTITION BY team ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), \
                last_value(pts) OVER (PARTITION BY team ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), \
                nth_value(pts, 2) OVER (PARTITION BY team ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) \
         FROM scores ORDER BY id",
    );
    let flat: Vec<Vec<i64>> = r
        .iter()
        .map(|row| {
            row.iter()
                .map(|v| match v {
                    Value::Int64(n) => *n,
                    other => panic!("{other:?}"),
                })
                .collect()
        })
        .collect();
    assert_eq!(
        flat,
        vec![
            vec![10, 20, 20],
            vec![10, 20, 20],
            vec![20, 20, 20],
            vec![5, 15, 15],
            vec![5, 15, 15],
        ]
    );
    // Empty frame: count 0, sum NULL, nth NULL.
    let r = rows(
        &mut s,
        "SELECT count(*) OVER (ORDER BY id ROWS BETWEEN 5 PRECEDING AND 3 PRECEDING), \
                sum(pts) OVER (ORDER BY id ROWS BETWEEN 5 PRECEDING AND 3 PRECEDING), \
                nth_value(pts, 1) OVER (ORDER BY id ROWS BETWEEN 5 PRECEDING AND 3 PRECEDING) \
         FROM scores ORDER BY id",
    );
    assert_eq!(r[0], vec![Value::Int64(0), Value::Null, Value::Null]);
    assert_eq!(r[4][0], Value::Int64(2));
    // Invalid frames error explicitly.
    assert!(err(
        &mut s,
        "SELECT row_number() OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM scores"
    )
    .contains("frame"));
    assert!(err(
        &mut s,
        "SELECT sum(pts) OVER (ORDER BY id, pts RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM scores"
    )
    .contains("RANGE"));
    assert!(err(
        &mut s,
        "SELECT sum(pts) OVER (ORDER BY id ROWS BETWEEN -1 PRECEDING AND CURRENT ROW) FROM scores"
    )
    .contains("offset"));
    // Default frame unchanged (peer-inclusive running sum).
    assert_eq!(
        col_ints(
            &mut s,
            "SELECT sum(pts) OVER (PARTITION BY team ORDER BY pts) FROM scores ORDER BY id"
        ),
        vec![10, 50, 50, 5, 20]
    );
}

// ---------------------------------------------------------------------
// Triggers: statement-level, UPDATE OF, RETURN NULL, OR REPLACE
// ---------------------------------------------------------------------

#[test]
fn statement_trigger_once_and_zero_rows() {
    let (_d, _db, mut s) = open("trg-stmt");
    exec(&mut s, "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)");
    exec(&mut s, "CREATE TABLE log (msg TEXT)");
    exec(
        &mut s,
        "CREATE TRIGGER trg_stmt AFTER INSERT ON t FOR EACH STATEMENT BEGIN INSERT INTO log VALUES ('inserted'); END",
    );
    exec(&mut s, "INSERT INTO t VALUES (1,10),(2,20),(3,30)");
    assert_eq!(one(&mut s, "SELECT count(*) FROM log"), Value::Int64(1));
    // Zero-row insert-select still fires once.
    exec(&mut s, "INSERT INTO t SELECT * FROM t WHERE id > 100");
    assert_eq!(one(&mut s, "SELECT count(*) FROM log"), Value::Int64(2));
    // Zero-row update/delete statement triggers.
    exec(
        &mut s,
        "CREATE TRIGGER trg_upd AFTER UPDATE ON t FOR EACH STATEMENT BEGIN INSERT INTO log VALUES ('updated'); END",
    );
    exec(
        &mut s,
        "CREATE TRIGGER trg_del BEFORE DELETE ON t FOR EACH STATEMENT BEGIN INSERT INTO log VALUES ('deleting'); END",
    );
    exec(&mut s, "UPDATE t SET v = 0 WHERE id > 100");
    exec(&mut s, "DELETE FROM t WHERE id > 100");
    assert_eq!(col_ints(&mut s, "SELECT count(*) FROM log"), vec![4]);
    // Statement trigger body cannot reference NEW.
    assert!(err(
        &mut s,
        "CREATE TRIGGER bad AFTER INSERT ON t FOR EACH STATEMENT BEGIN INSERT INTO log VALUES (new.v); END"
    )
    .contains("NEW"));
}

#[test]
fn update_of_column_list() {
    let (_d, _db, mut s) = open("trg-updof");
    exec(
        &mut s,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
    );
    exec(&mut s, "CREATE TABLE log (msg TEXT)");
    exec(&mut s, "INSERT INTO t VALUES (1,1,1)");
    exec(
        &mut s,
        "CREATE TRIGGER trg AFTER UPDATE OF a ON t FOR EACH ROW BEGIN INSERT INTO log VALUES ('a changed'); END",
    );
    exec(&mut s, "UPDATE t SET b = 2 WHERE id = 1");
    assert_eq!(one(&mut s, "SELECT count(*) FROM log"), Value::Int64(0));
    exec(&mut s, "UPDATE t SET a = 2 WHERE id = 1");
    assert_eq!(one(&mut s, "SELECT count(*) FROM log"), Value::Int64(1));
    assert!(err(
        &mut s,
        "CREATE TRIGGER bad AFTER UPDATE OF nope ON t FOR EACH ROW BEGIN INSERT INTO log VALUES ('x'); END"
    )
    .contains("nope"));
    assert!(!err(
        &mut s,
        "CREATE TRIGGER bad2 AFTER INSERT OF a ON t FOR EACH ROW BEGIN INSERT INTO log VALUES ('x'); END"
    )
    .is_empty());
}

#[test]
fn return_null_skips_row_operations() {
    let (_d, _db, mut s) = open("trg-retnull");
    exec(&mut s, "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)");
    exec(
        &mut s,
        "CREATE TRIGGER skip_neg BEFORE INSERT ON t FOR EACH ROW WHEN (new.v < 0) BEGIN RETURN NULL; END",
    );
    let r = s
        .execute(
            "INSERT INTO t VALUES (1,10),(2,-5),(3,30) RETURNING id",
            &[],
        )
        .unwrap();
    assert_eq!(r.rows_affected, 2);
    assert_eq!(r.rows.len(), 2);
    assert_eq!(col_ints(&mut s, "SELECT id FROM t ORDER BY id"), vec![1, 3]);

    exec(
        &mut s,
        "CREATE TRIGGER skip_upd BEFORE UPDATE ON t FOR EACH ROW WHEN (new.v < 0) BEGIN RETURN NULL; END",
    );
    exec(&mut s, "UPDATE t SET v = -1 WHERE id = 1");
    assert_eq!(
        one(&mut s, "SELECT v FROM t WHERE id = 1"),
        Value::Int64(10)
    );

    exec(
        &mut s,
        "CREATE TRIGGER skip_del BEFORE DELETE ON t FOR EACH ROW WHEN (old.id = 3) BEGIN RETURN NULL; END",
    );
    exec(&mut s, "DELETE FROM t");
    assert_eq!(col_ints(&mut s, "SELECT id FROM t"), vec![3]);

    // RETURN NEW proceeds and stops the rest of the body.
    exec(&mut s, "CREATE TABLE log (msg TEXT)");
    exec(
        &mut s,
        "CREATE TRIGGER early BEFORE INSERT ON t FOR EACH ROW BEGIN RETURN NEW; INSERT INTO log VALUES ('unreached'); END",
    );
    exec(&mut s, "INSERT INTO t VALUES (9, 9)");
    assert_eq!(one(&mut s, "SELECT count(*) FROM log"), Value::Int64(0));
    assert_eq!(
        one(&mut s, "SELECT count(*) FROM t WHERE id = 9"),
        Value::Int64(1)
    );
}

#[test]
fn create_or_replace_trigger_and_sequence() {
    let (_d, _db, mut s) = open("or-replace");
    exec(&mut s, "CREATE TABLE t (id BIGINT PRIMARY KEY)");
    exec(&mut s, "CREATE TABLE log (msg TEXT)");
    exec(
        &mut s,
        "CREATE TRIGGER trg AFTER INSERT ON t FOR EACH ROW BEGIN INSERT INTO log VALUES ('v1'); END",
    );
    exec(&mut s, "INSERT INTO t VALUES (1)");
    exec(
        &mut s,
        "CREATE OR REPLACE TRIGGER trg AFTER INSERT ON t FOR EACH ROW BEGIN INSERT INTO log VALUES ('v2'); END",
    );
    exec(&mut s, "INSERT INTO t VALUES (2)");
    let msgs: Vec<String> = rows(&mut s, "SELECT msg FROM log")
        .iter()
        .map(|r| match &r[0] {
            Value::Text(t) => t.clone(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(msgs, vec!["v1".to_string(), "v2".to_string()]);
    // Failed replacement leaves the old trigger intact.
    assert!(err(
        &mut s,
        "CREATE OR REPLACE TRIGGER trg AFTER INSERT ON t FOR EACH ROW BEGIN INSERT INTO log VALUES (new.nope); END"
    )
    .contains("nope"));
    exec(&mut s, "INSERT INTO t VALUES (3)");
    assert_eq!(
        one(&mut s, "SELECT count(*) FROM log WHERE msg = 'v2'"),
        Value::Int64(2)
    );

    exec(&mut s, "CREATE SEQUENCE seq START WITH 10 INCREMENT BY 5");
    assert_eq!(one(&mut s, "SELECT nextval('seq')"), Value::Int64(10));
    exec(
        &mut s,
        "CREATE OR REPLACE SEQUENCE seq START WITH 100 INCREMENT BY 2",
    );
    assert_eq!(one(&mut s, "SELECT nextval('seq')"), Value::Int64(100));
    assert_eq!(one(&mut s, "SELECT nextval('seq')"), Value::Int64(102));
}

#[test]
fn trigger_body_subquery_resolves_new_old() {
    let (_d, _db, mut s) = open("trg-subq");
    exec(&mut s, "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)");
    exec(&mut s, "CREATE TABLE log (msg TEXT, val BIGINT)");
    exec(
        &mut s,
        "CREATE TRIGGER trg AFTER INSERT ON t FOR EACH ROW BEGIN \
         INSERT INTO log SELECT 'max', max(v) FROM t WHERE v <= new.v; END",
    );
    exec(&mut s, "INSERT INTO t VALUES (1, 10)");
    exec(&mut s, "INSERT INTO t VALUES (2, 30)");
    assert_eq!(
        rows(&mut s, "SELECT val FROM log ORDER BY val"),
        vec![vec![Value::Int64(10)], vec![Value::Int64(30)]]
    );
}

#[test]
fn fk_cascade_fires_child_triggers() {
    let (_d, _db, mut s) = open("fk-trg");
    exec(&mut s, "CREATE TABLE parent (id BIGINT PRIMARY KEY)");
    exec(
        &mut s,
        "CREATE TABLE child (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES parent(id) ON DELETE CASCADE)",
    );
    exec(&mut s, "CREATE TABLE log (msg TEXT)");
    exec(
        &mut s,
        "CREATE TRIGGER trg AFTER DELETE ON child FOR EACH ROW BEGIN INSERT INTO log VALUES ('child deleted'); END",
    );
    exec(&mut s, "INSERT INTO parent VALUES (1)");
    exec(&mut s, "INSERT INTO child VALUES (10, 1),(11, 1)");
    exec(&mut s, "DELETE FROM parent WHERE id = 1");
    assert_eq!(one(&mut s, "SELECT count(*) FROM log"), Value::Int64(2));
    assert_eq!(one(&mut s, "SELECT count(*) FROM child"), Value::Int64(0));
}

#[test]
fn trigger_persistence_statement_and_update_of() {
    let (dir, db, mut s) = open("trg-persist");
    exec(
        &mut s,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
    );
    exec(&mut s, "CREATE TABLE log (msg TEXT)");
    exec(
        &mut s,
        "CREATE TRIGGER trg AFTER UPDATE OF a ON t FOR EACH STATEMENT BEGIN INSERT INTO log VALUES ('stmt'); END",
    );
    exec(&mut s, "INSERT INTO t VALUES (1,1,1)");
    drop(s);
    drop(db);
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    exec(&mut s, "UPDATE t SET b = 2");
    assert_eq!(one(&mut s, "SELECT count(*) FROM log"), Value::Int64(0));
    exec(&mut s, "UPDATE t SET a = 2");
    assert_eq!(one(&mut s, "SELECT count(*) FROM log"), Value::Int64(1));
}

// ---------------------------------------------------------------------
// FK SET DEFAULT, OBJECT, LocalDate, CTE aliases
// ---------------------------------------------------------------------

#[test]
fn fk_set_default_delete_and_update() {
    let (_d, _db, mut s) = open("fk-setdefault");
    exec(&mut s, "CREATE TABLE parent (id BIGINT PRIMARY KEY)");
    exec(&mut s, "INSERT INTO parent VALUES (0),(1),(2)");
    exec(
        &mut s,
        "CREATE TABLE child (id BIGINT PRIMARY KEY, pid BIGINT DEFAULT 0 REFERENCES parent(id) ON DELETE SET DEFAULT ON UPDATE SET DEFAULT)",
    );
    exec(&mut s, "INSERT INTO child VALUES (10, 1),(11, 2)");
    exec(&mut s, "DELETE FROM parent WHERE id = 1");
    assert_eq!(
        one(&mut s, "SELECT pid FROM child WHERE id = 10"),
        Value::Int64(0)
    );
    exec(&mut s, "UPDATE parent SET id = 22 WHERE id = 2");
    assert_eq!(
        one(&mut s, "SELECT pid FROM child WHERE id = 11"),
        Value::Int64(0)
    );
}

#[test]
fn fk_set_default_errors() {
    let (_d, _db, mut s) = open("fk-setdefault-err");
    exec(&mut s, "CREATE TABLE parent (id BIGINT PRIMARY KEY)");
    exec(&mut s, "INSERT INTO parent VALUES (1),(2)");
    // Default references a missing parent.
    exec(
        &mut s,
        "CREATE TABLE c1 (id BIGINT PRIMARY KEY, pid BIGINT DEFAULT 99 REFERENCES parent(id) ON DELETE SET DEFAULT)",
    );
    exec(&mut s, "INSERT INTO c1 VALUES (10, 1)");
    assert!(err(&mut s, "DELETE FROM parent WHERE id = 1").contains("SET DEFAULT"));
    // NOT NULL without default.
    exec(
        &mut s,
        "CREATE TABLE c2 (id BIGINT PRIMARY KEY, pid BIGINT NOT NULL REFERENCES parent(id) ON DELETE SET DEFAULT)",
    );
    exec(&mut s, "INSERT INTO c2 VALUES (10, 2)");
    assert!(err(&mut s, "DELETE FROM parent WHERE id = 2").contains("NOT NULL"));
    // Nullable without default becomes NULL.
    exec(
        &mut s,
        "CREATE TABLE c3 (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES parent(id) ON DELETE SET DEFAULT)",
    );
    exec(&mut s, "INSERT INTO parent VALUES (3)");
    exec(&mut s, "INSERT INTO c3 VALUES (10, 3)");
    exec(&mut s, "DELETE FROM parent WHERE id = 3");
    assert_eq!(one(&mut s, "SELECT pid FROM c3 WHERE id = 10"), Value::Null);
}

#[test]
fn object_type_rejects_non_objects() {
    let (dir, db, mut s) = open("object");
    exec(
        &mut s,
        "CREATE TABLE docs (id BIGINT PRIMARY KEY, body OBJECT DEFAULT '{}')",
    );
    exec(&mut s, "INSERT INTO docs VALUES (1, '{\"a\": 1}')");
    exec(&mut s, "INSERT INTO docs (id) VALUES (2)");
    assert!(err(&mut s, "INSERT INTO docs VALUES (3, '[1,2]')").contains("OBJECT"));
    assert!(err(&mut s, "INSERT INTO docs VALUES (3, '42')").contains("OBJECT"));
    assert!(err(&mut s, "INSERT INTO docs VALUES (3, '\"text\"')").contains("OBJECT"));
    assert!(err(&mut s, "INSERT INTO docs VALUES (3, 'null')").contains("OBJECT"));
    assert!(err(&mut s, "UPDATE docs SET body = '[]' WHERE id = 1").contains("OBJECT"));
    assert!(err(&mut s, "SELECT CAST('[1]' AS OBJECT)").contains("OBJECT"));
    assert_eq!(
        one(&mut s, "SELECT CAST('{\"x\":true}' AS OBJECT)"),
        Value::Json("{\"x\":true}".to_string())
    );
    drop(s);
    drop(db);
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    assert_eq!(one(&mut s, "SELECT count(*) FROM docs"), Value::Int64(2));
    assert!(err(&mut s, "INSERT INTO docs VALUES (9, '[1]')").contains("OBJECT"));
}

#[test]
fn localdate_round_trip_and_validation() {
    let (_d, _db, mut s) = open("localdate");
    exec(
        &mut s,
        "CREATE TABLE events (id BIGINT PRIMARY KEY, day LOCALDATE)",
    );
    exec(&mut s, "INSERT INTO events VALUES (1, '2026-12-20')");
    exec(
        &mut s,
        "INSERT INTO events VALUES (2, LOCALDATE '2024-02-29')",
    );
    let r = rows(&mut s, "SELECT day FROM events ORDER BY id");
    assert_eq!(vazi_sql::format_value(&r[0][0]), "2026-12-20");
    assert_eq!(vazi_sql::format_value(&r[1][0]), "2024-02-29");
    assert!(!err(&mut s, "INSERT INTO events VALUES (3, '2026-02-30')").is_empty());
    assert!(!err(&mut s, "SELECT CAST('2026-13-01' AS LOCALDATE)").is_empty());
    // Timestamp is rejected, not silently truncated.
    assert!(err(
        &mut s,
        "INSERT INTO events VALUES (4, TIMESTAMP '2026-12-20 10:00:00')"
    )
    .contains("LOCALDATE"));
    assert_eq!(
        one(
            &mut s,
            "SELECT count(*) FROM events WHERE day > LOCALDATE '2025-01-01'"
        ),
        Value::Int64(1)
    );
}

#[test]
fn cte_column_aliases() {
    let (_d, _db, mut s) = open("cte-alias");
    let r = rows(
        &mut s,
        "WITH t(a, b) AS (SELECT 1, 'x' UNION ALL SELECT 2, 'y') SELECT a, b FROM t ORDER BY a",
    );
    assert_eq!(
        r,
        vec![
            vec![Value::Int64(1), Value::Text("x".into())],
            vec![Value::Int64(2), Value::Text("y".into())],
        ]
    );
    assert!(err(&mut s, "WITH t(a) AS (SELECT 1, 2) SELECT a FROM t").contains("columns"));
    // Recursive CTE with alias list still works.
    assert_eq!(
        col_ints(
            &mut s,
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 5) SELECT x FROM n"
        ),
        vec![1, 2, 3, 4, 5]
    );
}

// ---------------------------------------------------------------------
// P0: no silent ignoring
// ---------------------------------------------------------------------

#[test]
fn p0_options_error_explicitly() {
    let (_d, _db, mut s) = open("p0");
    exec(&mut s, "CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT)");
    assert!(err(&mut s, "CREATE INDEX i1 ON t (id DESC)").contains("DESC"));
    assert!(err(&mut s, "CREATE INDEX i1 ON t (id NULLS FIRST)").contains("NULLS"));
    exec(&mut s, "CREATE INDEX i1 ON t (id ASC)");
    assert!(err(&mut s, "CREATE INDEX i2 ON t USING hash (id)").contains("hash"));
    assert!(err(&mut s, "CREATE TABLE c (name TEXT COLLATE \"en_US\")").contains("COLLATE"));
    exec(&mut s, "CREATE TABLE c2 (name TEXT COLLATE binary)");
    assert!(err(&mut s, "VACUUM FULL").contains("FULL"));
    exec(&mut s, "VACUUM ANALYZE");
    assert!(err(&mut s, "EXPLAIN (COSTS) SELECT * FROM t").contains("COSTS"));
    assert!(err(&mut s, "EXPLAIN (VERBOSE) SELECT * FROM t").contains("VERBOSE"));
    assert!(err(&mut s, "EXPLAIN (BUFFERS) SELECT * FROM t").contains("BUFFERS"));
    exec(&mut s, "EXPLAIN (COSTS false) SELECT * FROM t");
    assert!(err(&mut s, "SET LOCAL strict_group_by = true").contains("LOCAL"));
    assert!(!err(&mut s, "CREATE SEQUENCE bad AS TEXT").is_empty());
    assert!(err(&mut s, "CREATE TEMP UNLOGGED TABLE u (id BIGINT)").contains("UNLOGGED"));
}

#[test]
fn p0_cursor_options_and_identity() {
    let (_d, _db, mut s) = open("p0-cursor");
    exec(&mut s, "CREATE TABLE t (id BIGINT PRIMARY KEY)");
    exec(&mut s, "INSERT INTO t VALUES (1),(2)");
    exec(&mut s, "BEGIN");
    assert!(err(&mut s, "DECLARE c SCROLL CURSOR FOR SELECT * FROM t").contains("NO SCROLL"));
    assert!(err(&mut s, "DECLARE c CURSOR WITH HOLD FOR SELECT * FROM t").contains("HOLD"));
    assert!(err(&mut s, "DECLARE c BINARY CURSOR FOR SELECT * FROM t").contains("INSENSITIVE"));
    exec(
        &mut s,
        "DECLARE c INSENSITIVE NO SCROLL CURSOR WITHOUT HOLD FOR SELECT * FROM t",
    );
    let r = rows(&mut s, "FETCH NEXT FROM c");
    assert_eq!(r.len(), 1);
    assert!(err(&mut s, "FETCH BACKWARD FROM c").contains("forward"));
    exec(&mut s, "CLOSE c");
    exec(&mut s, "COMMIT");

    exec(
        &mut s,
        "CREATE TABLE ids (id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 100 INCREMENT BY 10), v TEXT)",
    );
    exec(&mut s, "INSERT INTO ids (v) VALUES ('a'),('b')");
    assert_eq!(
        col_ints(&mut s, "SELECT id FROM ids ORDER BY id"),
        vec![100, 110]
    );
    assert!(!err(
        &mut s,
        "CREATE TABLE bad_ids (id BIGINT GENERATED ALWAYS AS IDENTITY (CACHE 5))"
    )
    .is_empty());
}

#[test]
fn prepare_parameter_types_enforced() {
    let (_d, _db, mut s) = open("prepare-types");
    exec(&mut s, "CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT)");
    exec(
        &mut s,
        "PREPARE ins (BIGINT, TEXT) AS INSERT INTO t VALUES ($1, $2)",
    );
    exec(&mut s, "EXECUTE ins (1, 'a')");
    assert_eq!(
        one(&mut s, "SELECT name FROM t WHERE id = 1"),
        Value::Text("a".into())
    );
    assert!(err(&mut s, "EXECUTE ins (2)").contains("parameter"));
    assert!(err(&mut s, "EXECUTE ins ('notanint', 'b')").contains("$1"));
    exec(&mut s, "DEALLOCATE ins");
}

// ---------------------------------------------------------------------
// Joins and set operations
// ---------------------------------------------------------------------

#[test]
fn joins_right_full_cross_using_natural() {
    let (_d, _db, mut s) = open("joins");
    exec(&mut s, "CREATE TABLE a (id BIGINT PRIMARY KEY, x TEXT)");
    exec(&mut s, "CREATE TABLE b (id BIGINT PRIMARY KEY, y TEXT)");
    exec(&mut s, "INSERT INTO a VALUES (1,'a1'),(2,'a2')");
    exec(&mut s, "INSERT INTO b VALUES (2,'b2'),(3,'b3')");
    assert_eq!(
        col_ints(&mut s, "SELECT count(*) FROM a RIGHT JOIN b ON a.id = b.id"),
        vec![2]
    );
    assert_eq!(
        col_ints(&mut s, "SELECT count(*) FROM a FULL JOIN b ON a.id = b.id"),
        vec![3]
    );
    assert_eq!(
        col_ints(&mut s, "SELECT count(*) FROM a CROSS JOIN b"),
        vec![4]
    );
    assert_eq!(col_ints(&mut s, "SELECT count(*) FROM a, b"), vec![4]);
    assert_eq!(
        col_ints(&mut s, "SELECT count(*) FROM a JOIN b USING (id)"),
        vec![1]
    );
    assert_eq!(
        col_ints(&mut s, "SELECT count(*) FROM a NATURAL JOIN b"),
        vec![1]
    );
    // Right join keeps unmatched right rows with NULL left.
    let r = rows(
        &mut s,
        "SELECT a.x, b.y FROM a RIGHT JOIN b ON a.id = b.id ORDER BY b.id",
    );
    assert_eq!(r[1], vec![Value::Null, Value::Text("b3".into())]);
}

#[test]
fn set_operations_basic() {
    let (_d, _db, mut s) = open("setops2");
    exec(&mut s, "CREATE TABLE t (id BIGINT)");
    exec(&mut s, "INSERT INTO t VALUES (1),(2),(2),(3)");
    exec(&mut s, "CREATE TABLE u (id BIGINT)");
    exec(&mut s, "INSERT INTO u VALUES (2),(2),(4)");
    assert_eq!(
        col_ints(
            &mut s,
            "SELECT id FROM t INTERSECT SELECT id FROM u ORDER BY 1"
        ),
        vec![2]
    );
    assert_eq!(
        col_ints(
            &mut s,
            "SELECT id FROM t INTERSECT ALL SELECT id FROM u ORDER BY 1"
        ),
        vec![2, 2]
    );
    assert_eq!(
        col_ints(
            &mut s,
            "SELECT id FROM t EXCEPT SELECT id FROM u ORDER BY 1"
        ),
        vec![1, 3]
    );
    assert_eq!(
        col_ints(
            &mut s,
            "SELECT id FROM t EXCEPT ALL SELECT id FROM u ORDER BY 1"
        ),
        vec![1, 3]
    );
    // INTERSECT binds tighter than UNION:
    // {1} UNION ({2} INTERSECT {2}) = {1,2}; left-to-right would give {2}.
    exec(&mut s, "CREATE TABLE one (id BIGINT)");
    exec(&mut s, "INSERT INTO one VALUES (1)");
    exec(&mut s, "CREATE TABLE two (id BIGINT)");
    exec(&mut s, "INSERT INTO two VALUES (2)");
    assert_eq!(
        col_ints(
            &mut s,
            "SELECT id FROM one UNION SELECT id FROM two INTERSECT SELECT id FROM two ORDER BY 1"
        ),
        vec![1, 2]
    );
}

// ---------------------------------------------------------------------
// DML/DDL: truncate, CTAS, defaults, update-from, delete-using,
// temp tables, alter constraint
// ---------------------------------------------------------------------

#[test]
fn truncate_variants() {
    let (_d, _db, mut s) = open("truncate");
    exec(&mut s, "CREATE TABLE parent (id BIGINT PRIMARY KEY)");
    exec(
        &mut s,
        "CREATE TABLE child (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES parent(id))",
    );
    exec(&mut s, "INSERT INTO parent VALUES (1)");
    exec(&mut s, "INSERT INTO child VALUES (10, 1)");
    assert!(err(&mut s, "TRUNCATE parent").contains("CASCADE"));
    exec(&mut s, "TRUNCATE parent CASCADE");
    assert_eq!(one(&mut s, "SELECT count(*) FROM parent"), Value::Int64(0));
    assert_eq!(one(&mut s, "SELECT count(*) FROM child"), Value::Int64(0));

    exec(
        &mut s,
        "CREATE TABLE ids (id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 5), v TEXT)",
    );
    exec(&mut s, "INSERT INTO ids (v) VALUES ('a'),('b')");
    exec(&mut s, "TRUNCATE ids");
    exec(&mut s, "INSERT INTO ids (v) VALUES ('c')");
    assert_eq!(one(&mut s, "SELECT id FROM ids"), Value::Int64(7));
    exec(&mut s, "TRUNCATE ids RESTART IDENTITY");
    exec(&mut s, "INSERT INTO ids (v) VALUES ('d')");
    assert_eq!(one(&mut s, "SELECT id FROM ids"), Value::Int64(5));

    // DELETE triggers do not fire on TRUNCATE.
    exec(&mut s, "CREATE TABLE log (msg TEXT)");
    exec(
        &mut s,
        "CREATE TRIGGER trg AFTER DELETE ON ids FOR EACH ROW BEGIN INSERT INTO log VALUES ('del'); END",
    );
    exec(&mut s, "TRUNCATE ids");
    assert_eq!(one(&mut s, "SELECT count(*) FROM log"), Value::Int64(0));
}

#[test]
fn create_table_as_select() {
    let (_d, _db, mut s) = open("ctas");
    seed_scores(&mut s);
    exec(
        &mut s,
        "CREATE TABLE copy AS SELECT id, team, pts FROM scores WHERE pts >= 15",
    );
    assert_eq!(one(&mut s, "SELECT count(*) FROM copy"), Value::Int64(3));
    exec(
        &mut s,
        "CREATE TABLE renamed (a, b) AS SELECT id, pts FROM scores",
    );
    assert_eq!(one(&mut s, "SELECT sum(b) FROM renamed"), Value::Int64(70));
    exec(
        &mut s,
        "CREATE TABLE IF NOT EXISTS copy AS SELECT * FROM scores",
    );
    assert_eq!(one(&mut s, "SELECT count(*) FROM copy"), Value::Int64(3));
    assert!(err(&mut s, "CREATE TABLE copy AS SELECT * FROM scores").contains("exists"));
    exec(&mut s, "CREATE TEMP TABLE tcopy AS SELECT id FROM scores");
    assert_eq!(one(&mut s, "SELECT count(*) FROM tcopy"), Value::Int64(5));
    // Type inference: text stays text, ints stay ints.
    let r = rows(&mut s, "DESCRIBE copy");
    let types: Vec<String> = r
        .iter()
        .map(|row| match &row[1] {
            Value::Text(t) => t.clone(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(types, vec!["BIGINT", "TEXT", "BIGINT"]);
}

#[test]
fn insert_default_values_and_per_column_default() {
    let (_d, _db, mut s) = open("defaults");
    exec(
        &mut s,
        "CREATE TABLE t (id BIGINT GENERATED ALWAYS AS IDENTITY, v BIGINT DEFAULT 42, name TEXT DEFAULT 'x')",
    );
    exec(&mut s, "INSERT INTO t DEFAULT VALUES");
    assert_eq!(
        rows(&mut s, "SELECT id, v, name FROM t"),
        vec![vec![
            Value::Int64(1),
            Value::Int64(42),
            Value::Text("x".into())
        ]]
    );
    exec(&mut s, "INSERT INTO t (v, name) VALUES (DEFAULT, 'y')");
    assert_eq!(
        one(&mut s, "SELECT v FROM t WHERE name = 'y'"),
        Value::Int64(42)
    );
    exec(&mut s, "UPDATE t SET v = DEFAULT WHERE name = 'y'");
    assert_eq!(
        one(&mut s, "SELECT v FROM t WHERE name = 'y'"),
        Value::Int64(42)
    );
}

#[test]
fn update_from_and_delete_using() {
    let (_d, _db, mut s) = open("upd-from");
    exec(&mut s, "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)");
    exec(
        &mut s,
        "CREATE TABLE src (id BIGINT PRIMARY KEY, nv BIGINT)",
    );
    exec(&mut s, "INSERT INTO t VALUES (1,0),(2,0),(3,0)");
    exec(&mut s, "INSERT INTO src VALUES (1,100),(3,300)");
    exec(
        &mut s,
        "UPDATE t SET v = src.nv FROM src WHERE t.id = src.id",
    );
    assert_eq!(
        col_ints(&mut s, "SELECT v FROM t ORDER BY id"),
        vec![100, 0, 300]
    );
    // Alias form.
    exec(&mut s, "UPDATE t AS tt SET v = tt.v + 1 WHERE tt.id = 2");
    assert_eq!(one(&mut s, "SELECT v FROM t WHERE id = 2"), Value::Int64(1));
    exec(
        &mut s,
        "DELETE FROM t USING src WHERE t.id = src.id AND src.nv > 200",
    );
    assert_eq!(col_ints(&mut s, "SELECT id FROM t ORDER BY id"), vec![1, 2]);
}

#[test]
fn temp_tables_shadow_and_disconnect() {
    let (_d, db, mut s) = open("temp");
    exec(&mut s, "CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)");
    exec(&mut s, "INSERT INTO t VALUES (1, 'permanent')");
    exec(
        &mut s,
        "CREATE TEMP TABLE t (id BIGINT PRIMARY KEY, v TEXT)",
    );
    exec(&mut s, "INSERT INTO t VALUES (2, 'temp')");
    assert_eq!(one(&mut s, "SELECT v FROM t"), Value::Text("temp".into()));
    // Other session sees the permanent table.
    let mut s2 = db.session();
    assert_eq!(
        one(&mut s2, "SELECT v FROM t"),
        Value::Text("permanent".into())
    );
    // ON COMMIT DROP (inside an explicit transaction; in autocommit
    // the CREATE itself is the transaction, Postgres semantics).
    exec(&mut s, "BEGIN");
    exec(&mut s, "CREATE TEMP TABLE gone (id BIGINT) ON COMMIT DROP");
    exec(&mut s, "INSERT INTO gone VALUES (1)");
    assert_eq!(one(&mut s, "SELECT count(*) FROM gone"), Value::Int64(1));
    exec(&mut s, "COMMIT");
    assert!(err(&mut s, "SELECT * FROM gone").contains("does not exist"));
    // Drop temp reveals permanent again.
    exec(&mut s, "DROP TABLE t");
    assert_eq!(
        one(&mut s, "SELECT v FROM t"),
        Value::Text("permanent".into())
    );
    // Disconnect drops temp tables.
    exec(&mut s, "CREATE TEMP TABLE t (id BIGINT)");
    s.disconnect();
    let mut s3 = db.session();
    assert_eq!(
        one(&mut s3, "SELECT v FROM t"),
        Value::Text("permanent".into())
    );
}

#[test]
fn alter_table_constraints_and_defaults() {
    let (_d, _db, mut s) = open("alter");
    exec(&mut s, "CREATE TABLE t (id BIGINT, v BIGINT, name TEXT)");
    exec(&mut s, "INSERT INTO t VALUES (1, 10, 'a'),(2, 20, 'b')");
    exec(&mut s, "ALTER TABLE t ADD PRIMARY KEY (id)");
    assert!(!err(&mut s, "INSERT INTO t VALUES (1, 30, 'c')").is_empty());
    exec(
        &mut s,
        "ALTER TABLE t ADD CONSTRAINT v_positive CHECK (v > 0)",
    );
    assert!(err(&mut s, "INSERT INTO t VALUES (3, -1, 'c')").contains("v_positive"));
    exec(&mut s, "ALTER TABLE t DROP CONSTRAINT v_positive");
    exec(&mut s, "INSERT INTO t VALUES (3, -1, 'c')");
    exec(&mut s, "ALTER TABLE t ADD UNIQUE (name)");
    assert!(!err(&mut s, "INSERT INTO t VALUES (4, 40, 'a')").is_empty());
    exec(&mut s, "ALTER TABLE t DROP CONSTRAINT uq_t_name");
    exec(&mut s, "INSERT INTO t VALUES (4, 40, 'a')");

    exec(&mut s, "ALTER TABLE t ALTER COLUMN v SET DEFAULT 99");
    exec(&mut s, "INSERT INTO t (id, name) VALUES (5, 'e')");
    assert_eq!(
        one(&mut s, "SELECT v FROM t WHERE id = 5"),
        Value::Int64(99)
    );
    exec(&mut s, "ALTER TABLE t ALTER COLUMN v DROP DEFAULT");
    exec(&mut s, "INSERT INTO t (id, name) VALUES (6, 'f')");
    assert_eq!(one(&mut s, "SELECT v FROM t WHERE id = 6"), Value::Null);
    assert!(err(&mut s, "ALTER TABLE t ALTER COLUMN v SET NOT NULL").contains("null"));
    exec(&mut s, "UPDATE t SET v = 0 WHERE v IS NULL");
    exec(&mut s, "ALTER TABLE t ALTER COLUMN v SET NOT NULL");
    assert!(!err(&mut s, "INSERT INTO t (id, v, name) VALUES (7, NULL, 'g')").is_empty());
    exec(&mut s, "ALTER TABLE t ALTER COLUMN v DROP NOT NULL");
    assert!(err(&mut s, "ALTER TABLE t ALTER COLUMN id DROP NOT NULL").contains("primary key"));
    exec(&mut s, "ALTER TABLE t DROP CONSTRAINT IF EXISTS nope");
    assert!(err(&mut s, "ALTER TABLE t DROP CONSTRAINT nope").contains("nope"));

    // FK add validates existing rows.
    exec(&mut s, "CREATE TABLE parent (id BIGINT PRIMARY KEY)");
    exec(&mut s, "INSERT INTO parent VALUES (1),(2)");
    exec(
        &mut s,
        "CREATE TABLE child (id BIGINT PRIMARY KEY, pid BIGINT)",
    );
    exec(&mut s, "INSERT INTO child VALUES (10, 99)");
    assert!(err(
        &mut s,
        "ALTER TABLE child ADD CONSTRAINT fk_c FOREIGN KEY (pid) REFERENCES parent(id)"
    )
    .contains("fk_c"));
    exec(&mut s, "UPDATE child SET pid = 1");
    exec(
        &mut s,
        "ALTER TABLE child ADD CONSTRAINT fk_c FOREIGN KEY (pid) REFERENCES parent(id)",
    );
    assert!(err(&mut s, "INSERT INTO child VALUES (11, 42)").contains("fk_c"));
    exec(&mut s, "ALTER TABLE child DROP CONSTRAINT fk_c");
    exec(&mut s, "INSERT INTO child VALUES (11, 42)");
}

// ---------------------------------------------------------------------
// Aggregates, grouping sets, strict group by
// ---------------------------------------------------------------------

#[test]
fn aggregates_new_kinds_filter_distinct() {
    let (_d, _db, mut s) = open("aggs");
    seed_scores(&mut s);
    assert_eq!(
        one(
            &mut s,
            "SELECT string_agg(team, ',' ORDER BY id) FROM scores WHERE team = 'a'"
        ),
        Value::Text("a,a,a".into())
    );
    assert_eq!(
        one(&mut s, "SELECT group_concat(DISTINCT team) FROM scores"),
        Value::Text("a,b".into())
    );
    match one(
        &mut s,
        "SELECT array_agg(pts ORDER BY id) FROM scores WHERE team = 'b'",
    ) {
        Value::Array(items) => assert_eq!(items, vec![Value::Int64(5), Value::Int64(15)]),
        other => panic!("{other:?}"),
    }
    assert_eq!(
        one(&mut s, "SELECT bool_and(pts > 0) FROM scores"),
        Value::Bool(true)
    );
    assert_eq!(
        one(&mut s, "SELECT bool_or(pts > 100) FROM scores"),
        Value::Bool(false)
    );
    assert_eq!(
        one(
            &mut s,
            "SELECT sum(pts) FILTER (WHERE team = 'a') FROM scores"
        ),
        Value::Int64(50)
    );
    assert_eq!(
        one(&mut s, "SELECT count(DISTINCT pts) FROM scores"),
        Value::Int64(4)
    );
    assert_eq!(
        one(
            &mut s,
            "SELECT count(DISTINCT team) FILTER (WHERE pts > 10) FROM scores"
        ),
        Value::Int64(2)
    );
    // stddev/variance: values 5,15 -> pop var 25, samp var 50.
    assert_eq!(
        one(&mut s, "SELECT var_pop(pts) FROM scores WHERE team = 'b'"),
        Value::Float64(25.0)
    );
    assert_eq!(
        one(&mut s, "SELECT variance(pts) FROM scores WHERE team = 'b'"),
        Value::Float64(50.0)
    );
    assert_eq!(
        one(
            &mut s,
            "SELECT stddev_pop(pts) FROM scores WHERE team = 'b'"
        ),
        Value::Float64(5.0)
    );
    // Sample variants are NULL for a single value.
    assert_eq!(
        one(&mut s, "SELECT stddev_samp(pts) FROM scores WHERE id = 1"),
        Value::Null
    );
    assert_eq!(
        one(&mut s, "SELECT stddev_pop(pts) FROM scores WHERE id = 1"),
        Value::Float64(0.0)
    );
    // AVG stays DOUBLE.
    match one(&mut s, "SELECT avg(pts) FROM scores WHERE team = 'b'") {
        Value::Float64(f) => assert_eq!(f, 10.0),
        other => panic!("avg type changed: {other:?}"),
    }
}

#[test]
fn grouping_sets_cube_rollup() {
    let (_d, _db, mut s) = open("grouping");
    seed_scores(&mut s);
    // ROLLUP(team): per-team + grand total.
    let r = rows(
        &mut s,
        "SELECT team, sum(pts) FROM scores GROUP BY ROLLUP(team) ORDER BY 2",
    );
    assert_eq!(r.len(), 3);
    assert_eq!(r[2], vec![Value::Null, Value::Int64(70)]);
    // GROUPING SETS with explicit empty set.
    let r = rows(
        &mut s,
        "SELECT team, count(*) FROM scores GROUP BY GROUPING SETS ((team), ()) ORDER BY 2, 1",
    );
    assert_eq!(r.len(), 3);
    // CUBE over one column = rollup here.
    let r = rows(
        &mut s,
        "SELECT team, sum(pts) FROM scores GROUP BY CUBE(team)",
    );
    assert_eq!(r.len(), 3);
    // Two-column rollup: (team,pts),(team),().
    let r = rows(
        &mut s,
        "SELECT team, pts, count(*) FROM scores GROUP BY ROLLUP(team, pts)",
    );
    assert_eq!(r.len(), 4 + 2 + 1);
}

#[test]
fn strict_group_by_opt_in() {
    let (_d, _db, mut s) = open("strict");
    seed_scores(&mut s);
    // Default lenient behavior preserved.
    assert_eq!(
        rows(
            &mut s,
            "SELECT team, pts, count(*) FROM scores GROUP BY team"
        )
        .len(),
        2
    );
    exec(&mut s, "SET strict_group_by = true");
    assert_eq!(
        one(&mut s, "SHOW strict_group_by"),
        Value::Text("on".into())
    );
    assert!(err(
        &mut s,
        "SELECT team, pts, count(*) FROM scores GROUP BY team"
    )
    .contains("strict_group_by"));
    assert_eq!(
        rows(&mut s, "SELECT team, count(*) FROM scores GROUP BY team").len(),
        2
    );
    exec(&mut s, "SET strict_group_by = false");
    assert_eq!(
        rows(
            &mut s,
            "SELECT team, pts, count(*) FROM scores GROUP BY team"
        )
        .len(),
        2
    );
}

// ---------------------------------------------------------------------
// Scalars and operators
// ---------------------------------------------------------------------

#[test]
fn scalar_functions_math_string_date() {
    let (_d, _db, mut s) = open("scalars");
    assert_eq!(
        vazi_sql::format_value(&one(&mut s, "SELECT round(2.567, 2)")),
        "2.57"
    );
    assert_eq!(
        vazi_sql::format_value(&one(&mut s, "SELECT floor(2.9)")),
        "2"
    );
    assert_eq!(
        vazi_sql::format_value(&one(&mut s, "SELECT ceil(2.1)")),
        "3"
    );
    assert_eq!(one(&mut s, "SELECT power(2, 10)"), Value::Int64(1024));
    assert_eq!(
        vazi_sql::format_value(&one(&mut s, "SELECT sqrt(16)")),
        "4.0"
    );
    assert_eq!(
        one(&mut s, "SELECT replace('a-b-c', '-', '+')"),
        Value::Text("a+b+c".into())
    );
    assert_eq!(
        one(&mut s, "SELECT left('hello', 2)"),
        Value::Text("he".into())
    );
    assert_eq!(
        one(&mut s, "SELECT right('hello', 2)"),
        Value::Text("lo".into())
    );
    assert_eq!(
        one(&mut s, "SELECT split_part('a,b,c', ',', 2)"),
        Value::Text("b".into())
    );
    assert_eq!(
        one(&mut s, "SELECT repeat('ab', 3)"),
        Value::Text("ababab".into())
    );
    assert_eq!(
        one(&mut s, "SELECT reverse('abc')"),
        Value::Text("cba".into())
    );
    assert_eq!(
        one(&mut s, "SELECT initcap('hello world')"),
        Value::Text("Hello World".into())
    );
    assert_eq!(
        one(&mut s, "SELECT extract(year FROM DATE '2026-12-20')"),
        Value::Int64(2026)
    );
    assert_eq!(
        one(
            &mut s,
            "SELECT extract(month FROM TIMESTAMP '2026-12-20 10:30:00')"
        ),
        Value::Int64(12)
    );
    assert_eq!(
        vazi_sql::format_value(&one(
            &mut s,
            "SELECT date_trunc('month', TIMESTAMP '2026-12-20 10:30:00')"
        )),
        "2026-12-01 00:00:00"
    );
    assert!(matches!(one(&mut s, "SELECT current_date"), Value::Date(_)));
    assert!(matches!(one(&mut s, "SELECT current_time"), Value::Time(_)));
    assert_eq!(
        one(&mut s, "SELECT current_user"),
        Value::Text("vazi".into())
    );
    assert_eq!(
        one(&mut s, "SELECT encode('hello', 'base64')"),
        Value::Text("aGVsbG8=".into())
    );
    assert_eq!(
        one(&mut s, "SELECT decode('aGVsbG8=', 'base64')"),
        Value::Binary(b"hello".to_vec())
    );
    assert_eq!(
        one(&mut s, "SELECT encode('hi', 'hex')"),
        Value::Text("6869".into())
    );
    assert_eq!(
        one(&mut s, "SELECT trim(both 'x' from 'xxhixx')"),
        Value::Text("hi".into())
    );
    assert_eq!(
        one(&mut s, "SELECT substring('hello' from 2 for 3)"),
        Value::Text("ell".into())
    );
    assert_eq!(
        one(&mut s, "SELECT position('ll' in 'hello')"),
        Value::Int64(3)
    );
}

#[test]
fn operators_ilike_distinct_any_subscript_bitwise() {
    let (_d, _db, mut s) = open("operators");
    assert_eq!(one(&mut s, "SELECT 'Hello' ILIKE 'h%o'"), Value::Bool(true));
    assert_eq!(
        one(&mut s, "SELECT 'Hello' NOT ILIKE 'h%o'"),
        Value::Bool(false)
    );
    assert_eq!(
        one(&mut s, "SELECT NULL IS DISTINCT FROM 1"),
        Value::Bool(true)
    );
    assert_eq!(
        one(&mut s, "SELECT NULL IS NOT DISTINCT FROM NULL"),
        Value::Bool(true)
    );
    assert_eq!(one(&mut s, "SELECT NULL IS UNKNOWN"), Value::Bool(true));
    assert_eq!(one(&mut s, "SELECT true IS TRUE"), Value::Bool(true));
    assert_eq!(one(&mut s, "SELECT false IS NOT TRUE"), Value::Bool(true));
    exec(
        &mut s,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, tags TEXT[])",
    );
    exec(&mut s, "INSERT INTO t VALUES (1, ARRAY['a','b','c'])");
    assert_eq!(
        one(&mut s, "SELECT tags[2] FROM t"),
        Value::Text("b".into())
    );
    assert_eq!(one(&mut s, "SELECT tags[9] FROM t"), Value::Null);
    assert_eq!(
        one(&mut s, "SELECT 'b' = ANY(tags) FROM t"),
        Value::Bool(true)
    );
    assert_eq!(
        one(&mut s, "SELECT 'z' = ANY(tags) FROM t"),
        Value::Bool(false)
    );
    assert_eq!(one(&mut s, "SELECT 6 & 3"), Value::Int64(2));
    assert_eq!(one(&mut s, "SELECT 6 | 3"), Value::Int64(7));
    assert_eq!(one(&mut s, "SELECT 6 # 3"), Value::Int64(5));
    assert_eq!(one(&mut s, "SELECT ~0"), Value::Int64(-1));
    assert_eq!(one(&mut s, "SELECT 1 << 4"), Value::Int64(16));
    assert_eq!(one(&mut s, "SELECT 256 >> 4"), Value::Int64(16));
    assert_eq!(one(&mut s, "SELECT 2 ^ 10"), Value::Int64(1024));
    assert_eq!(one(&mut s, "SELECT -2 ^ 2"), Value::Int64(-4));
    assert_eq!(one(&mut s, "SELECT 2 ^ 3 ^ 2"), Value::Int64(512));
}

#[test]
fn generate_series_and_unnest_in_from() {
    let (_d, _db, mut s) = open("series");
    assert_eq!(
        col_ints(&mut s, "SELECT * FROM generate_series(1, 5)"),
        vec![1, 2, 3, 4, 5]
    );
    assert_eq!(
        col_ints(&mut s, "SELECT n FROM generate_series(10, 0, -3) AS g(n)"),
        vec![10, 7, 4, 1]
    );
    assert_eq!(
        col_ints(&mut s, "SELECT * FROM generate_series(5, 1)"),
        Vec::<i64>::new()
    );
    assert!(err(&mut s, "SELECT * FROM generate_series(1, 5, 0)").contains("zero"));
    exec(
        &mut s,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, tags TEXT[])",
    );
    exec(&mut s, "INSERT INTO t VALUES (1, ARRAY['a','b'])");
    let r = rows(&mut s, "SELECT * FROM unnest(ARRAY['x','y'])");
    assert_eq!(r.len(), 2);
    assert_eq!(r[0][0], Value::Text("x".into()));
}

// ---------------------------------------------------------------------
// SELECT ... FOR UPDATE / FOR SHARE locking
// ---------------------------------------------------------------------

#[test]
fn for_update_conflict_and_skip_locked() {
    let (_d, db, mut s1) = open("locking");
    exec(
        &mut s1,
        "CREATE TABLE jobs (id BIGINT PRIMARY KEY, done BOOLEAN)",
    );
    exec(
        &mut s1,
        "INSERT INTO jobs VALUES (1, false),(2, false),(3, false)",
    );
    let mut s2 = db.session();

    exec(&mut s1, "BEGIN");
    let r = rows(
        &mut s1,
        "SELECT id FROM jobs WHERE done = false ORDER BY id LIMIT 1 FOR UPDATE",
    );
    assert_eq!(r, vec![vec![Value::Int64(1)]]);

    // Second session: NOWAIT on the locked row conflicts; SKIP LOCKED
    // takes the next job (queue pattern).
    exec(&mut s2, "BEGIN");
    assert!(err(
        &mut s2,
        "SELECT id FROM jobs WHERE id = 1 FOR UPDATE NOWAIT"
    )
    .contains("locked"));
    // The conflict aborted s2's transaction (Postgres NOWAIT semantics).
    exec(&mut s2, "ROLLBACK");
    exec(&mut s2, "BEGIN");
    let r = rows(
        &mut s2,
        "SELECT id FROM jobs WHERE done = false ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED",
    );
    assert_eq!(r, vec![vec![Value::Int64(2)]]);
    // Plain UPDATE of a row locked by s1 is blocked too.
    assert!(err(&mut s2, "UPDATE jobs SET done = true WHERE id = 1").contains("locked"));
    exec(&mut s2, "COMMIT");

    // After s1 commits, the row is free again.
    exec(&mut s1, "COMMIT");
    exec(&mut s2, "BEGIN");
    let r = rows(
        &mut s2,
        "SELECT id FROM jobs WHERE id = 1 FOR UPDATE NOWAIT",
    );
    assert_eq!(r.len(), 1);
    exec(&mut s2, "ROLLBACK");
}

#[test]
fn for_share_compatibility() {
    let (_d, db, mut s1) = open("locking-share");
    exec(&mut s1, "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)");
    exec(&mut s1, "INSERT INTO t VALUES (1, 10)");
    let mut s2 = db.session();
    exec(&mut s1, "BEGIN");
    exec(&mut s1, "SELECT * FROM t WHERE id = 1 FOR SHARE");
    // Another FOR SHARE is compatible.
    exec(&mut s2, "BEGIN");
    exec(&mut s2, "SELECT * FROM t WHERE id = 1 FOR SHARE NOWAIT");
    // FOR UPDATE conflicts with the share locks.
    let mut s3 = db.session();
    exec(&mut s3, "BEGIN");
    assert!(err(&mut s3, "SELECT * FROM t WHERE id = 1 FOR UPDATE NOWAIT").contains("locked"));
    exec(&mut s3, "ROLLBACK");
    exec(&mut s1, "COMMIT");
    exec(&mut s2, "COMMIT");
    // Autocommit FOR UPDATE releases immediately.
    exec(&mut s1, "SELECT * FROM t WHERE id = 1 FOR UPDATE");
    exec(&mut s2, "BEGIN");
    exec(&mut s2, "SELECT * FROM t WHERE id = 1 FOR UPDATE NOWAIT");
    exec(&mut s2, "ROLLBACK");
}

// ---------------------------------------------------------------------
// Lease persistence across restart (retirement guard)
// ---------------------------------------------------------------------

fn two_revisions(tag: &str, ttl_millis: Option<u64>) -> (PathBuf, Arc<VaziDb>, Session) {
    use vazi_core::RevisionId;
    use vazi_sql::compat::ConnectOptions;
    let dir = temp_dir(tag);
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    exec(&mut s, "CREATE TABLE t (id BIGINT PRIMARY KEY)");
    // Old client pins revision 1 before the next DDL moves the head.
    let mut options = ConnectOptions::new("old-client", "1.0").revision(RevisionId(1));
    options.lease_ttl_millis = ttl_millis;
    let old = db.connect(options).unwrap();
    exec(&mut s, "CREATE TABLE u (id BIGINT PRIMARY KEY)");
    s.disconnect();
    drop(s);
    (dir, db, old)
}

#[test]
fn lease_survives_restart_and_blocks_retirement() {
    use vazi_core::RevisionId;
    let (dir, db, session) = two_revisions("lease-restart", None);
    // Process "crashes": forget the session so Drop never releases.
    std::mem::forget(session);
    drop(db);
    // Restart: lease loaded from sidecar, retirement still blocked.
    let db = VaziDb::open(&dir).unwrap();
    let err = db.retire_revision(RevisionId(1)).unwrap_err();
    assert!(err.message.contains("old-client"), "{}", err.message);
    assert_eq!(db.sessions_for_revision(RevisionId(1)).len(), 1);
}

#[test]
fn expired_lease_pruned_on_open_retirement_allowed() {
    use vazi_core::RevisionId;
    let (dir, db, session) = two_revisions("lease-expired", Some(50));
    std::mem::forget(session);
    drop(db);
    std::thread::sleep(std::time::Duration::from_millis(150));
    let db = VaziDb::open(&dir).unwrap();
    assert_eq!(db.sessions_for_revision(RevisionId(1)).len(), 0);
    db.retire_revision(RevisionId(1)).unwrap();
}

#[test]
fn lease_release_persists() {
    use vazi_core::RevisionId;
    let (dir, db, mut session) = two_revisions("lease-release", None);
    session.disconnect();
    drop(session);
    drop(db);
    let db = VaziDb::open(&dir).unwrap();
    assert_eq!(db.sessions_for_revision(RevisionId(1)).len(), 0);
    db.retire_revision(RevisionId(1)).unwrap();
}

#[test]
fn corrupt_lease_sidecar_fails_open_loudly() {
    let (dir, db, session) = two_revisions("lease-corrupt", None);
    drop(session);
    drop(db);
    std::fs::write(dir.join("vazi-leases.txt"), "not a lease file\n").unwrap();
    let err = VaziDb::open(&dir).err().expect("open must fail");
    assert!(err.message.contains("lease"), "{}", err.message);
}

#[test]
fn default_placeholder_for_identity_and_generated() {
    let (_d, _db, mut s) = open("default-identity");
    exec(
        &mut s,
        "CREATE TABLE t (id BIGINT GENERATED ALWAYS AS IDENTITY, v BIGINT, \
         doubled BIGINT GENERATED ALWAYS AS (v * 2) STORED)",
    );
    exec(
        &mut s,
        "INSERT INTO t (id, v, doubled) VALUES (DEFAULT, 21, DEFAULT)",
    );
    assert_eq!(
        rows(&mut s, "SELECT id, doubled FROM t"),
        vec![vec![Value::Int64(1), Value::Int64(42)]]
    );
    assert!(err(&mut s, "INSERT INTO t (id, v) VALUES (99, 1)").contains("identity"));
    exec(&mut s, "UPDATE t SET id = DEFAULT");
    assert_eq!(one(&mut s, "SELECT id FROM t"), Value::Int64(2));
    // Drop the PK constraint of a table created with a single-column PK.
    exec(&mut s, "CREATE TABLE p (id BIGINT PRIMARY KEY, v BIGINT)");
    exec(&mut s, "INSERT INTO p VALUES (1, 10)");
    exec(&mut s, "ALTER TABLE p DROP CONSTRAINT pk_p");
    exec(&mut s, "INSERT INTO p VALUES (1, 20)");
    assert_eq!(one(&mut s, "SELECT count(*) FROM p"), Value::Int64(2));
}
