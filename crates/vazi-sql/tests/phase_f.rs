//! Phase F next-wave: CASE/scalar functions, UPSERT, savepoints,
//! sequences/identity/generated, prepared statements, cursors, COPY,
//! ANALYZE, EXPLAIN JSON, SET/SHOW, advisory locks, flashback,
//! partial/expression/JSON indexes, persistent FTS/geo indexes,
//! strict permissions, semantic registry, lineage, contract tests.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use vazi_sql::VaziDb;
use vazi_types::Value;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "vazi-phase-f-test-{}-{tag}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn text(v: &Value) -> String {
    match v {
        Value::Text(s) => s.clone(),
        other => format!("{other:?}"),
    }
}

fn int(v: &Value) -> i64 {
    match v {
        Value::Int64(x) => *x,
        Value::Int32(x) => *x as i64,
        other => panic!("expected int, got {other:?}"),
    }
}

#[test]
fn case_and_scalar_functions() {
    let dir = temp_dir("case");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    let r = s
        .execute(
            "SELECT CASE WHEN 1 > 2 THEN 'a' WHEN 2 > 1 THEN 'b' ELSE 'c' END, \
             CASE 3 WHEN 1 THEN 'x' WHEN 3 THEN 'y' END, \
             GREATEST(1, 9, 4), LEAST(1, 9, 4), NULLIF(5, 5), NULLIF(5, 6), \
             CONCAT('a', '-', 'b'), CONCAT_WS('-', 'a', NULL, 'b'), \
             SUBSTRING('hello', 2, 3), TRIM('  hi  ')",
            &[],
        )
        .unwrap();
    let row = &r.rows[0];
    assert_eq!(text(&row[0]), "b");
    assert_eq!(text(&row[1]), "y");
    assert_eq!(int(&row[2]), 9);
    assert_eq!(int(&row[3]), 1);
    assert_eq!(row[4], Value::Null);
    assert_eq!(int(&row[5]), 5);
    assert_eq!(text(&row[6]), "a-b");
    assert_eq!(text(&row[7]), "a-b");
    assert_eq!(text(&row[8]), "ell");
    assert_eq!(text(&row[9]), "hi");
}

#[test]
fn upsert_do_nothing_and_do_update() {
    let dir = temp_dir("upsert");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute(
        "CREATE TABLE players (name TEXT PRIMARY KEY, score BIGINT)",
        &[],
    )
    .unwrap();
    s.execute("INSERT INTO players VALUES ('sara', 10)", &[])
        .unwrap();
    s.execute(
        "INSERT INTO players VALUES ('sara', 99) ON CONFLICT (name) DO NOTHING",
        &[],
    )
    .unwrap();
    let r = s.execute("SELECT score FROM players", &[]).unwrap();
    assert_eq!(int(&r.rows[0][0]), 10);
    s.execute(
        "INSERT INTO players VALUES ('sara', 5) ON CONFLICT (name) \
         DO UPDATE SET score = players.score + EXCLUDED.score",
        &[],
    )
    .unwrap();
    let r = s.execute("SELECT score FROM players", &[]).unwrap();
    assert_eq!(int(&r.rows[0][0]), 15);
    // No-target DO NOTHING catches any unique conflict.
    s.execute(
        "INSERT INTO players VALUES ('sara', 1) ON CONFLICT DO NOTHING",
        &[],
    )
    .unwrap();
    let r = s.execute("SELECT COUNT(*) FROM players", &[]).unwrap();
    assert_eq!(int(&r.rows[0][0]), 1);
}

#[test]
fn savepoint_rollback_release_and_error_recovery() {
    let dir = temp_dir("savepoint");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY)", &[])
        .unwrap();
    s.execute("BEGIN", &[]).unwrap();
    s.execute("INSERT INTO t VALUES (1)", &[]).unwrap();
    s.execute("SAVEPOINT sp1", &[]).unwrap();
    s.execute("INSERT INTO t VALUES (2)", &[]).unwrap();
    s.execute("ROLLBACK TO SAVEPOINT sp1", &[]).unwrap();
    s.execute("INSERT INTO t VALUES (3)", &[]).unwrap();
    s.execute("RELEASE SAVEPOINT sp1", &[]).unwrap();
    s.execute("COMMIT", &[]).unwrap();
    let r = s.execute("SELECT id FROM t ORDER BY id", &[]).unwrap();
    assert_eq!(r.rows.len(), 2);
    assert_eq!(int(&r.rows[0][0]), 1);
    assert_eq!(int(&r.rows[1][0]), 3);
    // Error inside txn, recover via savepoint.
    s.execute("BEGIN", &[]).unwrap();
    s.execute("SAVEPOINT ok", &[]).unwrap();
    assert!(s.execute("INSERT INTO t VALUES (1)", &[]).is_err());
    s.execute("ROLLBACK TO ok", &[]).unwrap();
    s.execute("INSERT INTO t VALUES (4)", &[]).unwrap();
    s.execute("COMMIT", &[]).unwrap();
    let r = s.execute("SELECT COUNT(*) FROM t", &[]).unwrap();
    assert_eq!(int(&r.rows[0][0]), 3);
}

#[test]
fn sequences_identity_serial_generated() {
    let dir = temp_dir("seq");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute("CREATE SEQUENCE order_seq START 100 INCREMENT 5", &[])
        .unwrap();
    let r = s.execute("SELECT nextval('order_seq')", &[]).unwrap();
    assert_eq!(int(&r.rows[0][0]), 100);
    let r = s
        .execute("SELECT nextval('order_seq'), currval('order_seq')", &[])
        .unwrap();
    assert_eq!(int(&r.rows[0][0]), 105);
    assert_eq!(int(&r.rows[0][1]), 105);
    s.execute("SELECT setval('order_seq', 200)", &[]).unwrap();
    let r = s.execute("SELECT nextval('order_seq')", &[]).unwrap();
    assert_eq!(int(&r.rows[0][0]), 205);
    s.execute("ALTER SEQUENCE order_seq RESTART WITH 1", &[])
        .unwrap();
    let r = s.execute("SELECT nextval('order_seq')", &[]).unwrap();
    assert_eq!(int(&r.rows[0][0]), 1);

    s.execute(
        "CREATE TABLE items (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, \
         qty BIGINT, price BIGINT, total BIGINT GENERATED ALWAYS AS (qty * price) STORED)",
        &[],
    )
    .unwrap();
    s.execute("INSERT INTO items (qty, price) VALUES (3, 10), (2, 7)", &[])
        .unwrap();
    let r = s
        .execute("SELECT id, total FROM items ORDER BY id", &[])
        .unwrap();
    assert_eq!(int(&r.rows[0][0]), 1);
    assert_eq!(int(&r.rows[0][1]), 30);
    assert_eq!(int(&r.rows[1][0]), 2);
    assert_eq!(int(&r.rows[1][1]), 14);
    // Explicit identity / generated values are rejected.
    assert!(s
        .execute("INSERT INTO items (id, qty, price) VALUES (9, 1, 1)", &[])
        .is_err());
    assert!(s
        .execute(
            "INSERT INTO items (qty, price, total) VALUES (1, 1, 1)",
            &[]
        )
        .is_err());
    // Generated recomputes on update.
    s.execute("UPDATE items SET qty = 4 WHERE id = 1", &[])
        .unwrap();
    let r = s
        .execute("SELECT total FROM items WHERE id = 1", &[])
        .unwrap();
    assert_eq!(int(&r.rows[0][0]), 40);

    s.execute(
        "CREATE TABLE serial_t (id BIGSERIAL PRIMARY KEY, name TEXT)",
        &[],
    )
    .unwrap();
    s.execute("INSERT INTO serial_t (name) VALUES ('a'), ('b')", &[])
        .unwrap();
    let r = s
        .execute("SELECT id FROM serial_t ORDER BY id", &[])
        .unwrap();
    assert_eq!(int(&r.rows[1][0]), 2);

    // Unknown invented currency is rejected at DDL with a clear error.
    let err = s
        .execute("CREATE TABLE bad (price MONEY(PTS))", &[])
        .unwrap_err();
    assert!(err.message.contains("PTS"), "{}", err.message);
}

#[test]
fn prepared_statements_and_cursors() {
    let dir = temp_dir("prep");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT)", &[])
        .unwrap();
    s.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')", &[])
        .unwrap();
    s.execute("PREPARE get_t AS SELECT name FROM t WHERE id = $1", &[])
        .unwrap();
    let r = s.execute("EXECUTE get_t(2)", &[]).unwrap();
    assert_eq!(text(&r.rows[0][0]), "b");
    s.execute("DEALLOCATE get_t", &[]).unwrap();
    assert!(s.execute("EXECUTE get_t(2)", &[]).is_err());

    s.execute("DECLARE cur CURSOR FOR SELECT id FROM t ORDER BY id", &[])
        .unwrap();
    let r = s.execute("FETCH NEXT FROM cur", &[]).unwrap();
    assert_eq!(r.rows.len(), 1);
    assert_eq!(int(&r.rows[0][0]), 1);
    let r = s.execute("FETCH 1 FROM cur", &[]).unwrap();
    assert_eq!(int(&r.rows[0][0]), 2);
    let r = s.execute("FETCH ALL FROM cur", &[]).unwrap();
    assert_eq!(r.rows.len(), 1);
    s.execute("CLOSE cur", &[]).unwrap();
    assert!(s.execute("FETCH NEXT FROM cur", &[]).is_err());
}

#[test]
fn copy_csv_json_round_trip() {
    let dir = temp_dir("copy");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT)", &[])
        .unwrap();
    s.execute("INSERT INTO t VALUES (1, 'سارة'), (2, 'a,b')", &[])
        .unwrap();
    let csv = dir.join("out.csv");
    s.execute(
        &format!(
            "COPY t TO '{}' WITH (FORMAT csv, HEADER true)",
            csv.display()
        ),
        &[],
    )
    .unwrap();
    s.execute("CREATE TABLE t2 (id BIGINT PRIMARY KEY, name TEXT)", &[])
        .unwrap();
    s.execute(
        &format!(
            "COPY t2 FROM '{}' WITH (FORMAT csv, HEADER true)",
            csv.display()
        ),
        &[],
    )
    .unwrap();
    let r = s.execute("SELECT name FROM t2 WHERE id = 2", &[]).unwrap();
    assert_eq!(text(&r.rows[0][0]), "a,b");

    let json = dir.join("out.json");
    s.execute(
        &format!("COPY t TO '{}' WITH (FORMAT json)", json.display()),
        &[],
    )
    .unwrap();
    s.execute("CREATE TABLE t3 (id BIGINT PRIMARY KEY, name TEXT)", &[])
        .unwrap();
    s.execute(
        &format!("COPY t3 FROM '{}' WITH (FORMAT json)", json.display()),
        &[],
    )
    .unwrap();
    let r = s.execute("SELECT COUNT(*) FROM t3", &[]).unwrap();
    assert_eq!(int(&r.rows[0][0]), 2);
}

#[test]
fn analyze_explain_json_set_show() {
    let dir = temp_dir("analyze");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT)", &[])
        .unwrap();
    s.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, NULL)", &[])
        .unwrap();
    let r = s.execute("ANALYZE t", &[]).unwrap();
    assert!(r.message.contains("ANALYZE"), "{}", r.message);
    let catalog = db.catalog_snapshot();
    assert_eq!(catalog.table_stats.len(), 1);
    assert_eq!(catalog.table_stats[0].row_count, 3);

    let r = s
        .execute("EXPLAIN (FORMAT JSON) SELECT * FROM t WHERE id = 1", &[])
        .unwrap();
    let rendered = r
        .rows
        .iter()
        .map(|row| text(&row[0]))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(rendered.contains("\"plan\""), "{rendered}");

    s.execute("SET statement_timeout = 5000", &[]).unwrap();
    let r = s.execute("SHOW statement_timeout", &[]).unwrap();
    assert_eq!(text(&r.rows[0][0]), "5000");
    assert_eq!(s.statement_timeout_ms(), 5000);
    s.execute("SET statement_timeout = 0", &[]).unwrap();
}

#[test]
fn advisory_locks_between_sessions() {
    let dir = temp_dir("locks");
    let db = VaziDb::open(&dir).unwrap();
    let mut a = db.session();
    let mut b = db.session();
    let r = a.execute("SELECT pg_try_advisory_lock(42)", &[]).unwrap();
    assert_eq!(r.rows[0][0], Value::Bool(true));
    let r = b.execute("SELECT pg_try_advisory_lock(42)", &[]).unwrap();
    assert_eq!(r.rows[0][0], Value::Bool(false));
    let r = a.execute("SELECT pg_advisory_unlock(42)", &[]).unwrap();
    assert_eq!(r.rows[0][0], Value::Bool(true));
    let r = b.execute("SELECT pg_try_advisory_lock(42)", &[]).unwrap();
    assert_eq!(r.rows[0][0], Value::Bool(true));
}

#[test]
fn partial_expression_and_json_indexes() {
    let dir = temp_dir("indexes");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute(
        "CREATE TABLE users (id BIGINT PRIMARY KEY, email TEXT, active BOOLEAN, data JSON)",
        &[],
    )
    .unwrap();
    // Partial unique: same email allowed when inactive.
    s.execute(
        "CREATE UNIQUE INDEX uq_active_email ON users (email) WHERE active = true",
        &[],
    )
    .unwrap();
    s.execute("INSERT INTO users VALUES (1, 'a@x.io', true, '{}')", &[])
        .unwrap();
    s.execute("INSERT INTO users VALUES (2, 'a@x.io', false, '{}')", &[])
        .unwrap();
    assert!(s
        .execute("INSERT INTO users VALUES (3, 'a@x.io', true, '{}')", &[])
        .is_err());
    // Expression unique on lower(email).
    // Existing rows collide on lower(email), so creation must fail.
    assert!(s
        .execute(
            "CREATE UNIQUE INDEX uq_lower_email ON users ((lower(email)))",
            &[],
        )
        .is_err());
    // JSON path expression index.
    s.execute(
        "CREATE UNIQUE INDEX uq_json_email ON users ((data ->> 'email'))",
        &[],
    )
    .unwrap();
    s.execute(
        "INSERT INTO users VALUES (4, 'b@x.io', false, '{\"email\":\"j@x.io\"}')",
        &[],
    )
    .unwrap();
    assert!(s
        .execute(
            "INSERT INTO users VALUES (5, 'c@x.io', false, '{\"email\":\"j@x.io\"}')",
            &[],
        )
        .is_err());
    // INCLUDE index creation.
    s.execute(
        "CREATE INDEX idx_email_inc ON users (email) INCLUDE (active)",
        &[],
    )
    .unwrap();
}

#[test]
fn flashback_as_of_timestamp() {
    let dir = temp_dir("flashback");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT)", &[])
        .unwrap();
    s.execute("INSERT INTO t VALUES (1, 'before')", &[])
        .unwrap();
    let mid = vazi_schema_now_micros();
    std::thread::sleep(std::time::Duration::from_millis(5));
    s.execute("UPDATE t SET name = 'after' WHERE id = 1", &[])
        .unwrap();
    s.execute("INSERT INTO t VALUES (2, 'new')", &[]).unwrap();
    let r = s
        .execute(
            &format!("SELECT name FROM t AS OF TIMESTAMP {mid} ORDER BY id"),
            &[],
        )
        .unwrap();
    assert_eq!(r.rows.len(), 1, "flashback sees only pre-update state");
    assert_eq!(text(&r.rows[0][0]), "before");
    let r = s.execute("SELECT COUNT(*) FROM t", &[]).unwrap();
    assert_eq!(int(&r.rows[0][0]), 2);
}

fn vazi_schema_now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64
}

#[test]
fn persistent_fts_and_geo_indexes() {
    let dir = temp_dir("ftsgeo");
    {
        let db = VaziDb::open(&dir).unwrap();
        let mut s = db.session();
        s.execute(
            "CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT, place GEO_POINT)",
            &[],
        )
        .unwrap();
        s.execute(
            "INSERT INTO docs VALUES (1, 'المدرسة كبيرة وجميلة', '30.0444,31.2357'), \
             (2, 'الجامعة بعيدة', '31.2001,29.9187')",
            &[],
        )
        .unwrap();
        db.create_fts_index("docs_fts", "docs", "body").unwrap();
        db.create_geo_index("docs_geo", "docs", "place").unwrap();
        let hits = db.search_fts_index("docs_fts", "مدرسة", 10).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(int(hits[0].pk.as_ref().unwrap()), 1);
        let hits = db
            .search_geo_index("docs_geo", 30.05, 31.24, 5.0, 10)
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(int(hits[0].pk.as_ref().unwrap()), 1);
        // Stale index rebuilds transparently after writes.
        s.execute(
            "INSERT INTO docs VALUES (3, 'مدرسة أخرى', '30.05,31.24')",
            &[],
        )
        .unwrap();
        let hits = db.search_fts_index("docs_fts", "مدرسة", 10).unwrap();
        assert_eq!(hits.len(), 2);
    }
    // Persisted across reopen.
    let db = VaziDb::open(&dir).unwrap();
    assert_eq!(db.fts_indexes().len(), 1);
    let hits = db.search_fts_index("docs_fts", "جامعة", 10).unwrap();
    assert_eq!(hits.len(), 1);
}

#[test]
fn strict_permissions_semantic_registry_lineage_contracts() {
    let dir = temp_dir("strict");
    let db = VaziDb::open(&dir).unwrap();
    let mut admin = db.session();
    admin
        .execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT)", &[])
        .unwrap();
    admin.execute("INSERT INTO t VALUES (1, 'a')", &[]).unwrap();
    admin.execute("SET strict_permissions = on", &[]).unwrap();
    let r = admin.execute("SHOW strict_permissions", &[]).unwrap();
    assert_eq!(text(&r.rows[0][0]), "on");
    assert!(db.strict_permissions());
    admin.execute("SET strict_permissions = off", &[]).unwrap();
    assert!(!db.strict_permissions());

    db.register_semantic_type(vazi_sql::phase_f::SemanticTypeDef {
        name: "PlayerScore".into(),
        base_type: "BIGINT".into(),
        unit: Some("points".into()),
        description: "game score".into(),
    })
    .unwrap();
    let exported = db.export_semantic_registry();
    assert!(exported.contains("PlayerScore"));

    let lineage = db.field_lineage("t", &Value::Int64(1));
    assert!(lineage.iter().any(|(f, at, _, _)| f == "name" && *at > 0));

    let revision = db.active_schema_revision().unwrap().id;
    let contracts = db.generate_contract_tests(revision).unwrap();
    assert!(contracts.contains("AS OF REVISION"));
    // Generated contract SQL actually runs.
    for stmt in contracts.lines().filter(|l| l.starts_with("SELECT")) {
        admin.execute(stmt.trim_end_matches(';'), &[]).unwrap();
    }
}
