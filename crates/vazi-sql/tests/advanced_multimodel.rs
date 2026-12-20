//! Advanced multi-model / security / SQL increments: VECTOR type +
//! exact search + persisted vector index, graph traversal,
//! time-series bucketing, document operations, row-level security,
//! schemas + search_path, SQL functions/procedures, SHOW STATS and
//! the session plan cache. Everything here runs through the public
//! Session API against a real on-disk database.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use vazi_sql::{QueryResult, Session, VaziDb};
use vazi_types::Value;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_db(tag: &str) -> (PathBuf, Arc<VaziDb>) {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("vazi-advanced-{tag}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = VaziDb::open(&dir).unwrap();
    (dir, db)
}

fn one(session: &mut Session, sql: &str) -> Value {
    let result = session.execute(sql, &[]).unwrap();
    assert_eq!(result.rows.len(), 1, "{sql} -> {result:?}");
    result.rows[0][0].clone()
}

fn as_f64(value: &Value) -> f64 {
    match value {
        Value::Float64(x) => *x,
        Value::Float32(x) => *x as f64,
        Value::Int64(x) => *x as f64,
        other => panic!("expected number, got {other:?}"),
    }
}

fn ids(result: &QueryResult) -> Vec<i64> {
    result
        .rows
        .iter()
        .map(|row| match row[0] {
            Value::Int64(id) => id,
            ref other => panic!("expected id, got {other:?}"),
        })
        .collect()
}

// ---------------------------------------------------------------- VECTOR

#[test]
fn vector_type_functions_and_exact_search() {
    let (_dir, db) = temp_db("vector");
    let mut s = db.session();
    s.execute(
        "CREATE TABLE docs (id BIGINT PRIMARY KEY, title TEXT, embedding VECTOR(3))",
        &[],
    )
    .unwrap();
    s.execute(
        "INSERT INTO docs VALUES \
         (1, 'east', '[1,0,0]'), \
         (2, 'near-east', '[0.9,0.1,0]'), \
         (3, 'north', VECTOR '[0,1,0]'), \
         (4, 'west', '[-1,0,0]'), \
         (5, 'none', NULL)",
        &[],
    )
    .unwrap();

    // Scalar functions.
    assert_eq!(
        one(
            &mut s,
            "SELECT vector_dim(embedding) FROM docs WHERE id = 1"
        ),
        Value::Int64(3)
    );
    let sim = as_f64(&one(
        &mut s,
        "SELECT cosine_similarity('[1,0,0]', '[0,1,0]')",
    ));
    assert!(sim.abs() < 1e-9, "orthogonal cosine {sim}");
    let dist = as_f64(&one(&mut s, "SELECT l2_distance('[0,0]', '[3,4]')"));
    assert!((dist - 5.0).abs() < 1e-9);
    let dot = as_f64(&one(&mut s, "SELECT dot_product('[1,2]', '[3,4]')"));
    assert!((dot - 11.0).abs() < 1e-9);
    let norm = as_f64(&one(
        &mut s,
        "SELECT vector_norm(vector_normalize('[3,4]'))",
    ));
    assert!((norm - 1.0).abs() < 1e-6);

    // Ordering by cosine distance in plain SQL.
    let result = s
        .execute(
            "SELECT id FROM docs WHERE embedding IS NOT NULL \
             ORDER BY cosine_distance(embedding, '[1,0,0]') LIMIT 2",
            &[],
        )
        .unwrap();
    assert_eq!(ids(&result), vec![1, 2]);

    // Exact top-k table function (NULL embeddings skipped).
    let result = s
        .execute(
            "SELECT id, distance, similarity FROM vector_search('docs', 'embedding', '[1,0,0]', 3)",
            &[],
        )
        .unwrap();
    assert_eq!(ids(&result), vec![1, 2, 3]);
    assert!(as_f64(&result.rows[0][1]).abs() < 1e-9);
    assert!((as_f64(&result.rows[0][2]) - 1.0).abs() < 1e-9);

    // L2 metric.
    let result = s
        .execute(
            "SELECT id FROM vector_search('docs', 'embedding', '[0,1,0]', 1, 'l2')",
            &[],
        )
        .unwrap();
    assert_eq!(ids(&result), vec![3]);

    // Dimension / finiteness enforcement.
    for sql in [
        "INSERT INTO docs VALUES (6, 'bad-dim', '[1,0]')",
        "INSERT INTO docs VALUES (6, 'empty', '[]')",
        "SELECT cosine_similarity('[1,0]', '[1,0,0]')",
        "SELECT cosine_similarity('[0,0]', '[1,0]')",
        "SELECT * FROM vector_search('docs', 'embedding', '[1,0]', 2)",
        "SELECT * FROM vector_search('docs', 'embedding', '[1,0,0]', 0)",
        "SELECT * FROM vector_search('docs', 'title', '[1,0,0]', 2)",
    ] {
        assert!(s.execute(sql, &[]).is_err(), "should fail: {sql}");
    }
}

#[test]
fn vector_index_persists_and_validates_metric() {
    let (dir, db) = temp_db("vecindex");
    {
        let mut s = db.session();
        s.execute(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, embedding VECTOR(2))",
            &[],
        )
        .unwrap();
        s.execute(
            "INSERT INTO items VALUES (1, '[1,0]'), (2, '[0,1]'), (3, '[1,1]'), (4, '[-1,0]')",
            &[],
        )
        .unwrap();
        s.execute(
            "CREATE INDEX items_emb_idx ON items USING hnsw (embedding vector_cosine_ops) WITH (m = 8, ef_construction = 32)",
            &[],
        )
        .unwrap();
        // Metric mismatch against the index is an explicit error.
        assert!(s
            .execute(
                "SELECT id FROM vector_search('items', 'embedding', '[1,0]', 2, 'l2')",
                &[]
            )
            .is_err());
        let result = s
            .execute(
                "SELECT id FROM vector_search('items', 'embedding', '[1,0]', 2, 'cosine')",
                &[],
            )
            .unwrap();
        assert_eq!(ids(&result), vec![1, 3]);
        // DML keeps working with the index present.
        s.execute("INSERT INTO items VALUES (5, '[0.99,0.01]')", &[])
            .unwrap();
        s.execute("DELETE FROM items WHERE id = 5", &[]).unwrap();
        // Bad index definitions error explicitly.
        for sql in [
            "CREATE INDEX bad1 ON items USING vector (id)",
            "CREATE UNIQUE INDEX bad2 ON items USING vector (embedding)",
            "CREATE INDEX bad3 ON items USING vector (embedding) WITH (bogus = 1)",
            "CREATE INDEX bad4 ON items (embedding) WITH (lists = 4)",
        ] {
            assert!(s.execute(sql, &[]).is_err(), "should fail: {sql}");
        }
        s.disconnect();
    }
    // Reopen: index definition + centroids survive in the catalog.
    let db = VaziDb::open(&dir).unwrap();
    let catalog = db.catalog_snapshot();
    assert_eq!(catalog.vector_indexes.len(), 1);
    let vindex = &catalog.vector_indexes[0];
    assert_eq!(vindex.metric, "cosine");
    assert_eq!(vindex.method, "hnsw");
    assert_eq!(vindex.dimension, Some(2));
    assert_eq!(vindex.built_row_count, 4);
    assert!(!vindex.centroids.is_empty());
    let mut s = db.session();
    let result = s
        .execute(
            "SELECT id FROM vector_search('items', 'embedding', '[0,1]', 1)",
            &[],
        )
        .unwrap();
    assert_eq!(ids(&result), vec![2]);
    s.execute("DROP INDEX items_emb_idx", &[]).unwrap();
    assert!(db.catalog_snapshot().vector_indexes.is_empty());
}

// ----------------------------------------------------------------- GRAPH

#[test]
fn graph_traverse_bfs_cycles_and_directions() {
    let (_dir, db) = temp_db("graph");
    let mut s = db.session();
    s.execute("CREATE TABLE edges (src TEXT, dst TEXT)", &[])
        .unwrap();
    s.execute(
        "INSERT INTO edges VALUES ('a','b'), ('a','c'), ('b','d'), ('c','d'), \
         ('d','e'), ('e','b'), ('x','y')",
        &[],
    )
    .unwrap();

    let result = s
        .execute(
            "SELECT node, depth, path, parent FROM graph_traverse('edges', 'src', 'dst', 'a')",
            &[],
        )
        .unwrap();
    let nodes: Vec<(String, i64)> = result
        .rows
        .iter()
        .map(|r| {
            let node = match &r[0] {
                Value::Text(t) => t.clone(),
                other => panic!("{other:?}"),
            };
            let depth = match r[1] {
                Value::Int64(d) => d,
                ref other => panic!("{other:?}"),
            };
            (node, depth)
        })
        .collect();
    assert_eq!(
        nodes,
        vec![
            ("a".into(), 0),
            ("b".into(), 1),
            ("c".into(), 1),
            ("d".into(), 2),
            ("e".into(), 3),
        ],
        "cycle e->b must not revisit b"
    );
    // Path/parent of e.
    let e_row = &result.rows[4];
    assert_eq!(e_row[2], Value::Text("a>b>d>e".into()));
    assert_eq!(e_row[3], Value::Text("d".into()));

    // max_depth + direction.
    let result = s
        .execute(
            "SELECT node FROM graph_traverse('edges', 'src', 'dst', 'a', 1)",
            &[],
        )
        .unwrap();
    assert_eq!(result.rows.len(), 3);
    let result = s
        .execute(
            "SELECT node, depth FROM graph_traverse('edges', 'src', 'dst', 'e', 10, 'in') ORDER BY depth, node",
            &[],
        )
        .unwrap();
    assert_eq!(result.rows.len(), 5, "in-edges reach a,b,c,d,e: {result:?}");
    // Integer nodes keep their type.
    s.execute("CREATE TABLE links (a BIGINT, b BIGINT)", &[])
        .unwrap();
    s.execute("INSERT INTO links VALUES (1,2), (2,3)", &[])
        .unwrap();
    let result = s
        .execute("SELECT node FROM graph_traverse('links', 'a', 'b', 1)", &[])
        .unwrap();
    assert_eq!(ids(&result), vec![1, 2, 3]);
    // Errors are explicit.
    for sql in [
        "SELECT * FROM graph_traverse('edges', 'src', 'nope', 'a')",
        "SELECT * FROM graph_traverse('edges', 'src', 'dst', 'a', 1, 'sideways')",
        "SELECT * FROM graph_traverse('missing', 'src', 'dst', 'a')",
    ] {
        assert!(s.execute(sql, &[]).is_err(), "should fail: {sql}");
    }
}

// ------------------------------------------------------------ TIME SERIES

#[test]
fn time_bucket_downsample_and_gapfill() {
    let (_dir, db) = temp_db("timeseries");
    let mut s = db.session();
    s.execute(
        "CREATE TABLE metrics (ts TIMESTAMP, sensor TEXT, value DOUBLE PRECISION)",
        &[],
    )
    .unwrap();
    s.execute(
        "INSERT INTO metrics VALUES \
         (TIMESTAMP '2026-12-20 10:05:00', 's1', 10), \
         (TIMESTAMP '2026-12-20 10:25:00', 's1', 20), \
         (TIMESTAMP '2026-12-20 10:55:00', 's1', 30), \
         (TIMESTAMP '2026-12-20 11:10:00', 's1', 40)",
        &[],
    )
    .unwrap();

    // Hourly downsample with first/last by time.
    let result = s
        .execute(
            "SELECT time_bucket(INTERVAL '1 hour', ts) AS bucket, COUNT(*), AVG(value), \
                    first_by(value, ts), last_by(value, ts) \
             FROM metrics GROUP BY time_bucket(INTERVAL '1 hour', ts) ORDER BY bucket",
            &[],
        )
        .unwrap();
    assert_eq!(result.rows.len(), 2, "{result:?}");
    assert_eq!(result.rows[0][1], Value::Int64(3));
    assert!((as_f64(&result.rows[0][2]) - 20.0).abs() < 1e-9);
    assert_eq!(as_f64(&result.rows[0][3]), 10.0);
    assert_eq!(as_f64(&result.rows[0][4]), 30.0);
    assert_eq!(result.rows[1][1], Value::Int64(1));

    // 15-minute buckets + origin shift.
    assert_eq!(
        one(
            &mut s,
            "SELECT time_bucket(INTERVAL '15 minutes', TIMESTAMP '2026-12-20 10:22:00') = TIMESTAMP '2026-12-20 10:15:00'"
        ),
        Value::Bool(true)
    );
    // Month buckets align to the calendar.
    assert_eq!(
        one(
            &mut s,
            "SELECT time_bucket(INTERVAL '1 month', TIMESTAMP '2026-12-20 10:22:00') = TIMESTAMP '2026-12-01 00:00:00'"
        ),
        Value::Bool(true)
    );
    // Bad widths error.
    assert!(s
        .execute(
            "SELECT time_bucket(INTERVAL '0 seconds', TIMESTAMP '2026-12-20 10:22:00')",
            &[]
        )
        .is_err());

    // Gapfill via time_buckets LEFT JOIN (CTEs; FROM-subqueries are
    // not supported by this engine).
    let result = s
        .execute(
            "WITH b AS (SELECT generate_series AS bucket FROM time_buckets(TIMESTAMP '2026-12-20 10:00:00', TIMESTAMP '2026-12-20 12:00:00', INTERVAL '1 hour')), \
             m AS (SELECT time_bucket(INTERVAL '1 hour', ts) AS bucket, COUNT(*) AS n FROM metrics GROUP BY time_bucket(INTERVAL '1 hour', ts)) \
             SELECT b.bucket, COALESCE(m.n, 0) FROM b LEFT JOIN m ON m.bucket = b.bucket ORDER BY b.bucket",
            &[],
        )
        .unwrap();
    assert_eq!(result.rows.len(), 3, "{result:?}");
    assert_eq!(result.rows[0][1], Value::Int64(3));
    assert_eq!(result.rows[1][1], Value::Int64(1));
    assert_eq!(result.rows[2][1], Value::Int64(0));
}

// --------------------------------------------------------------- DOCUMENT

#[test]
fn document_native_operations() {
    let (_dir, db) = temp_db("document");
    let mut s = db.session();
    s.execute(
        "CREATE TABLE profiles (id BIGINT PRIMARY KEY, doc JSONB)",
        &[],
    )
    .unwrap();
    s.execute(
        "INSERT INTO profiles VALUES (1, '{\"name\":\"ibrahim\",\"tags\":[\"db\",\"rust\"],\"addr\":{\"city\":\"cairo\"}}')",
        &[],
    )
    .unwrap();

    assert_eq!(
        one(&mut s, "SELECT jsonb_typeof(doc) FROM profiles"),
        Value::Text("object".into())
    );
    assert_eq!(
        one(
            &mut s,
            "SELECT jsonb_array_length(doc -> 'tags') FROM profiles"
        ),
        Value::Int64(2)
    );
    assert_eq!(
        one(
            &mut s,
            "SELECT jsonb_contains(doc, '{\"addr\":{\"city\":\"cairo\"}}') FROM profiles"
        ),
        Value::Bool(true)
    );
    assert_eq!(
        one(
            &mut s,
            "SELECT jsonb_contains(doc, '{\"addr\":{\"city\":\"giza\"}}') FROM profiles"
        ),
        Value::Bool(false)
    );
    assert_eq!(
        one(
            &mut s,
            "SELECT jsonb_path_exists(doc, '$.addr.city') FROM profiles"
        ),
        Value::Bool(true)
    );
    assert_eq!(
        one(
            &mut s,
            "SELECT jsonb_path_exists(doc, '$.addr.zip') FROM profiles"
        ),
        Value::Bool(false)
    );
    // set / delete / merge round-trip through UPDATE.
    s.execute(
        "UPDATE profiles SET doc = jsonb_set(doc, '{addr,zip}', '11511')",
        &[],
    )
    .unwrap();
    assert_eq!(
        one(&mut s, "SELECT doc -> 'addr' ->> 'zip' FROM profiles"),
        Value::Text("11511".into())
    );
    s.execute("UPDATE profiles SET doc = jsonb_delete(doc, 'name')", &[])
        .unwrap();
    assert_eq!(
        one(
            &mut s,
            "SELECT jsonb_path_exists(doc, '$.name') FROM profiles"
        ),
        Value::Bool(false)
    );
    let merged = one(
        &mut s,
        "SELECT jsonb_merge('{\"a\":1,\"b\":{\"x\":1}}', '{\"b\":{\"y\":2},\"c\":3}') -> 'b' ->> 'y'",
    );
    assert_eq!(merged, Value::Text("2".into()));
    let built = one(
        &mut s,
        "SELECT jsonb_build_object('k', 42, 'nested', to_jsonb('v')) ->> 'k'",
    );
    assert_eq!(built, Value::Text("42".into()));
    let keys = one(&mut s, "SELECT jsonb_keys('{\"b\":1,\"a\":2}')");
    match keys {
        Value::Array(items) => assert_eq!(items.len(), 2),
        other => panic!("expected array, got {other:?}"),
    }
}

// -------------------------------------------------------------------- RLS

#[test]
fn row_level_security_enforced_for_identity_users() {
    let (dir, db) = temp_db("rls");
    let mut admin = db.session();
    admin.set_identity("admin", true);
    admin
        .execute(
            "CREATE TABLE notes (id BIGINT PRIMARY KEY, owner TEXT, body TEXT)",
            &[],
        )
        .unwrap();
    admin
        .execute(
            "INSERT INTO notes VALUES (1, 'alice', 'a1'), (2, 'alice', 'a2'), (3, 'bob', 'b1')",
            &[],
        )
        .unwrap();
    admin
        .execute(
            "CREATE POLICY own_notes ON notes USING (owner = current_user()) WITH CHECK (owner = current_user())",
            &[],
        )
        .unwrap();
    // Policy alone does not enable RLS (Postgres semantics).
    let mut alice = db.session();
    alice.set_identity("alice", false);
    assert_eq!(
        alice
            .execute("SELECT id FROM notes", &[])
            .unwrap()
            .rows
            .len(),
        3
    );
    admin
        .execute("ALTER TABLE notes ENABLE ROW LEVEL SECURITY", &[])
        .unwrap();

    // SELECT / UPDATE / DELETE see only own rows.
    let result = alice
        .execute("SELECT id FROM notes ORDER BY id", &[])
        .unwrap();
    assert_eq!(ids(&result), vec![1, 2]);
    assert_eq!(
        alice
            .execute("UPDATE notes SET body = 'hacked' WHERE id = 3", &[])
            .unwrap()
            .rows_affected,
        0
    );
    assert_eq!(
        alice
            .execute("DELETE FROM notes WHERE id = 3", &[])
            .unwrap()
            .rows_affected,
        0
    );
    // WITH CHECK: cannot insert or move a row to another owner.
    assert!(alice
        .execute("INSERT INTO notes VALUES (4, 'bob', 'forged')", &[])
        .is_err());
    assert!(alice
        .execute("UPDATE notes SET owner = 'bob' WHERE id = 1", &[])
        .is_err());
    alice
        .execute("INSERT INTO notes VALUES (4, 'alice', 'a3')", &[])
        .unwrap();
    // TRUNCATE would bypass policies: denied for non-admin identity.
    assert!(alice.execute("TRUNCATE notes", &[]).is_err());
    // ON CONFLICT against an invisible row errors instead of leaking.
    assert!(alice
        .execute(
            "INSERT INTO notes VALUES (3, 'alice', 'x') ON CONFLICT (id) DO NOTHING",
            &[]
        )
        .is_err());
    // Admin and embedded sessions bypass (documented, mirrors grants).
    assert_eq!(
        admin
            .execute("SELECT id FROM notes", &[])
            .unwrap()
            .rows
            .len(),
        4
    );
    let mut embedded = db.session();
    assert_eq!(
        embedded
            .execute("SELECT id FROM notes", &[])
            .unwrap()
            .rows
            .len(),
        4
    );
    // View is invoker-rights for RLS.
    admin
        .execute("CREATE VIEW all_notes AS SELECT id, owner FROM notes", &[])
        .unwrap();
    assert_eq!(
        alice
            .execute("SELECT id FROM all_notes", &[])
            .unwrap()
            .rows
            .len(),
        3
    );
    // SHOW POLICIES.
    let result = admin.execute("SHOW POLICIES ON notes", &[]).unwrap();
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0][6], Value::Bool(true));

    // Default-deny: enabled RLS with no policy for the command.
    admin
        .execute("CREATE TABLE secrets (id BIGINT PRIMARY KEY, v TEXT)", &[])
        .unwrap();
    admin
        .execute("INSERT INTO secrets VALUES (1, 's')", &[])
        .unwrap();
    admin
        .execute("ALTER TABLE secrets ENABLE ROW LEVEL SECURITY", &[])
        .unwrap();
    // New session pins the new revision that contains `secrets`.
    alice.disconnect();
    let mut alice = db.session();
    alice.set_identity("alice", false);
    assert_eq!(
        alice
            .execute("SELECT id FROM secrets", &[])
            .unwrap()
            .rows
            .len(),
        0
    );
    assert!(alice
        .execute("INSERT INTO secrets VALUES (2, 'x')", &[])
        .is_err());

    // Invalid policies rejected at creation.
    for sql in [
        "CREATE POLICY p1 ON notes USING (missing_col = 1)",
        "CREATE POLICY p2 ON notes USING (id IN (SELECT id FROM notes))",
        "CREATE POLICY p3 ON notes AS RESTRICTIVE USING (true)",
        "ALTER TABLE notes FORCE ROW LEVEL SECURITY",
    ] {
        assert!(admin.execute(sql, &[]).is_err(), "should fail: {sql}");
    }
    admin.disconnect();
    alice.disconnect();
    embedded.disconnect();

    // Persistence across reopen.
    let db = VaziDb::open(&dir).unwrap();
    let mut alice = db.session();
    alice.set_identity("alice", false);
    assert_eq!(
        alice
            .execute("SELECT id FROM notes", &[])
            .unwrap()
            .rows
            .len(),
        3
    );
    let mut bob = db.session();
    bob.set_identity("bob", false);
    let result = bob.execute("SELECT id FROM notes", &[]).unwrap();
    assert_eq!(ids(&result), vec![3]);
}

// ---------------------------------------------------------------- SCHEMAS

#[test]
fn schemas_namespaces_and_search_path() {
    let (dir, db) = temp_db("schemas");
    let mut s = db.session();
    s.execute("CREATE SCHEMA app", &[]).unwrap();
    assert!(s.execute("CREATE SCHEMA app", &[]).is_err());
    s.execute("CREATE SCHEMA IF NOT EXISTS app", &[]).unwrap();
    s.execute("CREATE TABLE users (id BIGINT PRIMARY KEY, src TEXT)", &[])
        .unwrap();
    s.execute(
        "CREATE TABLE app.users (id BIGINT PRIMARY KEY, src TEXT)",
        &[],
    )
    .unwrap();
    s.execute("INSERT INTO users VALUES (1, 'public')", &[])
        .unwrap();
    s.execute("INSERT INTO public.users VALUES (2, 'public2')", &[])
        .unwrap();
    s.execute("INSERT INTO app.users VALUES (1, 'app')", &[])
        .unwrap();

    // Default path resolves unqualified to public.
    assert_eq!(one(&mut s, "SELECT COUNT(*) FROM users"), Value::Int64(2));
    assert_eq!(
        one(&mut s, "SELECT src FROM app.users"),
        Value::Text("app".into())
    );
    // search_path preference for ambiguous names.
    s.execute("SET search_path = 'app, public'", &[]).unwrap();
    assert_eq!(
        one(&mut s, "SELECT src FROM users"),
        Value::Text("app".into())
    );
    assert_eq!(
        one(&mut s, "SHOW search_path"),
        Value::Text("app, public".into())
    );
    s.execute("SET search_path = 'public'", &[]).unwrap();
    assert_eq!(one(&mut s, "SELECT COUNT(*) FROM users"), Value::Int64(2));

    // Views/functions in schemas; unknown schema rejected.
    s.execute("CREATE VIEW app.user_view AS SELECT id FROM app.users", &[])
        .unwrap();
    assert_eq!(
        one(&mut s, "SELECT COUNT(*) FROM app.user_view"),
        Value::Int64(1)
    );
    assert!(s.execute("CREATE TABLE nope.t (id BIGINT)", &[]).is_err());
    let result = s.execute("SHOW SCHEMAS", &[]).unwrap();
    assert_eq!(result.rows.len(), 2);

    // ALTER TABLE SET SCHEMA moves the table.
    s.execute("CREATE TABLE movable (id BIGINT PRIMARY KEY)", &[])
        .unwrap();
    s.execute("INSERT INTO movable VALUES (7)", &[]).unwrap();
    s.execute("ALTER TABLE movable SET SCHEMA app", &[])
        .unwrap();
    assert_eq!(one(&mut s, "SELECT id FROM app.movable"), Value::Int64(7));
    assert!(s.execute("SELECT id FROM public.movable", &[]).is_err());

    // DROP SCHEMA restrict vs cascade.
    assert!(s.execute("DROP SCHEMA app", &[]).is_err());
    s.execute("DROP SCHEMA app CASCADE", &[]).unwrap();
    assert!(s.execute("SELECT id FROM app.users", &[]).is_err());
    assert_eq!(one(&mut s, "SELECT COUNT(*) FROM users"), Value::Int64(2));
    s.disconnect();

    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    assert_eq!(one(&mut s, "SELECT COUNT(*) FROM users"), Value::Int64(2));
}

// ------------------------------------------------- FUNCTIONS / PROCEDURES

#[test]
fn sql_functions_and_procedures() {
    let (dir, db) = temp_db("routines");
    let mut s = db.session();
    s.execute(
        "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT)",
        &[],
    )
    .unwrap();
    s.execute("INSERT INTO accounts VALUES (1, 100), (2, 50)", &[])
        .unwrap();

    s.execute(
        "CREATE FUNCTION taxed(amount BIGINT, rate DOUBLE PRECISION) RETURNS DOUBLE PRECISION \
         LANGUAGE sql IMMUTABLE AS $$ amount * rate $$",
        &[],
    )
    .unwrap();
    assert_eq!(as_f64(&one(&mut s, "SELECT taxed(200, 0.1)")), 20.0);
    // In WHERE over real rows.
    let result = s
        .execute(
            "SELECT id FROM accounts WHERE taxed(balance, 0.5) > 40 ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(ids(&result), vec![1]);
    // $n form + overload by arity.
    s.execute(
        "CREATE FUNCTION taxed(amount BIGINT) RETURNS BIGINT LANGUAGE sql IMMUTABLE AS 'SELECT $1 / 10'",
        &[],
    )
    .unwrap();
    assert_eq!(one(&mut s, "SELECT taxed(200)"), Value::Int64(20));
    // Volatility + unknown argument enforcement.
    for sql in [
        "CREATE FUNCTION bad1(x BIGINT) RETURNS DOUBLE PRECISION LANGUAGE sql IMMUTABLE AS $$ x + random() $$",
        "CREATE FUNCTION bad2(x BIGINT) RETURNS TEXT LANGUAGE sql IMMUTABLE AS $$ current_user() $$",
        "CREATE FUNCTION bad3(x BIGINT) RETURNS BIGINT LANGUAGE sql AS $$ x + y $$",
        "CREATE FUNCTION bad4(x BIGINT) RETURNS BIGINT LANGUAGE sql AS $$ (SELECT MAX(balance) FROM accounts) $$",
    ] {
        assert!(s.execute(sql, &[]).is_err(), "should fail: {sql}");
    }
    // STABLE may read the session user.
    s.execute(
        "CREATE FUNCTION whoami() RETURNS TEXT LANGUAGE sql STABLE AS $$ current_user() $$",
        &[],
    )
    .unwrap();

    // Procedure: atomic multi-statement body with named args.
    s.execute(
        "CREATE PROCEDURE transfer(from_id BIGINT, to_id BIGINT, amount BIGINT) \
         LANGUAGE sql AS $$ \
           UPDATE accounts SET balance = balance - amount WHERE id = from_id; \
           UPDATE accounts SET balance = balance + amount WHERE id = to_id \
         $$",
        &[],
    )
    .unwrap();
    s.execute("CALL transfer(1, 2, 30)", &[]).unwrap();
    assert_eq!(
        one(&mut s, "SELECT balance FROM accounts WHERE id = 1"),
        Value::Int64(70)
    );
    assert_eq!(
        one(&mut s, "SELECT balance FROM accounts WHERE id = 2"),
        Value::Int64(80)
    );
    // Failing body rolls back the whole CALL (autocommit).
    s.execute(
        "CREATE PROCEDURE broken() LANGUAGE sql AS $$ \
           UPDATE accounts SET balance = 0 WHERE id = 1; \
           INSERT INTO accounts VALUES (1, 999) \
         $$",
        &[],
    )
    .unwrap();
    assert!(s.execute("CALL broken()", &[]).is_err());
    assert_eq!(
        one(&mut s, "SELECT balance FROM accounts WHERE id = 1"),
        Value::Int64(70),
        "CALL must be atomic"
    );
    // BEGIN..END form + SELECT result propagation.
    s.execute(
        "CREATE PROCEDURE rich() BEGIN SELECT id FROM accounts WHERE balance > 60 ORDER BY id; END",
        &[],
    )
    .unwrap();
    let result = s.execute("CALL rich()", &[]).unwrap();
    assert_eq!(ids(&result), vec![1, 2]);
    // DDL / txn control in bodies rejected.
    for sql in [
        "CREATE PROCEDURE p1() LANGUAGE sql AS $$ CREATE TABLE t (id BIGINT) $$",
        "CREATE PROCEDURE p2() LANGUAGE sql AS $$ COMMIT $$",
        "CALL missing_proc()",
        "CALL transfer(1, 2)",
    ] {
        assert!(s.execute(sql, &[]).is_err(), "should fail: {sql}");
    }
    let result = s.execute("SHOW FUNCTIONS", &[]).unwrap();
    assert!(result.rows.len() >= 5, "{result:?}");
    s.disconnect();

    // Routines persist.
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    assert_eq!(one(&mut s, "SELECT taxed(50)"), Value::Int64(5));
    s.execute("CALL transfer(2, 1, 10)", &[]).unwrap();
    assert_eq!(
        one(&mut s, "SELECT balance FROM accounts WHERE id = 1"),
        Value::Int64(80)
    );
    s.execute("DROP FUNCTION taxed(BIGINT)", &[]).unwrap();
    assert!(s.execute("SELECT taxed(50)", &[]).is_err());
    s.execute("DROP PROCEDURE transfer", &[]).unwrap();
    assert!(s.execute("CALL transfer(1, 2, 1)", &[]).is_err());
}

// ------------------------------------------------------- STATS / PLAN CACHE

#[test]
fn show_stats_and_plan_cache() {
    let (_dir, db) = temp_db("stats");
    let mut s = db.session();
    s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)", &[])
        .unwrap();
    s.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, NULL)", &[])
        .unwrap();
    let result = s.execute("SHOW STATS t", &[]).unwrap();
    assert!(result.rows.is_empty(), "no stats before ANALYZE");
    s.execute("ANALYZE t", &[]).unwrap();
    let result = s.execute("SHOW STATS t", &[]).unwrap();
    assert_eq!(result.rows.len(), 2, "{result:?}");
    assert_eq!(result.rows[0][2], Value::Int64(3));

    // Plan cache: same SQL text twice = one miss + hits.
    s.execute("SELECT id FROM t WHERE id = 1", &[]).unwrap();
    s.execute("SELECT id FROM t WHERE id = 1", &[]).unwrap();
    let shown = one(&mut s, "SHOW plan_cache");
    match shown {
        Value::Text(text) => {
            assert!(text.contains("hits="), "{text}");
            assert!(!text.contains("hits=0"), "expected cache hits: {text}");
        }
        other => panic!("{other:?}"),
    }
}

// ------------------------------------------------------------ COMPATIBILITY

#[test]
fn catalog_compatibility_old_and_new() {
    // A catalog without advanced features serializes without any new
    // extension lines (byte-compatible shape for older binaries),
    // and an old catalog text (no extension lines) loads with empty
    // advanced collections.
    let mut catalog = vazi_catalog::Catalog::default();
    catalog
        .create_table(
            "plain",
            vec![vazi_catalog::NewColumn {
                name: "id".into(),
                ty: vazi_catalog::SqlType::Int64,
                nullable: false,
                primary_key: true,
                unique: false,
                default: None,
                default_expr: None,
                generated_expr: None,
                identity: false,
                identity_always: false,
            }],
        )
        .unwrap();
    let text = catalog.serialize();
    for marker in [
        "\nschema ",
        "\nrls ",
        "\npolicy ",
        "\nfunction ",
        "\nprocedure ",
        "\nvecindex ",
    ] {
        assert!(!text.contains(marker), "unexpected {marker:?} in:\n{text}");
    }
    let loaded = vazi_catalog::Catalog::deserialize(&text).unwrap();
    assert!(loaded.schemas.is_empty());
    assert!(loaded.policies.is_empty());
    assert!(loaded.functions.is_empty());
    assert!(loaded.vector_indexes.is_empty());

    // Advanced catalog round-trips, including complex argument types.
    let (_dir, db) = temp_db("compat");
    let mut s = db.session();
    s.execute("CREATE SCHEMA app", &[]).unwrap();
    s.execute(
        "CREATE TABLE app.docs (id BIGINT PRIMARY KEY, owner TEXT, embedding VECTOR(4), price DECIMAL(10,2))",
        &[],
    )
    .unwrap();
    s.execute(
        "CREATE FUNCTION app.score(price DECIMAL(10,2), emb VECTOR(4)) RETURNS DOUBLE PRECISION \
         LANGUAGE sql IMMUTABLE AS $$ price * vector_norm(emb) $$",
        &[],
    )
    .unwrap();
    s.execute(
        "CREATE POLICY own ON app.docs USING (owner = current_user())",
        &[],
    )
    .unwrap();
    s.execute("ALTER TABLE app.docs ENABLE ROW LEVEL SECURITY", &[])
        .unwrap();
    s.execute(
        "CREATE INDEX app.docs_emb ON app.docs USING ivfflat (embedding) WITH (lists = 4, metric = 'l2')",
        &[],
    )
    .unwrap();
    let snapshot = db.catalog_snapshot();
    let text = snapshot.serialize();
    let loaded = vazi_catalog::Catalog::deserialize(&text).unwrap();
    assert_eq!(loaded.schemas, vec!["app".to_string()]);
    assert_eq!(loaded.policies.len(), 1);
    assert_eq!(loaded.functions.len(), 1);
    assert_eq!(loaded.functions[0].args.len(), 2);
    assert_eq!(loaded.vector_indexes.len(), 1);
    assert_eq!(loaded.vector_indexes[0].metric, "l2");
    assert!(loaded.rls_enabled(loaded.table("app.docs").unwrap().id));
    // The schema-qualified function is callable.
    assert_eq!(
        as_f64(&one(&mut s, "SELECT app.score(2.0, '[3,4,0,0]')")),
        10.0
    );
}

#[test]
fn srf_grant_checks_and_explain() {
    let (_dir, db) = temp_db("srfgrants");
    let mut admin = db.session();
    admin.set_identity("admin", true);
    admin
        .execute(
            "CREATE TABLE docs (id BIGINT PRIMARY KEY, embedding VECTOR(2), secret TEXT)",
            &[],
        )
        .unwrap();
    admin
        .execute("INSERT INTO docs VALUES (1, '[1,0]', 's')", &[])
        .unwrap();
    admin
        .execute("CREATE TABLE edges (src TEXT, dst TEXT)", &[])
        .unwrap();
    admin
        .execute("INSERT INTO edges VALUES ('a', 'b')", &[])
        .unwrap();
    // Restrict alice to nothing on docs/edges (grant on a dummy table).
    admin
        .execute("CREATE TABLE dummy (id BIGINT PRIMARY KEY)", &[])
        .unwrap();
    admin
        .execute("GRANT SELECT ON dummy TO alice", &[])
        .unwrap();
    let mut alice = db.session();
    alice.set_identity("alice", false);
    for sql in [
        "SELECT id FROM vector_search('docs', 'embedding', '[1,0]', 1)",
        "SELECT node FROM graph_traverse('edges', 'src', 'dst', 'a')",
        "CREATE SCHEMA nope",
        "CREATE FUNCTION f(x BIGINT) RETURNS BIGINT LANGUAGE sql AS $$ x $$",
        "CREATE POLICY p ON docs USING (true)",
    ] {
        assert!(alice.execute(sql, &[]).is_err(), "should be denied: {sql}");
    }
    // EXPLAIN shows the SRF plan without executing it.
    let result = admin
        .execute(
            "EXPLAIN SELECT id FROM vector_search('docs', 'embedding', '[1,0]', 1)",
            &[],
        )
        .unwrap();
    let plan = result
        .rows
        .iter()
        .map(|r| format!("{:?}", r[0]))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(plan.contains("Vector"), "plan: {plan}");
    let result = admin
        .execute(
            "EXPLAIN SELECT node FROM graph_traverse('edges', 'src', 'dst', 'a')",
            &[],
        )
        .unwrap();
    let plan = result
        .rows
        .iter()
        .map(|r| format!("{:?}", r[0]))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(plan.contains("Graph"), "plan: {plan}");
}
