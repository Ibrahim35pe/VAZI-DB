//! Phase A gap closure: overflow records, VACUUM, persistent indexes,
//! composite PK/indexes, FK + CHECK, subqueries/UNION/CTE/RETURNING/views,
//! new column types (ARRAY/ENUM/INTERVAL/TIMESTAMPTZ/FLOAT32/VARCHAR(n),
//! semantic quantities) and JSON extraction — all through SQL.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use vazi_sql::VaziDb;
use vazi_txn::IndexSource;
use vazi_types::Value;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "vazi-phase-a-test-{}-{tag}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn open(dir: &std::path::Path) -> (Arc<VaziDb>, vazi_sql::Session) {
    let db = VaziDb::open(dir).unwrap();
    let session = db.session();
    (db, session)
}

fn rows(session: &mut vazi_sql::Session, sql: &str) -> Vec<Vec<Value>> {
    session.execute(sql, &[]).unwrap().rows
}

fn one(session: &mut vazi_sql::Session, sql: &str) -> Value {
    let r = rows(session, sql);
    assert_eq!(r.len(), 1, "{sql} -> {r:?}");
    r[0][0].clone()
}

#[test]
fn overflow_records_via_sql_roundtrip_update_delete_reopen() {
    let dir = temp_dir("overflow");
    let big_text = "x".repeat(100 * 1024);
    let big_binary: Vec<u8> = (0..1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    {
        let (_db, mut s) = open(&dir);
        s.execute(
            "CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT, data BINARY)",
            &[],
        )
        .unwrap();
        s.execute(
            "INSERT INTO docs VALUES (1, $1, $2)",
            &[
                Value::Text(big_text.clone()),
                Value::Binary(big_binary.clone()),
            ],
        )
        .unwrap();
        s.execute("INSERT INTO docs VALUES (2, 'small', 'tiny')", &[])
            .unwrap();
        let r = rows(&mut s, "SELECT body, data FROM docs WHERE id = 1");
        assert_eq!(r[0][0], Value::Text(big_text.clone()));
        assert_eq!(r[0][1], Value::Binary(big_binary.clone()));
        // Update big -> small -> big again.
        s.execute("UPDATE docs SET body = 'shrunk' WHERE id = 1", &[])
            .unwrap();
        assert_eq!(
            one(&mut s, "SELECT body FROM docs WHERE id = 1"),
            Value::Text("shrunk".into())
        );
        s.execute(
            "UPDATE docs SET body = $1 WHERE id = 1",
            &[Value::Text(big_text.clone())],
        )
        .unwrap();
        assert_eq!(
            one(&mut s, "SELECT length(body) FROM docs WHERE id = 1"),
            Value::Int64(100 * 1024)
        );
        s.execute("DELETE FROM docs WHERE id = 2", &[]).unwrap();
        s.disconnect();
    }
    // Reopen: overflow chains survive (no checkpoint was taken; WAL replay).
    {
        let (_db, mut s) = open(&dir);
        let r = rows(&mut s, "SELECT body, data FROM docs WHERE id = 1");
        assert_eq!(r[0][0], Value::Text(big_text));
        assert_eq!(r[0][1], Value::Binary(big_binary));
        assert_eq!(one(&mut s, "SELECT count(*) FROM docs"), Value::Int64(1));
        s.disconnect();
    }
}

#[test]
fn vacuum_sql_and_api_reclaim_and_shrink() {
    let dir = temp_dir("vacuum");
    let (db, mut s) = open(&dir);
    s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, payload TEXT)", &[])
        .unwrap();
    let payload = "p".repeat(2000);
    s.execute("BEGIN", &[]).unwrap();
    for i in 0..100 {
        s.execute(
            "INSERT INTO t VALUES ($1, $2)",
            &[Value::Int64(i), Value::Text(payload.clone())],
        )
        .unwrap();
    }
    s.execute("COMMIT", &[]).unwrap();
    for round in 0..5 {
        s.execute(
            "UPDATE t SET payload = $1",
            &[Value::Text(format!("{round}").repeat(2000))],
        )
        .unwrap();
    }
    s.execute("DELETE FROM t WHERE id >= 10", &[]).unwrap();
    let result = s.execute("VACUUM", &[]).unwrap();
    assert!(
        result.message.starts_with("VACUUM versions_removed="),
        "{}",
        result.message
    );
    assert_eq!(one(&mut s, "SELECT count(*) FROM t"), Value::Int64(10));
    // Second vacuum via API: file must not grow, data intact.
    let report = db.vacuum().unwrap();
    assert!(report.bytes_after <= report.bytes_before, "{report:?}");
    assert_eq!(one(&mut s, "SELECT count(*) FROM t"), Value::Int64(10));
    s.disconnect();
    drop(db);
    let (_db, mut s) = open(&dir);
    assert_eq!(one(&mut s, "SELECT count(*) FROM t"), Value::Int64(10));
    s.disconnect();
}

#[test]
fn persistent_index_loads_from_disk_after_reopen() {
    let dir = temp_dir("index");
    {
        let (db, mut s) = open(&dir);
        s.execute(
            "CREATE TABLE users (id BIGINT PRIMARY KEY, email TEXT, age BIGINT)",
            &[],
        )
        .unwrap();
        s.execute("CREATE INDEX idx_email ON users (email)", &[])
            .unwrap();
        s.execute("BEGIN", &[]).unwrap();
        for i in 0..2000 {
            s.execute(
                "INSERT INTO users VALUES ($1, $2, $3)",
                &[
                    Value::Int64(i),
                    Value::Text(format!("user{i}@example.com")),
                    Value::Int64(i % 90),
                ],
            )
            .unwrap();
        }
        s.execute("COMMIT", &[]).unwrap();
        db.checkpoint().unwrap();
        s.disconnect();
    }
    {
        let (db, mut s) = open(&dir);
        let stats = db.index_stats();
        let idx = stats
            .iter()
            .find(|i| i.name == "idx_email")
            .expect("index stats");
        assert_eq!(
            idx.source,
            IndexSource::Disk,
            "index must load from on-disk B+Tree pages: {idx:?}"
        );
        assert_eq!(idx.entries, 2000);
        assert!(idx.pages > 1, "multi-page B+Tree expected: {idx:?}");
        assert!(idx.persisted);
        assert_eq!(
            one(
                &mut s,
                "SELECT id FROM users WHERE email = 'user1234@example.com'"
            ),
            Value::Int64(1234)
        );
        let explain = s
            .execute(
                "EXPLAIN SELECT id FROM users WHERE email = 'user1@example.com'",
                &[],
            )
            .unwrap();
        let plan = format!("{:?}", explain.rows);
        assert!(
            plan.contains("idx_email"),
            "plan should use the index: {plan}"
        );
        s.disconnect();
    }
}

#[test]
fn composite_pk_and_composite_index() {
    let dir = temp_dir("composite");
    let (_db, mut s) = open(&dir);
    s.execute(
        "CREATE TABLE enrol (student BIGINT, course BIGINT, grade TEXT, PRIMARY KEY (student, course))",
        &[],
    )
    .unwrap();
    s.execute(
        "INSERT INTO enrol VALUES (1, 10, 'A'), (1, 11, 'B'), (2, 10, 'C')",
        &[],
    )
    .unwrap();
    // Duplicate tuple rejected; same first component alone is fine.
    assert!(s
        .execute("INSERT INTO enrol VALUES (1, 10, 'X')", &[])
        .is_err());
    s.execute("INSERT INTO enrol VALUES (2, 11, 'D')", &[])
        .unwrap();
    // Equality-prefix lookup through the composite PK index.
    let r = rows(
        &mut s,
        "SELECT course FROM enrol WHERE student = 1 ORDER BY course",
    );
    assert_eq!(r, vec![vec![Value::Int64(10)], vec![Value::Int64(11)]]);
    assert_eq!(
        one(
            &mut s,
            "SELECT grade FROM enrol WHERE student = 2 AND course = 10"
        ),
        Value::Text("C".into())
    );
    // Composite unique index.
    s.execute("CREATE TABLE pairs (a TEXT, b TEXT, v BIGINT)", &[])
        .unwrap();
    s.execute("CREATE UNIQUE INDEX uq_pairs ON pairs (a, b)", &[])
        .unwrap();
    s.execute(
        "INSERT INTO pairs VALUES ('x', 'y', 1), ('x', 'z', 2), (NULL, 'y', 3), (NULL, 'y', 4)",
        &[],
    )
    .unwrap();
    assert!(s
        .execute("INSERT INTO pairs VALUES ('x', 'y', 5)", &[])
        .is_err());
    let r = rows(&mut s, "SELECT b FROM pairs WHERE a = 'x' ORDER BY b");
    assert_eq!(
        r,
        vec![vec![Value::Text("y".into())], vec![Value::Text("z".into())]]
    );
    s.disconnect();
}

#[test]
fn foreign_keys_and_check_constraints() {
    let dir = temp_dir("fk");
    let (_db, mut s) = open(&dir);
    s.execute(
        "CREATE TABLE authors (id BIGINT PRIMARY KEY, name TEXT)",
        &[],
    )
    .unwrap();
    s.execute(
        "CREATE TABLE books (id BIGINT PRIMARY KEY, author_id BIGINT REFERENCES authors(id), \
         price BIGINT CHECK (price >= 0), CONSTRAINT title_len CHECK (length(title) > 0), title TEXT)",
        &[],
    )
    .unwrap();
    s.execute("INSERT INTO authors VALUES (1, 'a'), (2, 'b')", &[])
        .unwrap();
    s.execute("INSERT INTO books VALUES (10, 1, 50, 't1')", &[])
        .unwrap();
    // FK child enforcement.
    assert!(s
        .execute("INSERT INTO books VALUES (11, 99, 50, 't2')", &[])
        .is_err());
    assert!(s
        .execute("UPDATE books SET author_id = 99 WHERE id = 10", &[])
        .is_err());
    // NULL FK is allowed.
    s.execute("INSERT INTO books VALUES (12, NULL, 50, 't3')", &[])
        .unwrap();
    // CHECK enforcement on insert and update; NULL passes.
    assert!(s
        .execute("INSERT INTO books VALUES (13, 1, -1, 't4')", &[])
        .is_err());
    assert!(s
        .execute("UPDATE books SET price = -5 WHERE id = 10", &[])
        .is_err());
    assert!(s
        .execute("INSERT INTO books VALUES (14, 1, 5, '')", &[])
        .is_err());
    s.execute("INSERT INTO books VALUES (15, 1, NULL, 't5')", &[])
        .unwrap();
    // RESTRICT (default): deleting/updating a referenced parent fails.
    assert!(s.execute("DELETE FROM authors WHERE id = 1", &[]).is_err());
    assert!(s
        .execute("UPDATE authors SET id = 7 WHERE id = 1", &[])
        .is_err());
    s.execute("DELETE FROM authors WHERE id = 2", &[]).unwrap();
    // CASCADE delete + ON UPDATE CASCADE.
    s.execute(
        "CREATE TABLE chapters (id BIGINT PRIMARY KEY, book_id BIGINT, \
         FOREIGN KEY (book_id) REFERENCES books(id) ON DELETE CASCADE ON UPDATE CASCADE)",
        &[],
    )
    .unwrap();
    s.execute(
        "INSERT INTO chapters VALUES (100, 10), (101, 10), (102, 12)",
        &[],
    )
    .unwrap();
    s.execute("UPDATE books SET id = 20 WHERE id = 10", &[])
        .unwrap();
    assert_eq!(
        one(&mut s, "SELECT count(*) FROM chapters WHERE book_id = 20"),
        Value::Int64(2)
    );
    s.execute("DELETE FROM books WHERE id = 20", &[]).unwrap();
    assert_eq!(
        one(&mut s, "SELECT count(*) FROM chapters"),
        Value::Int64(1)
    );
    // SET NULL.
    s.execute(
        "CREATE TABLE reviews (id BIGINT PRIMARY KEY, book_id BIGINT REFERENCES books(id) ON DELETE SET NULL)",
        &[],
    )
    .unwrap();
    s.execute("INSERT INTO reviews VALUES (1, 12)", &[])
        .unwrap();
    s.execute("DELETE FROM books WHERE id = 12", &[]).unwrap();
    assert_eq!(
        one(&mut s, "SELECT book_id FROM reviews WHERE id = 1"),
        Value::Null
    );
    // Dropping a referenced table is blocked.
    assert!(s.execute("DROP TABLE authors", &[]).is_err());
    s.disconnect();
}

#[test]
fn subqueries_union_cte() {
    let dir = temp_dir("subq");
    let (_db, mut s) = open(&dir);
    s.execute("CREATE TABLE dept (id BIGINT PRIMARY KEY, name TEXT)", &[])
        .unwrap();
    s.execute(
        "CREATE TABLE emp (id BIGINT PRIMARY KEY, dept_id BIGINT, salary BIGINT)",
        &[],
    )
    .unwrap();
    s.execute(
        "INSERT INTO dept VALUES (1, 'eng'), (2, 'ops'), (3, 'empty')",
        &[],
    )
    .unwrap();
    s.execute(
        "INSERT INTO emp VALUES (1, 1, 100), (2, 1, 200), (3, 2, 150), (4, NULL, 50)",
        &[],
    )
    .unwrap();
    // IN subquery.
    let r = rows(
        &mut s,
        "SELECT id FROM emp WHERE dept_id IN (SELECT id FROM dept WHERE name = 'eng') ORDER BY id",
    );
    assert_eq!(r, vec![vec![Value::Int64(1)], vec![Value::Int64(2)]]);
    // Correlated EXISTS.
    let r = rows(
        &mut s,
        "SELECT name FROM dept d WHERE EXISTS (SELECT 1 FROM emp e WHERE e.dept_id = d.id) ORDER BY name",
    );
    assert_eq!(
        r,
        vec![
            vec![Value::Text("eng".into())],
            vec![Value::Text("ops".into())]
        ]
    );
    // Scalar subquery (uncorrelated + correlated).
    assert_eq!(
        one(
            &mut s,
            "SELECT salary FROM emp WHERE salary = (SELECT max(salary) FROM emp)"
        ),
        Value::Int64(200)
    );
    let r = rows(
        &mut s,
        "SELECT id FROM emp e WHERE salary > (SELECT avg(salary) FROM emp e2 WHERE e2.dept_id = e.dept_id) ORDER BY id",
    );
    assert_eq!(r, vec![vec![Value::Int64(2)]]);
    // UNION dedups, UNION ALL keeps.
    let r = rows(
        &mut s,
        "SELECT dept_id FROM emp UNION SELECT id FROM dept ORDER BY 1",
    );
    assert_eq!(r.len(), 4); // {1,2,NULL} ∪ {1,2,3} = 4
    let r = rows(
        &mut s,
        "SELECT dept_id FROM emp UNION ALL SELECT id FROM dept",
    );
    assert_eq!(r.len(), 7);
    // CTEs, chained.
    let r = rows(
        &mut s,
        "WITH rich AS (SELECT * FROM emp WHERE salary >= 150), \
         ids AS (SELECT id FROM rich) \
         SELECT id FROM ids ORDER BY id",
    );
    assert_eq!(r, vec![vec![Value::Int64(2)], vec![Value::Int64(3)]]);
    // CTE + UNION + outer ORDER/LIMIT.
    let r = rows(
        &mut s,
        "WITH t AS (SELECT salary FROM emp) \
         SELECT salary FROM t UNION ALL SELECT 999 ORDER BY 1 DESC LIMIT 2",
    );
    assert_eq!(r, vec![vec![Value::Int64(999)], vec![Value::Int64(200)]]);
    s.disconnect();
}

#[test]
fn returning_and_views() {
    let dir = temp_dir("views");
    {
        let (_db, mut s) = open(&dir);
        s.execute(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT, qty BIGINT)",
            &[],
        )
        .unwrap();
        let r = s
            .execute("INSERT INTO items VALUES (1, 'a', 5), (2, 'b', 7) RETURNING id, qty * 2 AS double_qty", &[])
            .unwrap();
        assert_eq!(r.columns, vec!["id".to_string(), "double_qty".to_string()]);
        assert_eq!(r.rows.len(), 2);
        assert_eq!(r.rows_affected, 2);
        let r = s
            .execute(
                "UPDATE items SET qty = qty + 1 WHERE id = 1 RETURNING *",
                &[],
            )
            .unwrap();
        assert_eq!(r.rows[0][2], Value::Int64(6));
        let r = s
            .execute("DELETE FROM items WHERE id = 2 RETURNING name", &[])
            .unwrap();
        assert_eq!(r.rows, vec![vec![Value::Text("b".into())]]);
        s.execute("INSERT INTO items VALUES (3, 'c', 9)", &[])
            .unwrap();
        s.execute(
            "CREATE VIEW big_items AS SELECT id, name FROM items WHERE qty > 5",
            &[],
        )
        .unwrap();
        let r = rows(&mut s, "SELECT name FROM big_items ORDER BY id");
        assert_eq!(
            r,
            vec![vec![Value::Text("a".into())], vec![Value::Text("c".into())]]
        );
        // Join through a view.
        let r = rows(
            &mut s,
            "SELECT i.name FROM items i JOIN big_items b ON b.id = i.id ORDER BY i.id",
        );
        assert_eq!(r.len(), 2);
        s.disconnect();
    }
    // View persists across reopen.
    {
        let (_db, mut s) = open(&dir);
        assert_eq!(
            one(&mut s, "SELECT count(*) FROM big_items"),
            Value::Int64(2)
        );
        s.execute(
            "CREATE OR REPLACE VIEW big_items AS SELECT id FROM items WHERE qty > 8",
            &[],
        )
        .unwrap();
        assert_eq!(
            one(&mut s, "SELECT count(*) FROM big_items"),
            Value::Int64(1)
        );
        s.execute("DROP VIEW big_items", &[]).unwrap();
        assert!(s.execute("SELECT * FROM big_items", &[]).is_err());
        s.disconnect();
    }
}

#[test]
fn new_column_types_and_quantities() {
    let dir = temp_dir("types");
    let (_db, mut s) = open(&dir);
    s.execute(
        "CREATE TABLE m (id BIGINT PRIMARY KEY, code VARCHAR(3), mood ENUM('happy','sad'), \
         tags BIGINT[], span INTERVAL, at TIMESTAMPTZ, ratio FLOAT32, \
         len LENGTH(m), temp TEMPERATURE(F), mass WEIGHT(kg), dur DURATION(s))",
        &[],
    )
    .unwrap();
    s.execute(
        "INSERT INTO m VALUES (1, 'abc', 'happy', ARRAY[1, 2, 3], INTERVAL '1 day 02:00:00', \
         TIMESTAMPTZ '2026-01-01 12:00:00+02:00', 1.5, '150 cm', 32, '500 g', '2 min')",
        &[],
    )
    .unwrap();
    // VARCHAR(n) + ENUM enforcement.
    assert!(s
        .execute("INSERT INTO m (id, code) VALUES (2, 'abcd')", &[])
        .is_err());
    assert!(s
        .execute("INSERT INTO m (id, mood) VALUES (2, 'angry')", &[])
        .is_err());
    // Array round-trip + length.
    assert_eq!(
        one(&mut s, "SELECT array_length(tags) FROM m WHERE id = 1"),
        Value::Int64(3)
    );
    let tags = one(&mut s, "SELECT tags FROM m WHERE id = 1");
    assert_eq!(
        tags,
        Value::Array(vec![Value::Int64(1), Value::Int64(2), Value::Int64(3)])
    );
    // Semantic quantities: stored in column unit, exact conversion out.
    assert_eq!(
        one(&mut s, "SELECT convert_unit(len, 'cm') FROM m WHERE id = 1"),
        Value::Length(
            vazi_types::Quantity::new(vazi_types::Decimal::parse("150").unwrap(), "cm").unwrap()
        )
    );
    assert_eq!(
        one(&mut s, "SELECT convert_unit(temp, 'C') FROM m WHERE id = 1"),
        Value::Temperature(
            vazi_types::Quantity::new(vazi_types::Decimal::parse("0").unwrap(), "C").unwrap()
        )
    );
    assert_eq!(
        one(&mut s, "SELECT convert_unit(mass, 'g') FROM m WHERE id = 1"),
        Value::Weight(
            vazi_types::Quantity::new(vazi_types::Decimal::parse("500").unwrap(), "g").unwrap()
        )
    );
    assert_eq!(
        one(
            &mut s,
            "SELECT convert_unit(dur, 'min') FROM m WHERE id = 1"
        ),
        Value::Duration(
            vazi_types::Quantity::new(vazi_types::Decimal::parse("2").unwrap(), "min").unwrap()
        )
    );
    // Quantity comparison across units via literal coercion in WHERE.
    assert_eq!(
        one(&mut s, "SELECT count(*) FROM m WHERE len > '1 m'"),
        Value::Int64(1)
    );
    assert_eq!(
        one(&mut s, "SELECT count(*) FROM m WHERE len = '150 cm'"),
        Value::Int64(1)
    );
    // Timestamptz equality by instant across offsets.
    assert_eq!(
        one(
            &mut s,
            "SELECT count(*) FROM m WHERE at = TIMESTAMPTZ '2026-01-01 10:00:00+00:00'"
        ),
        Value::Int64(1)
    );
    // Interval arithmetic.
    let v = one(
        &mut s,
        "SELECT span + INTERVAL '1 hour' FROM m WHERE id = 1",
    );
    match v {
        Value::Interval(iv) => assert_eq!(iv.micros, (27 * 3600) * 1_000_000),
        other => panic!("expected interval, got {other:?}"),
    }
    // Float32 storage.
    match one(&mut s, "SELECT ratio FROM m WHERE id = 1") {
        Value::Float32(f) => assert_eq!(f, 1.5f32),
        other => panic!("expected float32, got {other:?}"),
    }
    // Cast operator.
    assert_eq!(one(&mut s, "SELECT '42'::BIGINT"), Value::Int64(42));
    assert_eq!(one(&mut s, "SELECT CAST(1.9 AS BIGINT)"), Value::Int64(2));
    s.disconnect();
    // Types survive reopen.
    let (_db, mut s) = open(&dir);
    assert_eq!(
        one(&mut s, "SELECT mood FROM m WHERE id = 1"),
        Value::Enum("happy".into())
    );
    s.disconnect();
}

#[test]
fn json_extraction() {
    let dir = temp_dir("json");
    let (_db, mut s) = open(&dir);
    s.execute("CREATE TABLE docs (id BIGINT PRIMARY KEY, doc JSON)", &[])
        .unwrap();
    s.execute(
        "INSERT INTO docs VALUES (1, '{\"name\": \"x\", \"a\": {\"b\": [10, 20]}, \"flag\": true, \"nothing\": null}')",
        &[],
    )
    .unwrap();
    assert_eq!(
        one(&mut s, "SELECT doc ->> 'name' FROM docs"),
        Value::Text("x".into())
    );
    assert_eq!(
        one(&mut s, "SELECT doc -> 'a' -> 'b' -> 1 FROM docs"),
        Value::Json("20".into())
    );
    assert_eq!(
        one(&mut s, "SELECT json_extract(doc, '$.a.b[0]') FROM docs"),
        Value::Json("10".into())
    );
    assert_eq!(
        one(
            &mut s,
            "SELECT json_extract_path_text(doc, 'a', 'b', '1') FROM docs"
        ),
        Value::Text("20".into())
    );
    // Missing key -> SQL NULL; JSON null via -> stays 'null', via ->> is NULL.
    assert_eq!(
        one(&mut s, "SELECT doc -> 'missing' FROM docs"),
        Value::Null
    );
    assert_eq!(
        one(&mut s, "SELECT doc -> 'nothing' FROM docs"),
        Value::Json("null".into())
    );
    assert_eq!(
        one(&mut s, "SELECT doc ->> 'nothing' FROM docs"),
        Value::Null
    );
    assert_eq!(
        one(&mut s, "SELECT id FROM docs WHERE doc ->> 'name' = 'x'"),
        Value::Int64(1)
    );
    s.disconnect();
}
