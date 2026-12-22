//! Regression tests for the 2026-12-22 full-review fixes:
//! grant bypasses (TEMP/SRF/correlated/sensitive functions), parser
//! depth limits, allocation caps, separator-safe serialization,
//! drop_table dependencies, sidecar corruption, advisory-lock
//! lifecycle, checked overflow, and persist-failure rollback.

use std::path::PathBuf;
use std::sync::Arc;
use vazi_core::ErrorCode;
use vazi_sql::grants::GrantStore;
use vazi_sql::parser::Privilege;
use vazi_sql::{ConnectOptions, Session, VaziDb};
use vazi_types::{Decimal, Interval, Money, Quantity, Value};

fn temp_db(tag: &str) -> (PathBuf, Arc<VaziDb>) {
    let dir = std::env::temp_dir().join(format!(
        "vazi-review-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let db = VaziDb::open(&dir).unwrap();
    (dir, db)
}

fn exec(s: &mut Session, sql: &str) {
    s.execute(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

fn denied(s: &mut Session, sql: &str) {
    denied_params(s, sql, &[]);
}

fn denied_params(s: &mut Session, sql: &str, params: &[Value]) {
    let err = s
        .execute(sql, params)
        .err()
        .unwrap_or_else(|| panic!("should be denied: {sql}"));
    assert_eq!(
        err.code,
        ErrorCode::PermissionDenied,
        "{sql}: {}",
        err.message
    );
}

#[test]
fn grant_bypasses_closed_temp_srf_correlated_sensitive() {
    let (dir, db) = temp_db("grants");
    let mut admin = db.session();
    admin.set_identity("admin", true);
    for sql in [
        "CREATE TABLE employees (id BIGINT PRIMARY KEY, name TEXT, salary BIGINT)",
        "CREATE TABLE departments (id BIGINT PRIMARY KEY, title TEXT)",
        "CREATE TABLE docs (id BIGINT PRIMARY KEY, title TEXT, embedding VECTOR(3))",
        "CREATE TABLE edges (src TEXT, dst TEXT)",
        "INSERT INTO employees VALUES (1, 'alice', 9000), (2, 'bob', 7000)",
        "INSERT INTO departments VALUES (1, 'eng')",
        "INSERT INTO docs VALUES (1, 'east', '[1,0,0]')",
        "INSERT INTO edges VALUES ('a', 'b')",
        "CREATE SEQUENCE s1 START 10",
        "GRANT SELECT (id, name) ON employees TO alice",
        "GRANT UPDATE (name) ON employees TO alice",
        "GRANT DELETE ON employees TO alice",
        "GRANT SELECT (id, title) ON departments TO alice",
    ] {
        exec(&mut admin, sql);
    }

    let mut alice = db.session();
    alice.set_identity("alice", false);
    // Plain TEMP use still works without grants.
    exec(&mut alice, "CREATE TEMP TABLE tmp (id BIGINT)");
    exec(&mut alice, "INSERT INTO tmp VALUES (1)");
    // Subqueries over TEMP tables only are fine (full check runs,
    // TEMP names are exempt); permanent data inside is not.
    exec(
        &mut alice,
        "SELECT id FROM tmp WHERE EXISTS (SELECT 1 FROM tmp)",
    );
    exec(&mut alice, "SELECT id FROM tmp");
    exec(&mut alice, "UPDATE tmp SET id = 2");
    exec(&mut alice, "DELETE FROM tmp WHERE id = 2");
    exec(&mut alice, "INSERT INTO tmp VALUES (1)");

    // Subqueries hiding inside TEMP statements (item 1).
    for sql in [
        "SELECT (SELECT salary FROM employees LIMIT 1) FROM tmp",
        "SELECT id FROM tmp WHERE id IN (SELECT salary FROM employees)",
        "INSERT INTO tmp VALUES ((SELECT salary FROM employees LIMIT 1))",
        "UPDATE tmp SET id = (SELECT salary FROM employees LIMIT 1)",
        "DELETE FROM tmp WHERE id IN (SELECT salary FROM employees)",
        "INSERT INTO tmp VALUES (9) RETURNING (SELECT salary FROM employees LIMIT 1)",
        // Table-reading SRFs joined to a TEMP table, incl. _ann.
        "SELECT tmp.id FROM tmp JOIN vector_search_ann('docs', 'embedding', '[1,0,0]', 1) v ON 1 = 1",
        "SELECT tmp.id FROM tmp JOIN vector_search('docs', 'embedding', '[1,0,0]', 1) v ON 1 = 1",
        "SELECT tmp.id FROM tmp JOIN graph_traverse('edges', 'src', 'dst', 'a') g ON 1 = 1",
        // CTAS into TEMP reading permanent data via a join.
        "CREATE TEMP TABLE leak AS SELECT tmp.id FROM tmp JOIN employees ON employees.id = tmp.id",
        "CREATE TEMP TABLE leak2 AS SELECT salary FROM employees",
        // SRF with non-literal table/column arguments (item 2).
        "SELECT id FROM vector_search('docs', 'embedding', '[1,0,0]', 1)",
        // SRF in UPDATE..FROM / DELETE..USING (item 2).
        "UPDATE employees SET name = 'x' FROM vector_search('docs', 'embedding', '[1,0,0]', 1) v WHERE employees.id = v.id",
        "DELETE FROM employees USING graph_traverse('edges', 'src', 'dst', 'a') g WHERE employees.name = g.node",
        // Correlated outer references (item 3): qualified and
        // unqualified refs resolving to the outer query.
        "SELECT name FROM employees e WHERE EXISTS (SELECT 1 FROM employees i WHERE i.id = e.id AND e.salary > 1)",
        "SELECT name FROM employees WHERE EXISTS (SELECT 1 FROM departments WHERE salary > 1)",
        // Sensitive functions without a grant (item 4).
        "SELECT nextval('s1')",
        "SELECT currval('s1')",
        "SELECT setval('s1', 5)",
        "SELECT pg_advisory_lock(1)",
        "SELECT pg_try_advisory_lock(1)",
        "SELECT pg_advisory_unlock(1)",
        "SELECT id, nextval('s1') FROM tmp",
    ] {
        denied(&mut alice, sql);
    }
    // Non-literal SRF / sequence names cannot be grant-checked.
    denied_params(
        &mut alice,
        "SELECT id FROM vector_search($1, 'embedding', '[1,0,0]', 1)",
        &[Value::Text("docs".into())],
    );
    denied_params(
        &mut alice,
        "SELECT id FROM vector_search('docs', $1, '[1,0,0]', 1)",
        &[Value::Text("embedding".into())],
    );
    denied_params(
        &mut alice,
        "SELECT node FROM graph_traverse($1, 'src', 'dst', 'a')",
        &[Value::Text("edges".into())],
    );
    denied_params(
        &mut alice,
        "SELECT nextval($1)",
        &[Value::Text("s1".into())],
    );

    // A SELECT grant on the sequence name enables nextval/currval;
    // setval additionally needs UPDATE on it.
    exec(&mut admin, "GRANT SELECT ON s1 TO alice");
    let r = alice.execute("SELECT nextval('s1')", &[]).unwrap();
    assert_eq!(r.rows[0][0], Value::Int64(10));
    denied(&mut alice, "SELECT setval('s1', 5)");
    exec(&mut admin, "GRANT UPDATE ON s1 TO alice");
    exec(&mut alice, "SELECT setval('s1', 50)");
    let r = alice.execute("SELECT nextval('s1')", &[]).unwrap();
    assert_eq!(r.rows[0][0], Value::Int64(51));

    drop(alice);
    drop(admin);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn parser_depth_limits() {
    // Debug-build parser/eval frames are far larger than release;
    // the depth limits are calibrated so release builds are safe on
    // a 2MiB stack (verified), so run this on a bigger stack here.
    std::thread::Builder::new()
        .stack_size(64 * 1024 * 1024)
        .spawn(parser_depth_limits_inner)
        .unwrap()
        .join()
        .unwrap();
}

fn parser_depth_limits_inner() {
    let (dir, db) = temp_db("depth");
    let mut s = db.session();
    // Moderate nesting/chains still work.
    exec(&mut s, &format!("SELECT {}true", "NOT ".repeat(10)));
    exec(&mut s, &format!("SELECT {}", vec!["1"; 50].join("+")));
    exec(&mut s, "SELECT CAST('[[[[1]]]]' AS JSON)");
    // Adversarial chains error instead of overflowing the stack.
    for sql in [
        format!("SELECT {}true", "NOT ".repeat(5000)),
        format!("SELECT {}1", "- ".repeat(5000)),
        format!("SELECT {}1", "~".repeat(5000)),
        format!("SELECT {}", vec!["1"; 5000].join("^")),
        format!("SELECT {}", vec!["1"; 5000].join("+")),
        format!("SELECT {}", vec!["true"; 5000].join(" OR ")),
        format!("SELECT {}", vec!["'x'"; 5000].join(" || ")),
        format!(
            "SELECT json_extract('{}1{}', '$.a')",
            "[".repeat(5000),
            "]".repeat(5000)
        ),
        format!("SELECT {}1{}", "(".repeat(5000), ")".repeat(5000)),
    ] {
        assert!(s.execute(&sql, &[]).is_err(), "should error: {:.60}", sql);
    }
    // Transform expression parser has the same protection.
    for src in [
        format!("{}true", "not ".repeat(5000)),
        format!("{}1", "-".repeat(5000)),
        vec!["1"; 5000].join("+"),
        format!("{}1{}", "(".repeat(5000), ")".repeat(5000)),
    ] {
        assert!(
            vazi_sql::transform::parse_expr(&src).is_err(),
            "transform should error: {:.60}",
            src
        );
    }
    assert!(vazi_sql::transform::parse_expr("1 + 2 * 3").is_ok());
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn allocation_caps() {
    let (dir, db) = temp_db("alloc");
    let mut s = db.session();
    exec(&mut s, "SELECT lpad('x', 5, 'ab')");
    assert!(s.execute("SELECT lpad('x', 20000000)", &[]).is_err());
    assert!(s
        .execute("SELECT rpad('x', 9223372036854775807)", &[])
        .is_err());
    // || result cap (7 x 10MB repeats > 64MiB cap).
    let big = ["repeat('x', 10000000)"; 7].join(" || ");
    assert!(s.execute(&format!("SELECT {big}"), &[]).is_err());
    exec(&mut s, "SELECT 'a' || 'b'");
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grant_store_separator_safe_roundtrip() {
    let mut store = GrantStore::default();
    store.restricted_users.insert("u\nv".into());
    store.restricted_users.insert("plain".into());
    store.grants.push(vazi_sql::grants::Grant {
        grantee: "a b".into(),
        table: "my table".into(),
        privilege: Privilege::Select,
        columns: Some(vec!["x,y".into(), "sp ace".into(), "*".into(), "".into()]),
    });
    store.grants.push(vazi_sql::grants::Grant {
        grantee: "plain".into(),
        table: "t".into(),
        privilege: Privilege::Update,
        columns: None,
    });
    let text = store.serialize();
    let back = GrantStore::deserialize(&text).unwrap();
    assert_eq!(back.restricted_users, store.restricted_users);
    assert_eq!(back.grants, store.grants);

    // Legacy format still loads, and legacy-safe stores keep it.
    let legacy = "restricted alice\ngrant alice employees SELECT id,name\n";
    let back = GrantStore::deserialize(legacy).unwrap();
    assert!(back.restricted_users.contains("alice"));
    assert_eq!(back.grants.len(), 1);
    assert_eq!(back.serialize(), legacy);
}

#[test]
fn default_expr_with_space_in_sequence_name_reopens() {
    let (dir, db) = temp_db("defexpr");
    {
        let mut s = db.session();
        exec(&mut s, "CREATE SEQUENCE \"my seq\" START 7");
        exec(
            &mut s,
            "CREATE TABLE t (id BIGINT DEFAULT nextval('my seq'), v TEXT)",
        );
        exec(&mut s, "INSERT INTO t (v) VALUES ('a')");
        let r = s.execute("SELECT id FROM t", &[]).unwrap();
        assert_eq!(r.rows[0][0], Value::Int64(7));
    }
    drop(db);
    // Reopen must not fail on the catalog/schema lines, and the
    // default must still advance the same sequence.
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    exec(&mut s, "INSERT INTO t (v) VALUES ('b')");
    let r = s.execute("SELECT id FROM t ORDER BY id", &[]).unwrap();
    assert_eq!(r.rows.len(), 2);
    assert_eq!(r.rows[1][0], Value::Int64(8));
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn drop_table_partitions_and_views() {
    let (dir, db) = temp_db("drop");
    let mut s = db.session();
    exec(
        &mut s,
        "CREATE TABLE events (id BIGINT PRIMARY KEY, year BIGINT) PARTITION BY RANGE (year)",
    );
    exec(
        &mut s,
        "CREATE TABLE events_2024 PARTITION OF events FOR VALUES FROM (2024) TO (2025)",
    );
    exec(
        &mut s,
        "CREATE TABLE events_2025 PARTITION OF events FOR VALUES FROM (2025) TO (2026)",
    );
    exec(&mut s, "INSERT INTO events VALUES (1, 2024), (2, 2025)");
    // Dropping a partition child cleans the link; parent scans work.
    exec(&mut s, "DROP TABLE events_2024");
    let r = s.execute("SELECT id FROM events ORDER BY id", &[]).unwrap();
    assert_eq!(r.rows.len(), 1);
    assert_eq!(r.rows[0][0], Value::Int64(2));
    // Dropping the parent leaves the child as a plain table.
    exec(&mut s, "DROP TABLE events");
    let r = s.execute("SELECT id FROM events_2025", &[]).unwrap();
    assert_eq!(r.rows.len(), 1);

    // A dependent view blocks the drop with a clear error.
    exec(&mut s, "CREATE TABLE base (id BIGINT, v TEXT)");
    exec(&mut s, "CREATE VIEW base_view AS SELECT id, v FROM base");
    let err = s.execute("DROP TABLE base", &[]).unwrap_err();
    assert_eq!(err.code, ErrorCode::ConstraintViolation);
    assert!(err.message.contains("base_view"), "{}", err.message);
    exec(&mut s, "DROP VIEW base_view");
    exec(&mut s, "DROP TABLE base");
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sidecar_corruption_is_an_error_not_a_reset() {
    for file in ["evora-phase-d.txt", "evora-phase-f.txt"] {
        let (dir, db) = temp_db("sidecar");
        {
            let mut s = db.session();
            exec(&mut s, "CREATE TABLE t (id BIGINT)");
        }
        drop(db);
        std::fs::write(dir.join(file), "garbage\nnot a sidecar\n").unwrap();
        let err = VaziDb::open(&dir).err().unwrap();
        assert!(err.message.contains("corrupt"), "{file}: {}", err.message);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn sidecar_concurrent_saves_do_not_lose_updates() {
    let (dir, db) = temp_db("sidecar-race");
    {
        let mut s = db.session();
        exec(&mut s, "CREATE TABLE t (id BIGINT)");
    }
    let mut handles = Vec::new();
    for t in 0..8 {
        let db = Arc::clone(&db);
        handles.push(std::thread::spawn(move || {
            for i in 0..20 {
                db.add_contract(vazi_sql::DataContract {
                    name: format!("c{t}_{i}"),
                    table: "t".into(),
                    field: Some("id".into()),
                    kind: vazi_sql::ContractKind::MinRows { min: 0 },
                    report_only: true,
                })
                .unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(db.contracts().len(), 160);
    drop(db);
    let db = VaziDb::open(&dir).unwrap();
    assert_eq!(db.contracts().len(), 160);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn advisory_lock_lifecycle() {
    let (dir, db) = temp_db("advisory");
    // Owner 0 is never a lock holder.
    assert!(!db.try_advisory_lock(7, 0));
    assert!(!db.advisory_unlock(7, 0));

    // Dropping a session without disconnect() releases its locks.
    {
        let mut a = db.session();
        let r = a.execute("SELECT pg_try_advisory_lock(42)", &[]).unwrap();
        assert_eq!(r.rows[0][0], Value::Bool(true));
    } // a dropped here, no disconnect()
    let mut b = db.session();
    let r = b.execute("SELECT pg_try_advisory_lock(42)", &[]).unwrap();
    assert_eq!(r.rows[0][0], Value::Bool(true));
    exec(&mut b, "SELECT pg_advisory_unlock(42)");

    // Lease expiry (swept) releases locks too.
    let mut options = ConnectOptions::new("short-lived", "1");
    options.lease_ttl_millis = Some(200);
    let mut c = db.connect(options).unwrap();
    let r = c.execute("SELECT pg_try_advisory_lock(43)", &[]).unwrap();
    assert_eq!(r.rows[0][0], Value::Bool(true));
    std::thread::sleep(std::time::Duration::from_millis(350));
    assert!(db.sweep_expired_leases() >= 1);
    let r = b.execute("SELECT pg_try_advisory_lock(43)", &[]).unwrap();
    assert_eq!(r.rows[0][0], Value::Bool(true));
    drop(c);
    drop(b);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn checked_overflow_everywhere() {
    let (dir, db) = temp_db("overflow");
    let mut s = db.session();
    let iv = |micros: i64| Value::Interval(Interval { months: 0, micros });
    for (sql, params) in [
        ("SELECT $1 + $2", vec![iv(i64::MAX), iv(1)]),
        ("SELECT $1 - $2", vec![iv(i64::MIN), iv(1)]),
        ("SELECT -$1", vec![iv(i64::MIN)]),
        (
            "SELECT $1 + $2",
            vec![
                Value::Money(Money {
                    minor: i128::MAX,
                    currency: *b"USD",
                }),
                Value::Money(Money {
                    minor: 1,
                    currency: *b"USD",
                }),
            ],
        ),
        (
            "SELECT $1 + $2",
            vec![
                Value::Decimal(Decimal {
                    scaled: i128::MAX,
                    scale: 0,
                }),
                Value::Decimal(Decimal {
                    scaled: 1,
                    scale: 0,
                }),
            ],
        ),
        (
            "SELECT $1 * $2",
            vec![
                Value::Decimal(Decimal {
                    scaled: i128::MAX,
                    scale: 0,
                }),
                Value::Decimal(Decimal {
                    scaled: 2,
                    scale: 0,
                }),
            ],
        ),
        (
            "SELECT $1 + $2",
            vec![
                Value::Length(Quantity {
                    amount: Decimal {
                        scaled: i128::MAX,
                        scale: 0,
                    },
                    unit: "m".into(),
                }),
                Value::Length(Quantity {
                    amount: Decimal {
                        scaled: 1,
                        scale: 0,
                    },
                    unit: "m".into(),
                }),
            ],
        ),
        ("SELECT abs($1)", vec![Value::Int64(i64::MIN)]),
    ] {
        assert!(
            s.execute(sql, &params).is_err(),
            "should overflow-error: {sql} {params:?}"
        );
    }
    // Window offsets at i64::MAX must not panic/wrap.
    exec(&mut s, "CREATE TABLE w (id BIGINT)");
    exec(&mut s, "INSERT INTO w VALUES (1), (2), (3)");
    for sql in [
        "SELECT lead(id, 9223372036854775807) OVER (ORDER BY id) FROM w",
        "SELECT sum(id) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 9223372036854775807 FOLLOWING) FROM w",
        "SELECT sum(id) OVER (ORDER BY id GROUPS BETWEEN CURRENT ROW AND 9223372036854775807 FOLLOWING) FROM w",
        "SELECT sum(id) OVER (ORDER BY id ROWS BETWEEN 9223372036854775807 FOLLOWING AND 9223372036854775807 FOLLOWING) FROM w",
    ] {
        let r = s.execute(sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert_eq!(r.rows.len(), 3, "{sql}");
    }
    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Persist-failure rollback (item 12), exercised in a child process
/// under RLIMIT_FSIZE so WAL appends eventually fail with EFBIG:
/// nextval/setval/strict/migration must error and leave in-memory
/// state exactly as it was before the failed persist.
#[test]
fn persist_failure_rolls_back_memory() {
    if std::env::var_os("VAZI_PERSIST_FAIL_CHILD").is_some() {
        persist_failure_child();
        return;
    }
    let exe = std::env::current_exe().unwrap();
    // Capture the child's output so a failure says which assertion
    // or setup step broke, instead of a bare exit status. TMPDIR is
    // pointed under target/ for the same reason the child's DB
    // lives there (see persist_failure_child): the system temp dir
    // is a small tmpfs that the parallel workspace suite can fill,
    // and an ENOSPC during child setup fails this test for a reason
    // unrelated to the rollback behaviour under test.
    let output = std::process::Command::new("sh")
        .arg("-c")
        .arg("trap '' XFSZ; ulimit -f 256; exec \"$0\" persist_failure_rolls_back_memory --exact --nocapture")
        .arg(&exe)
        .env("VAZI_PERSIST_FAIL_CHILD", "1")
        .env("TMPDIR", env!("CARGO_TARGET_TMPDIR"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "persist-failure child failed: {}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn persist_failure_child() {
    // Under target/, not the system temp dir: /tmp is a small tmpfs
    // (512 MiB on the dev host) that parallel workspace tests fill
    // with multi-megabyte snapshots; if it is full when this child
    // creates its database, setup panics before the RLIMIT_FSIZE
    // behaviour under test is ever reached.
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "vazi-review-persist-fail-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let db = VaziDb::open(&dir).unwrap();
    {
        let mut s = db.session();
        exec(
            &mut s,
            "CREATE TABLE products (id BIGINT PRIMARY KEY, price_cents BIGINT)",
        );
        exec(&mut s, "CREATE SEQUENCE sq START 1");
    }
    // Advance until the WAL hits the file-size limit and persist
    // starts failing; the last successful value is the truth.
    let mut last_ok: Option<i64> = None;
    let mut failed = false;
    for _ in 0..100_000 {
        match db.nextval("sq") {
            Ok(v) => last_ok = Some(v),
            Err(_) => {
                failed = true;
                break;
            }
        }
    }
    assert!(failed, "persist never failed under RLIMIT_FSIZE");
    // Memory did not advance past the last persisted value, and a
    // retry fails the same way without moving it.
    assert_eq!(db.sequence_current("sq").unwrap(), last_ok);
    assert!(db.nextval("sq").is_err());
    assert_eq!(db.sequence_current("sq").unwrap(), last_ok);
    // setval / strict / migration creation roll back too.
    assert!(db.setval("sq", 999_999, true).is_err());
    assert_eq!(db.sequence_current("sq").unwrap(), last_ok);
    assert!(db.set_strict_permissions(true).is_err());
    assert!(!db.strict_permissions());
    let manifest = "\
id: price-money
description: price_cents to money
from_revision: 1
to_revision: 2
operations:
  - type: type-change
    table: products
    field: price_cents
    new_name: price
    new_type: Money<USD>
    transformation:
      forward: \"decimal(price_cents) / 100\"
      inverse: \"to_int_exact(price * 100)\"
verification:
  require_lossless: true
compatibility:
  old_reads: true
  old_writes: true
  new_reads: true
  new_writes: true
rollback:
  policy: verified_inverse_only
";
    assert!(db.create_migration(manifest).is_err());
    assert!(
        db.migrations().is_empty(),
        "failed migration create left in-memory state behind"
    );
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
