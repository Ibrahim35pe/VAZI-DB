//! SQL end-to-end suite: DDL, DML, queries, constraints, transactions,
//! isolation through SQL, EXPLAIN ANALYZE, persistence/crash recovery.

use std::path::PathBuf;
use std::sync::Arc;
use vazi_core::ErrorCode;
use vazi_sql::{format_value, Session, VaziDb};
use vazi_types::Value;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("vazi-sql-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn open(name: &str) -> (Arc<VaziDb>, Session) {
    let db = VaziDb::open(&temp_dir(name)).unwrap();
    let session = db.session();
    (db, session)
}

fn rows_text(result: &vazi_sql::QueryResult) -> Vec<Vec<String>> {
    result
        .rows
        .iter()
        .map(|r| r.iter().map(format_value).collect())
        .collect()
}

fn seed_users(s: &mut Session) {
    s.execute(
        "CREATE TABLE users (
            id BIGINT PRIMARY KEY,
            name TEXT NOT NULL,
            email EMAIL UNIQUE,
            age INT,
            balance MONEY(EGP) DEFAULT 0,
            active BOOLEAN DEFAULT true,
            created_at TIMESTAMP DEFAULT now()
        )",
        &[],
    )
    .unwrap();
    s.execute(
        "INSERT INTO users (id, name, email, age, balance) VALUES
            (1, 'Ibrahim', 'ibrahim@example.com', 30, 1500.50),
            (2, 'Sara', 'sara@example.com', 25, 200.00),
            (3, 'Omar', 'omar@example.com', NULL, 0),
            (4, 'Laila', NULL, 41, 99.99)",
        &[],
    )
    .unwrap();
}

#[test]
fn ddl_dml_and_types() {
    let (_db, mut s) = open("ddl");
    seed_users(&mut s);
    let r = s
        .execute(
            "SELECT id, name, balance, active FROM users ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(r.columns, vec!["id", "name", "balance", "active"]);
    assert_eq!(
        rows_text(&r)[0],
        vec!["1", "Ibrahim", "1500.50 EGP", "true"]
    );
    assert_eq!(rows_text(&r)[3][2], "99.99 EGP");
    // UUID + decimal + defaults
    s.execute(
        "CREATE TABLE docs (id UUID PRIMARY KEY DEFAULT gen_random_uuid(), amount DECIMAL(10,2), ratio PERCENTAGE, doc JSON)",
        &[],
    )
    .unwrap();
    s.execute(
        "INSERT INTO docs (amount, ratio, doc) VALUES (123.456, 12.5, '{\"a\":1}')",
        &[],
    )
    .unwrap();
    let r = s
        .execute("SELECT amount, ratio, doc FROM docs", &[])
        .unwrap();
    assert_eq!(rows_text(&r)[0], vec!["123.46", "12.5%", "{\"a\":1}"]);
    let r = s.execute("SELECT id FROM docs", &[]).unwrap();
    assert_eq!(format_value(&r.rows[0][0]).len(), 36, "uuid generated");
    // SHOW TABLES / DESCRIBE
    let r = s.execute("SHOW TABLES", &[]).unwrap();
    assert_eq!(rows_text(&r), vec![vec!["docs"], vec!["users"]]);
    let r = s.execute("DESCRIBE users", &[]).unwrap();
    assert_eq!(r.rows.len(), 7);
    assert_eq!(
        format_value(&r.rows[0][5]),
        "1000",
        "stable FieldId in catalog"
    );
}

#[test]
fn where_expressions_params_and_like_in_null() {
    let (_db, mut s) = open("where");
    seed_users(&mut s);
    let r = s
        .execute(
            "SELECT name FROM users WHERE age >= ? AND active = true ORDER BY age DESC",
            &[Value::Int64(26)],
        )
        .unwrap();
    assert_eq!(rows_text(&r), vec![vec!["Laila"], vec!["Ibrahim"]]);
    let r = s
        .execute(
            "SELECT name FROM users WHERE name LIKE 'S%' OR id IN (1, 3) ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(
        rows_text(&r),
        vec![vec!["Ibrahim"], vec!["Sara"], vec!["Omar"]]
    );
    let r = s
        .execute("SELECT name FROM users WHERE age IS NULL", &[])
        .unwrap();
    assert_eq!(rows_text(&r), vec![vec!["Omar"]]);
    let r = s
        .execute(
            "SELECT name FROM users WHERE NOT (balance < 100) AND email IS NOT NULL ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(rows_text(&r), vec![vec!["Ibrahim"], vec!["Sara"]]);
    let r = s
        .execute("SELECT name FROM users WHERE id = $1", &[Value::Int64(2)])
        .unwrap();
    assert_eq!(rows_text(&r), vec![vec!["Sara"]]);
    let r = s
        .execute(
            "SELECT name, age + 1 AS next_age FROM users WHERE id = 1",
            &[],
        )
        .unwrap();
    assert_eq!(rows_text(&r), vec![vec!["Ibrahim", "31"]]);
    let r = s
        .execute("SELECT name FROM users WHERE age BETWEEN 26 AND 40", &[])
        .unwrap();
    assert_eq!(rows_text(&r), vec![vec!["Ibrahim"]]);
}

#[test]
fn joins_group_by_having_distinct_limit() {
    let (_db, mut s) = open("joins");
    seed_users(&mut s);
    s.execute(
        "CREATE TABLE orders (id BIGINT PRIMARY KEY, user_id BIGINT, total MONEY(EGP), status TEXT)",
        &[],
    )
    .unwrap();
    s.execute(
        "INSERT INTO orders VALUES
            (10, 1, 100.00, 'paid'), (11, 1, 50.00, 'paid'),
            (12, 2, 75.00, 'pending'), (13, 99, 5.00, 'paid')",
        &[],
    )
    .unwrap();
    // Inner join + group by + having + aggregates
    let r = s
        .execute(
            "SELECT u.name, COUNT(*) AS n, SUM(o.total) AS spent
             FROM users u JOIN orders o ON o.user_id = u.id
             GROUP BY u.name HAVING COUNT(*) >= 1 ORDER BY spent DESC",
            &[],
        )
        .unwrap();
    assert_eq!(
        rows_text(&r),
        vec![
            vec!["Ibrahim", "2", "150.00 EGP"],
            vec!["Sara", "1", "75.00 EGP"]
        ]
    );
    // Left join keeps users without orders
    let r = s
        .execute(
            "SELECT u.name, o.id FROM users u LEFT JOIN orders o ON o.user_id = u.id AND o.status = 'paid'
             ORDER BY u.id, o.id",
            &[],
        )
        .unwrap();
    assert_eq!(r.rows.len(), 5); // Ibrahim x2, Sara/Omar/Laila null-extended
    assert_eq!(rows_text(&r)[2], vec!["Sara", "NULL"]);
    // Aggregates without group by
    let r = s
        .execute(
            "SELECT COUNT(*), COUNT(age), AVG(age), MIN(age), MAX(age) FROM users",
            &[],
        )
        .unwrap();
    assert_eq!(rows_text(&r)[0][0], "4");
    assert_eq!(rows_text(&r)[0][1], "3");
    assert_eq!(rows_text(&r)[0][3], "25");
    assert_eq!(rows_text(&r)[0][4], "41");
    // Distinct + limit/offset
    let r = s
        .execute("SELECT DISTINCT status FROM orders ORDER BY status", &[])
        .unwrap();
    assert_eq!(rows_text(&r), vec![vec!["paid"], vec!["pending"]]);
    let r = s
        .execute("SELECT id FROM users ORDER BY id LIMIT 2 OFFSET 1", &[])
        .unwrap();
    assert_eq!(rows_text(&r), vec![vec!["2"], vec!["3"]]);
}

#[test]
fn update_delete_insert_select() {
    let (_db, mut s) = open("dml");
    seed_users(&mut s);
    let r = s
        .execute("UPDATE users SET balance = balance + 10 WHERE id = 2", &[])
        .unwrap();
    assert_eq!(r.rows_affected, 1);
    let r = s
        .execute("SELECT balance FROM users WHERE id = 2", &[])
        .unwrap();
    assert_eq!(rows_text(&r), vec![vec!["210.00 EGP"]]);
    let r = s
        .execute("DELETE FROM users WHERE age IS NULL", &[])
        .unwrap();
    assert_eq!(r.rows_affected, 1);
    s.execute(
        "CREATE TABLE backup (id BIGINT PRIMARY KEY, name TEXT)",
        &[],
    )
    .unwrap();
    let r = s
        .execute("INSERT INTO backup SELECT id, name FROM users", &[])
        .unwrap();
    assert_eq!(r.rows_affected, 3);
    let r = s.execute("SELECT COUNT(*) FROM backup", &[]).unwrap();
    assert_eq!(rows_text(&r), vec![vec!["3"]]);
}

#[test]
fn constraints_and_errors() {
    let (_db, mut s) = open("constraints");
    seed_users(&mut s);
    // Duplicate PK
    let e = s
        .execute("INSERT INTO users (id, name) VALUES (1, 'Dup')", &[])
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::DuplicateKey);
    // Duplicate unique email
    let e = s
        .execute(
            "INSERT INTO users (id, name, email) VALUES (9, 'X', 'sara@example.com')",
            &[],
        )
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::DuplicateKey);
    // NOT NULL
    let e = s
        .execute("INSERT INTO users (id, name) VALUES (9, NULL)", &[])
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::ConstraintViolation);
    // Bad email / type mismatch / unknown table / column / syntax
    assert!(s
        .execute(
            "INSERT INTO users (id, name, email) VALUES (9, 'X', 'not-an-email')",
            &[]
        )
        .is_err());
    assert_eq!(
        s.execute("SELECT * FROM nope", &[]).unwrap_err().code,
        ErrorCode::UndefinedTable
    );
    assert_eq!(
        s.execute("SELECT nope FROM users", &[]).unwrap_err().code,
        ErrorCode::UndefinedColumn
    );
    assert_eq!(
        s.execute("SELEC 1", &[]).unwrap_err().code,
        ErrorCode::SyntaxError
    );
    // Multiple NULLs allowed in unique column
    s.execute(
        "INSERT INTO users (id, name, email) VALUES (9, 'NoMail', NULL)",
        &[],
    )
    .unwrap();
    // Unique index creation over duplicate data fails
    s.execute("CREATE TABLE dupes (v INT)", &[]).unwrap();
    s.execute("INSERT INTO dupes VALUES (1), (1)", &[]).unwrap();
    assert_eq!(
        s.execute("CREATE UNIQUE INDEX uq_dupes ON dupes (v)", &[])
            .unwrap_err()
            .code,
        ErrorCode::DuplicateKey
    );
}

#[test]
fn alter_table_and_catalog_persistence() {
    let dir = temp_dir("alter");
    {
        let db = VaziDb::open(&dir).unwrap();
        let mut s = db.session();
        seed_users(&mut s);
        s.execute(
            "ALTER TABLE users ADD COLUMN city TEXT DEFAULT 'Cairo'",
            &[],
        )
        .unwrap();
        let r = s
            .execute("SELECT city FROM users WHERE id = 1", &[])
            .unwrap();
        assert_eq!(rows_text(&r), vec![vec!["Cairo"]], "default backfilled");
        s.execute("ALTER TABLE users RENAME COLUMN name TO full_name", &[])
            .unwrap();
        let r = s
            .execute("SELECT full_name FROM users WHERE id = 1", &[])
            .unwrap();
        assert_eq!(rows_text(&r), vec![vec!["Ibrahim"]], "rename keeps data");
        s.execute("ALTER TABLE users DROP COLUMN city", &[])
            .unwrap();
        assert!(s.execute("SELECT city FROM users", &[]).is_err());
        s.execute("CREATE INDEX idx_age ON users (age)", &[])
            .unwrap();
        db.checkpoint().unwrap();
    }
    // Reopen: catalog + data + index survive.
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    let r = s
        .execute("SELECT full_name, age FROM users WHERE age = 30", &[])
        .unwrap();
    assert_eq!(rows_text(&r), vec![vec!["Ibrahim", "30"]]);
    let r = s
        .execute("EXPLAIN SELECT * FROM users WHERE age = 30", &[])
        .unwrap();
    let plan = rows_text(&r)
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join("\n");
    assert!(plan.contains("Index Scan using idx_age"), "plan: {plan}");
    s.execute("DROP INDEX idx_age", &[]).unwrap();
    s.execute("DROP TABLE users", &[]).unwrap();
    assert!(s.execute("SELECT * FROM users", &[]).is_err());
}

#[test]
fn explain_analyze_has_real_numbers_and_index() {
    let (_db, mut s) = open("explain");
    seed_users(&mut s);
    for i in 10..110 {
        s.execute(
            "INSERT INTO users (id, name, age) VALUES (?, ?, ?)",
            &[
                Value::Int64(i),
                Value::Text(format!("user{i}")),
                Value::Int64(i % 50),
            ],
        )
        .unwrap();
    }
    let r = s
        .execute("EXPLAIN ANALYZE SELECT name FROM users WHERE id = 42", &[])
        .unwrap();
    let plan = rows_text(&r)
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan.contains("Index Scan using pk_users_id"),
        "plan: {plan}"
    );
    assert!(plan.contains("examined=1"), "index examined 1 row: {plan}");
    assert!(plan.contains("returned=1"), "plan: {plan}");
    assert!(plan.contains("Execution time:"), "plan: {plan}");
    assert!(plan.contains("ms"), "plan: {plan}");
    assert!(
        plan.contains("pruned columns"),
        "projection pruning shown: {plan}"
    );
    // Seq scan explain
    let r = s
        .execute("EXPLAIN SELECT name FROM users WHERE age > 1000", &[])
        .unwrap();
    let plan = rows_text(&r)
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join("\n");
    assert!(plan.contains("Seq Scan"), "plan: {plan}");
    assert!(plan.contains("Pushed predicates"), "pushdown shown: {plan}");
}

#[test]
fn transactions_and_isolation_via_sql() {
    let (db, mut s1) = open("txnsql");
    seed_users(&mut s1);
    let mut s2 = db.session();

    // Rollback discards.
    s1.execute("BEGIN", &[]).unwrap();
    s1.execute("UPDATE users SET age = 99 WHERE id = 1", &[])
        .unwrap();
    // Other session does not see uncommitted change (no dirty read).
    let r = s2
        .execute("SELECT age FROM users WHERE id = 1", &[])
        .unwrap();
    assert_eq!(rows_text(&r), vec![vec!["30"]]);
    s1.execute("ROLLBACK", &[]).unwrap();
    let r = s1
        .execute("SELECT age FROM users WHERE id = 1", &[])
        .unwrap();
    assert_eq!(rows_text(&r), vec![vec!["30"]]);

    // REPEATABLE READ: stable snapshot across statements.
    s1.execute("BEGIN ISOLATION LEVEL REPEATABLE READ", &[])
        .unwrap();
    let r = s1
        .execute("SELECT age FROM users WHERE id = 1", &[])
        .unwrap();
    assert_eq!(rows_text(&r), vec![vec!["30"]]);
    s2.execute("UPDATE users SET age = 31 WHERE id = 1", &[])
        .unwrap();
    let r = s1
        .execute("SELECT age FROM users WHERE id = 1", &[])
        .unwrap();
    assert_eq!(rows_text(&r), vec![vec!["30"]], "RR snapshot stable");
    // Writing the row changed after snapshot: serialization failure.
    let e = s1
        .execute("UPDATE users SET age = 32 WHERE id = 1", &[])
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::SerializationFailure);
    // Aborted state until rollback.
    assert!(s1
        .execute("SELECT age FROM users WHERE id = 1", &[])
        .is_err());
    s1.execute("ROLLBACK", &[]).unwrap();
    let r = s1
        .execute("SELECT age FROM users WHERE id = 1", &[])
        .unwrap();
    assert_eq!(rows_text(&r), vec![vec!["31"]]);

    // READ COMMITTED sees fresh data each statement.
    s1.execute("BEGIN", &[]).unwrap();
    let r = s1
        .execute("SELECT age FROM users WHERE id = 1", &[])
        .unwrap();
    assert_eq!(rows_text(&r), vec![vec!["31"]]);
    s2.execute("UPDATE users SET age = 33 WHERE id = 1", &[])
        .unwrap();
    let r = s1
        .execute("SELECT age FROM users WHERE id = 1", &[])
        .unwrap();
    assert_eq!(
        rows_text(&r),
        vec![vec!["33"]],
        "RC fresh statement snapshot"
    );
    s1.execute("COMMIT", &[]).unwrap();

    // SERIALIZABLE write skew aborts one side.
    s1.execute("BEGIN ISOLATION LEVEL SERIALIZABLE", &[])
        .unwrap();
    s2.execute("BEGIN ISOLATION LEVEL SERIALIZABLE", &[])
        .unwrap();
    s1.execute("SELECT SUM(balance) FROM users", &[]).unwrap();
    s2.execute("SELECT SUM(balance) FROM users", &[]).unwrap();
    s1.execute("UPDATE users SET balance = 0 WHERE id = 1", &[])
        .unwrap();
    s2.execute("UPDATE users SET balance = 0 WHERE id = 2", &[])
        .unwrap();
    s1.execute("COMMIT", &[]).unwrap();
    let e = s2.execute("COMMIT", &[]).unwrap_err();
    assert_eq!(e.code, ErrorCode::SerializationFailure);
}

#[test]
fn crash_recovery_sql() {
    let dir = temp_dir("crashsql");
    {
        let db = VaziDb::open(&dir).unwrap();
        let mut s = db.session();
        seed_users(&mut s);
        s.execute("BEGIN", &[]).unwrap();
        s.execute("INSERT INTO users (id, name) VALUES (99, 'Ghost')", &[])
            .unwrap();
        // Drop everything without commit/checkpoint = crash.
        drop(s);
        drop(db);
    }
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    let r = s.execute("SELECT COUNT(*) FROM users", &[]).unwrap();
    assert_eq!(rows_text(&r), vec![vec!["4"]], "uncommitted ghost gone");
    let r = s
        .execute("SELECT name FROM users WHERE id = 1", &[])
        .unwrap();
    assert_eq!(
        rows_text(&r),
        vec![vec!["Ibrahim"]],
        "committed data recovered from WAL"
    );
}

#[test]
fn threaded_sql_sessions() {
    let (db, mut s) = open("threads");
    s.execute(
        "CREATE TABLE counters (id BIGINT PRIMARY KEY, n BIGINT)",
        &[],
    )
    .unwrap();
    s.execute("INSERT INTO counters VALUES (1, 0)", &[])
        .unwrap();
    let mut handles = Vec::new();
    for _ in 0..4 {
        let db = db.clone();
        handles.push(std::thread::spawn(move || {
            let mut s = db.session();
            for _ in 0..25 {
                loop {
                    s.execute("BEGIN ISOLATION LEVEL REPEATABLE READ", &[])
                        .unwrap();
                    let r = s
                        .execute("SELECT n FROM counters WHERE id = 1", &[])
                        .unwrap();
                    let n = match r.rows[0][0] {
                        Value::Int64(x) => x,
                        _ => panic!(),
                    };
                    match s.execute(
                        "UPDATE counters SET n = ? WHERE id = 1",
                        &[Value::Int64(n + 1)],
                    ) {
                        Ok(_) => match s.execute("COMMIT", &[]) {
                            Ok(_) => break,
                            Err(_) => continue,
                        },
                        Err(_) => {
                            let _ = s.execute("ROLLBACK", &[]);
                            std::thread::yield_now();
                        }
                    }
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let r = s
        .execute("SELECT n FROM counters WHERE id = 1", &[])
        .unwrap();
    assert_eq!(rows_text(&r), vec![vec!["100"]]);
}
