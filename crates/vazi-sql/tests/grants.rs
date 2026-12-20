//! Phase B table/column permissions: GRANT/REVOKE enforcement in SQL
//! execution for identity sessions, denied column access, persistence.

use std::path::PathBuf;
use std::sync::Arc;
use vazi_core::ErrorCode;
use vazi_sql::VaziDb;

fn temp_db(tag: &str) -> (PathBuf, Arc<VaziDb>) {
    let dir = std::env::temp_dir().join(format!(
        "vazi-grants-{tag}-{}-{}",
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

#[test]
fn column_grants_enforced_and_persisted() {
    let (dir, db) = temp_db("columns");
    let mut admin = db.session();
    admin.set_identity("admin", true);
    admin
        .execute(
            "CREATE TABLE employees (id BIGINT PRIMARY KEY, name TEXT, salary BIGINT)",
            &[],
        )
        .unwrap();
    admin
        .execute(
            "CREATE TABLE departments (id BIGINT PRIMARY KEY, title TEXT)",
            &[],
        )
        .unwrap();
    admin
        .execute(
            "INSERT INTO employees VALUES (1, 'alice', 9000), (2, 'bob', 7000)",
            &[],
        )
        .unwrap();

    // Unrestricted user: role-baseline access before any grant.
    let mut alice = db.session();
    alice.set_identity("alice", false);
    assert_eq!(
        alice
            .execute("SELECT salary FROM employees", &[])
            .unwrap()
            .rows
            .len(),
        2
    );

    // Grant column-level SELECT: alice becomes restricted.
    admin
        .execute("GRANT SELECT (id, name) ON employees TO alice", &[])
        .unwrap();
    assert_eq!(
        alice
            .execute("SELECT id, name FROM employees ORDER BY id", &[])
            .unwrap()
            .rows
            .len(),
        2
    );
    // Denied: salary column, star, WHERE on salary, other table, writes.
    for sql in [
        "SELECT salary FROM employees",
        "SELECT * FROM employees",
        "SELECT name FROM employees WHERE salary > 1",
        "SELECT title FROM departments",
        "INSERT INTO employees (id, name) VALUES (3, 'carol')",
        "UPDATE employees SET name = 'x' WHERE id = 1",
        "DELETE FROM employees WHERE id = 1",
        "GRANT SELECT ON employees TO alice",
    ] {
        let err = alice.execute(sql, &[]).unwrap_err();
        assert_eq!(err.code, ErrorCode::PermissionDenied, "sql: {sql}");
    }
    // SHOW GRANTS: own ok, other's denied.
    let grants = alice.execute("SHOW GRANTS", &[]).unwrap();
    assert_eq!(grants.rows.len(), 1);
    assert!(alice.execute("SHOW GRANTS FOR bob", &[]).is_err());

    // Column INSERT + UPDATE grants.
    admin
        .execute(
            "GRANT INSERT (id, name), UPDATE (name) ON employees TO alice",
            &[],
        )
        .unwrap();
    alice
        .execute("INSERT INTO employees (id, name) VALUES (3, 'carol')", &[])
        .unwrap();
    // WHERE id needs SELECT(id) which she has; SET salary denied.
    alice
        .execute("UPDATE employees SET name = 'caroline' WHERE id = 3", &[])
        .unwrap();
    assert_eq!(
        alice
            .execute("UPDATE employees SET salary = 1 WHERE id = 3", &[])
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );

    // Persistence across reopen.
    drop(admin);
    drop(alice);
    drop(db);
    let db = VaziDb::open(&dir).unwrap();
    let mut alice = db.session();
    alice.set_identity("alice", false);
    assert!(alice.execute("SELECT salary FROM employees", &[]).is_err());
    assert!(alice.execute("SELECT name FROM employees", &[]).is_ok());

    // Revoke one privilege; clear-all restores baseline.
    let mut admin = db.session();
    admin.set_identity("admin", true);
    admin
        .execute("REVOKE SELECT (id, name) ON employees FROM alice", &[])
        .unwrap();
    assert!(alice.execute("SELECT name FROM employees", &[]).is_err());
    admin
        .execute("REVOKE ALL PRIVILEGES ON ALL TABLES FROM alice", &[])
        .unwrap();
    assert!(alice.execute("SELECT salary FROM employees", &[]).is_ok());
    let _ = std::fs::remove_dir_all(&dir);
}
