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

#[test]
fn truncate_admin_only_and_call_body_grant_checked_and_change_feed_filtered() {
    let (dir, db) = temp_db("truncate-call-changes");
    let mut admin = db.session();
    admin.set_identity("admin", true);
    admin
        .execute(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT, secret TEXT)",
            &[],
        )
        .unwrap();
    admin
        .execute("CREATE TABLE other (id BIGINT PRIMARY KEY, note TEXT)", &[])
        .unwrap();
    admin
        .execute("INSERT INTO items VALUES (1, 'a', 's1')", &[])
        .unwrap();
    admin
        .execute("INSERT INTO other VALUES (1, 'n1')", &[])
        .unwrap();
    admin
        .execute(
            "CREATE PROCEDURE add_item() BEGIN INSERT INTO items VALUES (2, 'b', 's2'); END",
            &[],
        )
        .unwrap();

    // Unrestricted non-admin (role baseline): TRUNCATE still denied
    // (admin-only, like DDL); CALL reaches the body, whose INSERT is
    // baseline-allowed. The server role layer is what keeps a
    // *readonly* user from CALL (readwrite required there).
    let mut bob = db.session();
    bob.set_identity("bob", false);
    assert_eq!(
        bob.execute("TRUNCATE items", &[]).unwrap_err().code,
        ErrorCode::PermissionDenied
    );
    bob.execute("CALL add_item()", &[]).unwrap();

    // Restricted alice: SELECT(id,label) on items only.
    admin
        .execute("GRANT SELECT (id, label) ON items TO alice", &[])
        .unwrap();
    let mut alice = db.session();
    alice.set_identity("alice", false);
    assert_eq!(
        alice.execute("TRUNCATE items", &[]).unwrap_err().code,
        ErrorCode::PermissionDenied
    );
    // CALL cannot smuggle a write past her grants: the body's
    // INSERT is grant-checked and denied.
    assert_eq!(
        alice.execute("CALL add_item()", &[]).unwrap_err().code,
        ErrorCode::PermissionDenied
    );

    // Change feed filtering: alice's column grant does not cover
    // `secret`, and she has nothing on `other`, so no events; bob
    // (unrestricted) and admin see all; a table-level SELECT grant
    // on items then exposes exactly the items events.
    let events = db.changes_since(0, None, 100);
    assert!(events.len() >= 3, "{events:?}");
    assert_eq!(
        db.filter_changes_for("alice", false, events.clone()).len(),
        0
    );
    assert_eq!(
        db.filter_changes_for("bob", false, events.clone()).len(),
        events.len()
    );
    assert_eq!(
        db.filter_changes_for("admin", true, events.clone()).len(),
        events.len()
    );
    admin
        .execute("GRANT SELECT ON items TO alice", &[])
        .unwrap();
    let visible = db.filter_changes_for("alice", false, events);
    assert!(!visible.is_empty());
    assert!(visible.iter().all(|e| e.table == "items"), "{visible:?}");

    // Admin TRUNCATE still works.
    admin.execute("TRUNCATE other", &[]).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
