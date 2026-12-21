//! Bare `SELECT COUNT(*) FROM t` is answered from MVCC metadata
//! (no payload fetch). These tests pin the semantics the fast
//! path must preserve: snapshot isolation, own uncommitted
//! writes, deletes/updates, alias/column name, and that filtered
//! counts still go through the general path.

use std::path::PathBuf;
use vazi_sql::VaziDb;
use vazi_types::Value;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("vazi-count-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn count(s: &mut vazi_sql::Session, sql: &str) -> i64 {
    let r = s.execute(sql, &[]).unwrap();
    match r.rows[0][0] {
        Value::Int64(n) => n,
        ref other => panic!("unexpected count cell: {other:?}"),
    }
}

#[test]
fn count_star_metadata_semantics() {
    let db = VaziDb::open(&temp_dir("semantics")).unwrap();
    let mut s = db.session();
    s.execute(
        "CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT)",
        &[],
    )
    .unwrap();
    assert_eq!(count(&mut s, "SELECT COUNT(*) FROM items"), 0);
    s.execute(
        "INSERT INTO items (id, label) VALUES (1,'a'),(2,'b'),(3,'c')",
        &[],
    )
    .unwrap();
    assert_eq!(count(&mut s, "SELECT COUNT(*) FROM items"), 3);
    // Alias is preserved as the column name.
    let r = s.execute("SELECT COUNT(*) AS n FROM items", &[]).unwrap();
    assert_eq!(r.columns, vec!["n".to_string()]);
    // Filtered count still works (general path).
    assert_eq!(count(&mut s, "SELECT COUNT(*) FROM items WHERE id > 1"), 2);
    // Update does not change the count; delete does.
    s.execute("UPDATE items SET label = 'x' WHERE id = 1", &[])
        .unwrap();
    assert_eq!(count(&mut s, "SELECT COUNT(*) FROM items"), 3);
    s.execute("DELETE FROM items WHERE id = 2", &[]).unwrap();
    assert_eq!(count(&mut s, "SELECT COUNT(*) FROM items"), 2);

    // Own uncommitted writes are visible to the writer only.
    let mut other = db.session();
    s.execute("BEGIN", &[]).unwrap();
    s.execute("INSERT INTO items (id, label) VALUES (4,'d')", &[])
        .unwrap();
    s.execute("DELETE FROM items WHERE id = 1", &[]).unwrap();
    assert_eq!(count(&mut s, "SELECT COUNT(*) FROM items"), 2);
    assert_eq!(count(&mut other, "SELECT COUNT(*) FROM items"), 2);
    s.execute("ROLLBACK", &[]).unwrap();
    assert_eq!(count(&mut s, "SELECT COUNT(*) FROM items"), 2);

    // Repeatable-read snapshot does not see later commits.
    s.execute("BEGIN ISOLATION LEVEL REPEATABLE READ", &[])
        .unwrap();
    assert_eq!(count(&mut s, "SELECT COUNT(*) FROM items"), 2);
    other
        .execute("INSERT INTO items (id, label) VALUES (5,'e')", &[])
        .unwrap();
    assert_eq!(count(&mut s, "SELECT COUNT(*) FROM items"), 2);
    s.execute("COMMIT", &[]).unwrap();
    assert_eq!(count(&mut s, "SELECT COUNT(*) FROM items"), 3);
}

#[test]
fn count_star_after_reopen() {
    let dir = temp_dir("reopen");
    {
        let db = VaziDb::open(&dir).unwrap();
        let mut s = db.session();
        s.execute(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, grp BIGINT, label TEXT, amount BIGINT)",
            &[],
        )
        .unwrap();
        let mut sql = String::from("INSERT INTO items (id, grp, label, amount) VALUES ");
        for i in 1..=5000i64 {
            if i > 1 {
                sql.push(',');
            }
            sql.push_str(&format!("({i},{},'value-{i}',{})", i % 100, i * 7));
        }
        s.execute(&sql, &[]).unwrap();
        // Multi-version rows exercise chain sorting at reopen.
        s.execute("UPDATE items SET amount = 0 WHERE id <= 100", &[])
            .unwrap();
        s.execute("DELETE FROM items WHERE id > 4900", &[]).unwrap();
        db.checkpoint().unwrap();
    }
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    assert_eq!(count(&mut s, "SELECT COUNT(*) FROM items"), 4900);
}
