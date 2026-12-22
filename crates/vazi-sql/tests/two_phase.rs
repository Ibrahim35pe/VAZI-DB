//! Durable prepare at the SQL layer: a prepared transaction
//! survives session drop and database reopen with locks held,
//! DDL is blocked while in-doubt, resolution is idempotent, and
//! change-feed events flush only on commit-prepared.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use vazi_sql::{PreparedStatus, VaziDb};

fn temp_dir(tag: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "vazi-sql-2pc-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn prepared_survives_reopen_and_commits_with_change_feed() {
    let dir = temp_dir("commit");
    {
        let db = VaziDb::open(&dir).unwrap();
        let mut s = db.session();
        s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)", &[])
            .unwrap();
        s.execute("INSERT INTO t VALUES (1, 'a')", &[]).unwrap();
        s.execute("BEGIN", &[]).unwrap();
        s.execute("UPDATE t SET v = 'b' WHERE id = 1", &[]).unwrap();
        s.execute("INSERT INTO t VALUES (2, 'c')", &[]).unwrap();
        s.prepare_transaction("gid-sql-1").unwrap();
        assert!(!s.in_transaction());
        // Invisible before the decision; DDL blocked while in-doubt.
        let rows = s.execute("SELECT v FROM t WHERE id = 1", &[]).unwrap();
        assert_eq!(rows.rows.len(), 1);
        assert_eq!(format!("{:?}", rows.rows[0][0]), "Text(\"a\")");
        assert!(s
            .execute("CREATE TABLE u (id BIGINT PRIMARY KEY)", &[])
            .is_err());
        // Conflicting writer is locked out.
        let mut other = db.session();
        other.execute("BEGIN", &[]).unwrap();
        assert!(other
            .execute("UPDATE t SET v = 'x' WHERE id = 1", &[])
            .is_err());
        other.execute("ROLLBACK", &[]).unwrap();
    }
    // Reopen: in-doubt reconstructed.
    let db = VaziDb::open(&dir).unwrap();
    assert_eq!(db.prepared_status("gid-sql-1"), PreparedStatus::Prepared);
    assert_eq!(db.list_prepared().len(), 1);
    let before = db.changes_since(0, Some("t"), 100).len();
    db.commit_prepared("gid-sql-1").unwrap();
    db.commit_prepared("gid-sql-1").unwrap(); // idempotent
    assert!(db.abort_prepared("gid-sql-1").is_err());
    let mut s = db.session();
    let rows = s.execute("SELECT v FROM t ORDER BY id", &[]).unwrap();
    assert_eq!(rows.rows.len(), 2);
    assert_eq!(format!("{:?}", rows.rows[0][0]), "Text(\"b\")");
    // Change events for the prepared writes flushed at resolution.
    let after = db.changes_since(0, Some("t"), 100).len();
    assert!(after > before, "change feed {before} -> {after}");
    // DDL unblocked after resolution.
    s.execute("CREATE TABLE u (id BIGINT PRIMARY KEY)", &[])
        .unwrap();
}

#[test]
fn prepared_abort_after_reopen_leaves_nothing() {
    let dir = temp_dir("abort");
    {
        let db = VaziDb::open(&dir).unwrap();
        let mut s = db.session();
        s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)", &[])
            .unwrap();
        s.execute("BEGIN", &[]).unwrap();
        s.execute("INSERT INTO t VALUES (1, 'a')", &[]).unwrap();
        s.prepare_transaction("gid-sql-2").unwrap();
    }
    let db = VaziDb::open(&dir).unwrap();
    db.abort_prepared("gid-sql-2").unwrap();
    db.abort_prepared("gid-sql-2").unwrap();
    assert!(db.commit_prepared("gid-sql-2").is_err());
    let mut s = db.session();
    let rows = s.execute("SELECT id FROM t", &[]).unwrap();
    assert!(rows.rows.is_empty());
    // Presumed abort for an unknown gid refuses a late prepare.
    db.abort_prepared("gid-sql-never").unwrap();
    s.execute("BEGIN", &[]).unwrap();
    s.execute("INSERT INTO t VALUES (9, 'z')", &[]).unwrap();
    assert!(s.prepare_transaction("gid-sql-never").is_err());
}
