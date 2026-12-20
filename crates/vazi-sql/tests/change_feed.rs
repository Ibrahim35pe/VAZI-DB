//! Phase 9: durable change log captured from committed SQL txns.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use vazi_sql::{ChangeOp, VaziDb};
use vazi_types::Value;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "vazi-changes-test-{}-{tag}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn committed_changes_persist_and_rollback_emits_nothing() {
    let dir = temp_dir("basic");
    {
        let db = VaziDb::open(&dir).unwrap();
        let mut s = db.session();
        s.execute("CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT)", &[])
            .unwrap();
        assert_eq!(db.latest_change_seq(), 0, "DDL emits no row events");
        s.execute("INSERT INTO items VALUES (1, 'a')", &[]).unwrap();
        // Explicit txn: insert+update coalesce; rolled-back insert vanishes.
        s.execute("BEGIN", &[]).unwrap();
        s.execute("INSERT INTO items VALUES (2, 'b')", &[]).unwrap();
        s.execute("UPDATE items SET name = 'b2' WHERE id = 2", &[])
            .unwrap();
        s.execute("UPDATE items SET name = 'a2' WHERE id = 1", &[])
            .unwrap();
        assert_eq!(db.latest_change_seq(), 1, "uncommitted changes not visible");
        s.execute("COMMIT", &[]).unwrap();
        s.execute("BEGIN", &[]).unwrap();
        s.execute("INSERT INTO items VALUES (3, 'c')", &[]).unwrap();
        s.execute("ROLLBACK", &[]).unwrap();
        s.execute("DELETE FROM items WHERE id = 1", &[]).unwrap();
        s.disconnect();

        let events = db.changes_since(0, None, 100);
        assert_eq!(events.len(), 4, "{events:?}");
        assert_eq!(events[0].op, ChangeOp::Insert);
        assert_eq!(events[0].table, "items");
        assert_eq!(events[0].pk, Some(("id".into(), Value::Int64(1))));
        assert_eq!(events[1].op, ChangeOp::Insert);
        assert_eq!(
            events[1].row,
            vec![
                ("id".to_string(), Value::Int64(2)),
                ("name".to_string(), Value::Text("b2".into())),
            ],
            "insert+update in one txn coalesce to final row"
        );
        assert_eq!(events[2].op, ChangeOp::Update);
        assert_eq!(events[3].op, ChangeOp::Delete);
        assert_eq!(events[3].pk, Some(("id".into(), Value::Int64(1))));
        assert!(events.iter().all(|e| e.revision.is_some()));
        assert!(events.windows(2).all(|w| w[0].seq < w[1].seq));
        // Resume + table filter.
        assert_eq!(db.changes_since(events[1].seq, None, 100).len(), 2);
        assert_eq!(db.changes_since(0, Some("ITEMS"), 100).len(), 4);
        assert_eq!(db.changes_since(0, Some("other"), 100).len(), 0);
    }
    // Reopen: log replayed from storage, seq continues without reuse.
    {
        let db = VaziDb::open(&dir).unwrap();
        assert_eq!(db.latest_change_seq(), 4);
        assert_eq!(db.changes_since(2, None, 100).len(), 2);
        let mut s = db.session();
        s.execute("INSERT INTO items VALUES (9, 'z')", &[]).unwrap();
        s.disconnect();
        let events = db.changes_since(4, None, 100);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].seq, 5);
    }
    let _ = std::fs::remove_dir_all(&dir);
}
