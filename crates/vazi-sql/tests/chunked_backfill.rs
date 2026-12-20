//! Phase B: chunked resumable migration backfill — interrupt after a
//! bounded number of chunks, reopen the database, resume from the
//! persisted cursor, and verify every row was transformed exactly
//! once (forward transform is not idempotent-safe to re-run blindly:
//! price_cents -> price divides by 100).

use std::path::PathBuf;
use std::sync::Arc;
use vazi_sql::VaziDb;
use vazi_types::Value;

const MANIFEST: &str = r#"
id: chunked-price
description: price_cents BIGINT to price Money USD
from_revision: 1
to_revision: 2
operations:
  - type: type-change
    table: products
    field: price_cents
    new_name: price
    new_type: Money<USD>
    transformation:
      forward: "decimal(price_cents) / 100"
      inverse: "to_int_exact(price * 100)"
verification:
  require_lossless: true
compatibility:
  old_reads: true
  old_writes: true
  new_reads: true
  new_writes: true
rollback:
  policy: verified_inverse_only
"#;

fn temp_db(tag: &str) -> (PathBuf, Arc<VaziDb>) {
    let dir = std::env::temp_dir().join(format!(
        "vazi-chunked-{tag}-{}-{}",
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
fn chunked_backfill_resumes_across_reopen() {
    let (dir, db) = temp_db("resume");
    {
        let mut s = db.session();
        s.execute(
            "CREATE TABLE products (id BIGINT PRIMARY KEY, price_cents BIGINT)",
            &[],
        )
        .unwrap();
        for i in 1..=10 {
            s.execute(
                &format!("INSERT INTO products VALUES ({i}, {})", i * 100),
                &[],
            )
            .unwrap();
        }
        s.disconnect();
    }
    let id = db.create_migration(MANIFEST).unwrap();
    assert!(db.validate_migration(&id).unwrap().ok);
    db.stage_migration(&id, Some(false)).unwrap();

    // Two chunks of 3 rows, then "interrupt".
    let (progress, complete) = db.backfill_migration_chunked(&id, 3, 2).unwrap();
    assert!(!complete);
    assert_eq!(progress.rows_done, 6);
    assert_eq!(progress.rows_total, 10);
    assert!(!db.migration(&id).unwrap().backfilled);

    // Reopen: cursor persisted, resume finishes the remaining 4.
    drop(db);
    let db = VaziDb::open(&dir).unwrap();
    let stored = db.migration(&id).unwrap();
    assert_eq!(stored.progress.rows_done, 6);
    assert!(stored.progress.cursor_row > 0);
    let (progress, complete) = db.backfill_migration_chunked(&id, 3, usize::MAX).unwrap();
    assert!(complete);
    assert_eq!(progress.rows_done, 10);
    assert!(db.migration(&id).unwrap().backfilled);

    // Activate and verify values transformed exactly once.
    db.activate_migration(&id).unwrap();
    let mut s = db.session();
    let result = s
        .execute("SELECT id, price FROM products ORDER BY id", &[])
        .unwrap();
    assert_eq!(result.rows.len(), 10);
    for (idx, row) in result.rows.iter().enumerate() {
        let expected_minor = ((idx as i128) + 1) * 100;
        match &row[1] {
            Value::Money(m) => assert_eq!(m.minor, expected_minor, "row {idx}"),
            other => panic!("expected Money, got {other:?}"),
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}
