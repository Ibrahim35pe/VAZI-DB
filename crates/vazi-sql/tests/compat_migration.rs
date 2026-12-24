//! Phase 6+7 end-to-end: multi-version compatibility runtime and the
//! migration engine, including the §27 demonstration as an automated
//! test (products price_cents BIGINT rev1 -> price Money<USD> rev2, both
//! revisions serving, cross-version reads/writes, retire blocked by an
//! active old lease then succeeding after disconnect) and the lossy
//! name-concat scenario with an explicit policy.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use vazi_core::{ErrorCode, RevisionId};
use vazi_sql::compat::ConnectOptions;
use vazi_sql::migration::MigrationState;
use vazi_sql::{Session, VaziDb};
use vazi_types::{Money, Value};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir =
        std::env::temp_dir().join(format!("vazi-compat-e2e-{}-{tag}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn connect(db: &Arc<VaziDb>, revision: u64, client: &str) -> Session {
    db.connect(
        ConnectOptions::new(client, "1.0")
            .database(db.database_name())
            .revision(RevisionId(revision)),
    )
    .unwrap()
}

fn scalar(session: &mut Session, sql: &str) -> Value {
    let result = session.execute(sql, &[]).unwrap();
    assert_eq!(result.rows.len(), 1, "sql: {sql}");
    result.rows[0][0].clone()
}

const SECTION27_MANIFEST: &str = r#"
id: products-price-money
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

fn section27_db(tag: &str) -> (PathBuf, Arc<VaziDb>) {
    let dir = temp_dir(tag);
    let db = VaziDb::open(&dir).unwrap();
    {
        let mut s = db.session();
        s.execute(
            "CREATE TABLE products (id UUID PRIMARY KEY, price_cents BIGINT)",
            &[],
        )
        .unwrap();
        s.execute(
            "INSERT INTO products VALUES ('11111111-1111-4111-8111-111111111111', 1050)",
            &[],
        )
        .unwrap();
        s.disconnect();
    }
    (dir, db)
}

fn run_migration(db: &Arc<VaziDb>, manifest: &str) -> String {
    let id = db.create_migration(manifest).unwrap();
    let report = db.validate_migration(&id).unwrap();
    assert!(report.ok, "validation failed: {:?}", report.errors);
    db.stage_migration(&id, None).unwrap();
    db.activate_migration(&id).unwrap();
    id
}

/// The §27 demonstration, exactly: rev1 insert 1050; migration to rev2
/// price Money<USD>; validate+activate; rev1 reads 1050, rev2 reads
/// 10.50 USD; rev2 writes 12.75 -> rev1 reads 1275; rev1 writes 999 ->
/// rev2 reads 9.99; retire blocked while rev1 session active, succeeds
/// after disconnect.
#[test]
fn section27_price_cents_to_money_both_revisions_serving() {
    let (dir, db) = section27_db("s27");
    let id = db.create_migration(SECTION27_MANIFEST).unwrap();
    assert_eq!(db.migration(&id).unwrap().state, MigrationState::Draft);

    let report = db.validate_migration(&id).unwrap();
    assert!(report.ok, "errors: {:?}", report.errors);
    assert_eq!(
        report.operations[0].classification,
        Some(vazi_sql::transform::Classification::Lossless)
    );
    let plan = db.plan_migration(&id).unwrap();
    assert!(plan.rollback_feasible, "{}", plan.rollback_note);

    let staged = db.stage_migration(&id, None).unwrap();
    assert_eq!(staged.state, MigrationState::Staged);
    assert_eq!(staged.to_revision, Some(RevisionId(2)));
    assert!(staged.backfilled);
    assert_eq!(staged.progress.rows_done, 1);
    // Staged draft does not serve new sessions yet.
    let err = db
        .connect(ConnectOptions::new("early", "1").revision(RevisionId(2)))
        .err()
        .expect("draft revision must reject sessions");
    assert_eq!(err.code, ErrorCode::SchemaConflict);

    let serving = db.activate_migration(&id).unwrap();
    assert_eq!(serving.state, MigrationState::Serving);
    assert_eq!(
        db.schema_revision(RevisionId(1)).unwrap().status,
        vazi_sql::schema::RevisionStatus::Serving
    );
    assert_eq!(
        db.schema_revision(RevisionId(2)).unwrap().status,
        vazi_sql::schema::RevisionStatus::Active
    );
    assert_eq!(db.canonical_revision(), Some(RevisionId(2)));
    // Transform definition persisted in the catalog (Phase-5 gap closed).
    let transforms = db.transforms();
    assert_eq!(transforms.len(), 1);
    assert_eq!(transforms[0].sources[0].name, "price_cents");
    assert_eq!(transforms[0].targets[0].name, "price");
    assert_eq!(
        transforms[0].sources[0].field_id,
        transforms[0].targets[0].field_id
    );
    assert_eq!(
        transforms[0].sources[0].canonical_id,
        transforms[0].targets[0].canonical_id
    );

    let mut rev1 = connect(&db, 1, "old-app");
    let mut rev2 = connect(&db, 2, "new-app");
    assert_eq!(rev1.schema_revision(), Some(RevisionId(1)));
    assert_eq!(db.sessions_for_revision(RevisionId(1)).len(), 1);
    assert_eq!(db.sessions_for_revision(RevisionId(2)).len(), 1);

    // rev1 reads 1050, rev2 reads 10.50 USD.
    assert_eq!(
        scalar(&mut rev1, "SELECT price_cents FROM products"),
        Value::Int64(1050)
    );
    assert_eq!(
        scalar(&mut rev2, "SELECT price FROM products"),
        Value::Money(Money::new(1050, "USD").unwrap())
    );
    // Each revision sees only its own names/types.
    assert!(rev1.execute("SELECT price FROM products", &[]).is_err());
    assert!(rev2
        .execute("SELECT price_cents FROM products", &[])
        .is_err());
    // WHERE resolves in the pinned representation too.
    assert_eq!(
        scalar(
            &mut rev1,
            "SELECT price_cents FROM products WHERE price_cents > 1000"
        ),
        Value::Int64(1050)
    );
    assert_eq!(
        scalar(&mut rev2, "SELECT price FROM products WHERE price > 10"),
        Value::Money(Money::new(1050, "USD").unwrap())
    );

    // rev2 writes 12.75 -> rev1 reads 1275.
    rev2.execute("UPDATE products SET price = 12.75", &[])
        .unwrap();
    assert_eq!(
        scalar(&mut rev1, "SELECT price_cents FROM products"),
        Value::Int64(1275)
    );
    // rev1 writes 999 -> rev2 reads 9.99.
    rev1.execute("UPDATE products SET price_cents = 999", &[])
        .unwrap();
    assert_eq!(
        scalar(&mut rev2, "SELECT price FROM products"),
        Value::Money(Money::new(999, "USD").unwrap())
    );
    // Cross-version inserts are consistent both ways.
    rev1.execute(
        "INSERT INTO products VALUES ('22222222-2222-4222-8222-222222222222', 250)",
        &[],
    )
    .unwrap();
    rev2.execute(
        "INSERT INTO products VALUES ('33333333-3333-4333-8333-333333333333', 3.25)",
        &[],
    )
    .unwrap();
    let old_rows = rev1
        .execute("SELECT price_cents FROM products ORDER BY price_cents", &[])
        .unwrap();
    assert_eq!(
        old_rows.rows,
        vec![
            vec![Value::Int64(250)],
            vec![Value::Int64(325)],
            vec![Value::Int64(999)]
        ]
    );
    let new_rows = rev2
        .execute("SELECT price FROM products ORDER BY price", &[])
        .unwrap();
    assert_eq!(
        new_rows.rows,
        vec![
            vec![Value::Money(Money::new(250, "USD").unwrap())],
            vec![Value::Money(Money::new(325, "USD").unwrap())],
            vec![Value::Money(Money::new(999, "USD").unwrap())]
        ]
    );

    // Drain: no new rev1 sessions; existing one keeps working.
    let remaining = db.drain_migration(&id).unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].client_name, "old-app");
    let err = db
        .connect(ConnectOptions::new("late-old", "1").revision(RevisionId(1)))
        .err()
        .expect("draining revision takes no new sessions");
    assert_eq!(err.code, ErrorCode::RevisionRetired);
    assert_eq!(
        scalar(
            &mut rev1,
            "SELECT price_cents FROM products WHERE price_cents = 999"
        ),
        Value::Int64(999)
    );

    // Retire blocked while the rev1 session lease is active...
    let err = db.retire_migration(&id).unwrap_err();
    assert_eq!(err.code, ErrorCode::SessionLease);
    assert!(err.message.contains("old-app"), "{}", err.message);
    assert_eq!(db.migration(&id).unwrap().state, MigrationState::Draining);

    // ...and succeeds after disconnect.
    rev1.disconnect();
    let retired = db.retire_migration(&id).unwrap();
    assert_eq!(retired.state, MigrationState::Retired);
    assert_eq!(
        db.schema_revision(RevisionId(1)).unwrap().status,
        vazi_sql::schema::RevisionStatus::Retired
    );
    // Retired revision rejects new sessions (default policy)...
    let err = db
        .connect(ConnectOptions::new("zombie", "1").revision(RevisionId(1)))
        .err()
        .expect("retired revision must reject new sessions");
    assert_eq!(err.code, ErrorCode::RevisionRetired);
    // ...unless policy explicitly allows it, and then it still reads
    // correctly through the inverse projection.
    let mut zombie = db
        .connect({
            let mut options = ConnectOptions::new("zombie", "1").revision(RevisionId(1));
            options.allow_retired = true;
            options
        })
        .unwrap();
    assert_eq!(
        scalar(
            &mut zombie,
            "SELECT price_cents FROM products WHERE price_cents = 999"
        ),
        Value::Int64(999)
    );
    zombie.disconnect();
    rev2.disconnect();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn rename_add_drop_expose_across_revisions() {
    let dir = temp_dir("rename-add-drop");
    let db = VaziDb::open(&dir).unwrap();
    {
        let mut s = db.session();
        s.execute(
            "CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT, legacy TEXT)",
            &[],
        )
        .unwrap();
        s.execute("INSERT INTO users VALUES (1, 'Ibrahim', 'L-1')", &[])
            .unwrap();
        s.disconnect();
    }
    let id = run_migration(
        &db,
        r#"
id: users-v2
from_revision: 1
operations:
  - type: rename
    table: users
    field: name
    new_name: title
  - type: add
    table: users
    field: sku
    field_type: TEXT
    default: unknown
    nullable: false
  - type: drop
    table: users
    field: legacy
"#,
    );
    let mut old = connect(&db, 1, "old");
    let mut new = connect(&db, 2, "new");
    // Rename: same field, old name vs new name.
    assert_eq!(
        scalar(&mut old, "SELECT name FROM users WHERE id = 1"),
        Value::Text("Ibrahim".into())
    );
    assert_eq!(
        scalar(&mut new, "SELECT title FROM users WHERE id = 1"),
        Value::Text("Ibrahim".into())
    );
    // Added column: default for rows written before / by old clients.
    assert_eq!(
        scalar(&mut new, "SELECT sku FROM users WHERE id = 1"),
        Value::Text("unknown".into())
    );
    old.execute("INSERT INTO users VALUES (2, 'Sara', 'L-2')", &[])
        .unwrap();
    assert_eq!(
        scalar(&mut new, "SELECT sku FROM users WHERE id = 2"),
        Value::Text("unknown".into())
    );
    assert_eq!(
        scalar(&mut new, "SELECT title FROM users WHERE id = 2"),
        Value::Text("Sara".into())
    );
    // Dropped column: hidden from new, readable by old (retained).
    assert!(new.execute("SELECT legacy FROM users", &[]).is_err());
    assert_eq!(
        scalar(&mut old, "SELECT legacy FROM users WHERE id = 2"),
        Value::Text("L-2".into())
    );
    // New insert: old reads name; legacy has no value (null).
    new.execute(
        "INSERT INTO users (id, title, sku) VALUES (3, 'Omar', 'S-3')",
        &[],
    )
    .unwrap();
    assert_eq!(
        scalar(&mut old, "SELECT name FROM users WHERE id = 3"),
        Value::Text("Omar".into())
    );
    assert_eq!(
        scalar(&mut old, "SELECT legacy FROM users WHERE id = 3"),
        Value::Null
    );
    // Old writes through the renamed field; new sees it.
    old.execute("UPDATE users SET name = 'Ibrahim M' WHERE id = 1", &[])
        .unwrap();
    assert_eq!(
        scalar(&mut new, "SELECT title FROM users WHERE id = 1"),
        Value::Text("Ibrahim M".into())
    );
    old.disconnect();
    new.disconnect();
    db.retire_migration(&id).unwrap();

    // expose_field brings the retained dropped column back in rev3.
    let id2 = run_migration(
        &db,
        r#"
id: users-v3
from_revision: 2
operations:
  - type: expose_field
    table: users
    field: legacy
    new_name: legacy_code
"#,
    );
    let mut rev3 = connect(&db, 3, "newer");
    assert_eq!(
        scalar(&mut rev3, "SELECT legacy_code FROM users WHERE id = 1"),
        Value::Text("L-1".into())
    );
    rev3.disconnect();
    db.retire_migration(&id2).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

const CONCAT_MANIFEST: &str = r#"
id: users-full-name
description: first_name + last_name -> full_name (lossy)
from_revision: 1
operations:
  - type: add
    table: users
    field: full_name
    field_type: TEXT
    lossy_policy: old-readonly
    transformation:
      forward: "concat(first_name, ' ', last_name)"
      inverse:
        first_name: "split_first(full_name, ' ')"
        last_name: "split_rest(full_name, ' ')"
  - type: drop
    table: users
    field: first_name
  - type: drop
    table: users
    field: last_name
rollback:
  policy: verified_inverse_only
"#;

#[test]
fn lossy_name_concat_old_readonly_policy_and_blocked_rollback() {
    let dir = temp_dir("concat");
    let db = VaziDb::open(&dir).unwrap();
    {
        let mut s = db.session();
        s.execute(
            "CREATE TABLE users (id BIGINT PRIMARY KEY, first_name TEXT, last_name TEXT, age INT)",
            &[],
        )
        .unwrap();
        s.execute(
            "INSERT INTO users VALUES (1, 'Mary Jane', 'Watson', 30)",
            &[],
        )
        .unwrap();
        s.disconnect();
    }
    let id = db.create_migration(CONCAT_MANIFEST).unwrap();
    let report = db.validate_migration(&id).unwrap();
    assert!(report.ok, "errors: {:?}", report.errors);
    assert_eq!(
        report.operations[0].classification,
        Some(vazi_sql::transform::Classification::Lossy),
        "concat must classify lossy: {:?}",
        report.operations[0]
    );
    assert!(
        report
            .warnings
            .iter()
            .any(|w| w.contains("rollback will be BLOCKED")),
        "warnings: {:?}",
        report.warnings
    );
    db.stage_migration(&id, None).unwrap();
    db.activate_migration(&id).unwrap();

    let mut old = connect(&db, 1, "old");
    let mut new = connect(&db, 2, "new");
    assert_eq!(
        scalar(&mut new, "SELECT full_name FROM users WHERE id = 1"),
        Value::Text("Mary Jane Watson".into())
    );
    // The loss is visible to old readers: split is not the original pair.
    assert_eq!(
        scalar(&mut old, "SELECT first_name FROM users WHERE id = 1"),
        Value::Text("Mary".into())
    );
    assert_eq!(
        scalar(&mut old, "SELECT last_name FROM users WHERE id = 1"),
        Value::Text("Jane Watson".into())
    );

    // Policy old-readonly: old writes to the affected property rejected...
    let err = old
        .execute("UPDATE users SET first_name = 'Mary' WHERE id = 1", &[])
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::CompatibilityViolation);
    assert!(err.message.contains("old-readonly"), "{}", err.message);
    // ...but unrelated columns stay writable by old clients.
    old.execute("UPDATE users SET age = 31 WHERE id = 1", &[])
        .unwrap();
    assert_eq!(
        scalar(&mut new, "SELECT age FROM users WHERE id = 1"),
        Value::Int32(31)
    );

    // New writes project back through the (lossy) inverse for old readers.
    new.execute(
        "UPDATE users SET full_name = 'Ibrahim Mohamed' WHERE id = 1",
        &[],
    )
    .unwrap();
    assert_eq!(
        scalar(&mut old, "SELECT first_name FROM users WHERE id = 1"),
        Value::Text("Ibrahim".into())
    );
    assert_eq!(
        scalar(&mut old, "SELECT last_name FROM users WHERE id = 1"),
        Value::Text("Mohamed".into())
    );

    // Rollback of a lossy transform: BLOCKED with reason, data unchanged.
    new.disconnect();
    old.disconnect();
    let err = db.rollback_migration(&id).unwrap_err();
    assert_eq!(err.code, ErrorCode::CompatibilityViolation);
    assert!(err.message.contains("BLOCKED"), "{}", err.message);
    let migration = db.migration(&id).unwrap();
    assert_eq!(migration.state, MigrationState::Blocked);
    assert!(migration.blocked_reason.is_some());
    let mut check = connect(&db, 2, "check");
    assert_eq!(
        scalar(&mut check, "SELECT full_name FROM users WHERE id = 1"),
        Value::Text("Ibrahim Mohamed".into())
    );
    check.disconnect();
    // Retire still works from BLOCKED once old leases are gone.
    db.retire_migration(&id).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn lossy_with_block_policy_fails_validation() {
    let dir = temp_dir("concat-block");
    let db = VaziDb::open(&dir).unwrap();
    {
        let mut s = db.session();
        s.execute(
            "CREATE TABLE users (id BIGINT PRIMARY KEY, first_name TEXT, last_name TEXT)",
            &[],
        )
        .unwrap();
        s.disconnect();
    }
    let manifest = CONCAT_MANIFEST.replace("old-readonly", "block");
    let id = db.create_migration(&manifest).unwrap();
    let report = db.validate_migration(&id).unwrap();
    assert!(!report.ok);
    assert!(
        report.errors.iter().any(|e| e.contains("Block")),
        "errors: {:?}",
        report.errors
    );
    assert_eq!(db.migration(&id).unwrap().state, MigrationState::Failed);
    // Invalid transitions are rejected with the allowed set.
    let err = db.stage_migration(&id, None).unwrap_err();
    assert_eq!(err.code, ErrorCode::MigrationState);
    let err = db.activate_migration(&id).unwrap_err();
    assert_eq!(err.code, ErrorCode::MigrationState);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn rollback_verified_inverse_restores_old_revision() {
    let (dir, db) = section27_db("rollback");
    let id = run_migration(&db, SECTION27_MANIFEST);
    let mut new = connect(&db, 2, "new-app");
    new.execute("UPDATE products SET price = 20.00", &[])
        .unwrap();
    // Active new-revision lease blocks rollback -> BLOCKED.
    let err = db.rollback_migration(&id).unwrap_err();
    assert!(err.message.contains("BLOCKED"), "{}", err.message);
    assert_eq!(db.migration(&id).unwrap().state, MigrationState::Blocked);
    new.disconnect();
    // Retry from BLOCKED succeeds: inverse backfill, old head restored.
    let rolled = db.rollback_migration(&id).unwrap();
    assert_eq!(rolled.state, MigrationState::RolledBack);
    assert_eq!(db.active_schema_revision().unwrap().id, RevisionId(1));
    assert_eq!(
        db.schema_revision(RevisionId(2)).unwrap().status,
        vazi_sql::schema::RevisionStatus::Retired
    );
    assert!(db.transforms().iter().all(|t| !t.active));
    let mut old = connect(&db, 1, "old-app");
    assert_eq!(
        scalar(&mut old, "SELECT price_cents FROM products"),
        Value::Int64(2000)
    );
    old.disconnect();
    // Rolled-back revision rejects new sessions.
    assert!(db
        .connect(ConnectOptions::new("x", "1").revision(RevisionId(2)))
        .is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn connect_contract_leases_and_expiry() {
    let (dir, db) = section27_db("connect");
    // Wrong database / protocol / client identity / unknown revision.
    let err = db
        .connect(ConnectOptions::new("app", "1").database("nope"))
        .err()
        .unwrap();
    assert!(err.message.contains("does not exist"), "{}", err.message);
    let mut bad_protocol = ConnectOptions::new("app", "1");
    bad_protocol.protocol_version = 99;
    let err = db.connect(bad_protocol).err().unwrap();
    assert_eq!(err.code, ErrorCode::UnsupportedVersion);
    assert!(db.connect(ConnectOptions::new("", "1")).is_err());
    assert!(db
        .connect(ConnectOptions::new("app", "1").revision(RevisionId(42)))
        .is_err());

    // Lease registry + heartbeat renews, expiry sweeps and forces reconnect.
    // TTL/sleeps scaled up from 250/120ms: on a loaded CI runner a
    // scheduling stall between heartbeat and the alive-check could
    // exceed a 250ms lease and flake this test.
    let mut options = ConnectOptions::new("short-lived", "1").revision(RevisionId(1));
    options.lease_ttl_millis = Some(2000);
    let mut session = db.connect(options).unwrap();
    assert_eq!(db.list_sessions().len(), 1);
    assert_eq!(db.list_sessions()[0].client_name, "short-lived");
    std::thread::sleep(std::time::Duration::from_millis(1200));
    session.heartbeat().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1200));
    // Still alive thanks to the heartbeat.
    assert_eq!(
        scalar(&mut session, "SELECT price_cents FROM products"),
        Value::Int64(1050)
    );
    std::thread::sleep(std::time::Duration::from_millis(2500));
    assert_eq!(db.sweep_expired_leases(), 1);
    assert!(db.list_sessions().is_empty());
    let err = session
        .execute("SELECT price_cents FROM products", &[])
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::SessionLease);
    assert!(session.heartbeat().is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn concurrent_old_new_write_conflict_no_silent_overwrite() {
    let (dir, db) = section27_db("conflict");
    run_migration(&db, SECTION27_MANIFEST);
    let mut old = connect(&db, 1, "old-app");
    let mut new = connect(&db, 2, "new-app");
    old.execute("BEGIN", &[]).unwrap();
    old.execute("UPDATE products SET price_cents = 2000", &[])
        .unwrap();
    new.execute("BEGIN", &[]).unwrap();
    // Same canonical property through the other representation: conflict,
    // clear error, no silent overwrite.
    let err = new
        .execute("UPDATE products SET price = 30.00", &[])
        .unwrap_err();
    assert!(
        matches!(
            err.code,
            ErrorCode::LockConflict | ErrorCode::SerializationFailure
        ),
        "code: {:?} message: {}",
        err.code,
        err.message
    );
    assert!(err.message.contains("write conflict"), "{}", err.message);
    new.execute("ROLLBACK", &[]).unwrap();
    old.execute("COMMIT", &[]).unwrap();
    assert_eq!(
        scalar(&mut new, "SELECT price FROM products"),
        Value::Money(Money::new(2000, "USD").unwrap()),
        "first committer wins; the conflicting write never landed"
    );
    old.disconnect();
    new.disconnect();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn stage_without_backfill_lazy_projection_then_backfill_before_retire() {
    let (dir, db) = section27_db("lazy");
    let id = db.create_migration(SECTION27_MANIFEST).unwrap();
    db.validate_migration(&id).unwrap();
    let staged = db.stage_migration(&id, Some(false)).unwrap();
    assert!(!staged.backfilled);
    db.activate_migration(&id).unwrap();
    // Canonical form is still rev1; projection is lazy both ways.
    assert_eq!(db.canonical_revision(), Some(RevisionId(1)));
    let mut old = connect(&db, 1, "old");
    let mut new = connect(&db, 2, "new");
    assert_eq!(
        scalar(&mut new, "SELECT price FROM products"),
        Value::Money(Money::new(1050, "USD").unwrap())
    );
    new.execute("UPDATE products SET price = 12.75", &[])
        .unwrap();
    assert_eq!(
        scalar(&mut old, "SELECT price_cents FROM products"),
        Value::Int64(1275)
    );
    old.execute("UPDATE products SET price_cents = 999", &[])
        .unwrap();
    assert_eq!(
        scalar(&mut new, "SELECT price FROM products"),
        Value::Money(Money::new(999, "USD").unwrap())
    );
    // Retire requires materialisation first.
    old.disconnect();
    let err = db.retire_migration(&id).unwrap_err();
    assert!(err.message.contains("backfill"), "{}", err.message);
    let progress = db.backfill_migration(&id).unwrap();
    assert_eq!(progress.rows_done, 1);
    assert_eq!(db.canonical_revision(), Some(RevisionId(2)));
    db.retire_migration(&id).unwrap();
    assert_eq!(
        scalar(&mut new, "SELECT price FROM products"),
        Value::Money(Money::new(999, "USD").unwrap())
    );
    new.disconnect();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn migration_state_transforms_and_config_persist_across_reopen() {
    let (dir, db) = section27_db("persist");
    let id = run_migration(&db, SECTION27_MANIFEST);
    let mut config = db.compat_config();
    config.allow_retired_sessions = true;
    config.lease_ttl_millis = 123_456;
    db.set_compat_config(config).unwrap();
    drop(db);

    let db = VaziDb::open(&dir).unwrap();
    let migration = db.migration(&id).unwrap();
    assert_eq!(migration.state, MigrationState::Serving);
    assert!(migration.backfilled);
    assert_eq!(migration.to_revision, Some(RevisionId(2)));
    assert!(!migration.history.is_empty());
    assert_eq!(db.transforms().len(), 1);
    assert_eq!(db.canonical_revision(), Some(RevisionId(2)));
    assert!(db.compat_config().allow_retired_sessions);
    assert_eq!(db.compat_config().lease_ttl_millis, 123_456);
    // Both revisions still serve after reopen; leases start empty.
    assert!(db.list_sessions().is_empty());
    let mut old = connect(&db, 1, "old-after-reopen");
    let mut new = connect(&db, 2, "new-after-reopen");
    assert_eq!(
        scalar(&mut old, "SELECT price_cents FROM products"),
        Value::Int64(1050)
    );
    new.execute("UPDATE products SET price = 1.01", &[])
        .unwrap();
    assert_eq!(
        scalar(&mut old, "SELECT price_cents FROM products"),
        Value::Int64(101)
    );
    let err = db.retire_migration(&id).unwrap_err();
    assert_eq!(err.code, ErrorCode::SessionLease);
    old.disconnect();
    new.disconnect();
    db.retire_migration(&id).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn compatibility_rules_and_json_manifest() {
    let dir = temp_dir("compat-rules");
    let db = VaziDb::open(&dir).unwrap();
    {
        let mut s = db.session();
        s.execute(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT)",
            &[],
        )
        .unwrap();
        s.execute("INSERT INTO items VALUES (1, 'a')", &[]).unwrap();
        s.disconnect();
    }
    // JSON manifest; old clients become read-only for the table.
    let id = run_migration(
        &db,
        r#"{
          "id": "items-v2",
          "from_revision": 1,
          "operations": [
            {"type": "rename", "table": "items", "field": "label", "new_name": "title"}
          ],
          "compatibility": {"old_reads": true, "old_writes": false,
                            "new_reads": true, "new_writes": true}
        }"#,
    );
    let mut old = connect(&db, 1, "old");
    let mut new = connect(&db, 2, "new");
    assert_eq!(
        scalar(&mut old, "SELECT label FROM items WHERE id = 1"),
        Value::Text("a".into())
    );
    let err = old
        .execute("UPDATE items SET label = 'b' WHERE id = 1", &[])
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::CompatibilityViolation);
    assert!(err.message.contains("old_writes=false"), "{}", err.message);
    new.execute("UPDATE items SET title = 'b' WHERE id = 1", &[])
        .unwrap();
    assert_eq!(
        scalar(&mut old, "SELECT label FROM items WHERE id = 1"),
        Value::Text("b".into())
    );
    old.disconnect();
    new.disconnect();
    db.retire_migration(&id).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn ddl_frozen_during_serving_and_old_session_cannot_ddl() {
    let (dir, db) = section27_db("ddl-freeze");
    run_migration(&db, SECTION27_MANIFEST);
    let mut new = connect(&db, 2, "new");
    let err = new
        .execute("ALTER TABLE products ADD COLUMN sku TEXT", &[])
        .unwrap_err();
    assert!(err.message.contains("DDL is frozen"), "{}", err.message);
    new.disconnect();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn chained_migrations_project_through_each_step() {
    let (dir, db) = section27_db("chained");
    let first = run_migration(&db, SECTION27_MANIFEST);
    db.retire_migration(&first).unwrap();
    // rev2 price Money<USD> -> rev3 price_amount DECIMAL(12,2)
    let second = run_migration(
        &db,
        r#"
id: price-to-decimal
from_revision: 2
to_revision: 3
operations:
  - type: type_change
    table: products
    field: price
    new_name: price_amount
    new_type: DECIMAL(12,2)
    transformation:
      forward: "money_amount(price)"
      inverse: "to_money(price_amount, 'USD')"
"#,
    );
    let mut rev2 = connect(&db, 2, "rev2-app");
    let mut rev3 = connect(&db, 3, "rev3-app");
    assert_eq!(
        scalar(&mut rev2, "SELECT price FROM products"),
        Value::Money(Money::new(1050, "USD").unwrap())
    );
    assert_eq!(
        scalar(&mut rev3, "SELECT price_amount FROM products"),
        Value::Decimal(vazi_types::Decimal::parse("10.50").unwrap())
    );
    rev3.execute("UPDATE products SET price_amount = 7.25", &[])
        .unwrap();
    assert_eq!(
        scalar(&mut rev2, "SELECT price FROM products"),
        Value::Money(Money::new(725, "USD").unwrap())
    );
    // Even a retired rev1 client (policy override) projects through both
    // steps: decimal -> money -> cents.
    let mut rev1 = db
        .connect({
            let mut options = ConnectOptions::new("rev1-zombie", "1").revision(RevisionId(1));
            options.allow_retired = true;
            options
        })
        .unwrap();
    assert_eq!(
        scalar(&mut rev1, "SELECT price_cents FROM products"),
        Value::Int64(725)
    );
    rev1.execute("UPDATE products SET price_cents = 100", &[])
        .unwrap();
    assert_eq!(
        scalar(&mut rev3, "SELECT price_amount FROM products"),
        Value::Decimal(vazi_types::Decimal::parse("1.00").unwrap())
    );
    rev1.disconnect();
    rev2.disconnect();
    rev3.disconnect();
    db.retire_migration(&second).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn retain_original_and_explicit_handling_policies() {
    // Retain-original: old slots kept; old readers keep seeing them after
    // a new-revision write, old writes recompute the derived field.
    let dir = temp_dir("retain");
    let db = VaziDb::open(&dir).unwrap();
    {
        let mut s = db.session();
        s.execute(
            "CREATE TABLE users (id BIGINT PRIMARY KEY, first_name TEXT, last_name TEXT)",
            &[],
        )
        .unwrap();
        s.execute("INSERT INTO users VALUES (1, 'Mary Jane', 'Watson')", &[])
            .unwrap();
        s.disconnect();
    }
    let manifest = CONCAT_MANIFEST.replace("old-readonly", "retain_original");
    let id = run_migration(&db, &manifest);
    let mut old = connect(&db, 1, "old");
    let mut new = connect(&db, 2, "new");
    new.execute(
        "UPDATE users SET full_name = 'Someone Else' WHERE id = 1",
        &[],
    )
    .unwrap();
    // Retained original still visible to old readers (documented divergence).
    assert_eq!(
        scalar(&mut old, "SELECT first_name FROM users WHERE id = 1"),
        Value::Text("Mary Jane".into())
    );
    assert_eq!(
        scalar(&mut old, "SELECT last_name FROM users WHERE id = 1"),
        Value::Text("Watson".into())
    );
    // Old writes are allowed and recompute the derived field.
    old.execute("UPDATE users SET last_name = 'Parker' WHERE id = 1", &[])
        .unwrap();
    assert_eq!(
        scalar(&mut new, "SELECT full_name FROM users WHERE id = 1"),
        Value::Text("Mary Jane Parker".into())
    );
    old.disconnect();
    new.disconnect();
    db.retire_migration(&id).unwrap();
    let _ = std::fs::remove_dir_all(&dir);

    // Explicit handling requires a note; with one, both sides may write.
    let dir = temp_dir("explicit");
    let db = VaziDb::open(&dir).unwrap();
    {
        let mut s = db.session();
        s.execute(
            "CREATE TABLE users (id BIGINT PRIMARY KEY, first_name TEXT, last_name TEXT)",
            &[],
        )
        .unwrap();
        s.execute("INSERT INTO users VALUES (1, 'Mary Jane', 'Watson')", &[])
            .unwrap();
        s.disconnect();
    }
    let no_note = CONCAT_MANIFEST.replace("old-readonly", "explicit_handling");
    let bad_id = db.create_migration(&no_note).unwrap();
    let report = db.validate_migration(&bad_id).unwrap();
    assert!(!report.ok, "explicit_handling without note must fail");
    assert!(report.errors.iter().any(|e| e.contains("lossy_note")));
    let with_note = no_note.replace(
        "lossy_policy: explicit_handling",
        "lossy_policy: explicit_handling\n    lossy_note: split on first space; multi-word first names move to last_name",
    );
    // Different id so it can coexist with the failed attempt.
    let with_note = with_note.replace("users-full-name", "users-full-name-2");
    let id = run_migration(&db, &with_note);
    let mut old = connect(&db, 1, "old");
    old.execute("UPDATE users SET first_name = 'Mary' WHERE id = 1", &[])
        .unwrap();
    let mut new = connect(&db, 2, "new");
    assert_eq!(
        scalar(&mut new, "SELECT full_name FROM users WHERE id = 1"),
        Value::Text("Mary Jane Watson".into()),
        "old write recomputes concat from retained slots"
    );
    old.disconnect();
    new.disconnect();
    db.retire_migration(&id).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
