//! Phase D: original schema-version-aware features, end to end.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use vazi_core::RevisionId;
use vazi_sql::compat::ConnectOptions;
use vazi_sql::{
    branch_info, discard_branch, promote_branch, CompatVerdict, ContractKind, DataContract, Lang,
    ReplayOutcome, TtlPolicy, VaziDb,
};
use vazi_types::{GeoPoint, Money, Value};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("vazi-phase-d-{}-{tag}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

const MANIFEST: &str = r#"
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

/// rev1 products(price_cents), migration staged (rev2 draft) but not active.
fn staged_db(tag: &str) -> (PathBuf, Arc<VaziDb>) {
    let dir = temp_dir(tag);
    let db = VaziDb::open(&dir).unwrap();
    {
        let mut s = db.session();
        s.execute(
            "CREATE TABLE products (id BIGINT PRIMARY KEY, price_cents BIGINT)",
            &[],
        )
        .unwrap();
        s.execute("INSERT INTO products VALUES (1, 1050)", &[])
            .unwrap();
        s.execute("INSERT INTO products VALUES (2, 250)", &[])
            .unwrap();
        s.disconnect();
    }
    let id = db.create_migration(MANIFEST).unwrap();
    assert!(db.validate_migration(&id).unwrap().ok);
    db.stage_migration(&id, None).unwrap();
    (dir, db)
}

fn activated_db(tag: &str) -> (PathBuf, Arc<VaziDb>) {
    let (dir, db) = staged_db(tag);
    db.activate_migration("products-price-money").unwrap();
    (dir, db)
}

#[test]
fn compat_check_and_semantic_diff_en_ar() {
    let (dir, db) = staged_db("compat");
    // A live old client is in the blast radius.
    let mut old = db
        .connect(ConnectOptions::new("old-app", "1.0").revision(RevisionId(1)))
        .unwrap();
    let report = db.compat_check(RevisionId(2)).unwrap();
    assert_eq!(
        report.verdict,
        CompatVerdict::Safe,
        "{}",
        report.render(Lang::En)
    );
    assert_eq!(report.compared_revisions, vec![RevisionId(1)]);
    assert_eq!(report.affected_clients.len(), 1);
    assert_eq!(report.affected_clients[0].client_name, "old-app");
    assert!(report
        .findings
        .iter()
        .any(|f| f.code == "type-change-covered"));
    let en = report.render(Lang::En);
    assert!(en.contains("Verdict: SAFE"), "{en}");
    let ar = report.render(Lang::Ar);
    assert!(ar.contains("الحكم: آمن"), "{ar}");

    let diff_en = db
        .explain_schema_diff(RevisionId(1), RevisionId(2), Lang::En)
        .unwrap();
    assert!(
        diff_en
            .iter()
            .any(|l| l.contains("renamed") || l.contains("changes type")),
        "{diff_en:?}"
    );
    let diff_ar = db
        .explain_schema_diff(RevisionId(1), RevisionId(2), Lang::Ar)
        .unwrap();
    assert!(
        diff_ar
            .iter()
            .any(|l| l.contains("يتغير نوع") || l.contains("يُعاد تسمية")),
        "{diff_ar:?}"
    );
    old.disconnect();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn compat_check_migration_draft_breaking() {
    let dir = temp_dir("compat-draft");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, secret TEXT)", &[])
        .unwrap();
    s.disconnect();
    let manifest = r#"
id: drop-secret
description: drop secret without retaining
from_revision: 1
operations:
  - type: drop
    table: t
    field: secret
    retain_data: false
"#;
    let id = db.create_migration(manifest).unwrap();
    let report = db.compat_check_migration(&id).unwrap();
    assert_eq!(
        report.verdict,
        CompatVerdict::Breaking,
        "{}",
        report.render(Lang::En)
    );
    assert!(report
        .findings
        .iter()
        .any(|f| f.code == "drop-without-retain"));
    assert!(report.render(Lang::Ar).contains("كاسر"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn schema_time_travel_sql_api_and_timestamp() {
    let (dir, db) = activated_db("timetravel");
    let mut s = db.session(); // pinned rev2
                              // Current shape.
    let now = s
        .execute("SELECT price FROM products WHERE id = 1", &[])
        .unwrap();
    assert_eq!(
        now.rows[0][0],
        Value::Money(Money::new(1050, "USD").unwrap())
    );
    // AS OF REVISION 1: old name/type over current data.
    let past = s
        .execute(
            "SELECT price_cents FROM products AS OF REVISION 1 WHERE id = 1",
            &[],
        )
        .unwrap();
    assert_eq!(past.rows[0][0], Value::Int64(1050));
    // Pin restored after time travel.
    assert_eq!(s.schema_revision(), Some(RevisionId(2)));
    s.disconnect();

    let via_api = db
        .query_as_of_revision(
            "SELECT price_cents FROM products ORDER BY id",
            &[],
            RevisionId(1),
        )
        .unwrap();
    assert_eq!(via_api.rows.len(), 2);
    // Timestamp resolution: far future -> newest revision; epoch -> error.
    let rev = db.revision_at_timestamp(i64::MAX / 2).unwrap();
    assert_eq!(rev, RevisionId(2));
    assert!(db.revision_at_timestamp(0).is_err());
    let via_ts = db
        .query_as_of_timestamp("SELECT price FROM products WHERE id = 2", &[], i64::MAX / 2)
        .unwrap();
    assert_eq!(
        via_ts.rows[0][0],
        Value::Money(Money::new(250, "USD").unwrap())
    );
    // Unknown revision is a clear error, not a silent head query.
    assert!(db
        .query_as_of_revision("SELECT price FROM products", &[], RevisionId(99))
        .is_err());
    // Read-only enforcement.
    let mut s = db.session();
    assert!(s
        .execute_as_of_revision("DELETE FROM products", &[], RevisionId(1))
        .is_err());
    s.disconnect();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn workload_capture_and_replay_against_draft() {
    let (dir, db) = staged_db("replay");
    db.start_workload_capture();
    {
        let mut s = db.session();
        s.execute("SELECT price_cents FROM products ORDER BY id", &[])
            .unwrap();
        s.execute("SELECT id FROM products ORDER BY id", &[])
            .unwrap();
        s.disconnect();
    }
    let captured = db.stop_workload_capture();
    assert_eq!(captured.len(), 2, "{captured:?}");

    let mut workload = captured.clone();
    workload.push("DELETE FROM products WHERE id = 1".into());
    workload.push("SELECT nope FROM products".into());
    let report = db.replay_workload(&workload, RevisionId(2)).unwrap();
    assert_eq!(report.broken(), 1, "{}", report.render(Lang::En));
    assert!(matches!(
        report.entries[0].outcome,
        ReplayOutcome::Broken { .. }
    ));
    assert!(matches!(
        report.entries[1].outcome,
        ReplayOutcome::Unchanged
    ));
    assert!(matches!(
        report.entries[2].outcome,
        ReplayOutcome::Skipped { .. }
    ));
    assert!(matches!(
        report.entries[3].outcome,
        ReplayOutcome::BaselineError { .. }
    ));
    // Replay never executed the DELETE.
    let mut s = db.session();
    let count = s.execute("SELECT id FROM products", &[]).unwrap();
    assert_eq!(count.rows.len(), 2);
    s.disconnect();
    assert!(report.render(Lang::Ar).contains("انكسر"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn change_feed_translated_both_directions() {
    let (dir, db) = activated_db("changes-as");
    // Write on rev2 (Money), read feed as rev1 (cents) and vice versa.
    let mut rev2 = db
        .connect(ConnectOptions::new("new-app", "2.0").revision(RevisionId(2)))
        .unwrap();
    rev2.execute("INSERT INTO products VALUES (3, 12.75)", &[])
        .unwrap();
    rev2.disconnect();
    let mut rev1 = db
        .connect(ConnectOptions::new("old-app", "1.0").revision(RevisionId(1)))
        .unwrap();
    rev1.execute("INSERT INTO products VALUES (4, 999)", &[])
        .unwrap();
    rev1.disconnect();

    let as_old = db.changes_since_as(0, None, 100, RevisionId(1)).unwrap();
    let insert3 = as_old
        .events
        .iter()
        .find(|e| e.pk == Some(("id".into(), Value::Int64(3))))
        .expect("rev2 insert visible to rev1 subscriber");
    assert_eq!(insert3.revision, Some(1));
    assert!(
        insert3
            .row
            .contains(&("price_cents".into(), Value::Int64(1275))),
        "{insert3:?}"
    );
    let as_new = db.changes_since_as(0, None, 100, RevisionId(2)).unwrap();
    let insert4 = as_new
        .events
        .iter()
        .find(|e| e.pk == Some(("id".into(), Value::Int64(4))))
        .expect("rev1 insert visible to rev2 subscriber");
    assert!(
        insert4.row.contains(&(
            "price".into(),
            Value::Money(Money::new(999, "USD").unwrap())
        )),
        "{insert4:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn branch_fork_isolation_discard_and_promote() {
    let dir = temp_dir("branch-src");
    let branch = temp_dir("branch-copy");
    let db = VaziDb::open(&dir).unwrap();
    {
        let mut s = db.session();
        s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)", &[])
            .unwrap();
        s.execute("INSERT INTO t VALUES (1, 'main')", &[]).unwrap();
        s.disconnect();
    }
    let info = db.fork_branch(&branch).unwrap();
    assert_eq!(branch_info(&branch).unwrap().source, info.source);
    // Discard refuses a primary database.
    assert!(discard_branch(&dir).is_err());
    {
        let branch_db = VaziDb::open(&branch).unwrap();
        let mut s = branch_db.session();
        s.execute("INSERT INTO t VALUES (2, 'branch-only')", &[])
            .unwrap();
        s.execute("ALTER TABLE t ADD COLUMN extra TEXT", &[])
            .unwrap();
        s.disconnect();
    }
    // Source untouched by branch writes/DDL.
    {
        let mut s = db.session();
        let rows = s.execute("SELECT v FROM t ORDER BY id", &[]).unwrap();
        assert_eq!(rows.rows.len(), 1);
        s.disconnect();
    }
    drop(db);
    // Promote over the (closed) source; old target kept as backup.
    let backup = promote_branch(&branch, &dir).unwrap().expect("backup kept");
    assert!(backup.exists());
    let promoted = VaziDb::open(&dir).unwrap();
    let mut s = promoted.session();
    let rows = s.execute("SELECT v FROM t ORDER BY id", &[]).unwrap();
    assert_eq!(rows.rows.len(), 2);
    s.disconnect();
    drop(promoted);
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&backup);
}

#[test]
fn data_quality_contracts_evaluate_and_persist() {
    let dir = temp_dir("contracts");
    {
        let db = VaziDb::open(&dir).unwrap();
        let mut s = db.session();
        s.execute(
            "CREATE TABLE users (id BIGINT PRIMARY KEY, email TEXT, score BIGINT, seen_at BIGINT)",
            &[],
        )
        .unwrap();
        s.execute("INSERT INTO users VALUES (1, 'a@x.io', 10, 1000000)", &[])
            .unwrap();
        s.execute("INSERT INTO users VALUES (2, 'a@x.io', 20, 2000000)", &[])
            .unwrap();
        s.execute("INSERT INTO users VALUES (3, NULL, 500, 3000000)", &[])
            .unwrap();
        s.disconnect();
        let mk = |name: &str, field: Option<&str>, kind: ContractKind| DataContract {
            name: name.into(),
            table: "users".into(),
            field: field.map(|f| f.into()),
            kind,
            report_only: true,
        };
        db.add_contract(mk(
            "email-mostly-present",
            Some("email"),
            ContractKind::NonNullRatio { min_ratio: 0.9 },
        ))
        .unwrap();
        db.add_contract(mk(
            "email-unique",
            Some("email"),
            ContractKind::UniqueRatio { min_ratio: 0.9 },
        ))
        .unwrap();
        db.add_contract(mk(
            "score-range",
            Some("score"),
            ContractKind::Range {
                min: Some(0.0),
                max: Some(100.0),
            },
        ))
        .unwrap();
        db.add_contract(mk(
            "seen-fresh",
            Some("seen_at"),
            ContractKind::Freshness {
                max_age_micros: 60_000_000,
            },
        ))
        .unwrap();
        db.add_contract(mk("enough-users", None, ContractKind::MinRows { min: 2 }))
            .unwrap();
        let results = db.evaluate_contracts().unwrap();
        let by_name = |n: &str| results.iter().find(|r| r.contract.name == n).unwrap();
        assert!(!by_name("email-mostly-present").passed);
        assert!(!by_name("email-unique").passed);
        assert!(!by_name("score-range").passed);
        assert!(!by_name("seen-fresh").passed);
        assert!(by_name("enough-users").passed);
        assert!(by_name("score-range").detail_ar.contains("خارج النطاق"));
    }
    // Persisted in the sidecar across reopen.
    let db = VaziDb::open(&dir).unwrap();
    assert_eq!(db.contracts().len(), 5);
    assert!(db.remove_contract("enough-users").unwrap());
    assert_eq!(db.contracts().len(), 4);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn self_describing_errors_en_ar() {
    let dir = temp_dir("hints");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute(
        "CREATE TABLE users (id BIGINT PRIMARY KEY, full_name TEXT)",
        &[],
    )
    .unwrap();
    s.execute("ALTER TABLE users RENAME COLUMN full_name TO name", &[])
        .unwrap();
    // Renamed column: hint names the new name + identity.
    let err = s.execute("SELECT full_name FROM users", &[]).unwrap_err();
    assert!(
        err.message.contains("column full_name does not exist"),
        "{}",
        err.message
    );
    assert!(err.message.contains("Hint:"), "{}", err.message);
    assert!(err.message.contains("renamed to 'name'"), "{}", err.message);
    assert!(err.message.contains("تلميح:"), "{}", err.message);
    // Typo: did-you-mean.
    let err = s.execute("SELECT nme FROM users", &[]).unwrap_err();
    assert!(
        err.message.contains("did you mean 'name'"),
        "{}",
        err.message
    );
    // Unknown table typo.
    let err = s.execute("SELECT id FROM usres", &[]).unwrap_err();
    assert!(
        err.message.contains("did you mean table 'users'"),
        "{}",
        err.message
    );
    s.disconnect();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn explain_plain_language_sql_and_api() {
    let dir = temp_dir("explain");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute(
        "CREATE TABLE orders (id BIGINT PRIMARY KEY, total BIGINT)",
        &[],
    )
    .unwrap();
    let ar = s
        .execute(
            "EXPLAIN AR SELECT id, total FROM orders WHERE total > 10 ORDER BY total LIMIT 5",
            &[],
        )
        .unwrap();
    let text: Vec<String> = ar
        .rows
        .iter()
        .map(|r| match &r[0] {
            Value::Text(t) => t.clone(),
            other => format!("{other:?}"),
        })
        .collect();
    assert!(text.iter().any(|l| l.contains("اقرأ")), "{text:?}");
    assert!(text.iter().any(|l| l.contains("رتّب")), "{text:?}");
    // Technical plan still present after the plain lines.
    assert!(text.len() > 3, "{text:?}");
    let en = db
        .explain_plain("SELECT id FROM orders WHERE total > 10", Lang::En)
        .unwrap();
    assert!(en[0].contains("Read 'id' from table 'orders'"), "{en:?}");
    s.disconnect();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn fts_ttl_geo_and_materialized_view() {
    let dir = temp_dir("extras");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute(
        "CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT, expires_at BIGINT, home GEO)",
        &[],
    )
    .unwrap();
    // Arabic with diacritics + ة/إ variants; query uses plain spelling.
    s.execute(
        "INSERT INTO docs VALUES (1, 'المَدْرَسَةُ الكبيرة في القاهرة', 100, $1)",
        &[Value::Geo(GeoPoint::new(30.0444, 31.2357).unwrap())],
    )
    .unwrap();
    s.execute(
        "INSERT INTO docs VALUES (2, 'مدرسه صغيرة', 9999999999999999, $1)",
        &[Value::Geo(GeoPoint::new(31.2001, 29.9187).unwrap())], // Alexandria
    )
    .unwrap();
    s.execute(
        "INSERT INTO docs VALUES (3, 'unrelated english text about databases', NULL, $1)",
        &[Value::Geo(GeoPoint::new(30.05, 31.24).unwrap())],
    )
    .unwrap();
    s.disconnect();

    let hits = db.full_text_search("docs", "body", "المدرسه", 10).unwrap();
    assert_eq!(hits.len(), 2, "{hits:?}");
    let hits_en = db
        .full_text_search("docs", "body", "databases", 10)
        .unwrap();
    assert_eq!(hits_en.len(), 1);
    assert_eq!(hits_en[0].pk, Some(Value::Int64(3)));

    // Geo: within 5 km of central Cairo -> docs 1 and 3, nearest first.
    let near = db
        .geo_near("docs", "home", 30.0444, 31.2357, 5.0, 10)
        .unwrap();
    assert_eq!(near.len(), 2, "{near:?}");
    assert_eq!(near[0].pk, Some(Value::Int64(1)));
    assert!(near[0].distance_km < near[1].distance_km);

    // Materialized view: snapshot does not change until refresh.
    db.create_materialized_view("doc_count", "SELECT COUNT(*) AS n FROM docs")
        .unwrap();
    let mv = db.refresh_materialized_view("doc_count").unwrap();
    assert_eq!(mv.rows[0][0], Value::Int64(3));
    assert!(!mv.is_stale(db.active_schema_revision().map(|r| r.id)));

    // TTL sweep removes only the expired row; MV snapshot stays at 3.
    db.register_ttl(TtlPolicy {
        table: "docs".into(),
        expiry_column: "expires_at".into(),
    })
    .unwrap();
    let deleted = db.sweep_expired_rows_at(1_000_000).unwrap();
    assert_eq!(deleted, 1);
    let snapshot = db.query_materialized_view("doc_count").unwrap();
    assert_eq!(
        snapshot.rows[0][0],
        Value::Int64(3),
        "snapshot, not recomputed"
    );
    let mv = db.refresh_materialized_view("doc_count").unwrap();
    assert_eq!(mv.rows[0][0], Value::Int64(2));
    drop(db);

    // Sidecar persistence: MV + TTL policy survive reopen.
    let db = VaziDb::open(&dir).unwrap();
    assert_eq!(db.ttl_policies().len(), 1);
    assert_eq!(db.materialized_views().len(), 1);
    assert_eq!(
        db.query_materialized_view("doc_count").unwrap().rows[0][0],
        Value::Int64(2)
    );
    let _ = std::fs::remove_dir_all(&dir);
}
