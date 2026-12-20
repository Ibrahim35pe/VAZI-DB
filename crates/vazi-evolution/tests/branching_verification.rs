//! Branching + verification and adaptive-intelligence proofs
//! (wave-2 workstream F; docs/BRANCHING_VERIFICATION.md).
//!
//! 1. End-to-end: fork an independent branch of a multi-model
//!    database, trial a schema change AND a query change there,
//!    verify (branch diff + integrity + workload replay comparison
//!    vs main), adopt by promotion only on pass.
//! 2. Negative: a trial that fails verification (gate-blocked
//!    breaking change; row-losing branch trial) leaves main
//!    untouched.
//! 3. Adaptive intelligence: the advisor learns from recorded
//!    usage, and `verify_index_recommendation` proves a suggestion
//!    on a shadow branch (identical results, fewer rows examined)
//!    before any explicit apply; a useless suggestion is rejected
//!    and never applied.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use vazi_evolution::*;
use vazi_sql::{discard_branch, promote_branch, VaziDb};
use vazi_types::Value;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("vazi-branching-{tag}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn exec(db: &Arc<VaziDb>, sql: &str) {
    let mut s = db.session();
    s.execute(sql, &[]).unwrap();
    s.disconnect();
}

fn query(db: &Arc<VaziDb>, sql: &str) -> Vec<Vec<Value>> {
    let mut s = db.session();
    let r = s.execute(sql, &[]).unwrap();
    s.disconnect();
    r.rows
}

fn scalar_i64(db: &Arc<VaziDb>, sql: &str) -> i64 {
    match query(db, sql)[0][0] {
        Value::Int64(n) => n,
        ref other => panic!("{other:?}"),
    }
}

/// Multi-model main database: relational + JSON + vector + geo + graph.
fn multimodel_db(tag: &str) -> (PathBuf, Arc<VaziDb>) {
    let dir = temp_dir(tag);
    let db = VaziDb::open(&dir).unwrap();
    exec(
        &db,
        "CREATE TABLE places (id BIGINT PRIMARY KEY, name TEXT, rating BIGINT, \
         doc JSONB, embedding VECTOR(3), home GEO)",
    );
    exec(&db, "CREATE TABLE edges (src BIGINT, dst BIGINT)");
    exec(
        &db,
        "INSERT INTO places VALUES \
         (1, 'anchor', 5, '{\"kind\":\"cafe\"}', '[1,0,0]', '30.0444,31.2357'), \
         (2, 'near', 5, '{\"kind\":\"cafe\"}', '[0.95,0.05,0]', '30.05,31.24'), \
         (3, 'far', 4, '{\"kind\":\"cafe\"}', '[0.99,0.01,0]', '31.2001,29.9187')",
    );
    exec(&db, "INSERT INTO edges VALUES (1,2),(1,3)");
    (dir, db)
}

const WORKLOAD: &[&str] = &[
    "SELECT id, name FROM places ORDER BY id",
    "SELECT id FROM places WHERE doc ->> 'kind' = 'cafe' ORDER BY id",
    "SELECT node, depth FROM graph_traverse('edges', 'src', 'dst', 1) ORDER BY depth, node",
    "SELECT id FROM places WHERE geo_within_km(home, 30.0444, 31.2357, 25.0) ORDER BY id",
];

#[test]
fn branch_trial_verify_then_adopt_by_promotion() {
    let (dir, db) = multimodel_db("adopt");
    let branch_dir = temp_dir("adopt-branch");
    let info = db.fork_branch(&branch_dir).unwrap();
    assert_eq!(info.path, branch_dir);
    let branch = VaziDb::open(&branch_dir).unwrap();

    // Fresh branch: diff is empty, integrity clean on both sides.
    let diff = branch_diff(&db, &branch).unwrap();
    assert!(diff.is_empty(), "{}", diff.render());
    assert_eq!(diff.integrity_branch.total_violations(), 0);

    // Trial schema change on the branch only: new column + backfill
    // + a new table. Main must not see any of it.
    exec(
        &branch,
        "ALTER TABLE places ADD COLUMN tier TEXT DEFAULT 'basic'",
    );
    exec(&branch, "UPDATE places SET tier = 'gold' WHERE rating >= 5");
    exec(
        &branch,
        "CREATE TABLE place_notes (place_id BIGINT, note TEXT)",
    );
    exec(&branch, "INSERT INTO place_notes VALUES (2, 'trial note')");
    let mut s = db.session();
    assert!(
        s.execute("SELECT tier FROM places", &[]).is_err(),
        "main must not see the branch column"
    );
    s.disconnect();

    // Trial query change: new formulation using the new column must
    // agree with the old formulation's answer on main.
    let old_answer = query(&db, "SELECT id FROM places WHERE rating >= 5 ORDER BY id");
    let new_answer = query(
        &branch,
        "SELECT id FROM places WHERE tier = 'gold' ORDER BY id",
    );
    assert_eq!(old_answer, new_answer);

    // Verify: diff reports exactly the trial; integrity clean;
    // recorded workload replays identically on main and branch.
    let diff = branch_diff(&db, &branch).unwrap();
    assert_eq!(diff.tables_added, vec!["place_notes".to_string()]);
    let places = diff.tables.iter().find(|t| t.table == "places").unwrap();
    assert_eq!(places.columns_added, vec!["tier".to_string()]);
    assert_eq!((places.rows_main, places.rows_branch), (3, 3));
    assert_eq!(diff.integrity_branch.total_violations(), 0);
    for sql in WORKLOAD {
        assert_eq!(query(&db, sql), query(&branch, sql), "replay {sql}");
    }

    // Adopt only now, by promotion over the closed main. The old
    // main is kept aside as a backup, never deleted.
    drop(branch);
    drop(db);
    let backup = promote_branch(&branch_dir, &dir).unwrap();
    assert!(backup.is_some(), "pre-promote backup must be kept");

    let adopted = VaziDb::open(&dir).unwrap();
    assert_eq!(
        scalar_i64(&adopted, "SELECT COUNT(*) FROM places WHERE tier = 'gold'"),
        2
    );
    assert_eq!(scalar_i64(&adopted, "SELECT COUNT(*) FROM place_notes"), 1);
    // Multi-model data survived the whole branch/adopt cycle.
    for sql in WORKLOAD {
        assert!(!query(&adopted, sql).is_empty(), "{sql}");
    }
    let _ = std::fs::remove_dir_all(&dir);
    if let Some(b) = backup {
        let _ = std::fs::remove_dir_all(b);
    }
}

#[test]
fn failed_verification_leaves_main_untouched() {
    let (dir, db) = multimodel_db("reject");
    let revision_before = db.active_schema_revision().unwrap().id;

    // (a) Gate path: dropping a column the recorded workload uses is
    // proven on a branch, blocked, and cannot be approved/activated.
    let fabric = SchemaCompatibilityFabric::new(db.clone());
    fabric
        .register_client(
            RegisteredClient::new("places-v1", "places-app", "1.0", 1)
                .with_query("SELECT doc ->> 'kind' FROM places ORDER BY id"),
        )
        .unwrap();
    let coordinator = EvolutionCoordinator::new(db.clone());
    let request = GateRequest::new(
        "drop-doc",
        "drop places.doc",
        GateChange::Sql(vec!["ALTER TABLE places DROP COLUMN doc".into()]),
    );
    let evidence = coordinator.submit_gate(&request).unwrap();
    assert!(!evidence.passed, "{}", evidence.render());
    assert!(coordinator.approve("drop-doc", "ibrahim").is_err());
    assert!(coordinator.activate(&request).is_err());
    assert_eq!(db.active_schema_revision().unwrap().id, revision_before);
    assert_eq!(scalar_i64(&db, "SELECT COUNT(*) FROM places"), 3);
    assert_eq!(
        query(&db, "SELECT doc ->> 'kind' FROM places WHERE id = 1")[0][0],
        Value::Text("cafe".into())
    );

    // (b) Manual branch trial that loses rows: diff + replay expose
    // it, the branch is discarded, main is byte-for-byte the same
    // logical database as before the trial.
    let branch_dir = temp_dir("reject-branch");
    db.fork_branch(&branch_dir).unwrap();
    let branch = VaziDb::open(&branch_dir).unwrap();
    exec(&branch, "DELETE FROM places WHERE id = 3");
    exec(&branch, "DELETE FROM edges WHERE dst = 3");
    let diff = branch_diff(&db, &branch).unwrap();
    assert!(!diff.is_empty());
    let places = diff.tables.iter().find(|t| t.table == "places").unwrap();
    assert_eq!((places.rows_main, places.rows_branch), (3, 2));
    assert_ne!(
        query(&db, WORKLOAD[0]),
        query(&branch, WORKLOAD[0]),
        "replay comparison must catch the row loss"
    );
    drop(branch);
    discard_branch(&branch_dir).unwrap();
    assert!(!branch_dir.exists());
    assert_eq!(scalar_i64(&db, "SELECT COUNT(*) FROM places"), 3);
    assert_eq!(scalar_i64(&db, "SELECT COUNT(*) FROM edges"), 2);
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// Adaptive intelligence
// ---------------------------------------------------------------------------

fn orders_db(tag: &str) -> (PathBuf, Arc<VaziDb>) {
    let dir = temp_dir(tag);
    let db = VaziDb::open(&dir).unwrap();
    exec(
        &db,
        "CREATE TABLE orders (id BIGINT PRIMARY KEY, customer_id BIGINT, \
         status TEXT, total BIGINT)",
    );
    // 2000 orders over 200 customers (10 each): customer_id is selective.
    let mut s = db.session();
    for batch in 0..20 {
        let mut values = Vec::new();
        for i in 0..100 {
            let id = batch * 100 + i + 1;
            values.push(format!(
                "({id}, {}, '{}', {})",
                id % 200,
                if id % 3 == 0 { "paid" } else { "open" },
                id * 10
            ));
        }
        s.execute(
            &format!("INSERT INTO orders VALUES {}", values.join(",")),
            &[],
        )
        .unwrap();
    }
    s.disconnect();
    (dir, db)
}

#[test]
fn advisor_learns_from_usage_and_suggestion_is_verified_before_apply() {
    let (dir, db) = orders_db("advisor");

    // No recorded usage -> no recommendation. Feed real usage ->
    // a customer_id index (and shard key) is recommended.
    assert!(analyze_workload(&[], &[]).indexes.is_empty());
    let workload: Vec<String> = (0..12)
        .map(|i| {
            format!(
                "SELECT id, total FROM orders WHERE customer_id = {}",
                i * 7 % 200
            )
        })
        .collect();
    for sql in &workload {
        query(&db, sql); // the recorded usage really ran
    }
    let report = analyze_workload(&workload, &[]);
    let rec = report
        .indexes
        .iter()
        .find(|r| r.table == "orders" && r.columns == vec!["customer_id".to_string()])
        .unwrap_or_else(|| panic!("no customer_id recommendation: {}", report.render()))
        .clone();
    assert!(report
        .shard_keys
        .iter()
        .any(|r| r.table == "orders" && r.column == "customer_id"));

    // Different usage -> different recommendation (it learns, it is
    // not a fixed rule).
    let status_workload: Vec<String> = (0..12)
        .map(|_| "SELECT id FROM orders WHERE status = 'paid'".to_string())
        .collect();
    let status_report = analyze_workload(&status_workload, &[]);
    assert!(status_report
        .indexes
        .iter()
        .any(|r| r.columns.first().map(String::as_str) == Some("status")));

    // Verify on a shadow branch, recommend-only by default: proof
    // passes, main gains NO index.
    let proof =
        verify_index_recommendation(&db, &rec, &workload, AdvisorVerifyOptions::default()).unwrap();
    assert!(proof.accepted, "{}", proof.render());
    assert!(!proof.applied);
    assert!(proof.results_identical);
    assert!(
        proof.examined_after < proof.examined_before / 10,
        "examined {} -> {}",
        proof.examined_before,
        proof.examined_after
    );
    assert!(
        !db.catalog_snapshot()
            .indexes
            .iter()
            .any(|i| i.name.contains("customer_id")),
        "recommend-only must not create the index on main"
    );

    // Explicit apply: only now does main change, and the planner
    // really uses the index.
    let applied = verify_index_recommendation(
        &db,
        &rec,
        &workload,
        AdvisorVerifyOptions {
            runs: 3,
            apply_if_verified: true,
        },
    )
    .unwrap();
    assert!(applied.accepted && applied.applied, "{}", applied.render());
    let plan = query(
        &db,
        "EXPLAIN SELECT id, total FROM orders WHERE customer_id = 42",
    );
    let plan_text: Vec<String> = plan
        .iter()
        .filter_map(|r| match &r[0] {
            Value::Text(t) => Some(t.clone()),
            _ => None,
        })
        .collect();
    assert!(
        plan_text.iter().any(|l| l.contains("Index Scan")),
        "plan: {plan_text:?}"
    );

    // After applying, the advisor stops recommending it (existing
    // index suppression closes the loop).
    let existing: Vec<(String, Vec<String>)> = vec![("orders".into(), vec!["customer_id".into()])];
    assert!(analyze_workload(&workload, &existing)
        .indexes
        .iter()
        .all(|r| r.columns != vec!["customer_id".to_string()]));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn useless_suggestion_is_rejected_and_never_applied() {
    let (dir, db) = orders_db("advisor-reject");
    let workload: Vec<String> = (0..6)
        .map(|i| {
            format!(
                "SELECT id, total FROM orders WHERE customer_id = {}",
                i * 11 % 200
            )
        })
        .collect();
    // A suggestion the workload cannot benefit from: index on `total`,
    // which no recorded query filters or orders by.
    let useless = IndexRecommendation {
        table: "orders".into(),
        columns: vec!["total".into()],
        score: 1.0,
        reason_en: "manual test suggestion".into(),
        reason_ar: "اقتراح اختبار يدوي".into(),
        ddl: "CREATE INDEX idx_orders_total ON orders (total)".into(),
    };
    let proof = verify_index_recommendation(
        &db,
        &useless,
        &workload,
        AdvisorVerifyOptions {
            runs: 3,
            apply_if_verified: true, // even with apply requested...
        },
    )
    .unwrap();
    assert!(!proof.accepted, "{}", proof.render());
    assert!(!proof.applied, "...a rejected suggestion is never applied");
    assert!(proof.results_identical);
    assert_eq!(proof.examined_before, proof.examined_after);
    assert!(
        !db.catalog_snapshot()
            .indexes
            .iter()
            .any(|i| i.name == "idx_orders_total"),
        "main must be untouched"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
