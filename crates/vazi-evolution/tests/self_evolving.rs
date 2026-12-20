//! Wave-2 self-evolving expansion acceptance tests: impact analysis,
//! migration planning + dry-run, shadow migration, auto-rollback with
//! injected verification failure, workload-aware recommendations.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use vazi_core::RevisionId;
use vazi_evolution::*;
use vazi_sql::VaziDb;
use vazi_types::Value;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "vazi-self-evolving-test-{}-{tag}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn exec(db: &Arc<VaziDb>, sql: &str) {
    let mut s = db.session();
    s.execute(sql, &[]).unwrap();
    s.disconnect();
}

fn scalar(db: &Arc<VaziDb>, sql: &str) -> Value {
    let mut s = db.session();
    let r = s.execute(sql, &[]).unwrap();
    s.disconnect();
    r.rows[0][0].clone()
}

fn accounts_db(tag: &str) -> (PathBuf, Arc<VaziDb>) {
    let dir = temp_dir(tag);
    let db = VaziDb::open(&dir).unwrap();
    exec(
        &db,
        "CREATE TABLE accounts (id BIGINT PRIMARY KEY, email TEXT, balance BIGINT, nickname TEXT)",
    );
    exec(
        &db,
        "INSERT INTO accounts VALUES (1, 'a@x', 100, 'al'), (2, 'b@x', -5, NULL), (3, 'a@x', 50, 'cy')",
    );
    (dir, db)
}

// ---------------------------------------------------------------------------
// 1. Impact analysis
// ---------------------------------------------------------------------------

#[test]
fn impact_drop_column_names_clients_views_triggers_and_classifies_breaking() {
    let (dir, db) = accounts_db("impact-drop");
    exec(&db, "CREATE VIEW v_email AS SELECT id, email FROM accounts");
    exec(&db, "CREATE TABLE audit (id BIGINT PRIMARY KEY, note TEXT)");
    exec(
        &db,
        "CREATE TRIGGER trg_email AFTER INSERT ON accounts FOR EACH ROW BEGIN INSERT INTO audit VALUES (NEW.id, NEW.email); END",
    );
    exec(&db, "CREATE INDEX idx_email ON accounts (email)");
    let fabric = SchemaCompatibilityFabric::new(db.clone());
    fabric
        .register_client(
            RegisteredClient::new("mobile-v1", "mobile", "1.0", 1)
                .with_query("SELECT id, email FROM accounts")
                .with_contract("accounts.email"),
        )
        .unwrap();
    fabric
        .register_client(
            RegisteredClient::new("reports-v1", "reports", "1.0", 1)
                .with_query("SELECT id, balance FROM accounts"),
        )
        .unwrap();

    let report = analyze_impact(
        &db,
        &parse_proposed_change("ALTER TABLE accounts DROP COLUMN email").unwrap(),
        &["SELECT email FROM accounts WHERE id = 1".to_string()],
    )
    .unwrap();
    assert_eq!(report.classification, ImpactClass::Breaking);
    assert!(report
        .affected_clients
        .iter()
        .any(|c| c.client_id == "mobile-v1" && c.breaking));
    assert!(!report
        .affected_clients
        .iter()
        .any(|c| c.client_id == "reports-v1"));
    assert_eq!(report.affected_views, vec!["v_email".to_string()]);
    assert_eq!(report.affected_triggers, vec!["trg_email".to_string()]);
    assert!(report
        .affected_indexes
        .iter()
        .any(|i| i.contains("idx_email")));
    assert!(report
        .affected_queries
        .iter()
        .any(|q| q.contains("[workload]")));
    assert!(report.render().contains("تحليل الأثر"));
    assert!(report.to_json().contains("\"classification\":\"breaking\""));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn impact_add_rename_retype_constraint_classification() {
    let (dir, db) = accounts_db("impact-kinds");
    let fabric = SchemaCompatibilityFabric::new(db.clone());
    fabric
        .register_client(
            RegisteredClient::new("star-v1", "star", "1.0", 1).with_query("SELECT * FROM accounts"),
        )
        .unwrap();
    fabric
        .register_client(
            RegisteredClient::new("named-v1", "named", "1.0", 1)
                .with_query("SELECT id, email FROM accounts"),
        )
        .unwrap();

    // Additive nullable column: conditional only because of SELECT *.
    let add = analyze_impact(
        &db,
        &parse_proposed_change("ALTER TABLE accounts ADD COLUMN tier TEXT DEFAULT 'basic'")
            .unwrap(),
        &[],
    )
    .unwrap();
    assert_eq!(add.classification, ImpactClass::Conditional);
    assert!(add
        .affected_clients
        .iter()
        .any(|c| c.client_id == "star-v1" && !c.breaking));

    // NOT NULL without default on a non-empty table: breaking.
    let nn = analyze_impact(
        &db,
        &parse_proposed_change("ALTER TABLE accounts ADD COLUMN code TEXT NOT NULL").unwrap(),
        &[],
    )
    .unwrap();
    assert_eq!(nn.classification, ImpactClass::Breaking);
    assert_eq!(nn.violating_rows, Some(3));

    // Rename with only pinned dependents: conditional (identity kept).
    let rename = analyze_impact(
        &db,
        &parse_proposed_change("ALTER TABLE accounts RENAME COLUMN email TO email_address")
            .unwrap(),
        &[],
    )
    .unwrap();
    assert_eq!(rename.classification, ImpactClass::Conditional);

    // Rename with a view naming the old column: breaking (stored SQL).
    exec(&db, "CREATE VIEW v_e AS SELECT email FROM accounts");
    let rename2 = analyze_impact(
        &db,
        &parse_proposed_change("ALTER TABLE accounts RENAME COLUMN email TO email_address")
            .unwrap(),
        &[],
    )
    .unwrap();
    assert_eq!(rename2.classification, ImpactClass::Breaking);
    assert_eq!(rename2.affected_views, vec!["v_e".to_string()]);

    // Widening retype conditional; narrowing breaking.
    let widen = analyze_impact(
        &db,
        &parse_proposed_change("ALTER TABLE accounts ALTER COLUMN balance TYPE DECIMAL(19,2)")
            .unwrap(),
        &[],
    )
    .unwrap();
    assert_eq!(widen.classification, ImpactClass::Conditional);
    let narrow = analyze_impact(
        &db,
        &parse_proposed_change("ALTER TABLE accounts ALTER COLUMN balance TYPE SMALLINT").unwrap(),
        &[],
    )
    .unwrap();
    assert_eq!(narrow.classification, ImpactClass::Breaking);

    // CHECK violated by existing data (balance -5): breaking, counted.
    let check = analyze_impact(
        &db,
        &parse_proposed_change("ALTER TABLE accounts ADD CONSTRAINT ck_bal CHECK (balance >= 0)")
            .unwrap(),
        &[],
    )
    .unwrap();
    assert_eq!(check.classification, ImpactClass::Breaking);
    assert_eq!(check.violating_rows, Some(1));

    // UNIQUE(email) violated by duplicate 'a@x'.
    let unique = analyze_impact(
        &db,
        &parse_proposed_change("ALTER TABLE accounts ADD CONSTRAINT uq_email UNIQUE (email)")
            .unwrap(),
        &[],
    )
    .unwrap();
    assert_eq!(unique.classification, ImpactClass::Breaking);
    assert_eq!(unique.violating_rows, Some(1));

    // SET NOT NULL on nickname (one NULL): breaking, counted.
    let set_nn = analyze_impact(
        &db,
        &parse_proposed_change("ALTER TABLE accounts ALTER COLUMN nickname SET NOT NULL").unwrap(),
        &[],
    )
    .unwrap();
    assert_eq!(set_nn.classification, ImpactClass::Breaking);
    assert_eq!(set_nn.violating_rows, Some(1));
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// 2. Migration planning + dry-run
// ---------------------------------------------------------------------------

#[test]
fn plan_orders_expand_backfill_contract_and_dry_runs_on_fresh_copy() {
    // Source database evolves rev1 -> rev2 -> rev3.
    let (dir, db) = accounts_db("plan-src");
    exec(
        &db,
        "ALTER TABLE accounts ADD COLUMN tier TEXT DEFAULT 'basic'",
    ); // rev2
    exec(
        &db,
        "ALTER TABLE accounts RENAME COLUMN email TO email_address",
    ); // rev3
    exec(&db, "ALTER TABLE accounts DROP COLUMN nickname"); // rev4
    let active = db.active_schema_revision().unwrap().id.0;
    assert!(active >= 4, "active revision {active}");

    let plan = plan_migration(&db, 1, active).unwrap();
    let phases: Vec<PlanPhase> = plan.steps.iter().map(|s| s.phase).collect();
    let mut sorted = phases.clone();
    sorted.sort();
    assert_eq!(
        phases,
        sorted,
        "steps must be expand->backfill->contract->verify: {}",
        plan.render()
    );
    assert!(plan.steps.iter().any(|s| s.phase == PlanPhase::Expand
        && s.sql.as_deref().unwrap_or("").contains("ADD COLUMN tier")));
    assert!(plan.steps.iter().any(|s| s.phase == PlanPhase::Backfill
        && s.sql
            .as_deref()
            .unwrap_or("")
            .contains("UPDATE accounts SET tier")));
    assert!(plan.steps.iter().any(|s| s.phase == PlanPhase::Contract
        && s.sql
            .as_deref()
            .unwrap_or("")
            .contains("DROP COLUMN nickname")));
    assert!(plan
        .steps
        .iter()
        .all(|s| s.validation_sql.is_some()
            || s.sql.as_deref().unwrap_or("").starts_with("DROP TABLE")));

    // Dry-run against a fresh database that only has the rev1 shape:
    // steps really execute there and the shape converges to target.
    let (dir2, fresh) = accounts_db("plan-fresh");
    let target = db.schema_revision(RevisionId(active)).unwrap();
    let dry = dry_run_plan_on(&fresh, &plan, &target).unwrap();
    assert!(dry.passed, "{}", dry.render());
    assert!(dry.shape_matches_target);
    assert!(dry
        .steps
        .iter()
        .any(|s| s.outcome == "executed" && s.description_en.contains("add column")));
    // The fresh database itself was not modified (branch only).
    assert_eq!(
        scalar(
            &fresh,
            "SELECT COUNT(*) FROM accounts WHERE nickname IS NOT NULL"
        ),
        Value::Int64(2)
    );

    // Dry-run on the already-evolved source: convergence validation.
    let dry2 = dry_run_plan(&db, &plan).unwrap();
    assert!(dry2.passed, "{}", dry2.render());
    assert!(dry2.steps.iter().any(|s| s.outcome == "already_satisfied"));
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&dir2);
}

// ---------------------------------------------------------------------------
// 3+4. Shadow migration, approval-gated activation, auto-rollback
// ---------------------------------------------------------------------------

#[test]
fn shadow_passes_then_activation_requires_approval_and_verifies() {
    let (dir, db) = accounts_db("shadow-ok");
    let fabric = SchemaCompatibilityFabric::new(db.clone());
    fabric
        .register_client(
            RegisteredClient::new("mobile-v1", "mobile", "1.0", 1)
                .with_query("SELECT id, email FROM accounts ORDER BY id"),
        )
        .unwrap();
    let change =
        parse_proposed_change("ALTER TABLE accounts ADD COLUMN tier TEXT DEFAULT 'basic'").unwrap();
    let request = GateRequest::new(
        "add-tier-shadow",
        "add tier column",
        GateChange::Sql(vec![change.to_sql()]),
    );
    let shadow = shadow_migration(&db, &request, Some(&change)).unwrap();
    assert!(shadow.ready_for_approval, "{}", shadow.render());
    assert!(shadow.impact.is_some());
    // Real database untouched by the shadow run.
    assert_eq!(db.active_schema_revision().unwrap().id, RevisionId(1));
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM accounts"),
        Value::Int64(3)
    );

    // Activation without approval is refused (fail-closed).
    let spec = VerificationSpec {
        assertions: vec!["SELECT COUNT(*) = 3 FROM accounts WHERE tier = 'basic'".into()],
        ..Default::default()
    };
    assert!(activate_shadow(&db, &request, &spec).is_err());
    assert_eq!(db.active_schema_revision().unwrap().id, RevisionId(1));

    EvolutionCoordinator::new(db.clone())
        .approve("add-tier-shadow", "ibrahim")
        .unwrap();
    let report = activate_shadow(&db, &request, &spec).unwrap();
    assert!(report.activated, "{}", report.render());
    assert!(!report.rolled_back);
    assert!(report.verification.passed);
    assert!(!report.snapshot_kept);
    assert_eq!(
        scalar(&db, "SELECT tier FROM accounts WHERE id = 1"),
        Value::Text("basic".into())
    );
    // Registered client unaffected (its pinned revision retired on
    // DDL activation; the Fabric mapper translates by identity).
    let mapped = fabric
        .mapper()
        .execute("mobile-v1", "SELECT email FROM accounts WHERE id = 1")
        .unwrap();
    assert_eq!(mapped.result.rows[0][0], Value::Text("a@x".into()));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn auto_rollback_on_injected_verification_failure_restores_data_and_clients() {
    let (dir, db) = accounts_db("rollback-drop");
    let fabric = SchemaCompatibilityFabric::new(db.clone());
    fabric
        .register_client(
            RegisteredClient::new("mobile-v1", "mobile", "1.0", 1)
                .with_query("SELECT id, balance FROM accounts ORDER BY id"),
        )
        .unwrap();
    // Drop email: the gate workload (balance only) passes on the
    // shadow branch, but post-activation verification asserts email
    // data is still reachable — an injected failure that must trigger
    // automatic rollback.
    let request = GateRequest::new(
        "drop-email-rollback",
        "drop email column",
        GateChange::Sql(vec!["ALTER TABLE accounts DROP COLUMN email".into()]),
    );
    let coordinator = EvolutionCoordinator::new(db.clone());
    let shadow = shadow_migration(&db, &request, None).unwrap();
    assert!(shadow.ready_for_approval, "{}", shadow.render());
    coordinator
        .approve("drop-email-rollback", "ibrahim")
        .unwrap();

    let spec = VerificationSpec {
        assertions: vec!["SELECT COUNT(*) = 2 FROM accounts WHERE email = 'a@x'".into()],
        ..Default::default()
    };
    let report = activate_with_rollback(&db, &request, &spec).unwrap();
    assert!(!report.activated, "{}", report.render());
    assert!(report.rolled_back, "{}", report.render());
    assert!(!report.verification.passed);
    assert!(report
        .rollback_verification
        .as_ref()
        .map(|v| v.passed)
        .unwrap_or(false));
    assert!(
        report
            .rollback_steps
            .iter()
            .any(|s| s.contains("exposed retained column accounts.email")),
        "rollback steps: {:?}",
        report.rollback_steps
    );
    // Data restored exactly.
    assert_eq!(
        scalar(&db, "SELECT email FROM accounts WHERE id = 2"),
        Value::Text("b@x".into())
    );
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM accounts WHERE email = 'a@x'"),
        Value::Int64(2)
    );
    // Registered client unaffected (pinned session + mapper).
    let mapped = fabric
        .mapper()
        .execute("mobile-v1", "SELECT id, balance FROM accounts ORDER BY id")
        .unwrap();
    assert_eq!(mapped.result.rows.len(), 3);
    // A client pinned to revision 1 can still read email (identity
    // restored by expose, not a new column).
    fabric
        .register_client(
            RegisteredClient::new("email-v1", "emailapp", "1.0", 1)
                .with_query("SELECT id, email FROM accounts ORDER BY id"),
        )
        .unwrap();
    let mapped = fabric
        .mapper()
        .execute("email-v1", "SELECT id, email FROM accounts ORDER BY id")
        .unwrap();
    assert_eq!(mapped.result.rows[0][1], Value::Text("a@x".into()));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn auto_rollback_restores_rows_changed_by_activation() {
    let (dir, db) = accounts_db("rollback-data");
    // Activation rewrites data (backfill-style UPDATE as part of the
    // change); verification asserts original balances, fails, and
    // rollback must reconcile rows back to the snapshot.
    let request = GateRequest::new(
        "zero-balances",
        "zero all balances",
        GateChange::Sql(vec![
            "ALTER TABLE accounts ADD COLUMN reviewed BOOLEAN DEFAULT FALSE".into(),
            "UPDATE accounts SET balance = 0".into(),
        ]),
    );
    // Gate workload is empty (no registered clients); shadow passes.
    let coordinator = EvolutionCoordinator::new(db.clone());
    let shadow = shadow_migration(&db, &request, None).unwrap();
    assert!(shadow.ready_for_approval, "{}", shadow.render());
    coordinator.approve("zero-balances", "ibrahim").unwrap();
    let spec = VerificationSpec {
        assertions: vec!["SELECT SUM(balance) = 145 FROM accounts".into()],
        ..Default::default()
    };
    let report = activate_with_rollback(&db, &request, &spec).unwrap();
    assert!(report.rolled_back, "{}", report.render());
    assert_eq!(
        scalar(&db, "SELECT SUM(balance) FROM accounts"),
        Value::Int64(145)
    );
    // Added column dropped again.
    let catalog = db.catalog_snapshot();
    assert!(catalog
        .table("accounts")
        .unwrap()
        .column("reviewed")
        .is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// 5. Workload-aware recommendations
// ---------------------------------------------------------------------------

#[test]
fn recommendations_cover_join_aggregate_range_cast_json_and_index() {
    let dir = temp_dir("recommend");
    let db = VaziDb::open(&dir).unwrap();
    exec(
        &db,
        "CREATE TABLE authors (id BIGINT PRIMARY KEY, name TEXT)",
    );
    exec(
        &db,
        "CREATE TABLE books (id BIGINT PRIMARY KEY, author_id BIGINT, genre TEXT, price_text TEXT, meta JSON, created_at BIGINT)",
    );
    exec(&db, "INSERT INTO authors VALUES (1, 'a'), (2, 'b')");
    exec(
        &db,
        "INSERT INTO books VALUES (1, 1, 'sf', '10', '{\"isbn\": \"x1\"}', 100), (2, 1, 'sf', '20', '{\"isbn\": \"x2\"}', 200), (3, 2, 'drama', '30', '{\"isbn\": \"x3\"}', 300)",
    );
    let mut workload: Vec<String> = Vec::new();
    for i in 0..4 {
        workload.push(format!(
            "SELECT books.id, authors.name FROM books JOIN authors ON authors.id = books.author_id WHERE books.author_id = {}",
            i % 2 + 1
        ));
        workload.push("SELECT genre, COUNT(*) FROM books GROUP BY genre".to_string());
        workload.push(format!(
            "SELECT id FROM books WHERE created_at > {} ORDER BY created_at",
            i * 10
        ));
        workload.push("SELECT id FROM books WHERE CAST(price_text AS BIGINT) > 5".to_string());
        workload.push("SELECT id FROM books WHERE meta ->> 'isbn' = 'x1'".to_string());
    }
    let report = recommend_schema_changes(
        &db,
        &workload,
        &RecommendationOptions {
            min_occurrences: 3,
            partition_min_rows: 100_000,
        },
    )
    .unwrap();
    let kinds: Vec<RecommendationKind> = report.recommendations.iter().map(|r| r.kind).collect();
    assert!(
        kinds.contains(&RecommendationKind::Denormalize),
        "{}",
        report.render()
    );
    assert!(
        kinds.contains(&RecommendationKind::Materialize),
        "{}",
        report.render()
    );
    assert!(
        kinds.contains(&RecommendationKind::TypeChange),
        "{}",
        report.render()
    );
    assert!(
        kinds.contains(&RecommendationKind::ExtractJsonKey),
        "{}",
        report.render()
    );
    assert!(
        kinds.contains(&RecommendationKind::Index),
        "{}",
        report.render()
    );
    // Partition threshold not met (3 rows): range rule suggests index,
    // not partition.
    assert!(
        !kinds.contains(&RecommendationKind::Partition),
        "{}",
        report.render()
    );
    assert!(report.render().contains("recommend-only"));
    assert!(report.to_json().contains("\"recommend_only\":true"));
    // Nothing was applied.
    let catalog = db.catalog_snapshot();
    assert!(catalog
        .table("books")
        .unwrap()
        .column("meta_isbn")
        .is_none());
    assert_eq!(
        catalog
            .table("books")
            .unwrap()
            .column("price_text")
            .unwrap()
            .ty,
        vazi_catalog::SqlType::Text
    );

    // With a low partition threshold the same range pattern partitions.
    let report2 = recommend_schema_changes(
        &db,
        &workload,
        &RecommendationOptions {
            min_occurrences: 3,
            partition_min_rows: 2,
        },
    )
    .unwrap();
    assert!(
        report2
            .recommendations
            .iter()
            .any(|r| r.kind == RecommendationKind::Partition),
        "{}",
        report2.render()
    );
    let _ = std::fs::remove_dir_all(&dir);
}
