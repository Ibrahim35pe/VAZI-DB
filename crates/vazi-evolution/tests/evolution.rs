//! Evolution Fabric acceptance tests (spec: docs/EVOLUTION_FABRIC_SPEC.md).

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
        "vazi-evolution-test-{}-{tag}-{n}",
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

fn run_manifest(db: &Arc<VaziDb>, manifest: &str) {
    let id = db.create_migration(manifest).unwrap();
    let report = db.validate_migration(&id).unwrap();
    assert!(report.ok, "validation: {:?}", report.errors);
    db.stage_migration(&id, None).unwrap();
    db.activate_migration(&id).unwrap();
}

// ---------------------------------------------------------------------------
// 1. Fabric: 3 concurrent client generations on the same logical data.
// ---------------------------------------------------------------------------

#[test]
fn fabric_three_generations_read_write_same_data() {
    let dir = temp_dir("fabric3");
    let db = VaziDb::open(&dir).unwrap();
    exec(
        &db,
        "CREATE TABLE products (id UUID PRIMARY KEY, price_cents BIGINT)",
    );
    exec(
        &db,
        "INSERT INTO products VALUES ('11111111-1111-4111-8111-111111111111', 1050)",
    );
    // v1 -> v2: price_cents BIGINT becomes price MONEY(USD).
    run_manifest(
        &db,
        r#"
id: price-money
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
"#,
    );
    // v2 -> v3: add status with default.
    run_manifest(
        &db,
        r#"
id: add-status
from_revision: 2
to_revision: 3
operations:
  - type: add
    table: products
    field: status
    new_type: TEXT
    default: "active"
compatibility:
  old_reads: true
  old_writes: true
  new_reads: true
  new_writes: true
rollback:
  policy: verified_inverse_only
"#,
    );
    assert_eq!(db.active_schema_revision().unwrap().id, RevisionId(3));

    let fabric = SchemaCompatibilityFabric::new(db.clone());
    fabric
        .register_client(
            RegisteredClient::new("app-v1", "app", "1.0", 1)
                .with_query("SELECT price_cents FROM products"),
        )
        .unwrap();
    fabric
        .register_client(
            RegisteredClient::new("app-v2", "app", "2.0", 2)
                .with_query("SELECT price FROM products"),
        )
        .unwrap();
    fabric
        .register_client(
            RegisteredClient::new("app-v3", "app", "3.0", 3)
                .with_query("SELECT price, status FROM products")
                .with_contract("products.status"),
        )
        .unwrap();

    // Dependency graph derived from queries/contracts.
    let graph = fabric.dependency_graph().unwrap();
    assert!(graph
        .dependencies_of("app-v1")
        .iter()
        .any(|d| d.table == "products" && d.column == "price_cents"));
    assert!(graph
        .dependencies_of("app-v3")
        .iter()
        .any(|d| d.column == "status"));
    // Same stable field identity across generations.
    let v1_field = graph.dependencies_of("app-v1")[0].field_id;
    assert!(graph
        .dependencies_of("app-v2")
        .iter()
        .any(|d| d.field_id == v1_field));

    // Validator: activating rev3 breaks nobody.
    let report = fabric.validator().validate_activation(3, &[]).unwrap();
    assert!(report.ok, "{}", report.render());

    // All three generations connected at once.
    let mut v1 = fabric.open_session("app-v1").unwrap();
    let mut v2 = fabric.open_session("app-v2").unwrap();
    let mut v3 = fabric.open_session("app-v3").unwrap();
    assert_eq!(db.list_sessions().len(), 3);

    let read =
        |s: &mut vazi_sql::Session, sql: &str| s.execute(sql, &[]).unwrap().rows[0][0].clone();
    assert_eq!(
        read(&mut v1, "SELECT price_cents FROM products"),
        Value::Int64(1050)
    );
    assert_eq!(
        vazi_sql::format_value(&read(&mut v2, "SELECT price FROM products")),
        "10.50 USD"
    );
    let row = v3
        .execute("SELECT price, status FROM products", &[])
        .unwrap()
        .rows[0]
        .clone();
    assert_eq!(vazi_sql::format_value(&row[0]), "10.50 USD");
    assert_eq!(row[1], Value::Text("active".into()));

    // v1 writes -> v2/v3 read the same logical value.
    v1.execute("UPDATE products SET price_cents = 2000", &[])
        .unwrap();
    assert_eq!(
        vazi_sql::format_value(&read(&mut v2, "SELECT price FROM products")),
        "20.00 USD"
    );
    // v3 inserts -> v1 reads cents, v2 reads money.
    v3.execute(
        "INSERT INTO products (id, price, status) VALUES ('22222222-2222-4222-8222-222222222222', 5.50, 'new')",
        &[],
    )
    .unwrap();
    let cents = v1
        .execute("SELECT price_cents FROM products ORDER BY price_cents", &[])
        .unwrap()
        .rows;
    assert_eq!(cents.len(), 2);
    assert_eq!(cents[0][0], Value::Int64(550));
    assert_eq!(cents[1][0], Value::Int64(2000));
    // v2 writes -> v1 reads.
    v2.execute(
        "UPDATE products SET price = 7.25 WHERE id = '22222222-2222-4222-8222-222222222222'",
        &[],
    )
    .unwrap();
    assert_eq!(
        read(
            &mut v1,
            "SELECT price_cents FROM products WHERE id = '22222222-2222-4222-8222-222222222222'"
        ),
        Value::Int64(725)
    );
    v1.disconnect();
    v2.disconnect();
    v3.disconnect();

    // Registrations persist across reopen.
    drop(db);
    let db = VaziDb::open(&dir).unwrap();
    let fabric = SchemaCompatibilityFabric::new(db.clone());
    assert_eq!(fabric.clients().unwrap().len(), 3);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn fabric_retirement_blocked_until_deregistration() {
    let dir = temp_dir("retire");
    let db = VaziDb::open(&dir).unwrap();
    exec(
        &db,
        "CREATE TABLE users (id BIGINT PRIMARY KEY, email TEXT, nickname TEXT)",
    );
    exec(&db, "INSERT INTO users VALUES (1, 'a@example.com', 'ace')");
    let fabric = SchemaCompatibilityFabric::new(db.clone());
    fabric
        .register_client(
            RegisteredClient::new("web-v1", "web", "1.0", 1).with_query("SELECT email FROM users"),
        )
        .unwrap();
    let guard = fabric.retirement_guard();
    let verdict = guard.check_retire_column("users", "email").unwrap();
    assert!(!verdict.allowed);
    assert_eq!(verdict.dependents, vec!["web-v1".to_string()]);
    let err = guard.retire_column("users", "email").unwrap_err();
    assert!(err.message.contains("web-v1"), "{}", err.message);
    // Column untouched.
    assert_eq!(
        scalar(&db, "SELECT email FROM users"),
        Value::Text("a@example.com".into())
    );
    // Revision retirement also blocked while pinned consumer exists.
    assert!(!guard.check_retire_revision(1).unwrap().allowed);

    // After deregistration, retirement is allowed and happens.
    assert!(fabric.deregister_client("web-v1").unwrap());
    assert!(guard.check_retire_column("users", "email").unwrap().allowed);
    guard.retire_column("users", "email").unwrap();
    let mut s = db.session();
    assert!(s.execute("SELECT email FROM users", &[]).is_err());
    assert_eq!(
        s.execute("SELECT nickname FROM users", &[]).unwrap().rows[0][0],
        Value::Text("ace".into())
    );
    s.disconnect();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn fabric_mapper_translates_retired_revision_requests() {
    let dir = temp_dir("mapper");
    let db = VaziDb::open(&dir).unwrap();
    exec(&db, "CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT)");
    exec(&db, "INSERT INTO items VALUES (1, 'widget')");
    let fabric = SchemaCompatibilityFabric::new(db.clone());
    fabric
        .register_client(
            RegisteredClient::new("old-app", "old", "1.0", 1).with_query("SELECT name FROM items"),
        )
        .unwrap();
    // Plain DDL rename: rev1 retires, field identity survives.
    exec(&db, "ALTER TABLE items RENAME COLUMN name TO full_name");
    let mapper = fabric.mapper();
    let mapped = mapper.map_field(1, 2, "items", "name").unwrap().unwrap();
    assert_eq!(mapped.0, "items");
    assert_eq!(mapped.1, "full_name");
    let out = mapper.execute("old-app", "SELECT name FROM items").unwrap();
    assert_eq!(out.mode, "translated");
    assert!(out.executed_sql.contains("full_name"));
    assert_eq!(out.result.rows[0][0], Value::Text("widget".into()));
    // Writes translate too.
    mapper
        .execute("old-app", "UPDATE items SET name = 'gadget' WHERE id = 1")
        .unwrap();
    assert_eq!(
        scalar(&db, "SELECT full_name FROM items"),
        Value::Text("gadget".into())
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// 2. Gate: breaking blocked with evidence; safe passes and applies.
// ---------------------------------------------------------------------------

fn gate_db(tag: &str) -> (PathBuf, Arc<VaziDb>) {
    let dir = temp_dir(tag);
    let db = VaziDb::open(&dir).unwrap();
    exec(
        &db,
        "CREATE TABLE accounts (id BIGINT PRIMARY KEY, email TEXT, balance BIGINT)",
    );
    exec(&db, "INSERT INTO accounts VALUES (1, 'a@example.com', 500)");
    exec(&db, "INSERT INTO accounts VALUES (2, 'b@example.com', 900)");
    let fabric = SchemaCompatibilityFabric::new(db.clone());
    fabric
        .register_client(
            RegisteredClient::new("bank-v1", "bank", "1.0", 1)
                .with_query("SELECT email, balance FROM accounts ORDER BY id"),
        )
        .unwrap();
    (dir, db)
}

#[test]
fn gate_breaking_change_blocked_with_evidence() {
    let (dir, db) = gate_db("gate-break");
    let coordinator = EvolutionCoordinator::new(db.clone());
    let request = GateRequest::new(
        "drop-email",
        "drop accounts.email",
        GateChange::Sql(vec!["ALTER TABLE accounts DROP COLUMN email".into()]),
    );
    let evidence = coordinator.submit_gate(&request).unwrap();
    assert!(!evidence.passed, "{}", evidence.render());
    assert!(
        evidence.broken() >= 1 || !evidence.validator_ok,
        "{}",
        evidence.render()
    );
    assert!(std::path::Path::new(&evidence.json_path).exists());
    assert!(std::path::Path::new(&evidence.text_path).exists());
    let json = std::fs::read_to_string(&evidence.json_path).unwrap();
    assert!(json.contains("\"passed\":false"));
    assert!(evidence.summary_ar().contains("ممنوعة"));
    // Approval and activation both refused; real DB untouched.
    assert!(coordinator.approve("drop-email", "ibrahim").is_err());
    assert!(coordinator.activate(&request).is_err());
    assert_eq!(
        scalar(&db, "SELECT email FROM accounts WHERE id = 1"),
        Value::Text("a@example.com".into())
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn gate_safe_change_passes_and_applies_only_after_approval() {
    let (dir, db) = gate_db("gate-safe");
    let coordinator = EvolutionCoordinator::new(db.clone());
    let request = GateRequest::new(
        "add-tier",
        "add accounts.tier",
        GateChange::Sql(vec![
            "ALTER TABLE accounts ADD COLUMN tier TEXT DEFAULT 'basic'".into(),
        ]),
    );
    // Activation without any gate evidence: refused.
    assert!(coordinator.activate(&request).is_err());
    let evidence = coordinator.submit_gate(&request).unwrap();
    assert!(evidence.passed, "{}", evidence.render());
    assert_eq!(evidence.broken(), 0);
    assert_eq!(evidence.integrity_after.total_violations(), 0);
    // Passing evidence but no approval yet: still refused.
    let err = coordinator.activate(&request).unwrap_err();
    assert!(err.message.contains("approval"), "{}", err.message);
    coordinator.approve("add-tier", "ibrahim").unwrap();
    let outcome = coordinator.activate(&request).unwrap();
    assert_eq!(outcome.active_revision, Some(2));
    assert_eq!(
        scalar(&db, "SELECT tier FROM accounts WHERE id = 1"),
        Value::Text("basic".into())
    );
    // Approval is single-use / baseline moved: re-activation refused.
    assert!(coordinator.activate(&request).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn gate_manifest_change_proven_on_branch_then_applied() {
    let dir = temp_dir("gate-manifest");
    let db = VaziDb::open(&dir).unwrap();
    exec(
        &db,
        "CREATE TABLE products (id BIGINT PRIMARY KEY, price_cents BIGINT)",
    );
    exec(&db, "INSERT INTO products VALUES (1, 1050)");
    let fabric = SchemaCompatibilityFabric::new(db.clone());
    fabric
        .register_client(
            RegisteredClient::new("shop-v1", "shop", "1.0", 1)
                .with_query("SELECT price_cents FROM products"),
        )
        .unwrap();
    let coordinator = EvolutionCoordinator::new(db.clone());
    let manifest = r#"
id: price-money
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
    let request = GateRequest::new(
        "price-money-gate",
        "price_cents to price Money",
        GateChange::MigrationManifest(manifest.to_string()),
    );
    let evidence = coordinator.submit_gate(&request).unwrap();
    assert!(evidence.passed, "{}", evidence.render());
    // Real DB not yet changed by evaluation.
    assert_eq!(db.active_schema_revision().unwrap().id, RevisionId(1));
    coordinator.approve("price-money-gate", "ibrahim").unwrap();
    coordinator.activate(&request).unwrap();
    assert_eq!(db.active_schema_revision().unwrap().id, RevisionId(2));
    assert_eq!(
        vazi_sql::format_value(&scalar(&db, "SELECT price FROM products")),
        "10.50 USD"
    );
    // Old client still served via pinning/projection.
    let mut v1 = fabric.open_session("shop-v1").unwrap();
    assert_eq!(
        v1.execute("SELECT price_cents FROM products", &[])
            .unwrap()
            .rows[0][0],
        Value::Int64(1050)
    );
    v1.disconnect();
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// 3. Twin: FK integrity, distributions in tolerance, no personal copies.
// ---------------------------------------------------------------------------

#[test]
fn twin_preserves_relations_distributions_and_copies_no_personal_values() {
    let dir = temp_dir("twin-src");
    let dest = temp_dir("twin-dest");
    let db = VaziDb::open(&dir).unwrap();
    exec(
        &db,
        "CREATE TABLE authors (id BIGINT PRIMARY KEY, name TEXT, email TEXT, country TEXT, rating DOUBLE)",
    );
    exec(
        &db,
        "CREATE TABLE books (id BIGINT PRIMARY KEY, author_id BIGINT REFERENCES authors(id), title TEXT, pages BIGINT, price BIGINT CHECK (price >= 0), genre TEXT, in_print BOOLEAN, note TEXT)",
    );
    let countries = ["Egypt", "Egypt", "Egypt", "Jordan", "Morocco"];
    let genres = ["novel", "novel", "novel", "poetry", "history"];
    let mut original_personal: Vec<String> = Vec::new();
    {
        let mut s = db.session();
        for i in 1..=60i64 {
            let name = format!("Real Author Number {i}");
            let email = format!("real.author.{i}@private.example");
            original_personal.push(name.clone());
            original_personal.push(email.clone());
            s.execute(
                "INSERT INTO authors VALUES (?, ?, ?, ?, ?)",
                &[
                    Value::Int64(i),
                    Value::Text(name),
                    Value::Text(email),
                    Value::Text(countries[(i as usize) % countries.len()].into()),
                    Value::Float64(3.0 + (i % 20) as f64 / 10.0),
                ],
            )
            .unwrap();
        }
        for i in 1..=240i64 {
            let pages = 100 + (i * 37) % 500;
            // price strongly correlated with pages.
            let price = pages / 2 + (i * 13) % 20;
            let title = format!("A Very Real Book Title {i} With Words");
            original_personal.push(title.clone());
            let genre = if i % 60 == 0 {
                "rare-genre-x".to_string()
            } else {
                genres[(i as usize) % genres.len()].to_string()
            };
            s.execute(
                "INSERT INTO books VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                &[
                    Value::Int64(i),
                    Value::Int64((i * 7) % 60 + 1),
                    Value::Text(title),
                    Value::Int64(pages),
                    Value::Int64(price),
                    Value::Text(genre),
                    Value::Bool(i % 4 != 0),
                    if i % 5 == 0 {
                        Value::Null
                    } else {
                        Value::Text(format!("private note {i}"))
                    },
                ],
            )
            .unwrap();
        }
        s.disconnect();
    }

    let coordinator = EvolutionCoordinator::new(db.clone());
    let report = coordinator
        .generate_twin(
            &dest,
            &TwinOptions {
                seed: 7,
                epsilon_budget: 4.0,
                row_scale: 1.0,
                actor: "test".into(),
            },
        )
        .unwrap();

    // FK + constraint integrity.
    assert_eq!(report.integrity.fk_violations, 0, "{}", report.render());
    assert_eq!(
        report.integrity.total_violations(),
        0,
        "{}",
        report.render()
    );
    assert_eq!(report.rows_twin, 300);
    assert_eq!(report.rows_skipped, 0);
    // Privacy: budget respected, honest label, no copies.
    assert!(report.privacy.epsilon_spent <= report.privacy.epsilon_budget + 1e-9);
    assert!(report.privacy.guarantee_en.contains("NOT a formal"));
    assert_eq!(report.personal_values_copied, 0);
    assert_eq!(report.exact_rows_copied, 0);
    assert!(std::path::Path::new(&report.report_json_path).exists());

    // Distributions within stated tolerance: numeric mean within 20%
    // (or 0.35 source std), std within 40%, correlation preserved.
    for col in report.similarity.iter().filter(|c| c.mean_source.is_some()) {
        let (sm, tm, ss) = (
            col.mean_source.unwrap(),
            col.mean_twin.unwrap(),
            col.std_source.unwrap(),
        );
        assert!(
            (tm - sm).abs() <= (0.2 * sm.abs()).max(0.35 * ss),
            "{}.{} mean {sm} -> {tm} (std {ss})",
            col.table,
            col.column
        );
        let ts = col.std_twin.unwrap();
        if ss > 0.0 {
            assert!(
                (ts - ss).abs() / ss <= 0.4,
                "{}.{} std {ss} -> {ts}",
                col.table,
                col.column
            );
        }
    }
    assert!(
        report.correlation_divergence < 0.35,
        "correlation divergence {}",
        report.correlation_divergence
    );
    assert!(
        report.utility_score > 0.5,
        "utility {}",
        report.utility_score
    );

    // Open the twin: joins work, personal values absent (programmatic).
    let twin = VaziDb::open(&dest).unwrap();
    // Relations preserved: >=95% of books join to a parent (the rest
    // are epsilon noise on the FK null ratio; FK violations are 0).
    let joined = scalar(
        &twin,
        "SELECT COUNT(*) FROM books JOIN authors ON books.author_id = authors.id",
    );
    assert!(
        matches!(joined, Value::Int64(n) if n >= 228),
        "joined {joined:?}"
    );
    let mut s = twin.session();
    let emails = s.execute("SELECT email FROM authors", &[]).unwrap();
    for row in &emails.rows {
        if row[0] == Value::Null {
            continue; // epsilon noise on the null ratio
        }
        let email = vazi_sql::format_value(&row[0]);
        assert!(!original_personal.contains(&email), "copied {email}");
        assert!(email.contains("example.invalid"), "{email}");
    }
    let titles = s.execute("SELECT title FROM books", &[]).unwrap();
    for row in &titles.rows {
        assert!(!original_personal.contains(&vazi_sql::format_value(&row[0])));
    }
    s.disconnect();
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&dest);
}

// ---------------------------------------------------------------------------
// 4. Coordinator: serialization + approval gate + status.
// ---------------------------------------------------------------------------

#[test]
fn coordinator_serializes_and_requires_gate_approval() {
    let (dir, db) = gate_db("coord");
    let coordinator = EvolutionCoordinator::new(db.clone());
    let request = GateRequest::new(
        "add-tier",
        "add accounts.tier",
        GateChange::Sql(vec![
            "ALTER TABLE accounts ADD COLUMN tier TEXT DEFAULT 'basic'".into(),
        ]),
    );

    // Hold the evolution slot: concurrent attempts rejected clearly.
    let guard = coordinator.try_lock("test-holder").unwrap();
    let status = coordinator.status().unwrap();
    assert!(status.lock_holder.is_some());
    let err = coordinator.submit_gate(&request).unwrap_err();
    assert!(
        err.message.contains("already in progress"),
        "{}",
        err.message
    );
    // Same from another thread.
    let db2 = db.clone();
    let request2 = request.clone();
    let handle = std::thread::spawn(move || {
        EvolutionCoordinator::new(db2)
            .submit_gate(&request2)
            .map(|_| ())
            .map_err(|e| e.message)
    });
    assert!(handle.join().unwrap().is_err());
    drop(guard);

    // Activation without gate approval refused at every stage.
    assert!(coordinator.activate(&request).is_err());
    let evidence = coordinator.submit_gate(&request).unwrap();
    assert!(evidence.passed, "{}", evidence.render());
    assert!(coordinator.activate(&request).is_err());
    coordinator.approve("add-tier", "ibrahim").unwrap();
    coordinator.activate(&request).unwrap();

    let status = coordinator.status().unwrap();
    assert_eq!(status.registered_clients, 1);
    assert!(status.dependency_edges >= 2);
    assert_eq!(status.evidence_passed, 1);
    assert_eq!(status.approvals_pending, 0);
    assert!(status.lock_holder.is_none());
    assert!(status.render().contains("منسّق التطوّر"));
    assert!(status.to_json().contains("\"registered_clients\":1"));
    // Operation log is ordered.
    let seqs: Vec<u64> = status.recent_operations.iter().map(|o| o.seq).collect();
    let mut sorted = seqs.clone();
    sorted.sort();
    assert_eq!(seqs, sorted);
    let _ = std::fs::remove_dir_all(&dir);
}
