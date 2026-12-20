//! Phase 4+5 end-to-end: DDL creates immutable schema revisions with
//! stable identity, persisted in VAZI storage/WAL across reopen;
//! branches diff/merge; semantic transforms classify + apply.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use vazi_core::RevisionId;
use vazi_sql::schema::RevisionStatus;
use vazi_sql::transform::{
    classify, Classification, LossyPolicy, Representation, TType, TVal, TransformDef,
    TransformGraph,
};
use vazi_sql::VaziDb;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir =
        std::env::temp_dir().join(format!("vazi-schema-e2e-{}-{tag}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn ddl_creates_revisions_identity_survives_and_reopen_preserves() {
    let dir = temp_dir("revisions");
    let (price_field, price_canonical, rev_count) = {
        let db = VaziDb::open(&dir).unwrap();
        let mut s = db.session();
        s.execute(
            "CREATE TABLE products (id BIGINT PRIMARY KEY, name TEXT, price_cents BIGINT)",
            &[],
        )
        .unwrap();
        s.execute(
            "INSERT INTO products VALUES (1, 'pen', 150050), (2, 'book', 20000)",
            &[],
        )
        .unwrap();
        let r1 = db.active_schema_revision().unwrap();
        assert_eq!(r1.id, RevisionId(1));
        assert_eq!(r1.status, RevisionStatus::Active);
        let products = r1.table("products").unwrap();
        let price = products
            .fields
            .iter()
            .find(|f| f.name == "price_cents")
            .unwrap()
            .clone();

        // Rename: same FieldId + canonical, data untouched.
        s.execute(
            "ALTER TABLE products RENAME COLUMN price_cents TO price_minor",
            &[],
        )
        .unwrap();
        let r2 = db.active_schema_revision().unwrap();
        assert_eq!(r2.parent, Some(RevisionId(1)));
        let renamed = r2.field(price.field_id).unwrap().1;
        assert_eq!(renamed.name, "price_minor");
        assert_eq!(renamed.canonical_id, price.canonical_id);
        let diff = db.schema_diff(RevisionId(1), r2.id).unwrap();
        assert_eq!(diff.renamed_fields.len(), 1);
        assert!(diff.added_fields.is_empty() && diff.removed_fields.is_empty());
        let rows = s
            .execute("SELECT price_minor FROM products WHERE id = 1", &[])
            .unwrap();
        assert_eq!(format!("{:?}", rows.rows[0][0]), "Int64(150050)");

        // Type change: identity kept, transform_required flagged.
        s.execute(
            "ALTER TABLE products ALTER COLUMN price_minor TYPE DECIMAL(12,2)",
            &[],
        )
        .unwrap();
        let r3 = db.active_schema_revision().unwrap();
        let changed = r3.field(price.field_id).unwrap().1;
        assert_eq!(changed.canonical_id, price.canonical_id);
        assert!(changed.transform_required);
        let diff = db.schema_diff(r2.id, r3.id).unwrap();
        assert_eq!(diff.type_changed_fields.len(), 1);
        assert!(diff.type_changed_fields[0].transform_required);

        // Add + drop column: new id allocated, dropped retired w/ history.
        s.execute("ALTER TABLE products ADD COLUMN sku TEXT", &[])
            .unwrap();
        s.execute("ALTER TABLE products DROP COLUMN name", &[])
            .unwrap();
        let revs = db.schema_revisions();
        assert_eq!(revs.len(), 5);
        assert!(revs[..4]
            .iter()
            .all(|r| r.status == RevisionStatus::Retired));
        // Old revision still queryable metadata.
        let old = db.schema_revision(RevisionId(1)).unwrap();
        assert!(old
            .table("products")
            .unwrap()
            .fields
            .iter()
            .any(|f| f.name == "name"));
        (price.field_id, price.canonical_id, revs.len())
    };
    // Reopen: every revision preserved from storage/WAL.
    let db = VaziDb::open(&dir).unwrap();
    let revs = db.schema_revisions();
    assert_eq!(revs.len(), rev_count);
    let active = db.active_schema_revision().unwrap();
    let price = active.field(price_field).unwrap().1;
    assert_eq!(price.canonical_id, price_canonical);
    assert!(price.transform_required);
    let mut s = db.session();
    let rows = s
        .execute("SELECT sku FROM products WHERE id = 2", &[])
        .unwrap();
    assert_eq!(rows.rows.len(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn many_revisions_persist_beyond_one_page() {
    let dir = temp_dir("many");
    {
        let db = VaziDb::open(&dir).unwrap();
        let mut s = db.session();
        s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY)", &[])
            .unwrap();
        // 40 DDL revisions: catalog+history far exceeds one 8KB page,
        // exercising chunked blob persistence.
        for i in 0..40 {
            s.execute(&format!("ALTER TABLE t ADD COLUMN c{i} TEXT"), &[])
                .unwrap();
        }
        assert_eq!(db.schema_revisions().len(), 41);
    }
    let db = VaziDb::open(&dir).unwrap();
    assert_eq!(db.schema_revisions().len(), 41);
    assert_eq!(
        db.active_schema_revision()
            .unwrap()
            .table("t")
            .unwrap()
            .active_fields()
            .len(),
        41
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn branch_create_diff_merge_via_db() {
    let dir = temp_dir("branch");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute("CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT)", &[])
        .unwrap();
    let head = db.create_schema_branch("exp", None).unwrap();
    assert_eq!(head, RevisionId(1));
    // Main moves on; branch is still at revision 1 (metadata branch).
    s.execute("ALTER TABLE users ADD COLUMN age INT", &[])
        .unwrap();
    let diff = db
        .schema_diff(head, db.active_schema_revision().unwrap().id)
        .unwrap();
    assert_eq!(diff.added_fields.len(), 1);
    // Merging a branch already contained in main is a no-op success.
    let merged = db.merge_schema_branch("exp").unwrap();
    assert_eq!(merged, db.active_schema_revision().unwrap().id);
    // Branches persist across reopen.
    drop(s);
    drop(db);
    let db = VaziDb::open(&dir).unwrap();
    assert!(db.schema_branches().iter().any(|(n, _)| n == "exp"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn semantic_transform_for_type_changed_field() {
    // The transform a price_cents -> price DECIMAL change requires,
    // classified and applied through the graph.
    let dir = temp_dir("transform");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute(
        "CREATE TABLE products (id BIGINT PRIMARY KEY, price_cents BIGINT)",
        &[],
    )
    .unwrap();
    let rev = db.active_schema_revision().unwrap();
    let price = rev
        .table("products")
        .unwrap()
        .fields
        .iter()
        .find(|f| f.name == "price_cents")
        .unwrap()
        .clone();
    let canon = price.canonical_id;

    let mut graph = TransformGraph::new();
    let class = graph
        .add_transform(
            TransformDef::new(
                "cents_to_decimal",
                Representation::new("price_cents", canon, TType::Int),
                Representation::new("price", canon, TType::Decimal),
                "decimal(price_cents) / 100",
                Some("to_int_exact(price * 100)"),
            )
            .unwrap(),
        )
        .unwrap();
    assert_eq!(class, Classification::Lossless);
    let path = graph.find_path("price_cents", "price").unwrap();
    assert!(path
        .apply(&TVal::Int(150_050))
        .unwrap()
        .semantically_equal(&TVal::Decimal(
            vazi_types::Decimal::parse("1500.50").unwrap()
        )));

    // Lossy name split needs an explicit policy.
    let lossy = TransformDef::new(
        "first_name",
        Representation::new("full_name", canon, TType::Text),
        Representation::new("first_name", canon, TType::Text),
        "split_first(full_name, ' ')",
        Some("first_name"),
    )
    .unwrap();
    assert_eq!(classify(&lossy, &[]).classification, Classification::Lossy);
    assert!(graph.add_transform(lossy.clone()).is_err());
    assert!(graph
        .add_transform(lossy.with_lossy_policy(LossyPolicy::RetainOriginal))
        .is_ok());
    let _ = std::fs::remove_dir_all(&dir);
}
