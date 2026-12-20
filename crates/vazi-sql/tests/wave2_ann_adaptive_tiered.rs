//! Wave 2 workstream C: vector ANN (IVF) recall/latency + SQL
//! surface + DML maintenance, adaptive indexing (recommend-only by
//! default, auto-create only when enabled), and SQL-level tiered
//! storage (classify, demote cold table, transparent reads,
//! promotion on access, restart correctness).

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use vazi_sql::ann::{exact_search, recall_at_k, AnnMetric, IvfIndex};
use vazi_sql::{AdaptiveConfig, Session, Tier, TierPolicy, VaziDb};
use vazi_storage::codec::XorShift64;
use vazi_types::Value;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_db(tag: &str) -> (PathBuf, Arc<VaziDb>) {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("vazi-wave2-{tag}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = VaziDb::open(&dir).unwrap();
    (dir, db)
}

fn ids(result: &vazi_sql::QueryResult) -> Vec<i64> {
    result
        .rows
        .iter()
        .map(|row| match row[0] {
            Value::Int64(id) => id,
            ref other => panic!("expected id, got {other:?}"),
        })
        .collect()
}

// ---------------------------------------------------------------- ANN bench

#[test]
fn ivf_recall_and_latency_on_clustered_dataset() {
    // 20k vectors, dim 32, 64 gaussian clusters — the shape of real
    // embedding collections (clustered), where IVF is meant to work.
    let dim = 32;
    let clusters = 64;
    let n = 20_000usize;
    let mut rng = XorShift64::new(0xC0FFEE);
    let centers: Vec<Vec<f32>> = (0..clusters)
        .map(|_| {
            (0..dim)
                .map(|_| (rng.next_gaussian() * 2.0) as f32)
                .collect()
        })
        .collect();
    let entries: Vec<(u64, Vec<f32>)> = (0..n)
        .map(|i| {
            let center = &centers[i % clusters];
            let vector = center
                .iter()
                .map(|c| c + (rng.next_gaussian() * 0.7) as f32)
                .collect();
            (i as u64, vector)
        })
        .collect();
    let queries: Vec<Vec<f32>> = (0..50)
        .map(|i| {
            let center = &centers[(i * 7) % clusters];
            center
                .iter()
                .map(|c| c + (rng.next_gaussian() * 0.7) as f32)
                .collect()
        })
        .collect();

    let build_started = Instant::now();
    let index = IvfIndex::train(&entries, 64, AnnMetric::L2, 42);
    let build_ms = build_started.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(index.centroids.len(), 64);

    for nprobe in [1usize, 4, 8, 16] {
        let mut recall_sum = 0.0;
        let mut examined_sum = 0usize;
        let ann_started = Instant::now();
        let mut ann_results = Vec::new();
        for query in &queries {
            let (result, examined) = index.search(query, 10, nprobe);
            examined_sum += examined;
            ann_results.push(result);
        }
        let ann_ms = ann_started.elapsed().as_secs_f64() * 1000.0 / queries.len() as f64;
        let exact_started = Instant::now();
        for (query, ann) in queries.iter().zip(&ann_results) {
            let exact = exact_search(&entries, query, 10, AnnMetric::L2);
            recall_sum += recall_at_k(ann, &exact);
        }
        let exact_ms = exact_started.elapsed().as_secs_f64() * 1000.0 / queries.len() as f64;
        let recall = recall_sum / queries.len() as f64;
        eprintln!(
            "IVF bench: n={n} dim={dim} lists=64 nprobe={nprobe} recall@10={recall:.3} \
             candidates/query={} ann={ann_ms:.3}ms/query exact={exact_ms:.3}ms/query build={build_ms:.0}ms",
            examined_sum / queries.len()
        );
        if nprobe == 8 {
            assert!(recall >= 0.8, "recall@10 at nprobe=8 was {recall:.3}");
            assert!(
                examined_sum / queries.len() < n / 4,
                "ANN must examine a small fraction of the corpus"
            );
        }
        if nprobe == 16 {
            assert!(recall >= 0.9, "recall@10 at nprobe=16 was {recall:.3}");
        }
    }
    // Determinism: same seed + data trains identical centroids.
    let again = IvfIndex::train(&entries[..2000], 16, AnnMetric::L2, 42);
    let twice = IvfIndex::train(&entries[..2000], 16, AnnMetric::L2, 42);
    assert_eq!(again.centroids, twice.centroids);
}

// ---------------------------------------------------------------- ANN SQL

fn vector_literal(v: &[f32]) -> String {
    let parts: Vec<String> = v.iter().map(|x| format!("{x:.4}")).collect();
    format!("[{}]", parts.join(","))
}

#[test]
fn ann_sql_surface_dml_maintenance_and_persistence() {
    let (dir, db) = temp_db("ann-sql");
    let dim = 8;
    let clusters = 16;
    let mut rng = XorShift64::new(1234);
    let centers: Vec<Vec<f32>> = (0..clusters)
        .map(|_| {
            (0..dim)
                .map(|_| (rng.next_gaussian() * 3.0) as f32)
                .collect()
        })
        .collect();
    let mut session = db.session();
    session
        .execute(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT, embedding VECTOR(8))",
            &[],
        )
        .unwrap();
    let n = 3200;
    let mut batch: Vec<String> = Vec::new();
    for i in 0..n {
        let center = &centers[i % clusters];
        let vector: Vec<f32> = center
            .iter()
            .map(|c| c + (rng.next_gaussian() * 0.5) as f32)
            .collect();
        batch.push(format!("({i}, 'item-{i}', '{}')", vector_literal(&vector)));
        if batch.len() == 400 {
            session
                .execute(
                    &format!("INSERT INTO items VALUES {}", batch.join(",")),
                    &[],
                )
                .unwrap();
            batch.clear();
        }
    }
    session
        .execute(
            "CREATE INDEX items_emb_ivf ON items USING ivfflat (embedding) WITH (lists = 32, metric = 'l2')",
            &[],
        )
        .unwrap();
    let query = vector_literal(&centers[3]);
    let exact = session
        .execute(
            &format!("SELECT id FROM vector_search('items', 'embedding', '{query}', 10, 'l2')"),
            &[],
        )
        .unwrap();
    let exact_ids = ids(&exact);
    assert_eq!(exact_ids.len(), 10);

    // ANN via the dedicated function, nprobe=8 of 32 lists.
    let ann = session
        .execute(
            &format!(
                "SELECT id, distance FROM vector_search_ann('items', 'embedding', '{query}', 10, 'l2', 8)"
            ),
            &[],
        )
        .unwrap();
    let ann_ids = ids(&ann);
    let overlap = ann_ids.iter().filter(|id| exact_ids.contains(id)).count();
    eprintln!("ANN SQL: exact {exact_ids:?} ann {ann_ids:?} overlap {overlap}/10");
    assert!(
        overlap >= 8,
        "ANN overlap {overlap}/10, exact {exact_ids:?} ann {ann_ids:?}"
    );
    // Distances are exact re-ranked and ascending.
    let distances: Vec<f64> = ann
        .rows
        .iter()
        .map(|r| match r[1] {
            Value::Float64(d) => d,
            ref other => panic!("distance {other:?}"),
        })
        .collect();
    assert!(distances.windows(2).all(|w| w[0] <= w[1]));

    // 6-arg vector_search form = same ANN path.
    let ann2 = session
        .execute(
            &format!("SELECT id FROM vector_search('items', 'embedding', '{query}', 10, 'l2', 8)"),
            &[],
        )
        .unwrap();
    assert_eq!(ids(&ann2), ann_ids);

    // Persisted assignments exist and cover every row.
    let info =
        vazi_sql::ann::ann_info(&db, "items", "embedding").expect("ann assignments persisted");
    eprintln!("ANN persisted: {info:?}");
    assert_eq!(info.lists, 32);
    assert_eq!(info.assigned_rows, n as u64);

    // DML maintenance: insert the exact query vector -> nearest hit.
    session
        .execute(
            &format!("INSERT INTO items VALUES (99999, 'planted', '{query}')"),
            &[],
        )
        .unwrap();
    let after_insert = session
        .execute(
            &format!(
                "SELECT id FROM vector_search_ann('items', 'embedding', '{query}', 5, 'l2', 8)"
            ),
            &[],
        )
        .unwrap();
    assert_eq!(
        ids(&after_insert)[0],
        99999,
        "inserted vector must be found by ANN"
    );
    // Delete it -> gone from ANN results.
    session
        .execute("DELETE FROM items WHERE id = 99999", &[])
        .unwrap();
    let after_delete = session
        .execute(
            &format!(
                "SELECT id FROM vector_search_ann('items', 'embedding', '{query}', 10, 'l2', 8)"
            ),
            &[],
        )
        .unwrap();
    assert!(!ids(&after_delete).contains(&99999));

    // Metric mismatch with the index is an error, like exact search.
    assert!(session
        .execute(
            &format!(
                "SELECT id FROM vector_search_ann('items', 'embedding', '{query}', 5, 'cosine', 4)"
            ),
            &[],
        )
        .is_err());
    // nprobe validation.
    assert!(session
        .execute(
            &format!(
                "SELECT id FROM vector_search_ann('items', 'embedding', '{query}', 5, 'l2', 0)"
            ),
            &[],
        )
        .is_err());

    // Restart: persisted assignments reload, ANN still answers.
    drop(session);
    drop(db);
    let db = VaziDb::open(&dir).unwrap();
    let mut session = db.session();
    let after_restart = session
        .execute(
            &format!(
                "SELECT id FROM vector_search_ann('items', 'embedding', '{query}', 10, 'l2', 8)"
            ),
            &[],
        )
        .unwrap();
    let overlap = ids(&after_restart)
        .iter()
        .filter(|id| exact_ids.contains(id))
        .count();
    assert!(overlap >= 8, "after restart overlap {overlap}/10");
    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------- adaptive

fn seed_orders(session: &mut Session, rows: i64) {
    session
        .execute(
            "CREATE TABLE orders (id BIGINT PRIMARY KEY, customer_id BIGINT, status TEXT, total BIGINT)",
            &[],
        )
        .unwrap();
    let mut batch: Vec<String> = Vec::new();
    for i in 0..rows {
        batch.push(format!(
            "({i}, {}, '{}', {})",
            i % 97,
            if i % 3 == 0 { "open" } else { "closed" },
            i * 10
        ));
        if batch.len() == 500 {
            session
                .execute(
                    &format!("INSERT INTO orders VALUES {}", batch.join(",")),
                    &[],
                )
                .unwrap();
            batch.clear();
        }
    }
    if !batch.is_empty() {
        session
            .execute(
                &format!("INSERT INTO orders VALUES {}", batch.join(",")),
                &[],
            )
            .unwrap();
    }
}

fn index_names(db: &VaziDb) -> Vec<String> {
    db.catalog_snapshot()
        .indexes
        .iter()
        .map(|i| i.name.clone())
        .collect()
}

#[test]
fn adaptive_indexing_recommend_only_by_default() {
    let (dir, db) = temp_db("adaptive-off");
    let mut session = db.session();
    seed_orders(&mut session, 2000);
    // Repeated filtered queries with the advisor OFF (default):
    // tracked + recommended, but nothing is created.
    for i in 0..10 {
        session
            .execute(
                &format!("SELECT id FROM orders WHERE customer_id = {}", i % 97),
                &[],
            )
            .unwrap();
    }
    assert!(
        !index_names(&db).iter().any(|n| n.starts_with("vazi_auto_")),
        "default must be recommend-only, indexes: {:?}",
        index_names(&db)
    );
    let recommendations = db.adaptive_recommendations(&AdaptiveConfig {
        threshold: 10,
        min_rows: 100,
        ..AdaptiveConfig::default()
    });
    eprintln!("recommendations (advisor off): {recommendations:?}");
    assert!(
        recommendations
            .iter()
            .any(|r| r.table == "orders" && r.column == "customer_id"),
        "customer_id must be recommended: {recommendations:?}"
    );
    assert_eq!(db.adaptive_stats().auto_created.len(), 0);
    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn adaptive_indexing_auto_creates_when_enabled_and_planner_uses_it() {
    let (dir, db) = temp_db("adaptive-on");
    let mut session = db.session();
    seed_orders(&mut session, 2000);
    session.execute("SET adaptive_indexing = on", &[]).unwrap();
    session
        .execute("SET adaptive_index_threshold = 9", &[])
        .unwrap();
    session
        .execute("SET adaptive_index_cooldown = 0", &[])
        .unwrap();
    session
        .execute("SET adaptive_index_min_rows = 100", &[])
        .unwrap();
    // eq score 3 per query: threshold 9 crossed on the 3rd query.
    for i in 0..6 {
        let result = session
            .execute(
                &format!("SELECT id FROM orders WHERE customer_id = {}", i % 97),
                &[],
            )
            .unwrap();
        assert!(!result.rows.is_empty());
    }
    let names = index_names(&db);
    eprintln!("indexes after adaptive run: {names:?}");
    assert!(
        names.iter().any(|n| n == "vazi_auto_orders_customer_id"),
        "auto index must exist: {names:?}"
    );
    assert_eq!(
        db.adaptive_stats().auto_created,
        vec!["vazi_auto_orders_customer_id".to_string()]
    );
    // Subsequent query uses it (planner-visible).
    let plan = session
        .execute("EXPLAIN SELECT id FROM orders WHERE customer_id = 42", &[])
        .unwrap();
    let plan_text = format!("{:?}", plan.rows);
    eprintln!("plan: {plan_text}");
    assert!(
        plan_text.contains("using vazi_auto_orders_customer_id"),
        "plan must use the auto index: {plan_text}"
    );
    // Results stay correct through the index.
    let via_index = session
        .execute("SELECT COUNT(*) FROM orders WHERE customer_id = 42", &[])
        .unwrap();
    assert!(matches!(via_index.rows[0][0], Value::Int64(n) if n > 0));
    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn adaptive_indexing_disabled_session_never_creates() {
    let (dir, db) = temp_db("adaptive-disabled");
    let mut session = db.session();
    seed_orders(&mut session, 2000);
    // Explicitly off + tiny threshold: still nothing.
    session.execute("SET adaptive_indexing = off", &[]).unwrap();
    session
        .execute("SET adaptive_index_threshold = 1", &[])
        .unwrap();
    session
        .execute("SET adaptive_index_min_rows = 1", &[])
        .unwrap();
    for i in 0..10 {
        session
            .execute(
                &format!("SELECT id FROM orders WHERE status = 'open' AND total > {i}"),
                &[],
            )
            .unwrap();
    }
    assert!(
        !index_names(&db).iter().any(|n| n.starts_with("vazi_auto_")),
        "disabled advisor created an index: {:?}",
        index_names(&db)
    );
    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------- tiered SQL

#[test]
fn tiered_storage_sql_classify_demote_promote_restart() {
    let (dir, db) = temp_db("tiered-sql");
    let mut session = db.session();
    session
        .execute(
            "CREATE TABLE archive (id BIGINT PRIMARY KEY, payload TEXT)",
            &[],
        )
        .unwrap();
    session
        .execute(
            "CREATE TABLE live (id BIGINT PRIMARY KEY, payload TEXT)",
            &[],
        )
        .unwrap();
    let payload = "historical archive payload that repeats ".repeat(10);
    let mut batch: Vec<String> = Vec::new();
    for i in 0..400 {
        batch.push(format!("({i}, '{payload} {i}')"));
    }
    session
        .execute(
            &format!("INSERT INTO archive VALUES {}", batch.join(",")),
            &[],
        )
        .unwrap();
    session
        .execute("INSERT INTO live VALUES (1, 'hot row')", &[])
        .unwrap();

    let policy = TierPolicy {
        warm_after_secs: 100,
        cold_after_secs: 1000,
    };
    let now = 1_900_000_000u64; // ahead of wall clock: statement hooks record wall-time access
                                // archive last touched long ago; live touched just now.
    db.record_table_access_at("archive", now - 5000);
    db.record_table_access_at("live", now - 5);
    let tiers = db.table_tiers(&policy, now);
    eprintln!("tiers before policy: {tiers:?}");
    assert_eq!(
        tiers.iter().find(|t| t.table == "archive").unwrap().tier,
        Tier::Cold
    );
    assert_eq!(
        tiers.iter().find(|t| t.table == "live").unwrap().tier,
        Tier::Hot
    );

    let report = db.apply_tier_policy(&policy, now, false).unwrap();
    eprintln!(
        "tier report: demoted {:?} ({} records), promoted {:?}",
        report.demoted_tables, report.demoted_records, report.promoted_tables
    );
    assert_eq!(report.demoted_tables, vec!["archive".to_string()]);
    assert!(report.demoted_records >= 400);
    let stats = db.tier_stats();
    eprintln!("tier stats: {stats:?}");
    assert!(stats.cold_records >= 400);
    assert!(
        stats.cold_stored_bytes * 2 < stats.cold_original_bytes,
        "cold compression: {stats:?}"
    );
    // Transparent reads while cold.
    let count = session
        .execute("SELECT COUNT(*) FROM archive", &[])
        .unwrap();
    assert!(matches!(count.rows[0][0], Value::Int64(400)));
    let one = session
        .execute("SELECT payload FROM archive WHERE id = 7", &[])
        .unwrap();
    assert!(format!("{:?}", one.rows[0][0]).contains("historical archive payload"));

    // Restart correctness with cold data on disk.
    drop(session);
    drop(db);
    let db = VaziDb::open(&dir).unwrap();
    assert!(db.tier_stats().cold_records >= 400);
    let mut session = db.session();
    let count = session
        .execute("SELECT COUNT(*) FROM archive", &[])
        .unwrap();
    assert!(matches!(count.rows[0][0], Value::Int64(400)));

    // Promotion on access with tiered_storage enabled.
    session.execute("SET tiered_storage = on", &[]).unwrap();
    session
        .execute("SELECT COUNT(*) FROM archive", &[])
        .unwrap();
    assert_eq!(
        db.tier_stats().cold_records,
        0,
        "access with tiered_storage=on must promote the table"
    );
    let count = session
        .execute("SELECT COUNT(*) FROM archive", &[])
        .unwrap();
    assert!(matches!(count.rows[0][0], Value::Int64(400)));
    drop(session);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
