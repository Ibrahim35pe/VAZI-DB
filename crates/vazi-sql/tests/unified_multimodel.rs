//! Unified multi-model proof (wave-2 workstream F): ONE SQL statement
//! combining relational columns, JSON document fields, graph traversal,
//! vector similarity and geospatial distance/filter over one engine,
//! plus transactional consistency (rollback removes writes in every
//! model at once). Geo SQL scalars live in `src/geo.rs`.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use vazi_sql::{Session, VaziDb};
use vazi_types::Value;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_db(tag: &str) -> (PathBuf, Arc<VaziDb>) {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("vazi-unified-{tag}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = VaziDb::open(&dir).unwrap();
    (dir, db)
}

fn as_f64(v: &Value) -> f64 {
    match v {
        Value::Float64(x) => *x,
        Value::Float32(x) => *x as f64,
        Value::Int64(x) => *x as f64,
        other => panic!("expected number, got {other:?}"),
    }
}

fn seed(s: &mut Session) {
    // One table carrying every model: relational (name/city/rating),
    // document (doc JSONB), vector (embedding), geo (home).
    s.execute(
        "CREATE TABLE places (id BIGINT PRIMARY KEY, name TEXT, city TEXT, \
         rating BIGINT, doc JSONB, embedding VECTOR(3), home GEO)",
        &[],
    )
    .unwrap();
    // Graph model: recommendation edges between places.
    s.execute("CREATE TABLE edges (src BIGINT, dst BIGINT)", &[])
        .unwrap();
    // Cairo centre = (30.0444, 31.2357). Taste vector = [1,0,0].
    let rows = [
        // id, name, rating, kind, embedding, home
        (1, "anchor", 5, "cafe", "[1,0,0]", "30.0444,31.2357"),
        (
            2,
            "near-similar-cafe",
            5,
            "cafe",
            "[0.95,0.05,0]",
            "30.05,31.24",
        ), // ~0.7km
        (
            3,
            "near-dissimilar-cafe",
            5,
            "cafe",
            "[0,1,0]",
            "30.05,31.24",
        ),
        (
            4,
            "far-similar-cafe",
            5,
            "cafe",
            "[0.99,0.01,0]",
            "31.2001,29.9187",
        ), // Alexandria
        (
            5,
            "near-similar-restaurant",
            5,
            "restaurant",
            "[0.97,0.03,0]",
            "30.05,31.24",
        ),
        (
            6,
            "near-similar-cafe-lowrated",
            2,
            "cafe",
            "[0.96,0.04,0]",
            "30.05,31.24",
        ),
        (
            7,
            "near-similar-cafe-unconnected",
            5,
            "cafe",
            "[0.98,0.02,0]",
            "30.05,31.24",
        ),
        (8, "two-hops-cafe", 4, "cafe", "[0.9,0.1,0]", "30.06,31.25"), // ~2.3km
    ];
    for (id, name, rating, kind, emb, home) in rows {
        s.execute(
            &format!(
                "INSERT INTO places VALUES ({id}, '{name}', 'cairo', {rating}, \
                 '{{\"kind\":\"{kind}\",\"tags\":[\"wifi\"]}}', '{emb}', '{home}')"
            ),
            &[],
        )
        .unwrap();
    }
    // anchor -> 2,3,4,5,6 ; 2 -> 8 (two hops). 7 is unconnected.
    s.execute(
        "INSERT INTO edges VALUES (1,2),(1,3),(1,4),(1,5),(1,6),(2,8)",
        &[],
    )
    .unwrap();
}

const UNIFIED_SQL: &str = "\
SELECT p.id, p.name, p.doc ->> 'kind' AS kind, \
       cosine_similarity(p.embedding, '[1,0,0]') AS sim, \
       geo_distance_km(p.home, geo_point(30.0444, 31.2357)) AS km, \
       g.depth \
FROM places p \
JOIN graph_traverse('edges', 'src', 'dst', 1, 2) g ON g.node = p.id \
WHERE p.id <> 1 \
  AND p.rating >= 4 \
  AND p.doc ->> 'kind' = 'cafe' \
  AND cosine_similarity(p.embedding, '[1,0,0]') > 0.8 \
  AND geo_within_km(p.home, 30.0444, 31.2357, 25.0) \
ORDER BY sim DESC";

#[test]
fn geo_sql_scalars() {
    let (_dir, db) = temp_db("geo");
    let mut s = db.session();
    let one = |s: &mut Session, sql: &str| s.execute(sql, &[]).unwrap().rows[0][0].clone();

    let d = as_f64(&one(
        &mut s,
        "SELECT geo_distance_km(geo_point(30.0444, 31.2357), geo_point(31.2001, 29.9187))",
    ));
    assert!((175.0..185.0).contains(&d), "Cairo-Alexandria {d} km");
    // 4-number form agrees.
    let d2 = as_f64(&one(
        &mut s,
        "SELECT geo_distance_km(30.0444, 31.2357, 31.2001, 29.9187)",
    ));
    assert!((d - d2).abs() < 1e-9);
    assert_eq!(
        one(&mut s, "SELECT geo_lat(geo_point(30.0444, 31.2357))"),
        Value::Float64(30.0444)
    );
    assert_eq!(
        one(
            &mut s,
            "SELECT geo_within_km('30.05,31.24', 30.0444, 31.2357, 5.0)"
        ),
        Value::Bool(true)
    );
    assert_eq!(
        one(
            &mut s,
            "SELECT geo_within_km('31.2001,29.9187', 30.0444, 31.2357, 5.0)"
        ),
        Value::Bool(false)
    );
    assert_eq!(
        one(
            &mut s,
            "SELECT geo_in_bbox(geo_point(30.0444, 31.2357), 29.0, 30.0, 32.0, 33.0)"
        ),
        Value::Bool(true)
    );
    // NULL propagates; invalid coordinates error, never clamp.
    assert_eq!(
        one(&mut s, "SELECT geo_distance_km(NULL, geo_point(0, 0))"),
        Value::Null
    );
    assert!(s.execute("SELECT geo_point(91, 0)", &[]).is_err());
    assert!(s
        .execute("SELECT geo_within_km('30,31', 30, 31, -1)", &[])
        .is_err());
}

#[test]
fn one_query_joins_relational_json_graph_vector_geo() {
    let (_dir, db) = temp_db("unified");
    let mut s = db.session();
    seed(&mut s);

    let result = s.execute(UNIFIED_SQL, &[]).unwrap();
    let ids: Vec<i64> = result
        .rows
        .iter()
        .map(|r| match r[0] {
            Value::Int64(id) => id,
            ref other => panic!("{other:?}"),
        })
        .collect();
    // Only 2 (1 hop) and 8 (2 hops) satisfy ALL models at once:
    // 3 fails vector, 4 fails geo, 5 fails JSON kind, 6 fails
    // relational rating, 7 fails graph reachability.
    assert_eq!(ids, vec![2, 8], "rows: {:?}", result.rows);
    // JSON field, similarity, distance and graph depth all present.
    assert_eq!(result.rows[0][2], Value::Text("cafe".into()));
    assert!(as_f64(&result.rows[0][3]) > 0.99);
    let km = as_f64(&result.rows[0][4]);
    assert!((0.3..1.5).contains(&km), "km {km}");
    assert_eq!(result.rows[0][5], Value::Int64(1));
    assert_eq!(result.rows[1][5], Value::Int64(2));

    // Same composition with a bbox geo filter instead of radius.
    let bbox_sql = UNIFIED_SQL.replace(
        "geo_within_km(p.home, 30.0444, 31.2357, 25.0)",
        "geo_in_bbox(p.home, 29.9, 31.1, 30.2, 31.4)",
    );
    let result = s.execute(&bbox_sql, &[]).unwrap();
    assert_eq!(result.rows.len(), 2, "bbox rows: {:?}", result.rows);
}

#[test]
fn rollback_removes_writes_in_every_model() {
    let (_dir, db) = temp_db("rollback");
    let mut s = db.session();
    seed(&mut s);
    let count = |s: &mut Session, sql: &str| match s.execute(sql, &[]).unwrap().rows[0][0] {
        Value::Int64(n) => n,
        ref other => panic!("{other:?}"),
    };
    assert_eq!(count(&mut s, "SELECT COUNT(*) FROM places"), 8);
    assert_eq!(count(&mut s, "SELECT COUNT(*) FROM edges"), 6);

    // One transaction touching every model: relational+JSON+vector+geo
    // row, a graph edge, and a JSON document update.
    s.execute("BEGIN", &[]).unwrap();
    s.execute(
        "INSERT INTO places VALUES (9, 'tx-cafe', 'cairo', 5, \
         '{\"kind\":\"cafe\"}', '[1,0,0]', '30.0444,31.2357')",
        &[],
    )
    .unwrap();
    s.execute("INSERT INTO edges VALUES (1, 9)", &[]).unwrap();
    s.execute(
        "UPDATE places SET doc = jsonb_set(doc, '{kind}', '\"closed\"') WHERE id = 2",
        &[],
    )
    .unwrap();
    // Visible inside the transaction (unified query now finds 9 first).
    let inside = s.execute(UNIFIED_SQL, &[]).unwrap();
    assert_eq!(inside.rows[0][0], Value::Int64(9), "{:?}", inside.rows);
    s.execute("ROLLBACK", &[]).unwrap();

    // Everything is gone / restored, in every model.
    assert_eq!(count(&mut s, "SELECT COUNT(*) FROM places"), 8);
    assert_eq!(count(&mut s, "SELECT COUNT(*) FROM edges"), 6);
    let after = s.execute(UNIFIED_SQL, &[]).unwrap();
    let ids: Vec<i64> = after
        .rows
        .iter()
        .map(|r| match r[0] {
            Value::Int64(id) => id,
            ref other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(ids, vec![2, 8], "rollback must restore doc kind of 2 too");

    // And COMMIT makes the same multi-model write durable as a unit.
    s.execute("BEGIN", &[]).unwrap();
    s.execute(
        "INSERT INTO places VALUES (9, 'tx-cafe', 'cairo', 5, \
         '{\"kind\":\"cafe\"}', '[1,0,0]', '30.0444,31.2357')",
        &[],
    )
    .unwrap();
    s.execute("INSERT INTO edges VALUES (1, 9)", &[]).unwrap();
    s.execute("COMMIT", &[]).unwrap();
    let committed = s.execute(UNIFIED_SQL, &[]).unwrap();
    assert_eq!(committed.rows[0][0], Value::Int64(9));
}
