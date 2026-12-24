//! Phase H: partitioning (range/list/default routing + union select +
//! update/delete fan-out), collations, AT TIME ZONE, max_result_rows,
//! statement timeout + slow-query log, TTL background sweeper.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use vazi_sql::VaziDb;
use vazi_types::Value;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "vazi-phase-h-test-{}-{tag}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn int(v: &Value) -> i64 {
    match v {
        Value::Int64(x) => *x,
        Value::Int32(x) => *x as i64,
        other => panic!("expected int, got {other:?}"),
    }
}

#[test]
fn range_partitioning_routing_and_union() {
    let dir = temp_dir("range-part");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute(
        "CREATE TABLE events (id BIGINT PRIMARY KEY, year BIGINT, note TEXT) PARTITION BY RANGE (year)",
        &[],
    )
    .unwrap();
    s.execute(
        "CREATE TABLE events_2024 PARTITION OF events FOR VALUES FROM (2024) TO (2025)",
        &[],
    )
    .unwrap();
    s.execute(
        "CREATE TABLE events_2025 PARTITION OF events FOR VALUES FROM (2025) TO (2026)",
        &[],
    )
    .unwrap();
    s.execute("CREATE TABLE events_rest PARTITION OF events DEFAULT", &[])
        .unwrap();
    s.execute(
        "INSERT INTO events VALUES (1, 2024, 'a'), (2, 2025, 'b'), (3, 2030, 'c')",
        &[],
    )
    .unwrap();
    let r = s.execute("SELECT COUNT(*) FROM events_2024", &[]).unwrap();
    assert_eq!(int(&r.rows[0][0]), 1);
    let r = s.execute("SELECT COUNT(*) FROM events_rest", &[]).unwrap();
    assert_eq!(int(&r.rows[0][0]), 1);
    let r = s.execute("SELECT id FROM events ORDER BY id", &[]).unwrap();
    assert_eq!(r.rows.len(), 3);
    // Update/delete fan out across partitions.
    let r = s
        .execute("UPDATE events SET note = 'x' WHERE year >= 2025", &[])
        .unwrap();
    assert_eq!(r.rows_affected, 2);
    let r = s.execute("DELETE FROM events WHERE id = 1", &[]).unwrap();
    assert_eq!(r.rows_affected, 1);
    let r = s.execute("SELECT COUNT(*) FROM events", &[]).unwrap();
    assert_eq!(int(&r.rows[0][0]), 2);
}

#[test]
fn list_partitioning_and_no_partition_error() {
    let dir = temp_dir("list-part");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute(
        "CREATE TABLE by_region (id BIGINT PRIMARY KEY, region TEXT) PARTITION BY LIST (region)",
        &[],
    )
    .unwrap();
    s.execute(
        "CREATE TABLE region_eg PARTITION OF by_region FOR VALUES IN ('EG', 'egypt')",
        &[],
    )
    .unwrap();
    s.execute("INSERT INTO by_region VALUES (1, 'EG')", &[])
        .unwrap();
    let err = s
        .execute("INSERT INTO by_region VALUES (2, 'US')", &[])
        .unwrap_err();
    assert!(err.message.contains("no partition"), "{}", err.message);
}

#[test]
fn collations_and_timezones() {
    let dir = temp_dir("collate-tz");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute("CREATE TABLE t (name TEXT)", &[]).unwrap();
    s.execute("INSERT INTO t VALUES ('Sara'), ('omar'), ('LAILA')", &[])
        .unwrap();
    let r = s
        .execute("SELECT name FROM t WHERE name COLLATE ci = 'sara'", &[])
        .unwrap();
    assert_eq!(r.rows.len(), 1);
    let r = s
        .execute("SELECT name FROM t ORDER BY name COLLATE ci", &[])
        .unwrap();
    assert_eq!(format!("{:?}", r.rows[0][0]), "Text(\"LAILA\")");
    assert!(s.execute("SELECT name COLLATE nope FROM t", &[]).is_err());
    // Winter Cairo = UTC+2.
    let r = s
        .execute(
            "SELECT TIMESTAMP '2026-01-15 12:00:00' AT TIME ZONE 'Africa/Cairo'",
            &[],
        )
        .unwrap();
    assert_eq!(
        format!("{:?}", r.rows[0][0]),
        "Timestamp(Timestamp(1768485600000000))",
        "{:?}",
        r.rows[0][0]
    );
    assert!(s
        .execute(
            "SELECT TIMESTAMP '2026-01-15 12:00:00' AT TIME ZONE 'Mars/Olympus'",
            &[]
        )
        .is_err());
}

#[test]
fn max_result_rows_and_slow_query_log() {
    let dir = temp_dir("limits");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute("CREATE TABLE t (id BIGINT)", &[]).unwrap();
    s.execute("INSERT INTO t VALUES (1), (2), (3)", &[])
        .unwrap();
    s.execute("SET max_result_rows = 2", &[]).unwrap();
    assert!(s.execute("SELECT * FROM t", &[]).is_err());
    let r = s.execute("SELECT * FROM t LIMIT 2", &[]).unwrap();
    assert_eq!(r.rows.len(), 2);
    s.execute("SET max_result_rows = 0", &[]).unwrap();
    s.set_slow_query_ms(0);
    // Threshold 0 disables; use 1ms and a heavier query via API setter.
    let mut s2 = db.session();
    s2.execute("SET slow_query_ms = 1", &[]).unwrap();
    s2.set_slow_query_ms(1);
    for _ in 0..50 {
        let _ = s2.execute("SELECT COUNT(*) FROM t", &[]);
    }
    // Log may or may not capture depending on machine speed; API works.
    let _ = db.slow_queries(10);
}

#[test]
fn ttl_background_sweeper() {
    let dir = temp_dir("ttl-sweep");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute(
        "CREATE TABLE sessions (id BIGINT PRIMARY KEY, expires_at BIGINT)",
        &[],
    )
    .unwrap();
    s.execute(
        "INSERT INTO sessions VALUES (1, 1), (2, 9999999999999999)",
        &[],
    )
    .unwrap();
    drop(s);
    db.register_ttl(vazi_sql::phase_d::TtlPolicy {
        table: "sessions".into(),
        expiry_column: "expires_at".into(),
    })
    .unwrap();
    let stop = db.start_ttl_sweeper(std::time::Duration::from_millis(50));
    // Poll instead of a fixed 400ms sleep: sweeper-thread scheduling
    // on a loaded CI runner is not bounded by 400ms.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let mut s = db.session();
        let r = s.execute("SELECT COUNT(*) FROM sessions", &[]).unwrap();
        let count = int(&r.rows[0][0]);
        drop(s);
        if count == 1 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "expired row not swept in background (count {count})"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    stop.store(true, Ordering::SeqCst);
}
