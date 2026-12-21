//! Regression tests for the index/snapshot race (engineering review
//! 2026-12-20, §1): the B+Tree reflects the latest committed state, so
//! deciding "this snapshot may use the index" and then scanning the
//! tree must be atomic with respect to concurrent commits. Otherwise a
//! commit landing between the check and the scan can remove the key of
//! a row that is still visible to the reader's MVCC snapshot (visible
//! row hidden), or add a key whose visible version does not match.
//!
//! All interleavings here are orchestrated with barriers/channels —
//! no sleeps. The stress test asserts an invariant that must hold for
//! every interleaving: within one statement (one snapshot), an
//! index-predicate count and a sequential-scan count agree.

use std::path::PathBuf;
use std::sync::{mpsc, Arc, Barrier};
use vazi_sql::{format_value, Session, VaziDb};
use vazi_types::Value;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("vazi-idxsnap-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn open(name: &str) -> (Arc<VaziDb>, Session) {
    let db = VaziDb::open(&temp_dir(name)).unwrap();
    let session = db.session();
    (db, session)
}

fn seed(s: &mut Session) {
    s.execute(
        "CREATE TABLE people (id BIGINT PRIMARY KEY, age BIGINT)",
        &[],
    )
    .unwrap();
    s.execute("CREATE INDEX idx_people_age ON people (age)", &[])
        .unwrap();
    s.execute("INSERT INTO people VALUES (1, 30)", &[]).unwrap();
}

fn count_age(s: &mut Session, age: i64) -> i64 {
    let r = s
        .execute(
            "SELECT COUNT(*) FROM people WHERE age = ?",
            &[Value::Int64(age)],
        )
        .unwrap();
    match r.rows[0][0] {
        Value::Int64(n) => n,
        ref other => panic!("count: {other:?}"),
    }
}

fn plan_text(s: &mut Session, sql: &str) -> String {
    let r = s.execute(sql, &[]).unwrap();
    r.rows
        .iter()
        .flat_map(|row| row.iter().map(format_value))
        .collect::<Vec<_>>()
        .join("\n")
}

/// A row inserted by a still-open transaction must not appear through
/// the index for a concurrent reader; after commit it must appear for
/// a fresh snapshot, while an older RR snapshot still must not see it.
#[test]
fn uncommitted_insert_invisible_via_index_committed_visible() {
    let (db, mut setup) = open("uncommitted");
    seed(&mut setup);
    // Prove the age predicate really is served by the index when the
    // snapshot is current (otherwise this test would prove nothing).
    let plan = plan_text(&mut setup, "EXPLAIN SELECT id FROM people WHERE age = 30");
    assert!(
        plan.contains("Index") && plan.contains("idx_people_age"),
        "{plan}"
    );

    let (inserted_tx, inserted_rx) = mpsc::channel::<()>();
    let (commit_tx, commit_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<()>();
    let writer_db = db.clone();
    let writer = std::thread::spawn(move || {
        let mut w = writer_db.session();
        w.execute("BEGIN", &[]).unwrap();
        w.execute("INSERT INTO people VALUES (2, 30)", &[]).unwrap();
        inserted_tx.send(()).unwrap();
        commit_rx.recv().unwrap();
        w.execute("COMMIT", &[]).unwrap();
        done_tx.send(()).unwrap();
    });

    // Older snapshot, opened before the writer commits.
    let mut rr = db.session();
    rr.execute("BEGIN ISOLATION LEVEL REPEATABLE READ", &[])
        .unwrap();
    assert_eq!(count_age(&mut rr, 30), 1);

    inserted_rx.recv().unwrap();
    // Concurrent reader, fresh RC statement: uncommitted row invisible
    // through the index predicate (and in a plain scan).
    let mut rc = db.session();
    assert_eq!(count_age(&mut rc, 30), 1, "dirty read via index");
    assert_eq!(count_age(&mut rr, 30), 1, "dirty read in old snapshot");

    commit_tx.send(()).unwrap();
    done_rx.recv().unwrap();
    writer.join().unwrap();

    // Committed: fresh snapshot sees it via the index; the older RR
    // snapshot still must not.
    assert_eq!(count_age(&mut rc, 30), 2, "committed row must appear");
    assert_eq!(count_age(&mut rr, 30), 1, "old snapshot must not see it");
    rr.execute("COMMIT", &[]).unwrap();
    assert_eq!(count_age(&mut rr, 30), 2);
}

/// A row visible to an older snapshot must stay visible through an
/// index predicate even after a concurrent commit updates its indexed
/// key away (and, in a second round, deletes it). This is the
/// "visible row hidden" half of the race.
#[test]
fn old_snapshot_still_sees_row_updated_away_and_deleted() {
    let (db, mut setup) = open("visible-hidden");
    seed(&mut setup);

    for (round, write_sql) in [
        (1, "UPDATE people SET age = 31 WHERE id = 1"),
        (2, "DELETE FROM people WHERE id = 1"),
    ] {
        if round == 2 {
            setup
                .execute("UPDATE people SET age = 30 WHERE id = 1", &[])
                .unwrap();
        }
        let (ready_tx, ready_rx) = mpsc::channel::<()>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let (done_tx, done_rx) = mpsc::channel::<()>();
        let writer_db = db.clone();
        let write_sql = write_sql.to_string();
        let writer = std::thread::spawn(move || {
            let mut w = writer_db.session();
            ready_tx.send(()).unwrap();
            go_rx.recv().unwrap();
            w.execute(&write_sql, &[]).unwrap();
            done_tx.send(()).unwrap();
        });

        let mut rr = db.session();
        rr.execute("BEGIN ISOLATION LEVEL REPEATABLE READ", &[])
            .unwrap();
        assert_eq!(count_age(&mut rr, 30), 1, "round {round} setup");

        ready_rx.recv().unwrap();
        go_tx.send(()).unwrap();
        done_rx.recv().unwrap();
        writer.join().unwrap();

        // Snapshot predates the commit: age=30 row is still visible,
        // age=31 must not appear. Index predicate and expression
        // (sequential) predicate must agree.
        assert_eq!(
            count_age(&mut rr, 30),
            1,
            "round {round}: visible row hidden from old snapshot"
        );
        assert_eq!(count_age(&mut rr, 31), 0, "round {round}");
        let r = rr
            .execute("SELECT COUNT(*) FROM people WHERE age + 0 = 30", &[])
            .unwrap();
        assert_eq!(r.rows[0][0], Value::Int64(1), "round {round} seq scan");
        rr.execute("COMMIT", &[]).unwrap();

        // Fresh snapshot sees the committed state.
        let mut rc = db.session();
        assert_eq!(count_age(&mut rc, 30), 0, "round {round} fresh");
        if round == 1 {
            assert_eq!(count_age(&mut rc, 31), 1, "round {round} fresh");
        }
    }
}

/// Under concurrent commits that keep moving rows in and out of the
/// indexed key, every single statement must observe one consistent
/// snapshot: the index-predicate count and the sequential-scan count
/// (same statement, same snapshot) must always agree. Before the fix,
/// a commit landing between the snapshot check and the index scan
/// could hide a visible row from the index side only.
#[test]
fn index_and_table_scan_agree_under_concurrent_commits() {
    let (db, mut setup) = open("concurrent-agree");
    seed(&mut setup);
    // The two sides of the invariant really are index vs seq scan.
    let plan = plan_text(&mut setup, "EXPLAIN SELECT id FROM people WHERE age = 30");
    assert!(plan.contains("idx_people_age"), "{plan}");
    let plan = plan_text(
        &mut setup,
        "EXPLAIN SELECT id FROM people WHERE age + 0 = 30",
    );
    assert!(plan.contains("Seq Scan"), "{plan}");
    drop(setup);

    const WRITER_ROUNDS: usize = 400;
    const READER_ROUNDS: usize = 1000;
    let barrier = Arc::new(Barrier::new(3));

    // Writer A toggles row 1's indexed key 30 <-> 31.
    let writer_a = {
        let db = db.clone();
        let barrier = barrier.clone();
        std::thread::spawn(move || {
            let mut w = db.session();
            barrier.wait();
            for i in 0..WRITER_ROUNDS {
                let age = if i % 2 == 0 { 31 } else { 30 };
                w.execute(
                    "UPDATE people SET age = ? WHERE id = 1",
                    &[Value::Int64(age)],
                )
                .unwrap();
            }
        })
    };
    // Writer B inserts/deletes row 2 with age = 30.
    let writer_b = {
        let db = db.clone();
        let barrier = barrier.clone();
        std::thread::spawn(move || {
            let mut w = db.session();
            barrier.wait();
            for i in 0..WRITER_ROUNDS {
                if i % 2 == 0 {
                    w.execute("INSERT INTO people VALUES (2, 30)", &[]).unwrap();
                } else {
                    w.execute("DELETE FROM people WHERE id = 2", &[]).unwrap();
                }
            }
        })
    };

    let mut reader = db.session();
    barrier.wait();
    for round in 0..READER_ROUNDS {
        // One statement = one snapshot. `age = 30` is index-served;
        // `age + 0 = 30` cannot use the index and seq-scans.
        let r = reader
            .execute(
                "SELECT (SELECT COUNT(*) FROM people WHERE age = 30), \
                        (SELECT COUNT(*) FROM people WHERE age + 0 = 30)",
                &[],
            )
            .unwrap();
        assert_eq!(
            r.rows[0][0], r.rows[0][1],
            "round {round}: index scan and table scan disagree within one snapshot: {:?}",
            r.rows[0]
        );
    }
    writer_a.join().unwrap();
    writer_b.join().unwrap();
}
