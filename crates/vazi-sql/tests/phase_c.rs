//! Phase C engine closure: window functions, recursive CTEs, row
//! triggers, transactional DDL — all through SQL, including reopen
//! persistence where it matters.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use vazi_sql::VaziDb;
use vazi_types::Value;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "vazi-phase-c-test-{}-{tag}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn open(dir: &std::path::Path) -> (Arc<VaziDb>, vazi_sql::Session) {
    let db = VaziDb::open(dir).unwrap();
    let session = db.session();
    (db, session)
}

fn rows(session: &mut vazi_sql::Session, sql: &str) -> Vec<Vec<Value>> {
    session.execute(sql, &[]).unwrap().rows
}

fn ints(session: &mut vazi_sql::Session, sql: &str) -> Vec<i64> {
    rows(session, sql)
        .iter()
        .map(|r| match r[0] {
            Value::Int64(n) => n,
            ref other => panic!("expected int, got {other:?} for {sql}"),
        })
        .collect()
}

fn seed_scores(s: &mut vazi_sql::Session) {
    s.execute(
        "CREATE TABLE scores (id BIGINT PRIMARY KEY, team TEXT, pts BIGINT)",
        &[],
    )
    .unwrap();
    s.execute(
        "INSERT INTO scores VALUES (1,'a',10),(2,'a',20),(3,'a',20),(4,'b',5),(5,'b',15)",
        &[],
    )
    .unwrap();
}

#[test]
fn window_row_number_rank_dense_rank_partition_order() {
    let dir = temp_dir("win-rank");
    let (_db, mut s) = open(&dir);
    seed_scores(&mut s);
    let r = rows(
        &mut s,
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY team ORDER BY pts DESC) AS rn, \
         RANK() OVER (PARTITION BY team ORDER BY pts DESC) AS rk, \
         DENSE_RANK() OVER (PARTITION BY team ORDER BY pts DESC) AS dr \
         FROM scores ORDER BY id",
    );
    let got: Vec<(i64, i64, i64, i64)> = r
        .iter()
        .map(|row| match (&row[0], &row[1], &row[2], &row[3]) {
            (Value::Int64(a), Value::Int64(b), Value::Int64(c), Value::Int64(d)) => {
                (*a, *b, *c, *d)
            }
            other => panic!("{other:?}"),
        })
        .collect();
    // team a: pts 20,20 (peers, rank 1, dense 1), 10 (rank 3, dense 2)
    // team b: 15 (1), 5 (2). Row order is by id.
    assert_eq!(
        got,
        vec![
            (1, 3, 3, 2),
            (2, 1, 1, 1),
            (3, 2, 1, 1),
            (4, 2, 2, 2),
            (5, 1, 1, 1),
        ]
    );
}

#[test]
fn window_aggregate_partition_and_running_total_with_peers() {
    let dir = temp_dir("win-agg");
    let (_db, mut s) = open(&dir);
    seed_scores(&mut s);
    // Whole-partition sum + count.
    let r = rows(
        &mut s,
        "SELECT id, SUM(pts) OVER (PARTITION BY team) AS total, \
         COUNT(*) OVER (PARTITION BY team) AS n FROM scores ORDER BY id",
    );
    let totals: Vec<i64> = r
        .iter()
        .map(|row| match row[1] {
            Value::Int64(n) => n,
            ref o => panic!("{o:?}"),
        })
        .collect();
    assert_eq!(totals, vec![50, 50, 50, 20, 20]);
    // Running total with ORDER BY: peers share the frame end
    // (Postgres RANGE .. CURRENT ROW), so both 20s see 40.
    let r = rows(
        &mut s,
        "SELECT id, SUM(pts) OVER (PARTITION BY team ORDER BY pts DESC) AS run \
         FROM scores ORDER BY id",
    );
    let running: Vec<i64> = r
        .iter()
        .map(|row| match row[1] {
            Value::Int64(n) => n,
            ref o => panic!("{o:?}"),
        })
        .collect();
    assert_eq!(running, vec![50, 40, 40, 20, 15]);
}

#[test]
fn window_lag_lead_ntile_first_last_and_expression_use() {
    let dir = temp_dir("win-lag");
    let (_db, mut s) = open(&dir);
    seed_scores(&mut s);
    let r = rows(
        &mut s,
        "SELECT id, LAG(pts) OVER (ORDER BY id) AS prev, \
         LEAD(pts, 1, -1) OVER (ORDER BY id) AS nxt, \
         pts - LAG(pts, 1, 0) OVER (ORDER BY id) AS delta \
         FROM scores ORDER BY id",
    );
    assert_eq!(r[0][1], Value::Null);
    assert_eq!(r[0][2], Value::Int64(20));
    assert_eq!(r[0][3], Value::Int64(10));
    assert_eq!(r[4][2], Value::Int64(-1));
    assert_eq!(r[1][3], Value::Int64(10));
    // NTILE(2) over 5 rows: buckets of 3 then 2.
    assert_eq!(
        ints(
            &mut s,
            "SELECT NTILE(2) OVER (ORDER BY id) FROM scores ORDER BY id"
        ),
        vec![1, 1, 1, 2, 2]
    );
    // FIRST_VALUE / LAST_VALUE (default frame: last peer, so the two
    // 20s see 20, id=1 sees its own 10).
    let r = rows(
        &mut s,
        "SELECT id, FIRST_VALUE(pts) OVER (PARTITION BY team ORDER BY pts DESC) AS f, \
         LAST_VALUE(pts) OVER (PARTITION BY team ORDER BY pts DESC) AS l \
         FROM scores ORDER BY id",
    );
    assert_eq!(r[0][1], Value::Int64(20));
    assert_eq!(r[0][2], Value::Int64(10));
    assert_eq!(r[1][2], Value::Int64(20));
    // Window in ORDER BY only.
    assert_eq!(
        ints(
            &mut s,
            "SELECT id FROM scores ORDER BY ROW_NUMBER() OVER (PARTITION BY team ORDER BY pts DESC), id"
        ),
        vec![2, 5, 3, 4, 1]
    );
    // Explicit window frames are supported (feature sweep).
    assert_eq!(
        ints(
            &mut s,
            "SELECT SUM(pts) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM scores ORDER BY id"
        ),
        vec![10, 30, 40, 25, 20]
    );
    // Errors are explicit, never silent.
    assert!(s.execute("SELECT ROW_NUMBER() FROM scores", &[]).is_err());
    assert!(s
        .execute("SELECT id FROM scores WHERE ROW_NUMBER() OVER () > 1", &[])
        .is_err());
}

#[test]
fn window_over_grouped_rows() {
    let dir = temp_dir("win-group");
    let (_db, mut s) = open(&dir);
    seed_scores(&mut s);
    let r = rows(
        &mut s,
        "SELECT team, SUM(pts) AS total, RANK() OVER (ORDER BY SUM(pts) DESC) AS rk \
         FROM scores GROUP BY team ORDER BY team",
    );
    assert_eq!(r[0][0], Value::Text("a".into()));
    assert_eq!(r[0][2], Value::Int64(1));
    assert_eq!(r[1][2], Value::Int64(2));
}

#[test]
fn recursive_cte_series_and_hierarchy() {
    let dir = temp_dir("rcte");
    let (_db, mut s) = open(&dir);
    assert_eq!(
        ints(
            &mut s,
            "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 5) \
             SELECT n FROM t"
        ),
        vec![1, 2, 3, 4, 5]
    );
    s.execute(
        "CREATE TABLE emp (id BIGINT PRIMARY KEY, mgr BIGINT, name TEXT)",
        &[],
    )
    .unwrap();
    s.execute(
        "INSERT INTO emp VALUES (1, NULL, 'ceo'), (2, 1, 'vp'), (3, 2, 'lead'), (4, 2, 'dev'), (5, 1, 'cfo')",
        &[],
    )
    .unwrap();
    let r = rows(
        &mut s,
        "WITH RECURSIVE tree(id, name, depth) AS (\
           SELECT id, name, 0 FROM emp WHERE mgr IS NULL \
           UNION ALL \
           SELECT e.id, e.name, t.depth + 1 FROM emp e JOIN tree t ON e.mgr = t.id) \
         SELECT name, depth FROM tree ORDER BY depth, name",
    );
    let got: Vec<(String, i64)> = r
        .iter()
        .map(|row| match (&row[0], &row[1]) {
            (Value::Text(n), Value::Int64(d)) => (n.clone(), *d),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(
        got,
        vec![
            ("ceo".into(), 0),
            ("cfo".into(), 1),
            ("vp".into(), 1),
            ("dev".into(), 2),
            ("lead".into(), 2),
        ]
    );
    // UNION (distinct) terminates on cyclic data.
    s.execute("CREATE TABLE edge (a BIGINT, b BIGINT)", &[])
        .unwrap();
    s.execute("INSERT INTO edge VALUES (1,2),(2,3),(3,1)", &[])
        .unwrap();
    assert_eq!(
        ints(
            &mut s,
            "WITH RECURSIVE reach(n) AS (SELECT 1 UNION SELECT e.b FROM edge e JOIN reach r ON e.a = r.n) \
             SELECT n FROM reach ORDER BY n"
        ),
        vec![1, 2, 3]
    );
    // Runaway UNION ALL errors instead of hanging (cap is high, so use
    // a self-join blowup guard via a bounded-but-huge series is too
    // slow; instead assert the shape errors).
    assert!(s
        .execute("WITH RECURSIVE bad(n) AS (SELECT 1) SELECT n FROM bad", &[])
        .is_err());
    // CTE column list honoured for plain CTEs too.
    assert_eq!(
        ints(
            &mut s,
            "WITH x(renamed) AS (SELECT id FROM emp WHERE id = 3) SELECT renamed FROM x"
        ),
        vec![3]
    );
}

#[test]
fn triggers_before_after_when_set_new_and_persistence() {
    let dir = temp_dir("triggers");
    {
        let (_db, mut s) = open(&dir);
        s.execute(
            "CREATE TABLE acct (id BIGINT PRIMARY KEY, name TEXT, balance BIGINT)",
            &[],
        )
        .unwrap();
        s.execute(
            "CREATE TABLE audit_log (id BIGINT PRIMARY KEY, what TEXT, amount BIGINT)",
            &[],
        )
        .unwrap();
        // BEFORE INSERT: normalise name + clamp balance.
        s.execute(
            "CREATE TRIGGER acct_norm BEFORE INSERT ON acct FOR EACH ROW BEGIN \
               SET NEW.name = upper(NEW.name); \
               SET NEW.balance = NEW.balance + 100; \
             END",
            &[],
        )
        .unwrap();
        // AFTER INSERT with WHEN: audit only large balances.
        s.execute(
            "CREATE TRIGGER acct_audit AFTER INSERT ON acct FOR EACH ROW \
             WHEN (NEW.balance >= 1000) BEGIN \
               INSERT INTO audit_log VALUES (NEW.id, 'big', NEW.balance); \
             END",
            &[],
        )
        .unwrap();
        // AFTER UPDATE / AFTER DELETE audit with OLD.
        s.execute(
            "CREATE TRIGGER acct_upd AFTER UPDATE ON acct FOR EACH ROW BEGIN \
               INSERT INTO audit_log VALUES (100 + NEW.id, 'upd', OLD.balance); \
             END",
            &[],
        )
        .unwrap();
        s.execute(
            "CREATE TRIGGER acct_del AFTER DELETE ON acct FOR EACH ROW BEGIN \
               INSERT INTO audit_log VALUES (200 + OLD.id, 'del', OLD.balance); \
             END",
            &[],
        )
        .unwrap();
        s.execute("INSERT INTO acct VALUES (1, 'mona', 50)", &[])
            .unwrap();
        s.execute("INSERT INTO acct VALUES (2, 'omar', 5000)", &[])
            .unwrap();
        let r = rows(&mut s, "SELECT name, balance FROM acct ORDER BY id");
        assert_eq!(r[0][0], Value::Text("MONA".into()));
        assert_eq!(r[0][1], Value::Int64(150));
        assert_eq!(r[1][1], Value::Int64(5100));
        // Only the big insert audited.
        assert_eq!(
            ints(&mut s, "SELECT id FROM audit_log ORDER BY id"),
            vec![2]
        );
        s.execute("UPDATE acct SET balance = 200 WHERE id = 1", &[])
            .unwrap();
        s.execute("DELETE FROM acct WHERE id = 2", &[]).unwrap();
        let r = rows(&mut s, "SELECT what, amount FROM audit_log ORDER BY id");
        assert_eq!(r.len(), 3);
        assert_eq!(r[1][0], Value::Text("upd".into()));
        assert_eq!(r[1][1], Value::Int64(150)); // OLD.balance
        assert_eq!(r[2][0], Value::Text("del".into()));
        assert_eq!(r[2][1], Value::Int64(5100));
        // SHOW TRIGGERS + validation errors.
        assert_eq!(rows(&mut s, "SHOW TRIGGERS").len(), 4);
        assert!(s
            .execute(
                "CREATE TRIGGER bad BEFORE DELETE ON acct FOR EACH ROW BEGIN SET NEW.balance = 0; END",
                &[]
            )
            .is_err());
        assert!(s
            .execute(
                "CREATE TRIGGER bad2 AFTER INSERT ON acct FOR EACH ROW BEGIN INSERT INTO audit_log VALUES (9, 'x', OLD.balance); END",
                &[]
            )
            .is_err());
        assert!(s
            .execute(
                "CREATE TRIGGER acct_norm BEFORE INSERT ON acct FOR EACH ROW BEGIN SELECT 1; END",
                &[]
            )
            .is_err());
    }
    // Triggers persist across reopen and still fire.
    {
        let (_db, mut s) = open(&dir);
        assert_eq!(rows(&mut s, "SHOW TRIGGERS").len(), 4);
        s.execute("INSERT INTO acct VALUES (3, 'sara', 1)", &[])
            .unwrap();
        let r = rows(&mut s, "SELECT name, balance FROM acct WHERE id = 3");
        assert_eq!(r[0][0], Value::Text("SARA".into()));
        assert_eq!(r[0][1], Value::Int64(101));
        s.execute("DROP TRIGGER acct_norm", &[]).unwrap();
        s.execute("INSERT INTO acct VALUES (4, 'hany', 1)", &[])
            .unwrap();
        let r = rows(&mut s, "SELECT name FROM acct WHERE id = 4");
        assert_eq!(r[0][0], Value::Text("hany".into()));
        assert!(s.execute("DROP TRIGGER acct_norm", &[]).is_err());
        s.execute("DROP TRIGGER IF EXISTS acct_norm", &[]).unwrap();
    }
}

#[test]
fn trigger_writes_roll_back_with_transaction_and_recursion_capped() {
    let dir = temp_dir("trigger-txn");
    let (_db, mut s) = open(&dir);
    s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)", &[])
        .unwrap();
    s.execute("CREATE TABLE log (id BIGINT PRIMARY KEY)", &[])
        .unwrap();
    s.execute(
        "CREATE TRIGGER t_log AFTER INSERT ON t FOR EACH ROW BEGIN \
           INSERT INTO log VALUES (NEW.id); END",
        &[],
    )
    .unwrap();
    s.execute("BEGIN", &[]).unwrap();
    s.execute("INSERT INTO t VALUES (1, 10)", &[]).unwrap();
    assert_eq!(ints(&mut s, "SELECT id FROM log"), vec![1]);
    s.execute("ROLLBACK", &[]).unwrap();
    assert!(rows(&mut s, "SELECT id FROM t").is_empty());
    assert!(rows(&mut s, "SELECT id FROM log").is_empty());

    // Self-firing trigger hits the depth cap, statement fails cleanly.
    s.execute(
        "CREATE TRIGGER t_self AFTER INSERT ON log FOR EACH ROW BEGIN \
           INSERT INTO log VALUES (NEW.id + 1); END",
        &[],
    )
    .unwrap();
    assert!(s.execute("INSERT INTO t VALUES (2, 20)", &[]).is_err());
    assert!(rows(&mut s, "SELECT id FROM t").is_empty());
    assert!(rows(&mut s, "SELECT id FROM log").is_empty());
}

#[test]
fn ddl_transaction_rollback_undoes_create_drop_alter() {
    let dir = temp_dir("ddl-txn");
    let (_db, mut s) = open(&dir);
    s.execute("CREATE TABLE keep (id BIGINT PRIMARY KEY, v TEXT)", &[])
        .unwrap();
    s.execute("INSERT INTO keep VALUES (1, 'one')", &[])
        .unwrap();

    // CREATE + INSERT inside txn, rolled back: table gone.
    s.execute("BEGIN", &[]).unwrap();
    s.execute("CREATE TABLE temp_t (id BIGINT PRIMARY KEY)", &[])
        .unwrap();
    s.execute("INSERT INTO temp_t VALUES (1)", &[]).unwrap();
    assert_eq!(ints(&mut s, "SELECT id FROM temp_t"), vec![1]);
    s.execute("ROLLBACK", &[]).unwrap();
    assert!(s.execute("SELECT id FROM temp_t", &[]).is_err());

    // DROP inside txn, rolled back: table and rows back.
    s.execute("BEGIN", &[]).unwrap();
    s.execute("DROP TABLE keep", &[]).unwrap();
    s.execute("ROLLBACK", &[]).unwrap();
    assert_eq!(ints(&mut s, "SELECT id FROM keep"), vec![1]);

    // ALTER ADD COLUMN + backfill, rolled back: column gone.
    s.execute("BEGIN", &[]).unwrap();
    s.execute("ALTER TABLE keep ADD COLUMN extra BIGINT DEFAULT 7", &[])
        .unwrap();
    assert_eq!(ints(&mut s, "SELECT extra FROM keep"), vec![7]);
    s.execute("ROLLBACK", &[]).unwrap();
    assert!(s.execute("SELECT extra FROM keep", &[]).is_err());
    assert_eq!(ints(&mut s, "SELECT id FROM keep"), vec![1]);

    // CREATE INDEX + CREATE VIEW + CREATE TRIGGER rolled back.
    s.execute("BEGIN", &[]).unwrap();
    s.execute("CREATE INDEX keep_v_idx ON keep (v)", &[])
        .unwrap();
    s.execute("CREATE VIEW keep_view AS SELECT id FROM keep", &[])
        .unwrap();
    s.execute(
        "CREATE TRIGGER keep_trg AFTER INSERT ON keep FOR EACH ROW BEGIN SELECT 1; END",
        &[],
    )
    .unwrap();
    s.execute("ROLLBACK", &[]).unwrap();
    assert!(s.execute("SELECT id FROM keep_view", &[]).is_err());
    assert!(rows(&mut s, "SHOW TRIGGERS").is_empty());
    // Index really gone: recreating it succeeds.
    s.execute("CREATE INDEX keep_v_idx ON keep (v)", &[])
        .unwrap();

    // COMMIT persists DDL + data together, across reopen.
    s.execute("BEGIN", &[]).unwrap();
    s.execute("CREATE TABLE committed_t (id BIGINT PRIMARY KEY)", &[])
        .unwrap();
    s.execute("INSERT INTO committed_t VALUES (42)", &[])
        .unwrap();
    s.execute("COMMIT", &[]).unwrap();
    drop(s);
    drop(_db);
    let (_db2, mut s2) = open(&dir);
    assert_eq!(ints(&mut s2, "SELECT id FROM committed_t"), vec![42]);
    assert!(s2.execute("SELECT id FROM temp_t", &[]).is_err());
}

#[test]
fn ddl_transaction_single_owner_and_disconnect_rollback() {
    let dir = temp_dir("ddl-owner");
    let db = VaziDb::open(&dir).unwrap();
    let mut s1 = db.session();
    let mut s2 = db.session();
    s1.execute("CREATE TABLE base (id BIGINT PRIMARY KEY)", &[])
        .unwrap();
    s1.execute("BEGIN", &[]).unwrap();
    s1.execute("CREATE TABLE owned (id BIGINT PRIMARY KEY)", &[])
        .unwrap();
    // Second session's DDL is refused while the DDL txn is open
    // (documented single-owner rule), in autocommit and explicit txn.
    assert!(s2
        .execute("CREATE TABLE other (id BIGINT PRIMARY KEY)", &[])
        .is_err());
    // Data statements in the other session still work.
    s2.execute("INSERT INTO base VALUES (1)", &[]).unwrap();
    // Disconnect without COMMIT rolls the DDL back.
    s1.disconnect();
    assert!(s2.execute("SELECT id FROM owned", &[]).is_err());
    // Slot released: DDL works again.
    s2.execute("CREATE TABLE other (id BIGINT PRIMARY KEY)", &[])
        .unwrap();
}

#[test]
fn property_window_rank_matches_rust_oracle_generated() {
    // Generated scores with many ties; RANK/DENSE_RANK/ROW_NUMBER and
    // running SUM checked against an independent Rust computation.
    let dir = temp_dir("win-property");
    let (_db, mut s) = open(&dir);
    s.execute(
        "CREATE TABLE p (id BIGINT PRIMARY KEY, team TEXT, pts BIGINT)",
        &[],
    )
    .unwrap();
    let mut state = 0x1234_5678_9ABC_DEF0u64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mut data: Vec<(i64, String, i64)> = Vec::new();
    let mut values = Vec::new();
    for id in 1..=300i64 {
        let team = ["a", "b", "c"][(next() % 3) as usize].to_string();
        let pts = (next() % 12) as i64; // small range: many peers
        values.push(format!("({id}, '{team}', {pts})"));
        data.push((id, team, pts));
    }
    s.execute(&format!("INSERT INTO p VALUES {}", values.join(", ")), &[])
        .unwrap();
    let r = rows(
        &mut s,
        "SELECT id, RANK() OVER (PARTITION BY team ORDER BY pts DESC) AS rk, \
         DENSE_RANK() OVER (PARTITION BY team ORDER BY pts DESC) AS dr, \
         SUM(pts) OVER (PARTITION BY team ORDER BY pts DESC) AS run \
         FROM p ORDER BY id",
    );
    assert_eq!(r.len(), data.len());
    for (row, (id, team, pts)) in r.iter().zip(&data) {
        let peers: Vec<i64> = data
            .iter()
            .filter(|(_, t, _)| t == team)
            .map(|(_, _, p)| *p)
            .collect();
        let expected_rank = peers.iter().filter(|p| *p > pts).count() as i64 + 1;
        let mut distinct: Vec<i64> = peers.clone();
        distinct.sort_unstable();
        distinct.dedup();
        let expected_dense = distinct.iter().filter(|p| *p > pts).count() as i64 + 1;
        let expected_run: i64 = peers.iter().filter(|p| *p >= pts).sum();
        assert_eq!(row[0], Value::Int64(*id));
        assert_eq!(row[1], Value::Int64(expected_rank), "rank id={id}");
        assert_eq!(row[2], Value::Int64(expected_dense), "dense id={id}");
        assert_eq!(row[3], Value::Int64(expected_run), "running id={id}");
    }
    // Recursive CTE sum matches the closed form for generated n.
    for n in [1i64, 2, 7, 50, 200] {
        let got = ints(
            &mut s,
            &format!(
                "WITH RECURSIVE t(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM t WHERE x < {n}) \
                 SELECT SUM(x) FROM t"
            ),
        );
        assert_eq!(got, vec![n * (n + 1) / 2], "sum 1..={n}");
    }
}

#[test]
fn ddl_transaction_is_isolated_from_other_sessions() {
    // Regression: other sessions used to see the uncommitted
    // catalog immediately. Now they read the committed snapshot
    // until COMMIT; only the owner sees its own DDL.
    let dir = temp_dir("ddl-isolation");
    let db = VaziDb::open(&dir).unwrap();
    let mut s1 = db.session();
    let mut s2 = db.session();
    s1.execute("CREATE TABLE base (id BIGINT PRIMARY KEY)", &[])
        .unwrap();
    s1.execute("INSERT INTO base VALUES (1)", &[]).unwrap();
    let committed_rev = db.active_schema_revision().unwrap().id;

    s1.execute("BEGIN", &[]).unwrap();
    s1.execute("CREATE TABLE owned (id BIGINT PRIMARY KEY)", &[])
        .unwrap();
    s1.execute("ALTER TABLE base ADD COLUMN extra BIGINT DEFAULT 7", &[])
        .unwrap();
    // Owner sees its uncommitted DDL.
    assert!(s1.execute("SELECT id FROM owned", &[]).is_ok());
    assert_eq!(ints(&mut s1, "SELECT extra FROM base"), vec![7]);
    // Other session: no new table, no new column, committed
    // catalog/revision APIs unchanged, data on the old catalog
    // still works.
    assert!(s2.execute("SELECT id FROM owned", &[]).is_err());
    assert!(s2.execute("SELECT extra FROM base", &[]).is_err());
    assert_eq!(ints(&mut s2, "SELECT id FROM base"), vec![1]);
    s2.execute("INSERT INTO base VALUES (2)", &[]).unwrap();
    assert!(db.catalog_snapshot().table("owned").is_none());
    assert_eq!(db.active_schema_revision().unwrap().id, committed_rev);
    let shown = rows(&mut s2, "SHOW TABLES");
    assert!(
        !shown
            .iter()
            .flatten()
            .any(|v| format!("{v:?}").contains("owned")),
        "SHOW TABLES leaked uncommitted table: {shown:?}"
    );
    // A session connecting mid-transaction pins the committed
    // revision and cannot see the uncommitted table either.
    let mut s3 = db.session();
    assert_eq!(s3.schema_revision(), Some(committed_rev));
    assert!(s3.execute("SELECT id FROM owned", &[]).is_err());

    s1.execute("COMMIT", &[]).unwrap();
    // After COMMIT a fresh session sees the new catalog.
    let mut s4 = db.session();
    assert!(s4.execute("SELECT id FROM owned", &[]).is_ok());
    assert_eq!(
        ints(&mut s4, "SELECT extra FROM base ORDER BY id"),
        vec![7, 7]
    );
    assert!(db.catalog_snapshot().table("owned").is_some());

    // DROP is isolated too: others keep reading the table until
    // the owner commits (here: rolls back, table survives).
    s1.execute("BEGIN", &[]).unwrap();
    s1.execute("DROP TABLE base", &[]).unwrap();
    assert!(s1.execute("SELECT id FROM base", &[]).is_err());
    assert_eq!(ints(&mut s4, "SELECT id FROM base ORDER BY id"), vec![1, 2]);
    s1.execute("ROLLBACK", &[]).unwrap();
    assert_eq!(ints(&mut s4, "SELECT id FROM base ORDER BY id"), vec![1, 2]);
}

#[test]
fn ddl_lifecycle_races_never_leak_or_wipe_snapshot() {
    // Regression: owner and committed snapshot were separate
    // mutexes cleared in two steps, so a successor DDL transaction
    // could claim the slot and publish its snapshot, only for the
    // predecessor to clear it — leaking uncommitted DDL. Readers
    // also straddled snapshot/meta locks. Stress: writers commit
    // and roll back DDL transactions back-to-back while readers
    // assert rolled-back tables are never visible.
    let dir = temp_dir("ddl-race");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute("CREATE TABLE base (id BIGINT PRIMARY KEY)", &[])
        .unwrap();
    s.disconnect();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut readers = Vec::new();
    for _ in 0..2 {
        let db = std::sync::Arc::clone(&db);
        let stop = std::sync::Arc::clone(&stop);
        readers.push(std::thread::spawn(move || {
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let catalog = db.catalog_snapshot();
                assert!(
                    catalog.tables.iter().all(|t| !t.name.starts_with("rb_")),
                    "rolled-back DDL leaked into committed catalog"
                );
                let _ = db.schema_store();
                let mut session = db.session();
                let shown = session.execute("SHOW TABLES", &[]).unwrap();
                assert!(
                    !shown
                        .rows
                        .iter()
                        .flatten()
                        .any(|v| format!("{v:?}").contains("rb_")),
                    "rolled-back DDL leaked into a session"
                );
                session.disconnect();
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        }));
    }
    let mut writers = Vec::new();
    for w in 0..2u64 {
        let db = std::sync::Arc::clone(&db);
        writers.push(std::thread::spawn(move || {
            for i in 0..10u64 {
                let mut session = db.session();
                // Rollback writer: table must never become visible.
                // Another writer may hold the DDL slot; retry.
                for _attempt in 0..200 {
                    session.execute("BEGIN", &[]).unwrap();
                    match session.execute(
                        &format!("CREATE TABLE rb_{w}_{i} (id BIGINT PRIMARY KEY)"),
                        &[],
                    ) {
                        Ok(_) => break,
                        Err(_) => {
                            let _ = session.execute("ROLLBACK", &[]);
                            session.disconnect();
                            session = db.session();
                            std::thread::yield_now();
                        }
                    }
                }
                session.execute("ROLLBACK", &[]).unwrap();
                // Commit writer: successor transactions immediately
                // after a commit must keep their own snapshot.
                for _attempt in 0..200 {
                    session.execute("BEGIN", &[]).unwrap();
                    match session.execute(
                        &format!("CREATE TABLE cm_{w}_{i} (id BIGINT PRIMARY KEY)"),
                        &[],
                    ) {
                        Ok(_) => break,
                        Err(_) => {
                            let _ = session.execute("ROLLBACK", &[]);
                            session.disconnect();
                            session = db.session();
                            std::thread::yield_now();
                        }
                    }
                }
                session.execute("COMMIT", &[]).unwrap();
                session.disconnect();
            }
        }));
    }
    for writer in writers {
        writer.join().unwrap();
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for reader in readers {
        reader.join().unwrap();
    }
    let catalog = db.catalog_snapshot();
    assert!(catalog.tables.iter().all(|t| !t.name.starts_with("rb_")));
    assert_eq!(
        catalog
            .tables
            .iter()
            .filter(|t| t.name.starts_with("cm_"))
            .count(),
        20
    );
}

#[test]
fn autocommit_ddl_is_never_absorbed_by_explicit_ddl_transaction() {
    // Regression: autocommit DDL checked "no explicit DDL
    // transaction open" and then executed unguarded, so an explicit
    // transaction could open mid-statement, defer the autocommit
    // change's persistence, and roll it back with its own snapshot.
    // Now the autocommit statement claims the DDL slot atomically
    // for its whole execution: whichever side loses the race gets a
    // clear SchemaConflict and retries, and every autocommit table
    // survives the other session's rollback.
    let dir = temp_dir("autocommit-ddl-race");
    let db = VaziDb::open(&dir).unwrap();
    let mut s = db.session();
    s.execute("CREATE TABLE base (id BIGINT PRIMARY KEY)", &[])
        .unwrap();
    s.disconnect();
    const ROUNDS: u64 = 40;
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let auto = {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        std::thread::spawn(move || {
            let mut session = db.session();
            for i in 0..ROUNDS {
                barrier.wait();
                for _attempt in 0..500 {
                    match session.execute(
                        &format!("CREATE TABLE auto_{i} (id BIGINT PRIMARY KEY)"),
                        &[],
                    ) {
                        Ok(_) => break,
                        Err(e) => {
                            assert!(
                                e.message.contains("DDL"),
                                "autocommit DDL refused for a non-DDL reason: {}",
                                e.message
                            );
                            // A refused statement may leave the pin
                            // stale; reconnect and retry.
                            session.disconnect();
                            session = db.session();
                            std::thread::yield_now();
                        }
                    }
                }
            }
            session.disconnect();
        })
    };
    let explicit = {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        std::thread::spawn(move || {
            let mut session = db.session();
            for i in 0..ROUNDS {
                barrier.wait();
                for _attempt in 0..500 {
                    session.execute("BEGIN", &[]).unwrap();
                    match session.execute(
                        &format!("CREATE TABLE exp_{i} (id BIGINT PRIMARY KEY)"),
                        &[],
                    ) {
                        Ok(_) => break,
                        Err(_) => {
                            let _ = session.execute("ROLLBACK", &[]);
                            session.disconnect();
                            session = db.session();
                            std::thread::yield_now();
                        }
                    }
                }
                session.execute("ROLLBACK", &[]).unwrap();
            }
            session.disconnect();
        })
    };
    auto.join().unwrap();
    explicit.join().unwrap();
    let catalog = db.catalog_snapshot();
    for i in 0..ROUNDS {
        assert!(
            catalog.table(&format!("auto_{i}")).is_some(),
            "autocommit table auto_{i} was absorbed/rolled back"
        );
        assert!(
            catalog.table(&format!("exp_{i}")).is_none(),
            "rolled-back table exp_{i} leaked"
        );
    }
}
