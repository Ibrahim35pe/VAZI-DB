//! SQL routing proof (phase 3, WP-7): point routing by shard key,
//! scatter-gather merge with ORDER BY/LIMIT/OFFSET, explicit
//! rejection of cross-shard JOINs/transactions/writes, epoch
//! fencing, node-down degradation, single-shard transactions and
//! partial DDL — over real TCP between independent shard-node SQL
//! endpoints, each with its own database directory and the real
//! `vazi-sql` engine.
//!
//! Proof level: loopback, one host. Not multi-host/WAN.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use vazi_server::shard_router::{
    RouterShardMap, ShardMember, ShardRouter, ShardRouterOptions, ShardSqlNode,
    ShardSqlNodeOptions, ShardSqlServer,
};
use vazi_sql::VaziDb;
use vazi_types::Value;

const SECRET: &str = "wp7-test-secret";

fn temp_dir(tag: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "vazi-shard-routing-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct TestNode {
    id: String,
    dir: PathBuf,
    server: Option<ShardSqlServer>,
    addr: String,
}

impl TestNode {
    fn start(base: &std::path::Path, id: &str) -> TestNode {
        let dir = base.join(id);
        std::fs::create_dir_all(&dir).unwrap();
        let mut node = TestNode {
            id: id.to_string(),
            dir,
            server: None,
            addr: String::new(),
        };
        node.restart();
        node
    }

    fn restart(&mut self) {
        // Reopen the same directory: data and the persisted fence
        // must survive, as they would across a process restart.
        let mut last_err = None;
        for _ in 0..50 {
            match VaziDb::open_named(&self.dir, &format!("vazi-node-{}", self.id)) {
                Ok(db) => {
                    let sql_node = Arc::new(
                        ShardSqlNode::new(
                            self.id.clone(),
                            db,
                            ShardSqlNodeOptions {
                                secret: Some(SECRET.to_string()),
                                tls: None,
                                fence_file: Some(self.dir.join("shard-fence.txt")),
                            },
                        )
                        .unwrap(),
                    );
                    let server =
                        ShardSqlServer::start(sql_node, "127.0.0.1:0", 64, Duration::from_secs(5))
                            .unwrap();
                    self.addr = server.addr().to_string();
                    self.server = Some(server);
                    return;
                }
                Err(e) => {
                    last_err = Some(e);
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        }
        panic!("node {} failed to reopen: {:?}", self.id, last_err);
    }

    fn kill(&mut self) {
        if let Some(server) = self.server.take() {
            server.shutdown();
        }
    }

    /// Direct engine query on this node only (placement checks).
    fn direct(&self, sql: &str) -> Vec<Vec<Value>> {
        let server = self.server.as_ref().expect("node is up");
        let mut session = server.node().new_session();
        session.execute(sql, &[]).unwrap().rows
    }
}

struct Cluster {
    _base: PathBuf,
    nodes: Vec<TestNode>,
    router: Arc<ShardRouter>,
}

fn start_cluster(tag: &str, num_shards: u32, rf: usize, options: ShardRouterOptions) -> Cluster {
    let base = temp_dir(tag);
    let nodes: Vec<TestNode> = ["node-a", "node-b", "node-c"]
        .iter()
        .map(|id| TestNode::start(&base, id))
        .collect();
    let members: Vec<ShardMember> = nodes
        .iter()
        .map(|n| ShardMember::new(n.id.clone(), n.addr.clone()))
        .collect();
    let member_ids: Vec<String> = members.iter().map(|m| m.id.clone()).collect();
    let map = RouterShardMap::build(1, num_shards, rf, 128, &member_ids).unwrap();
    let router = Arc::new(ShardRouter::new(map, members, Vec::new(), options).unwrap());
    Cluster {
        _base: base,
        nodes,
        router,
    }
}

fn default_options() -> ShardRouterOptions {
    ShardRouterOptions {
        secret: Some(SECRET.to_string()),
        rpc_timeout: Duration::from_secs(3),
        ..Default::default()
    }
}

impl Cluster {
    fn create_users(&self) {
        let outcome = self
            .router
            .create_sharded_table(
                "CREATE TABLE IF NOT EXISTS users \
                 (id BIGINT PRIMARY KEY, name TEXT, score BIGINT)",
                "id",
            )
            .unwrap();
        assert_eq!(outcome.acked_nodes.len(), 3, "DDL must reach all members");
        assert!(outcome.degraded.is_empty(), "{:?}", outcome.degraded);
    }

    fn insert_user(&self, id: i64, score: i64) {
        let outcome = self
            .router
            .execute(
                "INSERT INTO users (id, name, score) VALUES ($1, $2, $3)",
                &[
                    Value::Int64(id),
                    Value::Text(format!("user-{id}")),
                    Value::Int64(score),
                ],
            )
            .unwrap();
        assert_eq!(outcome.rows_affected, 1);
        assert!(outcome.degraded.is_empty(), "{:?}", outcome.degraded);
    }

    fn node_index(&self, id: &str) -> usize {
        self.nodes.iter().position(|n| n.id == id).unwrap()
    }
}

fn int_cell(row: &[Value], idx: usize) -> i64 {
    match &row[idx] {
        Value::Int64(n) => *n,
        Value::Int32(n) => *n as i64,
        other => panic!("expected integer cell, got {other:?}"),
    }
}

#[test]
fn point_routing_places_rows_on_shard_owners_only() {
    let cluster = start_cluster("point", 8, 2, default_options());
    cluster.create_users();
    for id in 1..=40i64 {
        cluster.insert_user(id, id * 10);
    }
    // Every row lives on exactly its shard's two owners.
    let mut total = 0usize;
    for node in &cluster.nodes {
        total += node.direct("SELECT id FROM users").len();
    }
    assert_eq!(total, 80, "40 rows x RF=2");
    for id in [1i64, 7, 13, 25, 40] {
        let (shard, owners) = cluster.router.route_key(&Value::Int64(id)).unwrap();
        for node in &cluster.nodes {
            let rows = node.direct(&format!("SELECT id FROM users WHERE id = {id}"));
            if owners.contains(&node.id) {
                assert_eq!(
                    rows.len(),
                    1,
                    "id {id} shard {shard} missing on owner {}",
                    node.id
                );
            } else {
                assert!(rows.is_empty(), "id {id} leaked onto non-owner {}", node.id);
            }
        }
        // Point read routes to the same shard, primary first.
        let outcome = cluster
            .router
            .execute(
                "SELECT name, score FROM users WHERE id = $1",
                &[Value::Int64(id)],
            )
            .unwrap();
        assert_eq!(outcome.shard, Some(shard));
        assert_eq!(outcome.acked_nodes, vec![owners[0].clone()]);
        assert_eq!(outcome.rows.len(), 1);
        assert_eq!(int_cell(&outcome.rows[0], 1), id * 10);
        assert!(outcome.degraded.is_empty());
    }
    // Keyed UPDATE and DELETE hit the owners and only them.
    let outcome = cluster
        .router
        .execute("UPDATE users SET score = 999 WHERE id = 7", &[])
        .unwrap();
    assert_eq!(outcome.rows_affected, 1);
    assert_eq!(outcome.acked_nodes.len(), 2);
    let outcome = cluster
        .router
        .execute("SELECT score FROM users WHERE id = 7", &[])
        .unwrap();
    assert_eq!(int_cell(&outcome.rows[0], 0), 999);
    let outcome = cluster
        .router
        .execute("DELETE FROM users WHERE id = 7", &[])
        .unwrap();
    assert_eq!(outcome.rows_affected, 1);
    let outcome = cluster
        .router
        .execute("SELECT id FROM users WHERE id = 7", &[])
        .unwrap();
    assert!(outcome.rows.is_empty());
    // INSERT without a column list uses the recorded column order.
    cluster
        .router
        .execute("INSERT INTO users VALUES (1000, 'no-cols', 5)", &[])
        .unwrap();
    let outcome = cluster
        .router
        .execute("SELECT name FROM users WHERE id = 1000", &[])
        .unwrap();
    assert_eq!(outcome.rows.len(), 1);
}

#[test]
fn scatter_gather_merges_sorted_and_limited() {
    let cluster = start_cluster("scatter", 8, 2, default_options());
    cluster.create_users();
    let mut expected: Vec<(i64, i64)> = Vec::new(); // (id, score)
    for id in 1..=60i64 {
        let score = (id * 37) % 97;
        cluster.insert_user(id, score);
        expected.push((id, score));
    }
    // Unbounded scatter returns every row exactly once (not once
    // per replica).
    let outcome = cluster.router.execute("SELECT id FROM users", &[]).unwrap();
    assert_eq!(outcome.rows.len(), 60);
    assert_eq!(outcome.shards_contacted.len(), 8);
    assert!(outcome.degraded.is_empty(), "{:?}", outcome.degraded);
    let mut ids: Vec<i64> = outcome.rows.iter().map(|r| int_cell(r, 0)).collect();
    ids.sort_unstable();
    assert_eq!(ids, (1..=60).collect::<Vec<_>>());

    // ORDER BY + LIMIT + OFFSET merge is exact.
    expected.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    let outcome = cluster
        .router
        .execute(
            "SELECT id, score FROM users ORDER BY score DESC, id ASC LIMIT 10 OFFSET 5",
            &[],
        )
        .unwrap();
    let got: Vec<(i64, i64)> = outcome
        .rows
        .iter()
        .map(|r| (int_cell(r, 0), int_cell(r, 1)))
        .collect();
    assert_eq!(got, expected[5..15].to_vec());

    // Filtered scatter (non-key predicate) still merges correctly.
    let outcome = cluster
        .router
        .execute(
            "SELECT id, score FROM users WHERE score >= 90 ORDER BY id ASC",
            &[],
        )
        .unwrap();
    let want: Vec<i64> = (1..=60i64).filter(|id| (id * 37) % 97 >= 90).collect();
    let got: Vec<i64> = outcome.rows.iter().map(|r| int_cell(r, 0)).collect();
    assert_eq!(got, want);

    // IN-list scatters only to the named shards.
    let outcome = cluster
        .router
        .execute(
            "SELECT id FROM users WHERE id IN (3, 17, 42) ORDER BY id",
            &[],
        )
        .unwrap();
    let got: Vec<i64> = outcome.rows.iter().map(|r| int_cell(r, 0)).collect();
    assert_eq!(got, vec![3, 17, 42]);
    assert!(outcome.shards_contacted.len() <= 3);
}

#[test]
fn scatter_cap_is_an_explicit_error() {
    let mut options = default_options();
    options.max_scatter_rows = 10;
    let cluster = start_cluster("cap", 4, 2, options);
    cluster.create_users();
    for id in 1..=30i64 {
        cluster.insert_user(id, id);
    }
    let err = cluster
        .router
        .execute("SELECT id FROM users", &[])
        .unwrap_err();
    assert!(
        err.message.contains("cap"),
        "expected explicit cap error, got: {}",
        err.message
    );
    // The same query with LIMIT is fine and exact.
    let outcome = cluster
        .router
        .execute("SELECT id FROM users ORDER BY id LIMIT 5", &[])
        .unwrap();
    let got: Vec<i64> = outcome.rows.iter().map(|r| int_cell(r, 0)).collect();
    assert_eq!(got, vec![1, 2, 3, 4, 5]);
}

#[test]
fn unsupported_shapes_are_refused_before_any_node_is_touched() {
    let cluster = start_cluster("reject", 8, 2, default_options());
    cluster.create_users();
    cluster
        .router
        .create_sharded_table(
            "CREATE TABLE IF NOT EXISTS orders (id BIGINT PRIMARY KEY, total BIGINT)",
            "id",
        )
        .unwrap();
    for id in 1..=10i64 {
        cluster.insert_user(id, id);
    }
    // Two ids on different shards for the multi-row check.
    let (shard_a, _) = cluster.router.route_key(&Value::Int64(1)).unwrap();
    let other = (2..1000i64)
        .find(|id| cluster.router.route_key(&Value::Int64(*id)).unwrap().0 != shard_a)
        .unwrap();

    let cases: Vec<(String, &str)> = vec![
        (
            "SELECT u.id FROM users u JOIN orders o ON o.id = u.id".into(),
            "cross-shard JOIN",
        ),
        (
            "UPDATE users SET score = 1".into(),
            "without a shard-key equality",
        ),
        (
            "DELETE FROM users WHERE score > 1".into(),
            "without a shard-key equality",
        ),
        ("SELECT COUNT(*) FROM users".into(), "aggregate"),
        ("SELECT DISTINCT score FROM users".into(), "DISTINCT"),
        (
            "INSERT INTO users (name, score) VALUES ('x', 1)".into(),
            "shard key column",
        ),
        (
            format!("INSERT INTO users (id, name, score) VALUES (1, 'a', 1), ({other}, 'b', 2)"),
            "spans shards",
        ),
        (
            "UPDATE users SET id = 12345 WHERE id = 1".into(),
            "move the row to another shard",
        ),
        (
            "SELECT id FROM nope WHERE id = 1".into(),
            "not a registered sharded table",
        ),
        (
            "INSERT INTO users (id, name, score) SELECT id, name, score FROM users".into(),
            "INSERT INTO",
        ),
        (
            "SELECT id FROM users WHERE id IN (SELECT id FROM orders)".into(),
            "subquery",
        ),
        ("BEGIN".into(), "session"),
        (
            "CREATE TABLE things (id BIGINT PRIMARY KEY)".into(),
            "create_sharded_table",
        ),
    ];
    for (sql, needle) in &cases {
        let err = cluster.router.execute(sql, &[]).unwrap_err();
        assert!(
            err.message.contains(needle),
            "sql {sql:?}: expected error containing {needle:?}, got {:?}",
            err.message
        );
    }
    // Nothing was written by the refused statements.
    let outcome = cluster.router.execute("SELECT id FROM users", &[]).unwrap();
    assert_eq!(outcome.rows.len(), 10);
}

#[test]
fn epoch_fencing_rejects_stale_router() {
    let cluster = start_cluster("fence", 8, 2, default_options());
    cluster.create_users();
    cluster.insert_user(1, 10);

    // A second router still holding the epoch-1 map.
    let members = cluster.router.members();
    let member_ids: Vec<String> = members.iter().map(|m| m.id.clone()).collect();
    let stale = ShardRouter::new(
        RouterShardMap::build(1, 8, 2, 128, &member_ids).unwrap(),
        members.clone(),
        cluster.router.tables(),
        default_options(),
    )
    .unwrap();
    stale
        .execute(
            "INSERT INTO users (id, name, score) VALUES (2, 'two', 20)",
            &[],
        )
        .unwrap();

    // Rebalance cutover: epoch 2, same placement, fence everywhere.
    cluster
        .router
        .update_map(
            RouterShardMap::build(2, 8, 2, 128, &member_ids).unwrap(),
            members.clone(),
        )
        .unwrap();
    let fenced = cluster.router.fence_all_nodes();
    assert_eq!(fenced.acked_nodes.len(), 3);
    assert!(fenced.degraded.is_empty(), "{:?}", fenced.degraded);

    // The stale router's write is fenced out on the nodes.
    let err = stale
        .execute(
            "INSERT INTO users (id, name, score) VALUES (3, 'three', 30)",
            &[],
        )
        .unwrap_err();
    assert_eq!(err.code, vazi_core::ErrorCode::SchemaConflict);
    assert!(err.message.contains("stale epoch 1"), "{}", err.message);

    // The current router keeps working; map downgrade is refused.
    cluster.insert_user(3, 30);
    let err = cluster
        .router
        .update_map(
            RouterShardMap::build(1, 8, 2, 128, &member_ids).unwrap(),
            members,
        )
        .unwrap_err();
    assert!(err.message.contains("epoch"), "{}", err.message);
}

#[test]
fn node_down_degrades_reads_and_writes_and_errors_when_shard_is_gone() {
    let mut cluster = start_cluster("down", 8, 2, default_options());
    cluster.create_users();
    for id in 1..=30i64 {
        cluster.insert_user(id, id);
    }
    // Pick an id and kill its primary owner.
    let probe = 11i64;
    let (shard, owners) = cluster.router.route_key(&Value::Int64(probe)).unwrap();
    let primary_idx = cluster.node_index(&owners[0]);
    let replica_idx = cluster.node_index(&owners[1]);
    cluster.nodes[primary_idx].kill();

    // Point read falls back to the replica, degradation reported.
    let outcome = cluster
        .router
        .execute("SELECT id FROM users WHERE id = $1", &[Value::Int64(probe)])
        .unwrap();
    assert_eq!(outcome.rows.len(), 1);
    assert_eq!(outcome.acked_nodes, vec![owners[1].clone()]);
    assert!(
        outcome.degraded.iter().any(|d| d.contains("replica")),
        "{:?}",
        outcome.degraded
    );

    // Scatter still complete via replicas, degradation reported.
    let outcome = cluster.router.execute("SELECT id FROM users", &[]).unwrap();
    assert_eq!(outcome.rows.len(), 30);
    assert!(!outcome.degraded.is_empty());

    // Write to the degraded shard acks on the reachable owner and
    // reports the unavailable one.
    let new_id = (100..1000i64)
        .find(|id| cluster.router.route_key(&Value::Int64(*id)).unwrap().0 == shard)
        .unwrap();
    let outcome = cluster
        .router
        .execute(
            "INSERT INTO users (id, name, score) VALUES ($1, 'degraded', 1)",
            &[Value::Int64(new_id)],
        )
        .unwrap();
    assert_eq!(outcome.acked_nodes, vec![owners[1].clone()]);
    assert!(
        outcome.degraded.iter().any(|d| d.contains("unavailable")),
        "{:?}",
        outcome.degraded
    );

    // Kill the replica too: the shard is gone and reads/scatter
    // fail loudly instead of returning partial data as complete.
    cluster.nodes[replica_idx].kill();
    let err = cluster
        .router
        .execute("SELECT id FROM users WHERE id = $1", &[Value::Int64(probe)])
        .unwrap_err();
    assert_eq!(err.code, vazi_core::ErrorCode::Io);
    assert!(
        err.message.contains(&format!("shard {shard} unavailable")),
        "{}",
        err.message
    );
    let err = cluster
        .router
        .execute("SELECT id FROM users", &[])
        .unwrap_err();
    assert!(err.message.contains("incomplete"), "{}", err.message);

    // Opt-in partial scatter reports the missing shard explicitly.
    let mut partial_options = default_options();
    partial_options.allow_partial_scatter = true;
    let partial = ShardRouter::new(
        cluster.router.shard_map(),
        cluster.router.members(),
        cluster.router.tables(),
        partial_options,
    )
    .unwrap();
    let outcome = partial.execute("SELECT id FROM users", &[]).unwrap();
    // Both dead nodes own several shards between them; every shard
    // whose two owners are the dead pair is reported missing.
    assert!(
        outcome.missing_shards.contains(&shard),
        "missing {:?} must include probe shard {shard}",
        outcome.missing_shards
    );
    assert!(outcome.rows.len() < 31);
    assert!(!outcome.degraded.is_empty());

    // Nodes come back with their data (and fence) intact.
    cluster.nodes[primary_idx].restart();
    cluster.nodes[replica_idx].restart();
    // Member addresses changed (new ephemeral ports): refresh map.
    let members: Vec<ShardMember> = cluster
        .nodes
        .iter()
        .map(|n| ShardMember::new(n.id.clone(), n.addr.clone()))
        .collect();
    cluster
        .router
        .update_map(cluster.router.shard_map(), members)
        .unwrap();
    let outcome = cluster
        .router
        .execute("SELECT id FROM users WHERE id = $1", &[Value::Int64(probe)])
        .unwrap();
    assert_eq!(outcome.rows.len(), 1);
}

#[test]
fn single_shard_transaction_commits_and_rolls_back() {
    let cluster = start_cluster("txn", 8, 2, default_options());
    cluster.create_users();
    cluster.insert_user(1, 10);
    let (shard_a, _) = cluster.router.route_key(&Value::Int64(500)).unwrap();
    let same_shard = (501..2000i64)
        .find(|id| cluster.router.route_key(&Value::Int64(*id)).unwrap().0 == shard_a)
        .unwrap();
    let other_shard = (501..2000i64)
        .find(|id| cluster.router.route_key(&Value::Int64(*id)).unwrap().0 != shard_a)
        .unwrap();

    let mut session = cluster.router.session();
    session.execute("BEGIN", &[]).unwrap();
    session
        .execute(
            "INSERT INTO users (id, name, score) VALUES (500, 'txn', 1)",
            &[],
        )
        .unwrap();
    assert_eq!(session.pinned_shard(), Some(shard_a));
    // Read-your-writes inside the transaction.
    let outcome = session
        .execute("SELECT id FROM users WHERE id = 500", &[])
        .unwrap();
    assert_eq!(outcome.rows.len(), 1);
    session
        .execute(
            &format!("INSERT INTO users (id, name, score) VALUES ({same_shard}, 'txn2', 2)"),
            &[],
        )
        .unwrap();
    // Scatter inside the transaction is refused (it could not see
    // this transaction's own writes).
    let err = session.execute("SELECT id FROM users", &[]).unwrap_err();
    assert!(err.message.contains("scatter"), "{}", err.message);
    let outcome = session.execute("COMMIT", &[]).unwrap();
    assert_eq!(outcome.acked_nodes.len(), 2);
    assert!(!session.in_transaction());

    // A statement for another shard now pins that shard too
    // (cross-shard transaction), but this cluster has no
    // coordinator decision log, so COMMIT refuses rather than
    // committing non-atomically; ROLLBACK still works and
    // nothing becomes visible.
    let same_shard2 = (2000..4000i64)
        .find(|id| cluster.router.route_key(&Value::Int64(*id)).unwrap().0 == shard_a)
        .unwrap();
    session.execute("BEGIN", &[]).unwrap();
    session
        .execute(
            &format!("INSERT INTO users (id, name, score) VALUES ({same_shard2}, 'x', 3)"),
            &[],
        )
        .unwrap();
    session
        .execute(
            &format!("INSERT INTO users (id, name, score) VALUES ({other_shard}, 'x', 3)"),
            &[],
        )
        .unwrap();
    let err = session.execute("COMMIT", &[]).unwrap_err();
    assert!(err.message.contains("decision log"), "{}", err.message);
    session.execute("ROLLBACK", &[]).unwrap();
    for id in [same_shard2, other_shard] {
        let outcome = cluster
            .router
            .execute("SELECT id FROM users WHERE id = $1", &[Value::Int64(id)])
            .unwrap();
        assert!(outcome.rows.is_empty(), "rolled-back id {id} leaked");
    }

    for id in [500, same_shard] {
        let outcome = cluster
            .router
            .execute("SELECT id FROM users WHERE id = $1", &[Value::Int64(id)])
            .unwrap();
        assert_eq!(outcome.rows.len(), 1, "committed id {id} must be visible");
    }
    let outcome = cluster
        .router
        .execute(
            "SELECT id FROM users WHERE id = $1",
            &[Value::Int64(other_shard)],
        )
        .unwrap();
    assert!(outcome.rows.is_empty());

    // Rollback discards.
    session.execute("BEGIN", &[]).unwrap();
    session
        .execute(
            "INSERT INTO users (id, name, score) VALUES (900, 'gone', 9)",
            &[],
        )
        .unwrap();
    session.execute("ROLLBACK", &[]).unwrap();
    let outcome = cluster
        .router
        .execute("SELECT id FROM users WHERE id = 900", &[])
        .unwrap();
    assert!(outcome.rows.is_empty(), "rolled-back row must not exist");
}

#[test]
fn ddl_partial_failure_is_reported_and_retryable() {
    let mut cluster = start_cluster("ddl", 4, 2, default_options());
    cluster.nodes[2].kill();
    let outcome = cluster
        .router
        .create_sharded_table(
            "CREATE TABLE IF NOT EXISTS users \
             (id BIGINT PRIMARY KEY, name TEXT, score BIGINT)",
            "id",
        )
        .unwrap();
    assert_eq!(outcome.acked_nodes.len(), 2);
    assert_eq!(outcome.degraded.len(), 1);
    assert!(
        outcome.degraded[0].contains("node-c"),
        "{:?}",
        outcome.degraded
    );

    // Node returns; the same DDL is the idempotent retry.
    cluster.nodes[2].restart();
    let members: Vec<ShardMember> = cluster
        .nodes
        .iter()
        .map(|n| ShardMember::new(n.id.clone(), n.addr.clone()))
        .collect();
    cluster
        .router
        .update_map(cluster.router.shard_map(), members)
        .unwrap();
    let outcome = cluster
        .router
        .create_sharded_table(
            "CREATE TABLE IF NOT EXISTS users \
             (id BIGINT PRIMARY KEY, name TEXT, score BIGINT)",
            "id",
        )
        .unwrap();
    assert_eq!(outcome.acked_nodes.len(), 3);
    assert!(outcome.degraded.is_empty(), "{:?}", outcome.degraded);

    for id in 1..=20i64 {
        cluster.insert_user(id, id);
    }
    let outcome = cluster.router.execute("SELECT id FROM users", &[]).unwrap();
    assert_eq!(outcome.rows.len(), 20);

    // DROP broadcasts and unregisters.
    let outcome = cluster.router.execute("DROP TABLE users", &[]).unwrap();
    assert_eq!(outcome.acked_nodes.len(), 3);
    assert!(cluster.router.tables().is_empty());
    let err = cluster
        .router
        .execute("SELECT id FROM users WHERE id = 1", &[])
        .unwrap_err();
    assert!(err.message.contains("not a registered"), "{}", err.message);
}

#[test]
fn wrong_secret_and_wrong_node_identity_are_refused() {
    let cluster = start_cluster("auth", 4, 2, default_options());
    cluster.create_users();

    let mut bad_options = default_options();
    bad_options.secret = Some("wrong".to_string());
    let bad = ShardRouter::new(
        cluster.router.shard_map(),
        cluster.router.members(),
        cluster.router.tables(),
        bad_options,
    )
    .unwrap();
    let err = bad
        .execute(
            "INSERT INTO users (id, name, score) VALUES (1, 'x', 1)",
            &[],
        )
        .unwrap_err();
    assert_eq!(err.code, vazi_core::ErrorCode::AuthenticationFailed);

    // Member id pointing at another node's address: identity check
    // refuses to route there.
    let mut members = cluster.router.members();
    members[0].addr = members[1].addr.clone();
    let confused = ShardRouter::new(
        cluster.router.shard_map(),
        members,
        cluster.router.tables(),
        default_options(),
    )
    .unwrap();
    // Write keys until one routes to a shard owned by members[0]'s id.
    let victim = cluster.router.members()[0].id.clone();
    let id = (1..1000i64)
        .find(|id| {
            confused
                .route_key(&Value::Int64(*id))
                .unwrap()
                .1
                .contains(&victim)
        })
        .unwrap();
    let err = confused
        .execute(
            "INSERT INTO users (id, name, score) VALUES ($1, 'x', 1)",
            &[Value::Int64(id)],
        )
        .unwrap_err();
    assert!(err.message.contains("identity mismatch"), "{}", err.message);
}
