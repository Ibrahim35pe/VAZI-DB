//! Cross-shard two-phase commit proof: durable prepare at every
//! owner, coordinator decision log, vote-no abort with no partial
//! visibility, and recovery re-drive after coordinator crash
//! (decision recorded / intent only).
//!
//! Proof level: loopback, one host. Not multi-host/WAN.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use vazi_server::shard_router::{
    participant_gid, RouterShardMap, ShardMember, ShardRouter, ShardRouterOptions, ShardSqlNode,
    ShardSqlNodeOptions, ShardSqlServer,
};
use vazi_sql::VaziDb;
use vazi_types::Value;

const SECRET: &str = "two-phase-test-secret";

fn temp_dir(tag: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "vazi-shard-2pc-{tag}-{}-{}",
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
        for _ in 0..50 {
            if let Ok(db) = VaziDb::open_named(&self.dir, &format!("vazi-node-{}", self.id)) {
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
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("node {} failed to reopen", self.id);
    }
    fn kill(&mut self) {
        if let Some(server) = self.server.take() {
            server.shutdown();
        }
    }
    fn db(&self) -> Arc<VaziDb> {
        Arc::clone(self.server.as_ref().unwrap().node().db())
    }
}

struct Cluster {
    base: PathBuf,
    nodes: Vec<TestNode>,
    router: Arc<ShardRouter>,
}

fn start_cluster(tag: &str) -> Cluster {
    let base = temp_dir(tag);
    let nodes: Vec<TestNode> = ["node-a", "node-b", "node-c"]
        .iter()
        .map(|id| TestNode::start(&base, id))
        .collect();
    let router = build_router(&base, &nodes);
    let cluster = Cluster {
        base,
        nodes,
        router,
    };
    cluster
        .router
        .create_sharded_table(
            "CREATE TABLE IF NOT EXISTS users (id BIGINT PRIMARY KEY, name TEXT)",
            "id",
        )
        .unwrap();
    cluster
}

fn build_router(base: &std::path::Path, nodes: &[TestNode]) -> Arc<ShardRouter> {
    let members: Vec<ShardMember> = nodes
        .iter()
        .map(|n| ShardMember::new(n.id.clone(), n.addr.clone()))
        .collect();
    let member_ids: Vec<String> = members.iter().map(|m| m.id.clone()).collect();
    let map = RouterShardMap::build(1, 8, 2, 128, &member_ids).unwrap();
    Arc::new(
        ShardRouter::new(
            map,
            members,
            Vec::new(),
            ShardRouterOptions {
                secret: Some(SECRET.to_string()),
                rpc_timeout: Duration::from_secs(3),
                decision_log_path: Some(base.join("decisions.log")),
                coordinator_id: "test-coord".to_string(),
                ..Default::default()
            },
        )
        .unwrap(),
    )
}

impl Cluster {
    fn ids_on_two_shards(&self) -> (i64, i64) {
        let shard = |id: i64| self.router.route_key(&Value::Int64(id)).unwrap().0;
        let first = 1i64;
        let other = (2..10_000).find(|id| shard(*id) != shard(first)).unwrap();
        (first, other)
    }
    fn exists(&self, id: i64) -> bool {
        !self
            .router
            .execute("SELECT id FROM users WHERE id = $1", &[Value::Int64(id)])
            .unwrap()
            .rows
            .is_empty()
    }
    fn refresh_members(&mut self) {
        let members: Vec<ShardMember> = self
            .nodes
            .iter()
            .map(|n| ShardMember::new(n.id.clone(), n.addr.clone()))
            .collect();
        self.router
            .update_map(self.router.shard_map(), members)
            .unwrap();
    }
}

#[test]
fn cross_shard_commit_is_atomic_via_two_phase() {
    let cluster = start_cluster("commit");
    let (a, b) = cluster.ids_on_two_shards();
    let mut session = cluster.router.session();
    session.execute("BEGIN", &[]).unwrap();
    session
        .execute(&format!("INSERT INTO users VALUES ({a}, 'a')"), &[])
        .unwrap();
    session
        .execute(&format!("INSERT INTO users VALUES ({b}, 'b')"), &[])
        .unwrap();
    assert_eq!(session.wrote_shards().len(), 2);
    // Not visible outside before COMMIT.
    assert!(!cluster.exists(a));
    assert!(!cluster.exists(b));
    let outcome = session.execute("COMMIT", &[]).unwrap();
    assert!(outcome.message.contains("two-phase"), "{}", outcome.message);
    assert!(cluster.exists(a));
    assert!(cluster.exists(b));
    // No in-doubt left behind.
    let report = cluster.router.recover_in_doubt(None).unwrap();
    assert!(report.unresolved.is_empty(), "{:?}", report.unresolved);
}

#[test]
fn cross_shard_rollback_leaves_nothing() {
    let cluster = start_cluster("rollback");
    let (a, b) = cluster.ids_on_two_shards();
    let mut session = cluster.router.session();
    session.execute("BEGIN", &[]).unwrap();
    session
        .execute(&format!("INSERT INTO users VALUES ({a}, 'a')"), &[])
        .unwrap();
    session
        .execute(&format!("INSERT INTO users VALUES ({b}, 'b')"), &[])
        .unwrap();
    session.execute("ROLLBACK", &[]).unwrap();
    assert!(!cluster.exists(a));
    assert!(!cluster.exists(b));
}

#[test]
fn vote_no_aborts_everywhere_no_partial_visibility() {
    let cluster = start_cluster("vote-no");
    let (a, b) = cluster.ids_on_two_shards();
    let mut session = cluster.router.session();
    session.execute("BEGIN", &[]).unwrap();
    session
        .execute(&format!("INSERT INTO users VALUES ({a}, 'a')"), &[])
        .unwrap();
    session
        .execute(&format!("INSERT INTO users VALUES ({b}, 'b')"), &[])
        .unwrap();
    // Fence one owner of shard B past the router epoch before
    // COMMIT: its prepare vote is refused, so the whole
    // transaction must abort.
    let (_, owners_b) = cluster.router.route_key(&Value::Int64(b)).unwrap();
    let victim = cluster
        .nodes
        .iter()
        .position(|n| n.id == owners_b[0])
        .unwrap();
    cluster.nodes[victim]
        .server
        .as_ref()
        .unwrap()
        .node()
        .fence(2)
        .unwrap();
    let err = session.execute("COMMIT", &[]).unwrap_err();
    assert!(err.message.contains("aborted"), "{}", err.message);
    assert!(
        err.message.contains("nothing was committed"),
        "{}",
        err.message
    );
    // Raise the router to the new epoch; neither row is visible.
    let members: Vec<ShardMember> = cluster
        .nodes
        .iter()
        .map(|n| ShardMember::new(n.id.clone(), n.addr.clone()))
        .collect();
    let member_ids: Vec<String> = members.iter().map(|m| m.id.clone()).collect();
    cluster
        .router
        .update_map(
            RouterShardMap::build(2, 8, 2, 128, &member_ids).unwrap(),
            members,
        )
        .unwrap();
    assert!(!cluster.exists(a), "partial commit leaked on shard A");
    assert!(!cluster.exists(b), "partial commit leaked on shard B");
    let report = cluster.router.recover_in_doubt(None).unwrap();
    assert!(report.unresolved.is_empty(), "{:?}", report.unresolved);
}

fn write_decision_log(base: &std::path::Path, lines: &[(&str, &str, &str)]) {
    let mut text = String::new();
    for (kind, gid, payload) in lines {
        let body = format!("v1|{kind}|{gid}|{payload}");
        text.push_str(&format!(
            "{body}|{:08x}\n",
            vazi_core::crc32(body.as_bytes())
        ));
    }
    std::fs::write(base.join("decisions.log"), text).unwrap();
}

fn prepare_on_owners(cluster: &Cluster, id: i64, gid: &str) -> String {
    let (shard, owners) = cluster.router.route_key(&Value::Int64(id)).unwrap();
    for owner in &owners {
        let node = cluster.nodes.iter().find(|n| &n.id == owner).unwrap();
        let db = node.db();
        let mut session = db.session();
        session.execute("BEGIN", &[]).unwrap();
        session
            .execute(&format!("INSERT INTO users VALUES ({id}, 'x')"), &[])
            .unwrap();
        session
            .prepare_transaction(&participant_gid(gid, owner, shard))
            .unwrap();
    }
    format!("shard{shard}:{}", owners.join(","))
}

#[test]
fn recovery_redrives_recorded_commit_decision() {
    let mut cluster = start_cluster("recover-commit");
    let (a, b) = cluster.ids_on_two_shards();
    // Coordinator prepared everywhere, recorded COMMIT, then
    // crashed before sending it.
    let pa = prepare_on_owners(&cluster, a, "test-coord-1-crash");
    let pb = prepare_on_owners(&cluster, b, "test-coord-1-crash");
    write_decision_log(
        &cluster.base,
        &[
            ("intent", "test-coord-1-crash", &format!("{pa};{pb}")),
            ("decision", "test-coord-1-crash", "commit"),
        ],
    );
    assert!(!cluster.exists(a));
    // Participants crash/restart while in-doubt: prepared state
    // and locks are reconstructed from disk on reopen.
    for node in cluster.nodes.iter_mut() {
        node.kill();
        node.restart();
    }
    cluster.refresh_members();
    assert!(!cluster.exists(a), "prepared row visible before decision");
    // A fresh coordinator (new router, same log) recovers.
    let router = build_router(&cluster.base, &cluster.nodes);
    router
        .register_table("users", "id", vec!["id".into(), "name".into()])
        .unwrap();
    let report = router.recover_in_doubt(None).unwrap();
    assert_eq!(report.resolved, vec!["test-coord-1-crash".to_string()]);
    assert!(report.unresolved.is_empty());
    assert!(cluster.exists(a));
    assert!(cluster.exists(b));
    // Idempotent: a second pass finds nothing.
    let report = router.recover_in_doubt(None).unwrap();
    assert!(report.resolved.is_empty() && report.unresolved.is_empty());
}

#[test]
fn recovery_presumed_abort_on_intent_only() {
    let cluster = start_cluster("recover-abort");
    let (a, b) = cluster.ids_on_two_shards();
    // Coordinator crashed mid-prepare: intent recorded, no
    // decision. Recovery must abort everywhere.
    let pa = prepare_on_owners(&cluster, a, "test-coord-2-crash");
    let pb = prepare_on_owners(&cluster, b, "test-coord-2-crash");
    write_decision_log(
        &cluster.base,
        &[("intent", "test-coord-2-crash", &format!("{pa};{pb}"))],
    );
    let router = build_router(&cluster.base, &cluster.nodes);
    router
        .register_table("users", "id", vec!["id".into(), "name".into()])
        .unwrap();
    let report = router.recover_in_doubt(None).unwrap();
    assert_eq!(report.resolved, vec!["test-coord-2-crash".to_string()]);
    assert!(!cluster.exists(a));
    assert!(!cluster.exists(b));
}
