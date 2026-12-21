//! In-process 3-node Raft cluster over real SQL state machines:
//! election, replication, leader kill + re-election with no
//! committed write lost, follower restart catch-up, minority
//! partition cannot commit, follower write forwarding.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use vazi_consensus::sql::SqlApplier;
use vazi_consensus::{ClusterConfig, InProcessTransport, Node, ProposeError, Role};

struct TestNode {
    node: Node,
    db: Arc<vazi_sql::VaziDb>,
}

fn base_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("vazi-consensus-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn start_node(
    transport: &Arc<InProcessTransport>,
    base: &Path,
    id: u64,
    peers: &[u64],
) -> TestNode {
    let raft_dir = base.join(format!("node{id}-raft"));
    let db_dir = base.join(format!("node{id}-db"));
    let db = vazi_sql::VaziDb::open(&db_dir).unwrap();
    let applier = SqlApplier::new(db.clone()).unwrap();
    let mut cfg = ClusterConfig::new(id, peers.to_vec(), raft_dir);
    cfg.election_timeout_min_ms = 1500;
    cfg.election_timeout_max_ms = 3000;
    cfg.heartbeat_ms = 200;
    let node = Node::start(cfg, transport.for_node(id), Box::new(applier)).unwrap();
    transport.register(&node);
    TestNode { node, db }
}

fn wait_for<F: FnMut() -> bool>(what: &str, timeout: Duration, mut check: F) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if check() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("timed out waiting for {what}");
}

fn leader_of(nodes: &[&TestNode]) -> Option<usize> {
    nodes.iter().position(|n| n.node.is_leader())
}

fn wait_leader(nodes: &[&TestNode]) -> usize {
    let mut found = None;
    wait_for("a leader", Duration::from_secs(10), || {
        found = leader_of(nodes);
        found.is_some()
    });
    found.unwrap()
}

fn query(db: &Arc<vazi_sql::VaziDb>, sql: &str) -> Vec<Vec<String>> {
    let mut session = db.session();
    let result = session.execute(sql, &[]).unwrap();
    result
        .rows
        .iter()
        .map(|row| row.iter().map(vazi_sql::format_value).collect())
        .collect()
}

fn propose(node: &Node, sql: &str) {
    node.propose(sql.as_bytes(), Duration::from_secs(10))
        .unwrap_or_else(|e| panic!("propose {sql:?} failed: {e}"));
}

#[test]
fn three_node_election_replication_kill_and_restart() {
    let base = base_dir("cluster");
    let transport = InProcessTransport::new();
    let peers = [1, 2, 3];
    let n1 = start_node(&transport, &base, 1, &peers);
    let n2 = start_node(&transport, &base, 2, &peers);
    let n3 = start_node(&transport, &base, 3, &peers);
    let nodes = [&n1, &n2, &n3];

    let leader = wait_leader(&nodes);
    // Write through the leader, and through a follower (forwarding).
    propose(
        &nodes[leader].node,
        "CREATE TABLE players (id BIGINT PRIMARY KEY, name TEXT, score BIGINT)",
    );
    let follower = (leader + 1) % 3;
    propose(
        &nodes[follower].node,
        "INSERT INTO players VALUES (1, 'sara', 99), (2, 'omar', 50)",
    );
    for i in 3..=12 {
        propose(
            &nodes[leader].node,
            &format!("INSERT INTO players VALUES ({i}, 'p{i}', {})", i * 10),
        );
    }
    // Every node applies every committed write.
    for node in &nodes {
        wait_for("all nodes applied", Duration::from_secs(10), || {
            node.node.status().last_applied >= 13
        });
        let rows = query(&node.db, "SELECT count(*), sum(score) FROM players");
        assert_eq!(rows[0][0], "12");
    }
    // Replicated DDL after data: schema evolution applies on all
    // nodes and later writes resolve against the new revision.
    propose(
        &nodes[leader].node,
        "ALTER TABLE players ADD COLUMN team TEXT DEFAULT 'none'",
    );
    propose(
        &nodes[leader].node,
        "INSERT INTO players (id, name, score, team) VALUES (50, 'zoe', 7, 'red')",
    );
    for node in &nodes {
        wait_for("alter applied", Duration::from_secs(10), || {
            node.node.status().last_applied >= 15
        });
        let rows = query(&node.db, "SELECT team FROM players WHERE id = 50");
        assert_eq!(rows[0][0], "red");
    }
    propose(&nodes[leader].node, "DELETE FROM players WHERE id = 50");

    // Quorum read via a follower (forwarded to leader).
    let read = nodes[follower]
        .node
        .read(
            b"SELECT name FROM players WHERE id = 1",
            Duration::from_secs(5),
        )
        .unwrap();
    assert!(String::from_utf8_lossy(&read).contains("sara"));

    // Kill the leader: a new leader is elected from the majority and
    // no committed write is lost.
    let killed_id = nodes[leader].node.id();
    nodes[leader].node.shutdown();
    transport.unregister(killed_id);
    let survivors: Vec<&TestNode> = nodes
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != leader)
        .map(|(_, n)| *n)
        .collect();
    let new_leader = wait_leader(&survivors);
    let rows = query(&survivors[new_leader].db, "SELECT count(*) FROM players");
    assert_eq!(rows[0][0], "12", "committed writes lost after leader kill");
    propose(
        &survivors[new_leader].node,
        "INSERT INTO players (id, name, score) VALUES (100, 'after-kill', 1)",
    );

    // Restart the killed node with its persisted log + database: it
    // catches up (including the write it missed) without duplicating
    // already-applied entries.
    let restarted = start_node(&transport, &base, killed_id, &peers);
    wait_for("restarted node catch-up", Duration::from_secs(10), || {
        restarted.node.status().last_applied >= survivors[new_leader].node.status().commit_index
    });
    let rows = query(&restarted.db, "SELECT count(*) FROM players");
    assert_eq!(rows[0][0], "13");
    let rows = query(&restarted.db, "SELECT name FROM players WHERE id = 100");
    assert_eq!(rows[0][0], "after-kill");

    for node in &survivors {
        node.node.shutdown();
    }
    restarted.node.shutdown();
}

#[test]
fn minority_partition_cannot_commit() {
    let base = base_dir("partition");
    let transport = InProcessTransport::new();
    let peers = [1, 2, 3];
    let n1 = start_node(&transport, &base, 1, &peers);
    let n2 = start_node(&transport, &base, 2, &peers);
    let n3 = start_node(&transport, &base, 3, &peers);
    let nodes = [&n1, &n2, &n3];
    let leader = wait_leader(&nodes);
    propose(
        &nodes[leader].node,
        "CREATE TABLE t (id BIGINT PRIMARY KEY)",
    );
    propose(&nodes[leader].node, "INSERT INTO t VALUES (1)");
    for node in &nodes {
        wait_for("initial replication", Duration::from_secs(10), || {
            node.node.status().last_applied >= 3
        });
    }

    // Isolate the leader: it is a minority of one and must not be
    // able to commit new writes. The majority side elects a new
    // leader and keeps committing.
    let old_leader_id = nodes[leader].node.id();
    transport.isolate(old_leader_id);
    let majority: Vec<&TestNode> = nodes
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != leader)
        .map(|(_, n)| *n)
        .collect();
    let new_leader = wait_leader(&majority);
    propose(&majority[new_leader].node, "INSERT INTO t VALUES (2)");

    let isolated_commit_before = nodes[leader].node.status().commit_index;
    let result = nodes[leader]
        .node
        .propose(b"INSERT INTO t VALUES (999)", Duration::from_millis(800));
    // CheckQuorum: the isolated leader steps down once it loses
    // majority contact, so the proposal may also fail fast with
    // NotLeader instead of timing out. All three are refusals; the
    // safety assertions below (commit index unchanged, write
    // invisible, convergence after heal) are unchanged.
    assert!(
        matches!(
            result,
            Err(ProposeError::Timeout)
                | Err(ProposeError::LeadershipLost)
                | Err(ProposeError::NotLeader { .. })
        ),
        "minority leader must not commit, got {result:?}"
    );
    assert_eq!(
        nodes[leader].node.status().commit_index,
        isolated_commit_before,
        "minority partition advanced its commit index"
    );
    // The uncommitted minority write is not visible anywhere.
    let rows = query(&majority[new_leader].db, "SELECT count(*) FROM t");
    assert_eq!(rows[0][0], "2");

    // Heal: the old leader rejoins, steps down, its uncommitted
    // entry is overwritten, and it converges to the majority log.
    transport.heal_all();
    wait_for("old leader convergence", Duration::from_secs(15), || {
        let status = nodes[leader].node.status();
        status.role == Role::Follower
            && status.last_applied >= majority[new_leader].node.status().commit_index
    });
    let rows = query(&nodes[leader].db, "SELECT id FROM t ORDER BY id");
    assert_eq!(rows, vec![vec!["1".to_string()], vec!["2".to_string()]]);

    for node in &nodes {
        node.node.shutdown();
    }
}

#[test]
fn single_node_cluster_and_apply_errors() {
    let base = base_dir("single");
    let transport = InProcessTransport::new();
    let n1 = start_node(&transport, &base, 1, &[1]);
    wait_for("single node leader", Duration::from_secs(5), || {
        n1.node.is_leader()
    });
    propose(&n1.node, "CREATE TABLE t (id BIGINT PRIMARY KEY)");
    propose(&n1.node, "INSERT INTO t VALUES (1)");
    // Duplicate PK: entry commits, applier rejects, error surfaces,
    // cluster keeps working and the watermark advances past it.
    let err = n1
        .node
        .propose(b"INSERT INTO t VALUES (1)", Duration::from_secs(5))
        .unwrap_err();
    assert!(matches!(err, ProposeError::Apply(_)), "got {err:?}");
    propose(&n1.node, "INSERT INTO t VALUES (2)");
    // Volatile SQL is rejected at apply on every node.
    let err = n1
        .node
        .propose(
            b"CREATE TABLE bad (id BIGINT, at TIMESTAMP DEFAULT now())",
            Duration::from_secs(5),
        )
        .unwrap_err();
    assert!(matches!(err, ProposeError::Apply(_)), "got {err:?}");
    let rows = query(&n1.db, "SELECT count(*) FROM t");
    assert_eq!(rows[0][0], "2");
    // Restart single node: replay must not duplicate rows.
    n1.node.shutdown();
    transport.unregister(1);
    let restarted = start_node(&transport, &base, 1, &[1]);
    wait_for("restarted leader", Duration::from_secs(5), || {
        restarted.node.is_leader()
    });
    propose(&restarted.node, "INSERT INTO t VALUES (3)");
    let rows = query(&restarted.db, "SELECT count(*) FROM t");
    assert_eq!(rows[0][0], "3");
    restarted.node.shutdown();
}
