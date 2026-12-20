//! Hardening tests: snapshots + log compaction + InstallSnapshot
//! catch-up, restart recovery, corrupt-snapshot rejection,
//! shared-secret wire authentication (wrong key / plaintext /
//! tamper / replay), single-server membership changes, and atomic
//! batch entries.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use vazi_consensus::sql::SqlApplier;
use vazi_consensus::wire::{AuthKey, Envelope};
use vazi_consensus::{ClusterConfig, InProcessTransport, Node, ProposeError, Rpc, RpcResponse};

struct TestNode {
    node: Node,
    db: Arc<vazi_sql::VaziDb>,
    raft_dir: PathBuf,
    db_dir: PathBuf,
}

fn base_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "vazi-consensus-hardening-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn start_node_with(
    transport: &Arc<InProcessTransport>,
    base: &Path,
    id: u64,
    peers: &[u64],
    configure: impl FnOnce(&mut ClusterConfig),
) -> TestNode {
    let raft_dir = base.join(format!("node{id}-raft"));
    let db_dir = base.join(format!("node{id}-db"));
    let db = vazi_sql::VaziDb::open(&db_dir).unwrap();
    let applier = SqlApplier::new(db.clone()).unwrap();
    let mut cfg = ClusterConfig::new(id, peers.to_vec(), raft_dir.clone());
    cfg.election_timeout_min_ms = 1500;
    cfg.election_timeout_max_ms = 3000;
    cfg.heartbeat_ms = 200;
    configure(&mut cfg);
    let node = Node::start(cfg, transport.for_node(id), Box::new(applier)).unwrap();
    transport.register(&node);
    TestNode {
        node,
        db,
        raft_dir,
        db_dir,
    }
}

fn start_node(
    transport: &Arc<InProcessTransport>,
    base: &Path,
    id: u64,
    peers: &[u64],
) -> TestNode {
    start_node_with(transport, base, id, peers, |_| {})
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

fn count(db: &Arc<vazi_sql::VaziDb>, table: &str) -> String {
    query(db, &format!("SELECT count(*) FROM {table}"))[0][0].clone()
}

fn propose(node: &Node, sql: &str) {
    node.propose(sql.as_bytes(), Duration::from_secs(10))
        .unwrap_or_else(|e| panic!("propose {sql:?} failed: {e}"));
}

fn log_bytes(node: &TestNode) -> u64 {
    std::fs::metadata(node.raft_dir.join("raft-log.bin"))
        .map(|m| m.len())
        .unwrap_or(0)
}

#[test]
fn snapshot_compaction_and_lagging_follower_catches_up_via_snapshot() {
    let base = base_dir("snapshot");
    let transport = InProcessTransport::new();
    let peers = [1, 2, 3];
    // Small auto-snapshot threshold so compaction happens without
    // manual intervention.
    let configure = |cfg: &mut ClusterConfig| {
        cfg.snapshot_threshold = 10;
        cfg.snapshot_retention = 2;
    };
    let n1 = start_node_with(&transport, &base, 1, &peers, configure);
    let n2 = start_node_with(&transport, &base, 2, &peers, configure);
    let n3 = start_node_with(&transport, &base, 3, &peers, configure);
    let nodes = [&n1, &n2, &n3];
    let leader = wait_leader(&nodes);
    propose(
        &nodes[leader].node,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)",
    );
    for i in 1..=5 {
        propose(
            &nodes[leader].node,
            &format!("INSERT INTO t VALUES ({i}, 'v{i}')"),
        );
    }
    for node in &nodes {
        wait_for("initial replication", Duration::from_secs(10), || {
            node.node.status().last_applied >= 7
        });
    }

    // Kill a follower, then write enough that the leader snapshots
    // and compacts past everything the follower has.
    let lagging = (leader + 1) % 3;
    let lagging_id = nodes[lagging].node.id();
    nodes[lagging].node.shutdown();
    transport.unregister(lagging_id);
    let log_before = log_bytes(nodes[leader]);
    for i in 6..=40 {
        propose(
            &nodes[leader].node,
            &format!("INSERT INTO t VALUES ({i}, 'value-{i}-padding-padding')"),
        );
    }
    wait_for("leader auto-snapshot", Duration::from_secs(10), || {
        nodes[leader].node.status().snapshot_index >= 30
    });
    let log_after = log_bytes(nodes[leader]);
    assert!(
        log_after < log_before,
        "compaction did not shrink leader log: {log_before} -> {log_after}"
    );
    // Retention: at most 2 snapshot files on the leader.
    let snapshot_files = std::fs::read_dir(nodes[leader].raft_dir.join("snapshots"))
        .unwrap()
        .count();
    assert!(
        snapshot_files <= 2,
        "retention violated: {snapshot_files} files"
    );

    // Restart the lagging node with wiped state (replacement node):
    // it can only catch up via InstallSnapshot.
    let _ = std::fs::remove_dir_all(&nodes[lagging].raft_dir);
    let _ = std::fs::remove_dir_all(&nodes[lagging].db_dir);
    let rejoined = start_node_with(&transport, &base, lagging_id, &peers, configure);
    wait_for("snapshot catch-up", Duration::from_secs(15), || {
        let status = rejoined.node.status();
        status.snapshot_index > 0 && status.last_applied >= nodes[leader].node.status().commit_index
    });
    // The rejoined node's database was restored from the snapshot;
    // query through a fresh handle to its directory.
    let rejoined_db = vazi_sql::VaziDb::open(&rejoined.db_dir).unwrap();
    assert_eq!(count(&rejoined_db, "t"), "40");
    let rows = query(&rejoined_db, "SELECT v FROM t WHERE id = 40");
    assert_eq!(rows[0][0], "value-40-padding-padding");

    // And it keeps replicating new writes after the snapshot.
    propose(&nodes[leader].node, "INSERT INTO t VALUES (100, 'after')");
    wait_for("post-snapshot replication", Duration::from_secs(10), || {
        rejoined.node.status().last_applied >= nodes[leader].node.status().commit_index
    });
    let rejoined_db = vazi_sql::VaziDb::open(&rejoined.db_dir).unwrap();
    assert_eq!(count(&rejoined_db, "t"), "41");

    for (i, node) in nodes.iter().enumerate() {
        if i != lagging {
            node.node.shutdown();
        }
    }
    rejoined.node.shutdown();
}

#[test]
fn restart_after_compaction_and_corrupt_snapshot_rejected() {
    let base = base_dir("restart-snapshot");
    let transport = InProcessTransport::new();
    let n1 = start_node_with(&transport, &base, 1, &[1], |cfg| {
        cfg.snapshot_threshold = 0; // manual snapshots only
    });
    wait_for("leader", Duration::from_secs(5), || n1.node.is_leader());
    propose(&n1.node, "CREATE TABLE t (id BIGINT PRIMARY KEY)");
    for i in 1..=10 {
        propose(&n1.node, &format!("INSERT INTO t VALUES ({i})"));
    }
    let log_before = log_bytes(&n1);
    let snapshot_index = n1.node.snapshot_now().unwrap().expect("snapshot taken");
    assert!(snapshot_index >= 12);
    let log_after = log_bytes(&n1);
    assert!(
        log_after < log_before,
        "manual compaction did not shrink log: {log_before} -> {log_after}"
    );
    propose(&n1.node, "INSERT INTO t VALUES (11)");
    n1.node.shutdown();
    transport.unregister(1);

    // Restart from snapshot + log suffix: state preserved, no
    // duplicate apply.
    let restarted = start_node_with(&transport, &base, 1, &[1], |cfg| {
        cfg.snapshot_threshold = 0;
    });
    wait_for("restarted leader", Duration::from_secs(5), || {
        restarted.node.is_leader()
    });
    assert!(restarted.node.status().snapshot_index >= 12);
    propose(&restarted.node, "INSERT INTO t VALUES (12)");
    assert_eq!(count(&restarted.db, "t"), "12");
    restarted.node.shutdown();
    transport.unregister(1);

    // Corrupt the snapshot payload: startup must fail closed
    // (committed state exists only in that snapshot + suffix).
    let snapshots_dir = restarted.raft_dir.join("snapshots");
    let snapshot_file = std::fs::read_dir(&snapshots_dir)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .max()
        .expect("snapshot file exists");
    let mut bytes = std::fs::read(&snapshot_file).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    std::fs::write(&snapshot_file, &bytes).unwrap();

    let db = vazi_sql::VaziDb::open(&restarted.db_dir).unwrap();
    let applier = SqlApplier::new(db).unwrap();
    let mut cfg = ClusterConfig::new(1, vec![1], restarted.raft_dir.clone());
    cfg.snapshot_threshold = 0;
    let result = Node::start(cfg, transport.for_node(1), Box::new(applier));
    assert!(
        result.is_err(),
        "corrupt snapshot must be rejected at startup"
    );
}

#[test]
fn wrong_key_plaintext_tamper_and_replay_rejected() {
    let base = base_dir("auth");
    let transport = InProcessTransport::new();
    let peers = [1, 2, 3];
    let good = AuthKey::from_key_bytes([7u8; 32]);
    let wrong = AuthKey::from_key_bytes([9u8; 32]);
    let n1 = start_node_with(&transport, &base, 1, &peers, |cfg| {
        cfg.auth_key = Some(good.clone());
    });
    let n2 = start_node_with(&transport, &base, 2, &peers, |cfg| {
        cfg.auth_key = Some(good.clone());
    });
    // Node 3 has the wrong secret: it cannot vote, cannot receive
    // AppendEntries, and cannot become leader.
    let n3 = start_node_with(&transport, &base, 3, &peers, |cfg| {
        cfg.auth_key = Some(wrong.clone());
    });
    let good_nodes = [&n1, &n2];
    let leader = wait_leader(&good_nodes);
    propose(
        &good_nodes[leader].node,
        "CREATE TABLE t (id BIGINT PRIMARY KEY)",
    );
    propose(&good_nodes[leader].node, "INSERT INTO t VALUES (1)");
    for node in &good_nodes {
        wait_for("keyed replication", Duration::from_secs(10), || {
            node.node.status().last_applied >= 3
        });
    }
    std::thread::sleep(Duration::from_millis(700));
    assert!(!n3.node.is_leader(), "wrong-key node became leader");
    assert_eq!(
        n3.node.status().last_applied,
        0,
        "wrong-key node applied replicated entries"
    );
    // The wrong-key node cannot get a write committed either.
    let result = n3
        .node
        .propose(b"INSERT INTO t VALUES (999)", Duration::from_secs(2));
    assert!(result.is_err(), "wrong-key propose succeeded: {result:?}");
    assert_eq!(count(&good_nodes[leader].db, "t"), "1");

    // Direct envelope attacks against the leader.
    let leader_node = &good_nodes[leader].node;
    let write = Rpc::ClientWrite {
        command: b"INSERT INTO t VALUES (2)".to_vec(),
        forwarded: false,
    };
    // Plaintext when a secret is configured.
    let plain = Envelope::request(None, 0, 4242, 1, &write).unwrap();
    assert!(
        leader_node.handle_envelope(plain).is_err(),
        "plaintext write accepted by keyed node"
    );
    // Wrong key.
    let wrong_env = Envelope::request(Some(&wrong), 0, 4242, 2, &write).unwrap();
    assert!(
        leader_node.handle_envelope(wrong_env).is_err(),
        "wrong-key write accepted"
    );
    // Correct key works exactly once; replaying the identical
    // envelope is rejected and does not re-apply.
    let good_env = Envelope::request(Some(&good), 0, 4242, 3, &write).unwrap();
    let response = leader_node.handle_envelope(good_env.clone()).unwrap();
    let decoded = response.open_response(Some(&good), &good_env).unwrap();
    assert!(matches!(decoded, RpcResponse::Client { result: Ok(_), .. }));
    assert!(
        leader_node.handle_envelope(good_env.clone()).is_err(),
        "replayed envelope accepted"
    );
    // Tampered body.
    let mut tampered = Envelope::request(
        Some(&good),
        0,
        4242,
        4,
        &Rpc::ClientWrite {
            command: b"INSERT INTO t VALUES (3)".to_vec(),
            forwarded: false,
        },
    )
    .unwrap();
    tampered.body[0] ^= 1;
    assert!(
        leader_node.handle_envelope(tampered).is_err(),
        "tampered envelope accepted"
    );
    // Forged peer RPC: AppendEntries claiming to be the other
    // member but sealed with the wrong key.
    let forged = Envelope::request(
        Some(&wrong),
        good_nodes[1 - leader].node.id(),
        777,
        1,
        &Rpc::AppendEntries {
            term: 999,
            leader_id: good_nodes[1 - leader].node.id(),
            prev_log_index: 0,
            prev_log_term: 0,
            leader_commit: 0,
            entries: vec![],
        },
    )
    .unwrap();
    assert!(
        leader_node.handle_envelope(forged).is_err(),
        "forged AppendEntries accepted"
    );
    assert_eq!(count(&good_nodes[leader].db, "t"), "2");

    n1.node.shutdown();
    n2.node.shutdown();
    n3.node.shutdown();
}

#[test]
fn membership_add_remove_readd_and_failover() {
    let base = base_dir("membership");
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
    for i in 1..=5 {
        propose(&nodes[leader].node, &format!("INSERT INTO t VALUES ({i})"));
    }

    // Node 4 joins as a learner: bootstrap peers exclude itself.
    let n4 = start_node(&transport, &base, 4, &peers);
    std::thread::sleep(Duration::from_millis(500));
    assert!(!n4.node.is_leader(), "learner campaigned");
    assert_eq!(n4.node.status().peers, vec![1, 2, 3]);

    // Add it as a voting member (learner catch-up + config entry).
    nodes[leader]
        .node
        .add_member(4, None, Duration::from_secs(15))
        .unwrap();
    for node in [&n1, &n2, &n3, &n4] {
        wait_for("membership visible", Duration::from_secs(10), || {
            node.node.status().peers == vec![1, 2, 3, 4]
        });
    }
    wait_for("node4 caught up", Duration::from_secs(10), || {
        n4.node.status().last_applied >= nodes[leader].node.status().commit_index
    });
    assert_eq!(count(&n4.db, "t"), "5");
    // Write through the new member (forwarded to leader).
    propose(&n4.node, "INSERT INTO t VALUES (6)");

    // Remove node 4 again; it learns the config and stays quiet.
    let leader = wait_leader(&nodes);
    nodes[leader]
        .node
        .remove_member(4, Duration::from_secs(15))
        .unwrap();
    wait_for("removal visible on node4", Duration::from_secs(10), || {
        n4.node.status().peers == vec![1, 2, 3]
    });
    propose(&nodes[leader].node, "INSERT INTO t VALUES (7)");
    std::thread::sleep(Duration::from_millis(600));
    assert!(!n4.node.is_leader(), "removed node campaigned");

    // Re-add node 4, then kill the leader: the 3 survivors are a
    // majority of 4 and must elect and keep committing.
    nodes[leader]
        .node
        .add_member(4, None, Duration::from_secs(15))
        .unwrap();
    wait_for("re-add visible", Duration::from_secs(10), || {
        n4.node.status().peers == vec![1, 2, 3, 4]
    });
    let killed = wait_leader(&[&n1, &n2, &n3, &n4]);
    let all = [&n1, &n2, &n3, &n4];
    let killed_id = all[killed].node.id();
    all[killed].node.shutdown();
    transport.unregister(killed_id);
    let survivors: Vec<&TestNode> = all
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != killed)
        .map(|(_, n)| *n)
        .collect();
    let new_leader = wait_leader(&survivors);
    propose(&survivors[new_leader].node, "INSERT INTO t VALUES (8)");
    assert_eq!(count(&survivors[new_leader].db, "t"), "8");

    // Removing the dead member restores a 3-member config.
    survivors[new_leader]
        .node
        .remove_member(killed_id, Duration::from_secs(15))
        .unwrap();
    for node in &survivors {
        wait_for("final membership", Duration::from_secs(10), || {
            node.node.status().peers.len() == 3 && !node.node.status().peers.contains(&killed_id)
        });
        node.node.shutdown();
    }
}

#[test]
fn batch_entries_apply_atomically() {
    let base = base_dir("batch");
    let transport = InProcessTransport::new();
    let peers = [1, 2, 3];
    let n1 = start_node(&transport, &base, 1, &peers);
    let n2 = start_node(&transport, &base, 2, &peers);
    let n3 = start_node(&transport, &base, 3, &peers);
    let nodes = [&n1, &n2, &n3];
    let leader = wait_leader(&nodes);
    propose(
        &nodes[leader].node,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)",
    );

    // Successful batch: both statements land as one entry.
    nodes[leader]
        .node
        .propose_batch(
            &[
                b"INSERT INTO t VALUES (1, 'a')".to_vec(),
                b"INSERT INTO t VALUES (2, 'b')".to_vec(),
            ],
            Duration::from_secs(10),
        )
        .unwrap();

    // Failing batch: second statement violates the PK, so the
    // first must roll back too — on every node.
    let err = nodes[leader]
        .node
        .propose_batch(
            &[
                b"INSERT INTO t VALUES (3, 'c')".to_vec(),
                b"INSERT INTO t VALUES (1, 'dup')".to_vec(),
            ],
            Duration::from_secs(10),
        )
        .unwrap_err();
    assert!(matches!(err, ProposeError::Apply(_)), "got {err:?}");

    // Batch containing volatile SQL: rejected whole.
    let err = nodes[leader]
        .node
        .propose_batch(
            &[
                b"INSERT INTO t VALUES (4, 'd')".to_vec(),
                b"CREATE TABLE bad (id BIGINT, at TIMESTAMP DEFAULT now())".to_vec(),
            ],
            Duration::from_secs(10),
        )
        .unwrap_err();
    assert!(matches!(err, ProposeError::Apply(_)), "got {err:?}");

    let commit = nodes[leader].node.status().commit_index;
    for node in &nodes {
        wait_for("batch replication", Duration::from_secs(10), || {
            node.node.status().last_applied >= commit
        });
        assert_eq!(count(&node.db, "t"), "2", "partial batch applied");
        let rows = query(&node.db, "SELECT id FROM t ORDER BY id");
        assert_eq!(rows, vec![vec!["1".to_string()], vec!["2".to_string()]]);
    }

    // Cluster still healthy after failed batches.
    propose(&nodes[leader].node, "INSERT INTO t VALUES (5, 'e')");
    assert_eq!(count(&nodes[leader].db, "t"), "3");

    for node in &nodes {
        node.node.shutdown();
    }
}
