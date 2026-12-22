//! WP-9 wiring proof: streamed InstallSnapshot (WP-4) over a real
//! 3-node cluster (in-process transport, loopback-equivalent local
//! proof only). A wiped follower catches up through the chunked
//! `VAZISSTR` transfer when both sides negotiated
//! `feature::STREAMED_SNAPSHOT` in Hello, and through the legacy
//! single-frame InstallSnapshot when the follower does not
//! advertise the feature (rolling-upgrade fallback).

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The two scenarios each run a 3-node cluster moving multi-megabyte
/// snapshots with fsyncs. Run them one at a time: in parallel they
/// starve each other's heartbeat rounds on a loaded host (the full
/// workspace suite already supplies plenty of parallel load), and a
/// follower whose AppendEntries round is delayed past its election
/// timeout campaigns and deposes a healthy leader mid-propose.
static SCENARIO_LOCK: Mutex<()> = Mutex::new(());
use vazi_consensus::sql::SqlApplier;
use vazi_consensus::wire::feature;
use vazi_consensus::{ClusterConfig, InProcessTransport, Node};

struct TestNode {
    node: Node,
    raft_dir: PathBuf,
    db_dir: PathBuf,
}

fn base_dir(name: &str) -> PathBuf {
    // Under target/, not the system temp dir: this test writes
    // multi-megabyte snapshots on three nodes, which can exhaust a
    // small tmpfs /tmp when the workspace suite runs in parallel.
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "vazi-consensus-stream-wired-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn start_node(
    transport: &Arc<InProcessTransport>,
    base: &Path,
    id: u64,
    peers: &[u64],
    advertised_features: u64,
) -> TestNode {
    let raft_dir = base.join(format!("node{id}-raft"));
    let db_dir = base.join(format!("node{id}-db"));
    let db = vazi_sql::VaziDb::open(&db_dir).unwrap();
    let applier = SqlApplier::new(db).unwrap();
    let mut cfg = ClusterConfig::new(id, peers.to_vec(), raft_dir.clone());
    // Election timeouts well above the product defaults (1.5-3 s):
    // this scenario's rounds carry 100 KiB entries and multi-MiB
    // snapshots with fsyncs, and under full-suite parallel load a
    // single round can stall for seconds. 4-8 s against 200 ms
    // heartbeats keeps a healthy leader stable without slowing the
    // happy path (the first election uses a short initial deadline,
    // and no failover is exercised here).
    cfg.election_timeout_min_ms = 4000;
    cfg.election_timeout_max_ms = 8000;
    cfg.heartbeat_ms = 200;
    // One snapshot near the tip instead of one every 10 entries:
    // repeated multi-megabyte snapshot serialisation + fsync on all
    // three nodes was most of this test's load (and starved the
    // heartbeat rounds above). The snapshot at >=55 applied entries
    // still carries ~5 MiB, spanning several 4 MiB stream chunks.
    cfg.snapshot_threshold = 55;
    cfg.snapshot_retention = 2;
    cfg.advertised_features = advertised_features;
    let node = Node::start(cfg, transport.for_node(id), Box::new(applier)).unwrap();
    transport.register(&node);
    TestNode {
        node,
        raft_dir,
        db_dir,
    }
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

fn propose(node: &Node, sql: &str) {
    node.propose(sql.as_bytes(), Duration::from_secs(30))
        .unwrap_or_else(|e| panic!("propose failed: {e}"));
}

fn query(db_dir: &Path, sql: &str) -> Vec<Vec<String>> {
    let db = vazi_sql::VaziDb::open(db_dir).unwrap();
    let mut session = db.session();
    let result = session.execute(sql, &[]).unwrap();
    result
        .rows
        .iter()
        .map(|row| row.iter().map(vazi_sql::format_value).collect())
        .collect()
}

/// Shared scenario: kill+wipe a follower after the leader has
/// compacted past it; the follower must catch up via snapshot
/// (streamed or legacy depending on `follower_features`) with the
/// full multi-megabyte payload intact.
fn wiped_follower_catches_up(name: &str, follower_features: u64, expect_streamed: bool) {
    let _scenario = SCENARIO_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let base = base_dir(name);
    let transport = InProcessTransport::new();
    let peers = [1, 2, 3];
    let all = feature::PRE_VOTE | feature::STREAMED_SNAPSHOT;
    let n1 = start_node(&transport, &base, 1, &peers, all);
    let n2 = start_node(&transport, &base, 2, &peers, all);
    let n3 = start_node(&transport, &base, 3, &peers, all);
    let nodes = [&n1, &n2, &n3];
    let mut leader = None;
    wait_for("a leader", Duration::from_secs(20), || {
        leader = nodes.iter().position(|n| n.node.is_leader());
        leader.is_some()
    });
    let leader = leader.unwrap();
    propose(
        &nodes[leader].node,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)",
    );
    // ~6 MiB of payload so the snapshot envelope spans several
    // 4 MiB stream chunks.
    let blob = "x".repeat(100_000);
    for i in 1..=60 {
        propose(
            &nodes[leader].node,
            &format!("INSERT INTO t VALUES ({i}, '{blob}')"),
        );
    }
    for node in &nodes {
        wait_for("initial replication", Duration::from_secs(30), || {
            node.node.status().last_applied >= 62
        });
    }
    wait_for("leader auto-snapshot", Duration::from_secs(30), || {
        nodes[leader].node.status().snapshot_index >= 50
    });

    // Kill and wipe a follower: only a snapshot can bring it back.
    let lagging = (leader + 1) % 3;
    let lagging_id = nodes[lagging].node.id();
    nodes[lagging].node.shutdown();
    transport.unregister(lagging_id);
    let _ = std::fs::remove_dir_all(&nodes[lagging].raft_dir);
    let _ = std::fs::remove_dir_all(&nodes[lagging].db_dir);
    // A few more writes so the snapshot boundary is not the tip.
    for i in 61..=65 {
        propose(
            &nodes[leader].node,
            &format!("INSERT INTO t VALUES ({i}, 'tail-{i}')"),
        );
    }

    let rejoined = start_node(&transport, &base, lagging_id, &peers, follower_features);
    wait_for("snapshot catch-up", Duration::from_secs(60), || {
        let status = rejoined.node.status();
        status.snapshot_index > 0 && status.last_applied >= nodes[leader].node.status().commit_index
    });
    // Negotiation state matches the scenario: streamed only when
    // the follower advertised it.
    wait_for("hello negotiation", Duration::from_secs(20), || {
        nodes[leader]
            .node
            .feature_active_with(lagging_id, feature::STREAMED_SNAPSHOT)
            == expect_streamed
            && rejoined.node.negotiated_features(nodes[leader].node.id()) != 0
    });
    assert_eq!(
        query(&rejoined.db_dir, "SELECT count(*) FROM t")[0][0],
        "65"
    );
    let rows = query(&rejoined.db_dir, "SELECT v FROM t WHERE id = 65");
    assert_eq!(rows[0][0], "tail-65");
    let rows = query(&rejoined.db_dir, "SELECT v FROM t WHERE id = 60");
    assert_eq!(rows[0][0].len(), 100_000, "blob payload truncated");

    for (i, node) in nodes.iter().enumerate() {
        if i != lagging {
            node.node.shutdown();
        }
    }
    rejoined.node.shutdown();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn wiped_follower_catches_up_via_streamed_snapshot() {
    wiped_follower_catches_up(
        "streamed",
        feature::PRE_VOTE | feature::STREAMED_SNAPSHOT,
        true,
    );
}

#[test]
fn follower_without_streamed_feature_gets_legacy_snapshot() {
    // Pre-WP-4 binary behaviour: advertises pre-vote only. The
    // leader must not send it streamed frames; legacy
    // single-frame InstallSnapshot still catches it up.
    wiped_follower_catches_up("legacy", feature::PRE_VOTE, false);
}
