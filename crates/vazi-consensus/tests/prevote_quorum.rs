//! WP-3 operational Raft, in-process (loopback-equivalent):
//! pre-vote (partitioned node never raises its term, rejoining
//! does not disrupt a healthy leader), CheckQuorum (isolated
//! leader steps down), Hello/capability negotiation with a
//! wire-level simulated legacy (protocol-1) peer — rolling
//! upgrade in the old mode, clear refusal when `protocol_min`
//! is raised, CFG2 gate — and group-commit coalescing with
//! unchanged ack semantics (majority fsync + apply).
//!
//! The legacy peer is simulated at the wire level: a transport
//! wrapper rejects Hello/PreVote tags to/from it exactly as an
//! older binary's decoder does ("unknown rpc tag"), and the node
//! itself is pinned to old election behaviour
//! (`advertised_features = 0`). Everything else — elections,
//! replication, commits — is the real code path.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use vazi_consensus::transport::Transport;
use vazi_consensus::wire::{decode_rpc, Envelope};
use vazi_consensus::{
    feature, Applier, ClusterConfig, InProcessTransport, Node, PeerProtocol, ProposeError, Role,
    Rpc, RpcResponse,
};

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MemApplier {
    applied: Arc<Mutex<Vec<String>>>,
}

impl Applier for MemApplier {
    fn apply(&mut self, _index: u64, command: &[u8]) -> Result<Vec<u8>, String> {
        self.applied
            .lock()
            .unwrap()
            .push(String::from_utf8_lossy(command).into_owned());
        Ok(b"ok".to_vec())
    }
    fn read(&mut self, _command: &[u8]) -> Result<Vec<u8>, String> {
        Ok(self.applied.lock().unwrap().len().to_string().into_bytes())
    }
}

struct TestNode {
    node: Node,
    applied: Arc<Mutex<Vec<String>>>,
}

impl TestNode {
    fn applied_count(&self, command: &str) -> usize {
        self.applied
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.as_str() == command)
            .count()
    }
    fn applied_len(&self) -> usize {
        self.applied.lock().unwrap().len()
    }
}

/// Transport wrapper simulating an older binary for `legacy_id`:
/// Hello/PreVote envelopes to or from it are rejected as unknown
/// tags, exactly as the old decoder rejects them. All other
/// traffic passes through untouched.
struct LegacyGateTransport {
    inner: Arc<InProcessTransport>,
    sender: u64,
    legacy_id: u64,
}

impl Transport for LegacyGateTransport {
    fn send(&self, to: u64, request: Envelope) -> Result<Envelope, String> {
        if self.sender == self.legacy_id || to == self.legacy_id {
            // Tests run plaintext, so the body decodes directly.
            if let Ok(rpc) = decode_rpc(&request.body) {
                let tag = match rpc {
                    Rpc::Hello { .. } => Some(16),
                    Rpc::PreVote { .. } => Some(17),
                    _ => None,
                };
                if let Some(tag) = tag {
                    return Err(format!("unknown rpc tag {tag}"));
                }
            }
        }
        self.inner.send(to, request)
    }
    fn add_peer(&self, id: u64, addr: Option<&str>) {
        self.inner.add_peer(id, addr);
    }
}

fn base_dir(name: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("vazi-consensus-wp3-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn start_node(
    transport: &Arc<InProcessTransport>,
    base: &Path,
    id: u64,
    peers: &[u64],
    configure: impl FnOnce(&mut ClusterConfig),
) -> TestNode {
    let mut cfg = ClusterConfig::new(id, peers.to_vec(), base.join(format!("node{id}-raft")));
    cfg.election_timeout_min_ms = 900;
    cfg.election_timeout_max_ms = 1800;
    cfg.heartbeat_ms = 150;
    cfg.snapshot_threshold = 0; // MemApplier has no snapshots
    configure(&mut cfg);
    let applied = Arc::new(Mutex::new(Vec::new()));
    let applier = MemApplier {
        applied: applied.clone(),
    };
    let node = Node::start(cfg, transport.for_node(id), Box::new(applier)).unwrap();
    transport.register(&node);
    TestNode { node, applied }
}

fn start_legacy_node(
    transport: &Arc<InProcessTransport>,
    base: &Path,
    id: u64,
    peers: &[u64],
) -> TestNode {
    // Old binary: no advertised features (old election behaviour)
    // and a wire that rejects Hello/PreVote tags.
    let mut cfg = ClusterConfig::new(id, peers.to_vec(), base.join(format!("node{id}-raft")));
    cfg.election_timeout_min_ms = 900;
    cfg.election_timeout_max_ms = 1800;
    cfg.heartbeat_ms = 150;
    cfg.snapshot_threshold = 0;
    cfg.advertised_features = 0;
    let applied = Arc::new(Mutex::new(Vec::new()));
    let applier = MemApplier {
        applied: applied.clone(),
    };
    let gate = Arc::new(LegacyGateTransport {
        inner: transport.for_node(id),
        sender: id,
        legacy_id: id,
    });
    let node = Node::start(cfg, gate, Box::new(applier)).unwrap();
    transport.register(&node);
    TestNode { node, applied }
}

/// Wrap a new node's transport so its Hello/PreVote traffic with
/// the legacy peer hits the simulated old decoder.
fn start_node_gated(
    transport: &Arc<InProcessTransport>,
    base: &Path,
    id: u64,
    peers: &[u64],
    legacy_id: u64,
    configure: impl FnOnce(&mut ClusterConfig),
) -> TestNode {
    let mut cfg = ClusterConfig::new(id, peers.to_vec(), base.join(format!("node{id}-raft")));
    cfg.election_timeout_min_ms = 900;
    cfg.election_timeout_max_ms = 1800;
    cfg.heartbeat_ms = 150;
    cfg.snapshot_threshold = 0;
    configure(&mut cfg);
    let applied = Arc::new(Mutex::new(Vec::new()));
    let applier = MemApplier {
        applied: applied.clone(),
    };
    let gate = Arc::new(LegacyGateTransport {
        inner: transport.for_node(id),
        sender: id,
        legacy_id,
    });
    let node = Node::start(cfg, gate, Box::new(applier)).unwrap();
    transport.register(&node);
    TestNode { node, applied }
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
    // Success-only waits get generous deadlines: under full-package
    // parallel load a healthy cluster can take far longer than the
    // unloaded ~1 s to elect/negotiate/commit, and a tight deadline
    // flakes without indicating any product failure. Widening only
    // delays failure detection; no assertion changes.
    wait_for("a leader", Duration::from_secs(30), || {
        found = leader_of(nodes);
        found.is_some()
    });
    found.unwrap()
}

fn propose(node: &Node, command: &str) {
    node.propose(command.as_bytes(), Duration::from_secs(30))
        .unwrap_or_else(|e| panic!("propose {command:?} failed: {e}"));
}

/// Wait until every node has negotiated pre-vote with every peer,
/// so partition behaviour is the fully-upgraded guarantee, not a
/// negotiation race.
fn wait_negotiated(nodes: &[&TestNode]) {
    wait_for("hello negotiation", Duration::from_secs(60), || {
        nodes.iter().all(|n| {
            nodes
                .iter()
                .filter(|p| p.node.id() != n.node.id())
                .all(|p| n.node.feature_active_with(p.node.id(), feature::PRE_VOTE))
        })
    });
}

// ---------------------------------------------------------------------------
// Pre-vote
// ---------------------------------------------------------------------------

#[test]
fn prevote_partitioned_follower_never_raises_term_and_rejoin_does_not_disrupt() {
    let base = base_dir("prevote-partition");
    let transport = InProcessTransport::new();
    let peers = [1, 2, 3];
    let n1 = start_node(&transport, &base, 1, &peers, |_| {});
    let n2 = start_node(&transport, &base, 2, &peers, |_| {});
    let n3 = start_node(&transport, &base, 3, &peers, |_| {});
    let nodes = [&n1, &n2, &n3];
    let leader = wait_leader(&nodes);
    wait_negotiated(&nodes);
    propose(&nodes[leader].node, "write-1");
    for n in &nodes {
        wait_for("write-1 applied", Duration::from_secs(60), || {
            n.applied_count("write-1") == 1
        });
    }
    let leader_id = nodes[leader].node.id();
    let term_before = nodes[leader].node.status().term;

    // Isolate a follower for several election timeouts. Without
    // pre-vote it would campaign repeatedly, raising its term
    // each time, and depose the healthy leader on rejoin.
    let isolated = (leader + 1) % 3;
    let isolated_id = nodes[isolated].node.id();
    let isolated_term_before = nodes[isolated].node.status().term;
    transport.isolate(isolated_id);
    std::thread::sleep(Duration::from_millis(4500));

    assert_eq!(
        nodes[isolated].node.status().term,
        isolated_term_before,
        "partitioned follower raised its term (pre-vote not gating elections)"
    );
    assert_eq!(nodes[isolated].node.status().role, Role::Follower);
    // Majority side undisturbed: same leader, same term.
    assert!(nodes[leader].node.is_leader());
    assert_eq!(nodes[leader].node.status().term, term_before);
    propose(&nodes[leader].node, "write-2");

    // Heal: the rejoining node must not depose the leader or
    // bump the term; it simply catches up.
    transport.heal_all();
    wait_for("isolated node catches up", Duration::from_secs(60), || {
        nodes[isolated].applied_count("write-2") == 1
    });
    std::thread::sleep(Duration::from_millis(1200));
    assert!(
        nodes[leader].node.is_leader(),
        "rejoining node disrupted the leader (leader was {leader_id})"
    );
    assert_eq!(nodes[leader].node.status().term, term_before);
    propose(&nodes[leader].node, "write-3");

    for n in &nodes {
        n.node.shutdown();
    }
}

#[test]
fn prevote_responder_denies_while_leader_alive_grants_after_and_never_mutates() {
    let base = base_dir("prevote-responder");
    let transport = InProcessTransport::new();
    let peers = [1, 2, 3];
    let n1 = start_node(&transport, &base, 1, &peers, |_| {});
    let n2 = start_node(&transport, &base, 2, &peers, |_| {});
    let n3 = start_node(&transport, &base, 3, &peers, |_| {});
    let nodes = [&n1, &n2, &n3];
    let leader = wait_leader(&nodes);
    wait_negotiated(&nodes);
    propose(&nodes[leader].node, "write-1");

    let follower = (leader + 1) % 3;
    let prober = (leader + 2) % 3;
    let follower_node = &nodes[follower].node;
    wait_for("follower applied", Duration::from_secs(60), || {
        nodes[follower].applied_count("write-1") == 1
    });
    let before = follower_node.status();

    // Probe with an up-to-date (in fact ahead) log and a would-be
    // term far in the future, while the leader is alive and
    // heartbeating: denied by the leader-lease check, and the
    // responder's state is untouched.
    let probe = |seq: u64| {
        let rpc = Rpc::PreVote {
            term: before.term + 5,
            candidate_id: nodes[prober].node.id(),
            last_log_index: before.last_log_index,
            last_log_term: 999,
        };
        let env = Envelope::request(None, nodes[prober].node.id(), 777, seq, &rpc).unwrap();
        let response = follower_node.handle_envelope(env.clone()).unwrap();
        match response.open_response(None, &env).unwrap() {
            RpcResponse::PreVote { term, granted } => (term, granted),
            other => panic!("expected PreVote response, got {other:?}"),
        }
    };
    let (resp_term, granted) = probe(1);
    assert!(!granted, "pre-vote granted while leader alive");
    assert_eq!(resp_term, before.term);
    let after = follower_node.status();
    assert_eq!(after.term, before.term, "pre-vote mutated responder term");
    assert_eq!(after.role, Role::Follower);
    assert_eq!(after.leader_id, before.leader_id);

    // Kill the leader and isolate the follower so it cannot win
    // an election itself; once leader contact is stale, the same
    // probe is granted — still without mutating responder state
    // (its own failed pre-vote campaigns also kept its term).
    nodes[leader].node.shutdown();
    transport.unregister(nodes[leader].node.id());
    transport.isolate(follower_node.id());
    std::thread::sleep(Duration::from_millis(1600));
    let stale = follower_node.status();
    assert_eq!(
        stale.term, before.term,
        "isolated follower raised its term campaigning without a quorum"
    );
    let (resp_term, granted) = probe(2);
    assert!(granted, "pre-vote denied after leader contact went stale");
    assert_eq!(resp_term, before.term);
    assert_eq!(follower_node.status().term, before.term);

    transport.heal_all();
    nodes[follower].node.shutdown();
    nodes[prober].node.shutdown();
}

// ---------------------------------------------------------------------------
// CheckQuorum
// ---------------------------------------------------------------------------

#[test]
fn check_quorum_isolated_leader_steps_down_and_majority_continues() {
    let base = base_dir("check-quorum");
    let transport = InProcessTransport::new();
    let peers = [1, 2, 3];
    let n1 = start_node(&transport, &base, 1, &peers, |_| {});
    let n2 = start_node(&transport, &base, 2, &peers, |_| {});
    let n3 = start_node(&transport, &base, 3, &peers, |_| {});
    let nodes = [&n1, &n2, &n3];
    let leader = wait_leader(&nodes);
    wait_negotiated(&nodes);
    propose(&nodes[leader].node, "write-1");

    // Isolate the leader: within roughly one election timeout it
    // must step down on its own (CheckQuorum), not sit as a
    // zombie leader until client writes time out.
    let leader_id = nodes[leader].node.id();
    let isolated_at = Instant::now();
    transport.isolate(leader_id);
    wait_for(
        "isolated leader steps down",
        Duration::from_secs(10),
        || !nodes[leader].node.is_leader(),
    );
    let step_down_after = isolated_at.elapsed();
    assert!(
        step_down_after < Duration::from_secs(5),
        "leader took {step_down_after:?} to step down after losing quorum"
    );
    assert_eq!(nodes[leader].node.status().role, Role::Follower);
    assert_eq!(nodes[leader].node.status().leader_id, None);

    // Writes to the isolated ex-leader fail fast and never commit.
    let commit_before = nodes[leader].node.status().commit_index;
    let result = nodes[leader]
        .node
        .propose(b"minority-write", Duration::from_millis(1500));
    assert!(
        matches!(
            result,
            Err(ProposeError::NotLeader { .. })
                | Err(ProposeError::Timeout)
                | Err(ProposeError::LeadershipLost)
        ),
        "isolated ex-leader accepted a write: {result:?}"
    );
    assert_eq!(nodes[leader].node.status().commit_index, commit_before);
    assert_eq!(nodes[leader].applied_count("minority-write"), 0);

    // Majority side elects a new leader and keeps committing.
    let majority: Vec<&TestNode> = nodes
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != leader)
        .map(|(_, n)| *n)
        .collect();
    let new_leader = wait_leader(&majority);
    propose(&majority[new_leader].node, "write-2");

    // Heal: ex-leader rejoins as follower and converges; the
    // minority write never appears anywhere.
    transport.heal_all();
    wait_for("ex-leader converges", Duration::from_secs(60), || {
        nodes[leader].applied_count("write-2") == 1
            && nodes[leader].node.status().role == Role::Follower
    });
    for n in &nodes {
        assert_eq!(n.applied_count("minority-write"), 0);
        n.node.shutdown();
    }
}

// ---------------------------------------------------------------------------
// Hello / rolling upgrade
// ---------------------------------------------------------------------------

#[test]
fn hello_legacy_peer_runs_old_mode_and_mixed_cluster_still_elects() {
    let base = base_dir("hello-legacy");
    let transport = InProcessTransport::new();
    let peers = [1, 2, 3];
    // Node 3 is the simulated older binary.
    let n1 = start_node_gated(&transport, &base, 1, &peers, 3, |_| {});
    let n2 = start_node_gated(&transport, &base, 2, &peers, 3, |_| {});
    let n3 = start_legacy_node(&transport, &base, 3, &peers);
    let nodes = [&n1, &n2, &n3];

    let leader = wait_leader(&nodes);
    // New nodes classify the legacy peer and negotiate pre-vote
    // with each other; no new-feature RPC is ever sent to node 3
    // (the gate would reject it and election/replication below
    // would fail).
    wait_for("legacy peer classified", Duration::from_secs(60), || {
        n1.node.peer_protocol(3) == PeerProtocol::Legacy
            && n2.node.peer_protocol(3) == PeerProtocol::Legacy
            && n1.node.feature_active_with(2, feature::PRE_VOTE)
            && n2.node.feature_active_with(1, feature::PRE_VOTE)
    });
    assert!(!n1.node.feature_active_with(3, feature::PRE_VOTE));
    assert_eq!(n1.node.negotiated_features(3), 0);
    // CFG2 gate stays closed with a legacy member.
    assert!(!n1.node.cfg2_gate_open());
    assert!(!n2.node.cfg2_gate_open());

    // Old-mode operation: writes replicate to the legacy node.
    propose(&nodes[leader].node, "write-1");
    for n in &nodes {
        wait_for(
            "write-1 applied everywhere",
            Duration::from_secs(60),
            || n.applied_count("write-1") == 1,
        );
    }

    // Kill the leader: the mixed cluster must still elect (new
    // nodes pre-vote among themselves and/or fall back to a real
    // election that includes legacy votes) and keep committing.
    let killed = leader;
    nodes[killed].node.shutdown();
    transport.unregister(nodes[killed].node.id());
    let survivors: Vec<&TestNode> = nodes
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != killed)
        .map(|(_, n)| *n)
        .collect();
    let new_leader = wait_leader(&survivors);
    propose(&survivors[new_leader].node, "write-2");
    for n in &survivors {
        wait_for(
            "write-2 applied on survivors",
            Duration::from_secs(60),
            || n.applied_count("write-2") == 1,
        );
    }

    for n in &survivors {
        n.node.shutdown();
    }
}

#[test]
fn hello_incompatible_versions_refused_clearly() {
    let base = base_dir("hello-incompatible");
    let transport = InProcessTransport::new();
    let n1 = start_node(&transport, &base, 1, &[1], |_| {});
    wait_for("single node leader", Duration::from_secs(60), || {
        n1.node.is_leader()
    });
    let before = n1.node.status();

    // A future peer that dropped our protocol versions hellos
    // us: clear refusal (accepted=false), recorded incompatible,
    // node state untouched and still working.
    let rpc = Rpc::Hello {
        node_id: 9,
        protocol_min: 99,
        protocol_max: 100,
        features: u64::MAX,
    };
    let env = Envelope::request(None, 9, 4242, 1, &rpc).unwrap();
    let response = n1.node.handle_envelope(env.clone()).unwrap();
    match response.open_response(None, &env).unwrap() {
        RpcResponse::Hello { accepted, .. } => assert!(!accepted),
        other => panic!("expected Hello response, got {other:?}"),
    }
    assert_eq!(
        n1.node.peer_protocol(9),
        PeerProtocol::Incompatible {
            their_min: 99,
            their_max: 100
        }
    );
    assert_eq!(n1.node.negotiated_features(9), 0);
    assert!(n1.node.is_leader());
    assert_eq!(n1.node.status().term, before.term);
    propose(&n1.node, "still-works");
    n1.node.shutdown();
}

#[test]
fn protocol_min_raised_refuses_legacy_peer_without_corruption() {
    let base = base_dir("protocol-min-strict");
    let transport = InProcessTransport::new();
    let peers = [1, 2];
    // Node 1 requires negotiated protocol 2; node 2 is legacy.
    // The pair must refuse to operate together — no leader, no
    // commits — rather than silently running old mode or
    // corrupting state. (Default protocol_min=1 runs old mode;
    // see the rolling-upgrade test above.)
    let n1 = start_node_gated(&transport, &base, 1, &peers, 2, |cfg| {
        cfg.protocol_min = 2;
    });
    let n2 = start_legacy_node(&transport, &base, 2, &peers);
    wait_for("legacy peer classified", Duration::from_secs(60), || {
        n1.node.peer_protocol(2) == PeerProtocol::Legacy
    });
    std::thread::sleep(Duration::from_millis(3000));
    assert!(!n1.node.is_leader(), "strict node led a legacy peer");
    assert!(!n2.node.is_leader(), "legacy node led a strict peer");
    assert_eq!(n1.node.status().commit_index, 0);
    assert_eq!(n2.node.status().commit_index, 0);
    let result = n1
        .node
        .propose(b"must-not-commit", Duration::from_millis(1200));
    assert!(result.is_err(), "strict/legacy pair committed: {result:?}");
    assert_eq!(n1.applied_len(), 0);
    assert_eq!(n2.applied_len(), 0);
    n1.node.shutdown();
    n2.node.shutdown();
}

#[test]
fn cfg2_gate_opens_only_when_every_member_advertises_it() {
    // All members advertise CFG2 (simulating the future build
    // where CFG2 apply exists): gate opens after negotiation.
    let base = base_dir("cfg2-gate-open");
    let transport = InProcessTransport::new();
    let peers = [1, 2, 3];
    let advertise_cfg2 = |cfg: &mut ClusterConfig| {
        cfg.advertised_features = feature::PRE_VOTE | feature::IDENTITY_CFG2;
    };
    let n1 = start_node(&transport, &base, 1, &peers, advertise_cfg2);
    let n2 = start_node(&transport, &base, 2, &peers, advertise_cfg2);
    let n3 = start_node(&transport, &base, 3, &peers, advertise_cfg2);
    let nodes = [&n1, &n2, &n3];
    let _ = wait_leader(&nodes);
    wait_for("cfg2 gate opens", Duration::from_secs(60), || {
        nodes.iter().all(|n| n.node.cfg2_gate_open())
    });
    for n in &nodes {
        n.node.shutdown();
    }

    // One member does not advertise CFG2: gate stays closed on
    // every node, including the ones that do advertise it.
    let base = base_dir("cfg2-gate-closed");
    let transport = InProcessTransport::new();
    let n1 = start_node(&transport, &base, 1, &peers, advertise_cfg2);
    let n2 = start_node(&transport, &base, 2, &peers, advertise_cfg2);
    let n3 = start_node(&transport, &base, 3, &peers, |_| {});
    let nodes = [&n1, &n2, &n3];
    let leader = wait_leader(&nodes);
    wait_negotiated(&nodes);
    std::thread::sleep(Duration::from_millis(600));
    for n in &nodes {
        assert!(
            !n.node.cfg2_gate_open(),
            "cfg2 gate opened although a member never advertised CFG2"
        );
    }
    // Cluster otherwise healthy in old/new mixed-feature mode.
    propose(&nodes[leader].node, "write-1");
    for n in &nodes {
        n.node.shutdown();
    }
}

// ---------------------------------------------------------------------------
// Group-commit
// ---------------------------------------------------------------------------

#[test]
fn group_commit_coalesces_concurrent_appends_and_commits_each_once() {
    let base = base_dir("group-commit");
    let transport = InProcessTransport::new();
    let peers = [1, 2, 3];
    // A gathering window makes coalescing deterministic under a
    // concurrent burst; correctness must not depend on it. 100 ms
    // (not 40) so barrier-released writers staggered by full-package
    // parallel load still land in a handful of batches.
    //
    // Election timeouts are widened for this scenario only, to
    // 4-8 s against 150 ms heartbeats: under package load a
    // heartbeat/AppendEntries round can stall past the harness's
    // 900-1800 ms, a follower campaigns and deposes the healthy
    // leader mid-burst, and the concurrent proposes time out even
    // though nothing is wrong with group-commit. This scenario
    // exercises no failover, so the wider timeout costs nothing on
    // the happy path (the first election uses a short initial
    // deadline). The other scenarios in this file keep 900-1800 ms:
    // their sleeps/assertions are coupled to it (pre-vote lease,
    // CheckQuorum step-down bound).
    let window = |cfg: &mut ClusterConfig| {
        cfg.group_commit_window_ms = 100;
        cfg.election_timeout_min_ms = 4000;
        cfg.election_timeout_max_ms = 8000;
    };
    let n1 = start_node(&transport, &base, 1, &peers, window);
    let n2 = start_node(&transport, &base, 2, &peers, window);
    let n3 = start_node(&transport, &base, 3, &peers, window);
    let nodes = [&n1, &n2, &n3];
    let leader = wait_leader(&nodes);
    wait_negotiated(&nodes);
    propose(&nodes[leader].node, "seed");

    let (batches_before, entries_before) = nodes[leader].node.group_commit_stats();

    // 24 concurrent writers on the leader.
    let leader_node = nodes[leader].node.clone();
    let barrier = Arc::new(std::sync::Barrier::new(24));
    let handles: Vec<_> = (0..24)
        .map(|i| {
            let node = leader_node.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                node.propose(format!("burst-{i}").as_bytes(), Duration::from_secs(30))
            })
        })
        .collect();
    for handle in handles {
        handle
            .join()
            .unwrap()
            .expect("concurrent propose must commit");
    }

    let (batches_after, entries_after) = nodes[leader].node.group_commit_stats();
    let batches = batches_after - batches_before;
    let entries = entries_after - entries_before;
    assert_eq!(
        entries, 24,
        "every concurrent append went through group-commit"
    );
    assert!(
        (1..=6).contains(&batches),
        "24 concurrent appends coalesced into {batches} batches (expected a handful, not 24)"
    );

    // Each write applied exactly once on every node: coalescing
    // changed batching, not semantics.
    for n in &nodes {
        wait_for("burst applied everywhere", Duration::from_secs(120), || {
            n.applied_len() >= 25
        });
        for i in 0..24 {
            assert_eq!(
                n.applied_count(&format!("burst-{i}")),
                1,
                "burst-{i} applied != 1 time on node {}",
                n.node.id()
            );
        }
    }

    // Sequential writes still work (batch of one, no correctness
    // dependence on the window) and a follower-forwarded write
    // commits through the same path.
    let follower = (leader + 1) % 3;
    propose(&nodes[follower].node, "forwarded-1");
    propose(&nodes[leader].node, "sequential-1");
    for n in &nodes {
        wait_for("tail writes applied", Duration::from_secs(120), || {
            n.applied_count("forwarded-1") == 1 && n.applied_count("sequential-1") == 1
        });
        n.node.shutdown();
    }
}
