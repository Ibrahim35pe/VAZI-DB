//! Network sharding proof (phase 3, WP-6): routing, replication,
//! rebalance and epoch fencing over real TCP between independent
//! shard-node servers (threads, and separate OS processes via the
//! `vazi-shard-node` binary), a persistent coordinator shard map,
//! resumable rebalance after a coordinator crash, and clear errors
//! — never fabricated data — when owners are unreachable.
//!
//! Proof level: loopback, one host. Not multi-host/WAN.

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use vazi_cluster::{
    MemberAddr, NetworkCluster, NetworkClusterOptions, Node, Record, RemoteShardNode, ShardConfig,
    ShardMapStore, ShardNode, ShardNodeServer, ShardNodeServerOptions,
};

fn temp_dir(tag: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "vazi-netshard-{tag}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn config(rf: usize) -> ShardConfig {
    ShardConfig {
        num_shards: 64,
        replication_factor: rf,
        virtual_nodes: 128,
    }
}

fn options() -> NetworkClusterOptions {
    NetworkClusterOptions {
        secret: None,
        rpc_timeout: Duration::from_secs(2),
        resume_pending_on_bootstrap: true,
        allow_degraded_writes: false,
        tls: None,
    }
}

/// A shard node served from its own thread + TCP listener.
struct ThreadNode {
    id: String,
    dir: PathBuf,
    server: Option<ShardNodeServer>,
    addr: String,
}

impl ThreadNode {
    fn start(base: &std::path::Path, id: &str) -> ThreadNode {
        Self::start_with_secret(base, id, None)
    }

    fn start_with_secret(base: &std::path::Path, id: &str, secret: Option<String>) -> ThreadNode {
        let dir = base.join(id);
        let node = Node::open(id, &dir).unwrap();
        let server = ShardNodeServer::start(
            node,
            "127.0.0.1:0",
            ShardNodeServerOptions {
                secret,
                ..ShardNodeServerOptions::default()
            },
        )
        .unwrap();
        let addr = server.addr().to_string();
        ThreadNode {
            id: id.to_string(),
            dir,
            server: Some(server),
            addr,
        }
    }

    fn member(&self) -> MemberAddr {
        MemberAddr::new(self.id.clone(), self.addr.clone())
    }

    fn remote(&self) -> RemoteShardNode {
        RemoteShardNode::new(
            self.id.clone(),
            self.addr.clone(),
            None,
            Duration::from_secs(2),
        )
    }

    /// Simulate a crash: listener gone, data directory stays.
    fn crash(&mut self) {
        if let Some(server) = self.server.take() {
            server.shutdown();
        }
    }

    /// Restart on the same directory (new port; coordinator learns
    /// the new address via bootstrap refresh or a fresh member list).
    fn restart(&mut self) {
        let node = Node::open(self.id.clone(), &self.dir).unwrap();
        let server =
            ShardNodeServer::start(node, "127.0.0.1:0", ShardNodeServerOptions::default()).unwrap();
        self.addr = server.addr().to_string();
        self.server = Some(server);
    }
}

fn degraded_options() -> NetworkClusterOptions {
    NetworkClusterOptions {
        allow_degraded_writes: true,
        ..options()
    }
}

fn bootstrap_degraded(
    base: &std::path::Path,
    rf: usize,
    nodes: &[&ThreadNode],
) -> Arc<NetworkCluster> {
    NetworkCluster::bootstrap(
        config(rf),
        nodes.iter().map(|n| n.member()).collect(),
        &base.join("coordinator"),
        degraded_options(),
    )
    .unwrap()
}

fn bootstrap(base: &std::path::Path, rf: usize, nodes: &[&ThreadNode]) -> Arc<NetworkCluster> {
    NetworkCluster::bootstrap(
        config(rf),
        nodes.iter().map(|n| n.member()).collect(),
        &base.join("coordinator"),
        options(),
    )
    .unwrap()
}

#[test]
fn loopback_routing_writes_land_only_on_shard_owners() {
    let base = temp_dir("routing");
    let mut nodes: Vec<ThreadNode> = ["n1", "n2", "n3"]
        .iter()
        .map(|id| ThreadNode::start(&base, id))
        .collect();
    let cluster = bootstrap(&base, 2, &nodes.iter().collect::<Vec<_>>());
    assert_eq!(cluster.epoch(), 1);

    for i in 0..300 {
        let key = format!("user:{i}");
        let report = cluster
            .put_detailed(&key, format!("v{i}").as_bytes())
            .unwrap();
        assert_eq!(report.acked.len(), 2, "RF=2 must ack on both owners");
        assert!(report.unavailable.is_empty());
        let (shard, owners) = cluster.route(&key);
        assert_eq!(shard, report.shard);
        assert_eq!(owners.len(), 2);
    }
    for i in 0..300 {
        let key = format!("user:{i}");
        assert_eq!(
            cluster.get(&key).unwrap().unwrap(),
            format!("v{i}").as_bytes()
        );
    }
    assert_eq!(cluster.get("user:absent").unwrap(), None);

    // Physical placement: each node holds exactly the keys of the
    // shards it owns — checked directly against each node over RPC,
    // not through the coordinator.
    let map = cluster.shard_map();
    for node in &nodes {
        let remote = node.remote();
        let mut cursor = None;
        let mut held = 0usize;
        loop {
            let page = remote.scan_page(None, 64, cursor.as_deref(), 64).unwrap();
            for rec in &page.records {
                held += 1;
                let shard = cluster.shard_of(&rec.key);
                assert!(
                    map.assignment(shard).owners.contains(&node.id),
                    "node {} holds {} of shard {shard} it does not own",
                    node.id,
                    rec.key
                );
            }
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        assert!(held > 0, "node {} holds nothing", node.id);
    }
    assert!(cluster.verify().unwrap().is_empty());
    for node in &mut nodes {
        node.crash();
    }
}

#[test]
fn loopback_add_node_moves_shards_over_network_without_loss() {
    let base = temp_dir("add-node");
    let mut nodes: Vec<ThreadNode> = ["n1", "n2", "n3"]
        .iter()
        .map(|id| ThreadNode::start(&base, id))
        .collect();
    let cluster = bootstrap(&base, 2, &nodes.iter().collect::<Vec<_>>());
    for i in 0..400 {
        cluster
            .put(&format!("k:{i}"), format!("value-{i}").as_bytes())
            .unwrap();
    }
    let before = cluster.shard_map();

    // Fourth node joins; writes keep flowing during the copy via
    // the progress hook (dual-write window proof).
    let n4 = ThreadNode::start(&base, "n4");
    let cluster_in_hook = cluster.clone();
    let mut hook_writes = 0usize;
    let plan = cluster
        .add_node_with_hook(n4.member(), &mut |_shard, _done, _total| {
            cluster_in_hook
                .put(&format!("during:{hook_writes}"), b"written-mid-rebalance")
                .unwrap();
            hook_writes += 1;
        })
        .unwrap();
    assert!(plan.shards_moved() > 0, "adding a node must move shards");
    assert!(hook_writes > 0);
    assert_eq!(cluster.epoch(), before.epoch + 1);
    nodes.push(n4);

    for i in 0..400 {
        assert_eq!(
            cluster.get(&format!("k:{i}")).unwrap().unwrap(),
            format!("value-{i}").as_bytes(),
            "key k:{i} lost in network rebalance"
        );
    }
    for i in 0..hook_writes {
        assert_eq!(
            cluster.get(&format!("during:{i}")).unwrap().unwrap(),
            b"written-mid-rebalance"
        );
    }
    // The new node physically holds its shards now.
    assert!(nodes[3].remote().status().unwrap().record_count > 0);
    assert!(cluster.verify().unwrap().is_empty());

    // Remove a node again: shards move off it, data survives, and
    // the departing node is fenced at the new epoch.
    let epoch_before_remove = cluster.epoch();
    cluster.remove_node("n2").unwrap();
    assert_eq!(cluster.epoch(), epoch_before_remove + 1);
    for i in 0..400 {
        assert_eq!(
            cluster.get(&format!("k:{i}")).unwrap().unwrap(),
            format!("value-{i}").as_bytes()
        );
    }
    assert!(cluster.verify().unwrap().is_empty());
    let departed = nodes[1].remote();
    assert_eq!(departed.fenced_epoch().unwrap(), cluster.epoch());
    let stale = Record {
        key: "k:0".to_string(),
        value: b"stale-writer".to_vec(),
        version: u64::MAX - 1,
        epoch: epoch_before_remove,
        deleted: false,
    };
    let err = departed.put_record(&stale).unwrap_err();
    assert!(
        err.message.contains("stale epoch"),
        "departed node must fence stale writers: {err}"
    );
    for node in &mut nodes {
        node.crash();
    }
}

#[test]
fn loopback_stale_epoch_write_rejected_everywhere() {
    let base = temp_dir("fencing");
    let mut nodes: Vec<ThreadNode> = ["n1", "n2"]
        .iter()
        .map(|id| ThreadNode::start(&base, id))
        .collect();
    let cluster = bootstrap(&base, 2, &nodes.iter().collect::<Vec<_>>());
    cluster.put("acct:1", b"100").unwrap();
    // Advance the epoch so epoch 1 is stale.
    let n3 = ThreadNode::start(&base, "n3");
    cluster.add_node(n3.member()).unwrap();
    nodes.push(n3);
    assert_eq!(cluster.epoch(), 2);
    cluster.put("acct:1", b"200").unwrap();

    // Coordinator-level stale writer.
    let err = cluster.put_with_epoch("acct:1", b"999", 1).unwrap_err();
    assert!(err.message.contains("stale epoch"), "{err}");
    assert_eq!(cluster.get("acct:1").unwrap().unwrap(), b"200");

    // Direct-to-node stale writer (partitioned ex-primary holding
    // an old map) is rejected by every owner.
    let (_, owners) = cluster.route("acct:1");
    for owner in &owners {
        let node = nodes.iter().find(|n| &n.id == owner).unwrap();
        let err = node
            .remote()
            .put_record(&Record {
                key: "acct:1".to_string(),
                value: b"999".to_vec(),
                version: u64::MAX - 1,
                epoch: 1,
                deleted: false,
            })
            .unwrap_err();
        assert!(err.message.contains("stale epoch"), "{err}");
    }
    assert_eq!(cluster.get("acct:1").unwrap().unwrap(), b"200");
    for node in &mut nodes {
        node.crash();
    }
}

#[test]
fn loopback_node_down_degrades_then_errors_clearly_never_wrong_data() {
    let base = temp_dir("node-down");
    let mut nodes: Vec<ThreadNode> = ["n1", "n2", "n3"]
        .iter()
        .map(|id| ThreadNode::start(&base, id))
        .collect();
    // Degraded ack is an explicit opt-in (default is majority
    // quorum); this test exercises the opted-in mode.
    let cluster = bootstrap_degraded(&base, 2, &nodes.iter().collect::<Vec<_>>());
    for i in 0..200 {
        cluster.put(&format!("d:{i}"), b"data").unwrap();
    }

    // One owner down: writes still ack on the surviving replica,
    // reported as degraded; reads keep returning the real value.
    nodes[0].crash();
    let mut degraded = 0usize;
    for i in 0..200 {
        let report = cluster.put_detailed(&format!("d:{i}"), b"data2").unwrap();
        assert!(!report.acked.is_empty());
        if !report.unavailable.is_empty() {
            degraded += 1;
            assert_eq!(report.unavailable[0].0, "n1");
        }
        assert_eq!(cluster.get(&format!("d:{i}")).unwrap().unwrap(), b"data2");
    }
    assert!(degraded > 0, "some shards must have n1 as an owner");

    // Absence cannot be confirmed for a shard with a down owner:
    // clear error, not a fabricated None.
    let mut absence_checked = false;
    for i in 0..1000 {
        let key = format!("absent:{i}");
        let (_, owners) = cluster.route(&key);
        if owners.iter().any(|o| o == "n1") {
            let err = cluster.get(&key).unwrap_err();
            assert!(err.message.contains("cannot confirm absence"), "{err}");
            absence_checked = true;
            break;
        }
    }
    assert!(absence_checked);

    // Both owners of a shard down: write and read are clear
    // unavailable errors.
    nodes[1].crash();
    let mut both_down_checked = false;
    for i in 0..1000 {
        let key = format!("both:{i}");
        let (_, owners) = cluster.route(&key);
        if owners.iter().all(|o| o == "n1" || o == "n2") {
            let err = cluster.put(&key, b"x").unwrap_err();
            assert!(err.message.contains("unavailable"), "{err}");
            let err = cluster.get(&key).unwrap_err();
            assert!(err.message.contains("unavailable"), "{err}");
            both_down_checked = true;
            break;
        }
    }
    assert!(both_down_checked);

    // Nodes return (new ports — a fresh coordinator refreshes
    // addresses from the persisted map) and anti-entropy heals n1.
    nodes[0].restart();
    nodes[1].restart();
    let cluster = NetworkCluster::bootstrap(
        config(2),
        nodes.iter().map(|n| n.member()).collect(),
        &base.join("coordinator"),
        options(),
    )
    .unwrap();
    assert_eq!(cluster.epoch(), 1, "epoch must survive coordinator restart");
    cluster.recover_node("n1").unwrap();
    cluster.recover_node("n2").unwrap();
    for i in 0..200 {
        assert_eq!(cluster.get(&format!("d:{i}")).unwrap().unwrap(), b"data2");
    }
    assert!(cluster.verify().unwrap().is_empty());
    for node in &mut nodes {
        node.crash();
    }
}

#[test]
fn loopback_persistent_map_epoch_monotonic_across_coordinator_restart() {
    let base = temp_dir("persist-map");
    let mut nodes: Vec<ThreadNode> = ["n1", "n2"]
        .iter()
        .map(|id| ThreadNode::start(&base, id))
        .collect();
    let cluster = bootstrap(&base, 2, &nodes.iter().collect::<Vec<_>>());
    cluster.put("p:1", b"one").unwrap();
    let n3 = ThreadNode::start(&base, "n3");
    cluster.add_node(n3.member()).unwrap();
    nodes.push(n3);
    assert_eq!(cluster.epoch(), 2);
    drop(cluster);

    // Restarted coordinator: same epoch, same placement, data
    // readable, new writes versioned above pre-restart writes.
    let cluster = NetworkCluster::bootstrap(
        config(2),
        nodes.iter().map(|n| n.member()).collect(),
        &base.join("coordinator"),
        options(),
    )
    .unwrap();
    assert_eq!(cluster.epoch(), 2);
    assert_eq!(cluster.get("p:1").unwrap().unwrap(), b"one");
    cluster.put("p:1", b"two").unwrap();
    assert_eq!(cluster.get("p:1").unwrap().unwrap(), b"two");

    // The store itself fences epoch regression / same-epoch
    // reinterpretation.
    let store = ShardMapStore::new(&base.join("coordinator")).unwrap();
    let persisted = store.load().unwrap().unwrap();
    let mut regressed = persisted.clone();
    regressed.map.epoch = 1;
    assert!(store.save(&regressed).is_err());
    let mut reinterpreted = persisted.clone();
    reinterpreted.map.assignments[0].owners.reverse();
    if reinterpreted.map.assignments != persisted.map.assignments {
        assert!(store.save(&reinterpreted).is_err());
    }

    // Membership mismatch at restart is refused, not reinterpreted.
    let err = NetworkCluster::bootstrap(
        config(2),
        nodes[..2].iter().map(|n| n.member()).collect(),
        &base.join("coordinator"),
        options(),
    )
    .err()
    .expect("membership mismatch must be refused");
    assert!(
        err.message.contains("do not match persisted members"),
        "{err}"
    );
    for node in &mut nodes {
        node.crash();
    }
}

#[test]
fn loopback_coordinator_crash_mid_rebalance_resumes() {
    let base = temp_dir("resume");
    let mut nodes: Vec<ThreadNode> = ["n1", "n2", "n3"]
        .iter()
        .map(|id| ThreadNode::start(&base, id))
        .collect();
    let cluster = bootstrap(&base, 2, &nodes.iter().collect::<Vec<_>>());
    for i in 0..300 {
        cluster
            .put(&format!("r:{i}"), format!("v{i}").as_bytes())
            .unwrap();
    }

    // Simulate a coordinator that persisted the rebalance intent
    // and fenced the incoming owners, then crashed before cutover:
    // write the intent file directly and fence nodes to epoch 2.
    let n4 = ThreadNode::start(&base, "n4");
    let store = ShardMapStore::new(&base.join("coordinator")).unwrap();
    let mut members_after: Vec<MemberAddr> = nodes.iter().map(|n| n.member()).collect();
    members_after.push(n4.member());
    members_after.sort_by(|a, b| a.id.cmp(&b.id));
    store
        .save_pending(&vazi_cluster::PendingRebalance {
            from_epoch: 1,
            to_epoch: 2,
            members_after: members_after.clone(),
            departing: None,
        })
        .unwrap();
    for node in nodes.iter().chain(std::iter::once(&n4)) {
        node.remote().fence(2).unwrap();
    }
    nodes.push(n4);
    drop(cluster);

    // Restart with resume deferred: writes refuse clearly (nodes are
    // already fenced to epoch 2; serving at epoch 1 would split).
    let deferred = NetworkCluster::bootstrap(
        config(2),
        nodes[..3].iter().map(|n| n.member()).collect(),
        &base.join("coordinator"),
        NetworkClusterOptions {
            resume_pending_on_bootstrap: false,
            ..options()
        },
    )
    .unwrap();
    assert!(deferred.pending_rebalance().is_some());
    let err = deferred.put("r:0", b"nope").unwrap_err();
    assert!(err.message.contains("pending"), "{err}");

    // Resume finishes the move; no data lost, epoch advanced.
    deferred
        .resume_pending_rebalance(&mut |_, _, _| {})
        .unwrap();
    assert_eq!(deferred.epoch(), 2);
    assert!(deferred.pending_rebalance().is_none());
    for i in 0..300 {
        assert_eq!(
            deferred.get(&format!("r:{i}")).unwrap().unwrap(),
            format!("v{i}").as_bytes()
        );
    }
    assert!(deferred.verify().unwrap().is_empty());
    drop(deferred);

    // And a plain restart afterwards auto-resumes nothing, epoch 2.
    let cluster = NetworkCluster::bootstrap(
        config(2),
        nodes.iter().map(|n| n.member()).collect(),
        &base.join("coordinator"),
        options(),
    )
    .unwrap();
    assert_eq!(cluster.epoch(), 2);
    assert_eq!(cluster.get("r:7").unwrap().unwrap(), b"v7");
    for node in &mut nodes {
        node.crash();
    }
}

#[test]
fn loopback_wrong_node_at_address_and_wrong_secret_rejected() {
    let base = temp_dir("identity");
    let mut node = ThreadNode::start_with_secret(&base, "real", Some("s3cret".to_string()));

    // Expected id does not match the node answering there.
    let impostor = RemoteShardNode::new(
        "expected-other",
        node.addr.clone(),
        Some("s3cret".to_string()),
        Duration::from_secs(2),
    );
    let err = impostor.hello().unwrap_err();
    assert!(err.message.contains("identity mismatch"), "{err}");

    // Wrong secret: authentication failure, no data path.
    let bad_secret = RemoteShardNode::new(
        "real",
        node.addr.clone(),
        Some("wrong".to_string()),
        Duration::from_secs(2),
    );
    let err = bad_secret.hello().unwrap_err();
    assert!(
        err.message.contains("rejected the presented secret"),
        "{err}"
    );

    // Right secret works end to end through a coordinator.
    let cluster = NetworkCluster::bootstrap(
        config(1),
        vec![node.member()],
        &base.join("coordinator"),
        NetworkClusterOptions {
            secret: Some("s3cret".to_string()),
            ..options()
        },
    )
    .unwrap();
    cluster.put("s:1", b"guarded").unwrap();
    assert_eq!(cluster.get("s:1").unwrap().unwrap(), b"guarded");
    node.crash();
}

// ---- separate OS processes -------------------------------------------------

struct ProcessNode {
    id: String,
    dir: PathBuf,
    child: Option<Child>,
    addr: String,
}

impl ProcessNode {
    fn start(base: &std::path::Path, id: &str) -> ProcessNode {
        let dir = base.join(id);
        let (child, addr) = Self::spawn(id, &dir);
        ProcessNode {
            id: id.to_string(),
            dir,
            child: Some(child),
            addr,
        }
    }

    fn spawn(id: &str, dir: &std::path::Path) -> (Child, String) {
        let mut child = Command::new(env!("CARGO_BIN_EXE_vazi-shard-node"))
            .args([
                "--id",
                id,
                "--dir",
                dir.to_str().unwrap(),
                "--addr",
                "127.0.0.1:0",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn vazi-shard-node");
        let stdout = child.stdout.take().unwrap();
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        reader.read_line(&mut line).expect("READY line");
        let addr = line
            .trim()
            .strip_prefix("READY ")
            .unwrap_or_else(|| panic!("unexpected shard-node banner: {line:?}"))
            .to_string();
        (child, addr)
    }

    fn member(&self) -> MemberAddr {
        MemberAddr::new(self.id.clone(), self.addr.clone())
    }

    fn kill(&mut self) {
        if let Some(mut child) = self.child.take() {
            child.kill().unwrap();
            child.wait().unwrap();
        }
    }

    fn restart(&mut self) {
        let (child, addr) = Self::spawn(&self.id, &self.dir);
        self.child = Some(child);
        self.addr = addr;
    }
}

impl Drop for ProcessNode {
    fn drop(&mut self) {
        self.kill();
    }
}

#[test]
fn loopback_separate_processes_route_kill_restart_recover() {
    let base = temp_dir("processes");
    let mut nodes: Vec<ProcessNode> = ["p1", "p2", "p3"]
        .iter()
        .map(|id| ProcessNode::start(&base, id))
        .collect();
    let cluster = NetworkCluster::bootstrap(
        config(2),
        nodes.iter().map(|n| n.member()).collect(),
        &base.join("coordinator"),
        degraded_options(),
    )
    .unwrap();
    for i in 0..200 {
        cluster
            .put(&format!("proc:{i}"), format!("v{i}").as_bytes())
            .unwrap();
    }
    // Advance epoch so fencing persistence is observable.
    let p4 = ProcessNode::start(&base, "p4");
    cluster.add_node(p4.member()).unwrap();
    nodes.push(p4);
    assert_eq!(cluster.epoch(), 2);
    for i in 0..200 {
        assert_eq!(
            cluster.get(&format!("proc:{i}")).unwrap().unwrap(),
            format!("v{i}").as_bytes()
        );
    }

    // Kill a process outright: reads/writes continue on replicas,
    // degraded writes are reported.
    nodes[0].kill();
    let mut degraded = 0usize;
    for i in 0..200 {
        let report = cluster
            .put_detailed(&format!("proc:{i}"), format!("w{i}").as_bytes())
            .unwrap();
        if !report.unavailable.is_empty() {
            degraded += 1;
        }
        assert_eq!(
            cluster.get(&format!("proc:{i}")).unwrap().unwrap(),
            format!("w{i}").as_bytes()
        );
    }
    assert!(degraded > 0);

    // Restart the process on its directory: data and the persisted
    // epoch-2 fence survive; a stale epoch-1 write is still
    // rejected by the restarted process itself.
    nodes[0].restart();
    let restarted = RemoteShardNode::new(
        nodes[0].id.clone(),
        nodes[0].addr.clone(),
        None,
        Duration::from_secs(2),
    );
    assert_eq!(restarted.fenced_epoch().unwrap(), 2);
    let err = restarted
        .put_record(&Record {
            key: "proc:0".to_string(),
            value: b"stale".to_vec(),
            version: u64::MAX - 1,
            epoch: 1,
            deleted: false,
        })
        .unwrap_err();
    assert!(err.message.contains("stale epoch"), "{err}");

    // Fresh coordinator (address refresh) + anti-entropy: fully
    // consistent again.
    let cluster = NetworkCluster::bootstrap(
        config(2),
        nodes.iter().map(|n| n.member()).collect(),
        &base.join("coordinator"),
        options(),
    )
    .unwrap();
    assert_eq!(cluster.epoch(), 2);
    cluster.recover_node("p1").unwrap();
    for i in 0..200 {
        assert_eq!(
            cluster.get(&format!("proc:{i}")).unwrap().unwrap(),
            format!("w{i}").as_bytes()
        );
    }
    assert!(cluster.verify().unwrap().is_empty());
    for node in &mut nodes {
        node.kill();
    }
}

#[test]
fn remote_listen_without_secret_refused_secret_and_override_allowed() {
    let base = temp_dir("remote-refused");
    // Non-loopback, no secret, no override: refused before binding.
    let node = Node::open("n1", &base.join("n1")).unwrap();
    let err = match ShardNodeServer::start(node, "0.0.0.0:0", ShardNodeServerOptions::default()) {
        Ok(server) => {
            server.shutdown();
            panic!("open remote shard listener started");
        }
        Err(e) => e,
    };
    assert!(err.message.contains("not loopback"), "{err}");
    assert!(
        err.message.contains("--allow-insecure-plaintext-remote"),
        "{err}"
    );
    // With a secret: allowed (plaintext, trusted networks only).
    let node = Node::open("n1", &base.join("n1")).unwrap();
    let server = ShardNodeServer::start(
        node,
        "0.0.0.0:0",
        ShardNodeServerOptions {
            secret: Some("test-secret".to_string()),
            ..ShardNodeServerOptions::default()
        },
    )
    .unwrap();
    server.shutdown();
    // Explicit override without secret: allowed.
    let node = Node::open("n1", &base.join("n1")).unwrap();
    let server = ShardNodeServer::start(
        node,
        "0.0.0.0:0",
        ShardNodeServerOptions {
            allow_insecure_plaintext_remote: true,
            ..ShardNodeServerOptions::default()
        },
    )
    .unwrap();
    server.shutdown();
    // Binary: same refusal, exit code + message, no READY line.
    let output = Command::new(env!("CARGO_BIN_EXE_vazi-shard-node"))
        .args([
            "--id",
            "n2",
            "--dir",
            base.join("n2").to_str().unwrap(),
            "--addr",
            "0.0.0.0:0",
        ])
        .env_remove("VAZI_SHARD_SECRET")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("not loopback"), "{stderr}");
    let _ = std::fs::remove_dir_all(&base);
}
