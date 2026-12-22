//! Sharding proof: consistent-hash placement, routing, replication,
//! online rebalance with concurrent writes (no lost writes), node
//! failure promotion, recovery anti-entropy, epoch fencing.
//! Nodes are real VaziDb instances in temp dirs.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use vazi_cluster::{Cluster, Node, Ring, ShardConfig, ShardMap};

fn temp_dir(tag: &str) -> PathBuf {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "vazi-cluster-{tag}-{}-{}",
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

fn make_cluster(tag: &str, rf: usize, ids: &[&str]) -> (PathBuf, Arc<Cluster>) {
    let base = temp_dir(tag);
    let nodes: Vec<Arc<Node>> = ids
        .iter()
        .map(|id| Node::open(*id, &base.join(id)).unwrap())
        .collect();
    (base, Cluster::new(config(rf), nodes).unwrap())
}

#[test]
fn ring_placement_respects_rf_distinct_and_balanced() {
    let nodes: Vec<String> = (0..5).map(|i| format!("n{i}")).collect();
    let ring = Ring::new(&nodes, 128);
    for shard in 0..64u32 {
        let owners = ring.shard_owners(shard, 3);
        assert_eq!(owners.len(), 3, "shard {shard} owners {owners:?}");
        let mut dedup = owners.clone();
        dedup.sort();
        dedup.dedup();
        assert_eq!(dedup.len(), 3, "owners must be distinct: {owners:?}");
    }
    // RF larger than membership clamps to membership.
    assert_eq!(ring.shard_owners(0, 99).len(), 5);
    // Balance: with vnodes, primaries spread over all nodes, none
    // holds more than 2x the mean.
    let map = ShardMap::build(1, &config(3), &nodes);
    let counts = map.primary_counts();
    assert_eq!(
        counts.len(),
        5,
        "every node is primary for something: {counts:?}"
    );
    let mean = 64.0 / 5.0;
    for (node, count) in &counts {
        assert!(
            (*count as f64) < mean * 2.0 && (*count as f64) > mean / 2.5,
            "node {node} primary count {count} vs mean {mean}"
        );
    }
}

#[test]
fn adding_node_remaps_only_a_minority_of_shards() {
    // The consistent-hashing property: 4 -> 5 nodes should move
    // roughly 1/5 of primaries, far less than modulo hashing (~80%).
    let four: Vec<String> = (0..4).map(|i| format!("n{i}")).collect();
    let five: Vec<String> = (0..5).map(|i| format!("n{i}")).collect();
    let before = ShardMap::build(1, &config(2), &four);
    let after = ShardMap::build(2, &config(2), &five);
    let primaries_moved = before
        .assignments
        .iter()
        .zip(after.assignments.iter())
        .filter(|(a, b)| a.primary() != b.primary())
        .count();
    assert!(
        primaries_moved > 0 && primaries_moved < 32,
        "primaries moved {primaries_moved}/64 (consistent hashing should move a minority)"
    );
}

#[test]
fn put_get_delete_route_and_replicate() {
    let (_base, cluster) = make_cluster("basic", 2, &["a", "b", "c"]);
    for i in 0..200 {
        cluster
            .put(&format!("user:{i}"), format!("value-{i}").as_bytes())
            .unwrap();
    }
    for i in 0..200 {
        assert_eq!(
            cluster.get(&format!("user:{i}")).unwrap().unwrap(),
            format!("value-{i}").into_bytes()
        );
    }
    // Every key physically present on exactly its RF owners.
    assert_eq!(cluster.verify().unwrap(), Vec::<String>::new());
    for (shard, owners, live) in cluster.placement_report() {
        assert_eq!(owners.len(), 2, "shard {shard}");
        assert_eq!(live, 2, "shard {shard}");
    }
    // Overwrite + delete.
    cluster.put("user:7", b"new").unwrap();
    assert_eq!(cluster.get("user:7").unwrap().unwrap(), b"new");
    cluster.delete("user:7").unwrap();
    assert_eq!(cluster.get("user:7").unwrap(), None);
    assert_eq!(cluster.get("user:never").unwrap(), None);
    assert_eq!(cluster.verify().unwrap(), Vec::<String>::new());
    // Routing is deterministic and matches the map.
    let (shard, owners) = cluster.route("user:42");
    assert_eq!(shard, cluster.shard_of("user:42"));
    assert_eq!(owners, cluster.shard_map().assignment(shard).owners);
}

#[test]
fn rebalance_add_node_no_lost_writes_during_copy() {
    let (base, cluster) = make_cluster("add", 2, &["a", "b", "c"]);
    for i in 0..300 {
        cluster
            .put(&format!("k:{i}"), format!("v{i}").as_bytes())
            .unwrap();
    }
    let epoch_before = cluster.epoch();

    // Writes issued from inside the copy loop (dual-write window):
    // updates to existing keys and brand-new keys, mid-rebalance.
    let cluster2 = cluster.clone();
    let mut hook_writes = 0usize;
    let mut hook = |_shard: u32, done: usize, _total: usize| {
        for j in 0..5 {
            let key = format!("k:{}", (done * 5 + j) % 300);
            cluster2
                .put(&key, format!("during-{done}-{j}").as_bytes())
                .unwrap();
            cluster2
                .put(&format!("fresh:{done}:{j}"), b"born-during-rebalance")
                .unwrap();
            hook_writes += 1;
        }
    };
    let plan = cluster
        .add_node_with_hook(Node::open("d", &base.join("d")).unwrap(), &mut hook)
        .unwrap();
    assert!(hook_writes > 0, "hook must run during copy");
    assert!(plan.shards_moved() > 0 && plan.shards_moved() < 64);
    assert_eq!(cluster.epoch(), epoch_before + 1);
    assert_eq!(cluster.members(), vec!["a", "b", "c", "d"]);

    // Every fresh key written during the window survived cutover.
    // (done ranges 1..=moves)
    for done in 1..=plan.shards_moved() {
        for j in 0..5 {
            assert_eq!(
                cluster.get(&format!("fresh:{done}:{j}")).unwrap().unwrap(),
                b"born-during-rebalance",
                "lost dual-written key fresh:{done}:{j}"
            );
        }
    }
    // All original keys still readable (value may be the hook update).
    for i in 0..300 {
        assert!(
            cluster.get(&format!("k:{i}")).unwrap().is_some(),
            "k:{i} lost"
        );
    }
    // New node actually holds data; placement consistent everywhere.
    assert!(cluster.node("d").unwrap().record_count().unwrap() > 0);
    assert_eq!(cluster.verify().unwrap(), Vec::<String>::new());
}

#[test]
fn rebalance_with_concurrent_writer_threads() {
    let (base, cluster) = make_cluster("concurrent", 2, &["a", "b", "c"]);
    for i in 0..200 {
        cluster.put(&format!("seed:{i}"), b"s").unwrap();
    }
    let stop = Arc::new(AtomicBool::new(false));
    // Per-writer progress so the main thread can wait until every
    // writer is actually running before rebalancing (no sleep-and-
    // hope: under load a writer may not be scheduled for >50ms).
    let progress: Vec<Arc<AtomicU64>> = (0..4).map(|_| Arc::new(AtomicU64::new(0))).collect();
    let mut writers = Vec::new();
    for (t, slot) in progress.iter().enumerate() {
        let cluster = cluster.clone();
        let stop = stop.clone();
        let written = slot.clone();
        writers.push(std::thread::spawn(move || {
            let mut i = 0u64;
            while !stop.load(Ordering::SeqCst) {
                let key = format!("w{t}:{i}");
                cluster.put(&key, format!("{t}-{i}").as_bytes()).unwrap();
                // Read-your-write while rebalancing.
                assert_eq!(
                    cluster.get(&key).unwrap().unwrap(),
                    format!("{t}-{i}").into_bytes()
                );
                i += 1;
                written.store(i, Ordering::SeqCst);
            }
            i
        }));
    }
    // Wait until every writer has completed at least one write,
    // then rebalance underneath them.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while progress.iter().any(|p| p.load(Ordering::SeqCst) == 0) {
        assert!(
            std::time::Instant::now() < deadline,
            "writers never started: {:?}",
            progress
                .iter()
                .map(|p| p.load(Ordering::SeqCst))
                .collect::<Vec<_>>()
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    cluster
        .add_node(Node::open("d", &base.join("d")).unwrap())
        .unwrap();
    cluster.remove_node("a").unwrap();
    stop.store(true, Ordering::SeqCst);
    let counts: Vec<u64> = writers.into_iter().map(|w| w.join().unwrap()).collect();
    assert!(
        counts.iter().all(|c| *c > 0),
        "writers made progress: {counts:?}"
    );
    // Nothing written concurrently was lost in either rebalance.
    for (t, count) in counts.iter().enumerate() {
        for i in 0..*count {
            assert_eq!(
                cluster.get(&format!("w{t}:{i}")).unwrap().unwrap(),
                format!("{t}-{i}").into_bytes(),
                "lost w{t}:{i}"
            );
        }
    }
    assert_eq!(cluster.members(), vec!["b", "c", "d"]);
    assert_eq!(cluster.verify().unwrap(), Vec::<String>::new());
}

#[test]
fn remove_node_online_keeps_all_data() {
    let (_base, cluster) = make_cluster("remove", 2, &["a", "b", "c", "d"]);
    for i in 0..300 {
        cluster
            .put(&format!("k:{i}"), format!("v{i}").as_bytes())
            .unwrap();
    }
    let plan = cluster.remove_node("b").unwrap();
    assert!(plan.shards_moved() > 0);
    assert_eq!(cluster.members(), vec!["a", "c", "d"]);
    assert!(cluster.node("b").is_none());
    for i in 0..300 {
        assert_eq!(
            cluster.get(&format!("k:{i}")).unwrap().unwrap(),
            format!("v{i}").into_bytes()
        );
    }
    assert_eq!(cluster.verify().unwrap(), Vec::<String>::new());
    // Removing the last node / unknown node is refused.
    assert!(cluster.plan_remove_node("nope").is_err());
}

#[test]
fn node_failure_promotes_replica_and_recovery_resyncs() {
    let (_base, cluster) = make_cluster("fail", 2, &["a", "b", "c"]);
    for i in 0..200 {
        cluster
            .put(&format!("k:{i}"), format!("v{i}").as_bytes())
            .unwrap();
    }
    // Kill a node: with RF=2 every shard still has a live owner.
    // Below-quorum ack is an explicit opt-in (default: majority).
    cluster.set_allow_degraded_writes(true);
    cluster.fail_node("a").unwrap();
    for i in 0..200 {
        assert_eq!(
            cluster.get(&format!("k:{i}")).unwrap().unwrap(),
            format!("v{i}").into_bytes(),
            "read after failure k:{i}"
        );
    }
    // Writes continue (promoted replicas), including updates to keys
    // whose primary was the dead node.
    for i in 0..200 {
        cluster
            .put(&format!("k:{i}"), format!("v2-{i}").as_bytes())
            .unwrap();
    }
    cluster.put("born-while-down", b"x").unwrap();

    // Recover: anti-entropy brings the node current.
    let repaired = cluster.recover_node("a").unwrap();
    assert!(
        repaired > 0,
        "recovery should repair records, got {repaired}"
    );
    assert_eq!(cluster.verify().unwrap(), Vec::<String>::new());
    for i in 0..200 {
        assert_eq!(
            cluster.get(&format!("k:{i}")).unwrap().unwrap(),
            format!("v2-{i}").into_bytes()
        );
    }

    // RF=1 has no replica to promote: failure is visible, not silent.
    let (_b2, single) = make_cluster("fail-rf1", 1, &["x", "y"]);
    single.put("only", b"1").unwrap();
    let (_shard, owners) = single.route("only");
    single.fail_node(&owners[0]).unwrap();
    assert!(single.get("only").is_err());
    assert!(single.put("only", b"2").is_err());
}

#[test]
fn epoch_fencing_rejects_stale_writers() {
    let (base, cluster) = make_cluster("fence", 2, &["a", "b", "c"]);
    cluster.put("k", b"v1").unwrap();
    let stale_epoch = cluster.epoch();
    // Membership change bumps the epoch and fences every node.
    cluster
        .add_node(Node::open("d", &base.join("d")).unwrap())
        .unwrap();
    assert_eq!(cluster.epoch(), stale_epoch + 1);
    // A partitioned writer still holding the old map is rejected...
    let err = cluster
        .put_with_epoch("k", b"stale-write", stale_epoch)
        .unwrap_err();
    assert!(
        err.message.contains("stale epoch"),
        "unexpected error: {}",
        err.message
    );
    // ...and its write did not land.
    assert_eq!(cluster.get("k").unwrap().unwrap(), b"v1");
    // Current-epoch writes still work, on every node the fence moved.
    cluster.put("k", b"v2").unwrap();
    for id in cluster.members() {
        assert_eq!(cluster.node(&id).unwrap().fenced_epoch(), cluster.epoch());
    }
    // A stale rebalance plan (computed before another membership
    // change) is refused rather than executed.
    let stale_plan = cluster.plan_add_node("e").unwrap();
    cluster
        .add_node(Node::open("f", &base.join("f")).unwrap())
        .unwrap();
    assert!(cluster
        .execute_rebalance(stale_plan, &mut |_, _, _| {})
        .is_err());
}

#[test]
fn node_data_survives_reopen() {
    let (base, cluster) = make_cluster("durable", 2, &["a", "b"]);
    for i in 0..50 {
        cluster
            .put(&format!("k:{i}"), format!("v{i}").as_bytes())
            .unwrap();
    }
    drop(cluster);
    // Reopen the same directories as fresh node objects.
    let nodes = vec![
        Node::open("a", &base.join("a")).unwrap(),
        Node::open("b", &base.join("b")).unwrap(),
    ];
    let total: usize = nodes.iter().map(|n| n.record_count().unwrap()).sum();
    assert_eq!(total, 100, "RF=2 over 2 nodes: every key on both");
    let cluster = Cluster::new(config(2), nodes).unwrap();
    for i in 0..50 {
        assert_eq!(
            cluster.get(&format!("k:{i}")).unwrap().unwrap(),
            format!("v{i}").into_bytes()
        );
    }
}

// ---- 2026-12-22 full-review regressions --------------------------------

#[test]
fn write_below_quorum_not_acked_by_default() {
    let (_base, cluster) = make_cluster("quorum", 2, &["a", "b", "c"]);
    cluster.put("k", b"v1").unwrap();
    let (_shard, owners) = cluster.route("k");
    cluster.fail_node(&owners[0]).unwrap();
    // RF=2 majority is both owners: one down = no ack by default.
    let err = cluster.put("k", b"v2").unwrap_err();
    assert!(err.message.contains("not acknowledged"), "{err}");
    // Explicit degraded opt-in acks on the survivor.
    cluster.set_allow_degraded_writes(true);
    cluster.put("k", b"v2").unwrap();
    assert_eq!(cluster.get("k").unwrap().unwrap(), b"v2");
}

#[test]
fn version_counter_reseeds_above_existing_records() {
    let base = temp_dir("reseed");
    let nodes: Vec<Arc<Node>> = ["a", "b", "c"]
        .iter()
        .map(|id| Node::open(*id, &base.join(id)).unwrap())
        .collect();
    let cluster = Cluster::new(config(2), nodes.clone()).unwrap();
    let v1 = cluster.put("k", b"v1").unwrap();
    drop(cluster);
    // Recreated coordinator over the same nodes: its counter must
    // start above v1, not reissue it (which upserts would drop).
    let cluster = Cluster::new(config(2), nodes).unwrap();
    let v2 = cluster.put("k", b"v2").unwrap();
    assert!(v2 > v1, "version went backwards: {v1} -> {v2}");
    assert_eq!(cluster.get("k").unwrap().unwrap(), b"v2");
}

#[test]
fn absurd_fence_version_and_epoch_rejected() {
    let (_base, cluster) = make_cluster("absurd", 2, &["a", "b", "c"]);
    let node = cluster.node("a").unwrap();
    assert!(node.try_fence(u64::MAX).is_err());
    assert!(node.try_fence(1_000_000).is_err());
    assert_eq!(node.fenced_epoch(), 1);
    let rec = vazi_cluster::Record {
        key: "k".to_string(),
        value: b"v".to_vec(),
        version: u64::MAX,
        epoch: 1,
        deleted: false,
    };
    assert!(node.put_record(&rec).is_err());
    let rec = vazi_cluster::Record {
        version: 10,
        epoch: u64::MAX,
        ..rec.clone()
    };
    assert!(node.put_record(&rec).is_err());
    let rec = vazi_cluster::Record {
        version: 10,
        epoch: 1_000_000,
        ..rec
    };
    assert!(node.put_record(&rec).is_err());
}

#[test]
fn concurrent_fence_persistence_never_lowers() {
    use vazi_cluster::ShardNode;
    let base = temp_dir("fence-race");
    let node = Node::open("a", &base.join("a")).unwrap();
    node.fence(1);
    let mut handles = Vec::new();
    for epoch in 2..=33u64 {
        let node = node.clone();
        handles.push(std::thread::spawn(move || {
            ShardNode::fence(node.as_ref(), epoch).unwrap()
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(node.fenced_epoch(), 33);
    let persisted: u64 = std::fs::read_to_string(base.join("a").join("shard-fence.txt"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_eq!(persisted, 33, "persisted fence went backwards");
}

#[test]
fn cleanup_merges_newest_only_copy_before_deleting() {
    // RF=1: removing the sole owner moves the shard. A newer
    // version landing only on the removed owner after the copy
    // phase (injected via the progress hook) must be merged onto
    // the new owner by cleanup, never deleted as the newest copy.
    let (_base, cluster) = make_cluster("cleanup-newest", 1, &["a", "b", "c"]);
    // Find a key owned by "a".
    let mut key = String::new();
    for i in 0..1000 {
        let candidate = format!("ck:{i}");
        if cluster.route(&candidate).1 == vec!["a".to_string()] {
            key = candidate;
            break;
        }
    }
    assert!(!key.is_empty());
    let shard = cluster.shard_of(&key);
    cluster.put(&key, b"old").unwrap();
    let plan = cluster.plan_remove_node("a").unwrap();
    let removed_node = cluster.node("a").unwrap();
    let epoch = cluster.epoch() + 1;
    let mut injected = false;
    cluster
        .execute_rebalance(plan, &mut |moved_shard, _done, _total| {
            if moved_shard == shard && !injected {
                injected = true;
                removed_node
                    .put_record(&vazi_cluster::Record {
                        key: key.clone(),
                        value: b"newest".to_vec(),
                        version: 1_000_000,
                        epoch,
                        deleted: false,
                    })
                    .unwrap();
            }
        })
        .unwrap();
    assert!(injected, "progress hook never saw the shard move");
    assert_eq!(cluster.get(&key).unwrap().unwrap(), b"newest");
}
