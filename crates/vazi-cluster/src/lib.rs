//! Vazi DB sharding layer (wave 2, workstream A).
//!
//! A new crate rather than a module in `vazi-consensus`: consensus is
//! Raft replication of *one* database's log (every node holds the same
//! data), while sharding partitions data *across* nodes — different
//! placement, routing and rebalancing concerns, and a separate crate
//! keeps both independently testable. They compose: a shard's replica
//! set could later be a Raft group; today replicas are synchronous
//! copies maintained by this layer.
//!
//! Model
//! -----
//! * Keys hash to one of `num_shards` fixed shards
//!   (`hash(key) % num_shards`). Shards — not keys — are the unit of
//!   placement, so rebalancing moves whole shards.
//! * Shards are placed on nodes by a consistent-hash ring with
//!   virtual nodes: each node owns `virtual_nodes` points on the ring;
//!   a shard's owners are the first `replication_factor` *distinct*
//!   nodes clockwise from the shard's ring position. The first owner
//!   is the primary, the rest are replicas. Adding/removing a node
//!   only remaps the shards whose ring walk changes (~1/N of them),
//!   which the tests assert.
//! * The placement is published as a [`ShardMap`] carrying a
//!   monotonically increasing `epoch`. Every write is stamped with the
//!   epoch of the map it was routed by, and every node remembers the
//!   highest epoch it has been fenced to: a write arriving with a
//!   stale epoch (a partitioned ex-primary still holding an old map)
//!   is rejected — the split-brain guard.
//! * Each node is a real [`VaziDb`] in its own directory; records live
//!   in a `vazi_shard_kv` table written through the SQL engine, so
//!   node data is WAL-durable and survives reopen.
//!
//! Online rebalancing (add/remove node, no downtime)
//! --------------------------------------------------
//! 1. Compute the new map (epoch + 1) and a [`RebalancePlan`] (which
//!    shards move, gain or lose replicas).
//! 2. Enter the dual-write window: the cluster keeps serving reads
//!    and writes; every write goes to the union of the old and new
//!    owner sets, stamped with the new epoch. No write can land only
//!    on a node that is about to stop owning the shard.
//! 3. Copy: for every shard, rows are copied from a current owner to
//!    each new owner that lacks them (version-checked, so a dual-write
//!    that raced the copy is never overwritten by an older copy).
//! 4. Cutover: publish the new map, fence every node to the new epoch
//!    (stale-epoch writes now rejected everywhere), then delete rows
//!    from nodes that no longer own their shard.
//!
//! Failure handling: a node marked down (`fail_node`, standing in for
//! a crash/partition) is skipped; with replication factor >= 2 the
//! first live replica is promoted to acting primary and reads/writes
//! continue. `recover_node` re-syncs the node from the current owners
//! (anti-entropy by version) before it serves again.
//!
//! Honest limits of this local layer: nodes are in-process `VaziDb`
//! instances, there is no consensus on the shard map itself (one
//! coordinator owns it), writes are synchronous to all live owners
//! (no quorum/async mode), and records are key→bytes — SQL-level
//! sharding of arbitrary tables is future work on top of this
//! routing/placement core.
//!
//! Network layer (phase 3, WP-6): [`network::NetworkCluster`] runs
//! the same routing/rebalance/fencing semantics over independent
//! shard-node processes reached by TCP RPC ([`remote`]), with the
//! shard map persistent on the coordinator's disk ([`map`]) so its
//! epoch survives coordinator restarts and a crashed rebalance
//! resumes. The map is locally persistent, not Raft-replicated —
//! one coordinator remains the model, and proof is loopback /
//! multiple processes on one host, not independent machines.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use vazi_core::{ErrorCode, Result, VaziError};
use vazi_sql::{Session, VaziDb};
use vazi_types::Value;

pub mod map;
pub mod network;
pub mod remote;
pub mod tls;

pub use map::{MemberAddr, PendingRebalance, PersistedShardMap, ShardMapStore};
pub use network::{NetworkCluster, NetworkClusterOptions, PutReport};
pub use remote::{
    NodeStatus, RemoteShardNode, ScanPage, ShardNode, ShardNodeServer, ShardNodeServerOptions,
};
pub use tls::{ClusterClientTls, ClusterServerTls, ClusterTlsConfig};

pub type NodeId = String;

/// Largest record version/epoch a node accepts. Versions and
/// epochs are stored as signed BIGINT; anything above `i64::MAX`
/// would wrap negative on disk and read back as a huge `u64`,
/// permanently blocking future writes to the key.
pub const MAX_VERSION_EPOCH: u64 = i64::MAX as u64;
/// Largest single fence jump a node accepts (epochs advance by one
/// per rebalance; this leaves generous catch-up room while
/// refusing absurd jumps like `u64::MAX` that would fence the
/// node forever).
pub const MAX_FENCE_JUMP: u64 = 1024;
/// Largest record epoch ahead of the node's fence it accepts.
pub const MAX_EPOCH_AHEAD: u64 = 1024;

/// Deterministic 64-bit hash (FNV-1a + splitmix64 finalizer). Stable
/// across processes/versions, which ring placement requires; not
/// cryptographic.
pub fn hash64(data: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in data {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    // splitmix64 finalizer for avalanche (FNV alone clusters vnodes).
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

#[derive(Debug, Clone, Copy)]
pub struct ShardConfig {
    /// Fixed shard count for the cluster's lifetime.
    pub num_shards: u32,
    /// Owners per shard (1 primary + RF-1 replicas). Clamped to the
    /// number of live member nodes at placement time.
    pub replication_factor: usize,
    /// Ring points per node; more = smoother balance, slower rebuild.
    pub virtual_nodes: usize,
}

impl Default for ShardConfig {
    fn default() -> Self {
        Self {
            num_shards: 64,
            replication_factor: 2,
            virtual_nodes: 128,
        }
    }
}

impl ShardConfig {
    fn validate(&self) -> Result<()> {
        if self.num_shards == 0 {
            return Err(VaziError::invalid("num_shards must be >= 1"));
        }
        if self.replication_factor == 0 {
            return Err(VaziError::invalid("replication_factor must be >= 1"));
        }
        if self.virtual_nodes == 0 {
            return Err(VaziError::invalid("virtual_nodes must be >= 1"));
        }
        Ok(())
    }
}

/// Consistent-hash ring over a node set.
#[derive(Debug, Clone)]
pub struct Ring {
    /// Sorted (position, node) virtual-node points.
    points: Vec<(u64, NodeId)>,
    virtual_nodes: usize,
}

impl Ring {
    pub fn new(nodes: &[NodeId], virtual_nodes: usize) -> Ring {
        let mut points = Vec::with_capacity(nodes.len() * virtual_nodes);
        for node in nodes {
            for i in 0..virtual_nodes {
                points.push((hash64(format!("{node}#{i}").as_bytes()), node.clone()));
            }
        }
        points.sort();
        Ring {
            points,
            virtual_nodes,
        }
    }

    pub fn virtual_nodes(&self) -> usize {
        self.virtual_nodes
    }

    /// First `rf` distinct nodes clockwise from `position`.
    pub fn owners_at(&self, position: u64, rf: usize) -> Vec<NodeId> {
        if self.points.is_empty() || rf == 0 {
            return Vec::new();
        }
        let start = match self.points.binary_search_by_key(&position, |p| p.0) {
            Ok(i) => i,
            Err(i) => i % self.points.len(),
        };
        let mut owners: Vec<NodeId> = Vec::with_capacity(rf);
        for step in 0..self.points.len() {
            let node = &self.points[(start + step) % self.points.len()].1;
            if !owners.contains(node) {
                owners.push(node.clone());
                if owners.len() == rf {
                    break;
                }
            }
        }
        owners
    }

    /// Owners of a shard: ring position derived from the shard id.
    pub fn shard_owners(&self, shard: u32, rf: usize) -> Vec<NodeId> {
        self.owners_at(hash64(format!("shard:{shard}").as_bytes()), rf)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardAssignment {
    pub shard: u32,
    /// owners[0] is the primary; the rest are replicas in ring order.
    pub owners: Vec<NodeId>,
}

impl ShardAssignment {
    pub fn primary(&self) -> Option<&str> {
        self.owners.first().map(|s| s.as_str())
    }
}

/// Immutable placement snapshot. `epoch` fences stale writers.
#[derive(Debug, Clone)]
pub struct ShardMap {
    pub epoch: u64,
    pub assignments: Vec<ShardAssignment>,
}

impl ShardMap {
    pub fn build(epoch: u64, config: &ShardConfig, nodes: &[NodeId]) -> ShardMap {
        let ring = Ring::new(nodes, config.virtual_nodes);
        let assignments = (0..config.num_shards)
            .map(|shard| ShardAssignment {
                shard,
                owners: ring.shard_owners(shard, config.replication_factor),
            })
            .collect();
        ShardMap { epoch, assignments }
    }

    pub fn assignment(&self, shard: u32) -> &ShardAssignment {
        &self.assignments[shard as usize]
    }

    /// Shards whose owner set differs from `other` (rebalance work).
    pub fn changed_shards(&self, other: &ShardMap) -> Vec<u32> {
        self.assignments
            .iter()
            .zip(other.assignments.iter())
            .filter(|(a, b)| a.owners != b.owners)
            .map(|(a, _)| a.shard)
            .collect()
    }

    /// Primary-shard count per node (balance inspection).
    pub fn primary_counts(&self) -> BTreeMap<NodeId, usize> {
        let mut counts = BTreeMap::new();
        for a in &self.assignments {
            if let Some(p) = a.primary() {
                *counts.entry(p.to_string()).or_insert(0) += 1;
            }
        }
        counts
    }
}

/// One shard's movement in a rebalance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardMove {
    pub shard: u32,
    pub from: Vec<NodeId>,
    pub to: Vec<NodeId>,
    /// Owners that must receive a copy.
    pub added: Vec<NodeId>,
    /// Owners that drop the shard at cutover.
    pub removed: Vec<NodeId>,
    pub primary_changed: bool,
}

/// A computed rebalance: old map, new map, and the per-shard moves.
/// Executing it is `Cluster::execute_rebalance`; computing one is
/// side-effect free (plan first, then run).
#[derive(Debug, Clone)]
pub struct RebalancePlan {
    pub from_epoch: u64,
    pub to_epoch: u64,
    pub moves: Vec<ShardMove>,
    pub(crate) new_map: ShardMap,
    /// Membership after the rebalance.
    pub members_after: Vec<NodeId>,
}

impl RebalancePlan {
    pub fn shards_moved(&self) -> usize {
        self.moves.len()
    }
    pub fn primaries_moved(&self) -> usize {
        self.moves.iter().filter(|m| m.primary_changed).count()
    }
}

/// A stored record as read back from a node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub key: String,
    pub value: Vec<u8>,
    pub version: u64,
    pub epoch: u64,
    pub deleted: bool,
}

/// One cluster node: a real VaziDb in its own directory.
pub struct Node {
    pub id: NodeId,
    pub dir: PathBuf,
    db: Arc<VaziDb>,
    session: Mutex<Session>,
    alive: AtomicBool,
    /// Highest epoch this node has been fenced to. Writes stamped
    /// with a lower epoch are rejected (split-brain guard).
    fenced_epoch: AtomicU64,
}

const KV_TABLE: &str = "vazi_shard_kv";

impl Node {
    pub fn open(id: impl Into<String>, dir: &Path) -> Result<Arc<Node>> {
        let id = id.into();
        std::fs::create_dir_all(dir)?;
        let db = VaziDb::open_named(dir, &format!("vazi-node-{id}"))?;
        let mut session = db.session();
        session.execute(
            &format!(
                "CREATE TABLE IF NOT EXISTS {KV_TABLE} \
                 (k TEXT PRIMARY KEY, v BINARY, ver BIGINT, epoch BIGINT, del BIGINT)"
            ),
            &[],
        )?;
        Ok(Arc::new(Node {
            id,
            dir: dir.to_path_buf(),
            db,
            session: Mutex::new(session),
            alive: AtomicBool::new(true),
            fenced_epoch: AtomicU64::new(0),
        }))
    }

    pub fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    pub fn fenced_epoch(&self) -> u64 {
        self.fenced_epoch.load(Ordering::SeqCst)
    }

    /// Raise the fence (never lower it). Internal/coordinator
    /// path: epochs here come from the shard map, which advances
    /// by one per rebalance.
    pub fn fence(&self, epoch: u64) {
        self.fenced_epoch.fetch_max(epoch, Ordering::SeqCst);
    }

    /// Fence with sanity bounds — the path exposed to RPC
    /// callers. Refuses epochs above [`MAX_VERSION_EPOCH`] and
    /// jumps more than [`MAX_FENCE_JUMP`] ahead of the current
    /// fence, so a secret holder cannot fence a node to
    /// `u64::MAX` and brick it permanently. (A secret holder can
    /// still cause bounded disruption; the secret is a gate, not
    /// per-node identity — see `remote` module docs.)
    pub fn try_fence(&self, epoch: u64) -> Result<u64> {
        if epoch > MAX_VERSION_EPOCH {
            return Err(VaziError::invalid(format!(
                "fence epoch {epoch} exceeds maximum {MAX_VERSION_EPOCH}"
            )));
        }
        let current = self.fenced_epoch();
        if epoch > current.saturating_add(MAX_FENCE_JUMP) {
            return Err(VaziError::invalid(format!(
                "fence epoch {epoch} jumps more than {MAX_FENCE_JUMP} ahead of                  current fence {current} on node {}; refusing absurd jump",
                self.id
            )));
        }
        self.fence(epoch);
        Ok(self.fenced_epoch())
    }

    pub(crate) fn check_epoch(&self, epoch: u64) -> Result<()> {
        let fenced = self.fenced_epoch();
        if epoch < fenced {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                format!(
                    "stale epoch {epoch} fenced on node {} (current epoch {fenced}); \
                     writer holds an outdated shard map",
                    self.id
                ),
            ));
        }
        Ok(())
    }

    /// Version-checked upsert. Returns true if applied (newer than
    /// what the node had), false if the node already holds a newer
    /// version (a raced dual-write beat a rebalance copy).
    pub fn put_record(&self, rec: &Record) -> Result<bool> {
        self.check_epoch(rec.epoch)?;
        if rec.version > MAX_VERSION_EPOCH || rec.epoch > MAX_VERSION_EPOCH {
            return Err(VaziError::invalid(format!(
                "record version/epoch ({}, {}) exceeds maximum {MAX_VERSION_EPOCH};                  refusing value that would wrap in BIGINT storage",
                rec.version, rec.epoch
            )));
        }
        if rec.epoch > self.fenced_epoch().saturating_add(MAX_EPOCH_AHEAD) {
            return Err(VaziError::invalid(format!(
                "record epoch {} is more than {MAX_EPOCH_AHEAD} ahead of node {}                  fence {}; refusing absurd epoch",
                rec.epoch,
                self.id,
                self.fenced_epoch()
            )));
        }
        let mut session = self.session.lock().unwrap();
        let existing = Self::get_locked(&mut session, &rec.key)?;
        if let Some(old) = &existing {
            if old.version >= rec.version {
                return Ok(false);
            }
        }
        session.execute(
            &format!(
                "INSERT INTO {KV_TABLE} VALUES ($1, $2, $3, $4, $5) \
                 ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v, ver = EXCLUDED.ver, \
                 epoch = EXCLUDED.epoch, del = EXCLUDED.del"
            ),
            &[
                Value::Text(rec.key.clone()),
                Value::Binary(rec.value.clone()),
                Value::Int64(rec.version as i64),
                Value::Int64(rec.epoch as i64),
                Value::Int64(rec.deleted as i64),
            ],
        )?;
        Ok(true)
    }

    fn row_to_record(row: &[Value]) -> Option<Record> {
        let key = match &row[0] {
            Value::Text(s) => s.clone(),
            _ => return None,
        };
        let value = match &row[1] {
            Value::Binary(b) => b.clone(),
            Value::Null => Vec::new(),
            _ => Vec::new(),
        };
        let int = |v: &Value| match v {
            Value::Int64(n) => *n,
            Value::Int32(n) => *n as i64,
            _ => 0,
        };
        Some(Record {
            key,
            value,
            version: int(&row[2]) as u64,
            epoch: int(&row[3]) as u64,
            deleted: int(&row[4]) != 0,
        })
    }

    fn get_locked(session: &mut Session, key: &str) -> Result<Option<Record>> {
        let result = session.execute(
            &format!("SELECT k, v, ver, epoch, del FROM {KV_TABLE} WHERE k = $1"),
            &[Value::Text(key.to_string())],
        )?;
        Ok(result.rows.first().and_then(|r| Self::row_to_record(r)))
    }

    pub fn get_record(&self, key: &str) -> Result<Option<Record>> {
        let mut session = self.session.lock().unwrap();
        Self::get_locked(&mut session, key)
    }

    /// All records (including tombstones) — rebalance copy source.
    pub fn scan(&self) -> Result<Vec<Record>> {
        let mut session = self.session.lock().unwrap();
        let result = session.execute(
            &format!("SELECT k, v, ver, epoch, del FROM {KV_TABLE}"),
            &[],
        )?;
        Ok(result
            .rows
            .iter()
            .filter_map(|r| Self::row_to_record(r))
            .collect())
    }

    /// One raw page of records in ascending key order, strictly
    /// after `after` (WP-6: bounded-memory scans for network copy /
    /// anti-entropy / verify, instead of materialising the table).
    pub fn scan_page_raw(&self, after: Option<&str>, limit: usize) -> Result<Vec<Record>> {
        if limit == 0 {
            return Err(VaziError::invalid("scan limit must be >= 1"));
        }
        let mut session = self.session.lock().unwrap();
        let result = match after {
            Some(cursor) => session.execute(
                &format!(
                    "SELECT k, v, ver, epoch, del FROM {KV_TABLE} \
                     WHERE k > $1 ORDER BY k LIMIT {limit}"
                ),
                &[Value::Text(cursor.to_string())],
            )?,
            None => session.execute(
                &format!(
                    "SELECT k, v, ver, epoch, del FROM {KV_TABLE} \
                     ORDER BY k LIMIT {limit}"
                ),
                &[],
            )?,
        };
        Ok(result
            .rows
            .iter()
            .filter_map(|r| Self::row_to_record(r))
            .collect())
    }

    pub fn delete_key(&self, key: &str) -> Result<()> {
        let mut session = self.session.lock().unwrap();
        session.execute(
            &format!("DELETE FROM {KV_TABLE} WHERE k = $1"),
            &[Value::Text(key.to_string())],
        )?;
        Ok(())
    }

    pub fn record_count(&self) -> Result<usize> {
        Ok(self.scan()?.iter().filter(|r| !r.deleted).count())
    }

    /// The node's database handle (escape hatch for inspection).
    pub fn db(&self) -> &Arc<VaziDb> {
        &self.db
    }
}

/// In-flight rebalance: writes dual-write to old ∪ new owners.
struct Rebalancing {
    old_map: ShardMap,
    new_map: ShardMap,
}

pub struct Cluster {
    config: ShardConfig,
    nodes: RwLock<HashMap<NodeId, Arc<Node>>>,
    /// Current member ids (placement input), sorted for determinism.
    members: RwLock<Vec<NodeId>>,
    map: RwLock<ShardMap>,
    rebalancing: RwLock<Option<Rebalancing>>,
    /// Cluster-wide version sequence (per-key versions are drawn from
    /// it, so versions are comparable across nodes).
    next_version: AtomicU64,
    /// Serializes membership changes (one rebalance at a time).
    membership_lock: Mutex<()>,
    /// Routing gate: puts/gets hold the read side for their whole
    /// operation; rebalance cutover + final catch-up copy + cleanup
    /// hold the write side. Without this, a write that resolved its
    /// targets before the dual-write window opened could land on
    /// the old owners after the copy scan passed its shard, then be
    /// deleted by cleanup without ever reaching the new owners.
    routing_gate: RwLock<()>,
    /// Opt-in degraded writes: ack below a majority of owners.
    /// Default false — a write must reach a majority of its owner
    /// set (RF=2: both owners) or it is not acknowledged.
    allow_degraded_writes: AtomicBool,
}

impl Cluster {
    /// Bootstrap a cluster over already-opened nodes.
    pub fn new(config: ShardConfig, nodes: Vec<Arc<Node>>) -> Result<Arc<Cluster>> {
        config.validate()?;
        if nodes.is_empty() {
            return Err(VaziError::invalid("cluster needs at least one node"));
        }
        let mut members: Vec<NodeId> = nodes.iter().map(|n| n.id.clone()).collect();
        members.sort();
        members.dedup();
        if members.len() != nodes.len() {
            return Err(VaziError::invalid("duplicate node id"));
        }
        let map = ShardMap::build(1, &config, &members);
        for node in &nodes {
            node.fence(1);
        }
        // Seed the version counter above every version already
        // stored (paged scans, bounded memory): a coordinator
        // recreated over existing nodes must never reissue a
        // version nodes already hold, which version-checked
        // upserts would silently drop.
        let mut max_version = 0u64;
        for node in &nodes {
            let mut after: Option<String> = None;
            loop {
                let page = node.scan_page_raw(after.as_deref(), 512)?;
                if page.is_empty() {
                    break;
                }
                for rec in &page {
                    max_version = max_version.max(rec.version);
                }
                after = page.last().map(|r| r.key.clone());
            }
        }
        Ok(Arc::new(Cluster {
            config,
            nodes: RwLock::new(nodes.into_iter().map(|n| (n.id.clone(), n)).collect()),
            members: RwLock::new(members),
            map: RwLock::new(map),
            rebalancing: RwLock::new(None),
            next_version: AtomicU64::new(max_version.saturating_add(1).max(1)),
            membership_lock: Mutex::new(()),
            routing_gate: RwLock::new(()),
            allow_degraded_writes: AtomicBool::new(false),
        }))
    }

    pub fn config(&self) -> ShardConfig {
        self.config
    }

    /// Allow (or forbid) acknowledging writes that reach fewer
    /// than a majority of owners. Default: forbidden. Enabling it
    /// trades durability for availability explicitly: an acked
    /// degraded write may exist on a single owner and be lost if
    /// that owner is lost before anti-entropy.
    pub fn set_allow_degraded_writes(&self, allow: bool) {
        self.allow_degraded_writes.store(allow, Ordering::SeqCst);
    }

    pub fn allow_degraded_writes(&self) -> bool {
        self.allow_degraded_writes.load(Ordering::SeqCst)
    }

    pub fn shard_of(&self, key: &str) -> u32 {
        (hash64(key.as_bytes()) % self.config.num_shards as u64) as u32
    }

    pub fn shard_map(&self) -> ShardMap {
        self.map.read().unwrap().clone()
    }

    pub fn epoch(&self) -> u64 {
        self.map.read().unwrap().epoch
    }

    pub fn members(&self) -> Vec<NodeId> {
        self.members.read().unwrap().clone()
    }

    pub fn node(&self, id: &str) -> Option<Arc<Node>> {
        self.nodes.read().unwrap().get(id).cloned()
    }

    /// Routing: shard + owners for a key under the current map.
    pub fn route(&self, key: &str) -> (u32, Vec<NodeId>) {
        let shard = self.shard_of(key);
        let map = self.map.read().unwrap();
        (shard, map.assignment(shard).owners.clone())
    }

    /// Owner sets a write must reach right now: current owners, plus
    /// (during rebalance) the incoming owners — the dual-write set.
    /// Returns (epoch to stamp, owner ids).
    fn write_targets(&self, shard: u32) -> (u64, Vec<NodeId>) {
        let rebalancing = self.rebalancing.read().unwrap();
        if let Some(r) = rebalancing.as_ref() {
            let mut owners = r.old_map.assignment(shard).owners.clone();
            for owner in &r.new_map.assignment(shard).owners {
                if !owners.contains(owner) {
                    owners.push(owner.clone());
                }
            }
            (r.new_map.epoch, owners)
        } else {
            let map = self.map.read().unwrap();
            (map.epoch, map.assignment(shard).owners.clone())
        }
    }

    fn live_nodes(&self, ids: &[NodeId]) -> Vec<Arc<Node>> {
        let nodes = self.nodes.read().unwrap();
        ids.iter()
            .filter_map(|id| nodes.get(id).cloned())
            .filter(|n| n.is_alive())
            .collect()
    }

    /// Write a record: synchronous to every live owner (primary +
    /// replicas, dual-write set during rebalance). If the primary is
    /// down, the first live replica acts as primary (promotion);
    /// the write fails only when no owner is live.
    pub fn put(&self, key: &str, value: &[u8]) -> Result<u64> {
        self.put_inner(key, value, false, None)
    }

    /// Write stamped with a caller-supplied epoch — the stale-map
    /// writer path. Rejected by node fencing when `epoch` is behind.
    pub fn put_with_epoch(&self, key: &str, value: &[u8], epoch: u64) -> Result<u64> {
        self.put_inner(key, value, false, Some(epoch))
    }

    pub fn delete(&self, key: &str) -> Result<u64> {
        self.put_inner(key, &[], true, None)
    }

    fn put_inner(
        &self,
        key: &str,
        value: &[u8],
        deleted: bool,
        epoch_override: Option<u64>,
    ) -> Result<u64> {
        // Hold the routing gate for the whole write so rebalance
        // cutover/cleanup cannot interleave with target resolution
        // and application (see `routing_gate`).
        let _gate = self.routing_gate.read().unwrap();
        let shard = self.shard_of(key);
        let mut version = self.next_version.fetch_add(1, Ordering::SeqCst);
        // A rebalance opening its dual-write window fences incoming
        // owners to the new epoch; a write that resolved targets
        // just before that can then be rejected by some targets
        // mid-apply. Never acknowledge such a partial write:
        // re-resolve targets/epoch and re-apply the same version
        // (version-checked upserts make re-application idempotent)
        // until every live target accepts, or the attempt bound is
        // hit. Caller-stamped epochs (stale-writer path) are not
        // retried — fencing rejection is the point there.
        let max_attempts = if epoch_override.is_some() { 1 } else { 64 };
        let mut last_err = None;
        for _attempt in 0..max_attempts {
            let (map_epoch, owners) = self.write_targets(shard);
            let epoch = epoch_override.unwrap_or(map_epoch);
            let targets = self.live_nodes(&owners);
            if targets.is_empty() {
                return Err(VaziError::new(
                    ErrorCode::ProtocolError,
                    format!(
                        "shard {shard} unavailable: no live owner among {owners:?} \
                         (replication_factor={})",
                        self.config.replication_factor
                    ),
                ));
            }
            let record = Record {
                key: key.to_string(),
                value: value.to_vec(),
                version,
                epoch,
                deleted,
            };
            if epoch_override.is_some() {
                // Stale-writer path: reject before landing anywhere.
                for node in &targets {
                    node.check_epoch(epoch)?;
                }
            }
            let mut applied = 0usize;
            let mut attempt_err = None;
            let mut version_rejected: Option<Record> = None;
            for node in &targets {
                match node.put_record(&record) {
                    Ok(true) => applied += 1,
                    Ok(false) => {
                        // Node already holds this version or a
                        // newer one. Identical record = idempotent
                        // ack; anything else means our version
                        // counter is behind the data and acking
                        // would silently drop this write.
                        match node.get_record(key) {
                            Ok(Some(existing))
                                if existing.version == version
                                    && existing.value == record.value
                                    && existing.deleted == record.deleted =>
                            {
                                applied += 1;
                            }
                            Ok(Some(existing)) => version_rejected = Some(existing),
                            Ok(None) => {
                                attempt_err = Some(VaziError::new(
                                    ErrorCode::Internal,
                                    "put_record rejected but no existing record found",
                                ));
                            }
                            Err(e) => attempt_err = Some(e),
                        }
                    }
                    Err(e) => attempt_err = Some(e),
                }
            }
            if let Some(existing) = version_rejected {
                if epoch_override.is_some() {
                    return Err(VaziError::new(
                        ErrorCode::SchemaConflict,
                        format!(
                            "write to {key:?} rejected: owners already hold version {}                              (>= stamped version {version}); not acknowledged",
                            existing.version
                        ),
                    ));
                }
                // Self-heal the counter above the stored version
                // and retry the whole write with a fresh version.
                self.next_version
                    .fetch_max(existing.version.saturating_add(1), Ordering::SeqCst);
                version = self.next_version.fetch_add(1, Ordering::SeqCst);
                last_err = Some(VaziError::new(
                    ErrorCode::SchemaConflict,
                    format!(
                        "write to {key:?} version-rejected by existing version {}; retrying",
                        existing.version
                    ),
                ));
                continue;
            }
            // Quorum: ack only when a majority of the owner set
            // applied (unless degraded writes were explicitly
            // opted into). A quorum-failed write may already have
            // applied on some owners and can become visible —
            // error means "not acknowledged", not "absent".
            let majority = owners.len() / 2 + 1;
            if attempt_err.is_none()
                && applied == targets.len()
                && (self.allow_degraded_writes() || applied >= majority)
            {
                return Ok(version);
            }
            if attempt_err.is_none() && !self.allow_degraded_writes() && applied < majority {
                return Err(VaziError::new(
                    ErrorCode::Io,
                    format!(
                        "shard {shard} write not acknowledged: {applied} of {} owners                          applied, majority is {majority} (enable degraded writes                          explicitly to ack below quorum)",
                        owners.len()
                    ),
                ));
            }
            last_err = attempt_err;
        }
        Err(last_err
            .unwrap_or_else(|| VaziError::new(ErrorCode::ProtocolError, "write reached no owner")))
    }

    /// Read: consult live owners (old ∪ new during rebalance), return
    /// the highest-version record; read-repair owners that are behind.
    pub fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        // Read-repair writes back to owners, so reads take the gate
        // too: repair must not resurrect rows on a node cleanup is
        // about to (or just did) strip of the shard.
        let _gate = self.routing_gate.read().unwrap();
        let shard = self.shard_of(key);
        let (_, owners) = self.write_targets(shard);
        let targets = self.live_nodes(&owners);
        if targets.is_empty() {
            return Err(VaziError::new(
                ErrorCode::ProtocolError,
                format!("shard {shard} unavailable: no live owner among {owners:?}"),
            ));
        }
        let mut best: Option<Record> = None;
        for node in &targets {
            if let Some(rec) = node.get_record(key)? {
                if best
                    .as_ref()
                    .map(|b| rec.version > b.version)
                    .unwrap_or(true)
                {
                    best = Some(rec);
                }
            }
        }
        let Some(best) = best else {
            return Ok(None);
        };
        // Read repair (best effort): bring lagging owners current.
        for node in &targets {
            let _ = node.put_record(&best);
        }
        if best.deleted {
            Ok(None)
        } else {
            Ok(Some(best.value))
        }
    }

    // ---- membership / rebalancing ------------------------------------

    fn plan_for_members(&self, members_after: Vec<NodeId>) -> RebalancePlan {
        let old_map = self.map.read().unwrap().clone();
        let new_map = ShardMap::build(old_map.epoch + 1, &self.config, &members_after);
        let moves = old_map
            .assignments
            .iter()
            .zip(new_map.assignments.iter())
            .filter(|(a, b)| a.owners != b.owners)
            .map(|(a, b)| ShardMove {
                shard: a.shard,
                from: a.owners.clone(),
                to: b.owners.clone(),
                added: b
                    .owners
                    .iter()
                    .filter(|o| !a.owners.contains(o))
                    .cloned()
                    .collect(),
                removed: a
                    .owners
                    .iter()
                    .filter(|o| !b.owners.contains(o))
                    .cloned()
                    .collect(),
                primary_changed: a.primary() != b.primary(),
            })
            .collect();
        RebalancePlan {
            from_epoch: old_map.epoch,
            to_epoch: new_map.epoch,
            moves,
            new_map,
            members_after,
        }
    }

    /// Plan (without executing) adding a node id to the ring.
    pub fn plan_add_node(&self, id: &str) -> Result<RebalancePlan> {
        let mut members = self.members();
        if members.iter().any(|m| m == id) {
            return Err(VaziError::invalid(format!("node {id:?} already a member")));
        }
        members.push(id.to_string());
        members.sort();
        Ok(self.plan_for_members(members))
    }

    /// Plan (without executing) removing a node id from the ring.
    pub fn plan_remove_node(&self, id: &str) -> Result<RebalancePlan> {
        let members: Vec<NodeId> = self.members().into_iter().filter(|m| m != id).collect();
        if members.len() == self.members().len() {
            return Err(VaziError::invalid(format!("node {id:?} is not a member")));
        }
        if members.is_empty() {
            return Err(VaziError::invalid("cannot remove the last node"));
        }
        Ok(self.plan_for_members(members))
    }

    /// Execute a plan online: dual-write window → copy → cutover →
    /// fence → cleanup. `progress` is called after each shard copy
    /// with (shard, done, total); the cluster keeps serving reads and
    /// writes throughout (the hook itself may write — that is exactly
    /// the no-lost-writes proof). No cluster lock is held across the
    /// hook.
    pub fn execute_rebalance(
        &self,
        plan: RebalancePlan,
        progress: &mut dyn FnMut(u32, usize, usize),
    ) -> Result<()> {
        let _guard = self.membership_lock.lock().unwrap();
        let old_map = self.map.read().unwrap().clone();
        if old_map.epoch != plan.from_epoch {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                format!(
                    "rebalance plan is stale: planned from epoch {}, current epoch {}",
                    plan.from_epoch, old_map.epoch
                ),
            ));
        }
        // 1. Dual-write window opens. From here, writes reach old ∪ new
        //    owners stamped with the new epoch.
        {
            let mut rebalancing = self.rebalancing.write().unwrap();
            *rebalancing = Some(Rebalancing {
                old_map: old_map.clone(),
                new_map: plan.new_map.clone(),
            });
        }
        // Fence incoming owners to the new epoch immediately so a
        // stale writer cannot sneak a pre-rebalance write onto them.
        for id in &plan.members_after {
            if let Some(node) = self.node(id) {
                node.fence(plan.to_epoch);
            }
        }

        // 2. Copy each moved shard's rows to its added owners.
        let total = plan.moves.len();
        for (i, mv) in plan.moves.iter().enumerate() {
            if !mv.added.is_empty() {
                // Source: first live old owner (fallback: any live new
                // owner that already has data, e.g. dual-written).
                let sources = self.live_nodes(&mv.from);
                // Newest version per key across ALL live sources:
                // first-seen would copy a stale version over (or
                // instead of) the newest when owners diverge.
                let mut newest: HashMap<String, Record> = HashMap::new();
                for source in &sources {
                    for rec in source.scan()? {
                        if self.shard_of(&rec.key) != mv.shard {
                            continue;
                        }
                        let entry = newest.entry(rec.key.clone()).or_insert_with(|| rec.clone());
                        if rec.version > entry.version {
                            *entry = rec;
                        }
                    }
                }
                let rows: Vec<Record> = newest.into_values().collect();
                // Rows dual-written during the window may exist only on
                // a new owner with a higher version; the version check
                // in put_record keeps the newest either way.
                for target_id in &mv.added {
                    if let Some(target) = self.node(target_id) {
                        if target.is_alive() {
                            for rec in &rows {
                                let mut rec = rec.clone();
                                rec.epoch = plan.to_epoch;
                                target.put_record(&rec)?;
                            }
                        }
                    }
                }
            }
            progress(mv.shard, i + 1, total);
        }

        // 3. Cutover under the routing gate's write side: in-flight
        //    puts/gets drain first, then publish the new map, close
        //    the dual-write window, fence everyone (including
        //    departing nodes, so a partitioned ex-owner rejects stale
        //    writes), run a final catch-up copy, and clean up — all
        //    with no writer able to interleave. The catch-up copy is
        //    what closes the race where a write that resolved old
        //    owners before the window opened landed after phase 2's
        //    scan of its shard: it is now guaranteed visible on an
        //    old owner and merged (newest version wins) onto the
        //    added owners before cleanup can delete it anywhere.
        let _gate = self.routing_gate.write().unwrap();
        {
            let mut map = self.map.write().unwrap();
            *map = plan.new_map.clone();
        }
        {
            let mut members = self.members.write().unwrap();
            *members = plan.members_after.clone();
        }
        {
            let mut rebalancing = self.rebalancing.write().unwrap();
            *rebalancing = None;
        }
        {
            let nodes = self.nodes.read().unwrap();
            for node in nodes.values() {
                node.fence(plan.to_epoch);
            }
        }
        for mv in &plan.moves {
            if mv.added.is_empty() {
                continue;
            }
            let mut newest: HashMap<String, Record> = HashMap::new();
            let mut source_ids = mv.from.clone();
            for id in &mv.to {
                if !source_ids.contains(id) {
                    source_ids.push(id.clone());
                }
            }
            for source in self.live_nodes(&source_ids) {
                for rec in source.scan()? {
                    if self.shard_of(&rec.key) != mv.shard {
                        continue;
                    }
                    let entry = newest.entry(rec.key.clone()).or_insert_with(|| rec.clone());
                    if rec.version > entry.version {
                        *entry = rec;
                    }
                }
            }
            for target_id in &mv.added {
                if let Some(target) = self.node(target_id) {
                    if target.is_alive() {
                        for rec in newest.values() {
                            let mut rec = rec.clone();
                            rec.epoch = plan.to_epoch;
                            target.put_record(&rec)?;
                        }
                    }
                }
            }
        }

        // 4. Cleanup: drop rows from nodes that no longer own the
        //    shard (only after cutover + catch-up, still under the
        //    gate, so no read can miss them and no write can
        //    resurrect them).
        for mv in &plan.moves {
            for removed_id in &mv.removed {
                if let Some(node) = self.node(removed_id) {
                    if node.is_alive() {
                        for rec in node.scan()? {
                            if self.shard_of(&rec.key) != mv.shard {
                                continue;
                            }
                            // Never delete the newest copy: a
                            // current owner must hold >= this
                            // version first. If none does (e.g.
                            // the only newest copy sat on a source
                            // that was down during copy), merge it
                            // onto the live current owners and
                            // require success before deleting; if
                            // no current owner is live, abort and
                            // leave the record in place.
                            let current = self.live_nodes(&mv.to);
                            let mut held = false;
                            for owner in &current {
                                if let Some(existing) = owner.get_record(&rec.key)? {
                                    if existing.version >= rec.version {
                                        held = true;
                                        break;
                                    }
                                }
                            }
                            if !held {
                                if current.is_empty() {
                                    return Err(VaziError::new(
                                        ErrorCode::Io,
                                        format!(
                                            "cleanup of shard {} aborted: key {:?} newest                                              version {} exists only on removed owner                                              {removed_id} and no current owner is live;                                              record left in place",
                                            mv.shard, rec.key, rec.version
                                        ),
                                    ));
                                }
                                let mut merged = rec.clone();
                                merged.epoch = plan.to_epoch;
                                for owner in &current {
                                    owner.put_record(&merged)?;
                                }
                            }
                            node.delete_key(&rec.key)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Add a node online: open/register it, plan, rebalance. Writes
    /// continue throughout (dual-write).
    pub fn add_node(&self, node: Arc<Node>) -> Result<RebalancePlan> {
        let plan = self.plan_add_node(&node.id)?;
        {
            let mut nodes = self.nodes.write().unwrap();
            nodes.insert(node.id.clone(), node);
        }
        let executed = plan.clone();
        self.execute_rebalance(plan, &mut |_, _, _| {})?;
        Ok(executed)
    }

    /// Add a node with a progress hook (see `execute_rebalance`).
    pub fn add_node_with_hook(
        &self,
        node: Arc<Node>,
        progress: &mut dyn FnMut(u32, usize, usize),
    ) -> Result<RebalancePlan> {
        let plan = self.plan_add_node(&node.id)?;
        {
            let mut nodes = self.nodes.write().unwrap();
            nodes.insert(node.id.clone(), node);
        }
        let executed = plan.clone();
        self.execute_rebalance(plan, progress)?;
        Ok(executed)
    }

    /// Remove a node online: rebalance its shards onto the remaining
    /// members first, then drop it from the registry. The node's
    /// directory is left on disk (fenced at the new epoch).
    pub fn remove_node(&self, id: &str) -> Result<RebalancePlan> {
        let plan = self.plan_remove_node(id)?;
        let executed = plan.clone();
        self.execute_rebalance(plan, &mut |_, _, _| {})?;
        self.nodes.write().unwrap().remove(id);
        Ok(executed)
    }

    // ---- failure / recovery ------------------------------------------

    /// Mark a node down (crash/partition stand-in). Placement is
    /// unchanged; live replicas are promoted for reads/writes.
    pub fn fail_node(&self, id: &str) -> Result<()> {
        let node = self
            .node(id)
            .ok_or_else(|| VaziError::invalid(format!("unknown node {id:?}")))?;
        node.alive.store(false, Ordering::SeqCst);
        Ok(())
    }

    /// Bring a node back: anti-entropy sync of every shard it owns
    /// from the live owners (newest version wins), then mark alive.
    /// Returns records repaired.
    pub fn recover_node(&self, id: &str) -> Result<usize> {
        let node = self
            .node(id)
            .ok_or_else(|| VaziError::invalid(format!("unknown node {id:?}")))?;
        let map = self.shard_map();
        // Fence before anti-entropy so merged records stamped with
        // the current epoch are accepted even after many epochs
        // passed while the node was down.
        node.fence(map.epoch);
        let mut repaired = 0usize;
        for assignment in &map.assignments {
            if !assignment.owners.iter().any(|o| o == id) {
                continue;
            }
            // Newest record per key across live co-owners.
            let mut newest: HashMap<String, Record> = HashMap::new();
            for owner in &assignment.owners {
                if owner == id {
                    continue;
                }
                if let Some(peer) = self.node(owner) {
                    if peer.is_alive() {
                        for rec in peer.scan()? {
                            if self.shard_of(&rec.key) != assignment.shard {
                                continue;
                            }
                            let entry =
                                newest.entry(rec.key.clone()).or_insert_with(|| rec.clone());
                            if rec.version > entry.version {
                                *entry = rec;
                            }
                        }
                    }
                }
            }
            for rec in newest.values() {
                let mut rec = rec.clone();
                rec.epoch = map.epoch;
                if node.put_record(&rec)? {
                    repaired += 1;
                }
            }
        }
        node.fence(map.epoch);
        node.alive.store(true, Ordering::SeqCst);
        Ok(repaired)
    }

    /// Consistency check: every live owner of every shard holds the
    /// same newest version of each key routed to it, and no node
    /// holds keys for shards it does not own. Returns problems found
    /// (empty = consistent).
    pub fn verify(&self) -> Result<Vec<String>> {
        let map = self.shard_map();
        let mut problems = Vec::new();
        // key -> (version, set of holders)
        let mut holders: HashMap<String, (u64, BTreeSet<NodeId>)> = HashMap::new();
        let nodes = self.nodes.read().unwrap();
        for (id, node) in nodes.iter() {
            if !node.is_alive() {
                continue;
            }
            for rec in node.scan()? {
                let shard = self.shard_of(&rec.key);
                if !map.assignment(shard).owners.contains(id) {
                    problems.push(format!(
                        "node {id} holds key {:?} of shard {shard} it does not own",
                        rec.key
                    ));
                }
                let entry = holders
                    .entry(rec.key.clone())
                    .or_insert((rec.version, BTreeSet::new()));
                if rec.version > entry.0 {
                    entry.0 = rec.version;
                    entry.1.clear();
                }
                if rec.version == entry.0 {
                    entry.1.insert(id.clone());
                }
            }
        }
        for (key, (_version, held_by)) in &holders {
            let shard = self.shard_of(key);
            for owner in &map.assignment(shard).owners {
                if let Some(node) = nodes.get(owner) {
                    if node.is_alive() && !held_by.contains(owner) {
                        problems.push(format!(
                            "key {key:?} (shard {shard}) missing/stale on owner {owner}"
                        ));
                    }
                }
            }
        }
        Ok(problems)
    }

    /// Live-owner count per shard vs configured RF (placement audit).
    pub fn placement_report(&self) -> Vec<(u32, Vec<NodeId>, usize)> {
        let map = self.shard_map();
        map.assignments
            .iter()
            .map(|a| {
                let live = self.live_nodes(&a.owners).len();
                (a.shard, a.owners.clone(), live)
            })
            .collect()
    }
}
