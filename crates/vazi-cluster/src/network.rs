//! Network sharding coordinator (phase 3, WP-6): the same routing,
//! replication, online-rebalance and epoch-fencing semantics as the
//! local [`Cluster`](crate::Cluster), but owners are independent
//! shard-node processes/threads reached over TCP RPC
//! ([`RemoteShardNode`]), and the shard map is persistent on the
//! coordinator's disk ([`ShardMapStore`]) so its epoch is monotonic
//! across coordinator restarts.
//!
//! Semantics, mirroring the local layer where it matters:
//! * A key routes by `hash(key) % num_shards` to the shard's owners
//!   (primary + replicas) under the current map epoch; every write is
//!   stamped with that epoch and synchronously applied to every
//!   reachable owner.
//! * An owner that is *unreachable* (transport failure) is skipped
//!   and reported in [`PutReport::unavailable`] — by default the
//!   write is acked only if a **majority of its owner set** applied
//!   it (RF=2: both owners; RF=3: two). Acking below quorum
//!   requires the explicit `allow_degraded_writes` opt-in. A
//!   quorum-failed write may already have applied on some owners
//!   and can become visible: error means "not acknowledged", not
//!   "absent". An owner that answers
//!   with an application error (above all: stale-epoch fencing,
//!   meaning this coordinator's map is behind) hard-fails the write:
//!   acking it would be split-brain.
//! * Reads consult every reachable owner, return the newest
//!   version, and read-repair laggards. If no owner is reachable the
//!   read is a clear error, never a fabricated "not found"; if some
//!   owner is unreachable and reachable owners hold nothing, absence
//!   cannot be confirmed and that is an error too, not `None`.
//! * Rebalance (add/remove node) runs the local layer's four phases
//!   over the network — dual-write window → chunked, version-checked
//!   copy → cutover + fence → cleanup — with the intent persisted
//!   before the window opens, so a coordinator crash mid-rebalance
//!   resumes (automatically at bootstrap by default) instead of
//!   leaving placement ambiguous. Rebalance requires every involved
//!   node reachable up front; it aborts with a clear error rather
//!   than moving a shard away from an unreachable only-copy.
//!
//! Honest limits: one coordinator (the map is locally persistent,
//! not Raft-replicated — see [`crate::map`]); plaintext TCP with an
//! optional shared secret, or mutual TLS when
//! [`NetworkClusterOptions::tls`] is configured (see
//! [`crate::remote`] / [`crate::tls`]); synchronous
//! replication to reachable owners with majority-quorum acks by
//! default (degraded ack is opt-in); records
//! are key→bytes (SQL routing is WP-7). Proof level: loopback /
//! multiple processes on one host.

use crate::map::{
    plan_rebalance, validate_persistable, MemberAddr, PendingRebalance, PersistedShardMap,
    ShardMapStore,
};
use crate::remote::{RemoteShardNode, ShardNode};
use crate::tls::{ClusterClientTls, ClusterTlsConfig};
use crate::{hash64, NodeId, RebalancePlan, Record, ShardConfig, ShardMap};
use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use vazi_core::{ErrorCode, Result, VaziError};

/// Records per scan page during rebalance copy / anti-entropy /
/// verify. Bounds frame size and memory on both sides; a shard copy
/// streams page by page instead of materialising the shard.
const COPY_PAGE: usize = 128;

/// Versions reserved (and persisted as the floor) per block.
const VERSION_RESERVE_BLOCK: u64 = 1 << 20;

/// Coordinator options.
#[derive(Debug, Clone)]
pub struct NetworkClusterOptions {
    /// Shared secret presented to every shard node (must match the
    /// nodes' configured secret).
    pub secret: Option<String>,
    /// Per-RPC connect/IO timeout.
    pub rpc_timeout: Duration,
    /// At bootstrap, automatically finish a persisted pending
    /// rebalance before serving. Default true; disabling it leaves
    /// the cluster refusing writes with a clear "resume required"
    /// error until [`NetworkCluster::resume_pending_rebalance`].
    pub resume_pending_on_bootstrap: bool,
    /// Acknowledge writes that reach fewer than a majority of
    /// owners. Default false: below-quorum writes error instead
    /// of acking on a single surviving replica. Enabling trades
    /// durability for availability explicitly.
    pub allow_degraded_writes: bool,
    /// mTLS for the KV shard channel (all-or-none CA/cert/key;
    /// build via [`ClusterTlsConfig::from_parts`] / `from_env`).
    /// `None` = plaintext exactly as before. When set, every shard
    /// node must present a certificate chaining to the CA (verified
    /// against the dialed host, or `server_name` when overridden)
    /// and the coordinator presents its client certificate; nodes
    /// must be started with the matching mTLS configuration. The
    /// shared secret, when also set, stays as an additional gate.
    /// Unreadable/invalid files fail bootstrap before serving.
    pub tls: Option<ClusterTlsConfig>,
}

impl Default for NetworkClusterOptions {
    fn default() -> Self {
        Self {
            secret: None,
            rpc_timeout: Duration::from_secs(5),
            resume_pending_on_bootstrap: true,
            allow_degraded_writes: false,
            tls: None,
        }
    }
}

/// Outcome of a write: which owners acked, which were unreachable
/// (degraded replication — those owners need `recover_node` or will
/// be read-repaired / anti-entropied later).
#[derive(Debug, Clone)]
pub struct PutReport {
    pub version: u64,
    pub shard: u32,
    pub acked: Vec<NodeId>,
    pub unavailable: Vec<(NodeId, String)>,
}

struct Rebalancing {
    old_map: ShardMap,
    new_map: ShardMap,
}

pub struct NetworkCluster {
    config: ShardConfig,
    store: ShardMapStore,
    options: NetworkClusterOptions,
    /// id -> client stub for every known node (members plus, during
    /// a remove, the departing node until cleanup finishes).
    remotes: RwLock<HashMap<NodeId, Arc<RemoteShardNode>>>,
    members: RwLock<Vec<MemberAddr>>,
    map: RwLock<ShardMap>,
    rebalancing: RwLock<Option<Rebalancing>>,
    /// Persisted intent not yet executed in this coordinator
    /// lifetime (only when bootstrap resume was disabled, or a
    /// resume attempt failed). Writes refuse while this is set.
    pending: RwLock<Option<PendingRebalance>>,
    next_version: AtomicU64,
    /// Highest version covered by the persisted version-floor
    /// reservation; crossing it persists a new reservation block.
    version_reserved_until: AtomicU64,
    membership_lock: Mutex<()>,
    /// Same routing gate as the local cluster: puts/gets hold the
    /// read side; cutover + catch-up + cleanup hold the write side.
    routing_gate: RwLock<()>,
    /// Highest epoch this coordinator has confirmed each node fenced
    /// to; first contact per node re-checks (a node that was down
    /// during a cutover gets fenced before it serves new writes).
    fence_confirmed: RwLock<HashMap<NodeId, u64>>,
    /// Loaded mTLS client state shared by every stub (including
    /// nodes registered later by add_node); `None` = plaintext.
    client_tls: Option<Arc<ClusterClientTls>>,
}

impl NetworkCluster {
    /// Bootstrap (or restart) a network cluster.
    ///
    /// * First bootstrap (no persisted map in `coordinator_dir`):
    ///   builds the epoch-1 map over `members`, persists it, and
    ///   fences every member. Every member must be reachable and
    ///   report its expected id — starting with an unfenced or
    ///   misidentified owner would be unsafe, so it is an error.
    /// * Restart (persisted map exists): the persisted placement and
    ///   epoch win. `config` must match the persisted config and
    ///   `members` must name the same node ids (addresses may be
    ///   refreshed); membership changes go through
    ///   `add_node`/`remove_node` so they rebalance. Members are
    ///   *not* required reachable at restart — shards whose owners
    ///   are all down error clearly per operation — but a pending
    ///   rebalance is resumed first (default), which does require
    ///   the involved nodes.
    pub fn bootstrap(
        config: ShardConfig,
        members: Vec<MemberAddr>,
        coordinator_dir: &Path,
        options: NetworkClusterOptions,
    ) -> Result<Arc<NetworkCluster>> {
        if config.num_shards == 0 || config.replication_factor == 0 || config.virtual_nodes == 0 {
            return Err(VaziError::invalid(
                "num_shards, replication_factor and virtual_nodes must all be >= 1",
            ));
        }
        if members.is_empty() {
            return Err(VaziError::invalid("cluster needs at least one node"));
        }
        validate_persistable(&members)?;
        // Load mTLS material up front: unreadable/invalid
        // CA/cert/key fails bootstrap before any map state is
        // persisted or any node is contacted — never a silent
        // plaintext fallback.
        let client_tls: Option<Arc<ClusterClientTls>> = match &options.tls {
            Some(cfg) => Some(Arc::new(ClusterClientTls::load(cfg)?)),
            None => None,
        };
        let mut sorted = members.clone();
        sorted.sort_by(|a, b| a.id.cmp(&b.id));
        let store = ShardMapStore::new(coordinator_dir)?;

        let (config, members, map, fresh) = match store.load()? {
            None => {
                let ids: Vec<NodeId> = sorted.iter().map(|m| m.id.clone()).collect();
                let map = ShardMap::build(1, &config, &ids);
                store.save(&PersistedShardMap {
                    config,
                    members: sorted.clone(),
                    map: map.clone(),
                })?;
                (config, sorted, map, true)
            }
            Some(persisted) => {
                if persisted.config.num_shards != config.num_shards
                    || persisted.config.replication_factor != config.replication_factor
                    || persisted.config.virtual_nodes != config.virtual_nodes
                {
                    return Err(VaziError::invalid(format!(
                        "shard config {:?} does not match the persisted map's config {:?} \
                         in {}; refusing to reinterpret placement",
                        config,
                        persisted.config,
                        coordinator_dir.display()
                    )));
                }
                let persisted_ids: BTreeSet<&str> =
                    persisted.members.iter().map(|m| m.id.as_str()).collect();
                let given_ids: BTreeSet<&str> = sorted.iter().map(|m| m.id.as_str()).collect();
                if persisted_ids != given_ids {
                    return Err(VaziError::invalid(format!(
                        "members {given_ids:?} do not match persisted members \
                         {persisted_ids:?}; use add_node/remove_node so membership \
                         changes rebalance instead of silently reinterpreting the map"
                    )));
                }
                // Address refresh at the same epoch/assignments.
                if persisted.members != sorted {
                    store.save(&PersistedShardMap {
                        config: persisted.config,
                        members: sorted.clone(),
                        map: persisted.map.clone(),
                    })?;
                }
                (persisted.config, sorted, persisted.map, false)
            }
        };

        let remotes: HashMap<NodeId, Arc<RemoteShardNode>> = members
            .iter()
            .map(|m| {
                let stub = RemoteShardNode::new(
                    m.id.clone(),
                    m.addr.clone(),
                    options.secret.clone(),
                    options.rpc_timeout,
                );
                let stub = match &client_tls {
                    Some(tls) => stub.with_loaded_tls(tls.clone()),
                    None => stub,
                };
                (m.id.clone(), Arc::new(stub))
            })
            .collect();

        // Version seed: wall-clock based, but never at or below
        // the persisted reservation floor — a restart with a
        // rolled-back clock must not reissue versions nodes hold.
        // Reserve a block ahead and persist it before serving.
        let floor = store.load_version_floor()?;
        let seed = seed_version().max(floor.saturating_add(1)).max(1);
        let reserved_until = seed.saturating_add(VERSION_RESERVE_BLOCK);
        store.save_version_floor(reserved_until)?;

        let cluster = Arc::new(NetworkCluster {
            config,
            store,
            options,
            remotes: RwLock::new(remotes),
            members: RwLock::new(members),
            map: RwLock::new(map),
            rebalancing: RwLock::new(None),
            pending: RwLock::new(None),
            next_version: AtomicU64::new(seed),
            version_reserved_until: AtomicU64::new(reserved_until),
            membership_lock: Mutex::new(()),
            routing_gate: RwLock::new(()),
            fence_confirmed: RwLock::new(HashMap::new()),
            client_tls,
        });

        if fresh {
            // Fence + identity-check every member before serving.
            for member in cluster.members() {
                let remote = cluster.remote(&member.id).unwrap();
                remote.hello().map_err(|e| {
                    VaziError::new(
                        e.code,
                        format!(
                            "bootstrap requires every shard node reachable: {}",
                            e.message
                        ),
                    )
                })?;
                remote.fence(1)?;
                cluster.confirm_fence(&member.id, 1);
            }
        }

        if let Some(pending) = cluster.store.load_pending()? {
            *cluster.pending.write().unwrap() = Some(pending);
            if cluster.options.resume_pending_on_bootstrap {
                cluster.resume_pending_rebalance(&mut |_, _, _| {})?;
            }
        }
        Ok(cluster)
    }

    // ---- inspection ---------------------------------------------------

    pub fn config(&self) -> ShardConfig {
        self.config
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

    pub fn members(&self) -> Vec<MemberAddr> {
        self.members.read().unwrap().clone()
    }

    pub fn pending_rebalance(&self) -> Option<PendingRebalance> {
        self.pending.read().unwrap().clone()
    }

    /// Routing: shard + owners for a key under the current map.
    pub fn route(&self, key: &str) -> (u32, Vec<NodeId>) {
        let shard = self.shard_of(key);
        let map = self.map.read().unwrap();
        (shard, map.assignment(shard).owners.clone())
    }

    fn remote(&self, id: &str) -> Option<Arc<RemoteShardNode>> {
        self.remotes.read().unwrap().get(id).cloned()
    }

    fn confirm_fence(&self, id: &str, epoch: u64) {
        let mut confirmed = self.fence_confirmed.write().unwrap();
        let entry = confirmed.entry(id.to_string()).or_insert(0);
        *entry = (*entry).max(epoch);
    }

    /// Before first write/read contact with a node at `epoch` in
    /// this coordinator lifetime, make sure the node is fenced to at
    /// least `epoch` (it may have been down during the cutover that
    /// raised the epoch; serving it unfenced would let a stale
    /// writer land on it). Unreachable nodes are reported by the
    /// caller path, not here.
    fn ensure_fenced(&self, remote: &RemoteShardNode, epoch: u64) -> Result<()> {
        {
            let confirmed = self.fence_confirmed.read().unwrap();
            if confirmed.get(remote.id()).copied().unwrap_or(0) >= epoch {
                return Ok(());
            }
        }
        let status = remote.hello()?;
        if status.fenced_epoch < epoch {
            remote.fence(epoch)?;
        }
        self.confirm_fence(remote.id(), epoch);
        Ok(())
    }

    fn check_no_pending(&self) -> Result<()> {
        if let Some(pending) = self.pending.read().unwrap().as_ref() {
            // A pending rebalance being executed right now (dual-
            // write window open in this lifetime) is fine; one that
            // only exists on disk must be resumed before writes,
            // because nodes may already be fenced to its epoch.
            if self.rebalancing.read().unwrap().is_none() {
                return Err(VaziError::new(
                    ErrorCode::SchemaConflict,
                    format!(
                        "rebalance from epoch {} to {} is pending (coordinator crashed \
                         or resume was deferred); call resume_pending_rebalance before \
                         writing — nodes may already be fenced to epoch {}",
                        pending.from_epoch, pending.to_epoch, pending.to_epoch
                    ),
                ));
            }
        }
        Ok(())
    }

    // ---- data path ------------------------------------------------------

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

    pub fn put(&self, key: &str, value: &[u8]) -> Result<u64> {
        Ok(self.put_detailed(key, value)?.version)
    }

    pub fn delete(&self, key: &str) -> Result<u64> {
        Ok(self.put_inner(key, &[], true, None)?.version)
    }

    /// Write stamped with a caller-supplied epoch — the stale-map
    /// writer path. Rejected by node fencing when `epoch` is behind.
    pub fn put_with_epoch(&self, key: &str, value: &[u8], epoch: u64) -> Result<u64> {
        Ok(self.put_inner(key, value, false, Some(epoch))?.version)
    }

    pub fn put_detailed(&self, key: &str, value: &[u8]) -> Result<PutReport> {
        self.put_inner(key, value, false, None)
    }

    fn put_inner(
        &self,
        key: &str,
        value: &[u8],
        deleted: bool,
        epoch_override: Option<u64>,
    ) -> Result<PutReport> {
        let _gate = self.routing_gate.read().unwrap();
        self.check_no_pending()?;
        let shard = self.shard_of(key);
        let mut version = self.next_version.fetch_add(1, Ordering::SeqCst);
        self.reserve_version_block(version)?;
        // Same retry discipline as the local cluster: a rebalance
        // opening its dual-write window can fence an owner past the
        // epoch a just-resolved write carries; re-resolve and
        // re-apply the same version (idempotent) rather than ack a
        // partial write. Caller-stamped epochs are never retried.
        let max_attempts = if epoch_override.is_some() { 1 } else { 64 };
        let mut last_err = None;
        for _attempt in 0..max_attempts {
            let (map_epoch, owners) = self.write_targets(shard);
            let epoch = epoch_override.unwrap_or(map_epoch);
            let record = Record {
                key: key.to_string(),
                value: value.to_vec(),
                version,
                epoch,
                deleted,
            };
            let mut acked = Vec::new();
            let mut unavailable = Vec::new();
            let mut hard_err = None;
            let mut version_rejected: Option<Record> = None;
            for owner in &owners {
                let Some(remote) = self.remote(owner) else {
                    unavailable.push((owner.clone(), "no address known".to_string()));
                    continue;
                };
                if epoch_override.is_none() {
                    if let Err(e) = self.ensure_fenced(&remote, epoch) {
                        if RemoteShardNode::is_unavailable(&e) {
                            unavailable.push((owner.clone(), e.message));
                            continue;
                        }
                        hard_err = Some(e);
                        continue;
                    }
                }
                match remote.put_record(&record) {
                    Ok(true) => acked.push(owner.clone()),
                    Ok(false) => {
                        // Owner already holds this/newer version:
                        // identical = idempotent ack, otherwise
                        // our counter is behind the data and acking
                        // would silently drop the write.
                        match remote.get_record(key) {
                            Ok(Some(existing))
                                if existing.version == version
                                    && existing.value == record.value
                                    && existing.deleted == record.deleted =>
                            {
                                acked.push(owner.clone());
                            }
                            Ok(Some(existing)) => {
                                version_rejected = Some(existing);
                            }
                            Ok(None) => {
                                hard_err = Some(VaziError::new(
                                    ErrorCode::Internal,
                                    "put_record rejected but no existing record found",
                                ));
                            }
                            Err(e) if RemoteShardNode::is_unavailable(&e) => {
                                unavailable.push((owner.clone(), e.message));
                            }
                            Err(e) => hard_err = Some(e),
                        }
                    }
                    Err(e) if RemoteShardNode::is_unavailable(&e) => {
                        unavailable.push((owner.clone(), e.message));
                    }
                    Err(e) => hard_err = Some(e),
                }
            }
            if let Some(existing) = version_rejected {
                if epoch_override.is_some() {
                    return Err(VaziError::new(
                        ErrorCode::SchemaConflict,
                        format!(
                            "write to {key:?} rejected: owners already hold version {} \
                             (>= stamped version {version}); not acknowledged",
                            existing.version
                        ),
                    ));
                }
                // Self-heal above the stored version and retry the
                // whole write with a fresh version.
                self.next_version
                    .fetch_max(existing.version.saturating_add(1), Ordering::SeqCst);
                version = self.next_version.fetch_add(1, Ordering::SeqCst);
                self.reserve_version_block(version)?;
                last_err = Some(VaziError::new(
                    ErrorCode::SchemaConflict,
                    format!(
                        "write to {key:?} version-rejected by existing version {}; retrying",
                        existing.version
                    ),
                ));
                continue;
            }
            if let Some(err) = hard_err {
                // An owner answered and refused (stale epoch, auth,
                // ...). If it is fencing and we are mid-rebalance
                // re-resolution may fix it; otherwise this
                // coordinator's map is behind and acking would be
                // split-brain — fail loudly.
                if epoch_override.is_none()
                    && err.code == ErrorCode::SchemaConflict
                    && self.rebalancing.read().unwrap().is_some()
                {
                    last_err = Some(err);
                    continue;
                }
                return Err(err);
            }
            let majority = owners.len() / 2 + 1;
            if acked.is_empty() || (!self.options.allow_degraded_writes && acked.len() < majority) {
                return Err(VaziError::new(
                    ErrorCode::Io,
                    format!(
                        "shard {shard} unavailable: {} of {} owners acked (majority \
                         {majority}) among {owners:?} ({}); write not acknowledged \
                         (it may have applied on the acking owners and can become \
                         visible)",
                        acked.len(),
                        owners.len(),
                        unavailable
                            .iter()
                            .map(|(id, why)| format!("{id}: {why}"))
                            .collect::<Vec<_>>()
                            .join("; ")
                    ),
                ));
            }
            return Ok(PutReport {
                version,
                shard,
                acked,
                unavailable,
            });
        }
        Err(last_err
            .unwrap_or_else(|| VaziError::new(ErrorCode::ProtocolError, "write reached no owner")))
    }

    /// Persist a new version-reservation block when `version`
    /// crosses the reserved range, so a later restart (even with
    /// a rolled-back clock) starts above every version issued.
    fn reserve_version_block(&self, version: u64) -> Result<()> {
        if version < self.version_reserved_until.load(Ordering::SeqCst) {
            return Ok(());
        }
        let reserved_until = version.saturating_add(VERSION_RESERVE_BLOCK);
        self.store.save_version_floor(reserved_until)?;
        self.version_reserved_until
            .fetch_max(reserved_until, Ordering::SeqCst);
        Ok(())
    }

    /// Read the newest version from reachable owners, with read
    /// repair. See module docs for the unavailable-owner rules:
    /// never a fabricated `None`.
    pub fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let _gate = self.routing_gate.read().unwrap();
        self.check_no_pending()?;
        let shard = self.shard_of(key);
        let (epoch, owners) = self.write_targets(shard);
        let mut best: Option<Record> = None;
        let mut reachable: Vec<Arc<RemoteShardNode>> = Vec::new();
        let mut unavailable: Vec<(NodeId, String)> = Vec::new();
        for owner in &owners {
            let Some(remote) = self.remote(owner) else {
                unavailable.push((owner.clone(), "no address known".to_string()));
                continue;
            };
            match remote.get_record(key) {
                Ok(found) => {
                    reachable.push(remote);
                    if let Some(rec) = found {
                        if best
                            .as_ref()
                            .map(|b| rec.version > b.version)
                            .unwrap_or(true)
                        {
                            best = Some(rec);
                        }
                    }
                }
                Err(e) if RemoteShardNode::is_unavailable(&e) => {
                    unavailable.push((owner.clone(), e.message));
                }
                Err(e) => return Err(e),
            }
        }
        if reachable.is_empty() {
            return Err(VaziError::new(
                ErrorCode::Io,
                format!(
                    "shard {shard} unavailable: no owner reachable among {owners:?} ({}); \
                     refusing to guess the value",
                    unavailable
                        .iter()
                        .map(|(id, why)| format!("{id}: {why}"))
                        .collect::<Vec<_>>()
                        .join("; ")
                ),
            ));
        }
        let Some(best) = best else {
            if !unavailable.is_empty() {
                return Err(VaziError::new(
                    ErrorCode::Io,
                    format!(
                        "cannot confirm absence of key {key:?} on shard {shard}: \
                         owner(s) {} unreachable and reachable owners hold nothing; \
                         refusing to report not-found",
                        unavailable
                            .iter()
                            .map(|(id, _)| id.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                ));
            }
            return Ok(None);
        };
        // Read repair (best effort per owner, fenced first so a
        // lagging-epoch node is raised before it accepts the row).
        for remote in &reachable {
            if self.ensure_fenced(remote, epoch).is_ok() {
                let mut rec = best.clone();
                rec.epoch = epoch;
                let _ = remote.put_record(&rec);
            }
        }
        if best.deleted {
            Ok(None)
        } else {
            Ok(Some(best.value))
        }
    }

    // ---- membership / rebalance ------------------------------------------

    /// Add a node online over the network: persist intent, dual-write,
    /// chunked copy, cutover + fence, cleanup. Writes continue
    /// throughout. The new node must be reachable and report `id`.
    pub fn add_node(&self, member: MemberAddr) -> Result<RebalancePlan> {
        self.add_node_with_hook(member, &mut |_, _, _| {})
    }

    pub fn add_node_with_hook(
        &self,
        member: MemberAddr,
        progress: &mut dyn FnMut(u32, usize, usize),
    ) -> Result<RebalancePlan> {
        validate_persistable(std::slice::from_ref(&member))?;
        let mut members_after = self.members();
        if members_after.iter().any(|m| m.id == member.id) {
            return Err(VaziError::invalid(format!(
                "node {:?} already a member",
                member.id
            )));
        }
        members_after.push(member.clone());
        members_after.sort_by(|a, b| a.id.cmp(&b.id));
        self.register_remote(&member);
        self.begin_and_execute(members_after, None, progress)
    }

    /// Remove a node online: rebalance its shards onto the remaining
    /// members, fence the departing node at the new epoch (stale
    /// writes to it are rejected from then on), clean its copies.
    pub fn remove_node(&self, id: &str) -> Result<RebalancePlan> {
        let members = self.members();
        let departing = members
            .iter()
            .find(|m| m.id == id)
            .cloned()
            .ok_or_else(|| VaziError::invalid(format!("node {id:?} is not a member")))?;
        let members_after: Vec<MemberAddr> = members.into_iter().filter(|m| m.id != id).collect();
        if members_after.is_empty() {
            return Err(VaziError::invalid("cannot remove the last node"));
        }
        let plan = self.begin_and_execute(members_after, Some(departing), &mut |_, _, _| {})?;
        self.remotes.write().unwrap().remove(id);
        Ok(plan)
    }

    fn register_remote(&self, member: &MemberAddr) {
        let stub = RemoteShardNode::new(
            member.id.clone(),
            member.addr.clone(),
            self.options.secret.clone(),
            self.options.rpc_timeout,
        );
        let stub = match &self.client_tls {
            Some(tls) => stub.with_loaded_tls(tls.clone()),
            None => stub,
        };
        self.remotes
            .write()
            .unwrap()
            .insert(member.id.clone(), Arc::new(stub));
    }

    fn begin_and_execute(
        &self,
        members_after: Vec<MemberAddr>,
        departing: Option<MemberAddr>,
        progress: &mut dyn FnMut(u32, usize, usize),
    ) -> Result<RebalancePlan> {
        let _guard = self.membership_lock.lock().unwrap();
        self.check_no_pending()?;
        let old_map = self.shard_map();
        let pending = PendingRebalance {
            from_epoch: old_map.epoch,
            to_epoch: old_map.epoch + 1,
            members_after,
            departing,
        };
        // Every involved node must be reachable before we fence
        // anything: moving a shard away from an unreachable
        // only-copy, or fencing half the cluster then aborting,
        // would strand writes. Abort cleanly instead.
        self.require_reachable(&pending)?;
        // Persist intent BEFORE the dual-write window opens: from
        // here a coordinator crash is resumable, not ambiguous.
        self.store.save_pending(&pending)?;
        *self.pending.write().unwrap() = Some(pending.clone());
        self.execute_pending(&pending, progress)
    }

    /// Finish a persisted pending rebalance (after a coordinator
    /// crash, or when bootstrap resume was deferred). Idempotent:
    /// copy is version-checked, cutover re-persists the same map,
    /// cleanup deletes already-deleted keys harmlessly.
    pub fn resume_pending_rebalance(
        &self,
        progress: &mut dyn FnMut(u32, usize, usize),
    ) -> Result<Option<RebalancePlan>> {
        let _guard = self.membership_lock.lock().unwrap();
        let Some(pending) = self.pending.read().unwrap().clone() else {
            return Ok(None);
        };
        // Make sure client stubs exist for everyone involved (the
        // added/departing node may not be in the restarted
        // coordinator's member list).
        for member in pending.members_after.iter().chain(pending.departing.iter()) {
            if self.remote(&member.id).is_none() {
                self.register_remote(member);
            }
        }
        self.require_reachable(&pending)?;
        let plan = self.execute_pending(&pending, progress)?;
        Ok(Some(plan))
    }

    fn require_reachable(&self, pending: &PendingRebalance) -> Result<()> {
        for member in pending.members_after.iter().chain(pending.departing.iter()) {
            let remote = self.remote(&member.id).ok_or_else(|| {
                VaziError::invalid(format!("no address known for node {:?}", member.id))
            })?;
            remote.hello().map_err(|e| {
                VaziError::new(
                    e.code,
                    format!(
                        "rebalance to epoch {} aborted before fencing anything: {}",
                        pending.to_epoch, e.message
                    ),
                )
            })?;
        }
        Ok(())
    }

    /// Execute (or re-execute) a pending rebalance. Caller holds
    /// `membership_lock`.
    fn execute_pending(
        &self,
        pending: &PendingRebalance,
        progress: &mut dyn FnMut(u32, usize, usize),
    ) -> Result<RebalancePlan> {
        let current = self.shard_map();
        let members_after_ids: Vec<NodeId> =
            pending.members_after.iter().map(|m| m.id.clone()).collect();

        if current.epoch == pending.to_epoch {
            // Cutover already persisted before a crash; only cleanup
            // (and dropping the intent) remains. Recompute the plan
            // from the pre-image placement to know what to clean:
            // owners that held a shard before but not now.
            let before_members: Vec<NodeId> = {
                let mut ids = members_after_ids.clone();
                if let Some(d) = &pending.departing {
                    if !ids.contains(&d.id) {
                        ids.push(d.id.clone());
                    }
                } else {
                    // Add-node crash after cutover: the pre-image
                    // membership is members_after minus the node(s)
                    // that own nothing... not derivable in general.
                    // Cleanup in that case only concerns shards the
                    // new node took over, whose old owners are still
                    // members; verify/recover purge handles strays.
                    // Fall through with members_after as pre-image:
                    // moves will be empty and cleanup is a no-op,
                    // which is safe (stray copies are fenced and
                    // purged by recover_node/verify, never served,
                    // because routing follows the persisted map).
                }
                ids.sort();
                ids
            };
            let old_map = ShardMap::build(pending.from_epoch, &self.config, &before_members);
            let plan = plan_rebalance(&old_map, &self.config, members_after_ids);
            // Ensure in-memory state matches the persisted cutover.
            {
                let mut members = self.members.write().unwrap();
                *members = pending.members_after.clone();
            }
            self.fence_all(pending)?;
            self.cleanup(&plan, pending.to_epoch)?;
            self.store.clear_pending()?;
            *self.pending.write().unwrap() = None;
            return Ok(plan);
        }
        if current.epoch != pending.from_epoch {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                format!(
                    "pending rebalance is for epoch {} -> {}, but current map epoch is {}; \
                     refusing to guess",
                    pending.from_epoch, pending.to_epoch, current.epoch
                ),
            ));
        }

        let plan = plan_rebalance(&current, &self.config, members_after_ids);

        // 1. Dual-write window: writes reach old ∪ new owners,
        //    stamped with the new epoch.
        {
            let mut rebalancing = self.rebalancing.write().unwrap();
            *rebalancing = Some(Rebalancing {
                old_map: current.clone(),
                new_map: plan.new_map.clone(),
            });
        }
        // Fence incoming owners immediately so a stale writer cannot
        // sneak a pre-rebalance write onto them.
        for member in &pending.members_after {
            let remote = self.remote(&member.id).unwrap();
            remote.fence(pending.to_epoch)?;
            self.confirm_fence(&member.id, pending.to_epoch);
        }

        // 2. Chunked copy of each moved shard to its added owners.
        let total = plan.moves.len();
        for (i, mv) in plan.moves.iter().enumerate() {
            for target_id in &mv.added {
                self.copy_shard(mv.shard, &mv.from, target_id, pending.to_epoch)?;
            }
            progress(mv.shard, i + 1, total);
        }

        // 3. Cutover under the routing gate: drain in-flight ops,
        //    final catch-up copy, persist the new map, publish it,
        //    fence everyone (departing included), then cleanup.
        //    Persist-before-publish means a crash here resumes into
        //    the cleanup-only path above.
        let _gate = self.routing_gate.write().unwrap();
        for mv in &plan.moves {
            if mv.added.is_empty() {
                continue;
            }
            let mut sources = mv.from.clone();
            for id in &mv.to {
                if !sources.contains(id) {
                    sources.push(id.clone());
                }
            }
            for target_id in &mv.added {
                self.copy_shard(mv.shard, &sources, target_id, pending.to_epoch)?;
            }
        }
        self.store.save(&PersistedShardMap {
            config: self.config,
            members: pending.members_after.clone(),
            map: plan.new_map.clone(),
        })?;
        {
            let mut map = self.map.write().unwrap();
            *map = plan.new_map.clone();
        }
        {
            let mut members = self.members.write().unwrap();
            *members = pending.members_after.clone();
        }
        {
            let mut rebalancing = self.rebalancing.write().unwrap();
            *rebalancing = None;
        }
        self.fence_all(pending)?;
        self.cleanup(&plan, pending.to_epoch)?;
        self.store.clear_pending()?;
        *self.pending.write().unwrap() = None;
        Ok(plan)
    }

    fn fence_all(&self, pending: &PendingRebalance) -> Result<()> {
        for member in pending.members_after.iter().chain(pending.departing.iter()) {
            if let Some(remote) = self.remote(&member.id) {
                remote.fence(pending.to_epoch)?;
                self.confirm_fence(&member.id, pending.to_epoch);
            }
        }
        Ok(())
    }

    /// Stream one shard from **every** source to `target_id`,
    /// page by page (version-checked upserts make overlapping
    /// copies safe, newest wins). Every non-target source must
    /// stream successfully: an unavailable source might hold the
    /// newest version of some key (e.g. it acked a degraded
    /// write), and treating one reachable source as sufficient
    /// could copy stale data and let cleanup delete the newest.
    fn copy_shard(
        &self,
        shard: u32,
        sources: &[NodeId],
        target_id: &str,
        epoch: u64,
    ) -> Result<()> {
        let target = self.remote(target_id).ok_or_else(|| {
            VaziError::invalid(format!("no address known for node {target_id:?}"))
        })?;
        let mut streamed = 0usize;
        for source_id in sources {
            if source_id == target_id {
                streamed += 1;
                continue;
            }
            let source = self.remote(source_id).ok_or_else(|| {
                VaziError::new(
                    ErrorCode::Io,
                    format!(
                        "shard {shard}: source {source_id} has no known address; \
                         refusing to copy from a subset of sources (it may hold \
                         the newest version)"
                    ),
                )
            })?;
            self.stream_shard(&source, shard, &target, epoch)
                .map_err(|e| {
                    VaziError::new(
                        e.code,
                        format!(
                            "shard {shard}: copying from source {source_id} to \
                             {target_id} failed ({}); refusing to treat remaining \
                             sources as sufficient",
                            e.message
                        ),
                    )
                })?;
            streamed += 1;
        }
        if streamed == 0 {
            return Err(VaziError::new(
                ErrorCode::Io,
                format!("shard {shard}: no source to copy to {target_id}"),
            ));
        }
        Ok(())
    }

    fn stream_shard(
        &self,
        source: &RemoteShardNode,
        shard: u32,
        target: &RemoteShardNode,
        epoch: u64,
    ) -> Result<usize> {
        let mut cursor: Option<String> = None;
        let mut sent = 0usize;
        loop {
            let page = source.scan_page(
                Some(shard),
                self.config.num_shards,
                cursor.as_deref(),
                COPY_PAGE,
            )?;
            for rec in &page.records {
                let mut rec = rec.clone();
                rec.epoch = epoch;
                target.put_record(&rec)?;
                sent += 1;
            }
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => return Ok(sent),
            }
        }
    }

    /// Drop rows from nodes that no longer own their shard. Runs
    /// after cutover + fence, under the routing gate (or at resume,
    /// when writes are refused until it completes).
    fn cleanup(&self, plan: &RebalancePlan, epoch: u64) -> Result<()> {
        for mv in &plan.moves {
            for removed_id in &mv.removed {
                let Some(remote) = self.remote(removed_id) else {
                    continue;
                };
                let mut cursor: Option<String> = None;
                loop {
                    let page = remote.scan_page(
                        Some(mv.shard),
                        self.config.num_shards,
                        cursor.as_deref(),
                        COPY_PAGE,
                    )?;
                    for rec in &page.records {
                        // Never delete the newest copy: every
                        // current owner must be reachable and hold
                        // >= this version, merging it onto them
                        // first if they do not. Any failure aborts
                        // cleanup with the record left in place.
                        let mut merged = rec.clone();
                        merged.epoch = epoch;
                        for owner_id in &mv.to {
                            let owner = self.remote(owner_id).ok_or_else(|| {
                                VaziError::new(
                                    ErrorCode::Io,
                                    format!(
                                        "cleanup of shard {} aborted: current owner \
                                         {owner_id} has no known address; key {:?} \
                                         left on removed owner {removed_id}",
                                        mv.shard, rec.key
                                    ),
                                )
                            })?;
                            let existing = owner.get_record(&rec.key).map_err(|e| {
                                VaziError::new(
                                    e.code,
                                    format!(
                                        "cleanup of shard {} aborted: cannot verify \
                                         current owner {owner_id} holds key {:?} \
                                         ({}); record left on removed owner \
                                         {removed_id}",
                                        mv.shard, rec.key, e.message
                                    ),
                                )
                            })?;
                            if existing
                                .as_ref()
                                .map(|e| e.version < rec.version)
                                .unwrap_or(true)
                            {
                                owner.put_record(&merged)?;
                            }
                        }
                        remote.delete_key(&rec.key, epoch)?;
                    }
                    match page.next_cursor {
                        Some(next) => cursor = Some(next),
                        None => break,
                    }
                }
            }
        }
        Ok(())
    }

    // ---- failure / recovery / verify --------------------------------------

    /// Bring a node back into service: identity check, fence to the
    /// current epoch, anti-entropy every shard it owns from its
    /// co-owners (newest version wins), and purge rows of shards it
    /// no longer owns (e.g. it was down during a rebalance cleanup).
    /// Returns records repaired.
    pub fn recover_node(&self, id: &str) -> Result<usize> {
        let remote = self
            .remote(id)
            .ok_or_else(|| VaziError::invalid(format!("unknown node {id:?}")))?;
        remote.hello()?;
        let map = self.shard_map();
        remote.fence(map.epoch)?;
        self.confirm_fence(id, map.epoch);
        let mut repaired = 0usize;
        for assignment in &map.assignments {
            if !assignment.owners.iter().any(|o| o == id) {
                continue;
            }
            for owner in &assignment.owners {
                if owner == id {
                    continue;
                }
                if let Some(source) = self.remote(owner) {
                    // Unreachable co-owner: another co-owner may
                    // still have the data; if none does, verify()
                    // will say so. Skipping here is safe because
                    // version checks never regress the node.
                    if let Ok(sent) =
                        self.stream_shard(&source, assignment.shard, &remote, map.epoch)
                    {
                        repaired += sent;
                    }
                }
            }
        }
        // Purge non-owned rows.
        let mut cursor: Option<String> = None;
        loop {
            let page =
                remote.scan_page(None, self.config.num_shards, cursor.as_deref(), COPY_PAGE)?;
            for rec in &page.records {
                let shard = self.shard_of(&rec.key);
                if !map.assignment(shard).owners.iter().any(|o| o == id) {
                    remote.delete_key(&rec.key, map.epoch)?;
                }
            }
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        Ok(repaired)
    }

    /// Consistency check over the network: every member reachable,
    /// holding only shards it owns, and every key's newest version
    /// present on every owner. Unreachable members are reported as
    /// problems, never silently skipped. Empty = consistent.
    pub fn verify(&self) -> Result<Vec<String>> {
        let map = self.shard_map();
        let mut problems = Vec::new();
        // key -> (newest version, holders of that version)
        let mut holders: HashMap<String, (u64, BTreeSet<NodeId>)> = HashMap::new();
        for member in self.members() {
            let Some(remote) = self.remote(&member.id) else {
                problems.push(format!("member {} has no known address", member.id));
                continue;
            };
            let mut cursor: Option<String> = None;
            loop {
                let page = match remote.scan_page(
                    None,
                    self.config.num_shards,
                    cursor.as_deref(),
                    COPY_PAGE,
                ) {
                    Ok(page) => page,
                    Err(e) => {
                        problems.push(format!(
                            "member {} unreachable during verify: {}",
                            member.id, e.message
                        ));
                        break;
                    }
                };
                for rec in &page.records {
                    let shard = self.shard_of(&rec.key);
                    if !map.assignment(shard).owners.contains(&member.id) {
                        problems.push(format!(
                            "node {} holds key {:?} of shard {shard} it does not own",
                            member.id, rec.key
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
                        entry.1.insert(member.id.clone());
                    }
                }
                match page.next_cursor {
                    Some(next) => cursor = Some(next),
                    None => break,
                }
            }
        }
        for (key, (_version, held_by)) in &holders {
            let shard = self.shard_of(key);
            for owner in &map.assignment(shard).owners {
                if !held_by.contains(owner) {
                    problems.push(format!(
                        "key {key:?} (shard {shard}) missing/stale on owner {owner}"
                    ));
                }
            }
        }
        Ok(problems)
    }
}

fn seed_version() -> u64 {
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(1);
    // Millis shifted up leaves room for ~2^20 writes per millisecond
    // of coordinator lifetime before colliding with a future
    // restart's seed; within a lifetime the atomic only grows.
    (millis << 20).max(1)
}
