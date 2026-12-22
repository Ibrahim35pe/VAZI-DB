//! Persistent shard map (phase 3, WP-6).
//!
//! The local [`Cluster`](crate::Cluster) keeps its [`ShardMap`] only in
//! memory: a coordinator restart loses the epoch, and a stale writer
//! could then be stamped with a recycled low epoch. This module makes
//! the map durable on the coordinator's disk so the epoch is monotonic
//! across coordinator restarts and the placement survives with it.
//!
//! Honest scope (per `docs/PHASE3_DISTRIBUTED_DESIGN.md` §هـ): this is
//! the *intermediate* step — a locally persistent map with epoch
//! fencing. It is **not** consensus: there is still exactly one
//! coordinator, and two coordinators pointed at the same nodes are an
//! operator error the epoch fence only partially contains (the second
//! coordinator's writes are rejected once nodes are fenced past its
//! epoch). A Raft-replicated map is the stated later goal.
//!
//! On-disk format is a new sidecar file (`shard-map.vmap` in the
//! coordinator directory); no existing format changes. Writes are
//! atomic (temp file + fsync + rename + directory fsync) and the
//! content carries a checksum; a corrupt or truncated file is a hard
//! error at load, never a silent reset to epoch 1.
//!
//! Save rules (the persistence-level fence):
//! * saving an epoch lower than the stored epoch is rejected;
//! * saving the same epoch with different assignments is rejected
//!   (an epoch identifies one placement);
//! * saving the same epoch and assignments with refreshed member
//!   addresses is allowed (a node may come back on a new port).

use crate::{hash64, NodeId, RebalancePlan, ShardAssignment, ShardConfig, ShardMap, ShardMove};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use vazi_core::{ErrorCode, Result, VaziError};

/// File name of the persisted shard map inside the coordinator dir.
pub const SHARD_MAP_FILE: &str = "shard-map.vmap";
/// File name of the persisted in-flight rebalance intent.
pub const REBALANCE_PLAN_FILE: &str = "rebalance-plan.vplan";
/// File name of the coordinator's persisted record-version floor.
pub const VERSION_FLOOR_FILE: &str = "version-floor.txt";

const MAP_MAGIC: &str = "VAZISHARDMAP1";
const PLAN_MAGIC: &str = "VAZIREBALANCE1";

/// A cluster member: node id plus the network address (`host:port`,
/// DNS names allowed) its shard-node server listens on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberAddr {
    pub id: NodeId,
    pub addr: String,
}

impl MemberAddr {
    pub fn new(id: impl Into<String>, addr: impl Into<String>) -> MemberAddr {
        MemberAddr {
            id: id.into(),
            addr: addr.into(),
        }
    }
}

/// The full persisted coordinator state: placement config, members
/// with addresses, and the epoch-stamped assignments.
#[derive(Debug, Clone)]
pub struct PersistedShardMap {
    pub config: ShardConfig,
    pub members: Vec<MemberAddr>,
    pub map: ShardMap,
}

impl PersistedShardMap {
    pub fn member_ids(&self) -> Vec<NodeId> {
        self.members.iter().map(|m| m.id.clone()).collect()
    }

    pub fn member(&self, id: &str) -> Option<&MemberAddr> {
        self.members.iter().find(|m| m.id == id)
    }
}

/// A rebalance that was begun (intent persisted) but whose cutover
/// may not have completed. Persisted *before* the dual-write window
/// opens so a coordinator crash mid-rebalance is resumable instead
/// of ambiguous: on restart, if the stored map is still at
/// `from_epoch` the whole rebalance re-runs (every step is
/// idempotent); if it is already at `to_epoch`, only cleanup remains.
#[derive(Debug, Clone)]
pub struct PendingRebalance {
    pub from_epoch: u64,
    pub to_epoch: u64,
    /// Membership (with addresses) after the rebalance.
    pub members_after: Vec<MemberAddr>,
    /// The departing member on a remove, if any (still fenced and
    /// cleaned even though it leaves `members_after`).
    pub departing: Option<MemberAddr>,
}

/// Durable store for the shard map + pending rebalance intent in one
/// coordinator directory.
#[derive(Debug, Clone)]
pub struct ShardMapStore {
    dir: PathBuf,
}

impl ShardMapStore {
    pub fn new(dir: &Path) -> Result<ShardMapStore> {
        fs::create_dir_all(dir)?;
        Ok(ShardMapStore {
            dir: dir.to_path_buf(),
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn map_path(&self) -> PathBuf {
        self.dir.join(SHARD_MAP_FILE)
    }

    fn plan_path(&self) -> PathBuf {
        self.dir.join(REBALANCE_PLAN_FILE)
    }

    /// Load the persisted map, or `None` if this coordinator has
    /// never bootstrapped. A present-but-corrupt file is an error.
    pub fn load(&self) -> Result<Option<PersistedShardMap>> {
        match fs::read_to_string(self.map_path()) {
            Ok(text) => Ok(Some(decode_map(&text)?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Persist `state` atomically, enforcing the epoch fence rules
    /// described in the module docs against whatever is stored.
    pub fn save(&self, state: &PersistedShardMap) -> Result<()> {
        if let Some(existing) = self.load()? {
            if state.map.epoch < existing.map.epoch {
                return Err(VaziError::new(
                    ErrorCode::SchemaConflict,
                    format!(
                        "refusing to persist shard map epoch {} over stored epoch {} \
                         (epoch must be monotonic across coordinator restarts)",
                        state.map.epoch, existing.map.epoch
                    ),
                ));
            }
            if state.map.epoch == existing.map.epoch
                && state.map.assignments != existing.map.assignments
            {
                return Err(VaziError::new(
                    ErrorCode::SchemaConflict,
                    format!(
                        "refusing to persist different assignments at the same epoch {} \
                         (an epoch identifies one placement)",
                        state.map.epoch
                    ),
                ));
            }
        }
        atomic_write(&self.map_path(), encode_map(state).as_bytes())
    }

    pub fn load_pending(&self) -> Result<Option<PendingRebalance>> {
        match fs::read_to_string(self.plan_path()) {
            Ok(text) => Ok(Some(decode_plan(&text)?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub fn save_pending(&self, pending: &PendingRebalance) -> Result<()> {
        atomic_write(&self.plan_path(), encode_plan(pending).as_bytes())
    }

    /// Highest record version this coordinator has reserved
    /// (persisted), or 0 if none. The network coordinator reserves
    /// version blocks ahead of use so a restart — even with the
    /// wall clock rolled back — never reissues a version a node
    /// may already hold.
    pub fn load_version_floor(&self) -> Result<u64> {
        match fs::read_to_string(self.dir.join(VERSION_FLOOR_FILE)) {
            Ok(text) => text
                .trim()
                .parse()
                .map_err(|_| corrupt("version floor", "file does not contain a version")),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    /// Raise the persisted version floor (never lowers it).
    pub fn save_version_floor(&self, floor: u64) -> Result<()> {
        let _guard = ATOMIC_WRITE_LOCK.lock().unwrap();
        if self.load_version_floor()? >= floor {
            return Ok(());
        }
        atomic_write_locked(
            &self.dir.join(VERSION_FLOOR_FILE),
            format!("{floor}\n").as_bytes(),
        )
    }

    pub fn clear_pending(&self) -> Result<()> {
        match fs::remove_file(self.plan_path()) {
            Ok(()) => sync_dir(&self.dir),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

/// Compute the rebalance plan from `old_map` to a new membership
/// (epoch + 1). Same diff the local [`Cluster`](crate::Cluster)
/// computes; shared here so the network coordinator plans identically.
pub(crate) fn plan_rebalance(
    old_map: &ShardMap,
    config: &ShardConfig,
    members_after: Vec<NodeId>,
) -> RebalancePlan {
    let new_map = ShardMap::build(old_map.epoch + 1, config, &members_after);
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

// ---- encoding -------------------------------------------------------------
//
// Line-oriented text so an operator can inspect it. Ids and addresses
// must not contain whitespace or '=' (validated on encode); every
// other byte is fine. A trailing checksum line covers all preceding
// bytes.

fn validate_token(kind: &str, value: &str) -> Result<()> {
    if value.is_empty()
        || value
            .chars()
            .any(|c| c.is_whitespace() || c == '=' || c == ',')
    {
        return Err(VaziError::invalid(format!(
            "{kind} {value:?} cannot be persisted in the shard map \
             (must be non-empty, no whitespace/'='/',')"
        )));
    }
    Ok(())
}

fn with_checksum(body: &str) -> String {
    format!("{body}checksum={:016x}\n", hash64(body.as_bytes()))
}

fn strip_checksum<'a>(text: &'a str, what: &str) -> Result<&'a str> {
    let trimmed = text.strip_suffix('\n').unwrap_or(text);
    let (body, last) = trimmed
        .rsplit_once('\n')
        .ok_or_else(|| corrupt(what, "missing checksum line"))?;
    let body = &text[..body.len() + 1];
    let expected = last
        .strip_prefix("checksum=")
        .ok_or_else(|| corrupt(what, "last line is not a checksum"))?;
    let actual = format!("{:016x}", hash64(body.as_bytes()));
    if expected != actual {
        return Err(corrupt(
            what,
            "checksum mismatch (file corrupt or truncated); refusing to guess placement",
        ));
    }
    Ok(body)
}

fn corrupt(what: &str, why: &str) -> VaziError {
    VaziError::new(
        ErrorCode::PageCorrupt,
        format!("persisted {what} is corrupt: {why}"),
    )
}

fn encode_members(out: &mut String, key: &str, members: &[MemberAddr]) {
    for m in members {
        out.push_str(&format!("{key}={} {}\n", m.id, m.addr));
    }
}

fn encode_map(state: &PersistedShardMap) -> String {
    let mut out = String::new();
    out.push_str(MAP_MAGIC);
    out.push('\n');
    out.push_str(&format!("epoch={}\n", state.map.epoch));
    out.push_str(&format!("num_shards={}\n", state.config.num_shards));
    out.push_str(&format!(
        "replication_factor={}\n",
        state.config.replication_factor
    ));
    out.push_str(&format!("virtual_nodes={}\n", state.config.virtual_nodes));
    encode_members(&mut out, "member", &state.members);
    for a in &state.map.assignments {
        out.push_str(&format!("shard={} {}\n", a.shard, a.owners.join(",")));
    }
    with_checksum(&out)
}

fn encode_plan(pending: &PendingRebalance) -> String {
    let mut out = String::new();
    out.push_str(PLAN_MAGIC);
    out.push('\n');
    out.push_str(&format!("from_epoch={}\n", pending.from_epoch));
    out.push_str(&format!("to_epoch={}\n", pending.to_epoch));
    encode_members(&mut out, "member", &pending.members_after);
    if let Some(d) = &pending.departing {
        out.push_str(&format!("departing={} {}\n", d.id, d.addr));
    }
    with_checksum(&out)
}

struct Lines<'a> {
    iter: std::str::Lines<'a>,
    what: &'static str,
}

impl<'a> Lines<'a> {
    fn next(&mut self) -> Result<&'a str> {
        self.iter
            .next()
            .ok_or_else(|| corrupt(self.what, "unexpected end of file"))
    }

    fn field(&mut self, key: &str) -> Result<&'a str> {
        let line = self.next()?;
        line.strip_prefix(key)
            .and_then(|rest| rest.strip_prefix('='))
            .ok_or_else(|| corrupt(self.what, &format!("expected {key}=..., found {line:?}")))
    }

    fn field_u64(&mut self, key: &str) -> Result<u64> {
        self.field(key)?
            .parse()
            .map_err(|_| corrupt(self.what, &format!("{key} is not a number")))
    }
}

fn parse_member(value: &str, what: &str) -> Result<MemberAddr> {
    let (id, addr) = value
        .split_once(' ')
        .ok_or_else(|| corrupt(what, &format!("bad member line {value:?}")))?;
    if id.is_empty() || addr.is_empty() || addr.contains(char::is_whitespace) {
        return Err(corrupt(what, &format!("bad member line {value:?}")));
    }
    Ok(MemberAddr::new(id, addr))
}

fn decode_map(text: &str) -> Result<PersistedShardMap> {
    let body = strip_checksum(text, "shard map")?;
    let mut lines = Lines {
        iter: body.lines(),
        what: "shard map",
    };
    if lines.next()? != MAP_MAGIC {
        return Err(corrupt("shard map", "bad magic"));
    }
    let epoch = lines.field_u64("epoch")?;
    let num_shards = lines.field_u64("num_shards")? as u32;
    let replication_factor = lines.field_u64("replication_factor")? as usize;
    let virtual_nodes = lines.field_u64("virtual_nodes")? as usize;
    if num_shards == 0 || replication_factor == 0 || virtual_nodes == 0 {
        return Err(corrupt("shard map", "zero in placement config"));
    }
    let mut members = Vec::new();
    let mut assignments: Vec<ShardAssignment> = Vec::new();
    for line in lines.iter.by_ref() {
        if let Some(v) = line.strip_prefix("member=") {
            members.push(parse_member(v, "shard map")?);
        } else if let Some(v) = line.strip_prefix("shard=") {
            let (shard, owners) = v
                .split_once(' ')
                .ok_or_else(|| corrupt("shard map", &format!("bad shard line {line:?}")))?;
            let shard: u32 = shard
                .parse()
                .map_err(|_| corrupt("shard map", "shard id is not a number"))?;
            let owners: Vec<NodeId> = if owners.is_empty() {
                Vec::new()
            } else {
                owners.split(',').map(|s| s.to_string()).collect()
            };
            assignments.push(ShardAssignment { shard, owners });
        } else {
            return Err(corrupt(
                "shard map",
                &format!("unknown line {line:?} (trailing data is never ignored)"),
            ));
        }
    }
    if members.is_empty() {
        return Err(corrupt("shard map", "no members"));
    }
    if assignments.len() != num_shards as usize {
        return Err(corrupt(
            "shard map",
            "assignment count does not match num_shards",
        ));
    }
    assignments.sort_by_key(|a| a.shard);
    for (i, a) in assignments.iter().enumerate() {
        if a.shard != i as u32 {
            return Err(corrupt("shard map", "shard ids are not 0..num_shards"));
        }
        if a.owners.is_empty() {
            return Err(corrupt("shard map", "shard with no owners"));
        }
        for owner in &a.owners {
            if !members.iter().any(|m| &m.id == owner) {
                return Err(corrupt(
                    "shard map",
                    &format!("shard {} owner {owner:?} is not a member", a.shard),
                ));
            }
        }
    }
    Ok(PersistedShardMap {
        config: ShardConfig {
            num_shards,
            replication_factor,
            virtual_nodes,
        },
        members,
        map: ShardMap { epoch, assignments },
    })
}

fn decode_plan(text: &str) -> Result<PendingRebalance> {
    let body = strip_checksum(text, "rebalance plan")?;
    let mut lines = Lines {
        iter: body.lines(),
        what: "rebalance plan",
    };
    if lines.next()? != PLAN_MAGIC {
        return Err(corrupt("rebalance plan", "bad magic"));
    }
    let from_epoch = lines.field_u64("from_epoch")?;
    let to_epoch = lines.field_u64("to_epoch")?;
    if to_epoch != from_epoch + 1 {
        return Err(corrupt("rebalance plan", "to_epoch is not from_epoch + 1"));
    }
    let mut members_after = Vec::new();
    let mut departing = None;
    for line in lines.iter.by_ref() {
        if let Some(v) = line.strip_prefix("member=") {
            members_after.push(parse_member(v, "rebalance plan")?);
        } else if let Some(v) = line.strip_prefix("departing=") {
            departing = Some(parse_member(v, "rebalance plan")?);
        } else {
            return Err(corrupt(
                "rebalance plan",
                &format!("unknown line {line:?} (trailing data is never ignored)"),
            ));
        }
    }
    if members_after.is_empty() {
        return Err(corrupt("rebalance plan", "no members_after"));
    }
    Ok(PendingRebalance {
        from_epoch,
        to_epoch,
        members_after,
        departing,
    })
}

/// Validate that a state can be encoded (ids/addresses persistable).
pub(crate) fn validate_persistable(members: &[MemberAddr]) -> Result<()> {
    let mut seen = std::collections::HashSet::new();
    for m in members {
        validate_token("node id", &m.id)?;
        validate_token("node address", &m.addr)?;
        if !seen.insert(&m.id) {
            return Err(VaziError::invalid(format!("duplicate node id {:?}", m.id)));
        }
    }
    Ok(())
}

/// Serialises atomic writes (and fence load-check-write) within
/// this process: concurrent writers must not interleave on a
/// shared temp file or let a lower fence win the rename race.
/// Cross-process writers on the same directory remain an operator
/// error (one coordinator / one node process per directory).
static ATOMIC_WRITE_LOCK: Mutex<()> = Mutex::new(());
static ATOMIC_WRITE_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let _guard = ATOMIC_WRITE_LOCK.lock().unwrap();
    atomic_write_locked(path, bytes)
}

fn atomic_write_locked(path: &Path, bytes: &[u8]) -> Result<()> {
    // Unique temp name per writer (pid + counter): a fixed `.tmp`
    // name lets concurrent writes truncate/rename each other's
    // in-flight file.
    let unique = ATOMIC_WRITE_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let file_name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "atomic".to_string());
    let tmp = path.with_file_name(format!(".{file_name}.tmp-{}-{unique}", std::process::id()));
    let result = (|| -> Result<()> {
        {
            let mut file = fs::File::create(&tmp)?;
            file.write_all(bytes)?;
            file.sync_all()?;
        }
        fs::rename(&tmp, path)?;
        if let Some(parent) = path.parent() {
            sync_dir(parent)?;
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

fn sync_dir(dir: &Path) -> Result<()> {
    // Directory fsync makes the rename itself durable. Some
    // filesystems/platforms reject it; the file fsync above already
    // happened, so treat dir-sync failure as non-fatal there.
    if let Ok(file) = fs::File::open(dir) {
        let _ = file.sync_all();
    }
    Ok(())
}

/// Persist a node's fenced epoch in a sidecar file inside the node
/// directory, so fencing survives a node process restart (a restarted
/// ex-primary must not accept stale-epoch writes again). New sidecar
/// file only; the node's database format is untouched.
pub(crate) fn persist_node_fence(dir: &Path, epoch: u64) -> Result<()> {
    let path = dir.join(NODE_FENCE_FILE);
    // Load-check-write under one lock: without it two concurrent
    // fences can interleave so the lower epoch renames last and
    // the persisted fence goes backwards.
    let _guard = ATOMIC_WRITE_LOCK.lock().unwrap();
    if let Some(existing) = load_node_fence(dir)? {
        if existing >= epoch {
            return Ok(());
        }
    }
    atomic_write_locked(&path, format!("{epoch}\n").as_bytes())
}

pub(crate) fn load_node_fence(dir: &Path) -> Result<Option<u64>> {
    match fs::read_to_string(dir.join(NODE_FENCE_FILE)) {
        Ok(text) => {
            let epoch: u64 = text
                .trim()
                .parse()
                .map_err(|_| corrupt("node fence", "fence file does not contain an epoch"))?;
            Ok(Some(epoch))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Sidecar file (in the node directory) holding the persisted fence.
pub const NODE_FENCE_FILE: &str = "shard-fence.txt";
