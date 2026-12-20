//! Vazi DB consensus HA: Raft-style leader election and log
//! replication across processes.
//!
//! A cluster is a set of voting members (single-server membership
//! changes: add/remove one member at a time, new members first
//! catch up as non-voting learners). Each node keeps a persistent
//! replicated log of command entries (for VAZI, one SQL write
//! statement per entry, or one atomic batch of statements — see
//! [`sql::SqlApplier`]) plus periodic state-machine snapshots that
//! compact the log prefix. The leader appends client writes to its
//! log, replicates them to followers, and only acknowledges a write
//! after a majority of members have fsynced it and the leader has
//! applied it. Followers apply entries in log order as the commit
//! index advances; a follower that falls behind the compacted
//! prefix catches up via InstallSnapshot. If the leader dies, the
//! remaining majority elects a new leader whose log contains every
//! committed entry.
//!
//! Wire authentication: when `ClusterConfig::auth_key` is set,
//! every RPC and response travels in an AEAD-sealed envelope
//! (ChaCha20-Poly1305 via `vazi-crypto`, key derived from a shared
//! secret) with per-sender sequence replay protection. Without a
//! key the wire is plaintext and anyone reaching the port can
//! propose writes; node startup logs an explicit insecure-mode
//! warning in that case.
//!
//! Precise guarantees and limits are documented in
//! `docs/CONSENSUS_HA.md`. In short: single-datacenter crash-fault
//! tolerance; no pre-vote, no TLS (AEAD envelope instead when a
//! secret is configured), optional integration into the
//! `vazi-server` write paths (see the server's consensus mode),
//! and client writes that time out may or may not have committed
//! (retry must be idempotent or checked).

pub mod snapshot;
pub mod sql;
pub mod transport;
pub mod wire;

use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub use snapshot::{Snapshot, SnapshotMeta};
pub use transport::{InProcessTransport, TcpTransport, Transport};
pub use wire::{AuthKey, Envelope, Rpc, RpcResponse};

pub type NodeId = u64;
pub type Term = u64;
pub type LogIndex = u64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub term: Term,
    pub index: LogIndex,
    /// Opaque command bytes. Empty = leader no-op entry (appended on
    /// election so prior-term entries can commit); never passed to
    /// the applier. Commands starting with the reserved batch/config
    /// prefixes are internal entry kinds (see `propose_batch` and
    /// membership changes); `propose` rejects them.
    pub command: Vec<u8>,
}

const BATCH_PREFIX: &[u8] = b"\x00VAZI-BATCH1\x00";
const CONFIG_PREFIX: &[u8] = b"\x00VAZI-CFG1\x00";

/// How long the leader side of a client write/read RPC may take
/// (propose/read timeout inside `handle_rpc`). Forwarding nodes
/// wait longer than this for the leader's answer so the transport
/// never cuts off a write that is still committing.
const CLIENT_RPC_TIMEOUT: Duration = Duration::from_secs(10);
/// Leader-side budget for a membership change RPC (learner
/// catch-up plus config commit).
const MEMBERSHIP_RPC_TIMEOUT: Duration = Duration::from_secs(60);
/// Response timeout for one AppendEntries/RequestVote RPC. A
/// replication round joins every peer, so this caps how long one
/// slow peer can stall heartbeats to the rest of the cluster; a
/// lost ack is retried on the next round.
const PEER_RPC_TIMEOUT: Duration = Duration::from_secs(1);
/// Response timeout for InstallSnapshot (payload transfer plus
/// state-machine restore with fsyncs).
const SNAPSHOT_RPC_TIMEOUT: Duration = Duration::from_secs(15);

fn is_reserved_command(command: &[u8]) -> bool {
    command.starts_with(BATCH_PREFIX) || command.starts_with(CONFIG_PREFIX)
}

/// Encode a batch of commands as one log entry. The batch is
/// replicated and committed as a unit; whether applying it is
/// atomic depends on the applier (`SqlApplier` applies a batch in
/// one local transaction: all-or-nothing).
pub fn encode_batch(commands: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(BATCH_PREFIX);
    out.extend_from_slice(&(commands.len() as u32).to_le_bytes());
    for command in commands {
        out.extend_from_slice(&(command.len() as u32).to_le_bytes());
        out.extend_from_slice(command);
    }
    out
}

pub fn decode_batch(command: &[u8]) -> Result<Vec<Vec<u8>>, String> {
    let rest = command
        .strip_prefix(BATCH_PREFIX)
        .ok_or_else(|| "not a batch entry".to_string())?;
    if rest.len() < 4 {
        return Err("truncated batch entry".to_string());
    }
    let count = u32::from_le_bytes(rest[0..4].try_into().unwrap()) as usize;
    if count > 100_000 {
        return Err("batch entry has too many commands".to_string());
    }
    let mut pos = 4usize;
    let mut commands = Vec::with_capacity(count);
    for _ in 0..count {
        if pos + 4 > rest.len() {
            return Err("truncated batch entry".to_string());
        }
        let len = u32::from_le_bytes(rest[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        if pos + len > rest.len() {
            return Err("truncated batch entry".to_string());
        }
        commands.push(rest[pos..pos + len].to_vec());
        pos += len;
    }
    if pos != rest.len() {
        return Err("trailing bytes in batch entry".to_string());
    }
    Ok(commands)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ConfigChange {
    add: bool,
    node_id: NodeId,
    addr: Option<String>,
}

fn encode_config(change: &ConfigChange) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(CONFIG_PREFIX);
    out.push(if change.add { 1 } else { 0 });
    out.extend_from_slice(&change.node_id.to_le_bytes());
    match &change.addr {
        Some(addr) => {
            out.extend_from_slice(&(addr.len() as u32).to_le_bytes());
            out.extend_from_slice(addr.as_bytes());
        }
        None => out.extend_from_slice(&0u32.to_le_bytes()),
    }
    out
}

fn decode_config(command: &[u8]) -> Option<ConfigChange> {
    let rest = command.strip_prefix(CONFIG_PREFIX)?;
    if rest.len() < 13 {
        return None;
    }
    let add = rest[0] != 0;
    let node_id = u64::from_le_bytes(rest[1..9].try_into().ok()?);
    let addr_len = u32::from_le_bytes(rest[9..13].try_into().ok()?) as usize;
    if rest.len() != 13 + addr_len {
        return None;
    }
    let addr = if addr_len == 0 {
        None
    } else {
        Some(String::from_utf8(rest[13..].to_vec()).ok()?)
    };
    Some(ConfigChange { add, node_id, addr })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

impl Role {
    pub fn as_str(&self) -> &'static str {
        match self {
            Role::Follower => "follower",
            Role::Candidate => "candidate",
            Role::Leader => "leader",
        }
    }
}

#[derive(Clone)]
pub struct ClusterConfig {
    pub id: NodeId,
    /// Bootstrap voting members. For a brand-new cluster this lists
    /// every member including this node. For a node joining an
    /// existing cluster it lists the *existing* members and excludes
    /// this node (the node starts as a non-voting learner and does
    /// not campaign until a membership change adds it). After
    /// membership changes, the persisted log/snapshot membership
    /// wins over this list on restart; keep it current anyway.
    pub peers: Vec<NodeId>,
    /// Transport addresses (`host:port`) by node id, when known.
    /// Membership changes carry addresses in the log/snapshot, so
    /// this is only the bootstrap set.
    pub peer_addrs: HashMap<NodeId, String>,
    /// Directory holding the persistent Raft state + log + snapshots
    /// (`raft-state.txt`, `raft-log.bin`, `snapshots/`). The state
    /// machine's own data directory is separate (see `SqlApplier`).
    pub data_dir: PathBuf,
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,
    pub heartbeat_ms: u64,
    /// fsync the log, state file and snapshots before acknowledging
    /// replication or votes. Disabling trades durability for speed
    /// and voids the no-committed-write-lost guarantee on power loss.
    pub sync: bool,
    /// Shared-secret wire authentication. `None` = plaintext wire:
    /// anyone who can reach the port can propose writes. Set this
    /// (same secret on every node and client) for any network that
    /// is not fully trusted. See `AuthKey::from_secret`.
    pub auth_key: Option<AuthKey>,
    /// Take a snapshot and compact the log once this many entries
    /// have been applied since the last snapshot. `0` disables
    /// automatic snapshots (manual `Node::snapshot_now` still
    /// works; the log then grows until someone snapshots).
    pub snapshot_threshold: u64,
    /// Snapshots retained on disk per node (newest N, minimum 1).
    pub snapshot_retention: usize,
}

impl std::fmt::Debug for ClusterConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterConfig")
            .field("id", &self.id)
            .field("peers", &self.peers)
            .field("data_dir", &self.data_dir)
            .field("sync", &self.sync)
            .field("auth_key", &self.auth_key.as_ref().map(|_| "<redacted>"))
            .field("snapshot_threshold", &self.snapshot_threshold)
            .field("snapshot_retention", &self.snapshot_retention)
            .finish_non_exhaustive()
    }
}

impl ClusterConfig {
    pub fn new(id: NodeId, peers: Vec<NodeId>, data_dir: PathBuf) -> Self {
        ClusterConfig {
            id,
            peers,
            peer_addrs: HashMap::new(),
            data_dir,
            // Election timeouts must comfortably exceed a whole
            // heartbeat round under load (parallel AppendEntries
            // RPCs, follower log fsync, SQL apply on the leader).
            // 300-600 ms proved too tight on a busy host: followers
            // campaigned during ordinary slow rounds, terms churned
            // and in-flight writes timed out. 1.5-3 s with 200 ms
            // heartbeats keeps failover in seconds while tolerating
            // multi-hundred-ms scheduling/fsync stalls.
            election_timeout_min_ms: 1500,
            election_timeout_max_ms: 3000,
            heartbeat_ms: 200,
            sync: true,
            auth_key: None,
            snapshot_threshold: 1024,
            snapshot_retention: 3,
        }
    }

    /// Set wire authentication from a shared secret (derived with
    /// Argon2id; never logged).
    pub fn with_secret(mut self, secret: &str) -> Result<Self, String> {
        self.auth_key = Some(AuthKey::from_secret(secret)?);
        Ok(self)
    }
}

/// The replicated state machine. `apply` is called exactly in log
/// order, once per committed non-empty entry, on every node. It must
/// be deterministic: the same entry must produce the same state
/// change (and ideally the same result) on every node. Restart
/// replay calls `apply` again for entries that were applied before
/// the restart unless the applier deduplicates by index (the SQL
/// applier does, via its watermark table).
pub trait Applier: Send {
    fn apply(&mut self, index: LogIndex, command: &[u8]) -> Result<Vec<u8>, String>;

    /// Apply a batch entry (one log entry, several commands,
    /// committed as a unit). The default applies sequentially and
    /// stops at the first error — earlier commands in the batch
    /// stay applied, so the default is *not* atomic. Appliers that
    /// can transact (the SQL applier does) override this for
    /// all-or-nothing semantics.
    fn apply_batch(&mut self, index: LogIndex, commands: &[Vec<u8>]) -> Result<Vec<u8>, String> {
        let mut results = Vec::new();
        for command in commands {
            results.push(self.apply(index, command)?);
        }
        Ok(results.join(&b"\n"[..]))
    }

    /// Read-only query against the applied state (leader reads after
    /// a quorum leadership check; see `Node::read`).
    fn read(&mut self, command: &[u8]) -> Result<Vec<u8>, String> {
        let _ = command;
        Err("reads are not supported by this applier".to_string())
    }

    /// Serialize the full state machine state as of the last applied
    /// entry, for log compaction / InstallSnapshot. Returning `Err`
    /// (the default) disables snapshots: the log grows forever and
    /// lagging followers replay it in full.
    fn snapshot(&mut self) -> Result<Vec<u8>, String> {
        Err("snapshots are not supported by this applier".to_string())
    }

    /// Replace the state machine state with a snapshot taken at
    /// `index`. After a successful restore, `applied_index` should
    /// report at least `index` and later entries apply on top.
    fn restore(&mut self, _payload: &[u8], _index: LogIndex) -> Result<(), String> {
        Err("snapshot restore is not supported by this applier".to_string())
    }

    /// Highest log index known to be reflected in the state
    /// machine, if the applier tracks one durably (the SQL applier
    /// reports its watermark). Used at startup to decide whether a
    /// persisted snapshot must be restored into the state machine.
    /// `None` (default) means "unknown": a persisted snapshot is
    /// restored unconditionally at startup and the log suffix then
    /// replays on top, so `apply` must tolerate replay.
    fn applied_index(&mut self) -> Option<LogIndex> {
        None
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProposeError {
    /// This node is not the leader (and could not forward).
    NotLeader {
        leader: Option<NodeId>,
    },
    /// The entry was appended but did not commit within the timeout.
    /// It may still commit later, or be overwritten by a new leader:
    /// the client must check before retrying non-idempotent writes.
    Timeout,
    /// Leadership was lost before the entry committed; same
    /// ambiguity as `Timeout`.
    LeadershipLost,
    /// The entry committed but the state machine rejected it (the
    /// same rejection happens on every node).
    Apply(String),
    Transport(String),
    Invalid(String),
}

impl std::fmt::Display for ProposeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProposeError::NotLeader { leader } => match leader {
                Some(id) => write!(f, "not leader (leader is node {id})"),
                None => write!(f, "not leader (no leader known)"),
            },
            ProposeError::Timeout => {
                write!(f, "write did not commit within timeout; outcome unknown")
            }
            ProposeError::LeadershipLost => {
                write!(f, "leadership lost before commit; outcome unknown")
            }
            ProposeError::Apply(m) => write!(f, "apply failed: {m}"),
            ProposeError::Transport(m) => write!(f, "transport error: {m}"),
            ProposeError::Invalid(m) => write!(f, "invalid request: {m}"),
        }
    }
}
impl std::error::Error for ProposeError {}

#[derive(Debug, Clone)]
pub struct NodeStatus {
    pub id: NodeId,
    pub role: Role,
    pub term: Term,
    pub leader_id: Option<NodeId>,
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
    pub last_log_index: LogIndex,
    /// Highest index compacted into a snapshot (0 = no snapshot).
    pub snapshot_index: LogIndex,
    /// Current voting members (effective membership from the log).
    pub peers: Vec<NodeId>,
    /// Non-voting learners this leader is catching up (leader-local
    /// state; empty on followers).
    pub learners: Vec<NodeId>,
}

impl NodeStatus {
    pub fn to_text(&self) -> String {
        format!(
            "id={} role={} term={} leader={} commit_index={} last_applied={} last_log_index={} snapshot_index={} peers={} learners={}",
            self.id,
            self.role.as_str(),
            self.term,
            self.leader_id
                .map(|id| id.to_string())
                .unwrap_or_else(|| "none".to_string()),
            self.commit_index,
            self.last_applied,
            self.last_log_index,
            self.snapshot_index,
            self.peers
                .iter()
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .join(","),
            if self.learners.is_empty() {
                "none".to_string()
            } else {
                self.learners
                    .iter()
                    .map(|id| id.to_string())
                    .collect::<Vec<_>>()
                    .join(",")
            }
        )
    }
}

// ---------------------------------------------------------------------------
// Persistence: raft-state.txt (term, voted_for) + raft-log.bin frames
// [len u32 LE][crc32 u32 LE][term u64 LE][index u64 LE][command]
// holding only the log suffix after the latest snapshot, plus
// snapshots/snapshot-<index>.snap files (see snapshot module).
// ---------------------------------------------------------------------------

struct Persist {
    dir: PathBuf,
    log_file: File,
    /// Byte offset of each suffix entry's frame, in log order.
    offsets: Vec<u64>,
    end: u64,
    sync: bool,
    /// Index the log suffix starts after (latest snapshot index).
    snapshot_index: LogIndex,
}

fn fsync_dir(dir: &Path) {
    if let Ok(file) = File::open(dir) {
        let _ = file.sync_all();
    }
}

fn encode_frame(entry: &Entry) -> Vec<u8> {
    let mut payload = Vec::with_capacity(16 + entry.command.len());
    payload.extend_from_slice(&entry.term.to_le_bytes());
    payload.extend_from_slice(&entry.index.to_le_bytes());
    payload.extend_from_slice(&entry.command);
    let mut frame = Vec::with_capacity(8 + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&vazi_core::crc32(&payload).to_le_bytes());
    frame.extend_from_slice(&payload);
    frame
}

struct Recovered {
    persist: Persist,
    term: Term,
    voted_for: Option<NodeId>,
    /// Log suffix entries (index > snapshot index, contiguous).
    log: Vec<Entry>,
    snapshot: Option<Snapshot>,
}

impl Persist {
    fn open(dir: &Path, sync: bool) -> Result<Recovered, String> {
        std::fs::create_dir_all(dir).map_err(|e| format!("create {}: {e}", dir.display()))?;
        // State file.
        let (mut term, mut voted_for) = (0u64, None);
        let state_path = dir.join("raft-state.txt");
        if let Ok(text) = std::fs::read_to_string(&state_path) {
            for line in text.lines() {
                if let Some(v) = line.strip_prefix("term=") {
                    term = v.trim().parse().unwrap_or(0);
                } else if let Some(v) = line.strip_prefix("voted_for=") {
                    let v = v.trim();
                    voted_for = if v == "none" { None } else { v.parse().ok() };
                }
            }
        }
        // Log file: recover the valid CRC prefix; a torn/corrupt
        // tail is truncated (it was never acknowledged as fsynced).
        let log_path = dir.join("raft-log.bin");
        let mut raw = Vec::new();
        if log_path.exists() {
            let mut file =
                File::open(&log_path).map_err(|e| format!("open {}: {e}", log_path.display()))?;
            file.read_to_end(&mut raw)
                .map_err(|e| format!("read log: {e}"))?;
        }
        let mut entries: Vec<Entry> = Vec::new();
        let mut pos = 0usize;
        while pos + 8 <= raw.len() {
            let len = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap()) as usize;
            let crc = u32::from_le_bytes(raw[pos + 4..pos + 8].try_into().unwrap());
            if len < 16 || pos + 8 + len > raw.len() {
                break;
            }
            let payload = &raw[pos + 8..pos + 8 + len];
            if vazi_core::crc32(payload) != crc {
                break;
            }
            let entry_term = u64::from_le_bytes(payload[0..8].try_into().unwrap());
            let index = u64::from_le_bytes(payload[8..16].try_into().unwrap());
            if let Some(prev) = entries.last() {
                if index != prev.index + 1 {
                    break;
                }
            } else if index == 0 {
                break;
            }
            entries.push(Entry {
                term: entry_term,
                index,
                command: payload[16..].to_vec(),
            });
            pos += 8 + len;
        }
        let torn_tail = pos < raw.len();

        // Snapshots: verify every file's checksum. A corrupt
        // snapshot that the log does not cover means committed
        // state exists only in that file: fail closed rather than
        // silently rolling back.
        let mut valid_snapshots: Vec<Snapshot> = Vec::new();
        let mut corrupt_snapshot_indexes: Vec<LogIndex> = Vec::new();
        for (index, _path) in snapshot::list_snapshots(dir) {
            match snapshot::load_snapshot(dir, index) {
                Ok(Some(snap)) => valid_snapshots.push(snap),
                Ok(None) => {}
                Err(e) => {
                    eprintln!("level=warn event=raft_snapshot_corrupt index={index} error=\"{e}\"");
                    corrupt_snapshot_indexes.push(index);
                }
            }
        }
        let last_log_index = entries.last().map(|e| e.index).unwrap_or(0);
        let first_log_index = entries.first().map(|e| e.index);
        // Choose the newest valid snapshot the log suffix can
        // continue from: suffix entries are those after the
        // snapshot and must start exactly at snapshot+1 (or the log
        // ends at/before the snapshot, e.g. a crash between
        // installing a snapshot and truncating the old log).
        let mut chosen: Option<Snapshot> = None;
        for snap in valid_snapshots.into_iter().rev() {
            let snap_index = snap.meta.last_included_index;
            let suffix_start = entries
                .iter()
                .find(|e| e.index > snap_index)
                .map(|e| e.index);
            let contiguous = match suffix_start {
                None => true,
                Some(start) => start == snap_index + 1,
            };
            // A snapshot older than a compacted log prefix cannot
            // bridge the gap.
            let bridges = match first_log_index {
                None => true,
                Some(first) => snap_index + 1 >= first || first == 1,
            };
            if contiguous && bridges {
                chosen = Some(snap);
                break;
            }
        }
        let snapshot_index = chosen
            .as_ref()
            .map(|s| s.meta.last_included_index)
            .unwrap_or(0);
        if let Some(first) = first_log_index {
            if first > 1 && snapshot_index + 1 != first && snapshot_index < first {
                return Err(format!(
                    "raft log starts at index {first} but no valid snapshot at index {} exists; refusing to start with a gap (restore the snapshot or the full log)",
                    first - 1
                ));
            }
        }
        for corrupt in &corrupt_snapshot_indexes {
            if *corrupt > last_log_index.max(snapshot_index) {
                return Err(format!(
                    "snapshot at index {corrupt} is corrupt and the log only reaches {last_log_index}; committed state in that snapshot cannot be recovered locally (restore from a peer by wiping this node's raft dir and rejoining, or restore a backup)"
                ));
            }
        }
        let suffix: Vec<Entry> = entries
            .into_iter()
            .filter(|e| e.index > snapshot_index)
            .collect();
        if let Some(first) = suffix.first() {
            if first.index != snapshot_index + 1 {
                return Err(format!(
                    "raft log suffix starts at {} after snapshot {snapshot_index}; gap in committed log",
                    first.index
                ));
            }
        }

        let mut persist = Persist {
            dir: dir.to_path_buf(),
            log_file: OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&log_path)
                .map_err(|e| format!("open {}: {e}", log_path.display()))?,
            offsets: Vec::new(),
            end: 0,
            sync,
            snapshot_index,
        };
        // Rewrite the log file when recovery dropped a prefix
        // (snapshot installed but log not yet compacted) or a torn
        // tail, so offsets on disk match the suffix exactly.
        let needs_rewrite = torn_tail
            || first_log_index
                .map(|f| f != snapshot_index + 1)
                .unwrap_or(false)
            || (suffix.is_empty() && !raw.is_empty());
        if needs_rewrite {
            persist.rewrite_log(&suffix, snapshot_index)?;
        } else {
            let mut offsets = Vec::with_capacity(suffix.len());
            let mut offset = 0u64;
            for entry in &suffix {
                offsets.push(offset);
                offset += encode_frame(entry).len() as u64;
            }
            persist.offsets = offsets;
            persist.end = offset;
            persist
                .log_file
                .seek(SeekFrom::Start(offset))
                .map_err(|e| e.to_string())?;
        }
        if sync {
            fsync_dir(dir);
        }
        Ok(Recovered {
            persist,
            term,
            voted_for,
            log: suffix,
            snapshot: chosen,
        })
    }

    fn persist_state(&self, term: Term, voted_for: Option<NodeId>) -> Result<(), String> {
        let tmp = self.dir.join("raft-state.txt.tmp");
        let text = format!(
            "term={term}\nvoted_for={}\n",
            voted_for
                .map(|id| id.to_string())
                .unwrap_or_else(|| "none".to_string())
        );
        {
            let mut file = File::create(&tmp).map_err(|e| e.to_string())?;
            file.write_all(text.as_bytes()).map_err(|e| e.to_string())?;
            if self.sync {
                file.sync_all().map_err(|e| e.to_string())?;
            }
        }
        std::fs::rename(&tmp, self.dir.join("raft-state.txt")).map_err(|e| e.to_string())?;
        if self.sync {
            fsync_dir(&self.dir);
        }
        Ok(())
    }

    fn append_entries(&mut self, entries: &[Entry]) -> Result<(), String> {
        for entry in entries {
            debug_assert_eq!(
                entry.index,
                self.snapshot_index + self.offsets.len() as u64 + 1,
                "append must continue the log suffix"
            );
            let frame = encode_frame(entry);
            self.offsets.push(self.end);
            self.log_file
                .write_all(&frame)
                .map_err(|e| format!("append log: {e}"))?;
            self.end += frame.len() as u64;
        }
        if self.sync && !entries.is_empty() {
            self.log_file
                .sync_all()
                .map_err(|e| format!("fsync log: {e}"))?;
        }
        Ok(())
    }

    /// Drop every suffix entry with index >= `from_index`.
    /// `from_index` must be after the snapshot: compacted entries
    /// are committed and can never be truncated.
    fn truncate_from(&mut self, from_index: LogIndex) -> Result<(), String> {
        if from_index <= self.snapshot_index {
            return Err(format!(
                "cannot truncate at {from_index}: already compacted into snapshot {}",
                self.snapshot_index
            ));
        }
        let keep = (from_index - self.snapshot_index - 1) as usize;
        if keep >= self.offsets.len() {
            return Ok(());
        }
        let new_end = self.offsets[keep];
        self.log_file
            .set_len(new_end)
            .map_err(|e| format!("truncate log: {e}"))?;
        self.log_file
            .seek(SeekFrom::Start(new_end))
            .map_err(|e| e.to_string())?;
        if self.sync {
            self.log_file.sync_all().map_err(|e| e.to_string())?;
        }
        self.offsets.truncate(keep);
        self.end = new_end;
        Ok(())
    }

    /// Atomically replace the log file with exactly `suffix`
    /// (entries after `snapshot_index`): temp file + fsync +
    /// rename + dir fsync. Used by compaction and snapshot install.
    fn rewrite_log(&mut self, suffix: &[Entry], snapshot_index: LogIndex) -> Result<(), String> {
        let tmp = self.dir.join("raft-log.bin.tmp");
        let mut offsets = Vec::with_capacity(suffix.len());
        let mut end = 0u64;
        {
            let mut file = File::create(&tmp).map_err(|e| e.to_string())?;
            for entry in suffix {
                let frame = encode_frame(entry);
                offsets.push(end);
                file.write_all(&frame)
                    .map_err(|e| format!("rewrite log: {e}"))?;
                end += frame.len() as u64;
            }
            if self.sync {
                file.sync_all().map_err(|e| e.to_string())?;
            }
        }
        std::fs::rename(&tmp, self.dir.join("raft-log.bin")).map_err(|e| e.to_string())?;
        if self.sync {
            fsync_dir(&self.dir);
        }
        self.log_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.dir.join("raft-log.bin"))
            .map_err(|e| e.to_string())?;
        self.log_file
            .seek(SeekFrom::Start(end))
            .map_err(|e| e.to_string())?;
        self.offsets = offsets;
        self.end = end;
        self.snapshot_index = snapshot_index;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Node
// ---------------------------------------------------------------------------

struct State {
    role: Role,
    current_term: Term,
    voted_for: Option<NodeId>,
    /// Log suffix after the snapshot (entries with
    /// index > snapshot_index, contiguous).
    log: Vec<Entry>,
    snapshot_index: LogIndex,
    snapshot_term: Term,
    /// Membership in effect at `snapshot_index` (bootstrap members
    /// when there is no snapshot yet).
    snapshot_members: Vec<(NodeId, Option<String>)>,
    /// Effective membership: `snapshot_members` plus every config
    /// entry in the log, committed or not (Raft single-server
    /// changes take effect when appended). Recomputed whenever the
    /// log changes.
    members: Vec<(NodeId, Option<String>)>,
    /// Non-voting learners this node (as leader) is catching up.
    /// Leader-local, not replicated: a new leader must re-add a
    /// learner before adding it as a member.
    learners: HashSet<NodeId>,
    commit_index: LogIndex,
    last_applied: LogIndex,
    leader_id: Option<NodeId>,
    election_deadline: Instant,
    next_index: HashMap<NodeId, LogIndex>,
    match_index: HashMap<NodeId, LogIndex>,
    /// Index of this leader's election no-op (0 when not leader).
    /// Membership changes require it to be committed first.
    leader_noop_index: LogIndex,
    /// Last applied index at which an automatic snapshot failed;
    /// avoids retrying (and logging) on every apply.
    snapshot_failed_at: Option<LogIndex>,
}

impl State {
    fn last_log_index(&self) -> LogIndex {
        self.snapshot_index + self.log.len() as u64
    }
    fn last_log_term(&self) -> Term {
        self.log
            .last()
            .map(|e| e.term)
            .unwrap_or(self.snapshot_term)
    }
    fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            Some(0)
        } else if index == self.snapshot_index {
            Some(self.snapshot_term)
        } else if index > self.snapshot_index {
            self.log
                .get((index - self.snapshot_index - 1) as usize)
                .map(|e| e.term)
        } else {
            None // compacted away
        }
    }
    fn entry_at(&self, index: LogIndex) -> Option<&Entry> {
        if index > self.snapshot_index {
            self.log.get((index - self.snapshot_index - 1) as usize)
        } else {
            None
        }
    }
    fn member_ids(&self) -> Vec<NodeId> {
        self.members.iter().map(|(id, _)| *id).collect()
    }
    fn is_member(&self, id: NodeId) -> bool {
        self.members.iter().any(|(member, _)| *member == id)
    }
    fn majority(&self) -> usize {
        self.members.len() / 2 + 1
    }
    /// Membership in effect at `index`: snapshot membership plus
    /// config entries up to `index`.
    fn members_at(&self, index: LogIndex) -> Vec<(NodeId, Option<String>)> {
        let mut members = self.snapshot_members.clone();
        for entry in &self.log {
            if entry.index > index {
                break;
            }
            if let Some(change) = decode_config(&entry.command) {
                apply_config_change(&mut members, &change);
            }
        }
        members
    }
    /// Latest config entry in the log, if any.
    fn latest_config_index(&self) -> Option<LogIndex> {
        self.log
            .iter()
            .rev()
            .find(|e| decode_config(&e.command).is_some())
            .map(|e| e.index)
    }
}

fn apply_config_change(members: &mut Vec<(NodeId, Option<String>)>, change: &ConfigChange) {
    if change.add {
        if let Some(slot) = members.iter_mut().find(|(id, _)| *id == change.node_id) {
            if change.addr.is_some() {
                slot.1 = change.addr.clone();
            }
        } else {
            members.push((change.node_id, change.addr.clone()));
            members.sort_by_key(|(id, _)| *id);
        }
    } else {
        members.retain(|(id, _)| *id != change.node_id);
    }
}

pub(crate) struct Inner {
    cfg: ClusterConfig,
    transport: Arc<dyn Transport>,
    applier: Mutex<Box<dyn Applier>>,
    state: Mutex<State>,
    changed: Condvar,
    persist: Mutex<Persist>,
    apply_lock: Mutex<()>,
    /// True while a background apply thread is scheduled/running
    /// (see `schedule_apply`): applying committed entries must not
    /// block AppendEntries acks or heartbeat rounds.
    apply_scheduled: AtomicBool,
    replicate_lock: Mutex<()>,
    apply_results: Mutex<HashMap<LogIndex, Result<Vec<u8>, String>>>,
    rng: Mutex<u64>,
    boot_id: u64,
    seq: AtomicU64,
    replay: Mutex<HashMap<(NodeId, u64), wire::ReplayWindow>>,
    /// Encoded latest snapshot envelope, cached so InstallSnapshot
    /// does not re-read it from disk on every heartbeat.
    snapshot_cache: Mutex<Option<(LogIndex, Arc<Vec<u8>>)>>,
    pub(crate) running: AtomicBool,
    tick_handle: Mutex<Option<std::thread::JoinHandle<()>>>,
}

#[derive(Clone)]
pub struct Node {
    pub(crate) inner: Arc<Inner>,
}

impl Node {
    pub fn start(
        cfg: ClusterConfig,
        transport: Arc<dyn Transport>,
        mut applier: Box<dyn Applier>,
    ) -> Result<Node, String> {
        if cfg.id == 0 {
            return Err("node id 0 is reserved for clients".to_string());
        }
        if cfg.peers.is_empty() {
            return Err("peers (bootstrap members) must not be empty".to_string());
        }
        let mut unique = cfg.peers.clone();
        unique.sort_unstable();
        unique.dedup();
        if unique.len() != cfg.peers.len() {
            return Err("peer ids must be unique".to_string());
        }
        if cfg.peers.contains(&0) {
            return Err("peer id 0 is reserved for clients".to_string());
        }
        if cfg.election_timeout_min_ms == 0
            || cfg.election_timeout_max_ms < cfg.election_timeout_min_ms
        {
            return Err("invalid election timeout range".to_string());
        }
        if cfg.auth_key.is_none() {
            eprintln!(
                "level=warn event=consensus_insecure_no_auth node={} message=\"no shared secret configured: consensus wire is plaintext and anyone who can reach this port can propose writes; set VAZI_CONSENSUS_SECRET / ClusterConfig::with_secret\"",
                cfg.id
            );
        }
        let recovered = Persist::open(&cfg.data_dir, cfg.sync)?;
        let bootstrap_members: Vec<(NodeId, Option<String>)> = cfg
            .peers
            .iter()
            .map(|id| (*id, cfg.peer_addrs.get(id).cloned()))
            .collect();
        let (snapshot_index, snapshot_term, snapshot_members) = match &recovered.snapshot {
            Some(snap) => (
                snap.meta.last_included_index,
                snap.meta.last_included_term,
                snap.meta.members.clone(),
            ),
            None => (0, 0, bootstrap_members),
        };
        // Restart recovery: if the state machine does not already
        // reflect the snapshot, restore it; the log suffix then
        // replays on top as commit advances. This also covers a
        // crash between persisting an installed snapshot and
        // restoring it into the state machine.
        if let Some(snap) = &recovered.snapshot {
            let needs_restore = match applier.applied_index() {
                Some(applied) => applied < snap.meta.last_included_index,
                None => true,
            };
            if needs_restore {
                applier
                    .restore(&snap.payload, snap.meta.last_included_index)
                    .map_err(|e| {
                        format!(
                            "restore snapshot at index {} into state machine: {e}",
                            snap.meta.last_included_index
                        )
                    })?;
            }
        }
        let snapshot_cache = recovered
            .snapshot
            .as_ref()
            .map(|snap| (snap.meta.last_included_index, Arc::new(snap.encode())));
        let seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0)
            ^ (cfg.id.wrapping_mul(0x9E37_79B9_7F4A_7C15))
            ^ (std::process::id() as u64) << 32;
        let boot_id = vazi_crypto::random_bytes(8)
            .ok()
            .and_then(|bytes| bytes.try_into().ok())
            .map(u64::from_le_bytes)
            .filter(|id| *id != 0)
            .unwrap_or(seed | 1);
        let mut state = State {
            role: Role::Follower,
            current_term: recovered.term,
            voted_for: recovered.voted_for,
            log: recovered.log,
            snapshot_index,
            snapshot_term,
            snapshot_members,
            members: Vec::new(),
            learners: HashSet::new(),
            commit_index: snapshot_index,
            last_applied: snapshot_index,
            leader_id: None,
            election_deadline: Instant::now() + Duration::from_millis(50),
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            leader_noop_index: 0,
            snapshot_failed_at: None,
        };
        state.members = state.members_at(state.last_log_index());
        // Learn bootstrap addresses too (joining node addresses,
        // members whose address is not in the snapshot yet).
        for (id, addr) in &cfg.peer_addrs {
            transport.add_peer(*id, Some(addr));
        }
        for (id, addr) in &state.members {
            transport.add_peer(*id, addr.as_deref());
        }
        let inner = Arc::new(Inner {
            cfg,
            transport,
            applier: Mutex::new(applier),
            state: Mutex::new(state),
            changed: Condvar::new(),
            persist: Mutex::new(recovered.persist),
            apply_lock: Mutex::new(()),
            apply_scheduled: AtomicBool::new(false),
            replicate_lock: Mutex::new(()),
            apply_results: Mutex::new(HashMap::new()),
            rng: Mutex::new(seed | 1),
            boot_id,
            seq: AtomicU64::new(1),
            replay: Mutex::new(HashMap::new()),
            snapshot_cache: Mutex::new(snapshot_cache),
            running: AtomicBool::new(true),
            tick_handle: Mutex::new(None),
        });
        // Randomise the first election deadline so a fresh cluster
        // does not split-vote in lockstep.
        {
            let mut state = inner.state.lock().unwrap();
            state.election_deadline = Instant::now() + inner.election_timeout();
        }
        let tick_inner = inner.clone();
        let handle = std::thread::spawn(move || tick_inner.tick_loop());
        *inner.tick_handle.lock().unwrap() = Some(handle);
        Ok(Node { inner })
    }

    pub fn id(&self) -> NodeId {
        self.inner.cfg.id
    }

    pub fn status(&self) -> NodeStatus {
        self.inner.status()
    }

    pub fn is_leader(&self) -> bool {
        self.inner.state.lock().unwrap().role == Role::Leader
    }

    /// Propose a write command. On a follower with a known leader the
    /// write is forwarded to the leader. Returns the applier's result
    /// bytes after the entry is committed (majority-fsynced) and
    /// applied on the leader.
    pub fn propose(&self, command: &[u8], timeout: Duration) -> Result<Vec<u8>, ProposeError> {
        if is_reserved_command(command) {
            return Err(ProposeError::Invalid(
                "command uses a reserved consensus prefix (batch/config entries are internal)"
                    .to_string(),
            ));
        }
        self.inner.propose_encoded(command, timeout, false, false)
    }

    /// Propose several commands as one log entry, replicated and
    /// committed as a unit (a multi-statement transaction). With
    /// `SqlApplier` the batch applies in one local transaction on
    /// every node: if any statement fails, none of them take effect
    /// (the entry still commits and the error is returned). Custom
    /// appliers get atomicity only if they override
    /// `Applier::apply_batch`.
    pub fn propose_batch(
        &self,
        commands: &[Vec<u8>],
        timeout: Duration,
    ) -> Result<Vec<u8>, ProposeError> {
        if commands.is_empty() {
            return Err(ProposeError::Invalid("batch must not be empty".to_string()));
        }
        for command in commands {
            if command.is_empty() || is_reserved_command(command) {
                return Err(ProposeError::Invalid(
                    "batch commands must be non-empty and not use reserved prefixes".to_string(),
                ));
            }
        }
        let encoded = encode_batch(commands);
        self.inner.propose_encoded(&encoded, timeout, false, false)
    }

    /// Quorum-checked leader read: the leader confirms it still holds
    /// leadership with a heartbeat round to a majority, waits until
    /// its applied index covers the commit index, then reads. On a
    /// follower with a known leader the read is forwarded. This is
    /// not a lease read; see docs for the exact guarantee.
    pub fn read(&self, command: &[u8], timeout: Duration) -> Result<Vec<u8>, ProposeError> {
        self.inner.read(command, timeout, false)
    }

    /// ReadIndex-style read barrier: confirm leadership with a
    /// quorum heartbeat round (forwarded to the leader from a
    /// follower) and return the leader's commit index at that
    /// moment. A caller that then waits for its local applied
    /// index to cover the returned index (see
    /// [`Node::wait_applied`]) and reads its local state machine
    /// sees every write acknowledged before the barrier started.
    /// The vazi-server integration uses this so reads keep full
    /// SQL fidelity (parameters, identity/grants, typed rows)
    /// instead of the applier's byte-oriented read.
    pub fn read_barrier(&self, timeout: Duration) -> Result<LogIndex, ProposeError> {
        self.inner.read_barrier(timeout, false)
    }

    /// Wait until this node's applied index covers `index` (or the
    /// timeout expires). Returns false on timeout/shutdown.
    pub fn wait_applied(&self, index: LogIndex, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.inner.state.lock().unwrap();
        loop {
            if state.last_applied >= index {
                return true;
            }
            if !self.inner.running.load(Ordering::SeqCst) {
                return false;
            }
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (guard, _) = self
                .inner
                .changed
                .wait_timeout(state, (deadline - now).min(Duration::from_millis(100)))
                .unwrap();
            state = guard;
        }
    }

    /// Add one voting member (single-server membership change).
    /// The new node must already be running as a learner (started
    /// with the existing members as its bootstrap `peers`, excluding
    /// itself) and reachable at `addr` when given. The leader first
    /// catches it up as a non-voting learner, then commits a config
    /// entry adding it; the change takes effect on every node as
    /// the entry replicates. Only one membership change may be in
    /// flight at a time. Forwarded to the leader from a follower.
    pub fn add_member(
        &self,
        node_id: NodeId,
        addr: Option<String>,
        timeout: Duration,
    ) -> Result<Vec<u8>, ProposeError> {
        self.inner
            .membership_change(true, node_id, addr, timeout, false)
    }

    /// Remove one voting member (single-server membership change).
    /// Removing the leader is allowed: it steps down once the
    /// config entry commits and the remaining members elect a new
    /// leader. The removed node stops campaigning once it learns
    /// the new config; shut it down or wipe/rejoin it to reuse it.
    pub fn remove_member(
        &self,
        node_id: NodeId,
        timeout: Duration,
    ) -> Result<Vec<u8>, ProposeError> {
        self.inner
            .membership_change(false, node_id, None, timeout, false)
    }

    /// Take a state-machine snapshot at the last applied index now
    /// and compact the log prefix it covers. Returns the snapshot
    /// index, or `None` when there is nothing new to compact.
    /// Automatic snapshots also run every
    /// `ClusterConfig::snapshot_threshold` applied entries.
    pub fn snapshot_now(&self) -> Result<Option<LogIndex>, String> {
        let _guard = self.inner.apply_lock.lock().unwrap();
        self.inner.take_snapshot_locked()
    }

    /// Stop the background tick thread. The node no longer elections
    /// or replicates; persisted state remains for restart.
    pub fn shutdown(&self) {
        self.inner.running.store(false, Ordering::SeqCst);
        if let Some(handle) = self.inner.tick_handle.lock().unwrap().take() {
            let _ = handle.join();
        }
    }

    /// Entry point for custom transports: authenticate and dispatch
    /// one envelope, returning the response envelope. Authentication
    /// or replay failures are `Err` and dispatch nothing.
    pub fn handle_envelope(&self, envelope: Envelope) -> Result<Envelope, String> {
        self.inner.handle_envelope(envelope)
    }
}

impl Inner {
    fn status(&self) -> NodeStatus {
        let state = self.state.lock().unwrap();
        let mut learners: Vec<NodeId> = state.learners.iter().copied().collect();
        learners.sort_unstable();
        NodeStatus {
            id: self.cfg.id,
            role: state.role,
            term: state.current_term,
            leader_id: state.leader_id,
            commit_index: state.commit_index,
            last_applied: state.last_applied,
            last_log_index: state.last_log_index(),
            snapshot_index: state.snapshot_index,
            peers: state.member_ids(),
            learners,
        }
    }

    fn election_timeout(&self) -> Duration {
        let mut rng = self.rng.lock().unwrap();
        // xorshift64*
        let mut x = *rng;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        *rng = x;
        let span = self.cfg.election_timeout_max_ms - self.cfg.election_timeout_min_ms;
        let offset = if span == 0 {
            0
        } else {
            (x.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 32) % (span + 1)
        };
        Duration::from_millis(self.cfg.election_timeout_min_ms + offset)
    }

    fn persist_state_locked(&self, state: &State) {
        let persist = self.persist.lock().unwrap();
        if let Err(e) = persist.persist_state(state.current_term, state.voted_for) {
            eprintln!(
                "level=error event=raft_persist_state_failed node={} error=\"{e}\"",
                self.cfg.id
            );
        }
    }

    /// Step down to follower at `term` (must be >= current term).
    /// Caller holds the state lock.
    fn step_down(&self, state: &mut State, term: Term) {
        if term > state.current_term {
            state.current_term = term;
            state.voted_for = None;
            self.persist_state_locked(state);
        }
        state.role = Role::Follower;
        state.leader_noop_index = 0;
        self.changed.notify_all();
    }

    /// Recompute effective membership from snapshot + log config
    /// entries and teach the transport any new addresses. Caller
    /// holds the state lock.
    fn refresh_membership(&self, state: &mut State) {
        state.members = state.members_at(state.last_log_index());
        for (id, addr) in &state.members {
            self.transport.add_peer(*id, addr.as_deref());
        }
    }

    /// Seal, send and authenticate the response to one RPC.
    fn send_rpc(&self, to: NodeId, rpc: Rpc) -> Result<RpcResponse, String> {
        self.send_rpc_with_timeout(to, rpc, PEER_RPC_TIMEOUT)
    }

    fn send_rpc_with_timeout(
        &self,
        to: NodeId,
        rpc: Rpc,
        timeout: Duration,
    ) -> Result<RpcResponse, String> {
        let seq = self.seq.fetch_add(1, Ordering::SeqCst);
        let request = Envelope::request(
            self.cfg.auth_key.as_ref(),
            self.cfg.id,
            self.boot_id,
            seq,
            &rpc,
        )?;
        let response = self
            .transport
            .send_with_timeout(to, request.clone(), timeout)?;
        if response.sender_id != to {
            return Err(format!(
                "authentication failed: response sender {} is not node {to}",
                response.sender_id
            ));
        }
        response.open_response(self.cfg.auth_key.as_ref(), &request)
    }

    pub(crate) fn handle_envelope(
        self: &Arc<Self>,
        envelope: Envelope,
    ) -> Result<Envelope, String> {
        let rpc = envelope.open_request(self.cfg.auth_key.as_ref())?;
        // Replay protection: sequence numbers are monotonic per
        // (sender, boot); a captured frame cannot be re-sent.
        {
            let mut replay = self.replay.lock().unwrap();
            // Bound memory: keep at most a few boots per sender.
            let boots_for_sender = replay
                .keys()
                .filter(|(sender, _)| *sender == envelope.sender_id)
                .count();
            if boots_for_sender > 8 && !replay.contains_key(&(envelope.sender_id, envelope.boot_id))
            {
                replay.retain(|(sender, _), _| *sender != envelope.sender_id);
            }
            let window = replay
                .entry((envelope.sender_id, envelope.boot_id))
                .or_default();
            if !window.check_and_record(envelope.seq) {
                return Err("authentication failed: replayed or stale sequence".to_string());
            }
        }
        // The envelope sender must match the identity claimed inside
        // peer RPCs (the seal covers both, so this binds them).
        let claimed = match &rpc {
            Rpc::RequestVote { candidate_id, .. } => Some(*candidate_id),
            Rpc::AppendEntries { leader_id, .. } => Some(*leader_id),
            Rpc::InstallSnapshot { leader_id, .. } => Some(*leader_id),
            _ => None,
        };
        if let Some(claimed) = claimed {
            if claimed != envelope.sender_id {
                return Err(
                    "authentication failed: envelope sender does not match RPC identity"
                        .to_string(),
                );
            }
        }
        let response = self.handle_rpc(rpc);
        Envelope::response(
            self.cfg.auth_key.as_ref(),
            self.cfg.id,
            self.boot_id,
            &envelope,
            &response,
        )
    }

    /// Apply committed entries on a background thread (coalesced:
    /// at most one such thread per node). Applying involves SQL
    /// execution and fsyncs; doing it inline delayed AppendEntries
    /// acks and heartbeat rounds long enough under load for
    /// followers to campaign and depose a healthy leader.
    fn schedule_apply(self: &Arc<Self>) {
        if self.apply_scheduled.swap(true, Ordering::SeqCst) {
            return;
        }
        let inner = self.clone();
        std::thread::spawn(move || loop {
            inner.apply_committed();
            inner.apply_scheduled.store(false, Ordering::SeqCst);
            let needs_apply = {
                let state = inner.state.lock().unwrap();
                state.commit_index > state.last_applied
            };
            // Re-arm if commit advanced while we were applying;
            // if another thread already re-armed, it owns the work.
            if !needs_apply || inner.apply_scheduled.swap(true, Ordering::SeqCst) {
                break;
            }
        });
    }

    /// One replication round under `replicate_lock`, returning
    /// `(member acks, commit advanced)`. Applying newly committed
    /// entries is the caller's job, after the lock is released, so
    /// SQL apply latency never blocks heartbeats. With `try_only`,
    /// returns `None` instead of waiting for a round in progress.
    fn replicate_round(self: &Arc<Self>, try_only: bool) -> Option<(usize, bool)> {
        let result = if try_only {
            let _guard = self.replicate_lock.try_lock().ok()?;
            self.replicate_all_locked()
        } else {
            let _guard = self.replicate_lock.lock().unwrap();
            self.replicate_all_locked()
        };
        Some(result)
    }

    fn tick_loop(self: Arc<Self>) {
        let mut last_heartbeat = Instant::now() - Duration::from_millis(self.cfg.heartbeat_ms);
        while self.running.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
            if !self.running.load(Ordering::SeqCst) {
                break;
            }
            let (role, deadline, is_member) = {
                let state = self.state.lock().unwrap();
                (
                    state.role,
                    state.election_deadline,
                    state.is_member(self.cfg.id),
                )
            };
            match role {
                Role::Leader => {
                    if last_heartbeat.elapsed() >= Duration::from_millis(self.cfg.heartbeat_ms) {
                        // Only stamp the heartbeat when a round
                        // actually runs: if a propose-triggered
                        // round holds the lock, retry on the next
                        // tick instead of silently skipping a whole
                        // heartbeat interval.
                        if let Some((_, commit_advanced)) = self.replicate_round(true) {
                            last_heartbeat = Instant::now();
                            if commit_advanced {
                                self.schedule_apply();
                            }
                        }
                    }
                }
                Role::Follower | Role::Candidate => {
                    // Learners and removed members never campaign:
                    // they cannot win a majority of the current
                    // config and would only disrupt it with term
                    // bumps.
                    if is_member && Instant::now() >= deadline {
                        self.start_election();
                        last_heartbeat =
                            Instant::now() - Duration::from_millis(self.cfg.heartbeat_ms);
                    }
                }
            }
        }
    }

    fn start_election(self: &Arc<Self>) {
        let (term, last_index, last_term, peers, majority) = {
            let mut state = self.state.lock().unwrap();
            if !state.is_member(self.cfg.id) {
                return;
            }
            state.role = Role::Candidate;
            state.current_term += 1;
            state.voted_for = Some(self.cfg.id);
            state.leader_id = None;
            state.leader_noop_index = 0;
            state.election_deadline = Instant::now() + self.election_timeout();
            self.persist_state_locked(&state);
            (
                state.current_term,
                state.last_log_index(),
                state.last_log_term(),
                state
                    .member_ids()
                    .into_iter()
                    .filter(|id| *id != self.cfg.id)
                    .collect::<Vec<_>>(),
                state.majority(),
            )
        };
        if peers.is_empty() {
            self.become_leader(term);
            return;
        }
        let rpc = Rpc::RequestVote {
            term,
            candidate_id: self.cfg.id,
            last_log_index: last_index,
            last_log_term: last_term,
        };
        let responses: Vec<(NodeId, Result<RpcResponse, String>)> = std::thread::scope(|scope| {
            let handles: Vec<_> = peers
                .iter()
                .map(|peer| {
                    let rpc = rpc.clone();
                    scope.spawn(move || (*peer, self.send_rpc(*peer, rpc)))
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().unwrap_or((0, Err("vote thread panicked".into()))))
                .collect()
        });
        let mut votes: HashSet<NodeId> = HashSet::from([self.cfg.id]);
        for (peer, response) in responses {
            if let Ok(RpcResponse::Vote {
                term: resp_term,
                granted,
            }) = response
            {
                if resp_term > term {
                    let mut state = self.state.lock().unwrap();
                    if resp_term > state.current_term {
                        self.step_down(&mut state, resp_term);
                    }
                    return;
                }
                if granted {
                    votes.insert(peer);
                }
            }
        }
        if votes.len() >= majority {
            self.become_leader(term);
        }
    }

    fn become_leader(self: &Arc<Self>, term: Term) {
        {
            let mut state = self.state.lock().unwrap();
            if state.role != Role::Candidate
                || state.current_term != term
                || !state.is_member(self.cfg.id)
            {
                return;
            }
            state.role = Role::Leader;
            state.leader_id = Some(self.cfg.id);
            let last = state.last_log_index();
            let mut targets: Vec<NodeId> = state.member_ids();
            for learner in &state.learners {
                if !targets.contains(learner) {
                    targets.push(*learner);
                }
            }
            state.next_index = targets.iter().map(|id| (*id, last + 1)).collect();
            state.match_index = targets.iter().map(|id| (*id, 0)).collect();
            state.match_index.insert(self.cfg.id, last);
            // No-op entry in the new term: committing it also commits
            // every prior-term entry before it (Raft §5.4.2).
            let noop = Entry {
                term,
                index: last + 1,
                command: Vec::new(),
            };
            let mut persist = self.persist.lock().unwrap();
            if let Err(e) = persist.append_entries(std::slice::from_ref(&noop)) {
                eprintln!(
                    "level=error event=raft_noop_append_failed node={} error=\"{e}\"",
                    self.cfg.id
                );
                state.role = Role::Follower;
                return;
            }
            drop(persist);
            state.leader_noop_index = noop.index;
            state.log.push(noop);
            state.match_index.insert(self.cfg.id, last + 1);
            self.changed.notify_all();
        }
        // Assert leadership immediately rather than waiting a
        // heartbeat interval.
        if let Some((_, commit_advanced)) = self.replicate_round(true) {
            if commit_advanced {
                self.schedule_apply();
            }
        }
    }

    /// Encoded latest snapshot envelope, from cache or disk.
    fn snapshot_bytes(&self, index: LogIndex) -> Option<Arc<Vec<u8>>> {
        {
            let cache = self.snapshot_cache.lock().unwrap();
            if let Some((cached_index, bytes)) = &*cache {
                if *cached_index == index {
                    return Some(bytes.clone());
                }
            }
        }
        match snapshot::load_snapshot(&self.cfg.data_dir, index) {
            Ok(Some(snap)) => {
                let bytes = Arc::new(snap.encode());
                *self.snapshot_cache.lock().unwrap() = Some((index, bytes.clone()));
                Some(bytes)
            }
            Ok(None) => None,
            Err(e) => {
                eprintln!(
                    "level=error event=raft_snapshot_load_failed node={} index={index} error=\"{e}\"",
                    self.cfg.id
                );
                None
            }
        }
    }

    /// One replication round to every member and learner. Caller
    /// holds `replicate_lock`. Returns `(acks, commit_advanced)`:
    /// the number of *members* that acked with the leader's current
    /// term (used by quorum reads) and whether the commit index
    /// moved. The caller applies newly committed entries after
    /// releasing `replicate_lock`.
    fn replicate_all_locked(&self) -> (usize, bool) {
        enum Job {
            Append { prev_index: LogIndex, sent: usize },
            Snapshot { index: LogIndex },
        }
        let (term, rpcs) = {
            let state = self.state.lock().unwrap();
            if state.role != Role::Leader {
                return (0, false);
            }
            let mut targets: Vec<NodeId> = state
                .member_ids()
                .into_iter()
                .filter(|id| *id != self.cfg.id)
                .collect();
            for learner in &state.learners {
                if *learner != self.cfg.id && !targets.contains(learner) {
                    targets.push(*learner);
                }
            }
            let rpcs: Vec<(NodeId, Rpc, Job)> = targets
                .iter()
                .filter_map(|peer| {
                    let next = state
                        .next_index
                        .get(peer)
                        .copied()
                        .unwrap_or(state.last_log_index() + 1)
                        .clamp(1, state.last_log_index() + 1);
                    if next <= state.snapshot_index && state.snapshot_index > 0 {
                        // The entries this follower needs are
                        // compacted away: send the snapshot.
                        let data = self.snapshot_bytes(state.snapshot_index)?;
                        return Some((
                            *peer,
                            Rpc::InstallSnapshot {
                                term: state.current_term,
                                leader_id: self.cfg.id,
                                last_included_index: state.snapshot_index,
                                last_included_term: state.snapshot_term,
                                data: (*data).clone(),
                            },
                            Job::Snapshot {
                                index: state.snapshot_index,
                            },
                        ));
                    }
                    let prev_index = next - 1;
                    let prev_term = state.term_at(prev_index).unwrap_or(0);
                    // Batch cap: 256 entries or ~4 MiB of commands.
                    let mut entries = Vec::new();
                    let mut bytes = 0usize;
                    let start = (next - state.snapshot_index - 1) as usize;
                    for entry in state.log.iter().skip(start) {
                        if entries.len() >= 256 || bytes > 4 * 1024 * 1024 {
                            break;
                        }
                        bytes += entry.command.len();
                        entries.push(entry.clone());
                    }
                    let sent = entries.len();
                    Some((
                        *peer,
                        Rpc::AppendEntries {
                            term: state.current_term,
                            leader_id: self.cfg.id,
                            prev_log_index: prev_index,
                            prev_log_term: prev_term,
                            leader_commit: state.commit_index,
                            entries,
                        },
                        Job::Append { prev_index, sent },
                    ))
                })
                .collect();
            (state.current_term, rpcs)
        };
        if rpcs.is_empty() {
            // Single-member cluster: our own match index is a
            // majority, so commit can advance with no RPCs.
            let mut state = self.state.lock().unwrap();
            let advanced = self.advance_commit_locked(&mut state);
            return (0, advanced);
        }
        let responses: Vec<(NodeId, Job, Result<RpcResponse, String>)> =
            std::thread::scope(|scope| {
                let handles: Vec<_> = rpcs
                    .into_iter()
                    .map(|(peer, rpc, job)| {
                        let timeout = match job {
                            Job::Snapshot { .. } => SNAPSHOT_RPC_TIMEOUT,
                            Job::Append { .. } => PEER_RPC_TIMEOUT,
                        };
                        scope.spawn(move || {
                            (peer, job, self.send_rpc_with_timeout(peer, rpc, timeout))
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|h| {
                        h.join().unwrap_or((
                            0,
                            Job::Append {
                                prev_index: 0,
                                sent: 0,
                            },
                            Err("replication thread panicked".into()),
                        ))
                    })
                    .collect()
            });
        let mut acks = 0usize;
        let commit_advanced;
        {
            let mut state = self.state.lock().unwrap();
            if state.role != Role::Leader || state.current_term != term {
                return (acks, false);
            }
            for (peer, job, response) in responses {
                let resp_term = match &response {
                    Ok(RpcResponse::Append { term, .. }) => *term,
                    Ok(RpcResponse::Snapshot { term, .. }) => *term,
                    _ => continue,
                };
                if resp_term > term {
                    self.step_down(&mut state, resp_term);
                    return (acks, false);
                }
                if resp_term == term && state.is_member(peer) {
                    acks += 1;
                }
                match (job, response) {
                    (
                        Job::Append { prev_index, sent },
                        Ok(RpcResponse::Append {
                            success,
                            conflict_index,
                            conflict_term,
                            ..
                        }),
                    ) => {
                        if success {
                            let matched = prev_index + sent as u64;
                            let current = state.match_index.get(&peer).copied().unwrap_or(0);
                            if matched > current {
                                state.match_index.insert(peer, matched);
                            }
                            let next = state.next_index.get(&peer).copied().unwrap_or(1);
                            state.next_index.insert(peer, next.max(matched + 1));
                        } else {
                            // Fast backtracking via the follower's
                            // conflict hint. May go at/below the
                            // snapshot index, which switches the
                            // next round to InstallSnapshot.
                            let mut next = if conflict_term > 0 {
                                match state.log.iter().rposition(|e| e.term == conflict_term) {
                                    Some(pos) => state.snapshot_index + pos as u64 + 2,
                                    None => conflict_index,
                                }
                            } else {
                                conflict_index
                            };
                            let current_next = state
                                .next_index
                                .get(&peer)
                                .copied()
                                .unwrap_or(state.last_log_index() + 1);
                            next = next.min(current_next.saturating_sub(1).max(1));
                            let clamped = next.clamp(1, state.last_log_index() + 1);
                            state.next_index.insert(peer, clamped);
                        }
                    }
                    (Job::Snapshot { index }, Ok(RpcResponse::Snapshot { success: true, .. })) => {
                        let current = state.match_index.get(&peer).copied().unwrap_or(0);
                        if index > current {
                            state.match_index.insert(peer, index);
                        }
                        state.next_index.insert(peer, index + 1);
                    }
                    _ => {}
                }
            }
            commit_advanced = self.advance_commit_locked(&mut state);
        }
        (acks, commit_advanced)
    }

    /// Leader-only: advance commit to the highest index replicated
    /// on a majority of members whose entry is from the current
    /// term.
    fn advance_commit_locked(&self, state: &mut State) -> bool {
        if state.role != Role::Leader {
            return false;
        }
        let majority = state.majority();
        let mut candidate = state.last_log_index();
        while candidate > state.commit_index {
            if state.term_at(candidate) == Some(state.current_term) {
                let replicated = state
                    .members
                    .iter()
                    .filter(|(id, _)| state.match_index.get(id).copied().unwrap_or(0) >= candidate)
                    .count();
                if replicated >= majority {
                    state.commit_index = candidate;
                    self.changed.notify_all();
                    return true;
                }
            }
            candidate -= 1;
        }
        false
    }

    /// Apply committed entries in order. Serialised by `apply_lock`;
    /// safe to call from any thread after commit advances. Also
    /// triggers automatic snapshots and leader step-down after a
    /// committed self-removal.
    fn apply_committed(&self) {
        let _guard = self.apply_lock.lock().unwrap();
        loop {
            let entry = {
                let state = self.state.lock().unwrap();
                if state.last_applied >= state.commit_index {
                    break;
                }
                match state.entry_at(state.last_applied + 1) {
                    Some(entry) => entry.clone(),
                    None => break, // covered by snapshot; last_applied already >= it
                }
            };
            let result = if entry.command.is_empty() {
                Ok(Vec::new())
            } else if let Some(change) = decode_config(&entry.command) {
                // Membership already took effect when the entry was
                // appended; applying it just records the result.
                let _ = change;
                let state = self.state.lock().unwrap();
                Ok(format!(
                    "members={}",
                    state
                        .member_ids()
                        .iter()
                        .map(|id| id.to_string())
                        .collect::<Vec<_>>()
                        .join(",")
                )
                .into_bytes())
            } else if entry.command.starts_with(BATCH_PREFIX) {
                match decode_batch(&entry.command) {
                    Ok(commands) => self
                        .applier
                        .lock()
                        .unwrap()
                        .apply_batch(entry.index, &commands),
                    Err(e) => Err(e),
                }
            } else {
                self.applier
                    .lock()
                    .unwrap()
                    .apply(entry.index, &entry.command)
            };
            {
                let mut results = self.apply_results.lock().unwrap();
                results.insert(entry.index, result);
                // Bound memory: keep only recent results. A proposer
                // waiting on an older index than this has long since
                // timed out.
                if results.len() > 4096 {
                    let cutoff = entry.index.saturating_sub(2048);
                    results.retain(|index, _| *index > cutoff);
                }
            }
            let mut state = self.state.lock().unwrap();
            if entry.index > state.last_applied {
                state.last_applied = entry.index;
            }
            self.changed.notify_all();
        }
        // A leader removed by a committed config entry steps down;
        // the remaining members elect a successor.
        {
            let mut state = self.state.lock().unwrap();
            if state.role == Role::Leader
                && !state
                    .members_at(state.last_applied)
                    .iter()
                    .any(|(id, _)| *id == self.cfg.id)
            {
                eprintln!(
                    "level=info event=raft_leader_removed_step_down node={}",
                    self.cfg.id
                );
                let term = state.current_term;
                self.step_down(&mut state, term);
                state.leader_id = None;
                state.election_deadline = Instant::now() + self.election_timeout();
            }
        }
        // Automatic snapshot + compaction.
        if self.cfg.snapshot_threshold > 0 {
            let due = {
                let state = self.state.lock().unwrap();
                state.last_applied >= state.snapshot_index + self.cfg.snapshot_threshold
                    && state
                        .snapshot_failed_at
                        .map(|failed| state.last_applied >= failed + self.cfg.snapshot_threshold)
                        .unwrap_or(true)
            };
            if due {
                if let Err(e) = self.take_snapshot_locked() {
                    eprintln!(
                        "level=warn event=raft_auto_snapshot_failed node={} error=\"{e}\"",
                        self.cfg.id
                    );
                }
            }
        }
    }

    /// Snapshot the state machine at `last_applied` and compact the
    /// log prefix. Caller holds `apply_lock`, so the applier state
    /// is exactly the state at `last_applied`. The snapshot file is
    /// persisted (fsynced, retention-pruned) before the log is
    /// rewritten, so a crash in between recovers from
    /// snapshot + full log.
    fn take_snapshot_locked(&self) -> Result<Option<LogIndex>, String> {
        let (index, term, members) = {
            let state = self.state.lock().unwrap();
            if state.last_applied <= state.snapshot_index {
                return Ok(None);
            }
            (
                state.last_applied,
                state
                    .term_at(state.last_applied)
                    .unwrap_or(state.snapshot_term),
                state.members_at(state.last_applied),
            )
        };
        let payload = match self.applier.lock().unwrap().snapshot() {
            Ok(payload) => payload,
            Err(e) => {
                let mut state = self.state.lock().unwrap();
                state.snapshot_failed_at = Some(index);
                return Err(e);
            }
        };
        let snap = Snapshot {
            meta: SnapshotMeta {
                last_included_index: index,
                last_included_term: term,
                members: members.clone(),
            },
            payload,
        };
        snapshot::store_snapshot(
            &self.cfg.data_dir,
            &snap,
            self.cfg.snapshot_retention,
            self.cfg.sync,
        )?;
        let encoded = Arc::new(snap.encode());
        let mut state = self.state.lock().unwrap();
        // Another snapshot may have landed while we serialized.
        if index <= state.snapshot_index {
            return Ok(None);
        }
        let suffix: Vec<Entry> = state
            .log
            .iter()
            .filter(|e| e.index > index)
            .cloned()
            .collect();
        {
            let mut persist = self.persist.lock().unwrap();
            persist.rewrite_log(&suffix, index)?;
        }
        state.log = suffix;
        state.snapshot_index = index;
        state.snapshot_term = term;
        state.snapshot_members = members;
        state.snapshot_failed_at = None;
        self.refresh_membership(&mut state);
        *self.snapshot_cache.lock().unwrap() = Some((index, encoded));
        self.changed.notify_all();
        Ok(Some(index))
    }

    fn propose_encoded(
        self: &Arc<Self>,
        command: &[u8],
        timeout: Duration,
        forwarded: bool,
        allow_config: bool,
    ) -> Result<Vec<u8>, ProposeError> {
        if command.is_empty() {
            return Err(ProposeError::Invalid(
                "empty command is reserved for leader no-op entries".to_string(),
            ));
        }
        if command.starts_with(CONFIG_PREFIX) && !allow_config {
            return Err(ProposeError::Invalid(
                "config entries are internal (use add_member/remove_member)".to_string(),
            ));
        }
        let deadline = Instant::now() + timeout;
        // Obtain leadership or forward to the leader, retrying
        // within the caller's deadline. A single attempt used to
        // fail the write outright whenever it raced an election:
        // this node had just stepped down (no leader known yet) or
        // the hinted leader had just lost leadership. Only
        // `NotLeader` outcomes are retried — the entry was
        // definitely not appended then. `Timeout`/`LeadershipLost`/
        // transport errors are ambiguous (the entry may commit)
        // and are returned as-is so a non-idempotent write is
        // never silently duplicated.
        let (index, term) = loop {
            let leader_hint = {
                let mut state = self.state.lock().unwrap();
                if state.role == Role::Leader && state.is_member(self.cfg.id) {
                    let entry = Entry {
                        term: state.current_term,
                        index: state.last_log_index() + 1,
                        command: command.to_vec(),
                    };
                    {
                        let mut persist = self.persist.lock().unwrap();
                        persist
                            .append_entries(std::slice::from_ref(&entry))
                            .map_err(ProposeError::Transport)?;
                    }
                    state.match_index.insert(self.cfg.id, entry.index);
                    let term = state.current_term;
                    let index = entry.index;
                    let is_config = decode_config(&entry.command).is_some();
                    state.log.push(entry);
                    if is_config {
                        // Single-server changes take effect on append.
                        self.refresh_membership(&mut state);
                    }
                    break (index, term);
                }
                state.leader_id
            };
            if forwarded {
                // The origin node retries with a fresher hint.
                return Err(ProposeError::NotLeader {
                    leader: leader_hint,
                });
            }
            if let Some(leader) = leader_hint.filter(|leader| *leader != self.cfg.id) {
                // Wait longer than the leader's own propose budget
                // so the transport cannot cut off a committing
                // write (the old fixed 5 s IO timeout did exactly
                // that to forwarded writes under load).
                let remaining = deadline.saturating_duration_since(Instant::now());
                match self.forward_write(leader, command, remaining + Duration::from_secs(5)) {
                    Ok(bytes) => return Ok(bytes),
                    Err(ProposeError::NotLeader { .. }) => {
                        if Instant::now() >= deadline {
                            return Err(ProposeError::NotLeader {
                                leader: self.state.lock().unwrap().leader_id,
                            });
                        }
                        std::thread::sleep(Duration::from_millis(50));
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
            if Instant::now() >= deadline {
                return Err(ProposeError::NotLeader {
                    leader: leader_hint,
                });
            }
            // No leader known (election in progress): wait briefly
            // for one to emerge instead of failing the write.
            let slice = deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(25));
            let state = self.state.lock().unwrap();
            let _ = self.changed.wait_timeout(state, slice).unwrap();
        };
        // Replicate now instead of waiting for the next heartbeat.
        if let Some((_, commit_advanced)) = self.replicate_round(false) {
            if commit_advanced {
                self.apply_committed();
            }
        }
        // Wait for commit + apply. While still leader, drive
        // re-replication periodically rather than relying solely
        // on the tick thread (whose rounds can be skipped/starved
        // under load). If leadership is lost, keep waiting until
        // the deadline: the entry may still commit under the new
        // leader, in which case the write succeeds with its real
        // result instead of an ambiguous error. It is only
        // `LeadershipLost` once the entry is provably overwritten.
        let mut lost_leadership = false;
        loop {
            let (last_applied, commit_index, leader_same_term, entry_term, snapshot_index) = {
                let state = self.state.lock().unwrap();
                (
                    state.last_applied,
                    state.commit_index,
                    state.role == Role::Leader && state.current_term == term,
                    state.entry_at(index).map(|entry| entry.term),
                    state.snapshot_index,
                )
            };
            if !leader_same_term {
                lost_leadership = true;
            }
            if last_applied >= index {
                // The applied entry at our index is ours if it is
                // still in the log with our term, or was compacted
                // into a snapshot while we continuously held
                // leadership (only committed entries compact, and
                // no other leader could have overwritten it then).
                if entry_term == Some(term) || (!lost_leadership && snapshot_index >= index) {
                    let result = self
                        .apply_results
                        .lock()
                        .unwrap()
                        .get(&index)
                        .cloned()
                        .unwrap_or(Ok(Vec::new()));
                    return result.map_err(ProposeError::Apply);
                }
                return Err(ProposeError::LeadershipLost);
            }
            match entry_term {
                // A different entry now occupies our index, or our
                // entry was truncated away: it can never commit.
                Some(other_term) if other_term != term => {
                    return Err(ProposeError::LeadershipLost);
                }
                None if snapshot_index < index => {
                    return Err(ProposeError::LeadershipLost);
                }
                _ => {}
            }
            if commit_index >= index {
                self.apply_committed();
                let applied_now = self.state.lock().unwrap().last_applied;
                if applied_now > last_applied {
                    continue;
                }
                // Apply made no progress (should not happen for a
                // committed entry); fall through to the timed wait
                // instead of spinning.
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(ProposeError::Timeout);
            }
            let slice = if leader_same_term {
                Duration::from_millis(self.cfg.heartbeat_ms.clamp(25, 200))
            } else {
                Duration::from_millis(50)
            }
            .min(deadline - now);
            {
                let state = self.state.lock().unwrap();
                let _ = self.changed.wait_timeout(state, slice).unwrap();
            }
            if leader_same_term {
                if let Some((_, commit_advanced)) = self.replicate_round(false) {
                    if commit_advanced {
                        self.apply_committed();
                    }
                }
            }
        }
    }

    /// Map a leader's client-RPC error message back to the typed
    /// error. The message strings are `ProposeError`'s `Display`.
    fn map_client_error(message: String, leader_hint: Option<NodeId>) -> ProposeError {
        if message.starts_with("not leader") {
            ProposeError::NotLeader {
                leader: leader_hint,
            }
        } else if message.starts_with("apply failed") {
            ProposeError::Apply(message.trim_start_matches("apply failed: ").to_string())
        } else if message.starts_with("leadership lost") {
            ProposeError::LeadershipLost
        } else if message.starts_with("write did not commit") {
            ProposeError::Timeout
        } else if message.starts_with("invalid request") {
            ProposeError::Invalid(message.trim_start_matches("invalid request: ").to_string())
        } else {
            ProposeError::Transport(message)
        }
    }

    fn forward_write(
        &self,
        leader: NodeId,
        command: &[u8],
        timeout: Duration,
    ) -> Result<Vec<u8>, ProposeError> {
        match self.send_rpc_with_timeout(
            leader,
            Rpc::ClientWrite {
                command: command.to_vec(),
                forwarded: true,
            },
            timeout,
        ) {
            Ok(RpcResponse::Client {
                result,
                leader_hint,
            }) => result.map_err(|message| Self::map_client_error(message, leader_hint)),
            Ok(_) => Err(ProposeError::Transport(
                "unexpected response to forwarded write".to_string(),
            )),
            Err(e) => Err(ProposeError::Transport(e)),
        }
    }

    fn membership_change(
        self: &Arc<Self>,
        add: bool,
        node_id: NodeId,
        addr: Option<String>,
        timeout: Duration,
        forwarded: bool,
    ) -> Result<Vec<u8>, ProposeError> {
        if node_id == 0 {
            return Err(ProposeError::Invalid(
                "node id 0 is reserved for clients".to_string(),
            ));
        }
        if let Some(addr) = &addr {
            if addr.parse::<std::net::SocketAddr>().is_err() {
                return Err(ProposeError::Invalid(format!(
                    "membership address {addr:?} is not a socket address"
                )));
            }
        }
        let deadline = Instant::now() + timeout;
        // Retry within the deadline when an attempt races an
        // election (stale leader hint, leadership lost during
        // learner catch-up, config entry overwritten). Retrying a
        // membership change is safe: the one-change-at-a-time guard
        // below waits for any earlier config entry to commit, and
        // once a config entry for this change has been attempted,
        // finding the node already in the desired state is success
        // (that entry committed under another leader).
        let mut attempted_config = false;
        loop {
            let attempt: Result<Vec<u8>, ProposeError> = 'attempt: {
                let leader_hint = {
                    let state = self.state.lock().unwrap();
                    if state.role == Role::Leader && state.is_member(self.cfg.id) {
                        None
                    } else {
                        Some(state.leader_id)
                    }
                };
                if let Some(leader_hint) = leader_hint {
                    if forwarded {
                        break 'attempt Err(ProposeError::NotLeader {
                            leader: leader_hint,
                        });
                    }
                    match leader_hint.filter(|leader| *leader != self.cfg.id) {
                        Some(leader) => {
                            attempted_config = true;
                            let remaining = deadline.saturating_duration_since(Instant::now());
                            break 'attempt match self.send_rpc_with_timeout(
                                leader,
                                Rpc::ClientMembership {
                                    add,
                                    node_id,
                                    addr: addr.clone(),
                                    forwarded: true,
                                },
                                remaining + Duration::from_secs(5),
                            ) {
                                Ok(RpcResponse::Client {
                                    result,
                                    leader_hint,
                                }) => result.map_err(|message| {
                                    Self::map_client_error(message, leader_hint)
                                }),
                                Ok(_) => Err(ProposeError::Transport(
                                    "unexpected response to forwarded membership change"
                                        .to_string(),
                                )),
                                Err(e) => Err(ProposeError::Transport(e)),
                            };
                        }
                        None => {
                            // No leader known yet: wait for an
                            // election to finish (outer loop).
                            break 'attempt Err(ProposeError::NotLeader {
                                leader: leader_hint,
                            });
                        }
                    }
                }

                // Leader path. Wait (driving replication) until the
                // preconditions hold instead of erroring with
                // "retry shortly": the previous config entry must
                // be committed (single-server changes are safe
                // without joint consensus only then, as majorities
                // of successive configs overlap) and this leader
                // must have committed an entry in its own term
                // (Raft dissertation §4.2.2), so its config
                // knowledge is current.
                let commit_at_start = loop {
                    let (ready, already_member, member_count, commit_index) = {
                        let state = self.state.lock().unwrap();
                        if state.role != Role::Leader || !state.is_member(self.cfg.id) {
                            break 'attempt Err(ProposeError::NotLeader {
                                leader: state.leader_id,
                            });
                        }
                        let prev_config_committed = state
                            .latest_config_index()
                            .map(|latest| latest <= state.commit_index)
                            .unwrap_or(true);
                        let noop_committed = state.leader_noop_index != 0
                            && state.commit_index >= state.leader_noop_index;
                        (
                            prev_config_committed && noop_committed,
                            state.is_member(node_id),
                            state.members.len(),
                            state.commit_index,
                        )
                    };
                    if ready {
                        if add && already_member {
                            if attempted_config {
                                let members = self.status().peers;
                                break 'attempt Ok(format!(
                                    "members={}",
                                    members
                                        .iter()
                                        .map(|id| id.to_string())
                                        .collect::<Vec<_>>()
                                        .join(",")
                                )
                                .into_bytes());
                            }
                            break 'attempt Err(ProposeError::Invalid(format!(
                                "node {node_id} is already a member"
                            )));
                        }
                        if !add && !already_member {
                            if attempted_config {
                                let members = self.status().peers;
                                break 'attempt Ok(format!(
                                    "members={}",
                                    members
                                        .iter()
                                        .map(|id| id.to_string())
                                        .collect::<Vec<_>>()
                                        .join(",")
                                )
                                .into_bytes());
                            }
                            break 'attempt Err(ProposeError::Invalid(format!(
                                "node {node_id} is not a member"
                            )));
                        }
                        if !add && member_count <= 1 {
                            break 'attempt Err(ProposeError::Invalid(
                                "cannot remove the last member".to_string(),
                            ));
                        }
                        break commit_index;
                    }
                    if Instant::now() >= deadline {
                        break 'attempt Err(ProposeError::Timeout);
                    }
                    if let Some((_, commit_advanced)) = self.replicate_round(false) {
                        if commit_advanced {
                            self.schedule_apply();
                        }
                    }
                    std::thread::sleep(Duration::from_millis(50));
                };

                if add {
                    // Learner catch-up phase: replicate to the new
                    // node as a non-voting learner until it holds
                    // everything committed so far. If it cannot
                    // catch up, no config entry is appended and
                    // the cluster is unchanged (the learner
                    // registration stays, so a retry resumes
                    // catch-up).
                    self.transport.add_peer(node_id, addr.as_deref());
                    {
                        let mut state = self.state.lock().unwrap();
                        state.learners.insert(node_id);
                        let last = state.last_log_index();
                        state.next_index.entry(node_id).or_insert(last + 1);
                        state.match_index.entry(node_id).or_insert(0);
                    }
                    loop {
                        if let Some((_, commit_advanced)) = self.replicate_round(false) {
                            if commit_advanced {
                                self.schedule_apply();
                            }
                        }
                        let (still_leader, caught_up) = {
                            let state = self.state.lock().unwrap();
                            (
                                state.role == Role::Leader && state.is_member(self.cfg.id),
                                state.match_index.get(&node_id).copied().unwrap_or(0)
                                    >= commit_at_start,
                            )
                        };
                        if !still_leader {
                            // A new leader must redo catch-up (the
                            // learner set is leader-local); the
                            // outer loop forwards/retries instead of
                            // spinning here until the deadline.
                            break 'attempt Err(ProposeError::LeadershipLost);
                        }
                        if caught_up {
                            break;
                        }
                        if Instant::now() >= deadline {
                            break 'attempt Err(ProposeError::Timeout);
                        }
                        std::thread::sleep(Duration::from_millis(20));
                    }
                }

                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break 'attempt Err(ProposeError::Timeout);
                }
                // Sub-budget for the config entry itself: if it
                // does not commit in this window the outer loop
                // re-checks (it may commit under a new leader, or
                // be overwritten and need re-appending) instead of
                // reporting an ambiguous timeout while time remains.
                let propose_budget = remaining.min(Duration::from_secs(15));
                attempted_config = true;
                let change = ConfigChange {
                    add,
                    node_id,
                    addr: addr.clone(),
                };
                let result =
                    self.propose_encoded(&encode_config(&change), propose_budget, true, true);
                if result.is_ok() {
                    let mut state = self.state.lock().unwrap();
                    if add {
                        state.learners.remove(&node_id);
                    } else if node_id != self.cfg.id {
                        // Keep replicating to the removed node as a
                        // learner so it learns the new config and
                        // stops campaigning. (Even if it never
                        // learns, members reject its votes without
                        // stepping down.)
                        state.learners.insert(node_id);
                    }
                }
                result
            };

            match attempt {
                Ok(bytes) => return Ok(bytes),
                Err(e) => {
                    if forwarded || Instant::now() >= deadline {
                        return Err(e);
                    }
                    let retryable = matches!(
                        e,
                        ProposeError::NotLeader { .. } | ProposeError::LeadershipLost
                    ) || (attempted_config && matches!(e, ProposeError::Timeout));
                    if retryable {
                        std::thread::sleep(Duration::from_millis(50));
                        continue;
                    }
                    // A retried change that already took effect on
                    // the leader reports as already/not a member;
                    // that is success once our own config shows the
                    // desired state (it may lag briefly).
                    if attempted_config {
                        if let ProposeError::Invalid(message) = &e {
                            if message.contains("already a member")
                                || message.contains("is not a member")
                            {
                                let desired = self.state.lock().unwrap().is_member(node_id) == add;
                                if desired {
                                    let members = self.status().peers;
                                    return Ok(format!(
                                        "members={}",
                                        members
                                            .iter()
                                            .map(|id| id.to_string())
                                            .collect::<Vec<_>>()
                                            .join(",")
                                    )
                                    .into_bytes());
                                }
                                std::thread::sleep(Duration::from_millis(50));
                                continue;
                            }
                        }
                    }
                    return Err(e);
                }
            }
        }
    }

    /// Quorum leadership check shared by reads and read barriers:
    /// returns the leader commit index confirmed by a majority
    /// heartbeat round in the current term. On a follower with a
    /// known leader, `forward` produces the forwarded RPC result.
    /// Reads are idempotent, so attempts that race an election
    /// (stale leader hint, leadership lost mid-check, a heartbeat
    /// round that misses a majority under load) retry until the
    /// deadline instead of failing the read outright.
    fn quorum_commit_index(
        self: &Arc<Self>,
        timeout: Duration,
        forwarded: bool,
        mut forward: impl FnMut(NodeId, Duration) -> Result<Vec<u8>, ProposeError>,
    ) -> Result<LogIndex, ProposeError> {
        let deadline = Instant::now() + timeout;
        loop {
            let attempt: Result<LogIndex, ProposeError> = 'attempt: {
                let (term, commit_index, majority, member_count) = {
                    let state = self.state.lock().unwrap();
                    if state.role != Role::Leader || !state.is_member(self.cfg.id) {
                        let leader = state.leader_id;
                        drop(state);
                        if !forwarded {
                            if let Some(leader) = leader.filter(|l| *l != self.cfg.id) {
                                let remaining = deadline.saturating_duration_since(Instant::now());
                                break 'attempt match forward(
                                    leader,
                                    remaining + Duration::from_secs(5),
                                ) {
                                    Ok(bytes) if bytes.len() == 8 => {
                                        Ok(u64::from_be_bytes(bytes.try_into().unwrap()))
                                    }
                                    Ok(_) => Err(ProposeError::Transport(
                                        "unexpected response to forwarded read barrier".to_string(),
                                    )),
                                    Err(e) => Err(e),
                                };
                            }
                        }
                        break 'attempt Err(ProposeError::NotLeader { leader });
                    }
                    (
                        state.current_term,
                        state.commit_index,
                        state.majority(),
                        state.members.len(),
                    )
                };
                // Quorum leadership check: a majority of members
                // must ack a heartbeat in this term, and we must
                // still be leader in the same term afterwards.
                // (ReadIndex-style; not a lease.)
                if member_count > 1 {
                    let (acks, commit_advanced) = self.replicate_round(false).unwrap_or((0, false));
                    if commit_advanced {
                        self.schedule_apply();
                    }
                    if acks + 1 < majority {
                        break 'attempt Err(ProposeError::LeadershipLost);
                    }
                }
                // Wait until applied covers the confirmed commit
                // index (background apply thread does the work).
                self.schedule_apply();
                loop {
                    let (still_leader, last_applied) = {
                        let state = self.state.lock().unwrap();
                        (
                            state.role == Role::Leader && state.current_term == term,
                            state.last_applied,
                        )
                    };
                    if last_applied >= commit_index {
                        break 'attempt Ok(commit_index);
                    }
                    if !still_leader {
                        break 'attempt Err(ProposeError::LeadershipLost);
                    }
                    let now = Instant::now();
                    if now >= deadline {
                        break 'attempt Err(ProposeError::Timeout);
                    }
                    let slice = (deadline - now).min(Duration::from_millis(50));
                    let state = self.state.lock().unwrap();
                    let _ = self.changed.wait_timeout(state, slice).unwrap();
                }
            };
            match attempt {
                Ok(index) => return Ok(index),
                Err(e) => {
                    let retryable = matches!(
                        e,
                        ProposeError::NotLeader { .. } | ProposeError::LeadershipLost
                    );
                    if forwarded || !retryable || Instant::now() >= deadline {
                        return Err(e);
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        }
    }

    fn forward_client_rpc(
        &self,
        leader: NodeId,
        rpc: Rpc,
        what: &str,
        timeout: Duration,
    ) -> Result<Vec<u8>, ProposeError> {
        match self.send_rpc_with_timeout(leader, rpc, timeout) {
            Ok(RpcResponse::Client {
                result,
                leader_hint,
            }) => result.map_err(|message| Self::map_client_error(message, leader_hint)),
            Ok(_) => Err(ProposeError::Transport(format!(
                "unexpected response to forwarded {what}"
            ))),
            Err(e) => Err(ProposeError::Transport(e)),
        }
    }

    fn read_barrier(
        self: &Arc<Self>,
        timeout: Duration,
        forwarded: bool,
    ) -> Result<LogIndex, ProposeError> {
        self.quorum_commit_index(timeout, forwarded, |leader, rpc_timeout| {
            self.forward_client_rpc(
                leader,
                Rpc::ClientReadBarrier { forwarded: true },
                "read barrier",
                rpc_timeout,
            )
        })
    }

    fn read(
        self: &Arc<Self>,
        command: &[u8],
        timeout: Duration,
        forwarded: bool,
    ) -> Result<Vec<u8>, ProposeError> {
        // Fast path on a follower: forward the whole read so the
        // leader executes it (existing behaviour). On the leader,
        // quorum-check then execute locally. Retries within the
        // deadline when forwarding races an election.
        let deadline = Instant::now() + timeout;
        loop {
            let attempt: Result<Vec<u8>, ProposeError> = 'attempt: {
                let (is_leader, leader) = {
                    let state = self.state.lock().unwrap();
                    (
                        state.role == Role::Leader && state.is_member(self.cfg.id),
                        state.leader_id,
                    )
                };
                if !is_leader && !forwarded {
                    match leader.filter(|l| *l != self.cfg.id) {
                        Some(leader) => {
                            let remaining = deadline.saturating_duration_since(Instant::now());
                            break 'attempt self.forward_client_rpc(
                                leader,
                                Rpc::ClientRead {
                                    command: command.to_vec(),
                                    forwarded: true,
                                },
                                "read",
                                remaining + Duration::from_secs(5),
                            );
                        }
                        None => {
                            break 'attempt Err(ProposeError::NotLeader { leader });
                        }
                    }
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if let Err(e) = self.quorum_commit_index(remaining, forwarded, |_, _| {
                    Err(ProposeError::NotLeader { leader: None })
                }) {
                    break 'attempt Err(e);
                }
                self.applier
                    .lock()
                    .unwrap()
                    .read(command)
                    .map_err(ProposeError::Apply)
            };
            match attempt {
                Ok(bytes) => return Ok(bytes),
                Err(e) => {
                    let retryable = matches!(
                        e,
                        ProposeError::NotLeader { .. } | ProposeError::LeadershipLost
                    );
                    if forwarded || !retryable || Instant::now() >= deadline {
                        return Err(e);
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        }
    }

    pub(crate) fn handle_rpc(self: &Arc<Self>, rpc: Rpc) -> RpcResponse {
        match rpc {
            Rpc::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                let mut state = self.state.lock().unwrap();
                // Only voting members vote, and only for candidates
                // in the current config. A joining learner or a
                // removed node campaigning with a huge term cannot
                // disrupt the cluster.
                if !state.is_member(self.cfg.id) || !state.is_member(candidate_id) {
                    return RpcResponse::Vote {
                        term: state.current_term,
                        granted: false,
                    };
                }
                if term < state.current_term {
                    return RpcResponse::Vote {
                        term: state.current_term,
                        granted: false,
                    };
                }
                if term > state.current_term {
                    self.step_down(&mut state, term);
                }
                let log_ok = last_log_term > state.last_log_term()
                    || (last_log_term == state.last_log_term()
                        && last_log_index >= state.last_log_index());
                let can_vote = state.voted_for.is_none() || state.voted_for == Some(candidate_id);
                if log_ok && can_vote {
                    state.voted_for = Some(candidate_id);
                    state.election_deadline = Instant::now() + self.election_timeout();
                    self.persist_state_locked(&state);
                    RpcResponse::Vote {
                        term: state.current_term,
                        granted: true,
                    }
                } else {
                    RpcResponse::Vote {
                        term: state.current_term,
                        granted: false,
                    }
                }
            }
            Rpc::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                leader_commit,
                entries,
            } => {
                let mut commit_advanced = false;
                let response = {
                    let mut state = self.state.lock().unwrap();
                    if term < state.current_term {
                        return RpcResponse::Append {
                            term: state.current_term,
                            success: false,
                            conflict_index: state.last_log_index() + 1,
                            conflict_term: 0,
                        };
                    }
                    // A leader from a newer term is legitimate even
                    // if our config does not know it yet (it was
                    // added while we were down; accepting its log
                    // is how we learn the new config). A same-term
                    // leader outside the config is not.
                    if term == state.current_term
                        && !state.is_member(leader_id)
                        && state.leader_id != Some(leader_id)
                    {
                        return RpcResponse::Append {
                            term: state.current_term,
                            success: false,
                            conflict_index: state.last_log_index() + 1,
                            conflict_term: 0,
                        };
                    }
                    // Recognise the leader for this term.
                    self.step_down(&mut state, term);
                    state.leader_id = Some(leader_id);
                    state.election_deadline = Instant::now() + self.election_timeout();
                    // Entries at/below the snapshot are already
                    // compacted into our state; drop that overlap.
                    let entries: Vec<Entry> = entries
                        .into_iter()
                        .filter(|e| e.index > state.snapshot_index)
                        .collect();
                    let (prev_log_index, prev_log_term) = if prev_log_index < state.snapshot_index {
                        (state.snapshot_index, state.snapshot_term)
                    } else {
                        (prev_log_index, prev_log_term)
                    };
                    if entries.is_empty() && prev_log_index == state.snapshot_index {
                        // Heartbeat at/behind our snapshot boundary.
                        let new_commit = leader_commit.min(state.last_log_index());
                        if new_commit > state.commit_index {
                            state.commit_index = new_commit;
                            commit_advanced = true;
                            self.changed.notify_all();
                        }
                        RpcResponse::Append {
                            term: state.current_term,
                            success: true,
                            conflict_index: 0,
                            conflict_term: 0,
                        }
                    } else if prev_log_index > state.last_log_index() {
                        RpcResponse::Append {
                            term: state.current_term,
                            success: false,
                            conflict_index: state.last_log_index() + 1,
                            conflict_term: 0,
                        }
                    } else if state.term_at(prev_log_index) != Some(prev_log_term) {
                        let conflict_term = state.term_at(prev_log_index).unwrap_or(0);
                        let conflict_index = state
                            .log
                            .iter()
                            .position(|e| e.term == conflict_term)
                            .map(|pos| state.snapshot_index + pos as u64 + 1)
                            .unwrap_or(prev_log_index);
                        RpcResponse::Append {
                            term: state.current_term,
                            success: false,
                            conflict_index,
                            conflict_term,
                        }
                    } else {
                        // Append, overwriting any conflicting suffix.
                        let mut to_append: Vec<Entry> = Vec::new();
                        let mut append_error: Option<LogIndex> = None;
                        for entry in &entries {
                            if entry.index <= state.snapshot_index {
                                continue;
                            }
                            let pos = (entry.index - state.snapshot_index - 1) as usize;
                            if pos < state.log.len() {
                                if state.log[pos].term != entry.term {
                                    // Truncate conflicting suffix,
                                    // then append this and all
                                    // following.
                                    let mut persist = self.persist.lock().unwrap();
                                    if let Err(e) = persist.truncate_from(entry.index) {
                                        eprintln!(
                                            "level=error event=raft_truncate_failed node={} error=\"{e}\"",
                                            self.cfg.id
                                        );
                                        append_error = Some(entry.index);
                                        break;
                                    }
                                    drop(persist);
                                    state.log.truncate(pos);
                                    if state.commit_index > state.last_log_index() {
                                        // Must never happen for
                                        // committed entries; clamp
                                        // defensively.
                                        state.commit_index = state.last_log_index();
                                    }
                                    to_append.push(entry.clone());
                                }
                                // Same index+term: already have it.
                            } else if pos == state.log.len() + to_append.len() {
                                to_append.push(entry.clone());
                            } else {
                                // Gap: leader must backtrack.
                                append_error = Some(state.last_log_index() + 1);
                                break;
                            }
                        }
                        if let Some(conflict_index) = append_error {
                            self.refresh_membership(&mut state);
                            RpcResponse::Append {
                                term: state.current_term,
                                success: false,
                                conflict_index,
                                conflict_term: 0,
                            }
                        } else {
                            if !to_append.is_empty() {
                                let mut persist = self.persist.lock().unwrap();
                                if let Err(e) = persist.append_entries(&to_append) {
                                    eprintln!(
                                        "level=error event=raft_append_failed node={} error=\"{e}\"",
                                        self.cfg.id
                                    );
                                    return RpcResponse::Append {
                                        term: state.current_term,
                                        success: false,
                                        conflict_index: to_append[0].index,
                                        conflict_term: 0,
                                    };
                                }
                                drop(persist);
                                state.log.extend(to_append);
                            }
                            self.refresh_membership(&mut state);
                            let new_commit = leader_commit.min(state.last_log_index());
                            if new_commit > state.commit_index {
                                state.commit_index = new_commit;
                                commit_advanced = true;
                                self.changed.notify_all();
                            }
                            RpcResponse::Append {
                                term: state.current_term,
                                success: true,
                                conflict_index: 0,
                                conflict_term: 0,
                            }
                        }
                    }
                };
                if commit_advanced {
                    // Ack first, apply in the background: the
                    // leader only needs our fsynced log, and SQL
                    // apply latency here used to stall the leader's
                    // whole replication round (and its heartbeats).
                    self.schedule_apply();
                }
                response
            }
            Rpc::InstallSnapshot {
                term,
                leader_id,
                last_included_index,
                last_included_term,
                data,
            } => self.handle_install_snapshot(
                term,
                leader_id,
                last_included_index,
                last_included_term,
                &data,
            ),
            Rpc::ClientWrite { command, forwarded } => {
                let leader_hint = self.state.lock().unwrap().leader_id;
                if command.starts_with(CONFIG_PREFIX) {
                    return RpcResponse::Client {
                        result: Err("invalid request: config entries are internal".to_string()),
                        leader_hint,
                    };
                }
                match self.propose_encoded(&command, CLIENT_RPC_TIMEOUT, forwarded, false) {
                    Ok(bytes) => RpcResponse::Client {
                        result: Ok(bytes),
                        leader_hint,
                    },
                    Err(e) => RpcResponse::Client {
                        result: Err(e.to_string()),
                        leader_hint: match e {
                            ProposeError::NotLeader { leader } => leader,
                            _ => leader_hint,
                        },
                    },
                }
            }
            Rpc::ClientRead { command, forwarded } => {
                let leader_hint = self.state.lock().unwrap().leader_id;
                match self.read(&command, CLIENT_RPC_TIMEOUT, forwarded) {
                    Ok(bytes) => RpcResponse::Client {
                        result: Ok(bytes),
                        leader_hint,
                    },
                    Err(e) => RpcResponse::Client {
                        result: Err(e.to_string()),
                        leader_hint: match e {
                            ProposeError::NotLeader { leader } => leader,
                            _ => leader_hint,
                        },
                    },
                }
            }
            Rpc::ClientReadBarrier { forwarded } => {
                let leader_hint = self.state.lock().unwrap().leader_id;
                match self.read_barrier(CLIENT_RPC_TIMEOUT, forwarded) {
                    Ok(index) => RpcResponse::Client {
                        result: Ok(index.to_be_bytes().to_vec()),
                        leader_hint,
                    },
                    Err(e) => RpcResponse::Client {
                        result: Err(e.to_string()),
                        leader_hint: match e {
                            ProposeError::NotLeader { leader } => leader,
                            _ => leader_hint,
                        },
                    },
                }
            }
            Rpc::ClientMembership {
                add,
                node_id,
                addr,
                forwarded,
            } => {
                let leader_hint = self.state.lock().unwrap().leader_id;
                match self.membership_change(add, node_id, addr, MEMBERSHIP_RPC_TIMEOUT, forwarded)
                {
                    Ok(bytes) => RpcResponse::Client {
                        result: Ok(bytes),
                        leader_hint,
                    },
                    Err(e) => RpcResponse::Client {
                        result: Err(e.to_string()),
                        leader_hint: match e {
                            ProposeError::NotLeader { leader } => leader,
                            _ => leader_hint,
                        },
                    },
                }
            }
            Rpc::Status => RpcResponse::Status(self.status().to_text()),
        }
    }

    fn handle_install_snapshot(
        &self,
        term: Term,
        leader_id: NodeId,
        last_included_index: LogIndex,
        last_included_term: Term,
        data: &[u8],
    ) -> RpcResponse {
        {
            let mut state = self.state.lock().unwrap();
            if term < state.current_term
                || (term == state.current_term
                    && !state.is_member(leader_id)
                    && state.leader_id != Some(leader_id))
            {
                return RpcResponse::Snapshot {
                    term: state.current_term,
                    success: false,
                };
            }
            self.step_down(&mut state, term);
            state.leader_id = Some(leader_id);
            state.election_deadline = Instant::now() + self.election_timeout();
            if last_included_index <= state.commit_index {
                return RpcResponse::Snapshot {
                    term: state.current_term,
                    success: true,
                };
            }
        }
        // Verify integrity before touching any state: a corrupt or
        // mismatched snapshot is rejected whole.
        let snap = match Snapshot::decode(data) {
            Ok(snap)
                if snap.meta.last_included_index == last_included_index
                    && snap.meta.last_included_term == last_included_term =>
            {
                snap
            }
            Ok(_) => {
                eprintln!(
                    "level=warn event=raft_snapshot_mismatch node={} index={last_included_index}",
                    self.cfg.id
                );
                return RpcResponse::Snapshot {
                    term: self.state.lock().unwrap().current_term,
                    success: false,
                };
            }
            Err(e) => {
                eprintln!(
                    "level=warn event=raft_snapshot_rejected node={} index={last_included_index} error=\"{e}\"",
                    self.cfg.id
                );
                return RpcResponse::Snapshot {
                    term: self.state.lock().unwrap().current_term,
                    success: false,
                };
            }
        };
        // Serialize restore against applies. Persist the snapshot
        // before restoring so a crash in between recovers by
        // restoring at startup; if restore fails, remove the file
        // again so it cannot poison a later restart.
        let _apply_guard = self.apply_lock.lock().unwrap();
        let previous_snapshot_index = self.state.lock().unwrap().snapshot_index;
        if let Err(e) = snapshot::store_snapshot(
            &self.cfg.data_dir,
            &snap,
            self.cfg.snapshot_retention,
            self.cfg.sync,
        ) {
            eprintln!(
                "level=error event=raft_snapshot_store_failed node={} error=\"{e}\"",
                self.cfg.id
            );
            return RpcResponse::Snapshot {
                term: self.state.lock().unwrap().current_term,
                success: false,
            };
        }
        if let Err(e) = self
            .applier
            .lock()
            .unwrap()
            .restore(&snap.payload, last_included_index)
        {
            eprintln!(
                "level=error event=raft_snapshot_restore_failed node={} index={last_included_index} error=\"{e}\"",
                self.cfg.id
            );
            if last_included_index > previous_snapshot_index {
                let _ = std::fs::remove_file(snapshot::snapshot_path(
                    &self.cfg.data_dir,
                    last_included_index,
                ));
            }
            return RpcResponse::Snapshot {
                term: self.state.lock().unwrap().current_term,
                success: false,
            };
        }
        let mut state = self.state.lock().unwrap();
        // Retain the log suffix only if our log agrees with the
        // snapshot boundary entry; otherwise discard the whole log
        // (standard Raft InstallSnapshot handling).
        let suffix: Vec<Entry> = if state.term_at(last_included_index) == Some(last_included_term) {
            state
                .log
                .iter()
                .filter(|e| e.index > last_included_index)
                .cloned()
                .collect()
        } else {
            Vec::new()
        };
        {
            let mut persist = self.persist.lock().unwrap();
            if let Err(e) = persist.rewrite_log(&suffix, last_included_index) {
                eprintln!(
                    "level=error event=raft_snapshot_log_rewrite_failed node={} error=\"{e}\"",
                    self.cfg.id
                );
                return RpcResponse::Snapshot {
                    term: state.current_term,
                    success: false,
                };
            }
        }
        state.log = suffix;
        state.snapshot_index = last_included_index;
        state.snapshot_term = last_included_term;
        state.snapshot_members = snap.meta.members.clone();
        if state.commit_index < last_included_index {
            state.commit_index = last_included_index;
        }
        if state.last_applied < last_included_index {
            state.last_applied = last_included_index;
        }
        state.election_deadline = Instant::now() + self.election_timeout();
        self.refresh_membership(&mut state);
        *self.snapshot_cache.lock().unwrap() = Some((last_included_index, Arc::new(data.to_vec())));
        self.changed.notify_all();
        RpcResponse::Snapshot {
            term: state.current_term,
            success: true,
        }
    }
}
