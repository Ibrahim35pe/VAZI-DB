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
//! warning in that case. Optionally, per-node identity
//! (`identity`, `ClusterConfig::identity`) binds each node id and
//! direct client to a certificate fingerprint in a local registry,
//! so a secret holder can no longer impersonate another node and
//! one node can be revoked without rotating the cluster secret;
//! it needs a transport that presents peer fingerprints (mTLS).
//!
//! Precise guarantees and limits are documented in
//! `docs/CONSENSUS_HA.md`. In short: single-datacenter crash-fault
//! tolerance; no TLS (AEAD envelope instead when a secret is
//! configured, per-node identity fingerprints when configured),
//! optional integration into the `vazi-server` write paths (see
//! the server's consensus mode), and client writes that time out
//! may or may not have committed (retry must be idempotent or
//! checked).
//!
//! Phase 3 operational Raft (WP-3): pre-vote (a partitioned or
//! rejoining node cannot raise the cluster term), CheckQuorum (a
//! leader that loses majority contact steps down instead of
//! holding clients until write timeouts), group-commit coalescing
//! of concurrent leader appends (one log fsync per batch; ack
//! semantics unchanged — majority fsync + apply), and `Hello`
//! capability/version negotiation. New-feature RPCs are only sent
//! to peers that advertised them; a peer that never answers
//! `Hello` (older binary) is protocol 1 and the cluster runs in
//! the old mode with it — rolling upgrade never corrupts, it
//! either negotiates, falls back, or (with
//! `ClusterConfig::protocol_min` raised) refuses clearly. The
//! CFG2 identity-entry gate ([`Node::cfg2_gate_open`]) opens only
//! when every member negotiated the CFG2 feature; it is not
//! advertised by default because CFG2 apply is not implemented
//! yet, so no code path issues CFG2 entries.

pub mod identity;
pub mod snapshot;
pub mod sql;
#[cfg(feature = "tls")]
pub mod tls_transport;
pub mod transport;
pub mod wire;

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub use identity::{
    Fingerprint, IdentityConfig, IdentityError, IdentityRegistry, VerifiedPrincipal,
};
pub use snapshot::{Snapshot, SnapshotMeta};
#[cfg(feature = "tls")]
pub use tls_transport::{serve_tls_until, TlsIdentity, TlsPooledTransport, TlsTransportConfig};
pub use transport::{
    serve_pooled_until, InProcessTransport, PoolConfig, PooledTcpTransport, ServeConfig,
    TcpTransport, Transport,
};
pub use wire::{feature, negotiate, AuthKey, Envelope, Negotiation, Rpc, RpcResponse};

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
    // CFG2 (identity config entries, see `identity`) is reserved
    // before any node issues it, so a user command can never
    // collide with the future format. Issuance itself waits for
    // the capability gate: an older node would silently ignore a
    // CFG2 entry, so no code path creates one yet.
    command.starts_with(BATCH_PREFIX)
        || command.starts_with(CONFIG_PREFIX)
        || command.starts_with(identity::CONFIG2_PREFIX)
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
    /// Per-node identity enforcement (see `identity`): when set,
    /// every incoming envelope must be presented by the transport
    /// with a certificate fingerprint registered for exactly the
    /// claimed sender (node id, or a registered client for sender
    /// 0). `None` (default) keeps today's behaviour: the shared
    /// secret alone authenticates, and any secret holder can claim
    /// any sender id.
    pub identity: Option<IdentityConfig>,
    /// Feature bits advertised to peers in `Hello` (see
    /// `wire::feature`). A feature is used with a peer only when
    /// both sides advertised it. Default: pre-vote only. Clearing
    /// `feature::PRE_VOTE` pins this node to the old election
    /// behaviour (it neither sends nor is sent pre-votes).
    /// `feature::IDENTITY_CFG2` must not be advertised until CFG2
    /// apply is implemented (see `wire::feature`).
    pub advertised_features: u64,
    /// Oldest wire protocol this node will speak to peers.
    /// Default 1: older (pre-`Hello`) peers are served in the old
    /// mode — the rolling-upgrade fallback. Raise to 2 to refuse
    /// peer RPCs with any peer that has not negotiated protocol 2
    /// (clear refusal instead of old-mode operation; use only
    /// once every member is upgraded).
    pub protocol_min: u32,
    /// Newest wire protocol this node advertises in `Hello`.
    /// Default `wire::PROTOCOL_MAX`. Lowering it (e.g. to 1)
    /// negotiates every peer down to the old mode.
    pub protocol_max: u32,
    /// Group-commit gathering window on the leader, in
    /// milliseconds. Concurrent appends are always coalesced
    /// into one log write + fsync with no added delay; a non-zero
    /// window additionally waits up to this long to gather more
    /// appends into the batch, trading write latency for fewer
    /// fsyncs/replication rounds. Default 0 (no added latency).
    /// Ack semantics never change: a write is acknowledged only
    /// after majority fsync + apply, batched or not.
    pub group_commit_window_ms: u64,
    /// Largest streamed snapshot envelope this node will receive
    /// (disk-fill guard, checked at `InstallSnapshotBegin` before
    /// any bytes are written). Default 64 GiB. `0` disables the cap
    /// (explicit operator opt-out; a peer can then fill the disk
    /// with one announced transfer).
    pub max_snapshot_bytes: u64,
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
            .field("identity", &self.identity)
            .field("advertised_features", &self.advertised_features)
            .field("protocol_min", &self.protocol_min)
            .field("protocol_max", &self.protocol_max)
            .field("group_commit_window_ms", &self.group_commit_window_ms)
            .field("max_snapshot_bytes", &self.max_snapshot_bytes)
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
            identity: None,
            advertised_features: wire::LOCAL_FEATURES,
            protocol_min: wire::PROTOCOL_MIN,
            protocol_max: wire::PROTOCOL_MAX,
            group_commit_window_ms: 0,
            max_snapshot_bytes: snapshot::DEFAULT_MAX_SNAPSHOT_BYTES,
        }
    }

    /// Set the streamed-snapshot receive cap (see
    /// `max_snapshot_bytes`; `0` disables it).
    pub fn with_max_snapshot_bytes(mut self, max_snapshot_bytes: u64) -> Self {
        self.max_snapshot_bytes = max_snapshot_bytes;
        self
    }

    /// Set wire authentication from a shared secret (derived with
    /// Argon2id; never logged).
    pub fn with_secret(mut self, secret: &str) -> Result<Self, String> {
        self.auth_key = Some(AuthKey::from_secret(secret)?);
        Ok(self)
    }

    /// Enforce per-node identity from a local fingerprint registry
    /// (see `identity`). Requires a transport that presents peer
    /// fingerprints via `Node::handle_envelope_from` (mTLS, WP-2);
    /// with a transport that presents none, all wire traffic is
    /// rejected — fail closed, never a silent fallback to the
    /// shared secret alone.
    pub fn with_identity(mut self, identity: IdentityConfig) -> Self {
        self.identity = Some(identity);
        self
    }

    /// Override the feature bits advertised in `Hello` (see
    /// `advertised_features`).
    pub fn with_advertised_features(mut self, features: u64) -> Self {
        self.advertised_features = features;
        self
    }

    /// Set the group-commit gathering window (see
    /// `group_commit_window_ms`).
    pub fn with_group_commit_window_ms(mut self, window_ms: u64) -> Self {
        self.group_commit_window_ms = window_ms;
        self
    }
}

/// Prefix marking an apply error as *local* (this node's IO /
/// resource failure) rather than a deterministic rejection of the
/// entry. A local error must never be skipped: the entry is
/// committed and every other node applied it, so advancing past it
/// here would silently diverge this state machine. The node stalls
/// apply at that index and retries (with backoff) until the local
/// failure clears; proposers waiting on it time out ambiguously.
/// Deterministic errors (the same rejection on every node, e.g. a
/// SQL constraint violation) carry no prefix and are recorded as
/// the entry's result while apply moves on. Appliers should build
/// local errors with [`local_apply_error`].
pub const LOCAL_APPLY_ERROR_PREFIX: &str = "VAZI-LOCAL-APPLY:";

/// Build a local (retryable, never-skip) apply error; see
/// [`LOCAL_APPLY_ERROR_PREFIX`].
pub fn local_apply_error(message: impl std::fmt::Display) -> String {
    format!("{LOCAL_APPLY_ERROR_PREFIX}{message}")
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

    /// Replace the state machine state with the snapshot envelope
    /// installed at `path` (streamed InstallSnapshot, WP-4/WP-9).
    /// The default reads the envelope and delegates to
    /// [`Applier::restore`], so legacy appliers keep working;
    /// appliers that can stream (the SQL applier) override this to
    /// unpack with bounded memory. The envelope at `path` has
    /// already been checksum-verified by the receiver.
    fn restore_from_snapshot_file(&mut self, path: &Path, index: LogIndex) -> Result<(), String> {
        let data =
            std::fs::read(path).map_err(|e| format!("read snapshot {}: {e}", path.display()))?;
        let snap = Snapshot::decode(&data)?;
        if snap.meta.last_included_index != index {
            return Err(format!(
                "snapshot file {} is for index {}, not {index}",
                path.display(),
                snap.meta.last_included_index
            ));
        }
        self.restore(&snap.payload, index)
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
    /// True while a pre-vote round is in flight (role stays
    /// follower/candidate; the term does not move unless the
    /// pre-vote wins and a real election starts).
    pub pre_voting: bool,
    /// Leader append batches written since startup (group-commit
    /// coalescing: each batch is one log write + one fsync).
    pub group_commit_batches: u64,
    /// Entries appended through those batches. The
    /// entries/batches ratio is the average coalescing factor;
    /// sequential writes are batches of one.
    pub group_commit_entries: u64,
    /// Members (excluding self) with a completed `Hello`
    /// negotiation at protocol 2. Members not counted here are
    /// legacy (protocol 1), incompatible, or not yet contacted —
    /// see `Node::peer_protocol`.
    pub negotiated_peers: usize,
}

impl NodeStatus {
    pub fn to_text(&self) -> String {
        format!(
            "id={} role={} term={} leader={} commit_index={} last_applied={} last_log_index={} snapshot_index={} peers={} learners={} prevoting={} group_batches={} group_entries={} negotiated_peers={}",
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
            },
            self.pre_voting,
            self.group_commit_batches,
            self.group_commit_entries,
            self.negotiated_peers
        )
    }
}

/// What this node knows about a peer's wire protocol, learned
/// from `Hello` negotiation (refreshed periodically, so upgrades
/// and downgrades are noticed without a restart).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerProtocol {
    /// Never successfully contacted (or every attempt failed at
    /// the transport level). Treated as protocol 1 for sending:
    /// only old-mode RPCs until negotiation proves otherwise.
    Unknown,
    /// The peer rejected `Hello` as an unknown tag: an older
    /// binary speaking protocol 1 with no features. The cluster
    /// runs in the old mode with it (unless `protocol_min` was
    /// raised, in which case peer RPCs to it are refused).
    Legacy,
    /// `Hello` completed; `protocol`/`features` are the agreed
    /// values (feature intersection of both advertisements).
    Negotiated { protocol: u32, features: u64 },
    /// The peer answered `Hello` but the version ranges do not
    /// overlap: no common protocol. Peer RPCs to it are refused
    /// with a clear error until one side is upgraded.
    Incompatible { their_min: u32, their_max: u32 },
}

impl PeerProtocol {
    /// Agreed feature bits, or 0 unless negotiated at protocol 2.
    pub fn features(&self) -> u64 {
        match self {
            PeerProtocol::Negotiated { features, .. } => *features,
            _ => 0,
        }
    }

    pub fn has_feature(&self, feature_bit: u64) -> bool {
        self.features() & feature_bit != 0
    }
}

/// Outcome of one pre-vote round (see `Inner::campaign`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PreVoteOutcome {
    /// Majority would vote: start a real election.
    Won,
    /// At least one peer explicitly refused (leader alive or
    /// stale log): do not campaign, do not fall back.
    Denied,
    /// No majority and no explicit refusal: negotiated peers
    /// unreachable/too few. Fall back to a real election only in
    /// a known-mixed (legacy member) cluster.
    Unreachable,
    /// State changed during the round (leader contact, higher
    /// term learned, role/membership change): discard the round.
    Aborted,
}

/// One peer's negotiation record plus when it was learned (for
/// periodic refresh).
#[derive(Debug, Clone, Copy)]
struct PeerRecord {
    protocol: PeerProtocol,
    updated: Instant,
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
    /// Set when an IO error left the on-disk log possibly
    /// inconsistent with `offsets`/`end` (e.g. a truncate whose
    /// fsync failed after the file was already shortened). Every
    /// further log mutation then fails closed until restart, when
    /// recovery re-derives offsets from the file itself — acking
    /// appends against a guessed offset could corrupt the log.
    poisoned: Option<String>,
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
    /// Chosen snapshot metadata only: recovery verifies every
    /// snapshot file by streaming its checksum and loads no
    /// payload into RAM (the payload is restored from the file,
    /// and only cached for legacy transfer when it fits a frame).
    snapshot: Option<SnapshotMeta>,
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
        // Log file: recover the valid CRC prefix, streaming frame
        // by frame (the whole file is never materialised beside
        // the entries themselves); a torn/corrupt tail is
        // truncated (it was never acknowledged as fsynced).
        let log_path = dir.join("raft-log.bin");
        let mut entries: Vec<Entry> = Vec::new();
        let mut raw_len: u64 = 0;
        let mut pos: u64 = 0;
        if log_path.exists() {
            let mut file =
                File::open(&log_path).map_err(|e| format!("open {}: {e}", log_path.display()))?;
            raw_len = file.metadata().map_err(|e| format!("stat log: {e}"))?.len();
            loop {
                if pos + 8 > raw_len {
                    break;
                }
                let mut header = [0u8; 8];
                if file.read_exact(&mut header).is_err() {
                    break;
                }
                let len = u32::from_le_bytes(header[0..4].try_into().unwrap()) as u64;
                let crc = u32::from_le_bytes(header[4..8].try_into().unwrap());
                // A frame holds one replicated command (bounded by
                // the wire frame cap); a larger announced length is
                // corruption, not an allocation request.
                if len < 16 || len > wire::MAX_FRAME_BYTES as u64 + 16 || pos + 8 + len > raw_len {
                    break;
                }
                let mut payload = vec![0u8; len as usize];
                if file.read_exact(&mut payload).is_err() {
                    break;
                }
                if vazi_core::crc32(&payload) != crc {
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
        }
        let torn_tail = pos < raw_len;

        // Snapshots: verify every file's checksum. A corrupt
        // snapshot that the log does not cover means committed
        // state exists only in that file: fail closed rather than
        // silently rolling back.
        // Verify by streaming each envelope's checksum: only
        // metadata is kept, so retention-sized snapshot sets do
        // not all sit in RAM at startup.
        let mut valid_snapshots: Vec<SnapshotMeta> = Vec::new();
        let mut corrupt_snapshot_indexes: Vec<LogIndex> = Vec::new();
        for (index, path) in snapshot::list_snapshots(dir) {
            match snapshot::verify_snapshot_file(&path) {
                Ok(meta) if meta.last_included_index == index => valid_snapshots.push(meta),
                Ok(meta) => {
                    eprintln!(
                        "level=warn event=raft_snapshot_corrupt index={index} error=\"snapshot index {} does not match filename index {index}\"",
                        meta.last_included_index
                    );
                    corrupt_snapshot_indexes.push(index);
                }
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
        let mut chosen: Option<SnapshotMeta> = None;
        for snap in valid_snapshots.into_iter().rev() {
            let snap_index = snap.last_included_index;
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
        let snapshot_index = chosen.as_ref().map(|s| s.last_included_index).unwrap_or(0);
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
            poisoned: None,
        };
        // Rewrite the log file when recovery dropped a prefix
        // (snapshot installed but log not yet compacted) or a torn
        // tail, so offsets on disk match the suffix exactly.
        let needs_rewrite = torn_tail
            || first_log_index
                .map(|f| f != snapshot_index + 1)
                .unwrap_or(false)
            || (suffix.is_empty() && raw_len > 0);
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

    fn check_poisoned(&self) -> Result<(), String> {
        match &self.poisoned {
            Some(why) => Err(format!(
                "raft log persistence is poisoned by an earlier IO error ({why}); \
                 refusing further log mutation until restart re-derives offsets from disk"
            )),
            None => Ok(()),
        }
    }

    fn unique_tmp(&self, name: &str) -> PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        self.dir
            .join(format!(".{name}.tmp-{}-{n}", std::process::id()))
    }

    fn persist_state(&self, term: Term, voted_for: Option<NodeId>) -> Result<(), String> {
        let tmp = self.unique_tmp("raft-state.txt");
        let text = format!(
            "term={term}\nvoted_for={}\n",
            voted_for
                .map(|id| id.to_string())
                .unwrap_or_else(|| "none".to_string())
        );
        let result = (|| -> Result<(), String> {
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
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        result
    }

    /// Append entries atomically with respect to the in-memory
    /// offsets: on any write/fsync error the file is truncated
    /// back to its prior end and offsets/end are restored, so a
    /// failed append leaves no partial frames for the next append
    /// to build on. If even the rollback fails, persistence is
    /// poisoned (see `poisoned`) and every later mutation fails
    /// closed until restart.
    fn append_entries(&mut self, entries: &[Entry]) -> Result<(), String> {
        self.check_poisoned()?;
        if entries.is_empty() {
            return Ok(());
        }
        // Validate contiguity in release too: appending at a wrong
        // index would corrupt recovery's contiguous-prefix rule.
        let expected_first = self.snapshot_index + self.offsets.len() as u64 + 1;
        for (i, entry) in entries.iter().enumerate() {
            if entry.index != expected_first + i as u64 {
                return Err(format!(
                    "append must continue the log suffix: expected index {}, got {}",
                    expected_first + i as u64,
                    entry.index
                ));
            }
        }
        let start_end = self.end;
        let start_offsets = self.offsets.len();
        let result = (|| -> Result<(), String> {
            self.log_file
                .seek(SeekFrom::Start(start_end))
                .map_err(|e| format!("seek log: {e}"))?;
            for entry in entries {
                let frame = encode_frame(entry);
                self.offsets.push(self.end);
                self.log_file
                    .write_all(&frame)
                    .map_err(|e| format!("append log: {e}"))?;
                self.end += frame.len() as u64;
            }
            if self.sync {
                self.log_file
                    .sync_all()
                    .map_err(|e| format!("fsync log: {e}"))?;
            }
            Ok(())
        })();
        if let Err(e) = result {
            // Roll back file + offsets to the pre-append state.
            let rollback = self
                .log_file
                .set_len(start_end)
                .and_then(|_| self.log_file.seek(SeekFrom::Start(start_end)))
                .and_then(|_| {
                    if self.sync {
                        self.log_file.sync_all()
                    } else {
                        Ok(())
                    }
                });
            self.offsets.truncate(start_offsets);
            self.end = start_end;
            match rollback {
                Ok(()) => return Err(e),
                Err(rb) => {
                    self.poisoned = Some(format!("append failed ({e}); rollback failed ({rb})"));
                    return Err(format!(
                        "{e}; rollback of the partial append also failed ({rb}); \
                         log persistence poisoned until restart"
                    ));
                }
            }
        }
        Ok(())
    }

    /// Drop every suffix entry with index >= `from_index`.
    /// `from_index` must be after the snapshot: compacted entries
    /// are committed and can never be truncated.
    fn truncate_from(&mut self, from_index: LogIndex) -> Result<(), String> {
        self.check_poisoned()?;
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
        if let Err(e) = self.log_file.set_len(new_end) {
            // The file may or may not have been shortened; offsets
            // can no longer be trusted.
            self.poisoned = Some(format!("truncate log set_len failed: {e}"));
            return Err(format!(
                "truncate log: {e}; log persistence poisoned until restart"
            ));
        }
        // File is shortened: make in-memory state match it before
        // any further fallible step.
        self.offsets.truncate(keep);
        self.end = new_end;
        let result = self.log_file.seek(SeekFrom::Start(new_end)).and_then(|_| {
            if self.sync {
                self.log_file.sync_all()
            } else {
                Ok(())
            }
        });
        if let Err(e) = result {
            self.poisoned = Some(format!("truncate log seek/fsync failed: {e}"));
            return Err(format!(
                "truncate log: {e}; log persistence poisoned until restart"
            ));
        }
        Ok(())
    }

    /// Atomically replace the log file with exactly `suffix`
    /// (entries after `snapshot_index`): temp file + fsync +
    /// rename + dir fsync. Used by compaction and snapshot install.
    /// A failure before the rename leaves the old log untouched; a
    /// failure after it poisons persistence (the file changed but
    /// the in-memory handle/offsets may not have).
    fn rewrite_log(&mut self, suffix: &[Entry], snapshot_index: LogIndex) -> Result<(), String> {
        self.check_poisoned()?;
        let tmp = self.unique_tmp("raft-log.bin");
        let mut offsets = Vec::with_capacity(suffix.len());
        let mut end = 0u64;
        let write_result = (|| -> Result<(), String> {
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
            Ok(())
        })();
        if let Err(e) = write_result {
            let _ = std::fs::remove_file(&tmp);
            return Err(e);
        }
        if let Err(e) = std::fs::rename(&tmp, self.dir.join("raft-log.bin")) {
            let _ = std::fs::remove_file(&tmp);
            return Err(e.to_string());
        }
        if self.sync {
            fsync_dir(&self.dir);
        }
        // Past the rename the new log is live; any failure to
        // reopen/seek poisons rather than guessing.
        let reopen = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.dir.join("raft-log.bin"))
            .and_then(|mut file| {
                file.seek(SeekFrom::Start(end))?;
                Ok(file)
            });
        match reopen {
            Ok(file) => {
                self.log_file = file;
                self.offsets = offsets;
                self.end = end;
                self.snapshot_index = snapshot_index;
                Ok(())
            }
            Err(e) => {
                self.poisoned = Some(format!("rewrite log reopen failed: {e}"));
                Err(format!(
                    "rewrite log: {e}; log persistence poisoned until restart"
                ))
            }
        }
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
    /// Last time a legitimate leader contacted us (AppendEntries /
    /// InstallSnapshot accepted), or we became leader. Pre-vote
    /// responders deny probes while this is fresh: the leader is
    /// alive, so the prober is partitioned or stale and must not
    /// disrupt the cluster (leader-lease check).
    last_leader_contact: Option<Instant>,
    /// When this node became leader in the current term (the
    /// election win itself is quorum contact). CheckQuorum gives
    /// a new leader one election timeout to collect acks.
    leader_since: Option<Instant>,
    /// Last time each peer acked a replication RPC in our leader
    /// term (recorded at response arrival, not round end, so one
    /// dead peer's timeout cannot make healthy peers look stale).
    /// CheckQuorum counts members acked within one election
    /// timeout; below majority, the leader steps down.
    peer_ack_at: HashMap<NodeId, Instant>,
    /// A pre-vote round is in flight on the tick thread.
    pre_voting: bool,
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
    /// In-progress streamed snapshot reception (WP-4/WP-9), if
    /// any. At most one transfer at a time; a Begin from a newer
    /// term/leader replaces it (the partial on disk is resumed or
    /// discarded by `StreamReceiver::begin`).
    stream_receiver: Mutex<Option<StreamState>>,
    /// Serialises runtime identity register/revoke + registry-file
    /// persistence so concurrent operator actions cannot persist
    /// out of order. Envelope verification only takes the registry
    /// read lock and never this mutex.
    identity_persist_lock: Mutex<()>,
    /// Serialises membership changes end to end (learner catch-up
    /// and config commit): two concurrent changes must never
    /// interleave, or successive single-server configs could be
    /// appended without the earlier one committing first.
    membership_lock: Mutex<()>,
    /// Peers with a background streamed-snapshot transfer in
    /// flight (leader side). The transfer runs off
    /// `replicate_lock` so heartbeats/commit for the rest of the
    /// cluster are not held for its whole duration; rounds send
    /// those peers a leadership heartbeat instead.
    snapshot_inflight: Mutex<HashSet<NodeId>>,
    /// `Hello` negotiation records by peer id.
    peer_records: Mutex<HashMap<NodeId, PeerRecord>>,
    /// True while a background `Hello` refresh thread is running
    /// (coalesced like `apply_scheduled`).
    hello_scheduled: AtomicBool,
    /// Group-commit append queue: concurrent leader proposers
    /// enqueue here; one drainer appends each batch with a single
    /// log write + fsync. The condvar wakes a drainer gathering
    /// within `group_commit_window_ms`.
    append_queue: (Mutex<VecDeque<PendingAppend>>, Condvar),
    /// True while one proposer thread owns draining the queue.
    append_draining: AtomicBool,
    group_commit_batches: AtomicU64,
    group_commit_entries: AtomicU64,
    pub(crate) running: AtomicBool,
    tick_handle: Mutex<Option<std::thread::JoinHandle<()>>>,
}

/// Follower-side streamed-snapshot reception state.
enum StreamState {
    Receiving {
        leader_id: NodeId,
        term: Term,
        receiver: snapshot::StreamReceiver,
    },
    /// The announced snapshot is already covered by our commit
    /// index: ack frames without receiving/restoring anything, so
    /// the leader can advance its match index for us.
    Covered {
        leader_id: NodeId,
        term: Term,
        total_len: u64,
    },
}

/// One queued leader append awaiting its group-commit batch.
struct PendingAppend {
    command: Vec<u8>,
    slot: Arc<AppendSlot>,
}

/// Result cell for one queued append: the drainer completes it
/// with the assigned `(index, term)` or the batch's error.
struct AppendSlot {
    result: Mutex<Option<Result<(LogIndex, Term), ProposeError>>>,
    done: Condvar,
}

impl AppendSlot {
    fn new() -> Self {
        AppendSlot {
            result: Mutex::new(None),
            done: Condvar::new(),
        }
    }

    fn complete(&self, result: Result<(LogIndex, Term), ProposeError>) {
        *self.result.lock().unwrap() = Some(result);
        self.done.notify_all();
    }

    fn wait(&self) -> Result<(LogIndex, Term), ProposeError> {
        let mut result = self.result.lock().unwrap();
        loop {
            if let Some(result) = result.take() {
                return result;
            }
            result = self.done.wait(result).unwrap();
        }
    }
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
        if cfg.protocol_min == 0
            || cfg.protocol_max < cfg.protocol_min
            || cfg.protocol_min > wire::PROTOCOL_MAX
        {
            return Err(format!(
                "invalid protocol range [{}, {}]: this binary speaks [{}, {}]",
                cfg.protocol_min,
                cfg.protocol_max,
                wire::PROTOCOL_MIN,
                wire::PROTOCOL_MAX
            ));
        }
        if cfg.auth_key.is_none() {
            eprintln!(
                "level=warn event=consensus_insecure_no_auth node={} message=\"no shared secret configured: consensus wire is plaintext and anyone who can reach this port can propose writes; set VAZI_CONSENSUS_SECRET / ClusterConfig::with_secret\"",
                cfg.id
            );
        }
        if let Some(identity) = &cfg.identity {
            let registry = identity.registry.read().unwrap();
            match identity.own_fingerprint {
                // Definite misconfiguration: peers enforcing the
                // same registry would reject this node. Fail
                // startup instead of running unreachable.
                Some(own) => {
                    let registered = registry
                        .node_identity(cfg.id)
                        .map(|node| node.fingerprints.contains(&own))
                        .unwrap_or(false);
                    if !registered {
                        return Err(format!(
                            "identity: own fingerprint {own} is not registered for node {} \
                             in the identity registry; peers would reject this node",
                            cfg.id
                        ));
                    }
                }
                None => {
                    if registry.node_identity(cfg.id).is_none() {
                        eprintln!(
                            "level=warn event=consensus_identity_self_unregistered node={} message=\"identity is enforced but this node has no registration in the local registry; peers enforcing the same registry will reject it until it is registered\"",
                            cfg.id
                        );
                    }
                    if registry.is_empty() {
                        eprintln!(
                            "level=warn event=consensus_identity_empty_registry node={} message=\"identity is enforced with an empty registry: all peer and client wire traffic will be rejected\"",
                            cfg.id
                        );
                    }
                }
            }
        }
        let recovered = Persist::open(&cfg.data_dir, cfg.sync)?;
        let bootstrap_members: Vec<(NodeId, Option<String>)> = cfg
            .peers
            .iter()
            .map(|id| (*id, cfg.peer_addrs.get(id).cloned()))
            .collect();
        let (snapshot_index, snapshot_term, snapshot_members) = match &recovered.snapshot {
            Some(meta) => (
                meta.last_included_index,
                meta.last_included_term,
                meta.members.clone(),
            ),
            None => (0, 0, bootstrap_members),
        };
        // Restart recovery: if the state machine does not already
        // reflect the snapshot, restore it; the log suffix then
        // replays on top as commit advances. This also covers a
        // crash between persisting an installed snapshot and
        // restoring it into the state machine.
        if let Some(meta) = &recovered.snapshot {
            let needs_restore = match applier.applied_index() {
                Some(applied) => applied < meta.last_included_index,
                None => true,
            };
            if needs_restore {
                // Restore from the file (streaming where the
                // applier supports it); the payload was never
                // loaded into RAM during recovery.
                let path = snapshot::snapshot_path(&cfg.data_dir, meta.last_included_index);
                applier
                    .restore_from_snapshot_file(&path, meta.last_included_index)
                    .map_err(|e| {
                        format!(
                            "restore snapshot at index {} into state machine: {e}",
                            meta.last_included_index
                        )
                    })?;
            }
        }
        // Legacy-transfer cache only when the envelope fits one
        // frame; larger snapshots are streamed from disk and
        // never materialised here.
        let snapshot_cache = recovered.snapshot.as_ref().and_then(|meta| {
            let path = snapshot::snapshot_path(&cfg.data_dir, meta.last_included_index);
            let len = std::fs::metadata(&path).ok()?.len();
            if len > wire::MAX_FRAME_BYTES as u64 {
                return None;
            }
            let data = std::fs::read(&path).ok()?;
            Some((meta.last_included_index, Arc::new(data)))
        });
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
            last_leader_contact: None,
            leader_since: None,
            peer_ack_at: HashMap::new(),
            pre_voting: false,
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
            stream_receiver: Mutex::new(None),
            identity_persist_lock: Mutex::new(()),
            membership_lock: Mutex::new(()),
            snapshot_inflight: Mutex::new(HashSet::new()),
            peer_records: Mutex::new(HashMap::new()),
            hello_scheduled: AtomicBool::new(false),
            append_queue: (Mutex::new(VecDeque::new()), Condvar::new()),
            append_draining: AtomicBool::new(false),
            group_commit_batches: AtomicU64::new(0),
            group_commit_entries: AtomicU64::new(0),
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

    /// What this node knows about a peer's wire protocol from
    /// `Hello` negotiation (`Unknown` until first contact).
    pub fn peer_protocol(&self, peer: NodeId) -> PeerProtocol {
        self.inner.peer_protocol(peer)
    }

    /// Agreed feature bits with a peer (0 unless negotiated).
    pub fn negotiated_features(&self, peer: NodeId) -> u64 {
        self.inner.peer_protocol(peer).features()
    }

    /// True when `feature_bit` was advertised by both this node
    /// and the peer, so the feature may be used with that peer.
    pub fn feature_active_with(&self, peer: NodeId, feature_bit: u64) -> bool {
        self.inner.cfg.advertised_features & feature_bit != 0
            && self.inner.peer_protocol(peer).has_feature(feature_bit)
    }

    /// The CFG2 gate: true only when issuing a CFG2 identity
    /// config entry is safe for the whole current membership —
    /// this node advertises `feature::IDENTITY_CFG2` and every
    /// other member (and learner this leader is catching up) has
    /// negotiated it. A single legacy/unknown/incompatible member
    /// keeps the gate closed, because that member would silently
    /// ignore the entry. Nothing issues CFG2 entries yet (CFG2
    /// apply is not implemented and the feature is not advertised
    /// by default); this predicate is the gate that issuance must
    /// check when it lands.
    pub fn cfg2_gate_open(&self) -> bool {
        self.inner.cfg2_gate_open()
    }

    /// `(batches, entries)` appended through group-commit since
    /// startup. Each batch is one log write + one fsync on the
    /// leader; entries/batches is the coalescing factor.
    pub fn group_commit_stats(&self) -> (u64, u64) {
        (
            self.inner.group_commit_batches.load(Ordering::SeqCst),
            self.inner.group_commit_entries.load(Ordering::SeqCst),
        )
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
    /// With identity configured, register the new node's
    /// fingerprint in every node's registry first: peers refuse to
    /// send learner catch-up traffic to an unregistered node.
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
    ///
    /// This presents no peer fingerprint: when identity is
    /// configured (`ClusterConfig::identity`) the envelope is
    /// rejected. Transports that authenticate the connection peer
    /// (mTLS) must use [`Node::handle_envelope_from`] instead.
    pub fn handle_envelope(&self, envelope: Envelope) -> Result<Envelope, String> {
        self.inner.handle_envelope_from(envelope, None)
    }

    /// Like [`Node::handle_envelope`], with the fingerprint the
    /// transport observed for the connecting peer (SHA-256 of its
    /// leaf certificate DER; see `identity`). When identity is
    /// configured, the fingerprint must be registered for exactly
    /// the envelope's claimed sender — a peer holding the shared
    /// secret still cannot impersonate another node, and a revoked
    /// node's fingerprint is rejected. When identity is not
    /// configured the fingerprint is ignored and behaviour is
    /// exactly as before.
    pub fn handle_envelope_from(
        &self,
        envelope: Envelope,
        peer_fingerprint: Option<&Fingerprint>,
    ) -> Result<Envelope, String> {
        self.inner.handle_envelope_from(envelope, peer_fingerprint)
    }

    /// The shared identity registry, when identity is configured.
    /// Mutating it through this handle (register/revoke) takes
    /// effect on the next envelope; use the `Node` register/revoke
    /// methods below to also persist to the registry file.
    pub fn identity_registry(&self) -> Option<std::sync::Arc<std::sync::RwLock<IdentityRegistry>>> {
        self.inner
            .cfg
            .identity
            .as_ref()
            .map(|identity| identity.shared_registry())
    }

    /// Register (or rotation-add) a node fingerprint at runtime
    /// and persist the registry file when one is configured. The
    /// change is local to this node: distribute the updated
    /// registry to every node (until the registry moves into the
    /// Raft log behind the capability gate).
    pub fn register_node_identity(
        &self,
        node_id: NodeId,
        fingerprint: Fingerprint,
        label: &str,
    ) -> Result<(), String> {
        self.inner
            .mutate_identity(|registry| registry.register_node(node_id, fingerprint, label))
    }

    /// Revoke one node's identity at runtime: its fingerprints are
    /// rejected from the next envelope on, other identities are
    /// unaffected. Persists like [`Node::register_node_identity`].
    /// Returns false when the node was not registered. Pair with
    /// [`Node::remove_member`] to retire the node fully.
    pub fn revoke_node_identity(&self, node_id: NodeId) -> Result<bool, String> {
        let mut revoked = false;
        self.inner.mutate_identity(|registry| {
            revoked = registry.revoke_node(node_id).is_some();
            Ok(())
        })?;
        Ok(revoked)
    }

    /// Register (or rotation-add) a direct client identity with an
    /// explicit write permission; persists like
    /// [`Node::register_node_identity`].
    pub fn register_client_identity(
        &self,
        name: &str,
        fingerprint: Fingerprint,
        can_write: bool,
    ) -> Result<(), String> {
        self.inner
            .mutate_identity(|registry| registry.register_client(name, fingerprint, can_write))
    }

    /// Revoke one client identity at runtime; persists like
    /// [`Node::register_node_identity`].
    pub fn revoke_client_identity(&self, name: &str) -> Result<bool, String> {
        let mut revoked = false;
        self.inner.mutate_identity(|registry| {
            revoked = registry.revoke_client(name).is_some();
            Ok(())
        })?;
        Ok(revoked)
    }
}

impl Inner {
    fn status(&self) -> NodeStatus {
        let state = self.state.lock().unwrap();
        let mut learners: Vec<NodeId> = state.learners.iter().copied().collect();
        learners.sort_unstable();
        let negotiated_peers = {
            let records = self.peer_records.lock().unwrap();
            state
                .members
                .iter()
                .filter(|(id, _)| *id != self.cfg.id)
                .filter(|(id, _)| {
                    matches!(
                        records.get(id).map(|r| r.protocol),
                        Some(PeerProtocol::Negotiated { protocol, .. }) if protocol >= 2
                    )
                })
                .count()
        };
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
            pre_voting: state.pre_voting,
            group_commit_batches: self.group_commit_batches.load(Ordering::SeqCst),
            group_commit_entries: self.group_commit_entries.load(Ordering::SeqCst),
            negotiated_peers,
        }
    }

    fn peer_protocol(&self, peer: NodeId) -> PeerProtocol {
        self.peer_records
            .lock()
            .unwrap()
            .get(&peer)
            .map(|record| record.protocol)
            .unwrap_or(PeerProtocol::Unknown)
    }

    fn record_peer(&self, peer: NodeId, protocol: PeerProtocol) {
        if peer == 0 || peer == self.cfg.id {
            return;
        }
        // Bound memory against hello spam from arbitrary ids in
        // plaintext mode; real members/learners are few. When
        // full, evict a non-member/non-learner record first so
        // spam cannot permanently block legitimate members.
        let (members, learners) = {
            let state = self.state.lock().unwrap();
            (state.member_ids(), state.learners.clone())
        };
        let mut records = self.peer_records.lock().unwrap();
        if records.len() >= 1024 && !records.contains_key(&peer) {
            let evictable = records
                .keys()
                .find(|id| !members.contains(id) && !learners.contains(id))
                .copied();
            match evictable {
                Some(id) => {
                    records.remove(&id);
                }
                None => return,
            }
        }
        let previous = records.get(&peer).map(|record| record.protocol);
        if previous != Some(protocol) {
            eprintln!(
                "level=info event=consensus_peer_protocol node={} peer={peer} protocol={protocol:?}",
                self.cfg.id
            );
        }
        records.insert(
            peer,
            PeerRecord {
                protocol,
                updated: Instant::now(),
            },
        );
    }

    fn cfg2_gate_open(&self) -> bool {
        if self.cfg.advertised_features & feature::IDENTITY_CFG2 == 0 {
            return false;
        }
        let (members, learners) = {
            let state = self.state.lock().unwrap();
            (state.member_ids(), state.learners.clone())
        };
        members
            .iter()
            .chain(learners.iter())
            .filter(|id| **id != self.cfg.id)
            .all(|id| self.peer_protocol(*id).has_feature(feature::IDENTITY_CFG2))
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

    /// Persist term/voted_for; `false` on IO failure. Callers
    /// must not answer/act on the new term or vote when this
    /// fails: a crash would resurrect the old persisted state
    /// and the node could vote twice in one term.
    fn persist_state_locked(&self, state: &State) -> bool {
        let persist = self.persist.lock().unwrap();
        match persist.persist_state(state.current_term, state.voted_for) {
            Ok(()) => true,
            Err(e) => {
                eprintln!(
                    "level=error event=raft_persist_state_failed node={} error=\"{e}\"",
                    self.cfg.id
                );
                false
            }
        }
    }

    /// Step down to follower at `term` (must be >= current term).
    /// Caller holds the state lock. Returns `false` when raising
    /// the term could not be persisted: term/voted_for are then
    /// reverted to the persisted values (the node still steps
    /// down to follower) and the caller must refuse the RPC that
    /// carried the higher term instead of acking it — acking
    /// would let a crash resurrect the old term after this node
    /// already recognised the new leader/candidate.
    fn step_down(&self, state: &mut State, term: Term) -> bool {
        let mut persisted = true;
        if term > state.current_term {
            let (old_term, old_vote) = (state.current_term, state.voted_for);
            state.current_term = term;
            state.voted_for = None;
            if !self.persist_state_locked(state) {
                state.current_term = old_term;
                state.voted_for = old_vote;
                persisted = false;
            }
        }
        state.role = Role::Follower;
        state.leader_noop_index = 0;
        state.leader_since = None;
        self.changed.notify_all();
        persisted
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
        // Identity send gate: never replicate data (or votes) to a
        // node this registry does not know — revoking a node here
        // cuts off its inbound replication as well as its own
        // requests. Consequence for membership: register a new
        // node's fingerprint before `add_member`, or learner
        // catch-up cannot reach it.
        if let Some(identity) = &self.cfg.identity {
            let registry = identity.registry.read().unwrap();
            if registry.node_identity(to).is_none() {
                return Err(format!(
                    "identity: node {to} is not registered in the local identity registry; \
                     refusing to send (register its fingerprint first, or it was revoked)"
                ));
            }
        }
        // Capability gate (defense in depth; callers already
        // check): a new-feature RPC is only ever sent to a peer
        // that advertised the feature in `Hello`. An older peer
        // would reject the unknown tag anyway — never sending it
        // is what makes mixed-version operation the old mode
        // rather than a stream of errors.
        if matches!(
            rpc,
            Rpc::InstallSnapshotBegin { .. }
                | Rpc::InstallSnapshotChunk { .. }
                | Rpc::InstallSnapshotEnd { .. }
        ) && !self
            .peer_protocol(to)
            .has_feature(feature::STREAMED_SNAPSHOT)
        {
            return Err(format!(
                "streamed snapshot not negotiated with node {to} (peer protocol {:?}); \
                 refusing to send a new-feature RPC to a peer that did not advertise it",
                self.peer_protocol(to)
            ));
        }
        if matches!(rpc, Rpc::PreVote { .. })
            && !self.peer_protocol(to).has_feature(feature::PRE_VOTE)
        {
            return Err(format!(
                "pre-vote not negotiated with node {to} (peer protocol {:?}); \
                 refusing to send a new-feature RPC to a peer that did not advertise it",
                self.peer_protocol(to)
            ));
        }
        // Protocol refusal: no common version with this peer, or
        // the operator raised `protocol_min` above what the peer
        // negotiated. `Hello` itself is always allowed so the
        // record can heal after an upgrade. With the default
        // `protocol_min=1`, legacy/unknown peers get old-mode
        // RPCs exactly as before WP-3.
        if !matches!(rpc, Rpc::Hello { .. }) {
            match self.peer_protocol(to) {
                PeerProtocol::Incompatible {
                    their_min,
                    their_max,
                } => {
                    return Err(format!(
                        "protocol incompatible with node {to}: peer speaks [{their_min}, {their_max}], \
                         this node speaks [{}, {}]; refusing peer RPC until one side is upgraded",
                        self.cfg.protocol_min, self.cfg.protocol_max
                    ));
                }
                PeerProtocol::Legacy if self.cfg.protocol_min >= 2 => {
                    return Err(format!(
                        "node {to} is a legacy protocol-1 peer and protocol_min={} requires \
                         negotiated protocol 2; refusing peer RPC (upgrade node {to} or lower protocol_min)",
                        self.cfg.protocol_min
                    ));
                }
                PeerProtocol::Unknown if self.cfg.protocol_min >= 2 => {
                    return Err(format!(
                        "node {to} has not negotiated yet and protocol_min={} requires \
                         negotiated protocol 2; refusing peer RPC until Hello completes",
                        self.cfg.protocol_min
                    ));
                }
                PeerProtocol::Negotiated { protocol, .. } if protocol < self.cfg.protocol_min => {
                    return Err(format!(
                        "node {to} negotiated protocol {protocol}, below protocol_min={}; \
                         refusing peer RPC",
                        self.cfg.protocol_min
                    ));
                }
                _ => {}
            }
        }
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

    /// One `Hello` exchange with a peer, updating its negotiation
    /// record. Outcomes:
    /// - negotiated: record agreed protocol/features;
    /// - version ranges disjoint: record `Incompatible` (clear
    ///   refusal; peer RPCs to it are then refused locally);
    /// - peer rejected the unknown tag: record `Legacy`
    ///   (protocol 1, old mode);
    /// - transport failure: record unchanged (`Unknown` stays
    ///   unknown — an unreachable peer is not evidence of age).
    fn send_hello(&self, to: NodeId) {
        let rpc = Rpc::Hello {
            node_id: self.cfg.id,
            protocol_min: self.cfg.protocol_min,
            protocol_max: self.cfg.protocol_max,
            features: self.cfg.advertised_features,
        };
        match self.send_rpc_with_timeout(to, rpc, Duration::from_millis(500)) {
            Ok(RpcResponse::Hello {
                node_id,
                protocol_min,
                protocol_max,
                features,
                accepted,
            }) => {
                if node_id != to {
                    return; // sender binding already checked; be strict anyway
                }
                if !accepted {
                    self.record_peer(
                        to,
                        PeerProtocol::Incompatible {
                            their_min: protocol_min,
                            their_max: protocol_max,
                        },
                    );
                    return;
                }
                match negotiate(
                    self.cfg.protocol_min,
                    self.cfg.protocol_max,
                    self.cfg.advertised_features,
                    protocol_min,
                    protocol_max,
                    features,
                ) {
                    Some(agreed) => self.record_peer(
                        to,
                        PeerProtocol::Negotiated {
                            protocol: agreed.protocol,
                            features: agreed.features,
                        },
                    ),
                    None => self.record_peer(
                        to,
                        PeerProtocol::Incompatible {
                            their_min: protocol_min,
                            their_max: protocol_max,
                        },
                    ),
                }
            }
            Ok(RpcResponse::Client {
                result: Err(message),
                ..
            }) if message.contains("unknown rpc tag") => {
                // TCP path: the older peer's error envelope.
                self.record_peer(to, PeerProtocol::Legacy);
            }
            Err(message) if message.contains("unknown rpc tag") => {
                // In-process path: rejection before dispatch.
                self.record_peer(to, PeerProtocol::Legacy);
            }
            _ => {}
        }
    }

    /// Peers (members + learners) whose negotiation record is
    /// missing or stale enough to refresh. Legacy/incompatible
    /// records refresh sooner so a completed rolling upgrade (or
    /// a downgrade) is noticed promptly; negotiated records
    /// refresh slowly, mainly to notice a downgrade.
    fn peers_needing_hello(&self) -> Vec<NodeId> {
        let targets: Vec<NodeId> = {
            let state = self.state.lock().unwrap();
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
            targets
        };
        let records = self.peer_records.lock().unwrap();
        targets
            .into_iter()
            .filter(|peer| match records.get(peer) {
                None => true,
                Some(record) => {
                    let age = record.updated.elapsed();
                    match record.protocol {
                        PeerProtocol::Unknown => true,
                        PeerProtocol::Legacy | PeerProtocol::Incompatible { .. } => {
                            age >= Duration::from_secs(5)
                        }
                        PeerProtocol::Negotiated { .. } => age >= Duration::from_secs(20),
                    }
                }
            })
            .collect()
    }

    /// Background `Hello` refresh (coalesced): negotiation must
    /// never block heartbeats or elections, so it runs on its own
    /// thread, peers in parallel.
    fn schedule_hello_refresh(self: &Arc<Self>) {
        if self.hello_scheduled.swap(true, Ordering::SeqCst) {
            return;
        }
        let inner = self.clone();
        std::thread::spawn(move || {
            let peers = inner.peers_needing_hello();
            if !peers.is_empty() {
                std::thread::scope(|scope| {
                    for peer in peers {
                        let inner = &inner;
                        scope.spawn(move || inner.send_hello(peer));
                    }
                });
            }
            inner.hello_scheduled.store(false, Ordering::SeqCst);
        });
    }

    /// Synchronous `Hello` for peers with no record at all, used
    /// before a campaign decides between pre-vote and the legacy
    /// fallback: unknown must not be mistaken for legacy.
    fn ensure_hello(&self, peers: &[NodeId]) {
        let unknown: Vec<NodeId> = peers
            .iter()
            .copied()
            .filter(|peer| self.peer_protocol(*peer) == PeerProtocol::Unknown)
            .collect();
        if unknown.is_empty() {
            return;
        }
        std::thread::scope(|scope| {
            for peer in unknown {
                scope.spawn(move || self.send_hello(peer));
            }
        });
    }

    /// Apply one operator identity mutation to the shared registry
    /// and persist it when a registry file is configured. The
    /// in-memory change takes effect immediately; a persistence
    /// failure is reported (the change is live but would not
    /// survive a restart on this node).
    fn mutate_identity(
        &self,
        mutate: impl FnOnce(&mut IdentityRegistry) -> Result<(), String>,
    ) -> Result<(), String> {
        let Some(identity) = &self.cfg.identity else {
            return Err(
                "identity is not configured on this node (ClusterConfig::identity)".to_string(),
            );
        };
        // Hold the persist lock across mutate+snapshot+save so
        // concurrent operator actions persist in order; envelope
        // verification only needs the registry read lock, which is
        // released before the file write.
        let _persist_guard = self.identity_persist_lock.lock().unwrap();
        let snapshot = {
            let mut registry = identity.registry.write().unwrap();
            mutate(&mut registry)?;
            registry.clone()
        };
        if let Some(path) = &identity.registry_path {
            snapshot
                .save_to_file(path)
                .map_err(|e| format!("identity change applied in memory but not persisted: {e}"))?;
        }
        Ok(())
    }

    /// Compatibility entry for transports that present no peer
    /// fingerprint (in-process, plain TCP). With identity
    /// configured this rejects every envelope; see
    /// `handle_envelope_from`.
    pub(crate) fn handle_envelope(
        self: &Arc<Self>,
        envelope: Envelope,
    ) -> Result<Envelope, String> {
        self.handle_envelope_from(envelope, None)
    }

    pub(crate) fn handle_envelope_from(
        self: &Arc<Self>,
        envelope: Envelope,
        peer_fingerprint: Option<&Fingerprint>,
    ) -> Result<Envelope, String> {
        // A shut-down node must not answer RPCs from its stale
        // in-memory state (persistent pooled connections can
        // outlive the node object; see transport::serve_connection).
        if !self.running.load(Ordering::SeqCst) {
            return Err("node is shut down".to_string());
        }
        // Per-node identity first: the fingerprint the transport
        // observed for this connection must be registered for
        // exactly the claimed sender. This is what stops a holder
        // of the shared secret impersonating another node (or a
        // revoked node still talking). The registry read lock is
        // released before dispatch, so forwarding cannot deadlock
        // against a concurrent revocation.
        let verified = match &self.cfg.identity {
            Some(identity) => {
                let registry = identity.registry.read().unwrap();
                Some(
                    registry
                        .verify_sender(envelope.sender_id, peer_fingerprint)
                        .map_err(|e| e.to_string())?,
                )
            }
            None => None,
        };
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
            // Bound total senders too: arbitrary sender ids (each
            // with a valid seal in shared-secret mode, or any id
            // in plaintext mode) must not grow this map without
            // limit. Evict windows for senders that are not
            // current members/learners; if it is still full of
            // member windows, refuse the new sender.
            const MAX_REPLAY_WINDOWS: usize = 8192;
            if replay.len() >= MAX_REPLAY_WINDOWS
                && !replay.contains_key(&(envelope.sender_id, envelope.boot_id))
            {
                let (members, learners) = {
                    let state = self.state.lock().unwrap();
                    (state.member_ids(), state.learners.clone())
                };
                replay.retain(|(sender, _), _| {
                    members.contains(sender) || learners.contains(sender) || *sender == self.cfg.id
                });
                if replay.len() >= MAX_REPLAY_WINDOWS {
                    return Err("authentication failed: too many replay windows".to_string());
                }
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
            Rpc::InstallSnapshotBegin { leader_id, .. } => Some(*leader_id),
            Rpc::InstallSnapshotChunk { leader_id, .. } => Some(*leader_id),
            Rpc::InstallSnapshotEnd { leader_id, .. } => Some(*leader_id),
            Rpc::Hello { node_id, .. } => Some(*node_id),
            Rpc::PreVote { candidate_id, .. } => Some(*candidate_id),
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
        // Identity authorization: registered clients may not send
        // peer RPCs, and writes/membership need the explicit write
        // permission. Nodes (including forwarding a client RPC the
        // ingress node already authorized) are unrestricted here.
        if let Some(verified) = &verified {
            verified.authorize(&rpc).map_err(|e| e.to_string())?;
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
            let progressed = inner.apply_committed();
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
            if !progressed {
                // Apply is stalled on a local error (see
                // LOCAL_APPLY_ERROR_PREFIX): retry with backoff
                // instead of spinning on the failing entry.
                std::thread::sleep(Duration::from_millis(100));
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
        let mut last_hello_check = Instant::now() - Duration::from_secs(1);
        while self.running.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
            if !self.running.load(Ordering::SeqCst) {
                break;
            }
            // Keep Hello negotiation records fresh (background
            // thread; never blocks heartbeats/elections).
            if last_hello_check.elapsed() >= Duration::from_millis(500) {
                last_hello_check = Instant::now();
                self.schedule_hello_refresh();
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
                    // CheckQuorum first: a leader that has lost
                    // majority contact steps down promptly instead
                    // of holding clients until write timeouts.
                    if self.check_quorum_step_down() {
                        last_heartbeat =
                            Instant::now() - Duration::from_millis(self.cfg.heartbeat_ms);
                        continue;
                    }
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
                        self.campaign();
                        last_heartbeat =
                            Instant::now() - Duration::from_millis(self.cfg.heartbeat_ms);
                    }
                }
            }
        }
    }

    /// CheckQuorum: step down if a majority of members has not
    /// acked replication within one election timeout. Followers
    /// campaign on that same timescale when heartbeats stop, so a
    /// leader that cannot reach a majority for that long is
    /// either partitioned or about to be deposed; stepping down
    /// fails client writes fast (NotLeader) instead of holding
    /// them until propose timeouts, and stops the isolated leader
    /// from accepting writes it can never commit. Returns true
    /// when it stepped down. Single-member clusters never step
    /// down (self is the majority).
    fn check_quorum_step_down(&self) -> bool {
        let window = Duration::from_millis(self.cfg.election_timeout_min_ms);
        let mut state = self.state.lock().unwrap();
        if state.role != Role::Leader || state.members.len() <= 1 {
            return false;
        }
        // Grace for a freshly elected leader: the election win
        // was quorum contact; give it one window to collect acks.
        if let Some(since) = state.leader_since {
            if since.elapsed() < window {
                return false;
            }
        }
        let now = Instant::now();
        let active = state
            .members
            .iter()
            .filter(|(id, _)| {
                *id == self.cfg.id
                    || state
                        .peer_ack_at
                        .get(id)
                        .map(|at| now.duration_since(*at) < window)
                        .unwrap_or(false)
            })
            .count();
        if active >= state.majority() {
            return false;
        }
        eprintln!(
            "level=info event=raft_check_quorum_step_down node={} term={} active={active} members={}",
            self.cfg.id,
            state.current_term,
            state.members.len()
        );
        let term = state.current_term;
        self.step_down(&mut state, term);
        state.leader_id = None;
        // Do not immediately campaign: pre-vote (or the next
        // deadline) decides, and the majority side is probably
        // electing its own leader already.
        state.election_deadline = Instant::now() + self.election_timeout();
        true
    }

    /// Election deadline passed: campaign for leadership.
    ///
    /// With pre-vote negotiated, first probe with `PreVote`
    /// (no term change anywhere) and only start a real election
    /// after a majority says it would vote. A partitioned node
    /// therefore never raises its term, and rejoining cannot
    /// depose a healthy leader.
    ///
    /// Rolling-upgrade fallback: when some members are known
    /// legacy (protocol 1, no pre-vote) and the pre-vote round
    /// fails purely because negotiated peers are unreachable or
    /// too few — never on an explicit denial, which means a
    /// leader is alive or our log is stale — fall back to a real
    /// election exactly as before WP-3, so a mixed cluster keeps
    /// electing leaders. Once every member has negotiated
    /// pre-vote, the fallback never fires and the no-disruption
    /// guarantee is unconditional. Unknown peers are `Hello`ed
    /// first so they are not mistaken for legacy.
    fn campaign(self: &Arc<Self>) {
        let members = {
            let state = self.state.lock().unwrap();
            if !state.is_member(self.cfg.id) || state.role == Role::Leader {
                return;
            }
            state.member_ids()
        };
        let peers: Vec<NodeId> = members
            .iter()
            .copied()
            .filter(|id| *id != self.cfg.id)
            .collect();
        if peers.is_empty() {
            self.start_election();
            return;
        }
        if self.cfg.advertised_features & feature::PRE_VOTE == 0 {
            // Operator pinned this node to old election behaviour.
            self.start_election();
            return;
        }
        self.ensure_hello(&peers);
        let negotiated: Vec<NodeId> = peers
            .iter()
            .copied()
            .filter(|peer| self.peer_protocol(*peer).has_feature(feature::PRE_VOTE))
            .collect();
        let legacy_known = peers
            .iter()
            .any(|peer| self.peer_protocol(*peer) == PeerProtocol::Legacy);
        match self.pre_vote_round(&negotiated) {
            PreVoteOutcome::Won => self.start_election(),
            PreVoteOutcome::Denied => {
                // A peer explicitly refused: a leader is alive
                // or our log is stale. A real election would
                // only disrupt; wait for the next deadline
                // (already reset by the round).
            }
            PreVoteOutcome::Unreachable => {
                if legacy_known {
                    // Mixed cluster: pre-vote cannot reach a
                    // majority without legacy votes. Old-mode
                    // election preserves availability during the
                    // rolling upgrade.
                    self.start_election();
                }
                // Fully negotiated (or still unknown) peers:
                // partitioned or peers down. Stay follower with
                // the term unchanged; retry next deadline.
            }
            PreVoteOutcome::Aborted => {}
        }
    }

    /// One pre-vote round to `negotiated` peers. Changes no
    /// persistent state and does not raise the term; the only
    /// local mutations are the election deadline (next retry) and
    /// learning a higher term from a responder (syncing up is
    /// not disruption — the responder already had that term).
    fn pre_vote_round(self: &Arc<Self>, negotiated: &[NodeId]) -> PreVoteOutcome {
        let (term, last_index, last_term, majority, contact_at_start) = {
            let mut state = self.state.lock().unwrap();
            if !state.is_member(self.cfg.id) || state.role == Role::Leader {
                return PreVoteOutcome::Aborted;
            }
            state.pre_voting = true;
            state.election_deadline = Instant::now() + self.election_timeout();
            (
                state.current_term,
                state.last_log_index(),
                state.last_log_term(),
                state.majority(),
                state.last_leader_contact,
            )
        };
        let rpc = Rpc::PreVote {
            // Would-be term: what a real election would use.
            term: term + 1,
            candidate_id: self.cfg.id,
            last_log_index: last_index,
            last_log_term: last_term,
        };
        let responses: Vec<(NodeId, Result<RpcResponse, String>)> = std::thread::scope(|scope| {
            let handles: Vec<_> = negotiated
                .iter()
                .map(|peer| {
                    let rpc = rpc.clone();
                    scope.spawn(move || (*peer, self.send_rpc(*peer, rpc)))
                })
                .collect();
            handles
                .into_iter()
                .map(|h| {
                    h.join()
                        .unwrap_or((0, Err("pre-vote thread panicked".into())))
                })
                .collect()
        });
        let mut grants: HashSet<NodeId> = HashSet::from([self.cfg.id]);
        let mut denied = false;
        let mut higher_term: Option<Term> = None;
        for (peer, response) in responses {
            match response {
                Ok(RpcResponse::PreVote {
                    term: resp_term,
                    granted,
                }) => {
                    if resp_term > term {
                        higher_term = Some(higher_term.map_or(resp_term, |t| t.max(resp_term)));
                    } else if granted {
                        grants.insert(peer);
                    } else {
                        denied = true;
                    }
                }
                Ok(_) => denied = true,
                Err(_) => {
                    // Unreachable negotiated peer: partition or
                    // down. Not a denial.
                }
            }
        }
        let mut state = self.state.lock().unwrap();
        state.pre_voting = false;
        if let Some(resp_term) = higher_term {
            if resp_term > state.current_term {
                // Learn the newer term without having disrupted
                // anyone: our probe carried no state change.
                self.step_down(&mut state, resp_term);
                state.leader_id = None;
                state.election_deadline = Instant::now() + self.election_timeout();
            }
            return PreVoteOutcome::Aborted;
        }
        // Abort if the world changed during the round: a leader
        // contacted us, our term moved, or we stopped being a
        // member/campaigner. Winning a stale pre-vote must not
        // start an election against a live leader.
        if state.role == Role::Leader
            || state.current_term != term
            || !state.is_member(self.cfg.id)
            || state.last_leader_contact != contact_at_start
        {
            return PreVoteOutcome::Aborted;
        }
        if grants.len() >= majority {
            PreVoteOutcome::Won
        } else if denied {
            PreVoteOutcome::Denied
        } else {
            PreVoteOutcome::Unreachable
        }
    }

    fn start_election(self: &Arc<Self>) {
        let (term, last_index, last_term, peers, majority) = {
            let mut state = self.state.lock().unwrap();
            if !state.is_member(self.cfg.id) {
                return;
            }
            let (old_term, old_vote) = (state.current_term, state.voted_for);
            state.role = Role::Candidate;
            state.current_term += 1;
            state.voted_for = Some(self.cfg.id);
            state.leader_id = None;
            state.leader_noop_index = 0;
            state.election_deadline = Instant::now() + self.election_timeout();
            if !self.persist_state_locked(&state) {
                // The self-vote is not durable: do not campaign.
                // A crash would resurrect the old term/vote and
                // this node could vote for someone else in the
                // term it just claimed.
                state.role = Role::Follower;
                state.current_term = old_term;
                state.voted_for = old_vote;
                return;
            }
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
            self.become_leader(term, &HashSet::from([self.cfg.id]));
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
            self.become_leader(term, &votes);
        }
    }

    fn become_leader(self: &Arc<Self>, term: Term, voters: &HashSet<NodeId>) {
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
            state.leader_since = Some(Instant::now());
            state.last_leader_contact = Some(Instant::now());
            // The voters just proved quorum contact; seed their
            // ack timestamps so CheckQuorum measures from the
            // election, not from an empty map.
            let now = Instant::now();
            for voter in voters {
                if *voter != self.cfg.id {
                    state.peer_ack_at.insert(*voter, now);
                }
            }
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
                state.leader_since = None;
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

    /// Leader side of streamed snapshot transfer (WP-4/WP-9):
    /// Begin, then chunks one ack at a time, then End. The
    /// receiver's ack carries its verified resume offset, so a
    /// rejected/corrupt chunk retransmits from there instead of
    /// restarting, and an interrupted transfer resumes on the
    /// next replication round from the on-disk partial. Bounded
    /// memory: one chunk at a time, read from the snapshot file.
    /// One round's transfer is capped in time so a huge snapshot
    /// cannot stall heartbeats to the rest of the cluster
    /// indefinitely; the next round resumes. Returns the legacy
    /// `RpcResponse::Snapshot` shape so the replication round's
    /// match-index/step-down handling is shared.
    fn send_snapshot_streamed(
        &self,
        peer: NodeId,
        term: Term,
        index: LogIndex,
    ) -> Result<RpcResponse, String> {
        let path = snapshot::snapshot_path(&self.cfg.data_dir, index);
        let mut sender = snapshot::StreamSender::open(&path, snapshot::DEFAULT_STREAM_CHUNK_BYTES)?;
        if sender.meta().last_included_index != index {
            return Err(format!(
                "snapshot file {} is for index {}, not {index}",
                path.display(),
                sender.meta().last_included_index
            ));
        }
        let total = sender.total_len();
        let deadline = Instant::now() + Duration::from_secs(60);
        // Helper: one streamed frame RPC, translating the ack.
        // `Ok(received_bytes)` on success, `Err(response)` when
        // the round should end with that response (higher term),
        // `Err` string via the outer Result for transport errors.
        let send_frame = |rpc: Rpc| -> Result<Result<u64, RpcResponse>, String> {
            match self.send_rpc_with_timeout(peer, rpc, SNAPSHOT_RPC_TIMEOUT)? {
                RpcResponse::SnapshotChunk {
                    term: resp_term,
                    success,
                    received_bytes,
                    error,
                } => {
                    if resp_term > term {
                        return Ok(Err(RpcResponse::Snapshot {
                            term: resp_term,
                            success: false,
                        }));
                    }
                    if success {
                        Ok(Ok(received_bytes))
                    } else if error
                        .as_deref()
                        .is_some_and(|message| message.starts_with("refused:"))
                    {
                        // Hard refusal (stale term, not a member,
                        // no transfer in progress): end the round.
                        Err(format!(
                            "streamed snapshot {} by node {peer}",
                            error.unwrap_or_default()
                        ))
                    } else {
                        // Rejection carries the resume offset;
                        // surface it as a seek target, not a
                        // hard failure, unless it is nonsense.
                        if received_bytes <= total {
                            Ok(Ok(received_bytes))
                        } else {
                            Err(format!(
                                "streamed snapshot rejected by node {peer}: {}",
                                error.unwrap_or_else(|| "no reason given".to_string())
                            ))
                        }
                    }
                }
                other => Err(format!(
                    "unexpected response to streamed snapshot frame from node {peer}: {other:?}"
                )),
            }
        };
        let begin = Rpc::InstallSnapshotBegin {
            term,
            leader_id: self.cfg.id,
            frame: sender.begin_frame().encode(),
        };
        let resume = match send_frame(begin)? {
            Ok(received) => received,
            Err(response) => return Ok(response),
        };
        sender.seek_to(resume)?;
        // Chunk loop with bounded non-progress: a receiver that
        // keeps rejecting the same offset fails the round (the
        // next round retries from its resume offset) instead of
        // spinning here.
        let mut stalls = 0usize;
        loop {
            if Instant::now() >= deadline {
                return Err(format!(
                    "streamed snapshot to node {peer} paused at {}/{total} bytes                      (round time cap); next round resumes",
                    sender.next_offset()
                ));
            }
            match sender.next_chunk() {
                Some(Ok(chunk)) => {
                    let sent_offset = chunk.offset;
                    let rpc = Rpc::InstallSnapshotChunk {
                        term,
                        leader_id: self.cfg.id,
                        frame: snapshot::StreamFrame::Chunk(chunk).encode(),
                    };
                    let received = match send_frame(rpc)? {
                        Ok(received) => received,
                        Err(response) => return Ok(response),
                    };
                    if received > sent_offset {
                        stalls = 0;
                        if received != sender.next_offset() {
                            sender.seek_to(received)?;
                        }
                    } else {
                        stalls += 1;
                        if stalls > 8 {
                            return Err(format!(
                                "streamed snapshot to node {peer} made no progress                                  at offset {received} after repeated retransmits"
                            ));
                        }
                        sender.seek_to(received)?;
                    }
                }
                Some(Err(e)) => return Err(e),
                None => break,
            }
        }
        let end = Rpc::InstallSnapshotEnd {
            term,
            leader_id: self.cfg.id,
            frame: sender.end_frame().encode(),
        };
        match send_frame(end)? {
            Ok(received) if received >= total => Ok(RpcResponse::Snapshot {
                term,
                success: true,
            }),
            Ok(received) => Err(format!(
                "streamed snapshot End acked at {received}/{total} bytes by node {peer};                  next round resumes"
            )),
            Err(response) => Ok(response),
        }
    }

    /// One replication round to every member and learner. Caller
    /// holds `replicate_lock`. Returns `(acks, commit_advanced)`:
    /// the number of *members* that acked with the leader's current
    /// term (used by quorum reads) and whether the commit index
    /// moved. The caller applies newly committed entries after
    /// releasing `replicate_lock`.
    fn replicate_all_locked(self: &Arc<Self>) -> (usize, bool) {
        enum Job {
            Append {
                prev_index: LogIndex,
                sent: usize,
            },
            Snapshot {
                index: LogIndex,
            },
            /// Leadership heartbeat to a peer whose streamed
            /// snapshot is transferring in the background: counts
            /// as a quorum ack, never touches match/next index.
            Heartbeat,
        }
        // Streamed snapshots to start in the background this
        // round: (peer, snapshot index). Started after the state
        // lock drops, off `replicate_lock`.
        let mut snapshot_spawns: Vec<(NodeId, LogIndex)> = Vec::new();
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
            let rpcs: Vec<(NodeId, Option<Rpc>, Job)> = targets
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
                        // Streamed (chunked, bounded memory) when
                        // the peer negotiated the feature; legacy
                        // single-frame otherwise, and an explicit
                        // refusal — never truncation — when the
                        // snapshot cannot fit a legacy frame and
                        // the peer cannot stream.
                        let index = state.snapshot_index;
                        let file_len = std::fs::metadata(snapshot::snapshot_path(
                            &self.cfg.data_dir,
                            index,
                        ))
                        .map(|meta| meta.len())
                        .unwrap_or(0);
                        let caps: &[&str] = if self
                            .peer_protocol(*peer)
                            .has_feature(feature::STREAMED_SNAPSHOT)
                        {
                            &[snapshot::SNAPSHOT_STREAM_CAPABILITY]
                        } else {
                            &[]
                        };
                        match snapshot::choose_transfer_mode(
                            caps.iter().copied(),
                            file_len,
                            wire::MAX_FRAME_BYTES as u64,
                        ) {
                            Ok(snapshot::TransferMode::StreamedV2) => {
                                if file_len == 0 {
                                    return None;
                                }
                                // Transfer in the background: a
                                // multi-hundred-MiB snapshot must
                                // not hold `replicate_lock` (and
                                // with it heartbeats/commit for
                                // every other peer) for its whole
                                // duration. This round sends the
                                // peer a leadership heartbeat; the
                                // background thread updates
                                // match/next index on completion.
                                let already = {
                                    let mut inflight =
                                        self.snapshot_inflight.lock().unwrap();
                                    !inflight.insert(*peer)
                                };
                                if !already {
                                    snapshot_spawns.push((*peer, index));
                                }
                                return Some((
                                    *peer,
                                    Some(Rpc::AppendEntries {
                                        term: state.current_term,
                                        leader_id: self.cfg.id,
                                        prev_log_index: state.last_log_index(),
                                        prev_log_term: state.last_log_term(),
                                        leader_commit: state.commit_index,
                                        entries: Vec::new(),
                                    }),
                                    Job::Heartbeat,
                                ));
                            }
                            Ok(snapshot::TransferMode::LegacySingleFrame) => {
                                let data = self.snapshot_bytes(index)?;
                                return Some((
                                    *peer,
                                    Some(Rpc::InstallSnapshot {
                                        term: state.current_term,
                                        leader_id: self.cfg.id,
                                        last_included_index: index,
                                        last_included_term: state.snapshot_term,
                                        data: (*data).clone(),
                                    }),
                                    Job::Snapshot { index },
                                ));
                            }
                            Err(message) => {
                                eprintln!(
                                    "level=error event=raft_snapshot_transfer_refused node={} peer={peer} index={index} error=\"{message}\"",
                                    self.cfg.id
                                );
                                return None;
                            }
                        }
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
                        Some(Rpc::AppendEntries {
                            term: state.current_term,
                            leader_id: self.cfg.id,
                            prev_log_index: prev_index,
                            prev_log_term: prev_term,
                            leader_commit: state.commit_index,
                            entries,
                        }),
                        Job::Append { prev_index, sent },
                    ))
                })
                .collect();
            (state.current_term, rpcs)
        };
        for (peer, index) in snapshot_spawns {
            let inner = self.clone();
            std::thread::spawn(move || {
                let result = inner.send_snapshot_streamed(peer, term, index);
                inner.snapshot_inflight.lock().unwrap().remove(&peer);
                match result {
                    Ok(RpcResponse::Snapshot {
                        term: resp_term,
                        success,
                    }) => {
                        let mut commit_advanced = false;
                        {
                            let mut state = inner.state.lock().unwrap();
                            if resp_term > term && resp_term > state.current_term {
                                inner.step_down(&mut state, resp_term);
                                state.leader_id = None;
                            } else if success
                                && state.role == Role::Leader
                                && state.current_term == term
                            {
                                state.peer_ack_at.insert(peer, Instant::now());
                                let current = state.match_index.get(&peer).copied().unwrap_or(0);
                                if index > current {
                                    state.match_index.insert(peer, index);
                                }
                                let next = state.next_index.get(&peer).copied().unwrap_or(1);
                                state.next_index.insert(peer, next.max(index + 1));
                                commit_advanced = inner.advance_commit_locked(&mut state);
                            }
                        }
                        if commit_advanced {
                            inner.schedule_apply();
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        eprintln!(
                            "level=warn event=raft_snapshot_stream_failed node={} peer={peer} index={index} error=\"{e}\"",
                            inner.cfg.id
                        );
                    }
                }
            });
        }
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
                            Job::Append { .. } | Job::Heartbeat => PEER_RPC_TIMEOUT,
                        };
                        scope.spawn(move || {
                            let response = match (rpc, &job) {
                                (Some(rpc), _) => self.send_rpc_with_timeout(peer, rpc, timeout),
                                (None, Job::Snapshot { .. }) => {
                                    Err("internal: snapshot job without rpc".to_string())
                                }
                                (None, _) => Err("internal: job without rpc".to_string()),
                            };
                            // CheckQuorum contact stamp, recorded
                            // at arrival: a response in our term
                            // (even a conflict/backtrack reply)
                            // proves the peer still recognises
                            // this leadership. Recording here, not
                            // after the join, keeps one dead peer's
                            // timeout from ageing healthy peers.
                            let resp_term = match &response {
                                Ok(RpcResponse::Append { term: t, .. }) => Some(*t),
                                Ok(RpcResponse::Snapshot { term: t, .. }) => Some(*t),
                                _ => None,
                            };
                            if resp_term == Some(term) {
                                let mut state = self.state.lock().unwrap();
                                if state.role == Role::Leader && state.current_term == term {
                                    state.peer_ack_at.insert(peer, Instant::now());
                                }
                            }
                            (peer, job, response)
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
                // Acks collected before a step-down must not be
                // accepted by quorum reads.
                return (0, false);
            }
            for (peer, job, response) in responses {
                let resp_term = match &response {
                    Ok(RpcResponse::Append { term, .. }) => *term,
                    Ok(RpcResponse::Snapshot { term, .. }) => *term,
                    _ => continue,
                };
                if resp_term > term {
                    self.step_down(&mut state, resp_term);
                    return (0, false);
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
                    (
                        Job::Snapshot { index, .. },
                        Ok(RpcResponse::Snapshot { success: true, .. }),
                    ) => {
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
    /// Returns whether `last_applied` advanced at all (the
    /// background applier backs off when it did not, e.g. a local
    /// apply error is stalling the head entry).
    fn apply_committed(&self) -> bool {
        let _guard = self.apply_lock.lock().unwrap();
        let applied_before = self.state.lock().unwrap().last_applied;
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
            } else if entry.command.starts_with(identity::CONFIG2_PREFIX) {
                // Identity config entry (CFG2). No code path issues
                // these yet — issuance is gated on every node
                // advertising the identity capability (WP-3), since
                // a node that does not understand CFG2 would ignore
                // the change. Internal entries are never passed to
                // the state machine; membership (CFG1) is
                // unaffected either way.
                Ok(b"identity-change: gated, not applied by this version".to_vec())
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
            if let Err(message) = &result {
                if message.starts_with(LOCAL_APPLY_ERROR_PREFIX) {
                    // Local failure (this node's IO/resources):
                    // the entry is committed and applied
                    // elsewhere, so skipping it would diverge
                    // this state machine. Stall here and retry;
                    // never record a result or advance past it.
                    eprintln!(
                        "level=error event=raft_apply_local_error node={} index={} error=\"{message}\"",
                        self.cfg.id, entry.index
                    );
                    break;
                }
            }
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
        self.state.lock().unwrap().last_applied > applied_before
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

    /// Append one command to the leader log through the
    /// group-commit queue. Concurrent proposers coalesce: one
    /// drainer appends each batch with a single log write and a
    /// single fsync (when `sync` is on), then replication sends
    /// the batch in one round. With the default window of 0
    /// there is no added latency — a lone proposer drains
    /// immediately as a batch of one, exactly the old path; a
    /// non-zero `group_commit_window_ms` additionally gathers
    /// for up to that long. Durability/ack semantics are
    /// unchanged: the entry is fsynced on the leader before it
    /// can replicate, and acknowledged only after majority fsync
    /// + apply (see `propose_encoded`).
    fn append_group_commit(&self, command: &[u8]) -> Result<(LogIndex, Term), ProposeError> {
        let slot = Arc::new(AppendSlot::new());
        {
            let (queue, condvar) = &self.append_queue;
            queue.lock().unwrap().push_back(PendingAppend {
                command: command.to_vec(),
                slot: slot.clone(),
            });
            condvar.notify_all();
        }
        if !self.append_draining.swap(true, Ordering::SeqCst) {
            self.drain_append_queue();
        }
        slot.wait()
    }

    /// Drain the append queue batch by batch. Runs on a proposer
    /// thread; ownership (`append_draining`) is released only
    /// while holding the queue lock with an empty queue, so no
    /// enqueue can be stranded without a drainer.
    fn drain_append_queue(&self) {
        // Match the replication batch cap: larger batches would
        // split across rounds anyway.
        const MAX_BATCH: usize = 256;
        loop {
            let mut batch: Vec<PendingAppend> = {
                let (queue, condvar) = &self.append_queue;
                let mut queue = queue.lock().unwrap();
                if queue.is_empty() {
                    self.append_draining.store(false, Ordering::SeqCst);
                    return;
                }
                let mut batch = Vec::new();
                while batch.len() < MAX_BATCH {
                    match queue.pop_front() {
                        Some(pending) => batch.push(pending),
                        None => break,
                    }
                }
                // Optional gathering window: wait (releasing the
                // queue lock) for more appends to join this
                // batch. Only the drainer waits; proposers that
                // arrive meanwhile enqueue and notify.
                let window = Duration::from_millis(self.cfg.group_commit_window_ms);
                if !window.is_zero() && batch.len() < MAX_BATCH {
                    let deadline = Instant::now() + window;
                    while batch.len() < MAX_BATCH {
                        while batch.len() < MAX_BATCH {
                            match queue.pop_front() {
                                Some(pending) => batch.push(pending),
                                None => break,
                            }
                        }
                        let now = Instant::now();
                        if now >= deadline || batch.len() >= MAX_BATCH {
                            break;
                        }
                        let (guard, _) = condvar.wait_timeout(queue, deadline - now).unwrap();
                        queue = guard;
                    }
                }
                batch
            };
            self.append_batch(&mut batch);
        }
    }

    /// Append one drained batch under the state lock (index
    /// assignment, log order and persist order stay identical,
    /// as in the old single-append path), completing every
    /// waiter's slot. If leadership was lost while queueing, the
    /// whole batch fails `NotLeader` and each proposer retries /
    /// forwards — nothing was appended, so retry is safe.
    fn append_batch(&self, batch: &mut Vec<PendingAppend>) {
        let mut state = self.state.lock().unwrap();
        if state.role != Role::Leader || !state.is_member(self.cfg.id) {
            let leader = state.leader_id;
            drop(state);
            for pending in batch.drain(..) {
                pending
                    .slot
                    .complete(Err(ProposeError::NotLeader { leader }));
            }
            return;
        }
        let term = state.current_term;
        let first_index = state.last_log_index() + 1;
        let entries: Vec<Entry> = batch
            .iter()
            .enumerate()
            .map(|(offset, pending)| Entry {
                term,
                index: first_index + offset as u64,
                command: pending.command.clone(),
            })
            .collect();
        {
            let mut persist = self.persist.lock().unwrap();
            // One write + one fsync for the whole batch: this is
            // the group-commit saving. Entries are durable on
            // the leader before any of them can replicate or be
            // acknowledged, exactly as with single appends.
            if let Err(e) = persist.append_entries(&entries) {
                drop(persist);
                drop(state);
                for pending in batch.drain(..) {
                    pending
                        .slot
                        .complete(Err(ProposeError::Transport(e.clone())));
                }
                return;
            }
        }
        let last_index = first_index + entries.len() as u64 - 1;
        state.match_index.insert(self.cfg.id, last_index);
        let has_config = entries
            .iter()
            .any(|entry| decode_config(&entry.command).is_some());
        state.log.extend(entries);
        if has_config {
            // Single-server changes take effect on append.
            self.refresh_membership(&mut state);
        }
        self.group_commit_batches.fetch_add(1, Ordering::SeqCst);
        self.group_commit_entries
            .fetch_add(batch.len() as u64, Ordering::SeqCst);
        drop(state);
        for (offset, pending) in batch.drain(..).enumerate() {
            pending
                .slot
                .complete(Ok((first_index + offset as u64, term)));
        }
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
            let (is_leader, leader_hint) = {
                let state = self.state.lock().unwrap();
                (
                    state.role == Role::Leader && state.is_member(self.cfg.id),
                    state.leader_id,
                )
            };
            if is_leader {
                // Group-commit append: concurrent proposers share
                // one log write + fsync and one replication round.
                match self.append_group_commit(command) {
                    Ok((index, term)) => break (index, term),
                    Err(ProposeError::NotLeader { .. }) => {
                        // Leadership was lost while queueing;
                        // nothing was appended, so fall through to
                        // the forward/wait retry below.
                        if Instant::now() >= deadline {
                            return Err(ProposeError::NotLeader {
                                leader: self.state.lock().unwrap().leader_id,
                            });
                        }
                        std::thread::sleep(Duration::from_millis(10));
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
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
            // `host:port` with a DNS hostname is as valid as an IP
            // literal: the pooled transport resolves names at
            // connect time, and membership addresses are stored
            // verbatim in the log/snapshot.
            if transport::split_host_port(addr).is_err() {
                return Err(ProposeError::Invalid(format!(
                    "membership address {addr:?} is not host:port"
                )));
            }
        }
        // One membership change at a time on this node, end to
        // end. Without this, two concurrent changes could both
        // pass the "previous config committed" check and append
        // successive configs whose majorities may not overlap.
        // (A forwarded change holds the origin node's lock while
        // the leader holds its own; locks are per-node and the
        // leader never calls back, so this cannot deadlock.)
        let _membership_guard = self.membership_lock.lock().unwrap();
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
                    // Negotiate before catch-up traffic: with a
                    // raised protocol_min, replication to an
                    // unnegotiated learner would be refused; with
                    // defaults this just records its features (or
                    // legacy status) early. Best-effort — catch-up
                    // itself surfaces unreachability.
                    self.send_hello(node_id);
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
                    // Leadership must be re-confirmed after the
                    // round, before its acks/commit are accepted:
                    // a step-down during the round (higher term
                    // seen) cancels the read even if a majority
                    // acked before it.
                    let still_leader = {
                        let state = self.state.lock().unwrap();
                        state.role == Role::Leader
                            && state.current_term == term
                            && state.is_member(self.cfg.id)
                    };
                    if !still_leader || acks + 1 < majority {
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
                    // Step-down cancels the read even when the
                    // commit index is already applied: accepting
                    // it now could serve state a newer leader has
                    // already superseded.
                    if !still_leader {
                        break 'attempt Err(ProposeError::LeadershipLost);
                    }
                    if last_applied >= commit_index {
                        break 'attempt Ok(commit_index);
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
                // Re-check leadership at execution time, and again
                // after: a step-down between the quorum check and
                // the read (or during it) cancels the result
                // instead of serving possibly-stale state.
                let leader_term = {
                    let state = self.state.lock().unwrap();
                    if state.role == Role::Leader && state.is_member(self.cfg.id) {
                        Some(state.current_term)
                    } else {
                        None
                    }
                };
                let Some(leader_term) = leader_term else {
                    break 'attempt Err(ProposeError::LeadershipLost);
                };
                let result = self
                    .applier
                    .lock()
                    .unwrap()
                    .read(command)
                    .map_err(ProposeError::Apply);
                let still_leader = {
                    let state = self.state.lock().unwrap();
                    state.role == Role::Leader && state.current_term == leader_term
                };
                if !still_leader {
                    break 'attempt Err(ProposeError::LeadershipLost);
                }
                result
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

    /// Inbound protocol refusal: with `protocol_min` raised to 2,
    /// peer RPCs from a peer already known to be legacy (or
    /// incompatible) are denied, so a strict node cannot be led
    /// by — or vote for — an old-mode peer. Unknown peers are
    /// allowed until `Hello` classifies them. With the default
    /// `protocol_min=1` this never fires: old mode is served
    /// exactly as before.
    fn peer_rpc_refused(&self, sender: NodeId) -> bool {
        if self.cfg.protocol_min < 2 {
            return false;
        }
        matches!(
            self.peer_protocol(sender),
            PeerProtocol::Legacy | PeerProtocol::Incompatible { .. }
        )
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
                if self.peer_rpc_refused(candidate_id)
                    || !state.is_member(self.cfg.id)
                    || !state.is_member(candidate_id)
                {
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
                if term > state.current_term && !self.step_down(&mut state, term) {
                    // Higher term could not be persisted: refuse
                    // rather than vote in a term a crash would
                    // forget.
                    return RpcResponse::Vote {
                        term: state.current_term,
                        granted: false,
                    };
                }
                let log_ok = last_log_term > state.last_log_term()
                    || (last_log_term == state.last_log_term()
                        && last_log_index >= state.last_log_index());
                let can_vote = state.voted_for.is_none() || state.voted_for == Some(candidate_id);
                if log_ok && can_vote {
                    let old_vote = state.voted_for;
                    state.voted_for = Some(candidate_id);
                    if !self.persist_state_locked(&state) {
                        state.voted_for = old_vote;
                        return RpcResponse::Vote {
                            term: state.current_term,
                            granted: false,
                        };
                    }
                    state.election_deadline = Instant::now() + self.election_timeout();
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
                    if self.peer_rpc_refused(leader_id) {
                        return RpcResponse::Append {
                            term: state.current_term,
                            success: false,
                            conflict_index: state.last_log_index() + 1,
                            conflict_term: 0,
                        };
                    }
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
                    // Recognise the leader for this term. If the
                    // higher term cannot be persisted, refuse the
                    // RPC instead of acking a leader a crash would
                    // make us forget (and possibly vote against).
                    if !self.step_down(&mut state, term) {
                        return RpcResponse::Append {
                            term: state.current_term,
                            success: false,
                            conflict_index: state.last_log_index() + 1,
                            conflict_term: 0,
                        };
                    }
                    state.leader_id = Some(leader_id);
                    state.election_deadline = Instant::now() + self.election_timeout();
                    state.last_leader_contact = Some(Instant::now());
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
                    // Highest index this RPC actually verifies:
                    // the prev entry (term-checked below, or the
                    // snapshot boundary) plus the new entries it
                    // carries. Commit must never advance past it
                    // into a possibly-divergent local suffix the
                    // leader has not confirmed (Raft: commit =
                    // min(leaderCommit, index of last new entry)).
                    let verified_up_to = entries
                        .last()
                        .map(|e| e.index)
                        .unwrap_or(prev_log_index)
                        .max(prev_log_index);
                    if entries.is_empty() && prev_log_index == state.snapshot_index {
                        // Heartbeat at/behind our snapshot boundary.
                        let new_commit = leader_commit.min(verified_up_to);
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
                        // Entries must be a contiguous run no newer
                        // than the leader's term; anything else is
                        // a malformed RPC, never partially applied
                        // past the break.
                        for pair in entries.windows(2) {
                            if pair[1].index != pair[0].index + 1 {
                                append_error = Some(pair[0].index + 1);
                                break;
                            }
                        }
                        if append_error.is_none() && entries.iter().any(|e| e.term > term) {
                            append_error = Some(prev_log_index + 1);
                        }
                        for entry in &entries {
                            if append_error.is_some() {
                                break;
                            }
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
                            let new_commit = leader_commit.min(verified_up_to);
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
            Rpc::InstallSnapshotBegin {
                term,
                leader_id,
                frame,
            } => self.handle_snapshot_stream_frame(term, leader_id, &frame),
            Rpc::InstallSnapshotChunk {
                term,
                leader_id,
                frame,
            } => self.handle_snapshot_stream_frame(term, leader_id, &frame),
            Rpc::InstallSnapshotEnd {
                term,
                leader_id,
                frame,
            } => self.handle_snapshot_stream_frame(term, leader_id, &frame),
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
            Rpc::Hello {
                node_id,
                protocol_min,
                protocol_max,
                features,
            } => {
                // Record what the peer advertised (the envelope
                // sender binding already proved node_id == sender)
                // and answer with our own advertisement. No
                // version overlap = clear refusal, recorded as
                // incompatible on both sides.
                let agreed = negotiate(
                    self.cfg.protocol_min,
                    self.cfg.protocol_max,
                    self.cfg.advertised_features,
                    protocol_min,
                    protocol_max,
                    features,
                );
                match agreed {
                    Some(agreed) => self.record_peer(
                        node_id,
                        PeerProtocol::Negotiated {
                            protocol: agreed.protocol,
                            features: agreed.features,
                        },
                    ),
                    None => self.record_peer(
                        node_id,
                        PeerProtocol::Incompatible {
                            their_min: protocol_min,
                            their_max: protocol_max,
                        },
                    ),
                }
                RpcResponse::Hello {
                    node_id: self.cfg.id,
                    protocol_min: self.cfg.protocol_min,
                    protocol_max: self.cfg.protocol_max,
                    features: self.cfg.advertised_features,
                    accepted: agreed.is_some(),
                }
            }
            Rpc::PreVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                // Answering a pre-vote changes NOTHING: no term
                // bump, no voted_for, no deadline reset, no
                // leader change. That is the whole point — a
                // partitioned prober cannot disrupt the cluster,
                // however often it probes.
                let state = self.state.lock().unwrap();
                let log_ok = last_log_term > state.last_log_term()
                    || (last_log_term == state.last_log_term()
                        && last_log_index >= state.last_log_index());
                // Leader-lease check: a leader contacted us
                // within one election timeout (or we are the
                // leader), so the prober is partitioned/stale.
                let leader_alive = state.role == Role::Leader
                    || state
                        .last_leader_contact
                        .map(|at| {
                            at.elapsed() < Duration::from_millis(self.cfg.election_timeout_min_ms)
                        })
                        .unwrap_or(false);
                let granted = state.is_member(self.cfg.id)
                    && state.is_member(candidate_id)
                    && candidate_id != self.cfg.id
                    // Would-be term must be ahead of ours: a
                    // prober at/behind our term first syncs from
                    // the term in this response.
                    && term > state.current_term
                    && log_ok
                    && !leader_alive;
                RpcResponse::PreVote {
                    term: state.current_term,
                    granted,
                }
            }
        }
    }

    /// Follower side of streamed snapshot transfer (WP-4/WP-9).
    /// Leader recognition is identical to legacy InstallSnapshot;
    /// chunks land in a temp file and nothing is installed or
    /// restored until End verifies the whole transfer (see
    /// `snapshot::StreamReceiver`). Hard refusals carry a
    /// `refused:` error prefix so the leader ends the round
    /// instead of retransmitting; chunk rejections carry the
    /// resume offset.
    fn handle_snapshot_stream_frame(
        &self,
        term: Term,
        leader_id: NodeId,
        frame_bytes: &[u8],
    ) -> RpcResponse {
        let ack = |term: Term, success: bool, received_bytes: u64, error: Option<String>| {
            RpcResponse::SnapshotChunk {
                term,
                success,
                received_bytes,
                error,
            }
        };
        let frame = match snapshot::StreamFrame::decode(frame_bytes) {
            Ok(frame) => frame,
            Err(e) => {
                return ack(
                    self.state.lock().unwrap().current_term,
                    false,
                    0,
                    Some(format!("refused: bad stream frame: {e}")),
                );
            }
        };
        {
            let mut state = self.state.lock().unwrap();
            if self.peer_rpc_refused(leader_id)
                || term < state.current_term
                || (term == state.current_term
                    && !state.is_member(leader_id)
                    && state.leader_id != Some(leader_id))
            {
                return ack(
                    state.current_term,
                    false,
                    0,
                    Some("refused: stale term or leader not in current membership".to_string()),
                );
            }
            if !self.step_down(&mut state, term) {
                // Higher term could not be persisted: refuse
                // rather than ack a term a restart would forget.
                return ack(
                    state.current_term,
                    false,
                    0,
                    Some(
                        "refused: could not persist term/vote; refusing snapshot stream"
                            .to_string(),
                    ),
                );
            }
            state.leader_id = Some(leader_id);
            state.election_deadline = Instant::now() + self.election_timeout();
            state.last_leader_contact = Some(Instant::now());
        }
        let current_term = self.state.lock().unwrap().current_term;
        match frame {
            snapshot::StreamFrame::Begin(begin) => {
                let index = begin.meta.last_included_index;
                let total_len = begin.total_len;
                if index <= self.state.lock().unwrap().commit_index {
                    *self.stream_receiver.lock().unwrap() = Some(StreamState::Covered {
                        leader_id,
                        term,
                        total_len,
                    });
                    return ack(current_term, true, total_len, None);
                }
                // A partial for a different snapshot is abandoned;
                // a partial for this one is resumed by `begin`.
                {
                    let mut slot = self.stream_receiver.lock().unwrap();
                    if let Some(StreamState::Receiving { receiver, .. }) = slot.take() {
                        if receiver.begin_info().meta.last_included_index != index {
                            receiver.abort();
                        }
                    }
                }
                let config = snapshot::StreamReceiverConfig {
                    sync: self.cfg.sync,
                    retention: self.cfg.snapshot_retention,
                    // Bounded by default; 0 in the cluster config
                    // is the explicit operator opt-out.
                    max_total_len: if self.cfg.max_snapshot_bytes == 0 {
                        None
                    } else {
                        Some(self.cfg.max_snapshot_bytes)
                    },
                };
                match snapshot::StreamReceiver::begin(&self.cfg.data_dir, begin, config) {
                    Ok((receiver, resume)) => {
                        *self.stream_receiver.lock().unwrap() = Some(StreamState::Receiving {
                            leader_id,
                            term,
                            receiver,
                        });
                        ack(current_term, true, resume, None)
                    }
                    Err(e) => ack(
                        current_term,
                        false,
                        0,
                        Some(format!("refused: snapshot stream begin: {e}")),
                    ),
                }
            }
            snapshot::StreamFrame::Chunk(chunk) => {
                let mut slot = self.stream_receiver.lock().unwrap();
                match &mut *slot {
                    Some(StreamState::Receiving {
                        leader_id: owner,
                        term: owner_term,
                        receiver,
                    }) if *owner == leader_id && *owner_term == term => {
                        // Keep the election deadline pushed out
                        // during a long transfer: the leader is
                        // demonstrably alive and replicating to us.
                        {
                            let mut state = self.state.lock().unwrap();
                            state.election_deadline = Instant::now() + self.election_timeout();
                            state.last_leader_contact = Some(Instant::now());
                        }
                        match receiver.accept_chunk(&chunk) {
                            Ok(chunk_ack) => {
                                ack(current_term, true, chunk_ack.received_bytes, None)
                            }
                            Err(e) => ack(
                                current_term,
                                false,
                                e.expected_offset()
                                    .unwrap_or_else(|| receiver.received_bytes()),
                                Some(e.to_string()),
                            ),
                        }
                    }
                    Some(StreamState::Covered {
                        leader_id: owner,
                        term: owner_term,
                        total_len,
                    }) if *owner == leader_id && *owner_term == term => {
                        ack(current_term, true, *total_len, None)
                    }
                    _ => ack(
                        current_term,
                        false,
                        0,
                        Some(
                            "refused: no streamed snapshot transfer in progress \
                             for this leader/term"
                                .to_string(),
                        ),
                    ),
                }
            }
            snapshot::StreamFrame::End(end) => {
                let taken = {
                    let mut slot = self.stream_receiver.lock().unwrap();
                    let matches = match &*slot {
                        Some(StreamState::Receiving {
                            leader_id: owner,
                            term: owner_term,
                            ..
                        })
                        | Some(StreamState::Covered {
                            leader_id: owner,
                            term: owner_term,
                            ..
                        }) => *owner == leader_id && *owner_term == term,
                        None => false,
                    };
                    if matches {
                        slot.take()
                    } else {
                        None
                    }
                };
                match taken {
                    Some(StreamState::Covered { total_len, .. }) => {
                        ack(current_term, true, total_len, None)
                    }
                    Some(StreamState::Receiving { receiver, .. }) => {
                        let meta = receiver.begin_info().meta.clone();
                        if meta.last_included_index <= self.state.lock().unwrap().commit_index {
                            // Covered meanwhile: never restore an
                            // older-or-equal snapshot over newer
                            // committed state.
                            receiver.abort();
                            return ack(current_term, true, end.total_len, None);
                        }
                        match receiver.finish(end) {
                            Ok(path) => {
                                if self.install_streamed_snapshot(&meta, &path) {
                                    ack(current_term, true, end.total_len, None)
                                } else {
                                    ack(
                                        self.state.lock().unwrap().current_term,
                                        false,
                                        0,
                                        Some(
                                            "refused: streamed snapshot restore failed".to_string(),
                                        ),
                                    )
                                }
                            }
                            Err(e) => ack(
                                current_term,
                                false,
                                e.expected_offset().unwrap_or(0),
                                Some(e.to_string()),
                            ),
                        }
                    }
                    None => ack(
                        current_term,
                        false,
                        0,
                        Some(
                            "refused: no streamed snapshot transfer in progress \
                             for this leader/term"
                                .to_string(),
                        ),
                    ),
                }
            }
        }
    }

    /// Install a verified streamed snapshot file: restore the
    /// state machine from it (streaming where the applier
    /// supports it), then the same log/state updates as legacy
    /// InstallSnapshot. The file is already in place under
    /// `snapshots/` (persist-before-restore, like legacy); a
    /// restore failure removes it again so it cannot poison a
    /// later restart.
    fn install_streamed_snapshot(&self, meta: &SnapshotMeta, path: &Path) -> bool {
        let last_included_index = meta.last_included_index;
        let last_included_term = meta.last_included_term;
        let _apply_guard = self.apply_lock.lock().unwrap();
        // Re-check under the apply lock: commit may have advanced
        // past this snapshot while it streamed/decoded, and
        // restoring it now would roll the state machine back over
        // newer committed entries.
        {
            let state = self.state.lock().unwrap();
            if last_included_index <= state.commit_index {
                if last_included_index > state.snapshot_index {
                    let _ = std::fs::remove_file(path);
                }
                return true;
            }
        }
        let previous_snapshot_index = self.state.lock().unwrap().snapshot_index;
        if let Err(e) = self
            .applier
            .lock()
            .unwrap()
            .restore_from_snapshot_file(path, last_included_index)
        {
            eprintln!(
                "level=error event=raft_snapshot_restore_failed node={} index={last_included_index} error=\"{e}\"",
                self.cfg.id
            );
            if last_included_index > previous_snapshot_index {
                let _ = std::fs::remove_file(path);
            }
            return false;
        }
        let mut state = self.state.lock().unwrap();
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
                return false;
            }
        }
        state.log = suffix;
        state.snapshot_index = last_included_index;
        state.snapshot_term = last_included_term;
        state.snapshot_members = meta.members.clone();
        if state.commit_index < last_included_index {
            state.commit_index = last_included_index;
        }
        if state.last_applied < last_included_index {
            state.last_applied = last_included_index;
        }
        state.election_deadline = Instant::now() + self.election_timeout();
        self.refresh_membership(&mut state);
        // The legacy in-RAM cache must not serve a stale envelope
        // for this index; streamed sends read the file directly.
        *self.snapshot_cache.lock().unwrap() = None;
        self.changed.notify_all();
        true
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
            if self.peer_rpc_refused(leader_id)
                || term < state.current_term
                || (term == state.current_term
                    && !state.is_member(leader_id)
                    && state.leader_id != Some(leader_id))
            {
                return RpcResponse::Snapshot {
                    term: state.current_term,
                    success: false,
                };
            }
            if !self.step_down(&mut state, term) {
                return RpcResponse::Snapshot {
                    term: state.current_term,
                    success: false,
                };
            }
            state.leader_id = Some(leader_id);
            state.election_deadline = Instant::now() + self.election_timeout();
            state.last_leader_contact = Some(Instant::now());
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
        // Re-check after decode under the apply lock: commit may
        // have advanced past this snapshot while it decoded, and
        // restoring it now would roll back newer committed state.
        {
            let state = self.state.lock().unwrap();
            if last_included_index <= state.commit_index {
                return RpcResponse::Snapshot {
                    term: state.current_term,
                    success: true,
                };
            }
        }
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

#[cfg(test)]
mod compat_config_tests {
    //! WP-0 characterization of the config-entry format, pinned
    //! before WP-1 builds on it: CFG1 decoding is exact-length, so
    //! appending a field to a CFG1 entry makes an old node ignore
    //! the membership change entirely (`None`) — which is why new
    //! config data must use a new versioned prefix (CFG2) behind a
    //! capability gate, never appended fields.
    use super::*;

    #[test]
    fn config_entry_exact_format_and_round_trip() {
        let add = ConfigChange {
            add: true,
            node_id: 4,
            addr: Some("127.0.0.1:7704".to_string()),
        };
        let encoded = encode_config(&add);
        // Golden bytes: prefix, add=1, id LE, addr_len LE, addr.
        let mut golden = Vec::new();
        golden.extend_from_slice(b"\x00VAZI-CFG1\x00");
        golden.push(1);
        golden.extend_from_slice(&4u64.to_le_bytes());
        golden.extend_from_slice(&14u32.to_le_bytes());
        golden.extend_from_slice(b"127.0.0.1:7704");
        assert_eq!(encoded, golden);
        assert_eq!(decode_config(&encoded), Some(add));

        let remove = ConfigChange {
            add: false,
            node_id: 2,
            addr: None,
        };
        let encoded = encode_config(&remove);
        let mut golden = Vec::new();
        golden.extend_from_slice(b"\x00VAZI-CFG1\x00");
        golden.push(0);
        golden.extend_from_slice(&2u64.to_le_bytes());
        golden.extend_from_slice(&0u32.to_le_bytes());
        assert_eq!(encoded, golden);
        assert_eq!(decode_config(&encoded), Some(remove));
    }

    #[test]
    fn config_entry_trailing_or_truncated_bytes_decode_to_none() {
        let encoded = encode_config(&ConfigChange {
            add: true,
            node_id: 4,
            addr: Some("127.0.0.1:7704".to_string()),
        });
        // One appended byte (e.g. a hypothetical new field): the
        // whole membership change is ignored, not partially read.
        let mut appended = encoded.clone();
        appended.push(0);
        assert_eq!(decode_config(&appended), None);
        let mut appended_field = encoded.clone();
        appended_field.extend_from_slice(&[0u8; 32]); // e.g. a fingerprint
        assert_eq!(decode_config(&appended_field), None);
        // Truncation at every point is also None, never a panic or
        // a partial change.
        for cut in 0..encoded.len() {
            assert_eq!(decode_config(&encoded[..cut]), None, "cut {cut}");
        }
        // Non-config commands and near-miss prefixes are not config.
        assert_eq!(decode_config(b"INSERT INTO t VALUES (1)"), None);
        assert_eq!(decode_config(b""), None);
        let mut wrong_prefix = encoded.clone();
        wrong_prefix[6] = b'2'; // VAZI-CFG2 is not CFG1
        assert_eq!(decode_config(&wrong_prefix), None);
    }

    #[test]
    fn cfg2_entries_are_reserved_and_not_cfg1() {
        let change = identity::IdentityChange::RevokeNode { node_id: 3 };
        let encoded = identity::encode_identity_change(&change);
        assert!(is_reserved_command(&encoded));
        assert_eq!(decode_config(&encoded), None);
        assert!(is_reserved_command(b"\x00VAZI-CFG1\x00anything"));
        assert!(is_reserved_command(b"\x00VAZI-BATCH1\x00anything"));
        assert!(!is_reserved_command(b"INSERT INTO t VALUES (1)"));
        assert!(!is_reserved_command(b""));
    }

    #[test]
    fn batch_entry_trailing_bytes_rejected() {
        let encoded = encode_batch(&[b"INSERT INTO t VALUES (1)".to_vec()]);
        assert_eq!(
            decode_batch(&encoded).unwrap(),
            vec![b"INSERT INTO t VALUES (1)".to_vec()]
        );
        let mut appended = encoded.clone();
        appended.push(0);
        assert!(decode_batch(&appended).is_err());
        for cut in 0..encoded.len() {
            assert!(decode_batch(&encoded[..cut]).is_err(), "cut {cut}");
        }
    }
}

#[cfg(test)]
mod regression_tests {
    //! Regression tests for the 2026-12-22 full-review fixes:
    //! follower commit bound, persist-failure gating, snapshot
    //! install recheck, local apply-error stall, quorum-read
    //! step-down, membership serialisation + hostname addresses.
    use super::*;
    use crate::transport::Transport;
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    #[derive(Default)]
    struct CountingApplier {
        restores: Arc<AtomicUsize>,
        fail_local: Arc<AtomicBool>,
        applied: Arc<Mutex<Vec<LogIndex>>>,
    }

    impl Applier for CountingApplier {
        fn apply(&mut self, index: LogIndex, _command: &[u8]) -> Result<Vec<u8>, String> {
            if self.fail_local.load(Ordering::SeqCst) {
                return Err(local_apply_error("simulated local IO failure"));
            }
            self.applied.lock().unwrap().push(index);
            Ok(b"ok".to_vec())
        }
        fn read(&mut self, _command: &[u8]) -> Result<Vec<u8>, String> {
            Ok(b"read".to_vec())
        }
        fn restore(&mut self, _payload: &[u8], _index: LogIndex) -> Result<(), String> {
            self.restores.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn restore_from_snapshot_file(
            &mut self,
            _path: &Path,
            _index: LogIndex,
        ) -> Result<(), String> {
            self.restores.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    struct NullTransport;
    impl Transport for NullTransport {
        fn send(&self, _to: NodeId, _request: Envelope) -> Result<Envelope, String> {
            Err("null transport".to_string())
        }
    }

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "vazi-consensus-regression-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn start(tag: &str, transport: Arc<dyn Transport>) -> (Node, PathBuf, CountingApplier) {
        let dir = temp_dir(tag);
        let applier = CountingApplier::default();
        let handles = CountingApplier {
            restores: applier.restores.clone(),
            fail_local: applier.fail_local.clone(),
            applied: applier.applied.clone(),
        };
        let mut cfg = ClusterConfig::new(2, vec![1, 2, 3], dir.clone());
        cfg.election_timeout_min_ms = 60_000;
        cfg.election_timeout_max_ms = 61_000;
        cfg.heartbeat_ms = 60_000;
        let node = Node::start(cfg, transport, Box::new(applier)).unwrap();
        (node, dir, handles)
    }

    fn entry(term: Term, index: LogIndex) -> Entry {
        Entry {
            term,
            index,
            command: format!("cmd{index}").into_bytes(),
        }
    }

    #[test]
    fn follower_heartbeat_never_commits_divergent_suffix() {
        let (node, dir, _h) = start("commit-bound", Arc::new(NullTransport));
        node.inner
            .persist
            .lock()
            .unwrap()
            .append_entries(&[
                entry(1, 1),
                entry(1, 2),
                entry(1, 3),
                entry(2, 4),
                entry(2, 5),
                entry(2, 6),
            ])
            .unwrap();
        {
            let mut state = node.inner.state.lock().unwrap();
            state.current_term = 3;
            state.role = Role::Follower;
            // Divergent suffix: entries 4..=6 are ours alone.
            state.log = vec![
                entry(1, 1),
                entry(1, 2),
                entry(1, 3),
                entry(2, 4),
                entry(2, 5),
                entry(2, 6),
            ];
            state.commit_index = 3;
            state.last_applied = 3;
        }
        // Heartbeat verifies only prev=3; leader_commit=6 must not
        // commit our divergent 4..=6.
        let resp = node.inner.handle_rpc(Rpc::AppendEntries {
            term: 3,
            leader_id: 1,
            prev_log_index: 3,
            prev_log_term: 1,
            leader_commit: 6,
            entries: Vec::new(),
        });
        assert!(matches!(resp, RpcResponse::Append { success: true, .. }));
        assert_eq!(node.inner.state.lock().unwrap().commit_index, 3);
        // With one real new entry at 4, commit may reach 4 only.
        let resp = node.inner.handle_rpc(Rpc::AppendEntries {
            term: 3,
            leader_id: 1,
            prev_log_index: 3,
            prev_log_term: 1,
            leader_commit: 6,
            entries: vec![entry(3, 4)],
        });
        assert!(matches!(resp, RpcResponse::Append { success: true, .. }));
        assert_eq!(node.inner.state.lock().unwrap().commit_index, 4);
        node.shutdown();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn persist_failure_refuses_vote_and_term_bump() {
        let (node, dir, _h) = start("persist-fail", Arc::new(NullTransport));
        {
            let mut state = node.inner.state.lock().unwrap();
            state.current_term = 2;
            state.role = Role::Follower;
        }
        // Make term/vote persistence fail: raft-state.txt is a
        // directory, so the atomic rename over it fails (works
        // even as root, unlike permission bits).
        {
            let state_path = dir.join("raft-state.txt");
            let _ = std::fs::remove_file(&state_path);
            std::fs::create_dir_all(&state_path).unwrap();
            let resp = node.inner.handle_rpc(Rpc::RequestVote {
                term: 5,
                candidate_id: 1,
                last_log_index: 0,
                last_log_term: 0,
            });
            let _ = std::fs::remove_dir_all(&state_path);
            assert!(
                matches!(resp, RpcResponse::Vote { granted: false, .. }),
                "vote must be refused when term/vote cannot persist: {resp:?}"
            );
            assert_eq!(node.inner.state.lock().unwrap().current_term, 2);
        }
        node.shutdown();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn streamed_snapshot_covered_by_commit_is_not_restored() {
        let (node, dir, h) = start("snap-recheck", Arc::new(NullTransport));
        {
            let mut state = node.inner.state.lock().unwrap();
            state.commit_index = 10;
            state.last_applied = 10;
        }
        let meta = SnapshotMeta {
            last_included_index: 5,
            last_included_term: 1,
            members: vec![(1, None), (2, None), (3, None)],
        };
        let path = dir.join("snapshot-5.snap");
        std::fs::write(&path, b"stale").unwrap();
        assert!(node.inner.install_streamed_snapshot(&meta, &path));
        assert_eq!(
            h.restores.load(Ordering::SeqCst),
            0,
            "stale snapshot restored"
        );
        node.shutdown();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn local_apply_error_stalls_instead_of_skipping() {
        let (node, dir, h) = start("apply-stall", Arc::new(NullTransport));
        {
            let mut state = node.inner.state.lock().unwrap();
            state.log = vec![entry(1, 1)];
            state.commit_index = 1;
            state.last_applied = 0;
        }
        h.fail_local.store(true, Ordering::SeqCst);
        assert!(
            !node.inner.apply_committed(),
            "local error must not advance"
        );
        assert_eq!(node.inner.state.lock().unwrap().last_applied, 0);
        h.fail_local.store(false, Ordering::SeqCst);
        assert!(node.inner.apply_committed());
        assert_eq!(node.inner.state.lock().unwrap().last_applied, 1);
        assert_eq!(*h.applied.lock().unwrap(), vec![1]);
        node.shutdown();
        let _ = std::fs::remove_dir_all(dir);
    }

    struct HigherTermTransport;
    impl Transport for HigherTermTransport {
        fn send(&self, to: NodeId, request: Envelope) -> Result<Envelope, String> {
            Envelope::response(
                None,
                to,
                1,
                &request,
                &RpcResponse::Append {
                    term: 99,
                    success: true,
                    conflict_index: 0,
                    conflict_term: 0,
                },
            )
        }
    }

    #[test]
    fn quorum_read_cancelled_by_step_down_during_round() {
        let (node, dir, _h) = start("quorum-stepdown", Arc::new(HigherTermTransport));
        {
            let mut state = node.inner.state.lock().unwrap();
            state.role = Role::Leader;
            state.current_term = 5;
            state.commit_index = 0;
            state.last_applied = 0;
        }
        let result = node.read(b"select", Duration::from_millis(800));
        // The read retries after step-down and then fails as
        // not-leader: either way it must not serve the read.
        assert!(
            matches!(
                result,
                Err(ProposeError::LeadershipLost) | Err(ProposeError::NotLeader { .. })
            ),
            "step-down during quorum round must cancel read: {result:?}"
        );
        node.shutdown();
        let _ = std::fs::remove_dir_all(dir);
    }

    struct SlowForwardTransport {
        intervals: Arc<Mutex<Vec<(Instant, Instant)>>>,
    }
    impl Transport for SlowForwardTransport {
        fn send(&self, _to: NodeId, request: Envelope) -> Result<Envelope, String> {
            // Only membership forwards count (hello refresh also
            // uses this transport).
            if !matches!(request.open_request(None), Ok(Rpc::ClientMembership { .. })) {
                return Err("not membership".to_string());
            }
            let begin = Instant::now();
            std::thread::sleep(Duration::from_millis(250));
            self.intervals.lock().unwrap().push((begin, Instant::now()));
            Err("forward failed".to_string())
        }
    }

    #[test]
    fn membership_changes_serialise_and_hostname_accepted() {
        let intervals = Arc::new(Mutex::new(Vec::new()));
        let transport = Arc::new(SlowForwardTransport {
            intervals: intervals.clone(),
        });
        let (node, dir, _h) = start("membership", transport);
        {
            let mut state = node.inner.state.lock().unwrap();
            state.role = Role::Follower;
            state.leader_id = Some(1);
        }
        let n1 = node.clone();
        let t1 = std::thread::spawn(move || {
            n1.add_member(
                9,
                Some("node9.example:7654".to_string()),
                Duration::from_secs(5),
            )
        });
        std::thread::sleep(Duration::from_millis(50));
        let n2 = node.clone();
        let t2 = std::thread::spawn(move || {
            n2.add_member(
                10,
                Some("node10.example:7654".to_string()),
                Duration::from_secs(5),
            )
        });
        let r1 = t1.join().unwrap();
        let r2 = t2.join().unwrap();
        // Hostname addresses pass validation (failure is the
        // forward, not address parsing).
        for r in [&r1, &r2] {
            assert!(
                !matches!(r, Err(ProposeError::Invalid(m)) if m.contains("host:port")),
                "hostname membership address rejected: {r:?}"
            );
        }
        let intervals = intervals.lock().unwrap();
        assert_eq!(intervals.len(), 2);
        assert!(
            intervals[0].1 <= intervals[1].0,
            "membership changes overlapped: {intervals:?}"
        );
        node.shutdown();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn append_entries_rejects_noncontiguous_without_moving_offsets() {
        let dir = temp_dir("persist-atomic");
        let recovered = Persist::open(&dir, true).unwrap();
        let mut persist = recovered.persist;
        persist.append_entries(&[entry(1, 1)]).unwrap();
        let end_before = persist.end;
        let offsets_before = persist.offsets.clone();
        // Gap at index 3 (expected 2): rejected, nothing moves.
        assert!(persist.append_entries(&[entry(1, 3)]).is_err());
        assert_eq!(persist.end, end_before);
        assert_eq!(persist.offsets, offsets_before);
        // Poisoned persistence fails closed.
        persist.poisoned = Some("simulated".to_string());
        assert!(persist.append_entries(&[entry(1, 2)]).is_err());
        drop(persist);
        let _ = std::fs::remove_dir_all(dir);
    }
}
