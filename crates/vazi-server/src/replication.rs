//! First-class leader–follower (primary–standby) replication
//! (wave 2, workstream E). See docs/DISTRIBUTED_REPLICATION.md for
//! the operator contract and honest limits; the older WAL-shipping
//! tool (`tools/replication/`, docs/REPLICATION.md) is unchanged
//! and remains available.
//!
//! Model: logical transaction replication. Every committed write
//! transaction on the primary (autocommit statement or explicit
//! transaction, on the primary or an extra database) becomes one
//! entry in a per-database, hash-chained replication log
//! (`<data_dir>/replication/log-<db>.bin`, fsynced before the
//! local commit completes). Entries carry the same SQL2-encoded
//! commands (statement + bound parameters + authenticated actor)
//! the consensus mode uses, so apply replays through the real
//! storage/transaction engine with grant enforcement, in one
//! local transaction together with the applied-sequence watermark
//! (`_vazi_replication_applied`). Volatile statements are rejected
//! on the primary exactly as in consensus mode — they would
//! diverge across nodes.
//!
//! * Synchronous standbys (registered with `mode=sync`): the
//!   client write is acknowledged only after every sync standby
//!   registered for that database confirms it applied the entry.
//!   A sync standby that is not connected rejects the write
//!   before it executes (`sync_policy=fail`, the default) or
//!   blocks it (`sync_policy=block`); a connected-but-paused
//!   standby makes the write wait for the ack (fail: error after
//!   `sync_timeout_ms`, the transaction is committed locally and
//!   will reach the standby — never an early ack; block: wait
//!   indefinitely). This mirrors PostgreSQL synchronous
//!   replication semantics.
//! * Asynchronous standbys stream in the background; lag
//!   (entries + estimated ms + last-ack age) is exposed in the
//!   admin status and audited. Standbys are read-only for client
//!   writes and serve reads (read replicas).
//! * Standby registry: an admin registers each standby with an
//!   identity (id + secret credential, stored only as SHA-256, and
//!   optionally a pinned mTLS client-certificate fingerprint) and
//!   the databases it may replicate. Unregistered identities,
//!   wrong credentials/fingerprints and requests for databases
//!   outside the registration are rejected and receive no data.
//! * Transport: dedicated TCP listener. When server TLS is
//!   configured the replication port is TLS (mTLS when a client CA
//!   is configured) and plaintext is rejected at handshake;
//!   `replication_tls_require` refuses to start without TLS.
//! * Initial sync: a standby with no base receives a consistent
//!   logical snapshot (dump under the per-database write lock, at
//!   a known log sequence) and then streams entries after it.
//!   Catch-up after disconnect/promotion verifies the hash chain
//!   at the standby's applied sequence; divergence is rejected,
//!   never silently merged (manual resync is available).
//! * Promotion is manual: epoch increments, the standby becomes
//!   primary, and a fence message is sent to the old primary
//!   (best effort — if it is unreachable it does not know, the
//!   documented split-brain limit of manual promotion). A fenced
//!   primary rejects writes; it can rejoin as a standby of the new
//!   primary and catch up.
//! * LSN / timeline / pruning (Phase 3 WP-5): the per-database
//!   `seq` is the LSN; admin status exposes it additively as
//!   `*_lsn` next to the existing `*_seq` fields. The log is
//!   pruned only up to the lowest LSN confirmed applied by every
//!   registered standby for that database, minus a safety margin
//!   (`VAZI_REPLICATION_LOG_PRUNE_MARGIN_ENTRIES`, default 0),
//!   and always keeps at least
//!   `VAZI_REPLICATION_LOG_RETENTION_ENTRIES` recent entries
//!   (default 1024). Pruning advances the persisted base
//!   (`base_seq`/`base_hash`) before rewriting the log file, so
//!   the hash chain, watermark and LSN numbering are preserved
//!   and the on-disk formats do not change; a standby that
//!   returns behind the pruned base is forced into an explicit
//!   snapshot resync, never silently merged. Unregistering a
//!   dead standby is what lets pruning move past its last ack.
//! * The initial snapshot is captured (dump + LSN + hash) under
//!   the per-database write lock, but the chunks are sent after
//!   the lock is released, so client writes continue during
//!   transmission and stream to the standby after the snapshot
//!   LSN. Only the in-memory dump capture still blocks writes.
//! * Each promotion opens a timeline (the new epoch) recording
//!   the parent epoch and the fork LSN/hash per database in
//!   `state.txt` (extra keys older binaries ignore) and in admin
//!   status. Before promoting, the standby probes the old
//!   primary (authenticated `STATUS_PROBE`, a new wire tag old
//!   primaries reject, in which case the last known LSN is used
//!   and the fallback is reported): promotion is refused when
//!   the standby is behind the old primary's committed LSN,
//!   when its applied hash diverges from the old primary's
//!   history, or while apply is paused. `promote_with_force`
//!   overrides the lag/paused refusal for disaster recovery
//!   (accepting the data-loss risk explicitly); divergence is
//!   never overridden. If the old primary is unreachable the
//!   promotion proceeds only when no known lag exists, and the
//!   response/audit state plainly that it may still accept
//!   writes until fenced or demoted — automatic failover with
//!   split-brain safety is consensus mode, not this one.
//! * Every register/connect/reject/sync-ack/lag/promote/fence/
//!   rejoin event is written to the persisted audit log
//!   (category `replication`, queryable via
//!   `GET /v1/admin/audit?category=replication`) with peer,
//!   database, sequence and epoch — never with secrets.
//!
//! Proof level: loopback multi-server tests with real TCP/TLS in
//! `crates/vazi-server/tests/replication.rs`. Not multi-host
//! tested; see the doc for the full limit list.

use crate::consensus::{classify, split_statements, Class, RouterState};
use crate::json::Json;
use crate::tls::ConnStream;
use crate::{log, ServerConfig, Shared};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};
use vazi_consensus::sql::{decode_command, encode_command, validate_write};
use vazi_core::{ErrorCode, Result, VaziError};
use vazi_protocol::crypto;
use vazi_sql::{QueryResult, Session};
use vazi_types::Value;

pub const WATERMARK_TABLE: &str = "_vazi_replication_applied";
/// Frame ceiling: a single entry may carry a 128 MiB media value
/// (plus encoding overhead), like the consensus wire cap.
const MAX_FRAME_BYTES: usize = 384 * 1024 * 1024;
const MAX_ENTRY_BYTES: usize = 300 * 1024 * 1024;
const SNAPSHOT_CHUNK_BYTES: usize = 4 * 1024 * 1024;
/// Pre-auth bounds on the primary listener: concurrent inbound
/// connections, the first frame (HELLO/FENCE/STATUS_PROBE are all
/// small — a peer must not make us allocate a media-sized frame
/// before proving identity), and the TLS handshake + first-frame
/// deadline.
const MAX_REPLICATION_CONNECTIONS: usize = 64;
const MAX_FIRST_FRAME_BYTES: usize = 256 * 1024;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
/// ACK frames from an authenticated standby are tiny; anything
/// larger is a protocol error, not a buffer to grow.
const MAX_ACK_FRAME_BYTES: usize = 64 * 1024;
/// Follower-side bounds against a broken/hostile primary: snapshot
/// total, commands per entry, and socket deadlines (the primary
/// heartbeats every 250 ms, so 30 s of silence is a dead peer).
const MAX_SNAPSHOT_BYTES: u64 = 8 * 1024 * 1024 * 1024;
const MAX_ENTRY_COMMANDS: usize = 1_000_000;
const FOLLOWER_IO_TIMEOUT: Duration = Duration::from_secs(30);

// Wire message types (see docs/DISTRIBUTED_REPLICATION.md).
mod msg {
    pub const HELLO: u8 = 1;
    pub const ACK: u8 = 2;
    pub const FENCE: u8 = 3;
    pub const HELLO_OK: u8 = 16;
    pub const ENTRY: u8 = 17;
    pub const SNAPSHOT_BEGIN: u8 = 18;
    pub const SNAPSHOT_CHUNK: u8 = 19;
    pub const SNAPSHOT_END: u8 = 20;
    pub const HEARTBEAT: u8 = 21;
    pub const ERROR: u8 = 22;
    pub const FENCE_OK: u8 = 23;
    /// WP-5 pre-promotion probe (new tag; older primaries reply
    /// ERROR "expected HELLO or FENCE", which the prober treats
    /// as reachable-but-old and falls back to its last known LSN).
    pub const STATUS_PROBE: u8 = 24;
    pub const STATUS_OK: u8 = 25;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Standalone,
    Primary,
    Standby,
    /// Former primary fenced by a promotion at a higher epoch:
    /// reads allowed, writes rejected until it rejoins as standby.
    Fenced,
}

impl Role {
    pub fn as_str(&self) -> &'static str {
        match self {
            Role::Standalone => "standalone",
            Role::Primary => "primary",
            Role::Standby => "standby",
            Role::Fenced => "fenced",
        }
    }
    fn parse(text: &str) -> Option<Role> {
        match text {
            "standalone" => Some(Role::Standalone),
            "primary" => Some(Role::Primary),
            "standby" => Some(Role::Standby),
            "fenced" => Some(Role::Fenced),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StandbyMode {
    Sync,
    Async,
}

impl StandbyMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            StandbyMode::Sync => "sync",
            StandbyMode::Async => "async",
        }
    }
    pub fn parse(text: &str) -> Option<StandbyMode> {
        match text.to_ascii_lowercase().as_str() {
            "sync" | "synchronous" => Some(StandbyMode::Sync),
            "async" | "asynchronous" => Some(StandbyMode::Async),
            _ => None,
        }
    }
}

/// One registered standby identity (persisted in
/// `<data_dir>/replication/standbys.txt`; the secret itself is
/// never stored, only its SHA-256).
#[derive(Debug, Clone)]
pub struct StandbyRecord {
    pub id: String,
    pub mode: StandbyMode,
    pub databases: Vec<String>,
    pub secret_sha256: Option<String>,
    pub cert_fingerprint: Option<String>,
}

/// Buffered explicit-transaction writes (router state).
pub(crate) struct ReplTxnBuffer {
    pub commands: Vec<Vec<u8>>,
    pub savepoints: Vec<(String, usize)>,
    pub failed: bool,
    pub implicit: bool,
}

#[derive(Debug, Clone)]
struct Entry {
    epoch: u64,
    seq: u64,
    ts_micros: i64,
    hash: [u8; 32],
    commands: Vec<Vec<u8>>,
}

struct DbLog {
    base_seq: u64,
    base_hash: [u8; 32],
    has_base: bool,
    entries: Vec<Entry>,
    /// Highest sequence known committed locally (entries above
    /// this are reserved in the log file but not yet committed;
    /// never streamed).
    committed_seq: u64,
    /// Watermark applied sequence for this database on this node.
    applied_seq: u64,
    applied_hash: [u8; 32],
}

impl DbLog {
    fn new() -> Self {
        DbLog {
            base_seq: 0,
            base_hash: [0u8; 32],
            has_base: false,
            entries: Vec::new(),
            committed_seq: 0,
            applied_seq: 0,
            applied_hash: [0u8; 32],
        }
    }
    fn current_seq(&self) -> u64 {
        self.entries.last().map(|e| e.seq).unwrap_or(self.base_seq)
    }
    fn hash_at(&self, seq: u64) -> Option<[u8; 32]> {
        if seq == self.base_seq {
            return Some(self.base_hash);
        }
        if seq == 0 {
            return Some([0u8; 32]);
        }
        self.entries.iter().find(|e| e.seq == seq).map(|e| e.hash)
    }
    fn entry_ts(&self, seq: u64) -> Option<i64> {
        self.entries
            .iter()
            .find(|e| e.seq == seq)
            .map(|e| e.ts_micros)
    }
}

#[derive(Default)]
struct ConnState {
    connected: bool,
    peer: String,
    cert_fingerprint: Option<String>,
    connected_at_micros: i64,
    acked: HashMap<String, u64>,
    last_ack_at: Option<Instant>,
    last_lag_audit: Option<Instant>,
}

/// One timeline fork point: where this node's history branched
/// at promotion, per database (LSN + hash-chain head there).
#[derive(Debug, Clone)]
struct TimelineFork {
    database: String,
    fork_lsn: u64,
    fork_hash: String,
}

struct NodeState {
    role: Role,
    epoch: u64,
    follow_addr: Option<String>,
    follow_databases: Vec<String>,
    paused: bool,
    resync_pending: bool,
    listen_addr: Option<SocketAddr>,
    follower_connected: bool,
    primary_id: Option<String>,
    primary_seq_known: HashMap<String, u64>,
    last_apply_at: Option<Instant>,
    last_error: Option<String>,
    /// Timeline (epoch) this node is on, the epoch it forked
    /// from, and the per-database fork points recorded at
    /// promotion. Epoch 0 forks = learned from a fence/HELLO,
    /// fork point unknown (hash-chain check on rejoin decides).
    timeline_epoch: u64,
    timeline_parent_epoch: u64,
    timeline_forks: Vec<TimelineFork>,
}

pub struct ReplicationRuntime {
    node_id: String,
    host: String,
    configured_port: Option<u16>,
    sync_timeout: Duration,
    sync_block: bool,
    /// WP-5 log pruning bounds (env-configured; see module doc).
    log_retention_entries: u64,
    log_prune_margin_entries: u64,
    tls_require: bool,
    /// Operator opted into insecure remote plaintext (see
    /// ServerConfig::allow_insecure_plaintext_remote).
    allow_insecure_plaintext_remote: bool,
    data_dir: PathBuf,
    repl_dir: PathBuf,
    /// This node's own standby credential (when following).
    own_secret: Option<String>,
    tls_client: Option<Arc<rustls::ClientConfig>>,
    tls_server_name: String,
    enabled: bool,
    state: Mutex<NodeState>,
    registry: Mutex<HashMap<String, StandbyRecord>>,
    logs: Mutex<HashMap<String, DbLog>>,
    conns: Mutex<HashMap<String, ConnState>>,
    write_locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    watermark_ready: Mutex<std::collections::HashSet<String>>,
    notify: (Mutex<u64>, Condvar),
    shutdown: AtomicBool,
    listener_shutdown: Mutex<Option<Arc<AtomicBool>>>,
    /// Failed standby-auth attempts per (peer IP, standby id),
    /// fixed 60s window: online secret guessing and audit-log
    /// flooding from the replication port are bounded.
    auth_failures: Mutex<HashMap<String, (u64, u32)>>,
    follower_socket: Mutex<Option<TcpStream>>,
    joins: Mutex<Vec<std::thread::JoinHandle<()>>>,
    shared: Mutex<Option<Weak<Shared>>>,
}

fn now_micros() -> i64 {
    vazi_core::audit::now_micros()
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.')
}

fn hash_entry(prev: &[u8; 32], epoch: u64, seq: u64, commands: &[Vec<u8>]) -> [u8; 32] {
    let mut data = Vec::new();
    data.extend_from_slice(prev);
    data.extend_from_slice(&epoch.to_be_bytes());
    data.extend_from_slice(&seq.to_be_bytes());
    for command in commands {
        data.extend_from_slice(&(command.len() as u64).to_be_bytes());
        data.extend_from_slice(command);
    }
    crypto::sha256(&data)
}

fn parse_hash_hex(text: &str) -> [u8; 32] {
    let mut out = [0u8; 32];
    let bytes = text.as_bytes();
    for (i, slot) in out.iter_mut().enumerate() {
        let hi = bytes.get(i * 2).and_then(|b| (*b as char).to_digit(16));
        let lo = bytes.get(i * 2 + 1).and_then(|b| (*b as char).to_digit(16));
        if let (Some(hi), Some(lo)) = (hi, lo) {
            *slot = ((hi << 4) | lo) as u8;
        }
    }
    out
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for i in 0..a.len() {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

// ---------------------------------------------------------------------------
// Wire framing: u32 BE length + payload (type byte + fields).
// Fields: text/binary = u32 BE length + bytes; integers BE.
// ---------------------------------------------------------------------------

struct Writer {
    buf: Vec<u8>,
}
impl Writer {
    fn new(msg_type: u8) -> Self {
        Writer {
            buf: vec![msg_type],
        }
    }
    fn u8(&mut self, v: u8) -> &mut Self {
        self.buf.push(v);
        self
    }
    fn u32(&mut self, v: u32) -> &mut Self {
        self.buf.extend_from_slice(&v.to_be_bytes());
        self
    }
    fn u64(&mut self, v: u64) -> &mut Self {
        self.buf.extend_from_slice(&v.to_be_bytes());
        self
    }
    fn i64(&mut self, v: i64) -> &mut Self {
        self.buf.extend_from_slice(&v.to_be_bytes());
        self
    }
    fn text(&mut self, v: &str) -> &mut Self {
        self.u32(v.len() as u32);
        self.buf.extend_from_slice(v.as_bytes());
        self
    }
    fn bytes(&mut self, v: &[u8]) -> &mut Self {
        self.u32(v.len() as u32);
        self.buf.extend_from_slice(v);
        self
    }
}

struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}
impl<'a> Reader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Reader { data, pos: 0 }
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.pos + n > self.data.len() {
            return Err(VaziError::new(
                ErrorCode::ProtocolError,
                "truncated replication frame",
            ));
        }
        let out = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(out)
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn bytes(&mut self) -> Result<&'a [u8]> {
        let len = self.u32()? as usize;
        if len > MAX_FRAME_BYTES {
            return Err(VaziError::new(
                ErrorCode::ProtocolError,
                "replication frame field too large",
            ));
        }
        self.take(len)
    }
    fn text(&mut self) -> Result<String> {
        let bytes = self.bytes()?;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| VaziError::new(ErrorCode::ProtocolError, "replication field is not UTF-8"))
    }
}

fn write_frame(stream: &mut impl Write, payload: &[u8]) -> std::io::Result<()> {
    stream.write_all(&(payload.len() as u32).to_be_bytes())?;
    stream.write_all(payload)?;
    stream.flush()
}

/// Blocking frame read. Ok(None) = clean EOF before a frame.
fn read_frame(stream: &mut impl Read) -> std::io::Result<Option<Vec<u8>>> {
    read_frame_capped(stream, MAX_FRAME_BYTES)
}

/// `read_frame` with a caller-chosen allocation cap, checked from
/// the length prefix *before* allocating the payload.
fn read_frame_capped(stream: &mut impl Read, cap: usize) -> std::io::Result<Option<Vec<u8>>> {
    let mut header = [0u8; 4];
    match stream.read_exact(&mut header) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let len = u32::from_be_bytes(header) as usize;
    if len == 0 || len > cap {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid replication frame length {len}"),
        ));
    }
    // Grow with bytes actually received: the announced length is
    // unauthenticated on the primary listener (and only
    // semi-trusted on the follower side), so it must not force a
    // full-size allocation up front.
    let mut payload = Vec::with_capacity(len.min(64 * 1024));
    let mut chunk = [0u8; 64 * 1024];
    while payload.len() < len {
        let want = (len - payload.len()).min(chunk.len());
        match stream.read(&mut chunk[..want]) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "replication frame truncated",
                ))
            }
            Ok(n) => payload.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(Some(payload))
}

/// Non-blocking-ish frame reader for the primary connection loop:
/// the socket has a short read timeout; partial frames are kept.
struct FramePoller {
    buf: Vec<u8>,
}
impl FramePoller {
    fn new() -> Self {
        FramePoller { buf: Vec::new() }
    }
    /// Ok(Some(frame)) / Ok(None) nothing complete yet / Err closed.
    fn poll(&mut self, stream: &mut impl Read) -> std::io::Result<Option<Vec<u8>>> {
        if let Some(frame) = self.take_frame()? {
            return Ok(Some(frame));
        }
        let mut chunk = [0u8; 16384];
        match stream.read(&mut chunk) {
            Ok(0) => Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "replication connection closed",
            )),
            Ok(n) => {
                self.buf.extend_from_slice(&chunk[..n]);
                self.take_frame()
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }
    fn take_frame(&mut self) -> std::io::Result<Option<Vec<u8>>> {
        if self.buf.len() < 4 {
            return Ok(None);
        }
        let len = u32::from_be_bytes(self.buf[..4].try_into().unwrap()) as usize;
        // Only ACK frames arrive here; cap well below the media
        // frame ceiling so a standby cannot grow this buffer.
        if len == 0 || len > MAX_ACK_FRAME_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("invalid replication frame length {len}"),
            ));
        }
        if self.buf.len() < 4 + len {
            return Ok(None);
        }
        let frame = self.buf[4..4 + len].to_vec();
        self.buf.drain(..4 + len);
        Ok(Some(frame))
    }
}

// ---------------------------------------------------------------------------
// Construction / persistence
// ---------------------------------------------------------------------------

impl ReplicationRuntime {
    pub fn new(config: &ServerConfig) -> Result<Arc<Self>> {
        let repl_dir = config.data_dir.join("replication");
        let state_path = repl_dir.join("state.txt");
        let persisted = read_kv_file(&state_path);
        let configured_follow = config.replication_primary.clone();
        let enabled = config.replication_port.is_some()
            || configured_follow.is_some()
            || persisted
                .get("role")
                .and_then(|r| Role::parse(r))
                .map(|r| r != Role::Standalone)
                .unwrap_or(false);
        let node_id = config
            .replication_id
            .clone()
            .or_else(|| persisted.get("node_id").cloned())
            .unwrap_or_else(|| "vazi-node".to_string());
        if enabled && !valid_id(&node_id) {
            return Err(VaziError::invalid(format!(
                "replication_id {node_id:?} is invalid (letters/digits/_/-/. , max 64)"
            )));
        }
        let own_secret = load_own_secret(config)?;
        let tls_client = build_tls_client(config)?;
        let (role, epoch, follow_addr, follow_databases, paused, resync_pending) =
            if let Some(role) = persisted.get("role").and_then(|r| Role::parse(r)) {
                // Persisted role wins over config: a promoted
                // standby must not revert to following the old
                // primary on restart, and a fenced primary must
                // stay fenced. Admin promote/rejoin changes it.
                (
                    role,
                    persisted
                        .get("epoch")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(1),
                    persisted
                        .get("follow_addr")
                        .cloned()
                        .filter(|v| !v.is_empty()),
                    persisted
                        .get("follow_databases")
                        .map(|v| split_csv(v))
                        .unwrap_or_default(),
                    persisted
                        .get("paused")
                        .map(|v| v == "true")
                        .unwrap_or(false),
                    persisted
                        .get("resync")
                        .map(|v| v == "true")
                        .unwrap_or(false),
                )
            } else if let Some(primary) = configured_follow {
                (
                    Role::Standby,
                    1,
                    Some(primary),
                    config.replication_databases.clone(),
                    false,
                    false,
                )
            } else if config.replication_port.is_some() {
                (Role::Primary, 1, None, Vec::new(), false, false)
            } else {
                (Role::Standalone, 1, None, Vec::new(), false, false)
            };
        // WP-5 pruning bounds: ServerConfig values (WP-9), with
        // the original env vars still overriding; invalid env
        // values fall back to the configured value rather than
        // refusing to start.
        let env_u64 = |name: &str, default: u64| -> u64 {
            std::env::var(name)
                .ok()
                .and_then(|v| v.trim().parse::<u64>().ok())
                .unwrap_or(default)
        };
        let timeline_epoch = persisted
            .get("timeline_epoch")
            .and_then(|v| v.parse().ok())
            .unwrap_or(epoch.max(1));
        let timeline_parent_epoch = persisted
            .get("timeline_parent_epoch")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let timeline_forks = persisted
            .get("timeline_forks")
            .map(|v| parse_timeline_forks(v))
            .unwrap_or_default();
        let runtime = Arc::new(ReplicationRuntime {
            node_id,
            host: config.host.clone(),
            configured_port: config.replication_port,
            sync_timeout: Duration::from_millis(config.replication_sync_timeout_ms.max(1)),
            sync_block: config.replication_sync_policy == "block",
            log_retention_entries: env_u64(
                "VAZI_REPLICATION_LOG_RETENTION_ENTRIES",
                config.replication_log_retention_entries,
            ),
            log_prune_margin_entries: env_u64(
                "VAZI_REPLICATION_LOG_PRUNE_MARGIN_ENTRIES",
                config.replication_log_prune_margin_entries,
            ),
            tls_require: config.replication_tls_require,
            allow_insecure_plaintext_remote: config.allow_insecure_plaintext_remote,
            data_dir: config.data_dir.clone(),
            repl_dir,
            own_secret,
            tls_client,
            tls_server_name: config
                .replication_tls_server_name
                .clone()
                .unwrap_or_else(|| "localhost".to_string()),
            enabled,
            state: Mutex::new(NodeState {
                role,
                epoch: epoch.max(1),
                follow_addr,
                follow_databases,
                paused,
                resync_pending,
                listen_addr: None,
                follower_connected: false,
                primary_id: None,
                primary_seq_known: HashMap::new(),
                last_apply_at: None,
                last_error: None,
                timeline_epoch,
                timeline_parent_epoch,
                timeline_forks,
            }),
            registry: Mutex::new(HashMap::new()),
            logs: Mutex::new(HashMap::new()),
            conns: Mutex::new(HashMap::new()),
            write_locks: Mutex::new(HashMap::new()),
            watermark_ready: Mutex::new(std::collections::HashSet::new()),
            notify: (Mutex::new(0), Condvar::new()),
            shutdown: AtomicBool::new(false),
            listener_shutdown: Mutex::new(None),
            auth_failures: Mutex::new(HashMap::new()),
            follower_socket: Mutex::new(None),
            joins: Mutex::new(Vec::new()),
            shared: Mutex::new(None),
        });
        if enabled {
            std::fs::create_dir_all(&runtime.repl_dir)?;
            runtime.load_registry()?;
            runtime.load_logs()?;
            runtime.persist_state();
        }
        Ok(runtime)
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }
    pub fn role(&self) -> Role {
        self.state.lock().unwrap().role
    }
    pub fn epoch(&self) -> u64 {
        self.state.lock().unwrap().epoch
    }
    pub fn node_id(&self) -> &str {
        &self.node_id
    }
    pub fn listen_addr(&self) -> Option<SocketAddr> {
        self.state.lock().unwrap().listen_addr
    }

    fn shared(&self) -> Option<Arc<Shared>> {
        self.shared
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|weak| weak.upgrade())
    }

    fn audit(&self, actor: &str, action: &str, outcome: &str, detail: &str) {
        // Persisted audit log (category `replication`); detail
        // must never contain secrets — callers pass ids, peer
        // addresses, databases, sequences and epochs only.
        let _ = vazi_core::audit::append(
            &self.data_dir,
            "replication",
            actor,
            action,
            outcome,
            detail,
        );
    }

    fn notify_all(&self) {
        let (lock, condvar) = &self.notify;
        *lock.lock().unwrap() += 1;
        condvar.notify_all();
    }

    fn wait_notify(&self, timeout: Duration) {
        let (lock, condvar) = &self.notify;
        let guard = lock.lock().unwrap();
        let _ = condvar.wait_timeout(guard, timeout).unwrap();
    }

    fn persist_state(&self) {
        if !self.enabled {
            return;
        }
        let state = self.state.lock().unwrap();
        // Timeline keys are additive: older binaries read state.txt
        // as a kv map and ignore unknown keys (downgrade-safe).
        let forks = state
            .timeline_forks
            .iter()
            .map(|f| format!("{}:{}:{}", f.database, f.fork_lsn, f.fork_hash))
            .collect::<Vec<_>>()
            .join(",");
        let text = format!(
            "node_id={}\nrole={}\nepoch={}\nfollow_addr={}\nfollow_databases={}\npaused={}\nresync={}\ntimeline_epoch={}\ntimeline_parent_epoch={}\ntimeline_forks={}\n",
            self.node_id,
            state.role.as_str(),
            state.epoch,
            state.follow_addr.as_deref().unwrap_or(""),
            state.follow_databases.join(","),
            state.paused,
            state.resync_pending,
            state.timeline_epoch,
            state.timeline_parent_epoch,
            forks,
        );
        drop(state);
        let _ = write_file_atomic(&self.repl_dir.join("state.txt"), text.as_bytes());
    }

    fn load_registry(&self) -> Result<()> {
        let path = self.repl_dir.join("standbys.txt");
        let mut registry = HashMap::new();
        if let Ok(text) = std::fs::read_to_string(&path) {
            for line in text.lines() {
                let parts: Vec<&str> = line.split('\t').collect();
                if parts.len() != 5 {
                    continue;
                }
                let Some(mode) = StandbyMode::parse(parts[1]) else {
                    continue;
                };
                registry.insert(
                    parts[0].to_string(),
                    StandbyRecord {
                        id: parts[0].to_string(),
                        mode,
                        databases: split_csv(parts[2]),
                        secret_sha256: none_if_dash(parts[3]),
                        cert_fingerprint: none_if_dash(parts[4]),
                    },
                );
            }
        }
        *self.registry.lock().unwrap() = registry;
        Ok(())
    }

    fn persist_registry(&self) -> Result<()> {
        let registry = self.registry.lock().unwrap();
        let mut records: Vec<&StandbyRecord> = registry.values().collect();
        records.sort_by(|a, b| a.id.cmp(&b.id));
        let mut text = String::new();
        for record in records {
            text.push_str(&format!(
                "{}\t{}\t{}\t{}\t{}\n",
                record.id,
                record.mode.as_str(),
                record.databases.join(","),
                record.secret_sha256.as_deref().unwrap_or("-"),
                record.cert_fingerprint.as_deref().unwrap_or("-"),
            ));
        }
        drop(registry);
        write_file_atomic(&self.repl_dir.join("standbys.txt"), text.as_bytes())
    }

    fn log_path(&self, database: &str) -> PathBuf {
        self.repl_dir.join(format!("log-{database}.bin"))
    }
    fn base_path(&self, database: &str) -> PathBuf {
        self.repl_dir.join(format!("base-{database}.txt"))
    }

    fn load_logs(&self) -> Result<()> {
        let mut logs = HashMap::new();
        if let Ok(entries) = std::fs::read_dir(&self.repl_dir) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                let Some(database) = name
                    .strip_prefix("log-")
                    .and_then(|n| n.strip_suffix(".bin"))
                else {
                    continue;
                };
                let database = database.to_string();
                let mut log = DbLog::new();
                let base = read_kv_file(&self.base_path(&database));
                log.base_seq = base
                    .get("base_seq")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
                log.base_hash = base
                    .get("base_hash")
                    .map(|v| parse_hash_hex(v))
                    .unwrap_or([0u8; 32]);
                log.has_base = base.get("has_base").map(|v| v == "true").unwrap_or(false);
                log.committed_seq = log.base_seq;
                log.applied_seq = log.base_seq;
                log.applied_hash = log.base_hash;
                let path = entry.path();
                let data = std::fs::read(&path)?;
                let mut pos = 0usize;
                // WP-5 pruning persists the advanced base before
                // rewriting the log file, so a crash in between
                // leaves entries at/below base_seq in the file.
                // Those are verified (continuity, internal hash
                // chain, and the entry at base_seq must hash to
                // base_hash) and skipped, not treated as corrupt.
                let mut prev_hash: Option<[u8; 32]> = None;
                let mut prev_seq: Option<u64> = None;
                while pos + 4 <= data.len() {
                    let len = u32::from_be_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
                    if len == 0 || len > MAX_FRAME_BYTES {
                        return Err(VaziError::new(
                            ErrorCode::WalCorrupt,
                            format!(
                                "replication log {} is corrupt at offset {pos} (bad frame length); refusing to start rather than guess",
                                path.display()
                            ),
                        ));
                    }
                    if pos + 4 + len > data.len() {
                        // Torn tail from a crash during append: the
                        // entry never committed; truncate it.
                        log::warn_torn(&path, pos);
                        let file = std::fs::OpenOptions::new().write(true).open(&path)?;
                        file.set_len(pos as u64)?;
                        file.sync_all()?;
                        break;
                    }
                    let payload = &data[pos + 4..pos + 4 + len];
                    let entry = decode_log_entry(payload)?;
                    if let Some(previous) = prev_seq {
                        if entry.seq != previous + 1 {
                            return Err(VaziError::new(
                                ErrorCode::WalCorrupt,
                                format!(
                                    "replication log {} has sequence {} where {} was expected; refusing to start",
                                    path.display(),
                                    entry.seq,
                                    previous + 1
                                ),
                            ));
                        }
                    } else if entry.seq > log.base_seq + 1 {
                        return Err(VaziError::new(
                            ErrorCode::WalCorrupt,
                            format!(
                                "replication log {} starts at sequence {} above base {}; entries are missing; refusing to start",
                                path.display(),
                                entry.seq,
                                log.base_seq
                            ),
                        ));
                    }
                    let chain_prev = match prev_hash {
                        Some(hash) => Some(hash),
                        None if entry.seq == log.base_seq + 1 => Some(log.base_hash),
                        None => None,
                    };
                    if let Some(prev) = chain_prev {
                        let computed = hash_entry(&prev, entry.epoch, entry.seq, &entry.commands);
                        if computed != entry.hash {
                            return Err(VaziError::new(
                                ErrorCode::WalCorrupt,
                                format!(
                                    "replication log {} entry {} fails its hash chain; refusing to start",
                                    path.display(),
                                    entry.seq
                                ),
                            ));
                        }
                    }
                    if entry.seq == log.base_seq && entry.hash != log.base_hash {
                        return Err(VaziError::new(
                            ErrorCode::WalCorrupt,
                            format!(
                                "replication log {} entry {} does not match the persisted base hash; refusing to start",
                                path.display(),
                                entry.seq
                            ),
                        ));
                    }
                    prev_hash = Some(entry.hash);
                    prev_seq = Some(entry.seq);
                    if entry.seq > log.base_seq {
                        log.entries.push(entry);
                    }
                    pos += 4 + len;
                }
                logs.insert(database, log);
            }
        }
        *self.logs.lock().unwrap() = logs;
        Ok(())
    }

    fn persist_base(&self, database: &str, log: &DbLog) {
        let text = format!(
            "base_seq={}\nbase_hash={}\nhas_base={}\n",
            log.base_seq,
            crypto::hex(&log.base_hash),
            log.has_base
        );
        let _ = write_file_atomic(&self.base_path(database), text.as_bytes());
    }

    fn db_log(&self, database: &str) -> std::sync::MutexGuard<'_, HashMap<String, DbLog>> {
        let mut logs = self.logs.lock().unwrap();
        logs.entry(database.to_string()).or_insert_with(DbLog::new);
        logs
    }

    fn write_lock(&self, database: &str) -> Arc<Mutex<()>> {
        self.write_locks
            .lock()
            .unwrap()
            .entry(database.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    /// Append one entry to the per-database log file (fsync) and
    /// memory. Returns (seq, hash). The entry is *reserved*:
    /// `committed_seq` only advances via `mark_committed` after
    /// the local transaction commits, and only committed entries
    /// stream to standbys.
    fn append_log_entry(
        &self,
        database: &str,
        epoch: u64,
        commands: Vec<Vec<u8>>,
    ) -> Result<(u64, [u8; 32])> {
        let mut logs = self.db_log(database);
        let log = logs.get_mut(database).unwrap();
        let seq = log.current_seq() + 1;
        let prev_hash = log.hash_at(log.current_seq()).unwrap_or([0u8; 32]);
        let hash = hash_entry(&prev_hash, epoch, seq, &commands);
        let entry = Entry {
            epoch,
            seq,
            ts_micros: now_micros(),
            hash,
            commands,
        };
        let payload = encode_log_entry(&entry);
        let path = self.log_path(database);
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        file.write_all(&(payload.len() as u32).to_be_bytes())?;
        file.write_all(&payload)?;
        file.sync_all()?;
        log.entries.push(entry);
        Ok((seq, hash))
    }

    /// Remove a reserved tail entry whose local commit failed.
    fn truncate_log_tail(&self, database: &str, seq: u64) {
        let mut logs = self.db_log(database);
        let log = logs.get_mut(database).unwrap();
        if log.entries.last().map(|e| e.seq) == Some(seq) {
            log.entries.pop();
            // Rewrite the file without the tail (entries are the
            // source of truth; this is the rare commit-failure
            // path, not the hot path).
            let path = self.log_path(database);
            let mut data = Vec::new();
            for entry in &log.entries {
                let payload = encode_log_entry(entry);
                data.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                data.extend_from_slice(&payload);
            }
            let _ = write_file_atomic(&path, &data);
        }
    }

    fn mark_committed(&self, database: &str, seq: u64, hash: [u8; 32]) {
        {
            let mut logs = self.db_log(database);
            let log = logs.get_mut(database).unwrap();
            if seq > log.committed_seq {
                log.committed_seq = seq;
            }
            log.applied_seq = seq;
            log.applied_hash = hash;
        }
        self.notify_all();
        // WP-5: a newly committed LSN may let the safe prune
        // horizon advance (batched inside prune_log).
        self.prune_log(database);
    }

    fn committed_seq(&self, database: &str) -> u64 {
        self.logs
            .lock()
            .unwrap()
            .get(database)
            .map(|l| l.committed_seq)
            .unwrap_or(0)
    }

    /// Highest LSN that may be pruned for `database` right now:
    /// never above the committed LSN, never above the lowest LSN
    /// confirmed applied by every standby registered for the
    /// database (a registered standby that has not acked in this
    /// process lifetime counts as 0 — safe, and reconnecting
    /// re-establishes its ack), minus the safety margin, and
    /// always retaining at least `log_retention_entries` recent
    /// entries. With no registered standby the retention bound
    /// alone applies (a future standby snapshot-syncs anyway).
    fn prune_horizon(&self, database: &str, committed: u64) -> u64 {
        let registered: Vec<String> = {
            let registry = self.registry.lock().unwrap();
            registry
                .values()
                .filter(|record| record.databases.iter().any(|db| db == database))
                .map(|record| record.id.clone())
                .collect()
        };
        let ack_bound = if registered.is_empty() {
            committed
        } else {
            let conns = self.conns.lock().unwrap();
            registered
                .iter()
                .map(|id| {
                    conns
                        .get(id)
                        .and_then(|state| state.acked.get(database).copied())
                        .unwrap_or(0)
                })
                .min()
                .unwrap_or(0)
                .saturating_sub(self.log_prune_margin_entries)
        };
        let retention_bound = committed.saturating_sub(self.log_retention_entries);
        ack_bound.min(retention_bound).min(committed)
    }

    /// Prune log entries at/below the safe horizon. Crash order:
    /// persist the advanced base (base_seq/base_hash) first, then
    /// atomically rewrite the log file with the retained entries,
    /// then update memory — `load_logs` tolerates the in-between
    /// state. LSN numbering, the watermark table and the hash
    /// chain (anchored at base_hash) are preserved; formats are
    /// unchanged. Rewrites are batched: pruning runs only once
    /// the horizon has advanced at least a quarter of the
    /// retention window (at least 1) past the current base, so
    /// the retained-tail rewrite is amortized.
    fn prune_log(&self, database: &str) {
        if !self.enabled {
            return;
        }
        let (base_seq, committed) = {
            let logs = self.logs.lock().unwrap();
            match logs.get(database) {
                Some(log) => (log.base_seq, log.committed_seq),
                None => return,
            }
        };
        let horizon = self.prune_horizon(database, committed);
        let batch = (self.log_retention_entries / 4).max(1);
        if horizon <= base_seq || horizon - base_seq < batch {
            return;
        }
        let mut logs = self.logs.lock().unwrap();
        let Some(log) = logs.get_mut(database) else {
            return;
        };
        // Re-check under the lock: appends/commits may have moved.
        let horizon = horizon.min(log.committed_seq);
        if horizon <= log.base_seq {
            return;
        }
        let Some(horizon_hash) = log.hash_at(horizon) else {
            return;
        };
        let retained: Vec<Entry> = log
            .entries
            .iter()
            .filter(|entry| entry.seq > horizon)
            .cloned()
            .collect();
        let pruned = log.entries.len() - retained.len();
        // 1) Advance the persisted base first.
        let base_text = format!(
            "base_seq={}\nbase_hash={}\nhas_base={}\n",
            horizon,
            crypto::hex(&horizon_hash),
            true
        );
        if write_file_atomic(&self.base_path(database), base_text.as_bytes()).is_err() {
            return;
        }
        // 2) Atomically rewrite the log with retained entries.
        let mut data = Vec::new();
        for entry in &retained {
            let payload = encode_log_entry(entry);
            data.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            data.extend_from_slice(&payload);
        }
        if write_file_atomic(&self.log_path(database), &data).is_err() {
            // Base already advanced; the loader skips the stale
            // entries still in the file, so this stays consistent.
            log::warn_prune_rewrite_failed(database, horizon);
        }
        // 3) Memory last.
        log.base_seq = horizon;
        log.base_hash = horizon_hash;
        log.has_base = true;
        log.entries = retained;
        let retained_count = log.entries.len();
        drop(logs);
        self.audit(
            &self.node_id.clone(),
            "log_pruned",
            "success",
            &format!(
                "database={database} pruned_entries={pruned} base_lsn={horizon} retained_entries={retained_count} retention_entries={} margin_entries={} epoch={}",
                self.log_retention_entries,
                self.log_prune_margin_entries,
                self.epoch()
            ),
        );
    }
}

mod log {
    use std::path::Path;
    pub fn warn_torn(path: &Path, offset: usize) {
        crate::log(
            "warn",
            "replication_log_torn_tail_truncated",
            &format!("path={} offset={offset}", path.display()),
        );
    }
    pub fn warn_prune_rewrite_failed(database: &str, base_lsn: u64) {
        crate::log(
            "warn",
            "replication_log_prune_rewrite_failed",
            &format!(
                "database={database} base_lsn={base_lsn} msg=\"base advanced but log rewrite failed; loader will skip pruned entries\""
            ),
        );
    }
}

fn read_kv_file(path: &std::path::Path) -> HashMap<String, String> {
    let mut out = HashMap::new();
    if let Ok(text) = std::fs::read_to_string(path) {
        for line in text.lines() {
            if let Some((key, value)) = line.split_once('=') {
                out.insert(key.trim().to_string(), value.trim().to_string());
            }
        }
    }
    out
}

fn write_file_atomic(path: &std::path::Path, data: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("tmp");
    {
        let mut options = std::fs::OpenOptions::new();
        options.create(true).write(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&tmp)?;
        file.write_all(data)?;
        file.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    Ok(())
}

fn parse_timeline_forks(text: &str) -> Vec<TimelineFork> {
    text.split(',')
        .filter_map(|part| {
            let mut fields = part.splitn(3, ':');
            let database = fields.next()?.trim().to_string();
            let fork_lsn = fields.next()?.trim().parse::<u64>().ok()?;
            let fork_hash = fields.next()?.trim().to_string();
            if database.is_empty() || fork_hash.len() != 64 {
                return None;
            }
            Some(TimelineFork {
                database,
                fork_lsn,
                fork_hash,
            })
        })
        .collect()
}

fn split_csv(text: &str) -> Vec<String> {
    text.split(',')
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .collect()
}

fn none_if_dash(text: &str) -> Option<String> {
    if text == "-" || text.is_empty() {
        None
    } else {
        Some(text.to_string())
    }
}

fn encode_log_entry(entry: &Entry) -> Vec<u8> {
    let mut w = Writer::new(0);
    w.u64(entry.epoch)
        .u64(entry.seq)
        .i64(entry.ts_micros)
        .bytes(&entry.hash)
        .u32(entry.commands.len() as u32);
    for command in &entry.commands {
        w.bytes(command);
    }
    w.buf[1..].to_vec()
}

fn decode_log_entry(payload: &[u8]) -> Result<Entry> {
    let mut r = Reader::new(payload);
    let epoch = r.u64()?;
    let seq = r.u64()?;
    let ts_micros = r.i64()?;
    let hash_bytes = r.bytes()?;
    if hash_bytes.len() != 32 {
        return Err(VaziError::new(
            ErrorCode::WalCorrupt,
            "replication log entry hash is not 32 bytes",
        ));
    }
    let mut hash = [0u8; 32];
    hash.copy_from_slice(hash_bytes);
    let count = r.u32()? as usize;
    if count > 1_000_000 {
        return Err(VaziError::new(
            ErrorCode::WalCorrupt,
            "replication log entry has too many commands",
        ));
    }
    let mut commands = Vec::with_capacity(count);
    for _ in 0..count {
        commands.push(r.bytes()?.to_vec());
    }
    Ok(Entry {
        epoch,
        seq,
        ts_micros,
        hash,
        commands,
    })
}

fn load_own_secret(config: &ServerConfig) -> Result<Option<String>> {
    if let Some(path) = &config.replication_secret_file {
        let secret = std::fs::read_to_string(path).map_err(|e| {
            VaziError::new(
                ErrorCode::Io,
                format!(
                    "cannot read replication_secret_file {}: {e}",
                    path.display()
                ),
            )
        })?;
        let secret = secret.trim_end_matches(['\n', '\r']).to_string();
        if secret.is_empty() {
            return Err(VaziError::invalid("replication_secret_file is empty"));
        }
        return Ok(Some(secret));
    }
    match std::env::var("VAZI_REPLICATION_SECRET") {
        Ok(secret) if !secret.is_empty() => Ok(Some(secret)),
        _ => Ok(None),
    }
}

/// Build the standby-side TLS client config (verify the primary
/// against `replication_tls_ca`; present
/// `replication_tls_cert`/`replication_tls_key` for mTLS).
fn build_tls_client(config: &ServerConfig) -> Result<Option<Arc<rustls::ClientConfig>>> {
    let Some(ca_path) = &config.replication_tls_ca else {
        if config.replication_tls_require && config.replication_primary.is_some() {
            return Err(VaziError::invalid(
                "replication_tls_require is on for a standby but replication_tls_ca is not set (the primary certificate must be verifiable; there is no insecure mode)",
            ));
        }
        return Ok(None);
    };
    let ca_pem = std::fs::read_to_string(ca_path).map_err(|e| {
        VaziError::new(
            ErrorCode::Io,
            format!("cannot read replication_tls_ca {}: {e}", ca_path.display()),
        )
    })?;
    let mut roots = rustls::RootCertStore::empty();
    for der in crate::tls::pem_blocks(&ca_pem, "CERTIFICATE") {
        roots
            .add(rustls::pki_types::CertificateDer::from(der))
            .map_err(|e| {
                VaziError::invalid(format!(
                    "invalid CA certificate in {}: {e}",
                    ca_path.display()
                ))
            })?;
    }
    if roots.is_empty() {
        return Err(VaziError::invalid(format!(
            "no CERTIFICATE block in replication_tls_ca {}",
            ca_path.display()
        )));
    }
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| VaziError::internal(format!("TLS client config failed: {e}")))?;
    // Optional CRL revocation checking for the primary's
    // certificate (fail closed on listed/unknown/expired status).
    let builder = match &config.replication_tls_crl {
        None => builder.with_root_certificates(roots),
        Some(crl_path) => {
            let verifier = rustls::client::WebPkiServerVerifier::builder_with_provider(
                Arc::new(roots),
                provider,
            )
            .with_crls(crate::tls::load_crls(crl_path)?)
            .enforce_revocation_expiration()
            .build()
            .map_err(|e| {
                VaziError::invalid(format!(
                    "replication TLS CRL bundle {} rejected: {e}",
                    crl_path.display()
                ))
            })?;
            builder.with_webpki_verifier(verifier)
        }
    };
    let client = match (&config.replication_tls_cert, &config.replication_tls_key) {
        (Some(cert_path), Some(key_path)) => {
            let cert_pem = std::fs::read_to_string(cert_path)?;
            let key_pem = std::fs::read_to_string(key_path)?;
            let certs: Vec<rustls::pki_types::CertificateDer<'static>> =
                crate::tls::pem_blocks(&cert_pem, "CERTIFICATE")
                    .into_iter()
                    .map(rustls::pki_types::CertificateDer::from)
                    .collect();
            let key = ["PRIVATE KEY", "EC PRIVATE KEY", "RSA PRIVATE KEY"]
                .iter()
                .find_map(|label| crate::tls::pem_blocks(&key_pem, label).into_iter().next())
                .ok_or_else(|| {
                    VaziError::invalid(format!("no PRIVATE KEY block in {}", key_path.display()))
                })?;
            let key = rustls::pki_types::PrivateKeyDer::try_from(key)
                .map_err(|e| VaziError::invalid(format!("invalid replication TLS key: {e}")))?;
            builder.with_client_auth_cert(certs, key).map_err(|e| {
                VaziError::invalid(format!("replication client certificate rejected: {e}"))
            })?
        }
        (None, None) => builder.with_no_client_auth(),
        _ => {
            return Err(VaziError::invalid(
                "replication_tls_cert and replication_tls_key must be configured together",
            ))
        }
    };
    Ok(Some(Arc::new(client)))
}

// ---------------------------------------------------------------------------
// Watermark (applied sequence inside each replicated database)
// ---------------------------------------------------------------------------

impl ReplicationRuntime {
    fn ensure_watermark(&self, shared: &Shared, database: &str) -> Result<()> {
        if self.watermark_ready.lock().unwrap().contains(database) {
            return Ok(());
        }
        let db = shared.db_named(Some(database))?;
        let mut session = db.session();
        session.set_identity("vazi-replication", true);
        session.execute(
            &format!(
                "CREATE TABLE IF NOT EXISTS {WATERMARK_TABLE} \
                 (id BIGINT PRIMARY KEY, applied_seq BIGINT NOT NULL, \
                  epoch BIGINT NOT NULL, hash TEXT NOT NULL)"
            ),
            &[],
        )?;
        session.execute(
            &format!(
                "INSERT INTO {WATERMARK_TABLE} VALUES (1, 0, 0, '') ON CONFLICT (id) DO NOTHING"
            ),
            &[],
        )?;
        session.disconnect();
        self.watermark_ready
            .lock()
            .unwrap()
            .insert(database.to_string());
        Ok(())
    }

    /// (applied_seq, epoch, hash) from the database watermark;
    /// (0,0,zero) when the table/row does not exist yet.
    fn read_watermark(&self, shared: &Shared, database: &str) -> (u64, u64, [u8; 32]) {
        let Ok(db) = shared.db_named(Some(database)) else {
            return (0, 0, [0u8; 32]);
        };
        let mut session = db.session();
        session.set_identity("vazi-replication", true);
        let result = session.execute(
            &format!("SELECT applied_seq, epoch, hash FROM {WATERMARK_TABLE} WHERE id = 1"),
            &[],
        );
        session.disconnect();
        match result {
            Ok(result) => match result.rows.first() {
                Some(row) => {
                    let seq = match row.first() {
                        Some(Value::Int64(n)) if *n >= 0 => *n as u64,
                        _ => 0,
                    };
                    let epoch = match row.get(1) {
                        Some(Value::Int64(n)) if *n >= 0 => *n as u64,
                        _ => 0,
                    };
                    let hash = match row.get(2) {
                        Some(Value::Text(text)) => parse_hash_hex(text),
                        _ => [0u8; 32],
                    };
                    (seq, epoch, hash)
                }
                None => (0, 0, [0u8; 32]),
            },
            Err(_) => (0, 0, [0u8; 32]),
        }
    }

    /// Run `f` with the replication admin identity, restoring the
    /// session's prior identity afterwards *unconditionally* —
    /// including when `f` fails. (Previously a failed watermark
    /// update left the client's session running as the
    /// `vazi-replication` admin.) A session with no prior identity
    /// is restored to an empty non-admin identity: there is no
    /// clear-identity API, and fail-closed beats leaving admin on.
    fn with_replication_identity<T>(
        session: &mut Session,
        f: impl FnOnce(&mut Session) -> Result<T>,
    ) -> Result<T> {
        let prior = session
            .identity()
            .map(|(name, admin)| (name.to_string(), admin));
        session.set_identity("vazi-replication", true);
        let result = f(session);
        match &prior {
            Some((name, admin)) => session.set_identity(name, *admin),
            None => session.set_identity("", false),
        }
        result
    }

    fn watermark_update_sql(seq: u64, epoch: u64, hash: &[u8; 32]) -> String {
        format!(
            "UPDATE {WATERMARK_TABLE} SET applied_seq = {seq}, epoch = {epoch}, \
             hash = '{}' WHERE id = 1",
            crypto::hex(hash)
        )
    }

    /// Databases this node replicates (primary: every database it
    /// serves; standby: the follow list).
    fn known_databases(&self, shared: &Shared) -> Vec<String> {
        let state = self.state.lock().unwrap();
        match state.role {
            Role::Standby | Role::Fenced if !state.follow_databases.is_empty() => {
                state.follow_databases.clone()
            }
            _ => {
                let mut names = vec![shared.databases.primary_name().to_string()];
                names.extend(shared.databases.list());
                names
            }
        }
    }

    // -----------------------------------------------------------------------
    // Startup: recovery replay + listener/follower threads.
    // Called once from `start()` before client listeners accept.
    // -----------------------------------------------------------------------
    pub(crate) fn start(self: &Arc<Self>, shared: &Arc<Shared>) -> Result<()> {
        *self.shared.lock().unwrap() = Some(Arc::downgrade(shared));
        if !self.enabled {
            return Ok(());
        }
        if self.tls_require && self.role() == Role::Primary && shared.tls.is_none() {
            return Err(VaziError::invalid(
                "replication_tls_require is on but server TLS is not configured (set tls_cert/tls_key or tls_self_signed); the replication port would be plaintext",
            ));
        }
        // Recovery: reconcile log vs watermark per database.
        // Entries reserved in the log whose local commit never
        // completed (crash between log append and commit) are
        // replayed now — the client was never acknowledged, and
        // replay makes log and data agree before serving.
        for database in self.known_databases(shared) {
            if shared.db_named(Some(&database)).is_err() {
                continue;
            }
            let (applied, _epoch, applied_hash) = self.read_watermark(shared, &database);
            let pending: Vec<Entry> = {
                let mut logs = self.db_log(&database);
                let log = logs.get_mut(&database).unwrap();
                if applied > log.current_seq() {
                    // Applied data is ahead of the log file (crash
                    // after apply, before log append on a standby):
                    // the watermark is the truth; adopt it as base.
                    log.base_seq = applied;
                    log.base_hash = applied_hash;
                    log.has_base = true;
                    log.entries.retain(|e| e.seq > applied);
                    let snapshot = (log.base_seq, log.base_hash, log.has_base);
                    drop(logs);
                    let mut logs = self.db_log(&database);
                    let log = logs.get_mut(&database).unwrap();
                    log.base_seq = snapshot.0;
                    log.base_hash = snapshot.1;
                    log.has_base = snapshot.2;
                    self.persist_base(&database, log);
                    Vec::new()
                } else {
                    log.applied_seq = applied;
                    log.applied_hash = applied_hash;
                    log.committed_seq = applied.max(log.base_seq);
                    log.entries
                        .iter()
                        .filter(|e| e.seq > applied)
                        .cloned()
                        .collect()
                }
            };
            for entry in pending {
                log(
                    "warn",
                    "replication_recovery_replay",
                    &format!(
                        "database={database} seq={} epoch={} msg=\"entry was logged but not committed before shutdown; replaying\"",
                        entry.seq, entry.epoch
                    ),
                );
                self.apply_entry_local(shared, &database, &entry, false)?;
                self.mark_committed(&database, entry.seq, entry.hash);
            }
        }
        match self.role() {
            Role::Primary => {
                if let Some(port) = self.configured_port {
                    self.start_listener(shared, port)?;
                }
            }
            Role::Standby => self.start_follower(shared),
            _ => {}
        }
        log(
            "info",
            "replication_started",
            &format!(
                "node={} role={} epoch={} listen={} follow={}",
                self.node_id,
                self.role().as_str(),
                self.epoch(),
                self.listen_addr()
                    .map(|a| a.to_string())
                    .unwrap_or_else(|| "off".into()),
                self.state
                    .lock()
                    .unwrap()
                    .follow_addr
                    .clone()
                    .unwrap_or_else(|| "-".into())
            ),
        );
        Ok(())
    }

    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
        self.stop_listener();
        if let Some(socket) = self.follower_socket.lock().unwrap().take() {
            let _ = socket.shutdown(std::net::Shutdown::Both);
        }
        self.notify_all();
        for join in self.joins.lock().unwrap().drain(..) {
            let _ = join.join();
        }
    }

    fn stop_listener(&self) {
        if let Some(flag) = self.listener_shutdown.lock().unwrap().take() {
            flag.store(true, Ordering::SeqCst);
            if let Some(addr) = self.listen_addr() {
                let _ = TcpStream::connect(crate::wake_addr(addr));
            }
        }
        self.state.lock().unwrap().listen_addr = None;
    }

    fn start_listener(self: &Arc<Self>, shared: &Arc<Shared>, port: u16) -> Result<SocketAddr> {
        if self.tls_require && shared.tls.is_none() {
            return Err(VaziError::invalid(
                "replication_tls_require is on but server TLS is not configured; refusing a plaintext replication listener",
            ));
        }
        let listener = TcpListener::bind((self.host.as_str(), port))?;
        let addr = listener.local_addr()?;
        let stop = Arc::new(AtomicBool::new(false));
        *self.listener_shutdown.lock().unwrap() = Some(stop.clone());
        self.state.lock().unwrap().listen_addr = Some(addr);
        if shared.tls.is_none() {
            log(
                "warn",
                "replication_plaintext_listener",
                &format!(
                    "addr={addr} msg=\"replication port is plaintext (no server TLS configured); credentials and data are unencrypted — loopback/trusted networks only, or set replication_tls_require with TLS\""
                ),
            );
        }
        let runtime = self.clone();
        let shared = shared.clone();
        self.joins.lock().unwrap().push(std::thread::spawn(move || {
            // Bounded inbound concurrency: excess peers are dropped
            // at accept time instead of spawning unbounded threads
            // that each sit in a TLS handshake / first-frame read.
            let active = Arc::new(AtomicUsize::new(0));
            for stream in listener.incoming() {
                if stop.load(Ordering::SeqCst) || runtime.shutdown.load(Ordering::SeqCst) {
                    break;
                }
                match stream {
                    Ok(stream) => {
                        if active.fetch_add(1, Ordering::SeqCst) >= MAX_REPLICATION_CONNECTIONS {
                            active.fetch_sub(1, Ordering::SeqCst);
                            log(
                                "warn",
                                "replication_connection_refused",
                                &format!(
                                    "reason=connection_limit limit={MAX_REPLICATION_CONNECTIONS}"
                                ),
                            );
                            drop(stream);
                            continue;
                        }
                        let runtime = runtime.clone();
                        let shared = shared.clone();
                        let active = active.clone();
                        std::thread::spawn(move || {
                            // Decrement even on panic.
                            struct Guard(Arc<AtomicUsize>);
                            impl Drop for Guard {
                                fn drop(&mut self) {
                                    self.0.fetch_sub(1, Ordering::SeqCst);
                                }
                            }
                            let _guard = Guard(active);
                            runtime.handle_primary_connection(stream, &shared);
                        });
                    }
                    Err(e) => {
                        if stop.load(Ordering::SeqCst) {
                            break;
                        }
                        log(
                            "error",
                            "replication_accept_failed",
                            &format!("error=\"{e}\""),
                        );
                    }
                }
            }
        }));
        Ok(addr)
    }

    // -----------------------------------------------------------------------
    // Primary side: authenticate a standby/fence connection, then
    // stream snapshot + entries and collect acks.
    // -----------------------------------------------------------------------
    fn handle_primary_connection(self: &Arc<Self>, stream: TcpStream, shared: &Arc<Shared>) {
        let peer = stream
            .peer_addr()
            .map(|a| a.to_string())
            .unwrap_or_else(|_| "?".into());
        let _ = stream.set_nodelay(true);
        // Deadline for the TLS handshake and the first frame: a
        // peer that connects and stalls must not hold the thread
        // (and a connection slot) forever.
        let _ = stream.set_read_timeout(Some(HANDSHAKE_TIMEOUT));
        let _ = stream.set_write_timeout(Some(HANDSHAKE_TIMEOUT));
        let mut conn = match &shared.tls {
            Some(tls_config) => match ConnStream::accept_tls(stream, tls_config.clone()) {
                Ok(conn) => conn,
                Err(e) => {
                    // Plaintext (or wrong-CA) connection to a TLS
                    // replication port: rejected at handshake, no
                    // data sent.
                    self.audit(
                        "unknown",
                        "connect",
                        "rejected",
                        &format!(
                            "peer={peer} reason=tls_handshake_failed epoch={}",
                            self.epoch()
                        ),
                    );
                    log(
                        "info",
                        "replication_tls_handshake_failed",
                        &format!("peer={peer} error=\"{e}\""),
                    );
                    return;
                }
            },
            None => ConnStream::plain(stream),
        };
        let cert_fingerprint = conn.client_cert_info().map(|info| info.fingerprint_sha256);
        let _ = conn.set_read_timeout(Some(HANDSHAKE_TIMEOUT));
        // First frame is pre-auth: cap its allocation hard.
        let frame = match read_frame_capped(&mut conn, MAX_FIRST_FRAME_BYTES) {
            Ok(Some(frame)) => frame,
            _ => return,
        };
        if frame.is_empty() {
            return;
        }
        match frame[0] {
            msg::FENCE => self.handle_fence(&mut conn, &frame[1..], &peer, &cert_fingerprint),
            msg::STATUS_PROBE => {
                self.handle_status_probe(&mut conn, &frame[1..], &peer, &cert_fingerprint)
            }
            msg::HELLO => {
                self.serve_standby(&mut conn, &frame[1..], &peer, cert_fingerprint, shared)
            }
            _ => {
                let _ = send_error_frame(&mut conn, "expected HELLO or FENCE");
            }
        }
    }

    /// WP-5 pre-promotion probe: a registered standby asks this
    /// primary for its epoch and, per database, the committed
    /// LSN plus the hash-chain head at the standby's applied
    /// LSN (empty when that LSN was pruned or is ahead), so the
    /// standby can refuse a lagging/divergent promotion before
    /// it happens. Read-only; does not register a connection.
    #[allow(clippy::type_complexity)]
    fn handle_status_probe(
        &self,
        conn: &mut ConnStream,
        payload: &[u8],
        peer: &str,
        cert_fingerprint: &Option<String>,
    ) {
        let mut reader = Reader::new(payload);
        let parsed = (|| -> Result<(String, String, Vec<(String, u64)>)> {
            let id = reader.text()?;
            let secret = reader.text()?;
            let count = reader.u32()? as usize;
            if count > 256 {
                return Err(VaziError::invalid("too many databases in STATUS_PROBE"));
            }
            let mut databases = Vec::new();
            for _ in 0..count {
                databases.push((reader.text()?, reader.u64()?));
            }
            Ok((id, secret, databases))
        })();
        let (id, secret, databases) = match parsed {
            Ok(values) => values,
            Err(_) => {
                let _ = send_error_frame(conn, "malformed STATUS_PROBE");
                return;
            }
        };
        if self.auth_rate_limited(peer, &id) {
            let _ = send_error_frame(
                conn,
                "too many failed authentication attempts; try again in a minute",
            );
            return;
        }
        let record = self.registry.lock().unwrap().get(&id).cloned();
        let authorized = record
            .as_ref()
            .map(|record| {
                credential_matches(record, &secret)
                    && fingerprint_ok(record, cert_fingerprint)
                    && databases
                        .iter()
                        .all(|(db, _)| record.databases.contains(db))
            })
            .unwrap_or(false);
        if !authorized {
            self.record_auth_failure(peer, &id);
            self.audit(
                &id,
                "status_probe",
                "rejected",
                &format!("peer={peer} reason=unregistered_or_bad_credential"),
            );
            let _ = send_error_frame(
                conn,
                "status probe rejected: unregistered standby or bad credential",
            );
            return;
        }
        let mut w = Writer::new(msg::STATUS_OK);
        w.text(&self.node_id)
            .u64(self.epoch())
            .text(self.role().as_str())
            .u32(databases.len() as u32);
        for (database, applied_seq) in &databases {
            let (committed, base_seq, hash_at_applied) = {
                let logs = self.logs.lock().unwrap();
                match logs.get(database) {
                    Some(log) => (
                        log.committed_seq,
                        log.base_seq,
                        if *applied_seq >= log.base_seq {
                            log.hash_at(*applied_seq)
                        } else {
                            None
                        },
                    ),
                    None => (0, 0, None),
                }
            };
            w.text(database).u64(committed).u64(base_seq).text(
                &hash_at_applied
                    .map(|hash| crypto::hex(&hash))
                    .unwrap_or_default(),
            );
        }
        let _ = write_frame(conn, &w.buf);
    }

    fn handle_fence(
        &self,
        conn: &mut ConnStream,
        payload: &[u8],
        peer: &str,
        cert_fingerprint: &Option<String>,
    ) {
        let mut reader = Reader::new(payload);
        let parsed = (|| -> Result<(String, String, u64, String)> {
            Ok((
                reader.text()?,
                reader.text()?,
                reader.u64()?,
                reader.text()?,
            ))
        })();
        let (id, secret, new_epoch, new_primary) = match parsed {
            Ok(values) => values,
            Err(_) => {
                let _ = send_error_frame(conn, "malformed FENCE");
                return;
            }
        };
        if self.auth_rate_limited(peer, &id) {
            let _ = send_error_frame(
                conn,
                "too many failed authentication attempts; try again in a minute",
            );
            return;
        }
        // Only a registered standby may fence this node, and only
        // with a strictly higher epoch.
        let authorized = {
            let registry = self.registry.lock().unwrap();
            registry
                .get(&id)
                .map(|record| {
                    credential_matches(record, &secret) && fingerprint_ok(record, cert_fingerprint)
                })
                .unwrap_or(false)
        };
        if !authorized {
            self.record_auth_failure(peer, &id);
            self.audit(
                &id,
                "fence",
                "rejected",
                &format!("peer={peer} reason=unregistered_or_bad_credential new_epoch={new_epoch}"),
            );
            let _ = send_error_frame(
                conn,
                "fence rejected: unregistered standby or bad credential",
            );
            return;
        }
        let mut state = self.state.lock().unwrap();
        if new_epoch <= state.epoch {
            let current = state.epoch;
            drop(state);
            self.audit(
                &id,
                "fence",
                "rejected",
                &format!(
                    "peer={peer} reason=stale_epoch new_epoch={new_epoch} current_epoch={current}"
                ),
            );
            let _ = send_error_frame(
                conn,
                &format!("fence rejected: epoch {new_epoch} is not above current epoch {current}"),
            );
            return;
        }
        let old_epoch = state.epoch;
        state.epoch = new_epoch;
        // WP-5 timeline: a new timeline exists at new_epoch; this
        // node did not fork it, so the fork point stays unknown
        // and rejoin decides by hash-chain comparison.
        state.timeline_parent_epoch = old_epoch;
        state.timeline_epoch = new_epoch;
        state.timeline_forks = Vec::new();
        if state.role == Role::Primary {
            state.role = Role::Fenced;
        }
        drop(state);
        self.stop_listener();
        self.persist_state();
        self.notify_all();
        self.audit(
            &id,
            "fence",
            "success",
            &format!(
                "peer={peer} new_primary={new_primary} old_epoch={old_epoch} new_epoch={new_epoch} role=fenced"
            ),
        );
        log(
            "warn",
            "replication_fenced",
            &format!("by={id} new_primary={new_primary} epoch={new_epoch} msg=\"writes are now rejected; rejoin as standby to catch up\""),
        );
        let mut w = Writer::new(msg::FENCE_OK);
        w.u64(new_epoch);
        let _ = write_frame(conn, &w.buf);
    }

    fn serve_standby(
        self: &Arc<Self>,
        conn: &mut ConnStream,
        payload: &[u8],
        peer: &str,
        cert_fingerprint: Option<String>,
        shared: &Arc<Shared>,
    ) {
        let reject =
            |runtime: &Self, conn: &mut ConnStream, id: &str, reason: &str, message: &str| {
                runtime.audit(
                    id,
                    "connect",
                    "rejected",
                    &format!("peer={peer} reason={reason} epoch={}", runtime.epoch()),
                );
                let _ = send_error_frame(conn, message);
            };
        if self.role() != Role::Primary {
            reject(
                self,
                conn,
                "unknown",
                "not_primary",
                &format!(
                    "this node is not a replication primary (role={})",
                    self.role().as_str()
                ),
            );
            return;
        }
        let mut reader = Reader::new(payload);
        let hello = (|| -> Result<Hello> {
            let id = reader.text()?;
            let secret = reader.text()?;
            let resync = reader.u8()? != 0;
            let count = reader.u32()? as usize;
            if count > 256 {
                return Err(VaziError::invalid("too many databases in HELLO"));
            }
            let mut databases = Vec::new();
            for _ in 0..count {
                databases.push(HelloDb {
                    name: reader.text()?,
                    applied_seq: reader.u64()?,
                    applied_hash: reader.text()?,
                    has_base: reader.u8()? != 0,
                });
            }
            Ok(Hello {
                id,
                secret,
                resync,
                databases,
            })
        })();
        let hello = match hello {
            Ok(hello) => hello,
            Err(_) => {
                reject(self, conn, "unknown", "malformed_hello", "malformed HELLO");
                return;
            }
        };
        if self.auth_rate_limited(peer, &hello.id) {
            let _ = send_error_frame(
                conn,
                "too many failed authentication attempts; try again in a minute",
            );
            return;
        }
        let record = self.registry.lock().unwrap().get(&hello.id).cloned();
        let Some(record) = record else {
            self.record_auth_failure(peer, &hello.id);
            reject(
                self,
                conn,
                &hello.id,
                "unregistered_standby",
                "standby is not registered on this primary; an admin must register it first",
            );
            return;
        };
        if !credential_matches(&record, &hello.secret) {
            self.record_auth_failure(peer, &hello.id);
            reject(
                self,
                conn,
                &hello.id,
                "bad_credential",
                "standby credential rejected",
            );
            return;
        }
        if let Some(expected) = &record.cert_fingerprint {
            match &cert_fingerprint {
                Some(actual) if constant_time_eq(actual.as_bytes(), expected.as_bytes()) => {}
                _ => {
                    reject(
                        self,
                        conn,
                        &hello.id,
                        "cert_fingerprint_mismatch",
                        "client certificate fingerprint does not match the registered fingerprint",
                    );
                    return;
                }
            }
        }
        // Per-database isolation: every requested database must be
        // in the registration, and must exist here.
        for requested in &hello.databases {
            if !record.databases.contains(&requested.name) {
                reject(
                    self,
                    conn,
                    &hello.id,
                    "database_not_permitted",
                    &format!(
                        "standby {:?} is not registered for database {:?}; registered databases: {}",
                        hello.id,
                        requested.name,
                        record.databases.join(",")
                    ),
                );
                return;
            }
            if shared.db_named(Some(&requested.name)).is_err() {
                reject(
                    self,
                    conn,
                    &hello.id,
                    "database_not_found",
                    &format!(
                        "database {:?} does not exist on this primary",
                        requested.name
                    ),
                );
                return;
            }
        }
        if hello.databases.is_empty() {
            reject(
                self,
                conn,
                &hello.id,
                "no_databases",
                "HELLO requested no databases",
            );
            return;
        }
        // Divergence / snapshot decision per database.
        struct Plan {
            name: String,
            snapshot: bool,
            from_seq: u64,
        }
        let mut plans = Vec::new();
        for requested in &hello.databases {
            let (base_seq, committed, hash_at_applied) = {
                let logs = self.logs.lock().unwrap();
                match logs.get(&requested.name) {
                    Some(log) => (
                        log.base_seq,
                        log.committed_seq,
                        log.hash_at(requested.applied_seq),
                    ),
                    None => (0, 0, Some([0u8; 32])),
                }
            };
            if hello.resync
                || requested.applied_seq < base_seq
                || (!requested.has_base && requested.applied_seq == 0)
            {
                plans.push(Plan {
                    name: requested.name.clone(),
                    snapshot: true,
                    from_seq: requested.applied_seq,
                });
                continue;
            }
            if requested.applied_seq > committed {
                reject(
                    self,
                    conn,
                    &hello.id,
                    "divergent_ahead",
                    &format!(
                        "standby applied sequence {} for database {:?} is ahead of this primary's {} (divergent history); manual resync required",
                        requested.applied_seq, requested.name, committed
                    ),
                );
                return;
            }
            let expected_hash = hash_at_applied.unwrap_or([0u8; 32]);
            if !constant_time_eq(
                crypto::hex(&expected_hash).as_bytes(),
                requested.applied_hash.as_bytes(),
            ) {
                reject(
                    self,
                    conn,
                    &hello.id,
                    "divergent_hash",
                    &format!(
                        "standby history for database {:?} diverges at sequence {} (hash mismatch); manual resync required",
                        requested.name, requested.applied_seq
                    ),
                );
                return;
            }
            plans.push(Plan {
                name: requested.name.clone(),
                snapshot: false,
                from_seq: requested.applied_seq,
            });
        }
        // Register the connection (acked = applied at HELLO).
        {
            let mut conns = self.conns.lock().unwrap();
            let state = conns.entry(hello.id.clone()).or_default();
            state.connected = true;
            state.peer = peer.to_string();
            state.cert_fingerprint = cert_fingerprint.clone();
            state.connected_at_micros = now_micros();
            state.last_ack_at = Some(Instant::now());
            for requested in &hello.databases {
                state
                    .acked
                    .insert(requested.name.clone(), requested.applied_seq);
            }
        }
        self.notify_all();
        self.audit(
            &hello.id,
            "connect",
            "success",
            &format!(
                "peer={peer} mode={} databases={} epoch={} tls={} cert_fingerprint={}",
                record.mode.as_str(),
                hello
                    .databases
                    .iter()
                    .map(|d| format!("{}@{}", d.name, d.applied_seq))
                    .collect::<Vec<_>>()
                    .join(","),
                self.epoch(),
                conn.is_tls(),
                cert_fingerprint.as_deref().unwrap_or("-")
            ),
        );
        // HELLO_OK
        {
            let mut w = Writer::new(msg::HELLO_OK);
            w.text(&self.node_id)
                .u64(self.epoch())
                .u32(plans.len() as u32);
            for plan in &plans {
                w.text(&plan.name).u64(self.committed_seq(&plan.name));
            }
            if write_frame(conn, &w.buf).is_err() {
                self.mark_disconnected(&hello.id, peer);
                return;
            }
        }
        // Authenticated: relax the handshake write deadline for
        // snapshot/entry streaming to a slow standby (still bounded
        // so a dead peer cannot wedge this thread forever).
        let _ = conn.set_write_timeout(Some(Duration::from_secs(120)));
        // Snapshots first (consistent dump under the write lock).
        let mut sent: HashMap<String, u64> = HashMap::new();
        for plan in &plans {
            sent.insert(plan.name.clone(), plan.from_seq);
            if plan.snapshot {
                match self.send_snapshot(conn, shared, &plan.name) {
                    Ok(seq) => {
                        sent.insert(plan.name.clone(), seq);
                    }
                    Err(e) => {
                        log(
                            "warn",
                            "replication_snapshot_failed",
                            &format!("standby={} database={} error=\"{e}\"", hello.id, plan.name),
                        );
                        self.mark_disconnected(&hello.id, peer);
                        return;
                    }
                }
            }
        }
        // Stream loop: entries + heartbeats out, acks in.
        let _ = conn.set_read_timeout(Some(Duration::from_millis(50)));
        let mut poller = FramePoller::new();
        let mut last_heartbeat = Instant::now() - Duration::from_secs(1);
        loop {
            if self.shutdown.load(Ordering::SeqCst) || self.role() != Role::Primary {
                break;
            }
            // Unregistering (or shrinking the permitted databases)
            // cuts the live stream, not just future connections.
            let still_registered = {
                let registry = self.registry.lock().unwrap();
                registry
                    .get(&hello.id)
                    .map(|current| {
                        plans
                            .iter()
                            .all(|plan| current.databases.contains(&plan.name))
                    })
                    .unwrap_or(false)
            };
            if !still_registered {
                self.audit(
                    &hello.id,
                    "disconnect",
                    "observed",
                    &format!(
                        "peer={peer} reason=unregistered_or_databases_revoked epoch={}",
                        self.epoch()
                    ),
                );
                break;
            }
            let mut progressed = false;
            for plan in &plans {
                let from = sent[&plan.name];
                let entries: Vec<Entry> = {
                    let logs = self.logs.lock().unwrap();
                    match logs.get(&plan.name) {
                        Some(log) => log
                            .entries
                            .iter()
                            .filter(|e| e.seq > from && e.seq <= log.committed_seq)
                            .cloned()
                            .collect(),
                        None => Vec::new(),
                    }
                };
                for entry in entries {
                    let mut w = Writer::new(msg::ENTRY);
                    w.text(&plan.name)
                        .u64(entry.epoch)
                        .u64(entry.seq)
                        .i64(entry.ts_micros)
                        .text(&crypto::hex(&entry.hash))
                        .u32(entry.commands.len() as u32);
                    for command in &entry.commands {
                        w.bytes(command);
                    }
                    if write_frame(conn, &w.buf).is_err() {
                        self.mark_disconnected(&hello.id, peer);
                        return;
                    }
                    sent.insert(plan.name.clone(), entry.seq);
                    progressed = true;
                }
            }
            if last_heartbeat.elapsed() >= Duration::from_millis(250) {
                last_heartbeat = Instant::now();
                let mut w = Writer::new(msg::HEARTBEAT);
                w.i64(now_micros()).u32(plans.len() as u32);
                for plan in &plans {
                    w.text(&plan.name).u64(self.committed_seq(&plan.name));
                }
                if write_frame(conn, &w.buf).is_err() {
                    self.mark_disconnected(&hello.id, peer);
                    return;
                }
                self.audit_lag_if_needed(
                    &hello.id,
                    &record,
                    &plans.iter().map(|p| p.name.clone()).collect::<Vec<_>>(),
                );
            }
            match poller.poll(conn) {
                Ok(Some(frame)) => {
                    if frame.first() == Some(&msg::ACK) {
                        self.handle_ack(&hello.id, &record, &frame[1..]);
                    }
                }
                Ok(None) => {
                    if !progressed {
                        self.wait_notify(Duration::from_millis(25));
                    }
                }
                Err(_) => break,
            }
        }
        self.mark_disconnected(&hello.id, peer);
    }

    fn send_snapshot(&self, conn: &mut ConnStream, shared: &Shared, database: &str) -> Result<u64> {
        // WP-5 non-blocking snapshot: the per-database write lock
        // is held only to capture a consistent point (dump + LSN
        // + hash-chain head). Chunk transmission happens after
        // the lock is released, so client writes proceed during
        // the (potentially long) send; entries committed after
        // the snapshot LSN stream to this standby right after
        // SNAPSHOT_END via the normal stream loop. Only the
        // in-memory dump capture itself still blocks writes —
        // there is no copy-on-write dump in the storage engine.
        let (seq, hash, dump) = {
            let write_lock = self.write_lock(database);
            let _guard = write_lock.lock().unwrap();
            let db = shared.db_named(Some(database))?;
            let seq = self.committed_seq(database);
            let hash = {
                let logs = self.logs.lock().unwrap();
                logs.get(database)
                    .and_then(|log| log.hash_at(seq))
                    .unwrap_or([0u8; 32])
            };
            let dump = db.logical_dump()?;
            (seq, hash, dump)
        };
        let mut w = Writer::new(msg::SNAPSHOT_BEGIN);
        w.text(database)
            .u64(self.epoch())
            .u64(seq)
            .text(&crypto::hex(&hash))
            .u64(dump.len() as u64);
        write_frame(conn, &w.buf).map_err(io_error)?;
        for chunk in dump.as_bytes().chunks(SNAPSHOT_CHUNK_BYTES) {
            let mut w = Writer::new(msg::SNAPSHOT_CHUNK);
            w.text(database).bytes(chunk);
            write_frame(conn, &w.buf).map_err(io_error)?;
        }
        let mut w = Writer::new(msg::SNAPSHOT_END);
        w.text(database).u64(seq);
        write_frame(conn, &w.buf).map_err(io_error)?;
        self.audit(
            &self.node_id.clone(),
            "snapshot_sent",
            "success",
            &format!(
                "database={database} seq={seq} snapshot_lsn={seq} bytes={} epoch={} writes_unblocked_during_send=true",
                dump.len(),
                self.epoch()
            ),
        );
        Ok(seq)
    }

    fn handle_ack(&self, standby_id: &str, record: &StandbyRecord, payload: &[u8]) {
        let mut reader = Reader::new(payload);
        let parsed = (|| -> Result<(String, u64)> { Ok((reader.text()?, reader.u64()?)) })();
        let Ok((database, seq)) = parsed else { return };
        // An ACK only counts for a database this standby is
        // registered for, and never beyond what the primary has
        // committed: a forged/buggy seq must not advance the
        // sync-ack watermark or the pruning horizon past real data.
        if !record.databases.contains(&database) || seq > self.committed_seq(&database) {
            self.audit(
                standby_id,
                "ack",
                "rejected",
                &format!(
                    "database={database} seq={seq} committed={} reason=unregistered_database_or_seq_ahead",
                    self.committed_seq(&database)
                ),
            );
            return;
        }
        let advanced = {
            let mut conns = self.conns.lock().unwrap();
            let state = conns.entry(standby_id.to_string()).or_default();
            let previous = state.acked.get(&database).copied().unwrap_or(0);
            if seq > previous {
                state.acked.insert(database.clone(), seq);
                state.last_ack_at = Some(Instant::now());
                true
            } else {
                false
            }
        };
        if advanced {
            self.notify_all();
            // WP-5: a confirmed applied LSN is what makes pruning
            // safe; re-evaluate the horizon on every ack advance.
            self.prune_log(&database);
            if record.mode == StandbyMode::Sync {
                let lag = self.committed_seq(&database).saturating_sub(seq);
                self.audit(
                    standby_id,
                    "sync_ack",
                    "success",
                    &format!(
                        "database={database} seq={seq} epoch={} lag_entries={lag}",
                        self.epoch()
                    ),
                );
            }
        }
    }

    fn audit_lag_if_needed(&self, standby_id: &str, record: &StandbyRecord, databases: &[String]) {
        for database in databases {
            let committed = self.committed_seq(database);
            let (acked, should_audit) = {
                let mut conns = self.conns.lock().unwrap();
                let Some(state) = conns.get_mut(standby_id) else {
                    return;
                };
                let acked = state.acked.get(database).copied().unwrap_or(0);
                let due = state
                    .last_lag_audit
                    .map(|t| t.elapsed() >= Duration::from_secs(1))
                    .unwrap_or(true);
                if committed > acked && due {
                    state.last_lag_audit = Some(Instant::now());
                    (acked, true)
                } else {
                    (acked, false)
                }
            };
            if should_audit {
                let lag_ms = self.lag_ms(database, acked);
                self.audit(
                    standby_id,
                    "lag",
                    "observed",
                    &format!(
                        "database={database} mode={} primary_seq={committed} acked_seq={acked} lag_entries={} lag_ms={lag_ms} epoch={}",
                        record.mode.as_str(),
                        committed - acked,
                        self.epoch()
                    ),
                );
            }
        }
    }

    fn lag_ms(&self, database: &str, acked_seq: u64) -> i64 {
        let logs = self.logs.lock().unwrap();
        match logs.get(database) {
            Some(log) if acked_seq < log.committed_seq => log
                .entry_ts(acked_seq + 1)
                .map(|ts| ((now_micros() - ts) / 1000).max(0))
                .unwrap_or(0),
            _ => 0,
        }
    }

    fn mark_disconnected(&self, standby_id: &str, peer: &str) {
        let lag_detail = {
            let mut conns = self.conns.lock().unwrap();
            match conns.get_mut(standby_id) {
                Some(state) if state.connected => {
                    state.connected = false;
                    state
                        .acked
                        .iter()
                        .map(|(db, acked)| {
                            format!("{db}:acked={acked},primary={}", self.committed_seq(db))
                        })
                        .collect::<Vec<_>>()
                        .join(",")
                }
                _ => return,
            }
        };
        self.notify_all();
        self.audit(
            standby_id,
            "disconnect",
            "observed",
            &format!("peer={peer} epoch={} {lag_detail}", self.epoch()),
        );
    }
}

/// WP-5 pre-promotion probe result. `Status` databases carry
/// (name, committed_lsn, base_lsn, hash_at_applied_or_empty).
enum ProbeOutcome {
    Status {
        epoch: u64,
        role: String,
        databases: Vec<(String, u64, u64, String)>,
    },
    /// Reachable, but a pre-WP-5 binary without STATUS_PROBE.
    OldVersion(String),
    /// Reachable but refused the probe (auth/registration).
    Rejected(String),
    Unreachable(String),
}

struct Hello {
    id: String,
    secret: String,
    resync: bool,
    databases: Vec<HelloDb>,
}
struct HelloDb {
    name: String,
    applied_seq: u64,
    applied_hash: String,
    has_base: bool,
}

/// Failed standby-auth attempts allowed per (peer IP, standby
/// id) per minute before further attempts are refused outright.
const MAX_REPLICATION_AUTH_FAILURES_PER_MINUTE: u32 = 10;

impl ReplicationRuntime {
    fn auth_failure_key(peer: &str, id: &str) -> String {
        // Peer is `ip:port`; key on the IP so reconnecting from a
        // fresh ephemeral port does not reset the bucket. The id
        // is attacker-chosen: cap its contribution to the key.
        let ip = peer.rsplit_once(':').map(|(ip, _)| ip).unwrap_or(peer);
        let id: String = id.chars().take(64).collect();
        format!("{ip}\u{1f}{id}")
    }

    /// True when this (peer, id) already exhausted its failed-auth
    /// budget in the current minute window.
    fn auth_rate_limited(&self, peer: &str, id: &str) -> bool {
        let window = (now_micros() / 1_000_000 / 60) as u64;
        let failures = self.auth_failures.lock().unwrap();
        failures
            .get(&Self::auth_failure_key(peer, id))
            .map(|(start, count)| {
                *start == window && *count >= MAX_REPLICATION_AUTH_FAILURES_PER_MINUTE
            })
            .unwrap_or(false)
    }

    fn record_auth_failure(&self, peer: &str, id: &str) {
        let window = (now_micros() / 1_000_000 / 60) as u64;
        let mut failures = self.auth_failures.lock().unwrap();
        if failures.len() > 4096 {
            failures.retain(|_, (start, _)| *start == window);
        }
        let entry = failures
            .entry(Self::auth_failure_key(peer, id))
            .or_insert((window, 0));
        if entry.0 != window {
            *entry = (window, 0);
        }
        entry.1 = entry.1.saturating_add(1);
    }
}

fn credential_matches(record: &StandbyRecord, secret: &str) -> bool {
    match &record.secret_sha256 {
        Some(expected) => {
            let actual = crypto::hex(&crypto::sha256(secret.as_bytes()));
            constant_time_eq(actual.as_bytes(), expected.as_bytes())
        }
        // Certificate-only registration: the fingerprint check is
        // the credential (enforced by the caller).
        None => record.cert_fingerprint.is_some(),
    }
}

/// Pinned-fingerprint check for fence/probe, same rule as the
/// streaming HELLO path: when a fingerprint is pinned, a matching
/// client certificate MUST actually be presented. (Previously a
/// missing certificate passed, so a certificate-only standby —
/// no secret, pin only — could be fenced/probed by anyone who
/// knew its id, with no credential at all.)
fn fingerprint_ok(record: &StandbyRecord, presented: &Option<String>) -> bool {
    match (&record.cert_fingerprint, presented) {
        (Some(expected), Some(actual)) => constant_time_eq(actual.as_bytes(), expected.as_bytes()),
        (Some(_), None) => false,
        (None, _) => true,
    }
}

fn send_error_frame(conn: &mut ConnStream, message: &str) -> std::io::Result<()> {
    let mut w = Writer::new(msg::ERROR);
    w.text(message);
    write_frame(conn, &w.buf)
}

fn io_error(e: std::io::Error) -> VaziError {
    VaziError::new(ErrorCode::Io, format!("replication transport: {e}"))
}

// ---------------------------------------------------------------------------
// Standby side: connect to the primary, apply snapshot + entries.
// ---------------------------------------------------------------------------

enum ClientStream {
    Plain(TcpStream),
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}
impl Read for ClientStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            ClientStream::Plain(s) => s.read(buf),
            ClientStream::Tls(s) => s.read(buf),
        }
    }
}
impl Write for ClientStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            ClientStream::Plain(s) => s.write(buf),
            ClientStream::Tls(s) => s.write(buf),
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            ClientStream::Plain(s) => s.flush(),
            ClientStream::Tls(s) => s.flush(),
        }
    }
}

impl ReplicationRuntime {
    fn start_follower(self: &Arc<Self>, shared: &Arc<Shared>) {
        let runtime = self.clone();
        let shared = shared.clone();
        self.joins.lock().unwrap().push(std::thread::spawn(move || {
            runtime.follower_loop(&shared);
        }));
    }

    fn follower_loop(self: &Arc<Self>, shared: &Arc<Shared>) {
        let mut backoff = Duration::from_millis(200);
        let mut last_failure_audit: Option<Instant> = None;
        while !self.shutdown.load(Ordering::SeqCst) && self.role() == Role::Standby {
            match self.follow_once(shared) {
                Ok(()) => {
                    backoff = Duration::from_millis(200);
                }
                Err(e) => {
                    {
                        let mut state = self.state.lock().unwrap();
                        state.follower_connected = false;
                        state.last_error = Some(e.message.clone());
                    }
                    let due = last_failure_audit
                        .map(|t| t.elapsed() >= Duration::from_secs(10))
                        .unwrap_or(true);
                    if due && self.role() == Role::Standby {
                        last_failure_audit = Some(Instant::now());
                        self.audit(
                            &self.node_id.clone(),
                            "connect",
                            "failure",
                            &format!(
                                "primary={} error={}",
                                self.state
                                    .lock()
                                    .unwrap()
                                    .follow_addr
                                    .clone()
                                    .unwrap_or_else(|| "-".into()),
                                e.message
                            ),
                        );
                    }
                    log(
                        "warn",
                        "replication_follow_failed",
                        &format!(
                            "node={} error=\"{e}\" retry_ms={}",
                            self.node_id,
                            backoff.as_millis()
                        ),
                    );
                }
            }
            // Interruptible backoff.
            let deadline = Instant::now() + backoff;
            while Instant::now() < deadline
                && !self.shutdown.load(Ordering::SeqCst)
                && self.role() == Role::Standby
            {
                std::thread::sleep(Duration::from_millis(25));
            }
            backoff = (backoff * 2).min(Duration::from_secs(5));
        }
        let mut state = self.state.lock().unwrap();
        state.follower_connected = false;
    }

    fn follow_once(self: &Arc<Self>, shared: &Arc<Shared>) -> Result<()> {
        let (addr, databases, resync) = {
            let state = self.state.lock().unwrap();
            (
                state
                    .follow_addr
                    .clone()
                    .ok_or_else(|| VaziError::invalid("standby role without a primary address"))?,
                state.follow_databases.clone(),
                state.resync_pending,
            )
        };
        if databases.is_empty() {
            return Err(VaziError::invalid(
                "standby has no databases to replicate (set replication_databases)",
            ));
        }
        // Ensure local databases exist (extra databases are
        // created on the standby; the primary database must be
        // this server's primary or an extra with the same name).
        for database in &databases {
            self.ensure_local_database(shared, database)?;
        }
        // Bounded connect + I/O: a primary that accepts and then
        // stalls (or never answers the TLS handshake) must not
        // wedge the follower thread forever; the retry loop above
        // reconnects. Heartbeats arrive every 250 ms in steady
        // state, so the read deadline only fires on a dead peer.
        let socket = {
            use std::net::ToSocketAddrs;
            let mut last_err: Option<std::io::Error> = None;
            let mut connected = None;
            for target in addr.to_socket_addrs().map_err(|e| {
                VaziError::new(
                    ErrorCode::Io,
                    format!("cannot resolve replication primary {addr}: {e}"),
                )
            })? {
                match TcpStream::connect_timeout(&target, HANDSHAKE_TIMEOUT) {
                    Ok(stream) => {
                        connected = Some(stream);
                        break;
                    }
                    Err(e) => last_err = Some(e),
                }
            }
            connected.ok_or_else(|| {
                VaziError::new(
                    ErrorCode::Io,
                    format!(
                        "cannot connect to replication primary {addr}: {}",
                        last_err
                            .map(|e| e.to_string())
                            .unwrap_or_else(|| "no address".into())
                    ),
                )
            })?
        };
        let _ = socket.set_nodelay(true);
        let _ = socket.set_read_timeout(Some(FOLLOWER_IO_TIMEOUT));
        let _ = socket.set_write_timeout(Some(FOLLOWER_IO_TIMEOUT));
        *self.follower_socket.lock().unwrap() = socket.try_clone().ok();
        let mut stream = match &self.tls_client {
            Some(client_config) => {
                let server_name = rustls::pki_types::ServerName::try_from(
                    self.tls_server_name.clone(),
                )
                .map_err(|_| {
                    VaziError::invalid(format!(
                        "replication_tls_server_name {:?} is not a valid server name",
                        self.tls_server_name
                    ))
                })?;
                let conn = rustls::ClientConnection::new(client_config.clone(), server_name)
                    .map_err(|e| VaziError::new(ErrorCode::Io, format!("TLS setup failed: {e}")))?;
                let mut tls = rustls::StreamOwned::new(conn, socket);
                tls.conn.complete_io(&mut tls.sock).map_err(|e| {
                    VaziError::new(
                        ErrorCode::Io,
                        format!("TLS handshake with replication primary {addr} failed: {e}"),
                    )
                })?;
                ClientStream::Tls(Box::new(tls))
            }
            None => {
                if self.tls_require {
                    return Err(VaziError::invalid(
                        "replication_tls_require is on but no replication_tls_ca is configured",
                    ));
                }
                ClientStream::Plain(socket)
            }
        };
        // HELLO with applied state per database.
        {
            let mut w = Writer::new(msg::HELLO);
            w.text(&self.node_id)
                .text(self.own_secret.as_deref().unwrap_or(""))
                .u8(if resync { 1 } else { 0 })
                .u32(databases.len() as u32);
            for database in &databases {
                let (applied, _epoch, hash) = self.read_watermark(shared, database);
                let has_base = {
                    let logs = self.logs.lock().unwrap();
                    logs.get(database).map(|l| l.has_base).unwrap_or(false)
                };
                w.text(database)
                    .u64(applied)
                    .text(&crypto::hex(&hash))
                    .u8(if has_base { 1 } else { 0 });
            }
            write_frame(&mut stream, &w.buf).map_err(io_error)?;
        }
        let frame = read_frame(&mut stream)
            .map_err(io_error)?
            .ok_or_else(|| VaziError::new(ErrorCode::Io, "primary closed during HELLO"))?;
        if frame.first() == Some(&msg::ERROR) {
            let mut reader = Reader::new(&frame[1..]);
            let message = reader.text().unwrap_or_else(|_| "rejected".into());
            return Err(VaziError::new(
                ErrorCode::PermissionDenied,
                format!("replication primary {addr} rejected this standby: {message}"),
            ));
        }
        if frame.first() != Some(&msg::HELLO_OK) {
            return Err(VaziError::new(
                ErrorCode::ProtocolError,
                "expected HELLO_OK from replication primary",
            ));
        }
        {
            let mut reader = Reader::new(&frame[1..]);
            let primary_id = reader.text()?;
            let primary_epoch = reader.u64()?;
            let count = reader.u32()? as usize;
            if count > 256 {
                return Err(VaziError::new(
                    ErrorCode::ProtocolError,
                    "HELLO_OK names too many databases",
                ));
            }
            let mut state = self.state.lock().unwrap();
            state.primary_id = Some(primary_id);
            if primary_epoch > state.epoch {
                state.epoch = primary_epoch;
            }
            if primary_epoch > state.timeline_epoch {
                state.timeline_parent_epoch = state.timeline_epoch;
                state.timeline_epoch = primary_epoch;
                state.timeline_forks = Vec::new();
            }
            state.follower_connected = true;
            state.last_error = None;
            for _ in 0..count {
                let name = reader.text()?;
                let seq = reader.u64()?;
                state.primary_seq_known.insert(name, seq);
            }
        }
        self.persist_state();
        self.audit(
            &self.node_id.clone(),
            "connect",
            "success",
            &format!(
                "primary={addr} databases={} epoch={} tls={}",
                databases.join(","),
                self.epoch(),
                self.tls_client.is_some()
            ),
        );
        // Apply loop.
        // (database, epoch, seq, hash, dump bytes) being received.
        #[allow(clippy::type_complexity)]
        let mut snapshot: Option<(String, u64, u64, [u8; 32], Vec<u8>, u64)> = None;
        loop {
            if self.shutdown.load(Ordering::SeqCst) || self.role() != Role::Standby {
                return Ok(());
            }
            if self.state.lock().unwrap().paused {
                // Paused apply: do not read, so entries buffer in
                // the transport and sync acks stop — exactly what
                // an operator pause (or a stalled standby) means
                // to the primary.
                std::thread::sleep(Duration::from_millis(50));
                continue;
            }
            let frame = match read_frame(&mut stream).map_err(io_error)? {
                Some(frame) => frame,
                None => {
                    return Err(VaziError::new(
                        ErrorCode::Io,
                        "replication primary closed the connection",
                    ))
                }
            };
            if frame.is_empty() {
                continue;
            }
            // A frame may have been read just as pause was set:
            // hold it unapplied (and unacked) until resume.
            while self.state.lock().unwrap().paused
                && !self.shutdown.load(Ordering::SeqCst)
                && self.role() == Role::Standby
            {
                std::thread::sleep(Duration::from_millis(50));
            }
            if self.shutdown.load(Ordering::SeqCst) || self.role() != Role::Standby {
                return Ok(());
            }
            match frame[0] {
                msg::ENTRY => {
                    let mut reader = Reader::new(&frame[1..]);
                    let database = reader.text()?;
                    let epoch = reader.u64()?;
                    let seq = reader.u64()?;
                    let ts_micros = reader.i64()?;
                    let hash = parse_hash_hex(&reader.text()?);
                    if !databases.contains(&database) {
                        return Err(VaziError::new(
                            ErrorCode::ProtocolError,
                            format!(
                                "ENTRY for database {database:?} which this standby does not follow"
                            ),
                        ));
                    }
                    let count = reader.u32()? as usize;
                    if count > MAX_ENTRY_COMMANDS {
                        return Err(VaziError::new(
                            ErrorCode::ProtocolError,
                            format!("ENTRY carries {count} commands, over the limit"),
                        ));
                    }
                    // Never pre-allocate from the peer's count.
                    let mut commands = Vec::with_capacity(count.min(1024));
                    let mut entry_bytes = 0usize;
                    for _ in 0..count {
                        let command = reader.bytes()?;
                        entry_bytes = entry_bytes.saturating_add(command.len());
                        if entry_bytes > MAX_ENTRY_BYTES {
                            return Err(VaziError::new(
                                ErrorCode::ProtocolError,
                                "ENTRY payload exceeds the entry size limit",
                            ));
                        }
                        commands.push(command.to_vec());
                    }
                    let entry = Entry {
                        epoch,
                        seq,
                        ts_micros,
                        hash,
                        commands,
                    };
                    self.apply_entry(shared, &database, &entry)?;
                    self.send_ack(&mut stream, &database, seq)?;
                }
                msg::SNAPSHOT_BEGIN => {
                    let mut reader = Reader::new(&frame[1..]);
                    let database = reader.text()?;
                    let epoch = reader.u64()?;
                    let seq = reader.u64()?;
                    let hash = parse_hash_hex(&reader.text()?);
                    let total = reader.u64()?;
                    if !databases.contains(&database) {
                        return Err(VaziError::new(
                            ErrorCode::ProtocolError,
                            format!(
                                "SNAPSHOT for database {database:?} which this standby does not follow"
                            ),
                        ));
                    }
                    if total > MAX_SNAPSHOT_BYTES {
                        return Err(VaziError::new(
                            ErrorCode::ProtocolError,
                            format!(
                                "snapshot declares {total} bytes, over the {MAX_SNAPSHOT_BYTES}-byte limit"
                            ),
                        ));
                    }
                    if snapshot.is_some() {
                        return Err(VaziError::new(
                            ErrorCode::ProtocolError,
                            "SNAPSHOT_BEGIN while a snapshot is already in flight",
                        ));
                    }
                    // Reserve a bounded prefix only; growth is
                    // checked against the declared total per chunk.
                    let reserve = (total as usize).min(64 * 1024 * 1024);
                    snapshot = Some((
                        database,
                        epoch,
                        seq,
                        hash,
                        Vec::with_capacity(reserve),
                        total,
                    ));
                }
                msg::SNAPSHOT_CHUNK => {
                    let mut reader = Reader::new(&frame[1..]);
                    let database = reader.text()?;
                    let chunk = reader.bytes()?;
                    let Some((snap_db, _, _, _, data, total)) = &mut snapshot else {
                        return Err(VaziError::new(
                            ErrorCode::ProtocolError,
                            "SNAPSHOT_CHUNK without SNAPSHOT_BEGIN",
                        ));
                    };
                    if *snap_db != database {
                        return Err(VaziError::new(
                            ErrorCode::ProtocolError,
                            "SNAPSHOT_CHUNK database does not match SNAPSHOT_BEGIN",
                        ));
                    }
                    if data.len() as u64 + chunk.len() as u64 > *total {
                        return Err(VaziError::new(
                            ErrorCode::ProtocolError,
                            "snapshot chunks exceed the declared total size",
                        ));
                    }
                    data.extend_from_slice(chunk);
                }
                msg::SNAPSHOT_END => {
                    let mut reader = Reader::new(&frame[1..]);
                    let database = reader.text()?;
                    let seq = reader.u64()?;
                    let Some((snap_db, epoch, snap_seq, hash, data, total)) = snapshot.take()
                    else {
                        return Err(VaziError::new(
                            ErrorCode::ProtocolError,
                            "SNAPSHOT_END without SNAPSHOT_BEGIN",
                        ));
                    };
                    if snap_db != database || snap_seq != seq || data.len() as u64 != total {
                        return Err(VaziError::new(
                            ErrorCode::ProtocolError,
                            "snapshot begin/end mismatch (database, seq or byte total)",
                        ));
                    }
                    let dump = String::from_utf8(data).map_err(|_| {
                        VaziError::new(ErrorCode::ProtocolError, "snapshot dump is not UTF-8")
                    })?;
                    self.install_snapshot(shared, &database, epoch, seq, hash, &dump, resync)?;
                    if resync {
                        self.state.lock().unwrap().resync_pending = false;
                        self.persist_state();
                    }
                    self.send_ack(&mut stream, &database, seq)?;
                }
                msg::HEARTBEAT => {
                    let mut reader = Reader::new(&frame[1..]);
                    let _ts = reader.i64()?;
                    let count = reader.u32()? as usize;
                    if count > 256 {
                        return Err(VaziError::new(
                            ErrorCode::ProtocolError,
                            "HEARTBEAT names too many databases",
                        ));
                    }
                    let mut names = Vec::new();
                    {
                        let mut state = self.state.lock().unwrap();
                        for _ in 0..count {
                            let name = reader.text()?;
                            let seq = reader.u64()?;
                            state.primary_seq_known.insert(name.clone(), seq);
                            names.push(name);
                        }
                    }
                    // WP-5: standby-side log pruning opportunity
                    // (its own registry is usually empty, so the
                    // retention bound applies; batched inside).
                    for name in &names {
                        self.prune_log(name);
                    }
                }
                msg::ERROR => {
                    let mut reader = Reader::new(&frame[1..]);
                    let message = reader.text().unwrap_or_else(|_| "error".into());
                    return Err(VaziError::new(
                        ErrorCode::Io,
                        format!("replication primary error: {message}"),
                    ));
                }
                other => {
                    return Err(VaziError::new(
                        ErrorCode::ProtocolError,
                        format!("unknown replication message type {other}"),
                    ))
                }
            }
        }
    }

    fn send_ack(&self, stream: &mut ClientStream, database: &str, seq: u64) -> Result<()> {
        let mut w = Writer::new(msg::ACK);
        w.text(database).u64(seq);
        write_frame(stream, &w.buf).map_err(io_error)
    }

    fn ensure_local_database(&self, shared: &Shared, database: &str) -> Result<()> {
        if shared.db_named(Some(database)).is_ok() {
            return Ok(());
        }
        // Extra database replicated from the primary: create it
        // locally (same name). In consensus mode extra databases
        // are refused by the registry, and replication+consensus
        // is refused at startup, so this cannot diverge silently.
        shared.databases.create(database).map(|_| ()).map_err(|e| {
            VaziError::new(
                e.code,
                format!(
                    "cannot create local database {database:?} for replication: {}",
                    e.message
                ),
            )
        })?;
        self.audit(
            &self.node_id.clone(),
            "database_created",
            "success",
            &format!("database={database} reason=replication_target"),
        );
        Ok(())
    }

    /// Apply one streamed entry and record it in the local log
    /// (so this node can serve catch-up after promotion).
    fn apply_entry(&self, shared: &Shared, database: &str, entry: &Entry) -> Result<()> {
        let (applied, _, applied_hash) = self.read_watermark(shared, database);
        if entry.seq <= applied {
            return Ok(()); // duplicate after reconnect: idempotent
        }
        if entry.seq != applied + 1 {
            return Err(VaziError::new(
                ErrorCode::ProtocolError,
                format!(
                    "replication gap for database {database:?}: applied {applied}, received {}",
                    entry.seq
                ),
            ));
        }
        // WP-5: verify the hash chain against the applied head
        // before applying. An entry from a divergent timeline
        // (e.g. an old primary that kept writing after promotion)
        // fails here and is rejected, never silently merged.
        let computed = hash_entry(&applied_hash, entry.epoch, entry.seq, &entry.commands);
        if computed != entry.hash {
            self.audit(
                &self.node_id.clone(),
                "apply",
                "rejected",
                &format!(
                    "database={database} seq={} epoch={} reason=hash_chain_mismatch applied_lsn={applied}",
                    entry.seq, entry.epoch
                ),
            );
            return Err(VaziError::new(
                ErrorCode::ProtocolError,
                format!(
                    "replication entry {} for database {database:?} does not chain onto applied LSN {applied} (divergent timeline); refusing to apply — explicit resync required",
                    entry.seq
                ),
            ));
        }
        self.apply_entry_local(shared, database, entry, true)?;
        // Record in the local log file (replace any reserved tail
        // with the same sequence from a previous life).
        {
            let mut logs = self.db_log(database);
            let log = logs.get_mut(database).unwrap();
            if log.entries.last().map(|e| e.seq) == Some(entry.seq) {
                log.entries.pop();
                let path = self.log_path(database);
                let mut data = Vec::new();
                for existing in &log.entries {
                    let payload = encode_log_entry(existing);
                    data.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                    data.extend_from_slice(&payload);
                }
                let _ = write_file_atomic(&path, &data);
            }
        }
        let (seq, hash) = self.append_log_entry_with(database, entry)?;
        debug_assert_eq!(seq, entry.seq);
        debug_assert_eq!(hash, entry.hash);
        self.mark_committed(database, entry.seq, entry.hash);
        {
            let mut state = self.state.lock().unwrap();
            state.last_apply_at = Some(Instant::now());
            let known = state
                .primary_seq_known
                .entry(database.to_string())
                .or_insert(0);
            if entry.seq > *known {
                *known = entry.seq;
            }
        }
        Ok(())
    }

    fn append_log_entry_with(&self, database: &str, entry: &Entry) -> Result<(u64, [u8; 32])> {
        let mut logs = self.db_log(database);
        let log = logs.get_mut(database).unwrap();
        let payload = encode_log_entry(entry);
        let path = self.log_path(database);
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        file.write_all(&(payload.len() as u32).to_be_bytes())?;
        file.write_all(&payload)?;
        file.sync_all()?;
        log.entries.push(entry.clone());
        Ok((entry.seq, entry.hash))
    }

    /// Execute an entry's commands + watermark advance in one
    /// local transaction. `verify` re-checks determinism rules.
    fn apply_entry_local(
        &self,
        shared: &Shared,
        database: &str,
        entry: &Entry,
        verify: bool,
    ) -> Result<()> {
        self.ensure_local_database(shared, database)?;
        self.ensure_watermark(shared, database)?;
        let db = shared.db_named(Some(database))?;
        let mut session = db.session();
        let outcome = (|| -> Result<()> {
            session.execute("BEGIN", &[])?;
            for command in &entry.commands {
                let decoded = decode_command(command).map_err(VaziError::invalid)?;
                if verify {
                    validate_write(&decoded.sql).map_err(VaziError::invalid)?;
                }
                if let Some(actor) = &decoded.actor {
                    session.set_identity(actor, decoded.actor_is_admin);
                } else {
                    session.set_identity("vazi-replication", true);
                }
                session.execute(&decoded.sql, &decoded.params)?;
            }
            session.set_identity("vazi-replication", true);
            session.execute(
                &Self::watermark_update_sql(entry.seq, entry.epoch, &entry.hash),
                &[],
            )?;
            session.execute("COMMIT", &[])?;
            Ok(())
        })();
        if outcome.is_err() {
            let _ = session.execute("ROLLBACK", &[]);
        }
        session.disconnect();
        outcome.map_err(|e| {
            self.audit(
                &self.node_id.clone(),
                "apply",
                "failure",
                &format!(
                    "database={database} seq={} epoch={} error={}",
                    entry.seq, entry.epoch, e.message
                ),
            );
            VaziError::new(
                e.code,
                format!(
                    "replication apply failed for database {database:?} seq {}: {}",
                    entry.seq, e.message
                ),
            )
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn install_snapshot(
        &self,
        shared: &Shared,
        database: &str,
        epoch: u64,
        seq: u64,
        hash: [u8; 32],
        dump: &str,
        resync: bool,
    ) -> Result<()> {
        self.ensure_local_database(shared, database)?;
        let db = shared.db_named(Some(database))?;
        let catalog = db.catalog_snapshot();
        let user_tables: Vec<String> = catalog
            .tables
            .iter()
            .map(|t| t.name.clone())
            .filter(|name| name != WATERMARK_TABLE)
            .collect();
        if !user_tables.is_empty() || !catalog.views.is_empty() {
            if !resync {
                return Err(VaziError::invalid(format!(
                    "snapshot for database {database:?} cannot install: local database is not empty ({} table(s)) and this is not an explicit resync; start from a fresh data directory or rejoin with resync=true",
                    user_tables.len()
                )));
            }
            // Explicit resync: wipe local objects, then restore.
            let mut session = db.session();
            session.set_identity("vazi-replication", true);
            for view in &catalog.views {
                let _ = session.execute(&format!("DROP VIEW IF EXISTS \"{}\"", view.name), &[]);
            }
            let mut remaining = user_tables.clone();
            for _ in 0..remaining.len() + 2 {
                if remaining.is_empty() {
                    break;
                }
                let mut next = Vec::new();
                for table in remaining {
                    if session
                        .execute(&format!("DROP TABLE IF EXISTS \"{table}\""), &[])
                        .is_err()
                    {
                        next.push(table);
                    }
                }
                remaining = next;
            }
            let _ = session.execute(&format!("DROP TABLE IF EXISTS {WATERMARK_TABLE}"), &[]);
            for sequence in &catalog.sequences {
                let _ = session.execute(
                    &format!("DROP SEQUENCE IF EXISTS \"{}\"", sequence.name),
                    &[],
                );
            }
            session.disconnect();
            let catalog = db.catalog_snapshot();
            let left: Vec<String> = catalog
                .tables
                .iter()
                .map(|t| t.name.clone())
                .filter(|name| name != WATERMARK_TABLE)
                .collect();
            if !left.is_empty() {
                return Err(VaziError::invalid(format!(
                    "resync wipe of database {database:?} left table(s) {}; manual cleanup required",
                    left.join(",")
                )));
            }
        }
        // Restore + watermark publish in ONE transaction. The
        // dump carries the primary's own watermark row, whose
        // applied_seq must not become visible before the data it
        // claims is actually installed; setting the watermark to
        // this snapshot's (seq, epoch, hash) inside the restore
        // transaction makes data and applied LSN appear atomically
        // at commit. It also replaces the old post-restore
        // ensure_watermark + update sessions (extra DDL/audit/fsync
        // round-trips after the data was already visible, which
        // raced readers polling applied_lsn/audit).
        let watermark_sql = Self::watermark_update_sql(seq, epoch, &hash);
        db.restore_logical_dump_with(dump, |session| {
            session.set_identity("vazi-replication", true);
            session.execute(
                &format!(
                    "CREATE TABLE IF NOT EXISTS {WATERMARK_TABLE} \
                     (id BIGINT PRIMARY KEY, applied_seq BIGINT NOT NULL, \
                      epoch BIGINT NOT NULL, hash TEXT NOT NULL)"
                ),
                &[],
            )?;
            session.execute(
                &format!(
                    "INSERT INTO {WATERMARK_TABLE} VALUES (1, 0, 0, '') \
                     ON CONFLICT (id) DO NOTHING"
                ),
                &[],
            )?;
            session.execute(&watermark_sql, &[])?;
            Ok(())
        })?;
        self.watermark_ready
            .lock()
            .unwrap()
            .insert(database.to_string());
        // Reset the local log to the snapshot base.
        {
            let mut logs = self.db_log(database);
            let log = logs.get_mut(database).unwrap();
            log.base_seq = seq;
            log.base_hash = hash;
            log.has_base = true;
            log.entries.clear();
            log.committed_seq = seq;
            log.applied_seq = seq;
            log.applied_hash = hash;
            self.persist_base(database, log);
        }
        let _ = write_file_atomic(&self.log_path(database), &[]);
        self.notify_all();
        self.audit(
            &self.node_id.clone(),
            "snapshot_installed",
            "success",
            &format!(
                "database={database} seq={seq} epoch={epoch} bytes={} resync={resync}",
                dump.len()
            ),
        );
        log(
            "info",
            "replication_snapshot_installed",
            &format!("database={database} seq={seq} epoch={epoch}"),
        );
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Client write path (primary) / read-only enforcement (standby)
// ---------------------------------------------------------------------------

impl ReplicationRuntime {
    pub(crate) fn execute_replicated(
        &self,
        shared: &Shared,
        session: &mut Session,
        router: &mut RouterState,
        sql: &str,
        params: &[Value],
    ) -> Result<QueryResult> {
        let statements = split_statements(sql)?;
        let mut last = QueryResult::default();
        for statement_sql in &statements {
            last = self.execute_one(shared, session, router, statement_sql, params)?;
        }
        Ok(last)
    }

    fn database_of(&self, shared: &Shared, router: &RouterState) -> String {
        router
            .database()
            .map(|name| name.to_string())
            .unwrap_or_else(|| shared.databases.primary_name().to_string())
    }

    fn execute_one(
        &self,
        shared: &Shared,
        session: &mut Session,
        router: &mut RouterState,
        sql: &str,
        params: &[Value],
    ) -> Result<QueryResult> {
        crate::check_role(router.role(), sql)?;
        let parsed = vazi_sql::parse_all(sql)?;
        let stmt = &parsed[0];
        let class = classify(stmt, router);
        if let Some(buffer) = &router.repl_buffer {
            if buffer.failed
                && !matches!(
                    class,
                    Class::Commit | Class::Rollback | Class::RollbackToSavepoint(_)
                )
            {
                return Err(VaziError::new(
                    ErrorCode::SerializationFailure,
                    "current transaction is aborted, commands ignored until end of transaction block",
                ));
            }
        }
        match class {
            Class::Reject(message) => Err(VaziError::new(
                ErrorCode::NotImplemented,
                format!("{message} (replication mode)"),
            )),
            Class::Begin => {
                if router.repl_buffer.is_some() || session.in_transaction() {
                    return Ok(QueryResult {
                        message: "WARNING: there is already a transaction in progress".into(),
                        ..Default::default()
                    });
                }
                let database = self.database_of(shared, router);
                if self.role() == Role::Primary {
                    self.ensure_watermark(shared, &database)?;
                }
                let result = session.execute(sql, &[])?;
                router.repl_buffer = Some(ReplTxnBuffer {
                    commands: Vec::new(),
                    savepoints: Vec::new(),
                    failed: false,
                    implicit: false,
                });
                Ok(result)
            }
            Class::Commit => self.commit_buffered(shared, session, router),
            Class::Rollback => {
                router.repl_buffer = None;
                session.execute("ROLLBACK", &[])
            }
            Class::Savepoint(name) => {
                let result = session.execute(sql, params)?;
                if let Some(buffer) = &mut router.repl_buffer {
                    buffer.savepoints.push((name, buffer.commands.len()));
                }
                Ok(result)
            }
            Class::ReleaseSavepoint(name) => {
                let result = session.execute(sql, params)?;
                if let Some(buffer) = &mut router.repl_buffer {
                    if let Some(pos) = buffer
                        .savepoints
                        .iter()
                        .rposition(|(n, _)| n.eq_ignore_ascii_case(&name))
                    {
                        buffer.savepoints.truncate(pos);
                    }
                }
                Ok(result)
            }
            Class::RollbackToSavepoint(name) => {
                let result = session.execute(sql, params)?;
                if let Some(buffer) = &mut router.repl_buffer {
                    if let Some(pos) = buffer
                        .savepoints
                        .iter()
                        .rposition(|(n, _)| n.eq_ignore_ascii_case(&name))
                    {
                        let len = buffer.savepoints[pos].1;
                        buffer.commands.truncate(len);
                        buffer.savepoints.truncate(pos + 1);
                    }
                    buffer.failed = false;
                }
                Ok(result)
            }
            Class::Read => session.execute(sql, params),
            Class::Local { .. } => {
                let result = session.execute(sql, params);
                if result.is_ok() {
                    router.note_local_statement(stmt);
                }
                result
            }
            Class::Write { ddl } => self.execute_write(shared, session, router, sql, params, ddl),
        }
    }

    fn reject_write_if_not_primary(&self, database: &str) -> Result<()> {
        match self.role() {
            Role::Primary => Ok(()),
            Role::Standby => Err(VaziError::new(
                ErrorCode::PermissionDenied,
                format!(
                    "this node is a read-only replication standby (database {database:?}); writes go to the primary, reads are served locally"
                ),
            )),
            Role::Fenced => Err(VaziError::new(
                ErrorCode::PermissionDenied,
                format!(
                    "this node was fenced at epoch {} by a promoted standby; writes are rejected until it rejoins as a standby",
                    self.epoch()
                ),
            )),
            Role::Standalone => Ok(()),
        }
    }

    fn encode_write(&self, router: &RouterState, sql: &str, params: &[Value]) -> Result<Vec<u8>> {
        if sql.to_ascii_lowercase().contains(WATERMARK_TABLE) {
            return Err(VaziError::invalid(format!(
                "{WATERMARK_TABLE} is reserved for replication"
            )));
        }
        validate_write(sql).map_err(|message| {
            VaziError::invalid(format!(
                "{message} (replication mode: writes must be deterministic so standbys apply identically)"
            ))
        })?;
        if router.has_temp_tables() {
            // Same rule as consensus: a replicated write may not
            // reference session TEMP tables.
            let lower = sql.to_ascii_lowercase();
            if let Some(temp) = router
                .temp_table_names()
                .into_iter()
                .find(|temp| lower.contains(temp.as_str()))
            {
                return Err(VaziError::invalid(format!(
                    "replicated write references TEMP table {temp:?}, which exists only in this session on this node"
                )));
            }
        }
        let encoded = encode_command(sql, params, router.actor());
        if encoded.len() > MAX_ENTRY_BYTES {
            return Err(VaziError::new(
                ErrorCode::PayloadTooLarge,
                format!(
                    "encoded replication command is {} bytes, over the {MAX_ENTRY_BYTES}-byte limit; split the write",
                    encoded.len()
                ),
            ));
        }
        Ok(encoded)
    }

    fn execute_write(
        &self,
        shared: &Shared,
        session: &mut Session,
        router: &mut RouterState,
        sql: &str,
        params: &[Value],
        ddl: bool,
    ) -> Result<QueryResult> {
        let database = self.database_of(shared, router);
        self.reject_write_if_not_primary(&database)?;
        let encoded = self.encode_write(router, sql, params)?;
        if session.in_transaction() {
            // Explicit (or PG implicit) transaction: execute
            // locally for real results, buffer for one atomic
            // replication entry at COMMIT.
            if router.repl_buffer.is_none() {
                router.repl_buffer = Some(ReplTxnBuffer {
                    commands: Vec::new(),
                    savepoints: Vec::new(),
                    failed: false,
                    implicit: true,
                });
            }
            return match session.execute(sql, params) {
                Ok(result) => {
                    if let Some(buffer) = &mut router.repl_buffer {
                        buffer.commands.push(encoded);
                    }
                    Ok(result)
                }
                Err(e) => {
                    if let Some(buffer) = &mut router.repl_buffer {
                        buffer.failed = true;
                    }
                    Err(e)
                }
            };
        }
        // Autocommit: serialize per database so log order is
        // commit order, execute inside a local transaction, log
        // (fsync) before commit, then wait for sync acks before
        // acknowledging the client.
        self.precheck_sync(&database)?;
        self.ensure_watermark(shared, &database)?;
        let write_lock = self.write_lock(&database);
        let _guard = write_lock.lock().unwrap();
        // Re-check under the lock: a fence/promotion may have
        // landed while waiting.
        self.reject_write_if_not_primary(&database)?;
        session.execute("BEGIN", &[])?;
        let result = match session.execute(sql, params) {
            Ok(result) => result,
            Err(e) => {
                let _ = session.execute("ROLLBACK", &[]);
                return Err(e);
            }
        };
        let (seq, hash) = match self.append_log_entry(&database, self.epoch(), vec![encoded]) {
            Ok(values) => values,
            Err(e) => {
                let _ = session.execute("ROLLBACK", &[]);
                return Err(e);
            }
        };
        let epoch = self.epoch();
        let commit = Self::with_replication_identity(session, |session| {
            session.execute(&Self::watermark_update_sql(seq, epoch, &hash), &[])
        })
        .and_then(|_| session.execute("COMMIT", &[]).map(|_| ()));
        if let Err(e) = commit {
            let _ = session.execute("ROLLBACK", &[]);
            self.truncate_log_tail(&database, seq);
            return Err(e);
        }
        self.mark_committed(&database, seq, hash);
        self.wait_sync_acks(&database, seq)?;
        if ddl && router.revision().is_none() {
            // Schema head advanced; re-pin this session (explicitly
            // pinned sessions keep their pin), as in consensus mode.
            if let Ok(fresh) = shared.open_session_as_on(
                router.database(),
                router.client_name(),
                None,
                router.allow_retired(),
                router.identity(),
            ) {
                session.disconnect();
                *session = fresh;
                router.clear_temp_tables();
            }
        }
        Ok(result)
    }

    fn commit_buffered(
        &self,
        shared: &Shared,
        session: &mut Session,
        router: &mut RouterState,
    ) -> Result<QueryResult> {
        let Some(buffer) = router.repl_buffer.take() else {
            // COMMIT with no buffered transaction (read-only or
            // direct BEGIN): local commit. Writes inside a direct
            // transaction are buffered by execute_write, so an
            // unbuffered commit carries no writes.
            return session.execute("COMMIT", &[]);
        };
        if buffer.failed {
            let _ = session.execute("ROLLBACK", &[]);
            return Ok(QueryResult {
                message: "ROLLBACK".into(),
                ..Default::default()
            });
        }
        if buffer.commands.is_empty() {
            return session.execute("COMMIT", &[]);
        }
        let database = self.database_of(shared, router);
        self.reject_write_if_not_primary(&database)?;
        let total: usize = buffer.commands.iter().map(|c| c.len()).sum();
        if total > MAX_ENTRY_BYTES {
            let _ = session.execute("ROLLBACK", &[]);
            return Err(VaziError::new(
                ErrorCode::PayloadTooLarge,
                format!(
                    "buffered transaction encodes to {total} bytes, over the {MAX_ENTRY_BYTES}-byte replication limit; transaction rolled back, split it"
                ),
            ));
        }
        self.precheck_sync(&database)?;
        let write_lock = self.write_lock(&database);
        let _guard = write_lock.lock().unwrap();
        self.reject_write_if_not_primary(&database)?;
        let (seq, hash) =
            match self.append_log_entry(&database, self.epoch(), buffer.commands.clone()) {
                Ok(values) => values,
                Err(e) => {
                    let _ = session.execute("ROLLBACK", &[]);
                    return Err(e);
                }
            };
        let epoch = self.epoch();
        let commit = Self::with_replication_identity(session, |session| {
            session.execute(&Self::watermark_update_sql(seq, epoch, &hash), &[])
        })
        .and_then(|_| session.execute("COMMIT", &[]));
        let result = match commit {
            Ok(result) => result,
            Err(e) => {
                let _ = session.execute("ROLLBACK", &[]);
                self.truncate_log_tail(&database, seq);
                return Err(e);
            }
        };
        if result.message.starts_with("ROLLBACK") {
            // Doomed transaction committed as rollback: the entry
            // must not replicate.
            self.truncate_log_tail(&database, seq);
            return Ok(result);
        }
        self.mark_committed(&database, seq, hash);
        self.wait_sync_acks(&database, seq)?;
        Ok(result)
    }

    pub(crate) fn begin_implicit(
        &self,
        shared: &Shared,
        session: &mut Session,
        router: &mut RouterState,
    ) -> Result<()> {
        if router.repl_buffer.is_some() || session.in_transaction() {
            return Ok(());
        }
        if self.role() == Role::Primary {
            let database = self.database_of(shared, router);
            self.ensure_watermark(shared, &database)?;
        }
        session.execute("BEGIN", &[])?;
        router.repl_buffer = Some(ReplTxnBuffer {
            commands: Vec::new(),
            savepoints: Vec::new(),
            failed: false,
            implicit: true,
        });
        Ok(())
    }

    pub(crate) fn end_implicit(
        &self,
        shared: &Shared,
        session: &mut Session,
        router: &mut RouterState,
        failed: bool,
    ) -> Result<Option<QueryResult>> {
        match &router.repl_buffer {
            Some(buffer) if buffer.implicit => {}
            _ => return Ok(None),
        }
        if failed {
            if let Some(buffer) = &mut router.repl_buffer {
                buffer.failed = true;
            }
        }
        self.commit_buffered(shared, session, router).map(Some)
    }

    fn sync_standbys_for(&self, database: &str) -> Vec<String> {
        let registry = self.registry.lock().unwrap();
        let mut ids: Vec<String> = registry
            .values()
            .filter(|record| {
                record.mode == StandbyMode::Sync && record.databases.iter().any(|db| db == database)
            })
            .map(|record| record.id.clone())
            .collect();
        ids.sort();
        ids
    }

    /// Before executing a write: every sync standby registered
    /// for the database must be connected (fail policy) or we
    /// wait for it to connect (block policy). This is what makes
    /// "standby down" a clean rejection instead of a committed
    /// write the client hears failed.
    fn precheck_sync(&self, database: &str) -> Result<()> {
        let sync_ids = self.sync_standbys_for(database);
        if sync_ids.is_empty() {
            return Ok(());
        }
        let deadline = Instant::now() + self.sync_timeout;
        loop {
            let missing: Vec<String> = {
                let conns = self.conns.lock().unwrap();
                sync_ids
                    .iter()
                    .filter(|id| !conns.get(*id).map(|state| state.connected).unwrap_or(false))
                    .cloned()
                    .collect()
            };
            if missing.is_empty() {
                return Ok(());
            }
            if self.shutdown.load(Ordering::SeqCst) {
                return Err(VaziError::new(ErrorCode::Io, "server is shutting down"));
            }
            if !self.sync_block && Instant::now() >= deadline {
                self.audit(
                    &self.node_id.clone(),
                    "sync_ack",
                    "failure",
                    &format!(
                        "database={database} reason=sync_standby_not_connected standbys={} epoch={}",
                        missing.join(","),
                        self.epoch()
                    ),
                );
                return Err(VaziError::new(
                    ErrorCode::Io,
                    format!(
                        "synchronous standby {} is not connected; write to database {database:?} was NOT executed (sync_policy=fail). Reconnect the standby, unregister it, or set replication_sync_policy=block to wait",
                        missing.join(", ")
                    ),
                ));
            }
            self.wait_notify(Duration::from_millis(50));
        }
    }

    /// After local commit: acknowledge the client only once every
    /// sync standby confirmed applying `seq`.
    fn wait_sync_acks(&self, database: &str, seq: u64) -> Result<()> {
        let sync_ids = self.sync_standbys_for(database);
        if sync_ids.is_empty() {
            return Ok(());
        }
        let deadline = Instant::now() + self.sync_timeout;
        loop {
            let pending: Vec<String> = {
                let conns = self.conns.lock().unwrap();
                sync_ids
                    .iter()
                    .filter(|id| {
                        conns
                            .get(*id)
                            .and_then(|state| state.acked.get(database).copied())
                            .unwrap_or(0)
                            < seq
                    })
                    .cloned()
                    .collect()
            };
            if pending.is_empty() {
                return Ok(());
            }
            if self.shutdown.load(Ordering::SeqCst) {
                return Err(VaziError::new(ErrorCode::Io, "server is shutting down"));
            }
            if !self.sync_block && Instant::now() >= deadline {
                self.audit(
                    &self.node_id.clone(),
                    "sync_ack",
                    "failure",
                    &format!(
                        "database={database} seq={seq} reason=sync_ack_timeout standbys={} epoch={}",
                        pending.join(","),
                        self.epoch()
                    ),
                );
                return Err(VaziError::new(
                    ErrorCode::Io,
                    format!(
                        "synchronous standby {} did not confirm applying sequence {seq} of database {database:?} within {}ms; the transaction IS committed on this primary and will reach the standby, but it was not acknowledged as synchronous — check the standby before retrying a non-idempotent write",
                        pending.join(", "),
                        self.sync_timeout.as_millis()
                    ),
                ));
            }
            self.wait_notify(Duration::from_millis(25));
        }
    }
}

// ---------------------------------------------------------------------------
// Admin operations + status
// ---------------------------------------------------------------------------

impl ReplicationRuntime {
    fn require_enabled(&self) -> Result<()> {
        if self.enabled {
            Ok(())
        } else {
            Err(VaziError::invalid(
                "replication is not configured on this server (set replication_port + replication_id for a primary, or replication_primary + replication_id + replication_databases for a standby)",
            ))
        }
    }

    /// Register (or replace) a standby identity. Returns the
    /// record and, when the admin did not supply a secret and no
    /// certificate fingerprint pins the identity, a generated
    /// secret shown exactly once in the response.
    pub fn register_standby(
        &self,
        actor: &str,
        id: &str,
        databases: Vec<String>,
        mode: StandbyMode,
        secret: Option<&str>,
        cert_fingerprint: Option<&str>,
    ) -> Result<(StandbyRecord, Option<String>)> {
        self.require_enabled()?;
        if !valid_id(id) {
            return Err(VaziError::invalid(format!(
                "standby id {id:?} is invalid (letters/digits/_/-/. , max 64)"
            )));
        }
        if id == self.node_id {
            return Err(VaziError::invalid(
                "standby id must differ from this node's replication_id",
            ));
        }
        if databases.is_empty() {
            return Err(VaziError::invalid(
                "standby registration needs at least one database it may replicate",
            ));
        }
        for database in &databases {
            crate::multidb::validate_database_name(database).or_else(|_| {
                // The primary database name may not satisfy the
                // extra-database naming rules; accept it as-is.
                if self
                    .shared()
                    .map(|shared| shared.databases.primary_name() == database)
                    .unwrap_or(false)
                {
                    Ok(())
                } else {
                    Err(VaziError::invalid(format!(
                        "invalid database name {database:?} in standby registration"
                    )))
                }
            })?;
        }
        let fingerprint = cert_fingerprint.map(|value| value.to_ascii_lowercase());
        if let Some(fingerprint) = &fingerprint {
            if fingerprint.len() != 64 || !fingerprint.chars().all(|c| c.is_ascii_hexdigit()) {
                return Err(VaziError::invalid(
                    "cert_fingerprint must be a SHA-256 hex fingerprint (64 hex characters)",
                ));
            }
        }
        // Operator-supplied secrets get the same floor as the
        // consensus shared secret: the credential check is a fast
        // SHA-256 compare behind a failure rate limit, so a short
        // secret is guessable. Generated secrets are 24 random
        // bytes (48 hex chars).
        if let Some(secret) = secret {
            if !secret.is_empty() && secret.chars().count() < 16 {
                return Err(VaziError::invalid(
                    "standby secret must be at least 16 characters (or omit it to generate one)",
                ));
            }
        }
        let (secret_hash, generated) = match secret {
            Some(secret) if !secret.is_empty() => {
                (Some(crypto::hex(&crypto::sha256(secret.as_bytes()))), None)
            }
            _ if fingerprint.is_some() => (None, None),
            _ => {
                // Generated standby secret: OS RNG only, fail
                // closed (never the predictable xorshift fallback).
                let bytes = crypto::try_random_bytes(24).ok_or_else(|| {
                    VaziError::internal("OS RNG unavailable; refusing to generate a standby secret")
                })?;
                let generated = crypto::hex(&bytes);
                (
                    Some(crypto::hex(&crypto::sha256(generated.as_bytes()))),
                    Some(generated),
                )
            }
        };
        let record = StandbyRecord {
            id: id.to_string(),
            mode,
            databases: databases.clone(),
            secret_sha256: secret_hash,
            cert_fingerprint: fingerprint,
        };
        self.registry
            .lock()
            .unwrap()
            .insert(id.to_string(), record.clone());
        self.persist_registry()?;
        self.audit(
            actor,
            "register",
            "success",
            &format!(
                "standby={id} mode={} databases={} cert_pinned={} epoch={}",
                mode.as_str(),
                databases.join(","),
                record.cert_fingerprint.is_some(),
                self.epoch()
            ),
        );
        Ok((record, generated))
    }

    pub fn unregister_standby(&self, actor: &str, id: &str) -> Result<bool> {
        self.require_enabled()?;
        let removed_record = self.registry.lock().unwrap().remove(id);
        let removed = removed_record.is_some();
        if let Some(record) = removed_record {
            self.persist_registry()?;
            self.notify_all();
            self.audit(
                actor,
                "unregister",
                "success",
                &format!("standby={id} epoch={}", self.epoch()),
            );
            // WP-5: unregistering is the operator action that lets
            // pruning move past a dead standby's last ack. If it
            // ever returns behind the new base it must explicitly
            // snapshot-resync (rejoin resync=true).
            for database in &record.databases {
                self.prune_log(database);
            }
        }
        Ok(removed)
    }

    pub fn list_standbys(&self) -> Vec<StandbyRecord> {
        let registry = self.registry.lock().unwrap();
        let mut records: Vec<StandbyRecord> = registry.values().cloned().collect();
        records.sort_by(|a, b| a.id.cmp(&b.id));
        records
    }

    pub fn set_paused(&self, actor: &str, paused: bool) -> Result<()> {
        self.require_enabled()?;
        self.state.lock().unwrap().paused = paused;
        self.persist_state();
        self.audit(
            actor,
            if paused { "pause" } else { "resume" },
            "success",
            &format!("node={} epoch={}", self.node_id, self.epoch()),
        );
        Ok(())
    }

    /// Manual promotion: standby (or fenced former primary)
    /// becomes primary at a new epoch/timeline, starts the
    /// replication listener, and fences the old primary (best
    /// effort). WP-5 safety checks run first (see module doc):
    /// a lagging, paused or divergent standby is refused.
    pub fn promote(self: &Arc<Self>, actor: &str, port: Option<u16>) -> Result<Json> {
        self.promote_inner(actor, port, false)
    }

    /// Promotion with the lag/paused refusal overridden, for
    /// disaster recovery where the operator explicitly accepts
    /// losing entries this standby never applied. Divergence
    /// (hash-chain mismatch / ahead of a reachable old primary)
    /// is still refused. Exposed on the HTTP admin promote route
    /// as `{"force": true}` (admin-only, audited).
    pub fn promote_with_force(
        self: &Arc<Self>,
        actor: &str,
        port: Option<u16>,
        force: bool,
    ) -> Result<Json> {
        self.promote_inner(actor, port, force)
    }

    fn promote_inner(
        self: &Arc<Self>,
        actor: &str,
        port: Option<u16>,
        force: bool,
    ) -> Result<Json> {
        self.require_enabled()?;
        let shared = self.shared().ok_or_else(|| {
            VaziError::internal("replication runtime is not attached to a server")
        })?;
        let (old_role, old_primary_addr, old_epoch, paused, primary_seq_known, follow_databases) = {
            let state = self.state.lock().unwrap();
            (
                state.role,
                state.follow_addr.clone(),
                state.epoch,
                state.paused,
                state.primary_seq_known.clone(),
                state.follow_databases.clone(),
            )
        };
        if old_role == Role::Primary {
            return Err(VaziError::invalid("this node is already the primary"));
        }
        if old_role == Role::Standalone {
            return Err(VaziError::invalid(
                "a standalone node cannot promote; configure it as a standby first",
            ));
        }
        let reject = |runtime: &Self, reason: &str, message: String| -> VaziError {
            runtime.audit(
                actor,
                "promote",
                "rejected",
                &format!(
                    "node={} reason={reason} epoch={old_epoch} forced={force}",
                    runtime.node_id
                ),
            );
            VaziError::invalid(message)
        };
        // Applied LSN/hash per database + local divergence check:
        // the watermark head must match this node's own log.
        let databases = if follow_databases.is_empty() {
            self.known_databases(&shared)
        } else {
            follow_databases
        };
        let mut applied_info: Vec<(String, u64, String)> = Vec::new();
        for database in &databases {
            let (applied, _epoch, applied_hash) = self.read_watermark(&shared, database);
            if applied > 0 {
                let log_hash = {
                    let logs = self.logs.lock().unwrap();
                    logs.get(database).and_then(|log| log.hash_at(applied))
                };
                if let Some(log_hash) = log_hash {
                    if log_hash != applied_hash {
                        return Err(reject(
                            self,
                            "local_divergence",
                            format!(
                                "promotion refused: database {database:?} watermark at LSN {applied} does not match this node's replication log hash (divergent/corrupt local history); resync before promoting"
                            ),
                        ));
                    }
                }
            }
            applied_info.push((database.clone(), applied, crypto::hex(&applied_hash)));
        }
        // Pre-promotion check against the old primary.
        let mut probe_kind = "not_attempted".to_string();
        let mut old_primary_reachable = false;
        let mut probe_epoch = 0u64;
        let mut check_warning: Option<String> = None;
        let mut check_lags: Vec<Json> = Vec::new();
        if let Some(addr) = &old_primary_addr {
            match self.probe_primary(addr, &applied_info) {
                ProbeOutcome::Status {
                    epoch: remote_epoch,
                    role: remote_role,
                    databases: remote,
                } => {
                    probe_kind = "status_ok".into();
                    old_primary_reachable = true;
                    probe_epoch = remote_epoch;
                    if remote_role != "primary" {
                        check_warning = Some(format!(
                            "old primary at {addr} reports role={remote_role} epoch={remote_epoch}; verify no other primary is serving writes before relying on this promotion"
                        ));
                    }
                    for (database, applied, applied_hash) in &applied_info {
                        let Some((_, committed, _base, hash_at_applied)) =
                            remote.iter().find(|(name, _, _, _)| name == database)
                        else {
                            continue;
                        };
                        check_lags.push(Json::obj(vec![
                            ("name", Json::str(database.clone())),
                            ("applied_lsn", Json::u64(*applied)),
                            ("primary_lsn", Json::u64(*committed)),
                            ("lag_lsn", Json::u64(committed.saturating_sub(*applied))),
                        ]));
                        if !hash_at_applied.is_empty()
                            && !constant_time_eq(
                                hash_at_applied.as_bytes(),
                                applied_hash.as_bytes(),
                            )
                        {
                            return Err(reject(
                                self,
                                "divergent_hash",
                                format!(
                                    "promotion refused: database {database:?} history diverges from the old primary at LSN {applied} (hash mismatch); this standby is on a different timeline — explicit resync required, promotion would split-brain"
                                ),
                            ));
                        }
                        if applied > committed {
                            return Err(reject(
                                self,
                                "divergent_ahead",
                                format!(
                                    "promotion refused: database {database:?} applied LSN {applied} is ahead of the reachable old primary's committed LSN {committed} (divergent history); fence/demote the old primary and resync explicitly instead of promoting over it"
                                ),
                            ));
                        }
                        if applied < committed && !force {
                            return Err(reject(
                                self,
                                "lagging",
                                format!(
                                    "promotion refused: standby is behind the old primary for database {database:?}: applied LSN {applied}, primary committed LSN {committed}, lag {} entries; let it catch up first (or force promotion accepting the loss of those entries)",
                                    committed - applied
                                ),
                            ));
                        }
                    }
                }
                ProbeOutcome::Rejected(message) => {
                    if !force {
                        return Err(reject(
                            self,
                            "probe_rejected",
                            format!(
                                "promotion refused: the old primary at {addr} rejected the pre-promotion status probe ({message}); fencing it would likely fail too, so promoting now risks split-brain — fix the registration/credential first (or force)"
                            ),
                        ));
                    }
                    probe_kind = "probe_rejected_forced".into();
                    old_primary_reachable = true;
                    check_warning = Some(format!(
                        "old primary at {addr} rejected the status probe ({message}) and promotion was forced; it may still accept writes until fenced/demoted"
                    ));
                }
                ProbeOutcome::OldVersion(message) => {
                    probe_kind = "old_version_fallback".into();
                    old_primary_reachable = true;
                    check_warning = Some(format!(
                        "old primary at {addr} does not support the pre-promotion status probe ({message}); promotion checked only against the last known primary LSN, which may be stale"
                    ));
                    for (database, applied, _) in &applied_info {
                        let known = primary_seq_known.get(database).copied().unwrap_or(0);
                        check_lags.push(Json::obj(vec![
                            ("name", Json::str(database.clone())),
                            ("applied_lsn", Json::u64(*applied)),
                            ("primary_lsn", Json::u64(known)),
                            ("lag_lsn", Json::u64(known.saturating_sub(*applied))),
                        ]));
                        if applied < &known && !force {
                            return Err(reject(
                                self,
                                "lagging_known",
                                format!(
                                    "promotion refused: standby is behind the last known primary LSN for database {database:?}: applied {applied}, known primary {known}; let it catch up first (or force)"
                                ),
                            ));
                        }
                    }
                }
                ProbeOutcome::Unreachable(message) => {
                    probe_kind = "unreachable".into();
                    check_warning = Some(format!(
                        "old primary at {addr} is unreachable ({message}); if it is still alive it may keep accepting writes until fenced or demoted — split-brain risk of manual promotion. Automatic failover safety is consensus mode"
                    ));
                    for (database, applied, _) in &applied_info {
                        let known = primary_seq_known.get(database).copied().unwrap_or(0);
                        check_lags.push(Json::obj(vec![
                            ("name", Json::str(database.clone())),
                            ("applied_lsn", Json::u64(*applied)),
                            ("primary_lsn", Json::u64(known)),
                            ("lag_lsn", Json::u64(known.saturating_sub(*applied))),
                        ]));
                        if applied < &known && !force {
                            return Err(reject(
                                self,
                                "lagging_known",
                                format!(
                                    "promotion refused: standby is behind the last known primary LSN for database {database:?}: applied {applied}, known primary {known}, and the old primary is unreachable; force promotion only if losing those entries is acceptable"
                                ),
                            ));
                        }
                    }
                }
            }
        }
        // Paused check after the probe, so a paused-and-lagging
        // standby is refused for the concrete lag reason above.
        if paused && !force {
            return Err(reject(
                self,
                "paused",
                "promotion refused: apply is paused on this standby, so it may be behind the primary; resume it, let it catch up, then promote (or force promotion accepting possible data loss)".into(),
            ));
        }
        let new_epoch = old_epoch.max(probe_epoch) + 1;
        let forks: Vec<TimelineFork> = applied_info
            .iter()
            .map(|(database, applied, hash)| TimelineFork {
                database: database.clone(),
                fork_lsn: *applied,
                fork_hash: hash.clone(),
            })
            .collect();
        {
            let mut state = self.state.lock().unwrap();
            state.role = Role::Primary;
            state.epoch = new_epoch;
            state.paused = false;
            state.follower_connected = false;
            // WP-5: open the new timeline and record the fork.
            state.timeline_parent_epoch = old_epoch.max(probe_epoch);
            state.timeline_epoch = new_epoch;
            state.timeline_forks = forks.clone();
        }
        // Stop following: closing the socket wakes the apply loop.
        if let Some(socket) = self.follower_socket.lock().unwrap().take() {
            let _ = socket.shutdown(std::net::Shutdown::Both);
        }
        self.persist_state();
        self.notify_all();
        let listen_port = port.or(self.configured_port);
        let mut listen_addr = None;
        if let Some(port) = listen_port {
            listen_addr = Some(self.start_listener(&shared, port)?);
        }
        self.audit(
            actor,
            "promote",
            "success",
            &format!(
                "node={} old_role={} old_epoch={old_epoch} new_epoch={new_epoch} timeline={new_epoch} parent_timeline={} fork={} probe={probe_kind} old_primary_reachable={old_primary_reachable} forced={force} listen={}",
                self.node_id,
                old_role.as_str(),
                old_epoch.max(probe_epoch),
                forks
                    .iter()
                    .map(|f| format!("{}@{}", f.database, f.fork_lsn))
                    .collect::<Vec<_>>()
                    .join(","),
                listen_addr
                    .map(|a| a.to_string())
                    .unwrap_or_else(|| "off".into())
            ),
        );
        log(
            "warn",
            "replication_promoted",
            &format!(
                "node={} epoch={new_epoch} listen={listen_addr:?}",
                self.node_id
            ),
        );
        // Fence the old primary (best effort). If it is
        // unreachable it keeps accepting writes until an operator
        // fences/demotes it — the manual-promotion limit.
        let mut fence_result = "not_attempted".to_string();
        if let Some(addr) = &old_primary_addr {
            match self.send_fence(addr, new_epoch) {
                Ok(()) => {
                    fence_result = "fenced".into();
                    self.audit(
                        actor,
                        "fence_sent",
                        "success",
                        &format!("old_primary={addr} new_epoch={new_epoch}"),
                    );
                }
                Err(e) => {
                    fence_result = format!("failed: {}", e.message);
                    self.audit(
                        actor,
                        "fence_sent",
                        "failure",
                        &format!(
                            "old_primary={addr} new_epoch={new_epoch} error={}",
                            e.message
                        ),
                    );
                }
            }
        }
        let mut status = self.status_json(&shared);
        if let Json::Object(fields) = &mut status {
            fields.push(("fence_old_primary".into(), Json::str(fence_result)));
            fields.push((
                "promotion_check".into(),
                Json::obj(vec![
                    ("probe", Json::str(probe_kind)),
                    ("old_primary_reachable", Json::Bool(old_primary_reachable)),
                    ("forced", Json::Bool(force)),
                    (
                        "warning",
                        check_warning.map(Json::str).unwrap_or(Json::Null),
                    ),
                    ("per_database", Json::Array(check_lags)),
                ]),
            ));
        }
        Ok(status)
    }

    /// Connect to a replication peer (old primary) with bounded
    /// timeouts, TLS-wrapped when configured. Shared by the
    /// pre-promotion probe and the fence sender.
    fn connect_to_primary(&self, addr: &str) -> Result<ClientStream> {
        use std::net::ToSocketAddrs;
        let socket_addr = addr
            .to_socket_addrs()
            .map_err(|e| VaziError::new(ErrorCode::Io, format!("cannot resolve {addr}: {e}")))?
            .next()
            .ok_or_else(|| {
                VaziError::new(ErrorCode::Io, format!("cannot resolve {addr}: no address"))
            })?;
        let socket =
            TcpStream::connect_timeout(&socket_addr, Duration::from_secs(2)).map_err(|e| {
                VaziError::new(
                    ErrorCode::Io,
                    format!("cannot reach old primary {addr}: {e}"),
                )
            })?;
        let _ = socket.set_read_timeout(Some(Duration::from_secs(3)));
        let _ = socket.set_write_timeout(Some(Duration::from_secs(3)));
        match &self.tls_client {
            Some(client_config) => {
                let server_name =
                    rustls::pki_types::ServerName::try_from(self.tls_server_name.clone())
                        .map_err(|_| VaziError::invalid("invalid replication_tls_server_name"))?;
                let conn = rustls::ClientConnection::new(client_config.clone(), server_name)
                    .map_err(|e| VaziError::new(ErrorCode::Io, format!("TLS setup failed: {e}")))?;
                let mut tls = rustls::StreamOwned::new(conn, socket);
                tls.conn.complete_io(&mut tls.sock).map_err(|e| {
                    VaziError::new(
                        ErrorCode::Io,
                        format!("TLS handshake with old primary failed: {e}"),
                    )
                })?;
                Ok(ClientStream::Tls(Box::new(tls)))
            }
            None => Ok(ClientStream::Plain(socket)),
        }
    }

    fn probe_primary(&self, addr: &str, applied_info: &[(String, u64, String)]) -> ProbeOutcome {
        let mut stream = match self.connect_to_primary(addr) {
            Ok(stream) => stream,
            Err(e) => return ProbeOutcome::Unreachable(e.message),
        };
        let mut w = Writer::new(msg::STATUS_PROBE);
        w.text(&self.node_id)
            .text(self.own_secret.as_deref().unwrap_or(""))
            .u32(applied_info.len() as u32);
        for (database, applied, _) in applied_info {
            w.text(database).u64(*applied);
        }
        if let Err(e) = write_frame(&mut stream, &w.buf) {
            return ProbeOutcome::Unreachable(format!("status probe write failed: {e}"));
        }
        let frame = match read_frame(&mut stream) {
            Ok(Some(frame)) => frame,
            Ok(None) => {
                return ProbeOutcome::Unreachable("old primary closed during status probe".into())
            }
            Err(e) => return ProbeOutcome::Unreachable(format!("status probe read failed: {e}")),
        };
        match frame.first() {
            Some(&msg::STATUS_OK) => {
                let mut reader = Reader::new(&frame[1..]);
                let parsed = (|| -> Result<ProbeOutcome> {
                    let _primary_id = reader.text()?;
                    let epoch = reader.u64()?;
                    let role = reader.text()?;
                    let count = reader.u32()? as usize;
                    if count > 256 {
                        return Err(VaziError::invalid("too many databases in STATUS_OK"));
                    }
                    let mut databases = Vec::new();
                    for _ in 0..count {
                        databases.push((
                            reader.text()?,
                            reader.u64()?,
                            reader.u64()?,
                            reader.text()?,
                        ));
                    }
                    Ok(ProbeOutcome::Status {
                        epoch,
                        role,
                        databases,
                    })
                })();
                parsed.unwrap_or_else(|e| {
                    ProbeOutcome::Rejected(format!("malformed STATUS_OK: {}", e.message))
                })
            }
            Some(&msg::ERROR) => {
                let mut reader = Reader::new(&frame[1..]);
                let message = reader.text().unwrap_or_else(|_| "rejected".into());
                if message.contains("expected HELLO or FENCE") {
                    ProbeOutcome::OldVersion(message)
                } else {
                    ProbeOutcome::Rejected(message)
                }
            }
            _ => ProbeOutcome::Rejected("unexpected status probe reply".into()),
        }
    }

    fn send_fence(&self, addr: &str, new_epoch: u64) -> Result<()> {
        let mut stream = self.connect_to_primary(addr)?;
        let mut w = Writer::new(msg::FENCE);
        w.text(&self.node_id)
            .text(self.own_secret.as_deref().unwrap_or(""))
            .u64(new_epoch)
            .text(&self.node_id);
        write_frame(&mut stream, &w.buf).map_err(io_error)?;
        let frame = read_frame(&mut stream)
            .map_err(io_error)?
            .ok_or_else(|| VaziError::new(ErrorCode::Io, "old primary closed during fence"))?;
        match frame.first() {
            Some(&msg::FENCE_OK) => Ok(()),
            Some(&msg::ERROR) => {
                let mut reader = Reader::new(&frame[1..]);
                let message = reader.text().unwrap_or_else(|_| "rejected".into());
                Err(VaziError::new(
                    ErrorCode::PermissionDenied,
                    format!("old primary rejected fence: {message}"),
                ))
            }
            _ => Err(VaziError::new(
                ErrorCode::ProtocolError,
                "unexpected fence reply from old primary",
            )),
        }
    }

    /// (Re)join as standby of `primary_addr`: demotes a primary,
    /// un-fences a fenced node, or repoints a standby. The node
    /// must be registered on the new primary first.
    pub fn rejoin(
        self: &Arc<Self>,
        actor: &str,
        primary_addr: &str,
        databases: Option<Vec<String>>,
        resync: bool,
    ) -> Result<Json> {
        self.require_enabled()?;
        let shared = self.shared().ok_or_else(|| {
            VaziError::internal("replication runtime is not attached to a server")
        })?;
        if primary_addr.trim().is_empty() {
            return Err(VaziError::invalid(
                "primary address (host:port) is required",
            ));
        }
        // Same secure default as startup: no plaintext standby
        // connection to a non-loopback primary without TLS.
        let primary_host = primary_addr
            .rsplit_once(':')
            .map(|(host, _)| host)
            .unwrap_or(primary_addr);
        if !crate::ServerConfig::host_is_loopback(primary_host)
            && self.tls_client.is_none()
            && !self.allow_insecure_plaintext_remote
        {
            return Err(VaziError::invalid(format!(
                "refusing plaintext replication to non-loopback primary {primary_addr:?}: configure replication_tls_ca (and replication_tls_cert/replication_tls_key for mTLS), or explicitly set allow_insecure_plaintext_remote = true on a trusted private network"
            )));
        }
        let old_role = self.role();
        {
            let mut state = self.state.lock().unwrap();
            state.role = Role::Standby;
            state.follow_addr = Some(primary_addr.to_string());
            if let Some(databases) = databases {
                if databases.is_empty() {
                    return Err(VaziError::invalid("databases must not be empty when given"));
                }
                state.follow_databases = databases;
            }
            if state.follow_databases.is_empty() {
                state.follow_databases = vec![shared.databases.primary_name().to_string()];
            }
            state.paused = false;
            state.resync_pending = resync;
            state.follower_connected = false;
        }
        self.stop_listener();
        if let Some(socket) = self.follower_socket.lock().unwrap().take() {
            let _ = socket.shutdown(std::net::Shutdown::Both);
        }
        self.persist_state();
        self.notify_all();
        self.audit(
            actor,
            "rejoin",
            "success",
            &format!(
                "node={} old_role={} primary={primary_addr} databases={} resync={resync} epoch={}",
                self.node_id,
                old_role.as_str(),
                {
                    let state = self.state.lock().unwrap();
                    state.follow_databases.join(",")
                },
                self.epoch()
            ),
        );
        // The follower loop may have exited (promoted/fenced
        // nodes have none); start a fresh one. If one is already
        // running it picks up the new address on reconnect; a
        // duplicate loop would double-apply, so only start when
        // the previous role had no follower.
        if old_role != Role::Standby {
            self.start_follower(&shared);
        }
        Ok(self.status_json(&shared))
    }

    pub(crate) fn status_json(&self, shared: &Shared) -> Json {
        // Clone state fields first: known_databases/read_watermark
        // take locks of their own and must not run under `state`.
        let (
            role,
            epoch,
            paused,
            listen_addr,
            follow_addr,
            primary_id,
            follower_connected,
            last_error,
            primary_seq_known,
            timeline_epoch,
            timeline_parent_epoch,
            timeline_forks,
        ) = {
            let state = self.state.lock().unwrap();
            (
                state.role,
                state.epoch,
                state.paused,
                state.listen_addr,
                state.follow_addr.clone(),
                state.primary_id.clone(),
                state.follower_connected,
                state.last_error.clone(),
                state.primary_seq_known.clone(),
                state.timeline_epoch,
                state.timeline_parent_epoch,
                state.timeline_forks.clone(),
            )
        };
        let databases: Vec<Json> = self
            .known_databases(shared)
            .iter()
            .map(|database| {
                let (applied, _epoch, _hash) = self.read_watermark(shared, database);
                let (committed, base_seq, retained_entries) = {
                    let logs = self.logs.lock().unwrap();
                    logs.get(database)
                        .map(|log| (log.committed_seq, log.base_seq, log.entries.len() as u64))
                        .unwrap_or((0, 0, 0))
                };
                let primary_seq = if role == Role::Primary {
                    committed
                } else {
                    primary_seq_known
                        .get(database)
                        .copied()
                        .unwrap_or(committed)
                };
                // WP-5: `seq` is the LSN; `*_lsn` fields are
                // additive aliases, existing fields unchanged.
                Json::obj(vec![
                    ("name", Json::str(database.clone())),
                    ("applied_seq", Json::u64(applied)),
                    ("applied_lsn", Json::u64(applied)),
                    ("primary_seq", Json::u64(primary_seq)),
                    ("primary_lsn", Json::u64(primary_seq)),
                    (
                        "lag_entries",
                        Json::u64(primary_seq.saturating_sub(applied)),
                    ),
                    ("lag_lsn", Json::u64(primary_seq.saturating_sub(applied))),
                    ("base_seq", Json::u64(base_seq)),
                    ("base_lsn", Json::u64(base_seq)),
                    ("log_entries_retained", Json::u64(retained_entries)),
                ])
            })
            .collect();
        let standbys: Vec<Json> = self
            .list_standbys()
            .iter()
            .map(|record| {
                let conns = self.conns.lock().unwrap();
                let conn = conns.get(&record.id);
                let per_db: Vec<Json> = record
                    .databases
                    .iter()
                    .map(|database| {
                        let acked = conn
                            .and_then(|c| c.acked.get(database).copied())
                            .unwrap_or(0);
                        let primary_seq = self.committed_seq(database);
                        Json::obj(vec![
                            ("name", Json::str(database.clone())),
                            ("acked_seq", Json::u64(acked)),
                            ("acked_lsn", Json::u64(acked)),
                            ("primary_seq", Json::u64(primary_seq)),
                            ("primary_lsn", Json::u64(primary_seq)),
                            ("lag_entries", Json::u64(primary_seq.saturating_sub(acked))),
                            ("lag_lsn", Json::u64(primary_seq.saturating_sub(acked))),
                            ("lag_ms", Json::i64(self.lag_ms(database, acked))),
                        ])
                    })
                    .collect();
                Json::obj(vec![
                    ("id", Json::str(record.id.clone())),
                    ("mode", Json::str(record.mode.as_str())),
                    (
                        "databases",
                        Json::Array(
                            record
                                .databases
                                .iter()
                                .map(|db| Json::str(db.clone()))
                                .collect(),
                        ),
                    ),
                    ("cert_pinned", Json::Bool(record.cert_fingerprint.is_some())),
                    (
                        "connected",
                        Json::Bool(conn.map(|c| c.connected).unwrap_or(false)),
                    ),
                    (
                        "peer",
                        conn.map(|c| Json::str(c.peer.clone()))
                            .unwrap_or(Json::Null),
                    ),
                    (
                        "cert_fingerprint",
                        conn.and_then(|c| c.cert_fingerprint.clone())
                            .map(Json::str)
                            .unwrap_or(Json::Null),
                    ),
                    (
                        "last_ack_age_ms",
                        conn.and_then(|c| c.last_ack_at)
                            .map(|t| Json::u64(t.elapsed().as_millis() as u64))
                            .unwrap_or(Json::Null),
                    ),
                    ("per_database", Json::Array(per_db)),
                ])
            })
            .collect();
        Json::obj(vec![
            ("enabled", Json::Bool(self.enabled)),
            ("node_id", Json::str(self.node_id.clone())),
            ("role", Json::str(role.as_str())),
            ("epoch", Json::u64(epoch)),
            ("paused", Json::Bool(paused)),
            (
                "listen_addr",
                listen_addr
                    .map(|a| Json::str(a.to_string()))
                    .unwrap_or(Json::Null),
            ),
            (
                "follow_addr",
                follow_addr.map(Json::str).unwrap_or(Json::Null),
            ),
            (
                "primary_id",
                primary_id.map(Json::str).unwrap_or(Json::Null),
            ),
            ("follower_connected", Json::Bool(follower_connected)),
            (
                "sync_policy",
                Json::str(if self.sync_block { "block" } else { "fail" }),
            ),
            (
                "sync_timeout_ms",
                Json::u64(self.sync_timeout.as_millis() as u64),
            ),
            ("tls_require", Json::Bool(self.tls_require)),
            (
                "tls_client_configured",
                Json::Bool(self.tls_client.is_some()),
            ),
            (
                "last_error",
                last_error.map(Json::str).unwrap_or(Json::Null),
            ),
            (
                "timeline",
                Json::obj(vec![
                    ("epoch", Json::u64(timeline_epoch)),
                    ("parent_epoch", Json::u64(timeline_parent_epoch)),
                    (
                        "forks",
                        Json::Array(
                            timeline_forks
                                .iter()
                                .map(|fork| {
                                    Json::obj(vec![
                                        ("database", Json::str(fork.database.clone())),
                                        ("fork_lsn", Json::u64(fork.fork_lsn)),
                                        ("fork_hash", Json::str(fork.fork_hash.clone())),
                                    ])
                                })
                                .collect(),
                        ),
                    ),
                ]),
            ),
            (
                "log_pruning",
                Json::obj(vec![
                    ("retention_entries", Json::u64(self.log_retention_entries)),
                    ("margin_entries", Json::u64(self.log_prune_margin_entries)),
                ]),
            ),
            ("databases", Json::Array(databases)),
            ("standbys", Json::Array(standbys)),
        ])
    }
}

impl Shared {
    pub(crate) fn replication_enabled(&self) -> bool {
        self.replication.enabled()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(secret: Option<&str>, pin: Option<&str>) -> StandbyRecord {
        StandbyRecord {
            id: "standby-1".into(),
            mode: StandbyMode::Async,
            databases: vec!["main".into()],
            secret_sha256: secret.map(|s| crypto::hex(&crypto::sha256(s.as_bytes()))),
            cert_fingerprint: pin.map(|s| s.to_string()),
        }
    }

    #[test]
    fn cert_only_standby_cannot_be_fenced_without_certificate() {
        // Certificate-only registration: no secret, pin only. With
        // no certificate presented there is NO credential — fence
        // and status-probe must reject (this was an auth bypass).
        let rec = record(None, Some("aa11"));
        assert!(credential_matches(&rec, ""));
        assert!(!fingerprint_ok(&rec, &None));
        assert!(!fingerprint_ok(&rec, &Some("bb22".into())));
        assert!(fingerprint_ok(&rec, &Some("aa11".into())));
        // Secret + pin: pin still requires the actual certificate.
        let rec = record(Some("s3cret"), Some("aa11"));
        assert!(credential_matches(&rec, "s3cret"));
        assert!(!fingerprint_ok(&rec, &None));
        // Secret-only registration: no pin, secret decides.
        let rec = record(Some("s3cret"), None);
        assert!(fingerprint_ok(&rec, &None));
        assert!(!credential_matches(&rec, "wrong"));
    }

    #[test]
    fn first_frame_cap_rejects_oversized_length_prefix() {
        // Length prefix alone (no payload sent) over the cap must
        // error before allocating/reading the body.
        let mut wire = ((MAX_FIRST_FRAME_BYTES + 1) as u32).to_be_bytes().to_vec();
        wire.extend_from_slice(b"x");
        assert!(read_frame_capped(&mut &wire[..], MAX_FIRST_FRAME_BYTES).is_err());
        let ok = [0u8, 0, 0, 3, 1, 2, 3];
        assert_eq!(
            read_frame_capped(&mut &ok[..], MAX_FIRST_FRAME_BYTES)
                .unwrap()
                .unwrap(),
            vec![1, 2, 3]
        );
    }
}
