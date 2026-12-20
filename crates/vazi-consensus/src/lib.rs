//! Vazi DB consensus HA: Raft-style leader election and log
//! replication across processes.
//!
//! A cluster is a fixed set of nodes (no membership changes). Each
//! node keeps a persistent replicated log of opaque command entries
//! (for VAZI, one SQL write statement per entry — see
//! [`sql::SqlApplier`]). The leader appends client writes to its log,
//! replicates them to followers, and only acknowledges a write after
//! a majority of nodes have fsynced it and the leader has applied it.
//! Followers apply entries in log order as the commit index advances.
//! If the leader dies, the remaining majority elects a new leader
//! whose log contains every committed entry.
//!
//! Precise guarantees and limits are documented in
//! `docs/CONSENSUS_HA.md`. In short: single-datacenter crash-fault
//! tolerance for a fixed membership; no joint consensus, no log
//! compaction/snapshots yet, no pre-vote, no authentication or TLS on
//! the peer/client wire, and client writes that time out may or may
//! not have committed (retry must be idempotent or checked).

pub mod sql;
pub mod transport;
pub mod wire;

use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub use transport::{InProcessTransport, TcpTransport, Transport};
pub use wire::{Rpc, RpcResponse};

pub type NodeId = u64;
pub type Term = u64;
pub type LogIndex = u64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub term: Term,
    pub index: LogIndex,
    /// Opaque command bytes. Empty = leader no-op entry (appended on
    /// election so prior-term entries can commit); never passed to
    /// the applier.
    pub command: Vec<u8>,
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

#[derive(Debug, Clone)]
pub struct ClusterConfig {
    pub id: NodeId,
    /// All cluster members, including this node. Fixed for the life
    /// of the cluster (no membership changes).
    pub peers: Vec<NodeId>,
    /// Directory holding the persistent Raft state + log
    /// (`raft-state.txt`, `raft-log.bin`). The state machine's own
    /// data directory is separate (see `SqlApplier`).
    pub data_dir: PathBuf,
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,
    pub heartbeat_ms: u64,
    /// fsync the log and state file before acknowledging replication
    /// or votes. Disabling trades durability for speed and voids the
    /// no-committed-write-lost guarantee on power loss.
    pub sync: bool,
}

impl ClusterConfig {
    pub fn new(id: NodeId, peers: Vec<NodeId>, data_dir: PathBuf) -> Self {
        ClusterConfig {
            id,
            peers,
            data_dir,
            election_timeout_min_ms: 300,
            election_timeout_max_ms: 600,
            heartbeat_ms: 50,
            sync: true,
        }
    }
    fn majority(&self) -> usize {
        self.peers.len() / 2 + 1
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
    /// Read-only query against the applied state (leader reads after
    /// a quorum leadership check; see `Node::read`).
    fn read(&mut self, command: &[u8]) -> Result<Vec<u8>, String> {
        let _ = command;
        Err("reads are not supported by this applier".to_string())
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
    pub peers: Vec<NodeId>,
}

impl NodeStatus {
    pub fn to_text(&self) -> String {
        format!(
            "id={} role={} term={} leader={} commit_index={} last_applied={} last_log_index={} peers={}",
            self.id,
            self.role.as_str(),
            self.term,
            self.leader_id
                .map(|id| id.to_string())
                .unwrap_or_else(|| "none".to_string()),
            self.commit_index,
            self.last_applied,
            self.last_log_index,
            self.peers
                .iter()
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .join(",")
        )
    }
}

// ---------------------------------------------------------------------------
// Persistence: raft-state.txt (term, voted_for) + raft-log.bin frames
// [len u32 LE][crc32 u32 LE][term u64 LE][index u64 LE][command]
// ---------------------------------------------------------------------------

struct Persist {
    dir: PathBuf,
    log_file: File,
    /// Byte offset of each entry's frame, indexed by index-1.
    offsets: Vec<u64>,
    end: u64,
    sync: bool,
}

fn fsync_dir(dir: &Path) {
    if let Ok(file) = File::open(dir) {
        let _ = file.sync_all();
    }
}

impl Persist {
    fn open(dir: &Path, sync: bool) -> Result<(Self, Term, Option<NodeId>, Vec<Entry>), String> {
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
        // Log file: recover valid prefix, truncate torn/corrupt tail.
        let log_path = dir.join("raft-log.bin");
        let mut log_file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&log_path)
            .map_err(|e| format!("open {}: {e}", log_path.display()))?;
        let mut raw = Vec::new();
        log_file
            .read_to_end(&mut raw)
            .map_err(|e| format!("read log: {e}"))?;
        let mut entries = Vec::new();
        let mut offsets = Vec::new();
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
            if index != entries.len() as u64 + 1 {
                break;
            }
            offsets.push(pos as u64);
            entries.push(Entry {
                term: entry_term,
                index,
                command: payload[16..].to_vec(),
            });
            pos += 8 + len;
        }
        if pos < raw.len() {
            log_file
                .set_len(pos as u64)
                .map_err(|e| format!("truncate torn log tail: {e}"))?;
            if sync {
                log_file.sync_all().map_err(|e| e.to_string())?;
            }
        }
        log_file
            .seek(SeekFrom::Start(pos as u64))
            .map_err(|e| e.to_string())?;
        if sync {
            fsync_dir(dir);
        }
        Ok((
            Persist {
                dir: dir.to_path_buf(),
                log_file,
                offsets,
                end: pos as u64,
                sync,
            },
            term,
            voted_for,
            entries,
        ))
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
            let mut payload = Vec::with_capacity(16 + entry.command.len());
            payload.extend_from_slice(&entry.term.to_le_bytes());
            payload.extend_from_slice(&entry.index.to_le_bytes());
            payload.extend_from_slice(&entry.command);
            let mut frame = Vec::with_capacity(8 + payload.len());
            frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            frame.extend_from_slice(&vazi_core::crc32(&payload).to_le_bytes());
            frame.extend_from_slice(&payload);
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

    /// Drop every entry with index >= `from_index`.
    fn truncate_from(&mut self, from_index: LogIndex) -> Result<(), String> {
        if from_index == 0 {
            return Err("cannot truncate from index 0".to_string());
        }
        let keep = (from_index - 1) as usize;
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
}

// ---------------------------------------------------------------------------
// Node
// ---------------------------------------------------------------------------

struct State {
    role: Role,
    current_term: Term,
    voted_for: Option<NodeId>,
    log: Vec<Entry>,
    commit_index: LogIndex,
    last_applied: LogIndex,
    leader_id: Option<NodeId>,
    election_deadline: Instant,
    next_index: HashMap<NodeId, LogIndex>,
    match_index: HashMap<NodeId, LogIndex>,
}

impl State {
    fn last_log_index(&self) -> LogIndex {
        self.log.len() as u64
    }
    fn last_log_term(&self) -> Term {
        self.log.last().map(|e| e.term).unwrap_or(0)
    }
    fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            Some(0)
        } else {
            self.log.get((index - 1) as usize).map(|e| e.term)
        }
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
    replicate_lock: Mutex<()>,
    apply_results: Mutex<HashMap<LogIndex, Result<Vec<u8>, String>>>,
    rng: Mutex<u64>,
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
        applier: Box<dyn Applier>,
    ) -> Result<Node, String> {
        if cfg.peers.is_empty() || !cfg.peers.contains(&cfg.id) {
            return Err("peers must include this node's id".to_string());
        }
        let mut unique = cfg.peers.clone();
        unique.sort_unstable();
        unique.dedup();
        if unique.len() != cfg.peers.len() {
            return Err("peer ids must be unique".to_string());
        }
        if cfg.election_timeout_min_ms == 0
            || cfg.election_timeout_max_ms < cfg.election_timeout_min_ms
        {
            return Err("invalid election timeout range".to_string());
        }
        let (persist, term, voted_for, log) = Persist::open(&cfg.data_dir, cfg.sync)?;
        let seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0)
            ^ (cfg.id.wrapping_mul(0x9E37_79B9_7F4A_7C15))
            ^ (std::process::id() as u64) << 32;
        let inner = Arc::new(Inner {
            cfg,
            transport,
            applier: Mutex::new(applier),
            state: Mutex::new(State {
                role: Role::Follower,
                current_term: term,
                voted_for,
                log,
                commit_index: 0,
                last_applied: 0,
                leader_id: None,
                election_deadline: Instant::now() + Duration::from_millis(50),
                next_index: HashMap::new(),
                match_index: HashMap::new(),
            }),
            changed: Condvar::new(),
            persist: Mutex::new(persist),
            apply_lock: Mutex::new(()),
            replicate_lock: Mutex::new(()),
            apply_results: Mutex::new(HashMap::new()),
            rng: Mutex::new(seed | 1),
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
        self.inner.propose(command, timeout, false)
    }

    /// Quorum-checked leader read: the leader confirms it still holds
    /// leadership with a heartbeat round to a majority, waits until
    /// its applied index covers the commit index, then reads. On a
    /// follower with a known leader the read is forwarded. This is
    /// not a lease read; see docs for the exact guarantee.
    pub fn read(&self, command: &[u8], timeout: Duration) -> Result<Vec<u8>, ProposeError> {
        self.inner.read(command, timeout, false)
    }

    /// Stop the background tick thread. The node no longer elections
    /// or replicates; persisted state remains for restart.
    pub fn shutdown(&self) {
        self.inner.running.store(false, Ordering::SeqCst);
        if let Some(handle) = self.inner.tick_handle.lock().unwrap().take() {
            let _ = handle.join();
        }
    }

    pub(crate) fn handle_rpc(&self, rpc: Rpc) -> RpcResponse {
        self.inner.handle_rpc(rpc)
    }
}

impl Inner {
    fn status(&self) -> NodeStatus {
        let state = self.state.lock().unwrap();
        NodeStatus {
            id: self.cfg.id,
            role: state.role,
            term: state.current_term,
            leader_id: state.leader_id,
            commit_index: state.commit_index,
            last_applied: state.last_applied,
            last_log_index: state.last_log_index(),
            peers: self.cfg.peers.clone(),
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
        self.changed.notify_all();
    }

    fn tick_loop(&self) {
        let mut last_heartbeat = Instant::now() - Duration::from_millis(self.cfg.heartbeat_ms);
        while self.running.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
            if !self.running.load(Ordering::SeqCst) {
                break;
            }
            let (role, deadline) = {
                let state = self.state.lock().unwrap();
                (state.role, state.election_deadline)
            };
            match role {
                Role::Leader => {
                    if last_heartbeat.elapsed() >= Duration::from_millis(self.cfg.heartbeat_ms) {
                        last_heartbeat = Instant::now();
                        // Skip if a propose-triggered round is running.
                        if let Ok(_guard) = self.replicate_lock.try_lock() {
                            self.replicate_all_locked();
                        }
                    }
                }
                Role::Follower | Role::Candidate => {
                    if Instant::now() >= deadline {
                        self.start_election();
                        last_heartbeat =
                            Instant::now() - Duration::from_millis(self.cfg.heartbeat_ms);
                    }
                }
            }
        }
    }

    fn start_election(&self) {
        let (term, last_index, last_term) = {
            let mut state = self.state.lock().unwrap();
            state.role = Role::Candidate;
            state.current_term += 1;
            state.voted_for = Some(self.cfg.id);
            state.leader_id = None;
            state.election_deadline = Instant::now() + self.election_timeout();
            self.persist_state_locked(&state);
            (
                state.current_term,
                state.last_log_index(),
                state.last_log_term(),
            )
        };
        if self.cfg.peers.len() == 1 {
            self.become_leader(term);
            return;
        }
        let rpc = Rpc::RequestVote {
            term,
            candidate_id: self.cfg.id,
            last_log_index: last_index,
            last_log_term: last_term,
        };
        let peers: Vec<NodeId> = self
            .cfg
            .peers
            .iter()
            .copied()
            .filter(|id| *id != self.cfg.id)
            .collect();
        let responses: Vec<(NodeId, Result<RpcResponse, String>)> = std::thread::scope(|scope| {
            let handles: Vec<_> = peers
                .iter()
                .map(|peer| {
                    let rpc = rpc.clone();
                    scope.spawn(move || (*peer, self.transport.send(*peer, rpc)))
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
        if votes.len() >= self.cfg.majority() {
            self.become_leader(term);
        }
    }

    fn become_leader(&self, term: Term) {
        {
            let mut state = self.state.lock().unwrap();
            if state.role != Role::Candidate || state.current_term != term {
                return;
            }
            state.role = Role::Leader;
            state.leader_id = Some(self.cfg.id);
            let last = state.last_log_index();
            state.next_index = self.cfg.peers.iter().map(|id| (*id, last + 1)).collect();
            state.match_index = self.cfg.peers.iter().map(|id| (*id, 0)).collect();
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
            state.log.push(noop);
            state.match_index.insert(self.cfg.id, last + 1);
            self.changed.notify_all();
        }
        // Assert leadership immediately rather than waiting a
        // heartbeat interval.
        if let Ok(_guard) = self.replicate_lock.try_lock() {
            self.replicate_all_locked();
        }
    }

    /// One replication round to every peer. Caller holds
    /// `replicate_lock`. Returns the number of peers that acked with
    /// the leader's current term (used by quorum reads).
    fn replicate_all_locked(&self) -> usize {
        let (term, peers) = {
            let state = self.state.lock().unwrap();
            if state.role != Role::Leader {
                return 0;
            }
            (
                state.current_term,
                self.cfg
                    .peers
                    .iter()
                    .copied()
                    .filter(|id| *id != self.cfg.id)
                    .collect::<Vec<_>>(),
            )
        };
        if peers.is_empty() {
            self.advance_commit();
            return 0;
        }
        let rpcs: Vec<(NodeId, Rpc, LogIndex)> = {
            let state = self.state.lock().unwrap();
            peers
                .iter()
                .map(|peer| {
                    let next = state
                        .next_index
                        .get(peer)
                        .copied()
                        .unwrap_or(state.last_log_index() + 1)
                        .clamp(1, state.last_log_index() + 1);
                    let prev_index = next - 1;
                    let prev_term = state.term_at(prev_index).unwrap_or(0);
                    // Batch cap: 256 entries or ~4 MiB of commands.
                    let mut entries = Vec::new();
                    let mut bytes = 0usize;
                    for entry in state.log.iter().skip((next - 1) as usize) {
                        if entries.len() >= 256 || bytes > 4 * 1024 * 1024 {
                            break;
                        }
                        bytes += entry.command.len();
                        entries.push(entry.clone());
                    }
                    (
                        *peer,
                        Rpc::AppendEntries {
                            term,
                            leader_id: self.cfg.id,
                            prev_log_index: prev_index,
                            prev_log_term: prev_term,
                            leader_commit: state.commit_index,
                            entries,
                        },
                        prev_index,
                    )
                })
                .collect()
        };
        let responses: Vec<(NodeId, LogIndex, usize, Result<RpcResponse, String>)> =
            std::thread::scope(|scope| {
                let handles: Vec<_> = rpcs
                    .into_iter()
                    .map(|(peer, rpc, prev_index)| {
                        let sent = match &rpc {
                            Rpc::AppendEntries { entries, .. } => entries.len(),
                            _ => 0,
                        };
                        scope
                            .spawn(move || (peer, prev_index, sent, self.transport.send(peer, rpc)))
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|h| {
                        h.join()
                            .unwrap_or((0, 0, 0, Err("replication thread panicked".into())))
                    })
                    .collect()
            });
        let mut acks = 0usize;
        let commit_advanced;
        {
            let mut state = self.state.lock().unwrap();
            if state.role != Role::Leader || state.current_term != term {
                return acks;
            }
            for (peer, prev_index, sent, response) in responses {
                let Ok(RpcResponse::Append {
                    term: resp_term,
                    success,
                    conflict_index,
                    conflict_term,
                }) = response
                else {
                    continue;
                };
                if resp_term > term {
                    self.step_down(&mut state, resp_term);
                    return acks;
                }
                if resp_term == term {
                    acks += 1;
                }
                if success {
                    let matched = prev_index + sent as u64;
                    let current = state.match_index.get(&peer).copied().unwrap_or(0);
                    if matched > current {
                        state.match_index.insert(peer, matched);
                    }
                    let next = state.next_index.get(&peer).copied().unwrap_or(1);
                    state.next_index.insert(peer, next.max(matched + 1));
                } else {
                    // Fast backtracking via the follower's conflict hint.
                    let mut next = if conflict_term > 0 {
                        match state.log.iter().rposition(|e| e.term == conflict_term) {
                            Some(pos) => pos as u64 + 2,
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
            commit_advanced = self.advance_commit_locked(&mut state);
        }
        if commit_advanced {
            self.apply_committed();
        }
        acks
    }

    fn advance_commit(&self) {
        let advanced = {
            let mut state = self.state.lock().unwrap();
            self.advance_commit_locked(&mut state)
        };
        if advanced {
            self.apply_committed();
        }
    }

    /// Leader-only: advance commit to the highest index replicated on
    /// a majority whose entry is from the current term.
    fn advance_commit_locked(&self, state: &mut State) -> bool {
        if state.role != Role::Leader {
            return false;
        }
        let majority = self.cfg.majority();
        let mut candidate = state.last_log_index();
        while candidate > state.commit_index {
            if state.term_at(candidate) == Some(state.current_term) {
                let replicated = self
                    .cfg
                    .peers
                    .iter()
                    .filter(|id| state.match_index.get(id).copied().unwrap_or(0) >= candidate)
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
    /// safe to call from any thread after commit advances.
    fn apply_committed(&self) {
        let _guard = self.apply_lock.lock().unwrap();
        loop {
            let entry = {
                let state = self.state.lock().unwrap();
                if state.last_applied >= state.commit_index {
                    return;
                }
                state.log[state.last_applied as usize].clone()
            };
            let result = if entry.command.is_empty() {
                Ok(Vec::new())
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
    }

    fn propose(
        &self,
        command: &[u8],
        timeout: Duration,
        forwarded: bool,
    ) -> Result<Vec<u8>, ProposeError> {
        if command.is_empty() {
            return Err(ProposeError::Invalid(
                "empty command is reserved for leader no-op entries".to_string(),
            ));
        }
        let deadline = Instant::now() + timeout;
        let (index, term) = {
            let mut state = self.state.lock().unwrap();
            if state.role != Role::Leader {
                let leader = state.leader_id;
                drop(state);
                if !forwarded {
                    if let Some(leader) = leader {
                        if leader != self.cfg.id {
                            return self.forward_write(leader, command, timeout);
                        }
                    }
                }
                return Err(ProposeError::NotLeader { leader });
            }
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
            state.log.push(entry);
            (index, term)
        };
        // Replicate now instead of waiting for the next heartbeat.
        {
            let _guard = self.replicate_lock.lock().unwrap();
            self.replicate_all_locked();
        }
        // Wait for commit + apply on this leader.
        let mut state = self.state.lock().unwrap();
        loop {
            if state.last_applied >= index {
                let result = self
                    .apply_results
                    .lock()
                    .unwrap()
                    .get(&index)
                    .cloned()
                    .unwrap_or(Ok(Vec::new()));
                return result.map_err(ProposeError::Apply);
            }
            if state.role != Role::Leader || state.current_term != term {
                // The entry may still commit under a new leader.
                if state.commit_index >= index {
                    drop(state);
                    self.apply_committed();
                    state = self.state.lock().unwrap();
                    continue;
                }
                return Err(ProposeError::LeadershipLost);
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(ProposeError::Timeout);
            }
            let (guard, _) = self.changed.wait_timeout(state, deadline - now).unwrap();
            state = guard;
        }
    }

    fn forward_write(
        &self,
        leader: NodeId,
        command: &[u8],
        _timeout: Duration,
    ) -> Result<Vec<u8>, ProposeError> {
        match self.transport.send(
            leader,
            Rpc::ClientWrite {
                command: command.to_vec(),
                forwarded: true,
            },
        ) {
            Ok(RpcResponse::Client {
                result,
                leader_hint,
            }) => result.map_err(|message| {
                if message.starts_with("not leader") {
                    ProposeError::NotLeader {
                        leader: leader_hint,
                    }
                } else if message.starts_with("apply failed") {
                    ProposeError::Apply(message.trim_start_matches("apply failed: ").to_string())
                } else {
                    ProposeError::Transport(message)
                }
            }),
            Ok(_) => Err(ProposeError::Transport(
                "unexpected response to forwarded write".to_string(),
            )),
            Err(e) => Err(ProposeError::Transport(e)),
        }
    }

    fn read(
        &self,
        command: &[u8],
        timeout: Duration,
        forwarded: bool,
    ) -> Result<Vec<u8>, ProposeError> {
        let (term, commit_index) = {
            let state = self.state.lock().unwrap();
            if state.role != Role::Leader {
                let leader = state.leader_id;
                drop(state);
                if !forwarded {
                    if let Some(leader) = leader {
                        if leader != self.cfg.id {
                            return match self.transport.send(
                                leader,
                                Rpc::ClientRead {
                                    command: command.to_vec(),
                                    forwarded: true,
                                },
                            ) {
                                Ok(RpcResponse::Client {
                                    result,
                                    leader_hint,
                                }) => result.map_err(|message| {
                                    if message.starts_with("not leader") {
                                        ProposeError::NotLeader {
                                            leader: leader_hint,
                                        }
                                    } else {
                                        ProposeError::Transport(message)
                                    }
                                }),
                                Ok(_) => Err(ProposeError::Transport(
                                    "unexpected response to forwarded read".to_string(),
                                )),
                                Err(e) => Err(ProposeError::Transport(e)),
                            };
                        }
                    }
                }
                return Err(ProposeError::NotLeader { leader });
            }
            (state.current_term, state.commit_index)
        };
        // Quorum leadership check: a majority must ack a heartbeat in
        // this term, and we must still be leader in the same term
        // afterwards. (ReadIndex-style; not a lease.)
        if self.cfg.peers.len() > 1 {
            let acks = {
                let _guard = self.replicate_lock.lock().unwrap();
                self.replicate_all_locked()
            };
            if acks + 1 < self.cfg.majority() {
                return Err(ProposeError::LeadershipLost);
            }
        }
        let deadline = Instant::now() + timeout;
        {
            let mut state = self.state.lock().unwrap();
            loop {
                if state.role != Role::Leader || state.current_term != term {
                    return Err(ProposeError::LeadershipLost);
                }
                if state.last_applied >= commit_index {
                    break;
                }
                let now = Instant::now();
                if now >= deadline {
                    return Err(ProposeError::Timeout);
                }
                let (guard, _) = self.changed.wait_timeout(state, deadline - now).unwrap();
                state = guard;
            }
        }
        self.applier
            .lock()
            .unwrap()
            .read(command)
            .map_err(ProposeError::Apply)
    }

    pub(crate) fn handle_rpc(&self, rpc: Rpc) -> RpcResponse {
        match rpc {
            Rpc::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                let mut state = self.state.lock().unwrap();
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
                    // Recognise the leader for this term.
                    self.step_down(&mut state, term);
                    state.leader_id = Some(leader_id);
                    state.election_deadline = Instant::now() + self.election_timeout();
                    // Log consistency check.
                    if prev_log_index > state.last_log_index() {
                        return RpcResponse::Append {
                            term: state.current_term,
                            success: false,
                            conflict_index: state.last_log_index() + 1,
                            conflict_term: 0,
                        };
                    }
                    if prev_log_index > 0 && state.term_at(prev_log_index) != Some(prev_log_term) {
                        let conflict_term = state.term_at(prev_log_index).unwrap_or(0);
                        let conflict_index = state
                            .log
                            .iter()
                            .position(|e| e.term == conflict_term)
                            .map(|pos| pos as u64 + 1)
                            .unwrap_or(prev_log_index);
                        return RpcResponse::Append {
                            term: state.current_term,
                            success: false,
                            conflict_index,
                            conflict_term,
                        };
                    }
                    // Append, overwriting any conflicting suffix.
                    let mut to_append: Vec<Entry> = Vec::new();
                    for entry in &entries {
                        let pos = (entry.index - 1) as usize;
                        if pos < state.log.len() {
                            if state.log[pos].term != entry.term {
                                // Truncate conflicting suffix, then
                                // append this and all following.
                                let mut persist = self.persist.lock().unwrap();
                                if let Err(e) = persist.truncate_from(entry.index) {
                                    eprintln!(
                                        "level=error event=raft_truncate_failed node={} error=\"{e}\"",
                                        self.cfg.id
                                    );
                                    return RpcResponse::Append {
                                        term: state.current_term,
                                        success: false,
                                        conflict_index: entry.index,
                                        conflict_term: 0,
                                    };
                                }
                                drop(persist);
                                state.log.truncate(pos);
                                if state.commit_index > state.last_log_index() {
                                    // Must never happen for committed
                                    // entries; clamp defensively.
                                    state.commit_index = state.last_log_index();
                                }
                                to_append.push(entry.clone());
                            }
                            // Same index+term: already have it.
                        } else {
                            to_append.push(entry.clone());
                        }
                    }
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
                };
                if commit_advanced {
                    self.apply_committed();
                }
                response
            }
            Rpc::ClientWrite { command, forwarded } => {
                let leader_hint = self.state.lock().unwrap().leader_id;
                match self.propose(&command, Duration::from_secs(10), forwarded) {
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
                match self.read(&command, Duration::from_secs(10), forwarded) {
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
}
